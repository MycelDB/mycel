package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	activityservice "github.com/myceldb/mycel/internal/activity/service"
	automationservice "github.com/myceldb/mycel/internal/automation/service"
	daemonbackup "github.com/myceldb/mycel/internal/backup/service"
	daemonblob "github.com/myceldb/mycel/internal/blob/service"
	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	"github.com/myceldb/mycel/internal/clustering"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/clustering/readiness"
	adminapi "github.com/myceldb/mycel/internal/daemon/api/admin"
	clientapi "github.com/myceldb/mycel/internal/daemon/api/client"
	probeapi "github.com/myceldb/mycel/internal/daemon/api/probe"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	daemonconfig "github.com/myceldb/mycel/internal/daemon/config"
	derivedservice "github.com/myceldb/mycel/internal/derived/service"
	embeddingservice "github.com/myceldb/mycel/internal/embedding/service"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphnotification "github.com/myceldb/mycel/internal/graph/notification"
	daegraph "github.com/myceldb/mycel/internal/graph/service"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	indexstorage "github.com/myceldb/mycel/internal/index/storage"
	daemoninference "github.com/myceldb/mycel/internal/inference/service"
	maintenancescheduler "github.com/myceldb/mycel/internal/maintenance/scheduler"
	observabilitymetrics "github.com/myceldb/mycel/internal/observability/metrics"
	queryengine "github.com/myceldb/mycel/internal/query/engine"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	retrievalstorage "github.com/myceldb/mycel/internal/retrieval/storage"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	lexicalcutover "github.com/myceldb/mycel/internal/search/lexical/cutover"
	lexicalservice "github.com/myceldb/mycel/internal/search/lexical/service"
	profileservice "github.com/myceldb/mycel/internal/search/profile/service"
	daemonsemantic "github.com/myceldb/mycel/internal/semantic/service"
	daemonsession "github.com/myceldb/mycel/internal/session/service"
	daemonspace "github.com/myceldb/mycel/internal/space/service"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type retrievalMaintenanceGraph interface {
	IndexBuildCurrentRevision(context.Context, string, string) (uint64, error)
	CompactEmbeddingVectors(context.Context, string, string) (graphstorage.EmbeddingVectorCompactionResult, error)
	ValidateEmbeddingVectors(context.Context, string, string) (graphstorage.EmbeddingVectorIntegrityResult, error)
}

type retrievalMaintenanceGraphAdapter struct {
	graph retrievalMaintenanceGraph
}

func (a retrievalMaintenanceGraphAdapter) IndexBuildCurrentRevision(ctx context.Context, spaceID, domainID string) (uint64, error) {
	return a.graph.IndexBuildCurrentRevision(ctx, spaceID, domainID)
}

func (a retrievalMaintenanceGraphAdapter) CompactEmbeddingVectors(ctx context.Context, spaceID, domainID string) error {
	_, err := a.graph.CompactEmbeddingVectors(ctx, spaceID, domainID)
	return err
}

func (a retrievalMaintenanceGraphAdapter) ValidateEmbeddingVectors(ctx context.Context, spaceID, domainID string) error {
	_, err := a.graph.ValidateEmbeddingVectors(ctx, spaceID, domainID)
	return err
}

type Config struct {
	Addr                     string
	HealthAddr               string
	DataDir                  string
	PrincipalManager         adminapi.PrincipalManager
	ActivityManager          activityservice.Manager
	BackupManager            daemonbackup.Manager
	UsageManager             adminapi.UsageAccountingManager
	UsageAdmissionManager    adminapi.UsageAdmissionManager
	SpaceManager             daemonspace.Manager
	SessionManager           daemonsession.Manager
	GraphManager             daegraph.Manager
	GraphChangeManager       graphnotification.Manager
	BlobManager              daemonblob.Manager
	CatalogManager           *catalogservice.Module
	InferenceManager         daemoninference.Manager
	SemanticManager          daemonsemantic.Manager
	LexicalManager           lexicalservice.Manager
	SchemaManager            schemaservice.Manager
	AutomationManager        automationservice.Manager
	EmbeddingManager         *embeddingservice.Module
	DerivedDataManager       *derivedservice.Module
	IndexManager             *indexservice.Module
	SearchProfileManager     *profileservice.Module
	RetrievalStorageManager  *retrievalstorage.Service
	IndexStorage             *indexstorage.Store
	IndexWorker              *indexservice.BuildWorker
	SchemaBackfillWorker     *schemaservice.SchemaBackfillWorker
	MaintenanceScheduler     *maintenancescheduler.Scheduler
	RetrievalManager         *retrievalservice.Module
	QueryEmbeddingResolver   *retrievalservice.QueryEmbeddingResolver
	RetrievalContinuations   *retrievalservice.RetrievalContinuationManager
	LexicalCutover           *lexicalcutover.Controller
	TokenManager             *daemonauth.TokenManager
	Quiesce                  *quiesce.Coordinator
	StartupGate              *quiesce.Gate
	IngressGate              *quiesce.Gate
	QuiesceExempt            map[string]bool
	Logger                   *slog.Logger
	TLSConfig                *tls.Config
	BackendClient            backend.Client
	ClusteringManager        *clustering.Manager
	ClusteringServer         clusterpb.ClusterBackendServiceServer
	WALStatus                adminapi.WALStatusProvider
	WALCheckpoint            *wal.CheckpointStore
	SearchConfig             daemonconfig.SearchConfig
	ClusterConfig            daemonconfig.ClusterConfig
	RaftGroups               *consensus.MultiGroup
	RaftTransportDiagnostics *consensus.TransportDiagnostics
	ForwardingConnPool       *backend.ForwardingConnPool
}

const (
	gracefulTransactionHandoffWait = 500 * time.Millisecond
	gracefulCommitDrainWait        = 3 * time.Second
)

type Server struct {
	grpcServer            *grpc.Server
	transactions          *clientapi.TransactionService
	stopSemanticDirtyWork func()
	raftGroups            *consensus.MultiGroup
	listener              net.Listener
	logger                *slog.Logger
	readiness             *readiness.Monitor
	healthHTTP            *http.Server
	healthListener        net.Listener
	metrics               *observabilitymetrics.Phase13
	serving               chan struct{}
	servingOnce           sync.Once
}

func New(cfg Config, opts ...grpc.ServerOption) (*Server, error) {
	if cfg.Addr == "" {
		return nil, fmt.Errorf("grpc address is required")
	}
	if err := daemonconfig.ValidateHealthAddr(cfg.HealthAddr); err != nil {
		return nil, err
	}
	if cfg.PrincipalManager == nil {
		return nil, fmt.Errorf("principal manager is required")
	}
	if cfg.SpaceManager == nil {
		return nil, fmt.Errorf("space manager is required")
	}
	if cfg.SessionManager == nil {
		return nil, fmt.Errorf("session manager is required")
	}
	if cfg.GraphManager == nil {
		return nil, fmt.Errorf("graph manager is required")
	}
	if cfg.BlobManager == nil {
		return nil, fmt.Errorf("blob manager is required")
	}
	if cfg.SemanticManager == nil {
		return nil, fmt.Errorf("semantic manager is required")
	}
	if cfg.GraphChangeManager == nil {
		return nil, fmt.Errorf("graph change manager is required")
	}
	if setter, ok := cfg.GraphManager.(interface {
		SetRevisionFenceDependencyValidator(daegraph.RevisionFenceDependencyValidator)
	}); ok {
		validator := revisionFenceDependencyValidator{spaces: cfg.SpaceManager}
		validator.graphs, _ = cfg.GraphManager.(graphSecurityRevisionProvider)
		setter.SetRevisionFenceDependencyValidator(validator)
	}
	if cfg.CatalogManager != nil {
		if setter, ok := cfg.InferenceManager.(interface {
			SetEmbeddingTypeResolver(daemoninference.EmbeddingTypeResolver)
		}); ok {
			setter.SetEmbeddingTypeResolver(cfg.CatalogManager)
		}
	}
	if cfg.TokenManager == nil {
		var err error
		cfg.TokenManager, err = daemonauth.NewRandomTokenManager(daemonauth.DefaultAccessTokenTTL)
		if err != nil {
			return nil, err
		}
	}
	listener, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("listen grpc %s: %w", cfg.Addr, err)
	}
	started := false
	defer func() {
		if !started {
			_ = listener.Close()
		}
	}()
	publicMethods := defaultPublicMethods()
	quiesceExempt := defaultQuiesceExemptMethods()
	quiesceReadOnly := defaultQuiesceReadOnlyMethods()
	for method, exempt := range cfg.QuiesceExempt {
		quiesceExempt[method] = exempt
	}
	if cfg.IngressGate == nil {
		cfg.IngressGate = quiesce.NewGate("api-ingress")
	}
	if cfg.Quiesce != nil {
		if err := cfg.Quiesce.RegisterFirst(cfg.IngressGate); err != nil {
			return nil, err
		}
	}
	var diagnostics *observabilitymetrics.Phase13
	unaryInterceptors := []grpc.UnaryServerInterceptor{}
	streamInterceptors := []grpc.StreamServerInterceptor{}
	if cfg.HealthAddr != "" {
		diagnostics = observabilitymetrics.NewPhase13()
		unaryInterceptors = append(unaryInterceptors, diagnostics.UnaryServerInterceptor())
		streamInterceptors = append(streamInterceptors, diagnostics.StreamServerInterceptor())
		if setter, ok := cfg.InferenceManager.(interface {
			SetObservabilityObserver(daemoninference.ObservabilityObserver)
		}); ok {
			setter.SetObservabilityObserver(diagnostics)
		}
		if cfg.RetrievalManager != nil {
			cfg.RetrievalManager.SetObservabilityObserver(diagnostics)
		}
		if setter, ok := cfg.SemanticManager.(interface {
			SetObservabilityObserver(daemonsemantic.ObservabilityObserver)
		}); ok {
			setter.SetObservabilityObserver(diagnostics)
		}
	}
	unaryInterceptors = append(unaryInterceptors, startupUnaryInterceptor(cfg.StartupGate), clusterBackendUnaryAuthInterceptor(cfg.BackendClient.AuthToken), cfg.TokenManager.UnaryInterceptor(publicMethods), authSessionUnaryInterceptor(cfg.PrincipalManager, publicMethods), quiesceUnaryInterceptor(cfg.IngressGate, quiesceExempt, quiesceReadOnly))
	streamInterceptors = append(streamInterceptors, startupStreamInterceptor(cfg.StartupGate), clusterBackendStreamAuthInterceptor(cfg.BackendClient.AuthToken), cfg.TokenManager.StreamInterceptor(publicMethods), authSessionStreamInterceptor(cfg.PrincipalManager, publicMethods), quiesceStreamInterceptor(cfg.IngressGate, quiesceExempt, quiesceReadOnly))
	baseOptions := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(16 * 1024 * 1024),
		grpc.MaxSendMsgSize(16 * 1024 * 1024),
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(streamInterceptors...),
	}
	if cfg.TLSConfig != nil {
		baseOptions = append(baseOptions, grpc.Creds(credentials.NewTLS(cfg.TLSConfig)))
	}
	serverOptions := append(baseOptions, opts...)
	grpcServer := grpc.NewServer(serverOptions...)
	acceptingWrites := func() bool {
		return (cfg.StartupGate == nil || cfg.StartupGate.Status().AcceptingWrites) && cfg.IngressGate.Status().AcceptingWrites
	}
	backendClient := cfg.BackendClient.WithForwardingConnPool(cfg.ForwardingConnPool)
	monitor := readiness.New(cfg.ClusteringManager, cfg.RaftGroups, cfg.ClusterConfig.RaftNodeAddrs, acceptingWrites, backendClient.VerifyRaftReadiness)
	if svc, ok := cfg.ClusteringServer.(*backend.Service); ok && cfg.RaftGroups != nil {
		svc.WithReadinessVerifier(func(ctx context.Context, request consensus.ReadinessProofRequest) error {
			return readiness.VerifyLocal(ctx, cfg.ClusteringManager, cfg.RaftGroups, acceptingWrites, request)
		})
	}
	if cfg.ClusteringServer != nil {
		clusterpb.RegisterClusterBackendServiceServer(grpcServer, cfg.ClusteringServer)
	}
	commonv1.RegisterAuthServiceServer(grpcServer, clientapi.NewAuthService(cfg.PrincipalManager, cfg.TokenManager))
	adminv1.RegisterAdminPrincipalServiceServer(grpcServer, adminapi.NewPrincipalService(cfg.PrincipalManager, cfg.TokenManager, cfg.ActivityManager))
	adminv1.RegisterAdminSpaceServiceServer(grpcServer, adminapi.NewAdminSpaceService(cfg.SpaceManager, cfg.PrincipalManager, cfg.PrincipalManager, cfg.ActivityManager))
	adminv1.RegisterAdminDomainServiceServer(grpcServer, adminapi.NewAdminDomainService(cfg.SpaceManager, cfg.PrincipalManager))
	if cfg.ActivityManager != nil {
		adminv1.RegisterAdminActivityServiceServer(grpcServer, adminapi.NewAdminActivityService(cfg.ActivityManager, cfg.PrincipalManager))
	}
	adminInference := adminapi.NewAdminInferenceService(cfg.SemanticManager, cfg.InferenceManager, cfg.PrincipalManager).WithEmbeddingTypeCatalog(cfg.CatalogManager).WithDomainResolver(cfg.SpaceManager)
	if cfg.RaftGroups != nil || cfg.ClusterConfig.RaftRuntimeConfigured() {
		adminInference.WithEmbeddingCatalogRaft(cfg.ClusteringManager, cfg.RaftGroups, cfg.ClusterConfig.RaftNodeAddrs, backendClient,
			func(ctx context.Context, caller daemonauth.Principal) error {
				return validateAuthSession(ctx, cfg.PrincipalManager, caller)
			})
		if cfg.CatalogManager != nil {
			cfg.CatalogManager.WithReadForwarder(adminInference)
			if populationManager, ok := cfg.PrincipalManager.(interface {
				WithPopulationReadForwarder(principalservice.PopulationReadForwarder)
			}); ok {
				populationManager.WithPopulationReadForwarder(adminInference)
			}
		}
		if svc, ok := cfg.ClusteringServer.(*backend.Service); ok {
			svc.WithEmbeddingCatalogReader(adminInference.ReadForwardedEmbeddingCatalog)
		}
		if manager, ok := cfg.InferenceManager.(interface {
			WithManagedQueryForwarder(daemoninference.ManagedQueryForwarder) *daemoninference.Module
		}); ok {
			// The concrete inference module owns the leader-only control-plane
			// checks; these bridges forward only authenticated reads to the
			// authoritative System leader.
			manager.WithManagedQueryForwarder(adminInference)
			if controlPlaneRouter, ok := interface{}(manager).(interface {
				WithControlPlaneReadForwarder(daemoninference.ControlPlaneReadForwarder) *daemoninference.Module
			}); ok {
				controlPlaneRouter.WithControlPlaneReadForwarder(adminInference)
			}
		}
	}
	if domainCatalog, ok := cfg.SchemaManager.(adminapi.DomainCatalogManager); ok {
		adminInference.WithDomainCatalog(domainCatalog)
	}
	adminv1.RegisterAdminEmbeddingTypeServiceServer(grpcServer, adminInference)
	adminv1.RegisterAdminEmbeddingDefinitionServiceServer(grpcServer, adminInference)
	adminv1.RegisterAdminAnalyzerServiceServer(grpcServer, adminInference)
	adminv1.RegisterAdminInferenceCatalogServiceServer(grpcServer, adminInference)
	adminv1.RegisterAdminInferenceProfileServiceServer(grpcServer, adminInference)
	adminv1.RegisterAdminInferenceBudgetServiceServer(grpcServer, adminInference)
	adminv1.RegisterAdminInferenceCredentialServiceServer(grpcServer, adminInference)
	adminv1.RegisterAdminInferenceAuthorizationServiceServer(grpcServer, adminInference)
	adminv1.RegisterAdminInferenceAttemptServiceServer(grpcServer, adminInference)
	if cfg.SchemaManager != nil {
		adminv1.RegisterAdminSchemaServiceServer(grpcServer, adminapi.NewAdminSchemaService(cfg.SchemaManager).WithAuthorizer(cfg.PrincipalManager).WithDomainResolver(cfg.SpaceManager))
	}
	phase5DomainAuthorizer, phase5DomainAuthorizationOK := cfg.SpaceManager.(interface {
		daemonspace.Manager
		AuthorizeDomainCapability(context.Context, string, string, string, string) error
	})
	var indexAPI *adminapi.AdminIndexService
	var maintenanceAPI *adminapi.AdminRetrievalMaintenanceService
	if cfg.IndexManager != nil || cfg.IndexStorage != nil {
		if cfg.IndexManager == nil || cfg.IndexStorage == nil || !phase5DomainAuthorizationOK {
			return nil, fmt.Errorf("phase 5 index API dependencies are incomplete")
		}
		indexPageKey, deriveErr := cfg.TokenManager.DeriveKey("admin-index-page-v1")
		if deriveErr != nil {
			return nil, fmt.Errorf("derive index page token key: %w", deriveErr)
		}
		var constructErr error
		indexAPI, constructErr = adminapi.NewAdminIndexService(cfg.IndexManager, cfg.IndexStorage, phase5DomainAuthorizer, indexPageKey)
		if constructErr != nil {
			return nil, fmt.Errorf("construct admin index service: %w", constructErr)
		}
		if cfg.ClusteringManager != nil && cfg.RaftGroups != nil && cfg.ClusterConfig.RaftPartitionCount > 0 {
			indexAPI.WithIndexControlPlaneForwarding(adminapi.IndexControlPlaneForwardingConfig{
				ClusterID:      cfg.ClusteringManager.ClientForwardingClusterID,
				Groups:         cfg.RaftGroups,
				PartitionCount: uint32(cfg.ClusterConfig.RaftPartitionCount),
				NodeAddrs:      cfg.ClusterConfig.RaftNodeAddrs,
				Forward:        backendClient.ForwardClientRequest,
				ValidateAuthSession: func(ctx context.Context, caller daemonauth.Principal) error {
					return validateAuthSession(ctx, cfg.PrincipalManager, caller)
				},
			})
		}
		adminv1.RegisterAdminIndexServiceServer(grpcServer, indexAPI)
	}
	if cfg.SearchProfileManager != nil {
		if !phase5DomainAuthorizationOK {
			return nil, fmt.Errorf("search profile API authorization dependency is incomplete")
		}
		pageKey, deriveErr := cfg.TokenManager.DeriveKey("admin-search-profile-page-v1")
		if deriveErr != nil {
			return nil, fmt.Errorf("derive search profile page token key: %w", deriveErr)
		}
		profileAPI, constructErr := adminapi.NewAdminSearchProfileService(cfg.SearchProfileManager, phase5DomainAuthorizer, pageKey)
		if constructErr != nil {
			return nil, fmt.Errorf("construct admin search profile service: %w", constructErr)
		}
		adminv1.RegisterAdminSearchProfileServiceServer(grpcServer, profileAPI)
	}
	if cfg.RetrievalStorageManager != nil {
		if !phase5DomainAuthorizationOK {
			return nil, fmt.Errorf("retrieval storage API authorization dependency is incomplete")
		}
		storageKey, deriveErr := cfg.TokenManager.DeriveKey("retrieval-storage-v1")
		if deriveErr != nil {
			return nil, fmt.Errorf("derive retrieval storage token key: %w", deriveErr)
		}
		storageAPI, constructErr := adminapi.NewAdminRetrievalStorageService(cfg.RetrievalStorageManager, phase5DomainAuthorizer, storageKey)
		if constructErr != nil {
			return nil, fmt.Errorf("construct retrieval storage service: %w", constructErr)
		}
		adminv1.RegisterAdminRetrievalStorageServiceServer(grpcServer, storageAPI)
	}
	if cfg.IndexWorker != nil || cfg.SchemaBackfillWorker != nil || cfg.MaintenanceScheduler != nil {
		maintenanceGraph, revisionOK := cfg.GraphManager.(retrievalMaintenanceGraph)
		if cfg.IndexManager == nil || cfg.IndexStorage == nil || cfg.IndexWorker == nil || cfg.SchemaBackfillWorker == nil || cfg.MaintenanceScheduler == nil || !phase5DomainAuthorizationOK || !revisionOK {
			return nil, fmt.Errorf("phase 5 retrieval maintenance API dependencies are incomplete")
		}
		maintenanceKey, deriveErr := cfg.TokenManager.DeriveKey("retrieval-maintenance-v1")
		if deriveErr != nil {
			return nil, fmt.Errorf("derive retrieval maintenance token key: %w", deriveErr)
		}
		maintenanceState, stateErr := adminapi.WithRetrievalMaintenanceStatePath(filepath.Join(cfg.DataDir, "control", "retrieval-maintenance-operations.json"))
		if stateErr != nil {
			return nil, fmt.Errorf("construct retrieval maintenance state: %w", stateErr)
		}
		maintenanceOptions := []adminapi.RetrievalMaintenanceServiceOption{maintenanceState}
		if diagnostics != nil {
			maintenanceOptions = append(maintenanceOptions, adminapi.WithRetrievalMaintenanceObserver(diagnostics))
		}
		var constructErr error
		maintenanceAPI, constructErr = adminapi.NewAdminRetrievalMaintenanceService(cfg.IndexManager, cfg.IndexStorage, retrievalMaintenanceGraphAdapter{graph: maintenanceGraph}, cfg.IndexWorker, cfg.SchemaBackfillWorker, cfg.MaintenanceScheduler, phase5DomainAuthorizer, maintenanceKey, maintenanceOptions...)
		if constructErr != nil {
			return nil, fmt.Errorf("construct retrieval maintenance service: %w", constructErr)
		}
		if cfg.ClusteringManager != nil && cfg.RaftGroups != nil && cfg.ClusterConfig.RaftPartitionCount > 0 {
			maintenanceAPI.WithIndexControlPlaneForwarding(adminapi.IndexControlPlaneForwardingConfig{
				ClusterID:      cfg.ClusteringManager.ClientForwardingClusterID,
				Groups:         cfg.RaftGroups,
				PartitionCount: uint32(cfg.ClusterConfig.RaftPartitionCount),
				NodeAddrs:      cfg.ClusterConfig.RaftNodeAddrs,
				Forward:        backendClient.ForwardClientRequest,
				ValidateAuthSession: func(ctx context.Context, caller daemonauth.Principal) error {
					return validateAuthSession(ctx, cfg.PrincipalManager, caller)
				},
			})
		}
		adminv1.RegisterAdminRetrievalMaintenanceServiceServer(grpcServer, maintenanceAPI)
	}
	var procedureInferenceCursorKey []byte
	if cfg.AutomationManager != nil {
		var deriveErr error
		procedureInferenceCursorKey, deriveErr = cfg.TokenManager.DeriveKey("procedure-inference-cursor-v1")
		if deriveErr != nil {
			return nil, fmt.Errorf("derive procedure inference cursor integrity key: %w", deriveErr)
		}
		adminv1.RegisterAdminAutomationServiceServer(grpcServer, adminapi.NewAdminAutomationService(cfg.AutomationManager, cfg.PrincipalManager).WithDomainResolver(cfg.SpaceManager).WithCursorKey(procedureInferenceCursorKey))
	}
	if cfg.ClusteringManager != nil {
		clusterAdmin := adminapi.NewAdminClusterService(cfg.ClusteringManager, cfg.PrincipalManager).WithWALStatus(cfg.WALStatus, cfg.WALCheckpoint).WithClusterRuntime(cfg.ClusterConfig, cfg.RaftGroups, cfg.RaftTransportDiagnostics).WithApplicationReadiness(monitor.Snapshot).WithGraphConsistencyPeerCollector(backendClient)
		if provider, ok := cfg.BackupManager.(adminapi.DerivedReadinessProvider); ok {
			clusterAdmin.WithDerivedReadiness(provider)
		}
		if provider, ok := cfg.GraphManager.(adminapi.LocalGraphConsistencyProvider); ok {
			clusterAdmin.WithGraphConsistency(provider)
		}
		if provider, ok := cfg.GraphManager.(adminapi.LocalGraphForensicExportProvider); ok {
			clusterAdmin.WithGraphForensicExport(provider)
		}
		if provider, ok := cfg.GraphManager.(adminapi.GraphCheckpointProvider); ok {
			clusterAdmin.WithGraphCheckpoint(provider)
		}
		if provider, ok := cfg.GraphManager.(adminapi.GraphIdempotencyDiagnosticsProvider); ok {
			clusterAdmin.WithGraphIdempotencyDiagnostics(provider)
		}
		adminv1.RegisterAdminClusterServiceServer(grpcServer, clusterAdmin)
	}
	if cfg.BackupManager != nil {
		adminv1.RegisterAdminBackupServiceServer(grpcServer, adminapi.NewAdminBackupService(cfg.BackupManager, cfg.Quiesce, cfg.PrincipalManager, cfg.ActivityManager).WithClusterRuntime(cfg.ClusteringManager, cfg.ClusterConfig))
	}
	if cfg.UsageManager != nil {
		adminv1.RegisterAdminUsageAccountingServiceServer(grpcServer, adminapi.NewAdminUsageAccountingService(cfg.UsageManager, cfg.PrincipalManager))
	}
	if cfg.UsageAdmissionManager != nil {
		adminv1.RegisterAdminUsageAdmissionServiceServer(grpcServer, adminapi.NewAdminUsageAdmissionService(cfg.UsageAdmissionManager, cfg.PrincipalManager, cfg.ActivityManager))
	}
	var clientRouter clientapi.ClientRequestRouter
	localNode := consensus.NodeID(cfg.ClusterConfig.RaftLocalNodeID)
	if cfg.ClusteringManager != nil && cfg.ClusterConfig.RaftLocalNodeID > 0 && cfg.ClusterConfig.RaftRuntimeConfigured() {
		// The backend must start before system Raft can converge. Resolve the
		// authoritative forwarding identity at request time, not at startup.
		clientRouter = clientapi.NewBackendClientRequestRouter(cfg.ClusteringManager.ClientForwardingClusterID, localNode, cfg.ClusterConfig.RaftNodeAddrs, backendClient)
	}
	sessionAPI := clientapi.NewSessionService(cfg.SessionManager, cfg.SpaceManager).WithClientRequestRouter(clientRouter)
	if provider, ok := cfg.GraphManager.(clientapi.GraphWriteRouteProvider); ok {
		sessionAPI.WithGraphWriteRouteProvider(provider)
	}
	transactionAPI := clientapi.NewTransactionService(cfg.SessionManager, cfg.GraphManager, cfg.SpaceManager).
		WithClientRequestRouter(clientRouter).
		WithCommitOutcomeCallerValidator(commitOutcomeCallerValidator(cfg))
	graphAPI := clientapi.NewGraphService(cfg.SessionManager, cfg.GraphManager, cfg.BlobManager).WithSpaceManager(cfg.SpaceManager).WithLogger(cfg.Logger).WithClientRequestRouter(clientRouter)
	var negationNodes queryengine.BoundedNodeLookup
	if !cfg.ClusterConfig.RaftRuntimeConfigured() && cfg.RaftGroups == nil {
		negationNodes, _ = cfg.GraphManager.(queryengine.BoundedNodeLookup)
	}
	var retrievalAPI *clientapi.RetrievalService
	if cfg.RetrievalManager != nil || cfg.QueryEmbeddingResolver != nil || cfg.RetrievalContinuations != nil {
		if cfg.RetrievalManager == nil || cfg.QueryEmbeddingResolver == nil || cfg.RetrievalContinuations == nil || cfg.IndexManager == nil || !phase5DomainAuthorizationOK {
			return nil, fmt.Errorf("phase 5 retrieval API dependencies are incomplete")
		}
		var constructErr error
		retrievalAPI, constructErr = clientapi.NewRetrievalService(cfg.RetrievalManager, cfg.QueryEmbeddingResolver, cfg.RetrievalContinuations, cfg.IndexManager, phase5DomainAuthorizer, cfg.SessionManager)
		if constructErr != nil {
			return nil, fmt.Errorf("construct retrieval service: %w", constructErr)
		}
		retrievalAPI.WithComposedRetrieval(cfg.SchemaManager, cfg.GraphManager).WithObservabilityObserver(diagnostics)
		if cfg.SearchProfileManager != nil {
			retrievalAPI.WithSearchProfiles(cfg.SearchProfileManager, cfg.GraphManager)
		}
	}
	queryEngine := queryengine.New(queryengine.Ports{
		NegationNodes:      negationNodes,
		Entities:           cfg.GraphManager,
		Traversals:         cfg.GraphManager,
		Indexes:            cfg.GraphManager,
		Catalog:            cfg.SchemaManager,
		SemanticCandidates: clientapi.NewQuerySemanticCandidateReader(cfg.SemanticManager),
		Retrievals:         clientapi.NewQueryRetrievalReader(cfg.RetrievalManager, cfg.QueryEmbeddingResolver, cfg.IndexManager, retrievalAPI),
		Mutations:          cfg.GraphManager,
	})
	queryAPI := clientapi.NewQueryService(cfg.SessionManager, cfg.SpaceManager).
		WithSchemaManager(cfg.SchemaManager).WithSemanticManager(cfg.SemanticManager).
		WithQueryEngine(queryEngine).WithGraphManager(cfg.GraphManager).
		WithIndexManager(cfg.IndexManager).WithSearchProfiles(retrievalAPI).
		WithClientRequestRouter(clientRouter).
		WithBoundedQueryCallerValidator(func(ctx context.Context, principal daemonauth.Principal) error {
			return validateAuthSession(ctx, cfg.PrincipalManager, principal)
		})
	spaceExportDir := ""
	if strings.TrimSpace(cfg.DataDir) != "" {
		spaceExportDir = filepath.Join(cfg.DataDir, "exports", "spaces")
	}
	importExportAPI := clientapi.NewImportExportService(cfg.SessionManager, cfg.GraphManager, cfg.BlobManager, cfg.SpaceManager).WithSchemaManager(cfg.SchemaManager).WithSpaceExportDir(spaceExportDir).WithClientRequestRouter(clientRouter)
	if cfg.Quiesce != nil {
		if err := importExportAPI.RegisterQuiesceParticipant(cfg.Quiesce); err != nil {
			return nil, fmt.Errorf("register import/export quiesce participant: %w", err)
		}
	}
	metadataCatalogAPI := clientapi.NewMetadataCatalogService(cfg.SessionManager, cfg.GraphManager).WithSpaceManager(cfg.SpaceManager).WithClientRequestRouter(clientRouter)
	var automationAPI *clientapi.AutomationService
	if cfg.AutomationManager != nil {
		automationAPI = clientapi.NewAutomationService(cfg.AutomationManager, procedureInferenceCursorKey).WithSpaceManager(cfg.SpaceManager)
		if cfg.RaftGroups != nil && clientRouter != nil {
			automationAPI.WithReconciliationLeaderForwarding(localNode, cfg.RaftGroups, uint32(cfg.ClusterConfig.RaftPartitionCount), clientRouter)
		}
	}
	if cfg.ClusteringManager != nil {
		cfg.ClusteringManager.SetBackendClientRequestForwarder(forwardedBackendHandler{
			client: clientapi.ForwardedClientHandler{
				LocalNode: localNode, BlobForwardingClusterID: cfg.ClusteringManager.ClientForwardingClusterID,
				Sessions: sessionAPI, Transactions: transactionAPI, Graphs: graphAPI, Queries: queryAPI, Metadata: metadataCatalogAPI,
				Automations: automationAPI,
				ValidateForwardedPrincipal: func(ctx context.Context, principal daemonauth.Principal) error {
					return validateAuthSession(ctx, cfg.PrincipalManager, principal)
				},
			},
			index:       indexAPI,
			maintenance: maintenanceAPI,
		})
	}
	clientv1.RegisterSpaceServiceServer(grpcServer, clientapi.NewSpaceService(cfg.SpaceManager))
	clientv1.RegisterDomainServiceServer(grpcServer, clientapi.NewDomainService(cfg.SpaceManager))
	clientv1.RegisterSessionServiceServer(grpcServer, sessionAPI)
	clientv1.RegisterTransactionServiceServer(grpcServer, transactionAPI)
	clientv1.RegisterGraphServiceServer(grpcServer, graphAPI)
	clientv1.RegisterBlobServiceServer(grpcServer, clientapi.NewBlobService(cfg.BlobManager, cfg.SpaceManager))
	clientv1.RegisterQueryServiceServer(grpcServer, queryAPI)
	if cfg.SchemaManager != nil {
		clientv1.RegisterSchemaServiceServer(grpcServer, clientapi.NewSchemaService(cfg.SchemaManager))
	}
	if automationAPI != nil {
		clientv1.RegisterAutomationServiceServer(grpcServer, automationAPI)
	}
	clientv1.RegisterImportExportServiceServer(grpcServer, importExportAPI)
	clientv1.RegisterMetadataCatalogServiceServer(grpcServer, metadataCatalogAPI)
	if cfg.EmbeddingManager != nil || cfg.DerivedDataManager != nil {
		if cfg.EmbeddingManager == nil || cfg.DerivedDataManager == nil {
			return nil, fmt.Errorf("embedding and derived data managers must be configured together")
		}
		embeddingAPI := clientapi.NewEmbeddingService(cfg.EmbeddingManager, cfg.SpaceManager, cfg.SessionManager, cfg.GraphManager)
		clientv1.RegisterEmbeddingServiceServer(grpcServer, embeddingAPI)
		clientv1.RegisterDerivedDataServiceServer(grpcServer, clientapi.NewDerivedDataService(cfg.DerivedDataManager, embeddingAPI))
	}
	if retrievalAPI != nil {
		clientv1.RegisterRetrievalServiceServer(grpcServer, retrievalAPI)
	}
	graphChangeAPI := clientapi.NewGraphChangeService(cfg.GraphChangeManager, cfg.SpaceManager)
	if checker, ok := cfg.GraphManager.(clientapi.TransactionGraphWriteLeaderChecker); ok {
		graphChangeAPI.WithGraphWriteLeaderChecker(checker)
	}
	clientv1.RegisterGraphChangeServiceServer(grpcServer, graphChangeAPI)
	srv := &Server{grpcServer: grpcServer, transactions: transactionAPI, raftGroups: cfg.RaftGroups, listener: listener, logger: cfg.Logger, readiness: monitor, metrics: diagnostics, serving: make(chan struct{})}
	if semantic, ok := cfg.SemanticManager.(interface{ StopDirtyWork() }); ok {
		srv.stopSemanticDirtyWork = semantic.StopDirtyWork
	}
	if cfg.HealthAddr != "" {
		healthListener, err := net.Listen("tcp", cfg.HealthAddr)
		if err != nil {
			return nil, fmt.Errorf("listen health %s: %w", cfg.HealthAddr, err)
		}
		srv.healthListener = healthListener
		metricsHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			srv.metrics.SetDaemonReadiness(monitor.Snapshot().Ready)
			srv.metrics.Handler().ServeHTTP(w, r)
		})
		srv.healthHTTP = probeapi.NewServer(monitor.Snapshot, metricsHandler)
	}
	started = true
	return srv, nil
}

func defaultPublicMethods() map[string]bool {
	return map[string]bool{
		commonv1.AuthService_Login_FullMethodName:                                       true,
		commonv1.AuthService_Refresh_FullMethodName:                                     true,
		clusterpb.ClusterBackendService_VerifyRaftReadiness_FullMethodName:              true,
		clusterpb.ClusterBackendService_ReadEmbeddingCatalog_FullMethodName:             true, // requires backend authentication; not startup- or quiesce-exempt
		clusterpb.ClusterBackendService_ForwardCreateBlobNode_FullMethodName:            true, // authenticated by the backend stream interceptor; not quiesce-exempt
		clusterpb.ClusterBackendService_RegisterNode_FullMethodName:                     true,
		clusterpb.ClusterBackendService_GetClusterView_FullMethodName:                   true,
		clusterpb.ClusterBackendService_UpdateNodeStatus_FullMethodName:                 true,
		clusterpb.ClusterBackendService_WatchClusterUpdates_FullMethodName:              true,
		clusterpb.ClusterBackendService_GetBlobPayload_FullMethodName:                   true,
		clusterpb.ClusterBackendService_DeliverRaftMessages_FullMethodName:              true,
		clusterpb.ClusterBackendService_GetRaftSpace_FullMethodName:                     true,
		clusterpb.ClusterBackendService_ListRaftSpaces_FullMethodName:                   true,
		clusterpb.ClusterBackendService_ExecuteRaftGraphRead_FullMethodName:             true,
		clusterpb.ClusterBackendService_ExecuteRaftSemanticRead_FullMethodName:          true,
		clusterpb.ClusterBackendService_ExecuteRaftAutomationRuntimeRead_FullMethodName: true,
		clusterpb.ClusterBackendService_ForwardClientRequest_FullMethodName:             true,
		clusterpb.ClusterBackendService_GetLocalGraphConsistency_FullMethodName:         true,
		clusterpb.ClusterBackendService_CheckLocalBackupReadiness_FullMethodName:        true,
		clusterpb.ClusterBackendService_AcquireLocalBackupQuiesce_FullMethodName:        true,
		clusterpb.ClusterBackendService_ReleaseLocalBackupQuiesce_FullMethodName:        true,
		clusterpb.ClusterBackendService_AcquireLocalRaftBackupFreeze_FullMethodName:     true,
		clusterpb.ClusterBackendService_ReleaseLocalRaftBackupFreeze_FullMethodName:     true,
		clusterpb.ClusterBackendService_CreateLocalBackupArchive_FullMethodName:         true,
	}
}

func defaultQuiesceReadOnlyMethods() map[string]bool {
	return map[string]bool{
		commonv1.AuthService_GetServerCompatibility_FullMethodName:                                 true,
		clusterpb.ClusterBackendService_VerifyRaftReadiness_FullMethodName:                         true,
		clientv1.QueryService_GetQueryCapabilities_FullMethodName:                                  true,
		clientv1.QueryService_ExplainBoundedQuery_FullMethodName:                                   true,
		clientv1.QueryService_ExecuteBoundedQuery_FullMethodName:                                   true,
		clientv1.QueryService_ExecuteQuery_FullMethodName:                                          true,
		clientv1.QueryService_ExecuteGQL_FullMethodName:                                            true,
		clientv1.MetadataCatalogService_ListTags_FullMethodName:                                    true,
		clientv1.MetadataCatalogService_ListPropertyNames_FullMethodName:                           true,
		clientv1.TransactionService_GetTransaction_FullMethodName:                                  true,
		clientv1.TransactionService_GetCommitOutcome_FullMethodName:                                true,
		clientv1.RetrievalService_ExplainRetrieval_FullMethodName:                                  true,
		adminv1.AdminIndexService_GetIndex_FullMethodName:                                          true,
		adminv1.AdminIndexService_ListIndexes_FullMethodName:                                       true,
		adminv1.AdminIndexService_GetIndexVersion_FullMethodName:                                   true,
		adminv1.AdminIndexService_ListIndexVersions_FullMethodName:                                 true,
		adminv1.AdminIndexService_ListIndexUsage_FullMethodName:                                    true,
		adminv1.AdminIndexService_GetIndexGeneration_FullMethodName:                                true,
		adminv1.AdminIndexService_ListIndexGenerations_FullMethodName:                              true,
		adminv1.AdminRetrievalMaintenanceService_InspectRetrievalMaintenance_FullMethodName:        true,
		adminv1.AdminRetrievalMaintenanceService_ValidateRetrievalMaintenance_FullMethodName:       true,
		adminv1.AdminRetrievalMaintenanceService_GetRetrievalMaintenanceOperation_FullMethodName:   true,
		adminv1.AdminRetrievalMaintenanceService_ListRetrievalMaintenanceOperations_FullMethodName: true,
		adminv1.AdminRetrievalMaintenanceService_WatchRetrievalMaintenanceOperation_FullMethodName: true,
		adminv1.AdminRetrievalStorageService_InspectRetrievalStorage_FullMethodName:                true,
		adminv1.AdminRetrievalStorageService_PlanRetrievalStorageAction_FullMethodName:             true,
		adminv1.AdminRetrievalStorageService_GetRetrievalStorageOperation_FullMethodName:           true,
		adminv1.AdminRetrievalStorageService_ListRetrievalStorageOperations_FullMethodName:         true,
		adminv1.AdminRetrievalStorageService_WatchRetrievalStorageOperation_FullMethodName:         true,
		adminv1.AdminUsageAccountingService_GetUsage_FullMethodName:                                true,
		adminv1.AdminUsageAccountingService_BatchGetUsage_FullMethodName:                           true,
		adminv1.AdminUsageAccountingService_ListUsage_FullMethodName:                               true,
	}
}

func defaultQuiesceExemptMethods() map[string]bool {
	return map[string]bool{
		commonv1.AuthService_Login_FullMethodName:                                           true,
		commonv1.AuthService_Refresh_FullMethodName:                                         true,
		commonv1.AuthService_WhoAmI_FullMethodName:                                          true,
		adminv1.AdminBackupService_GetBackupPolicy_FullMethodName:                           true,
		adminv1.AdminBackupService_StartBackup_FullMethodName:                               true,
		adminv1.AdminBackupService_GetBackupOperation_FullMethodName:                        true,
		adminv1.AdminBackupService_CancelBackupOperation_FullMethodName:                     true,
		adminv1.AdminBackupService_ListBackupOperations_FullMethodName:                      true,
		adminv1.AdminBackupService_ListBackupRepositories_FullMethodName:                    true,
		adminv1.AdminBackupService_GetBackupRepository_FullMethodName:                       true,
		adminv1.AdminBackupService_ListBackupSets_FullMethodName:                            true,
		adminv1.AdminBackupService_GetBackupSet_FullMethodName:                              true,
		adminv1.AdminBackupService_ValidateBackupSet_FullMethodName:                         true,
		adminv1.AdminBackupService_GetBackupObservability_FullMethodName:                    true,
		adminv1.AdminRetrievalStorageService_ApplyRetrievalStorageAction_FullMethodName:     true,
		adminv1.AdminRetrievalStorageService_CancelRetrievalStorageOperation_FullMethodName: true,
		adminv1.AdminClusterService_GetClusterHealth_FullMethodName:                         true,
		clusterpb.ClusterBackendService_RegisterNode_FullMethodName:                         true,
		clusterpb.ClusterBackendService_GetClusterView_FullMethodName:                       true,
		clusterpb.ClusterBackendService_UpdateNodeStatus_FullMethodName:                     true,
		clusterpb.ClusterBackendService_WatchClusterUpdates_FullMethodName:                  true,
		clusterpb.ClusterBackendService_GetBlobPayload_FullMethodName:                       true,
		clusterpb.ClusterBackendService_DeliverRaftMessages_FullMethodName:                  true,
		clusterpb.ClusterBackendService_GetRaftSpace_FullMethodName:                         true,
		clusterpb.ClusterBackendService_ListRaftSpaces_FullMethodName:                       true,
		clusterpb.ClusterBackendService_ExecuteRaftGraphRead_FullMethodName:                 true,
		clusterpb.ClusterBackendService_ExecuteRaftSemanticRead_FullMethodName:              true,
		clusterpb.ClusterBackendService_ExecuteRaftAutomationRuntimeRead_FullMethodName:     true,
		clusterpb.ClusterBackendService_ForwardClientRequest_FullMethodName:                 true,
		clusterpb.ClusterBackendService_GetLocalGraphConsistency_FullMethodName:             true,
		clusterpb.ClusterBackendService_CheckLocalBackupReadiness_FullMethodName:            true,
		clusterpb.ClusterBackendService_AcquireLocalBackupQuiesce_FullMethodName:            true,
		clusterpb.ClusterBackendService_ReleaseLocalBackupQuiesce_FullMethodName:            true,
		clusterpb.ClusterBackendService_AcquireLocalRaftBackupFreeze_FullMethodName:         true,
		clusterpb.ClusterBackendService_ReleaseLocalRaftBackupFreeze_FullMethodName:         true,
		clusterpb.ClusterBackendService_CreateLocalBackupArchive_FullMethodName:             true,
	}
}

func (s *Server) Addr() string {
	if s == nil || s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *Server) Serve() error {
	if s == nil {
		return fmt.Errorf("server is nil")
	}
	s.servingOnce.Do(func() { close(s.serving) })
	if s.logger != nil {
		s.logger.Info("grpc server listening", "addr", s.Addr())
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer s.stopHealth()
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.readiness.Run(ctx)
	}()
	defer func() { cancel(); <-done }()
	if s.healthHTTP != nil {
		go func() {
			if s.logger != nil {
				s.logger.Info("health server listening", "addr", s.healthListener.Addr().String())
			}
			if err := s.healthHTTP.Serve(s.healthListener); err != nil && !errors.Is(err, http.ErrServerClosed) && s.logger != nil {
				s.logger.Error("health server stopped with error", "error", err)
			}
		}()
	}
	if err := s.grpcServer.Serve(s.listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

func (s *Server) Stop() {
	if s == nil || s.grpcServer == nil {
		return
	}
	s.stopHealth()
	s.grpcServer.Stop()
}

func (s *Server) GracefulStop() {
	if s == nil || s.grpcServer == nil {
		return
	}
	s.stopHealth()
	if s.transactions != nil {
		// Clients may already have an open transaction but still be staging
		// work, or their commit may still be crossing from ingress to home.
		// Refuse new write transactions before giving that work a bounded
		// chance to reach commit. Keep forwarding and Raft RPCs open.
		s.transactions.StopWriteTransactionAdmission()
		time.Sleep(gracefulTransactionHandoffWait)

		// gRPC's graceful stop rejects new streams, including the unary Raft
		// messages on this listener. Let admitted commits finish while those
		// messages can still arrive, then let gRPC flush the handler replies.
		select {
		case <-s.transactions.BeginCommitDrain():
		case <-time.After(gracefulCommitDrainWait):
			if s.logger != nil {
				s.logger.Warn("commit drain deadline reached; continuing gRPC shutdown")
			}
		}
	}
	if s.stopSemanticDirtyWork != nil {
		// A peer may still be processing dirty work here and waiting on a
		// semantic Raft mutation. Release that wait before closing peer RPCs.
		s.stopSemanticDirtyWork()
	}
	if s.raftGroups != nil {
		// BeginTransaction and strong reads can still be waiting on ReadIndex.
		// Fail those barriers closed before gRPC stops accepting the peer RPCs
		// that would answer them. Do not stop Raft apply here.
		s.raftGroups.StopReadBarriers()
	}
	s.grpcServer.GracefulStop()
}

func (s *Server) stopHealth() {
	if s.healthHTTP != nil {
		_ = s.healthHTTP.Close()
		_ = s.healthListener.Close()
	}
}

func LoadTLSConfig(certFile string, keyFile string, clientCAFile string, requireClientCert bool) (*tls.Config, error) {
	if certFile == "" && keyFile == "" && clientCAFile == "" && !requireClientCert {
		return nil, nil
	}
	if certFile == "" || keyFile == "" {
		return nil, fmt.Errorf("server TLS cert and key files are required")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load server TLS key pair: %w", err)
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}
	if clientCAFile != "" {
		raw, err := os.ReadFile(clientCAFile)
		if err != nil {
			return nil, fmt.Errorf("read client CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(raw) {
			return nil, fmt.Errorf("client CA file contains no PEM certificates")
		}
		cfg.ClientCAs = pool
		if requireClientCert {
			cfg.ClientAuth = tls.RequireAndVerifyClientCert
		} else {
			cfg.ClientAuth = tls.VerifyClientCertIfGiven
		}
	}
	return cfg, nil
}

func Start(ctx context.Context, cfg Config, opts ...grpc.ServerOption) (*Server, <-chan error, error) {
	srv, err := New(cfg, opts...)
	if err != nil {
		return nil, nil, err
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve()
		close(errCh)
	}()
	select {
	case <-srv.serving:
	case err := <-errCh:
		if err == nil {
			err = fmt.Errorf("grpc server stopped before serving")
		}
		return nil, nil, err
	case <-ctx.Done():
		srv.Stop()
		return nil, nil, ctx.Err()
	}
	go func() {
		<-ctx.Done()
		srv.GracefulStop()
	}()
	return srv, errCh, nil
}
