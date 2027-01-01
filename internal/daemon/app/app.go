package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	activitymodel "github.com/myceldb/mycel/internal/activity/model"
	activityservice "github.com/myceldb/mycel/internal/activity/service"
	automationservice "github.com/myceldb/mycel/internal/automation/service"
	backupcore "github.com/myceldb/mycel/internal/backup"
	backupservice "github.com/myceldb/mycel/internal/backup/service"
	blobservice "github.com/myceldb/mycel/internal/blob/service"
	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	"github.com/myceldb/mycel/internal/clustering"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	"github.com/myceldb/mycel/internal/daemon/config"
	"github.com/myceldb/mycel/internal/daemon/logging"
	daemonruntime "github.com/myceldb/mycel/internal/daemon/runtime"
	"github.com/myceldb/mycel/internal/daemon/server"
	"github.com/myceldb/mycel/internal/encryption"
	"github.com/myceldb/mycel/internal/fsperm"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graphnotification "github.com/myceldb/mycel/internal/graph/notification"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	"github.com/myceldb/mycel/internal/graph/writetrace"
	identityauth "github.com/myceldb/mycel/internal/identity/auth"
	identityservice "github.com/myceldb/mycel/internal/identity/service"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	inferenceservice "github.com/myceldb/mycel/internal/inference/service"
	projection "github.com/myceldb/mycel/internal/projection"
	queryengine "github.com/myceldb/mycel/internal/query/engine"
	retrievalsecurity "github.com/myceldb/mycel/internal/retrieval/security"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	lexicalruntime "github.com/myceldb/mycel/internal/search/lexical/runtime"
	lexicalservice "github.com/myceldb/mycel/internal/search/lexical/service"
	profileservice "github.com/myceldb/mycel/internal/search/profile/service"
	semanticmaintenance "github.com/myceldb/mycel/internal/semantic/maintenance"
	daemonsemantic "github.com/myceldb/mycel/internal/semantic/service"
	sessionservice "github.com/myceldb/mycel/internal/session/service"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
	usageservice "github.com/myceldb/mycel/internal/usage/service"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const LogFilename = "myceld.log"

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func ensureFreshEncryptedDeploymentMarker(cfg config.Config) error {
	dataDir := cfg.DataDir
	marker := encryptionMarkerPath(dataDir)
	if _, err := os.Stat(marker); err == nil {
		return nil
	} else if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("check encryption marker: %w", err)
	}
	for _, path := range encryptionPlaintextConflictPaths(cfg) {
		if _, err := os.Stat(path); err == nil {
			return fmt.Errorf("encryption at rest is enabled but existing plaintext artifact path %q has no encryption marker; create a fresh encrypted deployment", path)
		} else if err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("check plaintext artifact path %q: %w", path, err)
		}
	}
	if err := os.MkdirAll(filepath.Dir(marker), fsperm.PrivateDir); err != nil {
		return fmt.Errorf("create encryption metadata directory: %w", err)
	}
	if err := os.WriteFile(marker, []byte("{\"version\":1,\"mode\":\"enabled\"}\n"), fsperm.PrivateFile); err != nil {
		return fmt.Errorf("write encryption marker: %w", err)
	}
	return nil
}

func encryptionMarkerPath(dataDir string) string {
	return filepath.Join(dataDir, "meta", "encryption", "at_rest.json")
}

func encryptionPlaintextConflictPaths(cfg config.Config) []string {
	dataDir := cfg.DataDir
	paths := []string{
		filepath.Join(dataDir, "wal"),
		filepath.Join(dataDir, "graph"),
		filepath.Join(dataDir, "blob"),
		filepath.Join(dataDir, "blobs"),
		filepath.Join(dataDir, "backup"),
		filepath.Join(dataDir, "backups"),
		filepath.Join(dataDir, "search"),
		filepath.Join(dataDir, "semantic"),
		filepath.Join(dataDir, "automation"),
		filepath.Join(dataDir, "meta", "raft"),
	}
	if walDir := strings.TrimSpace(cfg.WAL.Dir); walDir != "" {
		paths = append(paths, walDir)
	}
	return paths
}

func Run(ctx context.Context) int {
	cfg, err := config.LoadFromEnv()
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld config error: %v\n", err)
		return 2
	}
	rt, err := Initialize(ctx, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: %v\n", err)
		return 1
	}
	defer func() { _ = rt.Close() }()

	principalService, ok := daemonruntime.ServiceAs[*identityservice.PrincipalModule](rt, identityservice.PrincipalModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: identity service is not registered\n")
		return 1
	}
	serverCtx, stopServer := context.WithCancel(ctx)
	spaceService, ok := daemonruntime.ServiceAs[*spaceservice.Module](rt, spaceservice.ModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: space service is not registered\n")
		return 1
	}
	sessionService, ok := daemonruntime.ServiceAs[*sessionservice.Module](rt, sessionservice.ModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: session service is not registered\n")
		return 1
	}
	graphService, ok := daemonruntime.ServiceAs[*graphservice.Module](rt, graphservice.ModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: graph service is not registered\n")
		return 1
	}
	graphNotificationService, ok := daemonruntime.ServiceAs[*graphnotification.Module](rt, graphnotification.ModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: graph change notification service is not registered\n")
		return 1
	}
	blobService, ok := daemonruntime.ServiceAs[*blobservice.Module](rt, blobservice.ModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: blob service is not registered\n")
		return 1
	}
	semanticService, ok := daemonruntime.ServiceAs[*daemonsemantic.Module](rt, daemonsemantic.ModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: semantic service is not registered\n")
		return 1
	}
	lexicalService, ok := daemonruntime.ServiceAs[*lexicalservice.Module](rt, lexicalservice.ModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: lexical search service is not registered\n")
		return 1
	}
	schemaService, ok := daemonruntime.ServiceAs[*schemaservice.Module](rt, schemaservice.ModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: schema service is not registered\n")
		return 1
	}
	automationService, ok := daemonruntime.ServiceAs[*automationservice.Module](rt, automationservice.ModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: automation service is not registered\n")
		return 1
	}
	activityService, ok := daemonruntime.ServiceAs[*activityservice.Module](rt, activityservice.ModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: activity service is not registered\n")
		return 1
	}
	backupService, ok := daemonruntime.ServiceAs[*backupservice.Module](rt, backupservice.ModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: backup service is not registered\n")
		return 1
	}
	usageService, ok := daemonruntime.ServiceAs[*usageservice.Module](rt, usageservice.ModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: usage service is not registered\n")
		return 1
	}
	tlsConfig, err := server.LoadTLSConfig(cfg.TLSCertFile, cfg.TLSKeyFile, cfg.TLSClientCAFile, cfg.TLSRequireClientCert)
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld TLS config error: %v\n", err)
		return 1
	}
	phase4Services, ok := daemonruntime.ServiceAs[*phase4DataServices](rt, phase4DataServicesModuleName)
	if !ok || phase4Services.tokens == nil || phase4Services.embeddings == nil || phase4Services.derived == nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: phase 4 embedding and derived data services are not registered\n")
		return 1
	}
	tokenManager := phase4Services.tokens
	inferenceService, ok := daemonruntime.ServiceAs[*inferenceservice.Module](rt, inferenceservice.ModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: inference service is not registered\n")
		return 1
	}
	catalogService, ok := daemonruntime.ServiceAs[*catalogservice.Module](rt, catalogservice.ModuleName)
	if !ok {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: catalog service is not registered\n")
		return 1
	}
	embeddingService := phase4Services.embeddings
	derivedDataService := phase4Services.derived
	phase5Services, ok := daemonruntime.ServiceAs[*phase5IndexServices](rt, phase5IndexServicesModuleName)
	if !ok || phase5Services.indexes == nil || phase5Services.storage == nil || phase5Services.worker == nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: phase 5 index services are not registered\n")
		return 1
	}
	schemaBackfillWorker, ok := daemonruntime.ServiceAs[*schemaservice.SchemaBackfillWorker](rt, schemaservice.SchemaBackfillWorkerModuleName)
	if !ok || schemaBackfillWorker == nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: schema backfill worker is not registered\n")
		return 1
	}
	retrievalSecurity, err := retrievalsecurity.NewPrincipalController(principalService, spaceService, spaceService, graphService, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: retrieval security: %v\n", err)
		return 1
	}
	lexicalSecurity, err := retrievalsecurity.NewPrincipalController(principalService, spaceService, spaceService, graphService, retrievalEntityAuthorizer{graph: graphService, domains: spaceService})
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: lexical retrieval security: %v\n", err)
		return 1
	}
	retrievalManager, err := retrievalservice.New(phase5Services.indexes, phase5Services.storage, retrievalservice.GraphPopulationSource{Graph: graphService}, catalogService, retrievalSecurity, nil, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: retrieval service: %v\n", err)
		return 1
	}
	lexicalRegistry := lexicalruntime.NewRegistry()
	lexicalRuntime, err := lexicalruntime.New(lexicalRegistry)
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: lexical retrieval runtime: %v\n", err)
		return 1
	}
	if err := retrievalManager.ConfigureLexicalRuntime(lexicalRuntime); err != nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: configure lexical retrieval runtime: %v\n", err)
		return 1
	}
	nativeLexical, err := newNativeLexicalRuntimeService(cfg.DataDir, lexicalRegistry, phase5Services.indexes, phase5Services.buildScopes, graphService, lexicalSecurity, rt.Encryption, phase5Services.maintenance, rt.Logger)
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: native lexical registration: %v\n", err)
		return 1
	}
	phase5Services.activationReady.SetLexicalReadiness(nativeLexical)
	if err := nativeLexical.Start(serverCtx); err != nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: start native lexical registration: %v\n", err)
		return 1
	}
	defer nativeLexical.Close()
	lexicalCutover := lexicalService.CutoverController()
	if lexicalCutover == nil {
		fmt.Fprintln(os.Stderr, "myceld initialization failed: lexical cutover authority is unavailable")
		return 1
	}
	queryEmbeddings, err := retrievalservice.NewQueryEmbeddingResolver(embeddingDefinitionResolver{schema: schemaService}, catalogService, inferenceService)
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: query embedding resolver: %v\n", err)
		return 1
	}
	retrievalContinuations, err := retrievalservice.NewRetrievalContinuationManager(sessionService)
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: retrieval continuations: %v\n", err)
		return 1
	}
	searchProfiles, err := profileservice.New(graphService, profileservice.NewInferenceDependencyResolver(inferenceService), nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: search profiles: %v\n", err)
		return 1
	}
	retrievalStorage, err := initializeRetrievalStorage(cfg.DataDir, graphService, lexicalService, backupService, rt.Quiesce)
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: retrieval storage: %v\n", err)
		return 1
	}
	distributedCutover := strings.EqualFold(strings.TrimSpace(cfg.Mode), "mesh") || (cfg.Cluster.RaftRuntimeConfigured() && cfg.Cluster.RaftNodeCount > 1) || len(cfg.Cluster.RaftNodeAddrs) > 1
	cutoverOperator, err := startLexicalCutoverOperator(serverCtx, cfg.DataDir, lexicalCutover, nativeLexical, lexicalService, graphService, rt.Quiesce, distributedCutover, rt.Logger)
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld initialization failed: lexical cutover operator: %v\n", err)
		return 1
	}
	defer cutoverOperator.Close()
	var startupGate *quiesce.Gate
	var startupLease quiesce.Lease
	if cfg.Cluster.RaftRuntimeConfigured() {
		startupGate = quiesce.NewGate("daemon-startup")
		startupLease, err = startupGate.Quiesce(serverCtx, quiesce.Request{Reason: "consensus-backed startup bootstrap", Mode: quiesce.ModeStartup, Source: "daemon-startup"})
		if err != nil {
			fmt.Fprintf(os.Stderr, "myceld startup gate failed: %v\n", err)
			return 1
		}
		defer func() {
			if startupLease != nil {
				_ = startupLease.Release(context.Background())
			}
		}()
	}
	grpcServer, grpcErrCh, err := server.Start(serverCtx, server.Config{Addr: cfg.GRPCAddr, HealthAddr: cfg.HealthAddr, DataDir: cfg.DataDir, PrincipalManager: principalService, ActivityManager: activityService, BackupManager: backupService, UsageManager: usageService, UsageAdmissionManager: usageService, SpaceManager: spaceService, SessionManager: sessionService, GraphManager: graphService, GraphChangeManager: graphNotificationService, BlobManager: blobService, CatalogManager: catalogService, InferenceManager: inferenceService, SemanticManager: semanticService, LexicalManager: lexicalService, SchemaManager: schemaService, AutomationManager: automationService, EmbeddingManager: embeddingService, DerivedDataManager: derivedDataService, IndexManager: phase5Services.indexes, SearchProfileManager: searchProfiles, RetrievalStorageManager: retrievalStorage, IndexStorage: phase5Services.storage, IndexWorker: phase5Services.worker, SchemaBackfillWorker: schemaBackfillWorker, MaintenanceScheduler: phase5Services.maintenance, RetrievalManager: retrievalManager, QueryEmbeddingResolver: queryEmbeddings, RetrievalContinuations: retrievalContinuations, LexicalCutover: lexicalCutover, TokenManager: tokenManager, Logger: rt.Logger, TLSConfig: tlsConfig, BackendClient: rt.BackendClient, Quiesce: rt.Quiesce, StartupGate: startupGate, ClusteringManager: rt.ClusterManager, ClusteringServer: rt.ClusterManager.BackendService(), WALStatus: rt.WAL, WALCheckpoint: rt.WALCheckpoint, SearchConfig: cfg.Search, ClusterConfig: cfg.Cluster, RaftGroups: rt.RaftGroups, RaftTransportDiagnostics: rt.RaftTransportDiagnostics, ForwardingConnPool: rt.ForwardingConnPool})
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld API startup failed: %v\n", err)
		return 1
	}
	defer stopServer()
	if startupLease != nil {
		if err := completeAuthoritativeBootstrap(serverCtx, cfg, inferenceService, schemaService, principalService, rt.Logger); err != nil {
			fmt.Fprintf(os.Stderr, "myceld authoritative bootstrap failed: %v\n", err)
			return 1
		}
		if err := startupLease.Release(serverCtx); err != nil {
			fmt.Fprintf(os.Stderr, "myceld startup gate release failed: %v\n", err)
			return 1
		}
		startupLease = nil
	}
	workerSessionID, err := configureSchemaBackfillWorkerAuth(serverCtx, principalService, schemaBackfillWorker)
	if err != nil {
		fmt.Fprintf(os.Stderr, "myceld schema backfill authentication setup failed: %v\n", err)
		return 1
	}
	defer func() {
		_ = principalService.RevokePrincipalSession(context.Background(), principalservice.ServicePrincipalManagedGeneration, workerSessionID)
	}()

	rt.Logger.Info("daemon ready", "grpc_addr", grpcServer.Addr())
	_ = activityService.Emit(context.Background(), activitymodel.SeverityInfo, activitymodel.CategoryLifecycle, "daemon.started", "Daemon started", nil)
	if rt.ClusterManager != nil {
		_ = rt.ClusterManager.Start(serverCtx)
	}
	logRuntimeConfiguration(rt.Logger, cfg, rt.LogPath, grpcServer.Addr())
	waitForShutdown(ctx, rt.Logger)
	stopServer()
	if err := <-grpcErrCh; err != nil {
		rt.Logger.Error("grpc server stopped with error", "error", err)
		return 1
	}
	_ = activityService.Emit(context.Background(), activitymodel.SeverityInfo, activitymodel.CategoryLifecycle, "daemon.stopped", "Daemon stopped", nil)
	rt.Logger.Info("daemon shutdown complete")
	return 0
}

const (
	authoritativeBootstrapRetryWindow    = 30 * time.Second
	authoritativeBootstrapAttemptTimeout = 3 * time.Second
	authoritativeBootstrapRetryDelay     = 100 * time.Millisecond
)

func configureSchemaBackfillWorkerAuth(ctx context.Context, principalService *identityservice.PrincipalModule, worker *schemaservice.SchemaBackfillWorker) (string, error) {
	if principalService == nil || worker == nil {
		return "", errors.New("schema backfill authentication dependencies are unavailable")
	}
	principal, err := principalService.GetPrincipal(ctx, principalservice.ServicePrincipalManagedGeneration)
	if err != nil {
		return "", fmt.Errorf("resolve managed generation principal: %w", err)
	}
	_, session, err := principalService.CreateAuthSession(ctx, principal, identityauth.RefreshSessionMetadata{ClientName: "myceld-schema-backfill"}, 32, 365*24*time.Hour, 365*24*time.Hour)
	if err != nil {
		return "", fmt.Errorf("create managed generation worker session: %w", err)
	}
	workerPrincipal := daemonauth.Principal{Kind: daemonauth.PrincipalKindService, PrincipalID: principal.ID, AuthSessionID: session.ID.String(), Username: principal.Username, CreatedAt: principal.CreatedAt}
	worker.WithContextProvider(func(runCtx context.Context) context.Context {
		return daemonauth.ContextWithPrincipal(runCtx, workerPrincipal)
	})
	return session.ID.String(), nil
}

func completeAuthoritativeBootstrap(ctx context.Context, cfg config.Config, inferenceService *inferenceservice.Module, schemaService *schemaservice.Module, principalService *identityservice.PrincipalModule, logger *slog.Logger) error {
	clustered := cfg.Cluster.RaftRuntimeConfigured()
	if err := retryAuthoritativeBootstrapStep(ctx, clustered, "migrate authoritative inference resources", authoritativeBootstrapRetryWindow, authoritativeBootstrapAttemptTimeout, func(attemptCtx context.Context) error {
		report, err := inferenceService.MigrateLegacyInferenceResources(attemptCtx, nil)
		if err != nil {
			logLegacyInferenceMigrationBlockers(logger, report)
		}
		return err
	}); err != nil {
		return err
	}
	if err := retryAuthoritativeBootstrapStep(ctx, clustered, "migrate authoritative domain schemas", authoritativeBootstrapRetryWindow, authoritativeBootstrapAttemptTimeout, schemaService.MigrateLegacyDomainSchemas); err != nil {
		return err
	}
	return retryAuthoritativeBootstrapStep(ctx, clustered, "ensure bootstrap principals", authoritativeBootstrapRetryWindow, authoritativeBootstrapAttemptTimeout, func(attemptCtx context.Context) error {
		return principalService.EnsureBootstrapPrincipals(attemptCtx, cfg.Mode, cfg.BootstrapAdminUsername, cfg.BootstrapAdminPassword, logger)
	})
}

func retryAuthoritativeBootstrapStep(ctx context.Context, clustered bool, name string, retryWindow, attemptTimeout time.Duration, step func(context.Context) error) error {
	deadline := time.Now().Add(retryWindow)
	for {
		attemptCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		err := step(attemptCtx)
		cancel()
		if err == nil {
			return nil
		}
		code := status.Code(err)
		retryable := code == codes.Unavailable || code == codes.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded)
		if !clustered || !retryable {
			return fmt.Errorf("%s: %w", name, err)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s: timed out waiting for the system-Raft leader: %w", name, err)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", name, ctx.Err())
		case <-time.After(authoritativeBootstrapRetryDelay):
		}
	}
}

func automationGraphConsumerSpec() graphnotification.ConsumerSpec {
	return graphnotification.ConsumerSpec{
		ConsumerName: "automation",
		Filter:       graphchange.Filter{EventTypes: []graphchange.ChangeType{graphchange.ChangeTypeNodeCreated, graphchange.ChangeTypeNodeUpdated}},
		Projection:   graphchange.Projection{IncludeRevision: true, IncludeOrigin: true, IncludeNewNodeSnapshot: true, IncludeOldNodeSnapshot: true},
		Lossless:     true,
	}
}

func Initialize(ctx context.Context, cfg config.Config) (*daemonruntime.Runtime, error) {
	cfg = cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	// The shared listener serves peer RPCs too. Use one peer client policy for
	// every subsystem, and load its trust material before allocating storage.
	peerClient := backend.Client{AuthToken: cfg.Cluster.BackendAuthToken}
	if strings.TrimSpace(cfg.TLSCertFile) != "" {
		var err error
		peerClient, err = backend.NewTLSClient(cfg.Cluster.BackendAuthToken, strings.TrimSpace(cfg.Cluster.PeerTLSCAFile), strings.TrimSpace(cfg.Cluster.PeerTLSCertFile), strings.TrimSpace(cfg.Cluster.PeerTLSKeyFile))
		if err != nil {
			return nil, err
		}
	}
	dataDirCreated, err := fsperm.EnsureDir(cfg.DataDir, fsperm.PrivateDir)
	if err != nil {
		return nil, fmt.Errorf("ensure data directory: %w", err)
	}
	logDir := filepath.Join(cfg.DataDir, "log")
	logDirCreated, err := fsperm.EnsureDir(logDir, fsperm.PrivateDir)
	if err != nil {
		return nil, fmt.Errorf("ensure log directory: %w", err)
	}
	logPath := filepath.Join(logDir, LogFilename)
	configuredLogger, err := logging.Configure(logging.Config{Level: cfg.LogLevel, Format: cfg.LogFormat, Path: logPath, MaxBytes: cfg.LogMaxBytes, MaxFiles: cfg.LogMaxFiles})
	if err != nil {
		return nil, err
	}
	logger := configuredLogger.Logger
	logger.Info("daemon startup begins", "data_dir", cfg.DataDir, "mode", cfg.Mode)
	logger.Info("data directory ready", "path", cfg.DataDir, "created", dataDirCreated)
	logger.Info("log directory ready", "path", logDir, "created", logDirCreated)
	enc, err := encryption.NewService(ctx, cfg.Encryption)
	if err != nil {
		return nil, fmt.Errorf("initialize encryption at rest: %w", err)
	}
	if enc.Enabled() {
		if err := ensureFreshEncryptedDeploymentMarker(cfg); err != nil {
			return nil, err
		}
		keyID, _ := enc.ActiveKeyID(ctx)
		logger.Info("encryption at rest enabled", "provider", enc.ProviderID(), "active_key_id", keyID)
	} else {
		logger.Warn("encryption at rest disabled", "mode", cfg.Encryption.NormalizedMode())
	}

	rt := daemonruntime.New(cfg, logger, logPath, configuredLogger.Close)
	rt.BackendClient = peerClient
	rt.Encryption = enc
	clusterManager, err := clustering.NewManager(ctx, clustering.Options{DataDir: cfg.DataDir, NodeName: cfg.NodeName, ClusterName: cfg.Cluster.Name, BackendAdvertiseAddr: cfg.Cluster.BackendAdvertiseAddr, BackendClient: peerClient, RaftMode: cfg.Cluster.RaftRuntimeConfigured(), RaftLocalNodeID: uint64(cfg.Cluster.RaftLocalNodeID), RaftNodeCount: cfg.Cluster.RaftNodeCount}, logger)
	if err != nil {
		_ = rt.Close()
		return nil, fmt.Errorf("initialize clustering: %w", err)
	}
	rt.ClusterManager = clusterManager
	if rt.RaftRouter != nil {
		clusterManager.SetBackendRaftRouter(rt.RaftRouter)
	}
	identity := clusterManager.Identity()
	rt.NodeIdentity = &identity
	rt.NodeState = clusterManager.State()
	if reg := clusterManager.Registration(); reg != nil {
		reg.Interval = cfg.Cluster.DiscoveryInterval
	}
	logger.Info("clustering ready", "node_id", identity.NodeID, "node_name", identity.NodeName, "cluster_id", identity.ClusterID, "cluster_name", identity.ClusterName, "node_state", rt.NodeState, "backend_advertise_addr", identity.BackendAdvertiseAddr)
	if cfg.WAL.Enabled {
		walDir := cfg.WAL.Dir
		if walDir == "" {
			walDir = filepath.Join(cfg.DataDir, "wal")
		}
		walManager, err := wal.Open(ctx, wal.Options{Dir: walDir, SegmentBytes: cfg.WAL.SegmentBytes, Encryption: enc})
		if err != nil {
			_ = rt.Close()
			return nil, fmt.Errorf("open wal: %w", err)
		}
		rt.WAL = walManager
		progress := wal.NewFileProgressStore(filepath.Join(cfg.DataDir, "meta", "wal", "progress.json"))
		rt.WALProgress = progress
		rt.WALCheckpoint = wal.NewCheckpointStore(filepath.Join(cfg.DataDir, "meta", "wal", "checkpoint.json"))
		rt.WALRecovery = wal.NewRecovery(walManager, rt.WALRegistry, progress)
		rt.WALWaiter = rt.WALRecovery.Waiter()
		logger.Info("wal ready", "path", walDir, "last_committed_lsn", walManager.LastCommittedLSN())
	}
	principalService := identityservice.NewPrincipalManager()
	activityService := activityservice.NewModule()
	catalogService := catalogservice.NewModule()
	spaceService := spaceservice.NewModule().WithPrincipalAuthorizer(principalService)
	sessionService := sessionservice.NewModule()
	schemaService := schemaservice.NewModule("")
	graphService := graphservice.NewModule().WithCheckpointPolicy(graphservice.CheckpointPolicyConfig{Enabled: cfg.GraphCheckpoint.AutoEnabled, Interval: cfg.GraphCheckpoint.AutoInterval, RevisionThreshold: uint64(cfg.GraphCheckpoint.AutoRevisions), Timeout: cfg.GraphCheckpoint.AutoTimeout}).WithTransactionLimits(graphservice.GraphTransactionLimits{
		MaxOperations:   int32(cfg.GraphTransaction.MaxOperations),
		MaxCommandBytes: cfg.GraphTransaction.MaxCommandBytes,
		MaxStagedBytes:  int64(cfg.GraphTransaction.MaxStagedBytes),
		MaxAge:          cfg.GraphTransaction.MaxAge,
	})
	graphService.SetTransactionValidator(sessionService)
	graphService.SetSchemaValidator(schemaService)
	graphNotificationService := graphnotification.NewModule()
	inferenceService := inferenceservice.NewModule().WithPrincipalStatusChecker(principalService)
	automationService := automationservice.NewModule("").WithGraphRuntime(sessionService, graphService).WithQueryEngine(queryengine.New(queryengine.Ports{Entities: graphService, Traversals: graphService, Indexes: graphService, Catalog: schemaService, Mutations: graphService})).WithSchemaReader(schemaService).WithInferenceInvoker(inferenceService).WithWorkerConfig(automationservice.WorkerConfig{Enabled: cfg.Automation.WorkerEnabled, Interval: cfg.Automation.WorkerInterval, BatchSize: cfg.Automation.WorkerBatchSize, MaxInputTokens: cfg.Automation.MaxInputTokens, MaxOutputTokens: cfg.Automation.MaxOutputTokens, Concurrency: cfg.Automation.WorkerConcurrency})
	usageService := usageservice.NewModule()
	graphService.WithUsageAccounting(usageService)
	blobService := blobservice.NewModule(graphService, blobservice.Config{
		Backend:                     cfg.Blob.Backend,
		ObjectStoreProvider:         cfg.Blob.ObjectStoreProvider,
		S3Bucket:                    cfg.Blob.S3Bucket,
		S3Prefix:                    cfg.Blob.S3Prefix,
		S3Region:                    cfg.Blob.S3Region,
		S3KMSKeyID:                  cfg.Blob.S3KMSKeyID,
		S3EndpointURL:               cfg.Blob.S3EndpointURL,
		S3ForcePathStyle:            cfg.Blob.S3ForcePathStyle,
		ObjectStoreCredentialRef:    cfg.Blob.ObjectStoreCredentialRef,
		ObjectStoreBackupPolicyRef:  cfg.Blob.ObjectStoreBackupPolicyRef,
		ObjectStoreRecoveryPointRef: cfg.Blob.ObjectStoreRecoveryPointRef,
	}).WithUsageAccounting(usageService)
	usageService.WithReconciliationProviders(graphService, blobService)
	automationService.WithBlobReader(blobService)
	inferenceService.SetSecretResolver(inferenceservice.NewEnvelopeSecretResolver(enc))
	lexicalService := lexicalservice.NewModule()
	if cfg.Cluster.RaftRuntimeConfigured() && cfg.Cluster.RaftNodeCount > 1 {
		if err := lexicalService.ConfigureReplicatedCutover(consensus.NodeID(cfg.Cluster.RaftLocalNodeID), uint64(cfg.Cluster.RaftNodeCount)); err != nil {
			_ = rt.Close()
			return nil, fmt.Errorf("configure replicated lexical cutover: %w", err)
		}
	}
	semanticService := daemonsemantic.NewModule(daemonsemantic.Config{
		SchemaReader:        schemaService,
		GraphReader:         graphService,
		GraphRevisionReader: graphService,
		InferenceInvoker:    inferenceService,
		InferenceProjection: inferenceService,
		MaintenanceConfig: daemonsemantic.MaintenanceConfig{
			Enabled:                    cfg.SemanticMaintenance.Enabled,
			DirtyCooldown:              cfg.SemanticMaintenance.DirtyCooldown,
			AnalyzerInterval:           cfg.SemanticMaintenance.AnalyzerInterval,
			WorkerInterval:             cfg.SemanticMaintenance.WorkerInterval,
			WorkerCount:                cfg.SemanticMaintenance.WorkerCount,
			MaxBatchSize:               cfg.SemanticMaintenance.MaxBatchSize,
			MaxConcurrentProviderCalls: cfg.SemanticMaintenance.MaxConcurrentProviderCalls,
			MaxRequestsPerMinute:       cfg.SemanticMaintenance.MaxRequestsPerMinute,
			MaxTokensPerMinute:         cfg.SemanticMaintenance.MaxTokensPerMinute,
			ProviderDefaults: daemonsemantic.ThrottleConfig{
				MaxConcurrentCalls:   cfg.SemanticMaintenance.ProviderDefaults.MaxConcurrentCalls,
				MaxRequestsPerMinute: cfg.SemanticMaintenance.ProviderDefaults.MaxRequestsPerMinute,
				MaxTokensPerMinute:   cfg.SemanticMaintenance.ProviderDefaults.MaxTokensPerMinute,
			},
			CredentialDefaults: daemonsemantic.ThrottleConfig{
				MaxConcurrentCalls:   cfg.SemanticMaintenance.CredentialDefaults.MaxConcurrentCalls,
				MaxRequestsPerMinute: cfg.SemanticMaintenance.CredentialDefaults.MaxRequestsPerMinute,
				MaxTokensPerMinute:   cfg.SemanticMaintenance.CredentialDefaults.MaxTokensPerMinute,
			},
		},
	})
	semanticService.WithAuthorizationRevisionSink(automationService).WithUsageSpaceCatalog(spaceService)
	usageService.WithSemanticUsageReader(semanticService)
	phase4Services, err := newPhase4DataServices(cfg, spaceService, graphService, schemaService, catalogService)
	if err != nil {
		_ = rt.Close()
		return nil, fmt.Errorf("configure phase 4 embedding and derived data services: %w", err)
	}
	continuationKey, err := phase4Services.tokens.DeriveKey("retrieval-continuation-state-v1")
	if err != nil {
		_ = rt.Close()
		return nil, fmt.Errorf("derive retrieval continuation key: %w", err)
	}
	sessionService.WithContinuationKey(continuationKey)
	phase5Services, err := newPhase5IndexServices(graphService, catalogService, principalService, indexBuildScopeLister{spaces: spaceService})
	if err != nil {
		_ = rt.Close()
		return nil, fmt.Errorf("configure phase 5 index catalog service: %w", err)
	}
	backfillLeaders := schemaBackfillLeaderGate{graph: graphService}
	embeddingBackfills := &schemaBackfillEmbeddingExecutor{derived: phase4Services.derived, embeddings: phase4Services.embeddings, inference: inferenceService, actions: schemaService, spaces: spaceService, leaders: backfillLeaders}
	schemaBackfillWorker := schemaservice.NewSchemaBackfillWorker(schemaservice.SchemaBackfillWorkerConfig{Enabled: true, Interval: 5 * time.Second, LeaseDuration: 30 * time.Second, RetryDelay: 30 * time.Second, BatchSize: 100, WorkerID: identity.NodeID}, schemaService, schemaBackfillScopeLister{spaces: spaceService}, backfillLeaders, schemaBackfillExecutor{graph: schemaBackfillGraphExecutor{graph: graphService}, embedding: embeddingBackfills})
	catalogClaimReconciler := catalogservice.NewClaimReconciler(catalogservice.ClaimReconcilerConfig{Enabled: true, Interval: 5 * time.Second}, catalogService, catalogClaimRootReader{schema: schemaService, inference: inferenceService})
	inferenceAttemptReconciler := inferenceservice.NewInferenceAttemptReconciler(inferenceservice.InferenceAttemptReconcilerConfig{Enabled: true, Interval: 5 * time.Second, BatchSize: 100}, inferenceService)
	if cfg.Cluster.RaftRuntimeConfigured() {
		rt.ProjectionRegistries = projection.NewRegistryManager(uint32(cfg.Cluster.RaftPartitionCount))
		semanticService.WithProjectionRegistryManager(rt.ProjectionRegistries)
		lexicalService.WithProjectionRegistryManager(rt.ProjectionRegistries)
		graphService.WithProjectionRegistryManager(rt.ProjectionRegistries)
	}
	inferenceService.WithAuthorizationRevisionSource(semanticService)
	backupService := backupservice.NewModule(backupservice.Config{
		Enabled:                cfg.Backup.Enabled,
		BackupDir:              cfg.Backup.BackupDir,
		Interval:               cfg.Backup.Interval,
		RetentionCount:         cfg.Backup.RetentionCount,
		IncludeLogs:            cfg.Backup.IncludeLogs,
		Compression:            cfg.Backup.Compression,
		QuiesceDrainTimeout:    cfg.Backup.QuiesceDrainTimeout,
		BackupTimeout:          cfg.Backup.BackupTimeout,
		RetryAfter:             cfg.Backup.RetryAfter,
		StatusHistoryLimit:     cfg.Backup.StatusHistoryLimit,
		AllowReadsDuringBackup: cfg.Backup.AllowReadsDuringBackup,
	}).WithExternalObjectDependencyProvider(blobService)
	if cfg.Backup.KubernetesSnapshotCaptureEnabled {
		provider, err := backupservice.NewInClusterKubernetesSnapshotCaptureProvider(backupservice.KubernetesSnapshotCaptureProviderConfig{
			Namespace:          cfg.Backup.KubernetesRestoreHelperNamespace,
			SnapshotClassName:  cfg.Backup.KubernetesSnapshotClassName,
			SourcePVCTemplate:  cfg.Backup.KubernetesSnapshotSourcePVCTemplate,
			DeleteOnCompletion: cfg.Backup.KubernetesSnapshotDeleteOnCompletion,
		})
		if err != nil {
			_ = rt.Close()
			return nil, fmt.Errorf("configure Kubernetes snapshot capture provider: %w", err)
		}
		backupService.WithClusterSnapshotCaptureProvider(provider)
		logger.Info("Kubernetes snapshot capture provider enabled", "namespace", cfg.Backup.KubernetesRestoreHelperNamespace, "snapshot_class", cfg.Backup.KubernetesSnapshotClassName, "delete_on_completion", cfg.Backup.KubernetesSnapshotDeleteOnCompletion)
	}
	if cfg.Backup.KubernetesRestoreHelperEnabled {
		helper, err := backupservice.NewInClusterKubernetesPVCRestoreHelper(backupservice.KubernetesPVCRestoreHelperConfig{
			Namespace:            cfg.Backup.KubernetesRestoreHelperNamespace,
			HelperImage:          cfg.Backup.KubernetesRestoreHelperImage,
			ServiceAccountName:   cfg.Backup.KubernetesRestoreHelperServiceAccount,
			DeleteOnCompletion:   true,
			ScaleDownStatefulSet: cfg.Backup.KubernetesRestoreScaleDownStatefulSet,
			ProvisionPVCs:        cfg.Backup.KubernetesRestoreProvisionPVCs,
			ReplaceExistingPVCs:  cfg.Backup.KubernetesRestoreReplaceExistingPVCs,
			PVCStorageClassName:  cfg.Backup.KubernetesRestorePVCStorageClassName,
			PVCStorageRequest:    cfg.Backup.KubernetesRestorePVCStorageRequest,
			PVCAccessModes:       cfg.Backup.KubernetesRestorePVCAccessModes,
		})
		if err != nil {
			_ = rt.Close()
			return nil, fmt.Errorf("configure Kubernetes PVC restore helper: %w", err)
		}
		backupService.WithClusterRestorePVCHelper(helper)
		logger.Info("Kubernetes PVC restore helper enabled", "namespace", cfg.Backup.KubernetesRestoreHelperNamespace, "service_account", cfg.Backup.KubernetesRestoreHelperServiceAccount)
	}
	backupService.WithRetrievalEvidenceProvider(func(ctx context.Context) ([]backupcore.RetrievalVectorPoolEvidence, error) {
		graphEvidence, err := graphService.BackupEmbeddingEvidence(ctx)
		if err != nil {
			return nil, err
		}
		out := make([]backupcore.RetrievalVectorPoolEvidence, 0, len(graphEvidence))
		for _, pool := range graphEvidence {
			mapped := backupcore.RetrievalVectorPoolEvidence{SpaceID: pool.SpaceID, DomainID: pool.DomainID, Revision: pool.Revision, PoolIdentitySHA256: pool.PoolIdentitySHA256, MappingCount: pool.MappingCount, ReferencedSegments: pool.ReferencedSegments, PublishedSets: make([]backupcore.EmbeddingSetPublicationEvidence, 0, len(pool.PublishedSets))}
			for _, set := range pool.PublishedSets {
				mapped.PublishedSets = append(mapped.PublishedSets, backupcore.EmbeddingSetPublicationEvidence{SetID: set.SetID, DefinitionVersionID: set.DefinitionVersionID, Generation: set.Generation, State: set.State, SetDigestSHA256: set.SetDigestSHA256, Revision: set.Revision})
			}
			out = append(out, mapped)
		}
		return out, nil
	})
	if rt.ProjectionRegistries != nil {
		backupService.WithProjectionRegistryManager(rt.ProjectionRegistries)
		backupService.WithProjectionArtifactProvider(func(ctx context.Context) ([]projection.ArtifactManifest, error) {
			graphArtifacts, err := graphService.ProjectionArtifactManifests(ctx)
			if err != nil {
				return nil, err
			}
			lexicalArtifacts, err := lexicalService.ProjectionArtifactManifests(ctx)
			if err != nil {
				return nil, err
			}
			semanticArtifacts, err := semanticService.ProjectionArtifactManifests(ctx)
			if err != nil {
				return nil, err
			}
			indexArtifacts, err := phase5Services.ArtifactManifests(ctx)
			if err != nil {
				return nil, err
			}
			artifacts := make([]projection.ArtifactManifest, 0, len(graphArtifacts)+len(lexicalArtifacts)+len(semanticArtifacts)+len(indexArtifacts))
			artifacts = append(artifacts, graphArtifacts...)
			artifacts = append(artifacts, lexicalArtifacts...)
			artifacts = append(artifacts, semanticArtifacts...)
			artifacts = append(artifacts, indexArtifacts...)
			return artifacts, nil
		})
	}
	if err := rt.InitServices(ctx, []daemonruntime.Service{principalService, activityService, catalogService, spaceService, sessionService, schemaService, automationService, usageService, graphService, graphNotificationService, blobService, inferenceService, semanticService, lexicalService, phase4Services, phase5Services, backupService, catalogClaimReconciler, inferenceAttemptReconciler, schemaBackfillWorker}); err != nil {
		_ = rt.Close()
		return nil, err
	}
	schemaService.SetDomainSpaceResolver(spaceService)
	schemaService.SetDomainTransactionAuthority(graphService)
	schemaService.SetEmbeddingTypeAuthority(catalogService)
	schemaService.SetInferenceDefaultAuthority(inferenceService)
	schemaService.SetSchemaClaimAuthority(schemaClaimAuthorityAdapter{catalog: catalogService})
	if err := catalogService.SeedBuiltinsBootstrap(ctx); err != nil {
		_ = rt.Close()
		return nil, fmt.Errorf("seed embedding catalog: %w", err)
	}
	if rt.ClusterManager != nil {
		rt.ClusterManager.SetActivityEmitter(activityService)
	}
	graphService.SetBlobReferenceChecker(blobService)
	graphService.SetAutomationOutputFenceValidator(automationService)
	automationService.WithGraphChangeReplayer(graphNotificationService)
	graphNotificationService.WithLeaderGate(func(ctx context.Context, event graphchange.CommittedEvent) error {
		return graphService.RequireLocalGraphWriteLeader(ctx, event.SpaceID.String())
	})
	if _, err := graphNotificationService.RegisterConsumer(ctx, automationGraphConsumerSpec(), automationService); err != nil {
		_ = rt.Close()
		return nil, err
	}
	if cfg.Cluster.RaftRuntimeConfigured() {
		backupService.PrepareExperimentalRaftMode()
		systemMetadataSM := consensus.NewSystemStateMachine()
		if err := initializeExperimentalRaft(ctx, rt, func() consensus.StateMachine {
			return compositeSystemStateMachine{systemMetadataSM, identityservice.PrincipalRaftStateMachine{Module: principalService}, backupservice.RaftStateMachine{Module: backupService}, catalogservice.RaftStateMachine{Module: catalogService}, daemonsemantic.RaftStateMachine{Module: semanticService, System: true, PartitionCount: uint32(cfg.Cluster.RaftPartitionCount)}, inferenceservice.AuthorizationRaftStateMachine{Module: inferenceService}, lexicalService.CutoverRaftStateMachine()}
		}, func(partitionID uint32) consensus.StateMachine {
			partitionCount := uint32(cfg.Cluster.RaftPartitionCount)
			return compositePartitionStateMachine{
				spaceservice.RaftStateMachine{Module: spaceService, PartitionID: partitionID, PartitionCount: partitionCount},
				schemaservice.RaftStateMachine{Manager: schemaService.SchemaManager, PartitionID: partitionID, PartitionCount: partitionCount},
				graphservice.RaftStateMachine{Module: graphService, PartitionID: partitionID, PartitionCount: partitionCount},
				blobservice.RaftStateMachine{Module: blobService, PartitionID: partitionID, PartitionCount: partitionCount},
				daemonsemantic.RaftStateMachine{Module: semanticService, PartitionID: partitionID, PartitionCount: partitionCount},
				rt.ProjectionRegistries.NewRaftStateMachine(partitionID),
				automationservice.RaftStateMachine{Manager: automationService.AutomationManager, PartitionID: partitionID, PartitionCount: partitionCount},
			}
		}); err != nil {
			_ = rt.Close()
			return nil, err
		}
		spaceService.EnableExperimentalRaft(rt.RaftGroups, consensus.NodeID(cfg.Cluster.RaftLocalNodeID), cfg.Cluster.RaftNodeAddrs, peerClient)
		schemaService.EnableExperimentalRaft(rt.RaftGroups, uint32(cfg.Cluster.RaftPartitionCount))
		graphService.EnableExperimentalRaft(rt.RaftGroups, uint32(cfg.Cluster.RaftPartitionCount))
		graphService.EnableProjectionLifecycle(rt.RaftGroups, consensus.NodeID(cfg.Cluster.RaftLocalNodeID), uint32(cfg.Cluster.RaftPartitionCount))
		graphService.EnableExperimentalRaftNetworking(consensus.NodeID(cfg.Cluster.RaftLocalNodeID), cfg.Cluster.RaftNodeAddrs, peerClient)
		if len(cfg.Cluster.RaftNodeAddrs) > 0 {
			rt.ForwardingConnPool = backend.NewForwardingConnPool(peerClient, cfg.Cluster.RaftNodeAddrs)
			graphService.SetForwardingConnPool(rt.ForwardingConnPool)
		}
		blobService.EnableExperimentalRaft(rt.RaftGroups, uint32(cfg.Cluster.RaftPartitionCount))
		blobService.EnableExperimentalRaftNetworking(consensus.NodeID(cfg.Cluster.RaftLocalNodeID), cfg.Cluster.RaftNodeAddrs, peerClient, identity.ClusterID)
		semanticService.EnableExperimentalRaft(rt.RaftGroups, uint32(cfg.Cluster.RaftPartitionCount))
		lexicalService.EnableExperimentalRaft(rt.RaftGroups, consensus.NodeID(cfg.Cluster.RaftLocalNodeID), uint32(cfg.Cluster.RaftPartitionCount))
		inferenceService.EnableExperimentalAuthorizationRaft(rt.RaftGroups)
		catalogService.EnableExperimentalRaft(rt.RaftGroups)
		semanticService.EnableExperimentalRaftNetworking(consensus.NodeID(cfg.Cluster.RaftLocalNodeID), cfg.Cluster.RaftNodeAddrs, peerClient)
		automationService.EnableExperimentalRaft(rt.RaftGroups, uint32(cfg.Cluster.RaftPartitionCount))
		automationService.EnableExperimentalRaftNetworking(consensus.NodeID(cfg.Cluster.RaftLocalNodeID), cfg.Cluster.RaftNodeAddrs, peerClient)
		backupService.EnableExperimentalRaft(rt.RaftGroups)
		backupService.EnableClusterBackupNetworking(uint64(cfg.Cluster.RaftLocalNodeID), cfg.Cluster.RaftNodeAddrs, peerClient)
		principalService.EnableExperimentalRaft(rt.RaftGroups)
		startSystemMetadataBootstrap(ctx, rt, systemMetadataSM)
	}
	clusterManager.SetBackendBlobPayloadProvider(blobservice.BackendPayloadProvider{Module: blobService})
	clusterManager.SetBackendClusterBackupProvider(backupService)
	clusterManager.SetBackendSpaceReader(spaceService)
	clusterManager.SetBackendGraphReader(graphService)
	clusterManager.SetBackendSemanticReader(semanticService)
	clusterManager.SetBackendAutomationRuntimeReader(automationService)
	if rt.WALRecovery != nil {
		started := time.Now()
		applied, err := rt.WALRecovery.Recover(ctx)
		if err != nil {
			_ = rt.Close()
			return nil, fmt.Errorf("recover wal: %w", err)
		}
		logger.Info("wal recovery complete", "applied_lsn", applied, "last_committed_lsn", rt.WAL.LastCommittedLSN(), "duration", time.Since(started))
	}
	if !cfg.Cluster.RaftRuntimeConfigured() {
		if err := completeAuthoritativeBootstrap(ctx, cfg, inferenceService, schemaService, principalService, logger); err != nil {
			_ = rt.Close()
			return nil, err
		}
	}
	// Local WAL durability and recovery remain active above; clustered operation is Raft-only.
	writeTrace := writetrace.FromEnv()
	semanticSink := graphchange.SinkFunc(func(ctx context.Context, event graphchange.CommittedEvent) error {
		traceStart := time.Now()
		stepStart := time.Now()
		appender, err := semanticService.DirtyEventAppender(ctx, event.SpaceID)
		resolveDuration := time.Since(stepStart)
		appendDuration := time.Duration(0)
		semanticTiming := semanticmaintenance.DirtyEventAppenderTiming{}
		if err == nil {
			stepStart = time.Now()
			semanticTiming, err = appender.OnGraphCommittedWithTiming(ctx, event)
			appendDuration = time.Since(stepStart)
		}
		total := time.Since(traceStart)
		if writeTrace.ShouldLog(total) {
			logger.Info("graph write semantic sink timing",
				"event", "graph_write_semantic_sink_timing",
				"space_id", event.SpaceID.String(),
				"domain_id", event.DomainID.String(),
				"transaction_id", event.TxnID.String(),
				"graph_revision", event.GraphRevision,
				"total_ms", writetrace.MS(total),
				"appender_resolve_ms", writetrace.MS(resolveDuration),
				"dirty_event_append_ms", writetrace.MS(appendDuration),
				"dirty_event_convert_ms", writetrace.MS(semanticTiming.Convert),
				"dirty_event_append_total_ms", writetrace.MS(semanticTiming.Append.Total),
				"dirty_event_context_ms", writetrace.MS(semanticTiming.Append.Context),
				"dirty_event_wait_lock_ms", writetrace.MS(semanticTiming.Append.WaitLock),
				"dirty_event_deduplicate_ms", writetrace.MS(semanticTiming.Append.Deduplicate),
				"dirty_event_mkdir_ms", writetrace.MS(semanticTiming.Append.Mkdir),
				"dirty_event_marshal_ms", writetrace.MS(semanticTiming.Append.Marshal),
				"dirty_event_open_ms", writetrace.MS(semanticTiming.Append.Open),
				"dirty_event_write_ms", writetrace.MS(semanticTiming.Append.Write),
				"dirty_event_sync_ms", writetrace.MS(semanticTiming.Append.Sync),
				"dirty_event_memory_index_ms", writetrace.MS(semanticTiming.Append.MemoryIndex),
				"dirty_event_raft_build_ms", writetrace.MS(semanticTiming.Append.RaftBuild),
				"dirty_event_raft_propose_ms", writetrace.MS(semanticTiming.Append.RaftPropose),
				"dirty_event_wal_append_ms", writetrace.MS(semanticTiming.Append.WALAppend),
				"dirty_event_wal_sync_ms", writetrace.MS(semanticTiming.Append.WALSync),
				"dirty_event_wal_apply_ms", writetrace.MS(semanticTiming.Append.WALApply),
				"dirty_event_wal_mark_applied_ms", writetrace.MS(semanticTiming.Append.WALMark),
				"changes", len(event.Changes),
				"created_nodes", len(event.CreatedNodeIDs),
				"updated_nodes", len(event.UpdatedNodeIDs),
				"deleted_nodes", len(event.DeletedNodeIDs),
				"changed_edges", len(event.ChangedEdges),
				"affected_nodes", len(event.AffectedNodeIDs),
				"affected_edges", len(event.AffectedEdgeIDs),
				"error", errorString(err),
			)
		}
		return err
	})
	asyncLexicalService, err := startAsyncLexicalConsumer(ctx, logger, graphNotificationService, lexicalService, graphService, rt.RaftGroups, uint32(cfg.Cluster.RaftPartitionCount))
	if err != nil {
		_ = rt.Close()
		return nil, err
	}
	if asyncLexicalService != nil {
		if err := rt.InitServices(ctx, []daemonruntime.Service{asyncLexicalService}); err != nil {
			_ = asyncLexicalService.Close()
			_ = rt.Close()
			return nil, err
		}
	}
	sinkPolicy := graphCommitSinkPolicyForConfig(cfg)
	if sinkPolicy.Clustered {
		if err := startAsyncSemanticDirtyConsumerWithJournal(ctx, logger, graphNotificationService, semanticService, graphService, uint32(cfg.Cluster.RaftPartitionCount)); err != nil {
			_ = rt.Close()
			return nil, err
		}
		graphService.SetRaftApplyChangeSink(graphchange.Named("graph_change_notification", graphNotificationService))
	} else {
		graphService.SetChangeSink(graphchange.MultiSink{graphchange.Named("graph_change_notification", graphNotificationService), graphchange.Named("semantic", semanticSink)})
	}
	if err := rt.StartServices(ctx); err != nil {
		_ = rt.Close()
		return nil, err
	}
	logger.Info("daemon initialization complete")
	return rt, nil
}

type graphCommitSinkPolicy struct {
	Clustered           bool
	SynchronousSinks    []string
	RaftApplySinks      []string
	AsyncGraphConsumers []string
}

func graphCommitSinkPolicyForConfig(cfg config.Config) graphCommitSinkPolicy {
	policy := graphCommitSinkPolicy{AsyncGraphConsumers: []string{"lexical"}}
	if cfg.Cluster.RaftRuntimeConfigured() {
		policy.Clustered = true
		policy.RaftApplySinks = []string{"graph_change_notification"}
		policy.AsyncGraphConsumers = append(policy.AsyncGraphConsumers, "semantic")
		return policy
	}
	policy.SynchronousSinks = []string{"graph_change_notification", "semantic"}
	return policy
}

func logRuntimeConfiguration(logger *slog.Logger, cfg config.Config, logPath string, grpcAddr string) {
	cfg = cfg.Normalize()
	logger.Info("daemon runtime configuration",
		"data_dir", cfg.DataDir,
		"mode", cfg.Mode,
		"grpc_addr", grpcAddr,
		"log_path", logPath,
		"log_level", cfg.LogLevel,
		"log_format", cfg.LogFormat,
		"log_max_bytes", cfg.LogMaxBytes,
		"log_max_files", cfg.LogMaxFiles,
		"tls_enabled", cfg.TLSCertFile != "",
		"cluster_peer_tls_configured", cfg.Cluster.PeerTLSCAFile != "",
		"mtls_required", cfg.TLSRequireClientCert,
		"access_token_ttl", cfg.AccessTokenTTL,
		"graph_transaction_max_operations", cfg.GraphTransaction.MaxOperations,
		"graph_transaction_max_command_bytes", cfg.GraphTransaction.MaxCommandBytes,
		"graph_transaction_max_staged_bytes", cfg.GraphTransaction.MaxStagedBytes,
		"graph_transaction_max_age", cfg.GraphTransaction.MaxAge,
	)
}

func waitForShutdown(ctx context.Context, logger *slog.Logger) {
	signalCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-signalCtx.Done()
	logger.Info("daemon shutdown begins")
}
