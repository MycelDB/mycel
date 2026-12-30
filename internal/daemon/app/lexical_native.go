package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	"github.com/myceldb/mycel/internal/encryption"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	maintenancescheduler "github.com/myceldb/mycel/internal/maintenance/scheduler"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalsecurity "github.com/myceldb/mycel/internal/retrieval/security"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	lexicalacquisition "github.com/myceldb/mycel/internal/search/lexical/acquisition"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalexecution "github.com/myceldb/mycel/internal/search/lexical/execution"
	lexicalmerge "github.com/myceldb/mycel/internal/search/lexical/merge"
	lexicalreadview "github.com/myceldb/mycel/internal/search/lexical/readview"
	lexicalruntime "github.com/myceldb/mycel/internal/search/lexical/runtime"
	lexicalserving "github.com/myceldb/mycel/internal/search/lexical/serving"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

const (
	nativeLexicalReconcileInterval         = time.Second
	nativeLexicalMaximumSourceBytes        = uint64(128 << 20)
	nativeLexicalMaximumWorkingMemoryBytes = uint64(384 << 20)
	nativeLexicalMaximumTrackedDocuments   = 1_048_576
)

type nativeLexicalCatalog interface {
	ListVersions(context.Context, indexservice.Scope, indexmodel.IndexID, []indexmodel.VersionLifecycle, uint64) ([]indexmodel.Version, uint64, error)
}

type nativeLexicalOperationCatalog interface {
	ListOperations(context.Context, indexservice.Scope, []indexmodel.OperationState, uint64) ([]indexmodel.OperationIntent, uint64, error)
	FinishOperation(context.Context, indexservice.FinishOperationInput) (indexservice.OperationResult, error)
}

type nativeLexicalScopeVerifier interface {
	IndexBuildScopeExists(context.Context, indexservice.Scope) (bool, error)
}

type nativeLexicalGraph interface {
	IndexBuildCurrentRevision(context.Context, string, string) (uint64, error)
	ReadDomainSchemaAtTransaction(context.Context, string, graphmodel.DomainID, uint64) (schemamodel.DomainSchema, uint64, error)
	ListNodes(context.Context, sessionmodel.GraphTransaction, int, string) ([]graphmodel.Node, string, error)
	ListEdges(context.Context, sessionmodel.GraphTransaction, int, string) ([]graphmodel.Edge, string, error)
	GetNode(context.Context, sessionmodel.GraphTransaction, string) (graphmodel.Node, error)
	GetEdge(context.Context, sessionmodel.GraphTransaction, string) (graphmodel.Edge, error)
	IndexSecurityRevision(context.Context, string, string) (uint64, error)
	IndexEntitySecurityVisible(context.Context, string, string, derivedmodel.DataRef) (bool, error)
	PinDomainRevision(context.Context, string, string, uint64) (func() error, error)
}

type nativeLexicalRuntimeService struct {
	root        string
	registry    *lexicalruntime.Registry
	catalog     nativeLexicalCatalog
	scopes      indexservice.BuildScopeLister
	graph       nativeLexicalGraph
	security    retrievalsecurity.Controller
	encryption  *encryption.Service
	maintenance *maintenancescheduler.Scheduler
	logger      *slog.Logger

	mu            sync.Mutex
	versions      map[string]*nativeLexicalVersion
	lastErrors    map[string]string
	cancel        context.CancelFunc
	done          chan struct{}
	reconcileLock sync.Mutex
}

type nativeLexicalPromotionScope struct {
	IndexVersionID string
	SpaceID        string
	DomainID       string
	Revision       uint64
}

type nativeLexicalVersion struct {
	version          indexmodel.Version
	plan             *lexicaldocument.Plan
	binding          lexicaltarget.Binding
	analyzerBindings []lexicalreadview.AnalyzerBinding
	resolver         *nativeAnalyzerResolver
	certifier        *nativePopulationCertifier
	source           *nativeEntitySource
	materializer     *lexicalacquisition.MaterializingSource
	owner            *lexicalserving.Owner
	acquirer         *lexicalacquisition.Acquirer
	store            *lexicalmerge.Store
	published        uint64
}

type nativeAnalyzerResolver struct {
	versions map[analyzercatalog.VersionID]lexicalanalyzer.CompiledVersion
}

func (r *nativeAnalyzerResolver) ResolveAnalyzerVersion(ctx context.Context, id analyzercatalog.VersionID) (lexicalanalyzer.CompiledVersion, error) {
	if err := ctx.Err(); err != nil {
		return lexicalanalyzer.CompiledVersion{}, err
	}
	value, ok := r.versions[id]
	if !ok {
		return lexicalanalyzer.CompiledVersion{}, lexicalexecution.ErrAnalyzerUnavailable
	}
	return value, nil
}

type nativePopulationCertifier struct {
	certification lexicalacquisition.PopulationCertification
}

func (c *nativePopulationCertifier) Certify(ctx context.Context, security retrievalmodel.SecurityBinding, versionID string) (lexicalacquisition.PopulationCertification, error) {
	if err := ctx.Err(); err != nil {
		return lexicalacquisition.PopulationCertification{}, err
	}
	value := c.certification
	if strings.TrimSpace(versionID) != value.IndexVersionID || string(security.SecurityPopulationID) != value.SecurityPopulationID || string(security.SecurityPopulationVersionID) != value.SecurityPopulationVersionID || security.MembershipPolicyFingerprint != value.MembershipPolicyFingerprint {
		return lexicalacquisition.PopulationCertification{}, retrievalmodel.NewError(retrievalmodel.ReasonSecurityPopulationUnsupported, "certify native lexical population", "catalog and current security population bindings differ", nil)
	}
	value.Class = security.Class
	value.SharedStatisticsCertified = security.Class == indexmodel.SecurityPopulationHomogeneous
	return value, nil
}

type nativeEntitySource struct {
	spaceID        string
	domainID       string
	indexVersionID string
	graph          nativeLexicalGraph

	mu        sync.RWMutex
	documents map[string]retrievalmodel.EntityRef
}

func (s *nativeEntitySource) retainDocuments(values map[string]retrievalmodel.EntityRef) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.documents == nil {
		s.documents = make(map[string]retrievalmodel.EntityRef, len(values))
	}
	additional := 0
	for key := range values {
		if _, exists := s.documents[key]; !exists {
			additional++
		}
	}
	if len(s.documents)+additional > nativeLexicalMaximumTrackedDocuments {
		return lexicaltarget.ErrAdmission
	}
	for key, value := range values {
		s.documents[key] = value
	}
	return nil
}

func (s *nativeEntitySource) CurrentRevision(ctx context.Context, scope retrievalsecurity.Scope) (uint64, error) {
	if strings.TrimSpace(scope.SpaceID) != s.spaceID || strings.TrimSpace(scope.DomainID) != s.domainID {
		return 0, lexicalacquisition.ErrInvalid
	}
	return s.graph.IndexBuildCurrentRevision(ctx, s.spaceID, s.domainID)
}

func (s *nativeEntitySource) SecurityOverlay(ctx context.Context, scope retrievalsecurity.Scope, versionID string, _ retrievalmodel.SecurityBinding) (lexicalacquisition.SecurityOverlay, error) {
	if strings.TrimSpace(scope.SpaceID) != s.spaceID || strings.TrimSpace(scope.DomainID) != s.domainID || strings.TrimSpace(versionID) != s.indexVersionID {
		return lexicalacquisition.SecurityOverlay{}, lexicalacquisition.ErrInvalid
	}
	revision, err := s.graph.IndexSecurityRevision(ctx, s.spaceID, s.domainID)
	if err != nil {
		return lexicalacquisition.SecurityOverlay{}, err
	}
	s.mu.RLock()
	documents := make(map[string]retrievalmodel.EntityRef, len(s.documents))
	for documentID, entity := range s.documents {
		documents[documentID] = entity
	}
	s.mu.RUnlock()
	visibility := make(map[string]bool)
	invalidated := make([]string, 0)
	for documentID, entity := range documents {
		visible, ok := visibility[entity.Key()]
		if !ok {
			visible, err = s.graph.IndexEntitySecurityVisible(ctx, s.spaceID, s.domainID, entityDataRef(entity))
			if err != nil {
				return lexicalacquisition.SecurityOverlay{}, err
			}
			visibility[entity.Key()] = visible
		}
		if !visible {
			invalidated = append(invalidated, documentID)
		}
	}
	sort.Strings(invalidated)
	return lexicalacquisition.SecurityOverlay{Revision: revision, InvalidatedDocumentIDs: invalidated}, nil
}

func (s *nativeEntitySource) CaptureCatchup(context.Context, lexicalacquisition.CatchupRequest) (lexicalacquisition.EntityMaterialization, error) {
	return lexicalacquisition.EntityMaterialization{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexCoverageUnavailable, "capture native lexical catch-up", "the qualified native generation has not published the requested revision", nil)
}

func (s *nativeEntitySource) CaptureAuthorizedFallback(ctx context.Context, request lexicalacquisition.FallbackRequest) (lexicalacquisition.EntityMaterialization, error) {
	if request.IndexVersionID != s.indexVersionID || request.Revision == 0 {
		return lexicalacquisition.EntityMaterialization{}, lexicalacquisition.ErrInvalid
	}
	tx := nativeLexicalReadTransaction(s.spaceID, s.domainID, request.Revision)
	result := lexicalacquisition.EntityMaterialization{CompleteThrough: request.Revision}
	for _, entity := range request.AuthorizedEntities {
		if err := ctx.Err(); err != nil {
			return lexicalacquisition.EntityMaterialization{}, err
		}
		switch entity.Kind {
		case derivedmodel.EntityKindNode:
			value, err := s.graph.GetNode(ctx, tx, entity.ID)
			if errors.Is(err, graphservice.ErrNotFound) {
				result.MissingRepresentations++
				continue
			}
			if err != nil {
				return lexicalacquisition.EntityMaterialization{}, err
			}
			result.Nodes = append(result.Nodes, value)
			result.SourceBytes += encodedSize(value)
		case derivedmodel.EntityKindEdge:
			value, err := s.graph.GetEdge(ctx, tx, entity.ID)
			if errors.Is(err, graphservice.ErrNotFound) {
				result.MissingRepresentations++
				continue
			}
			if err != nil {
				return lexicalacquisition.EntityMaterialization{}, err
			}
			result.Edges = append(result.Edges, value)
			result.SourceBytes += encodedSize(value)
		default:
			return lexicalacquisition.EntityMaterialization{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "capture authorized lexical fallback", "authorized entity kind is invalid", nil)
		}
	}
	result.WorkingMemoryBytes = result.SourceBytes
	return result, nil
}

func newNativeLexicalRuntimeService(root string, registry *lexicalruntime.Registry, catalog nativeLexicalCatalog, scopes indexservice.BuildScopeLister, graph nativeLexicalGraph, security retrievalsecurity.Controller, enc *encryption.Service, maintenance *maintenancescheduler.Scheduler, logger *slog.Logger) (*nativeLexicalRuntimeService, error) {
	if strings.TrimSpace(root) == "" || registry == nil || catalog == nil || scopes == nil || graph == nil || security == nil || maintenance == nil {
		return nil, errors.New("native lexical runtime dependencies are incomplete")
	}
	return &nativeLexicalRuntimeService{
		root: filepath.Join(root, "index", "lexical-native"), registry: registry, catalog: catalog, scopes: scopes, graph: graph,
		security: security, encryption: enc, maintenance: maintenance, logger: logger, versions: map[string]*nativeLexicalVersion{}, lastErrors: map[string]string{},
	}, nil
}

func (s *nativeLexicalRuntimeService) Start(ctx context.Context) error {
	if s == nil {
		return errors.New("native lexical runtime is unavailable")
	}
	s.mu.Lock()
	if s.cancel != nil {
		s.mu.Unlock()
		return nil
	}
	workerCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.done = make(chan struct{})
	done := s.done
	s.mu.Unlock()
	go func() {
		defer close(done)
		s.reconcile(workerCtx)
		ticker := time.NewTicker(nativeLexicalReconcileInterval)
		defer ticker.Stop()
		for {
			select {
			case <-workerCtx.Done():
				return
			case <-ticker.C:
				s.reconcile(workerCtx)
			}
		}
	}()
	return nil
}

func (s *nativeLexicalRuntimeService) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	cancel, done := s.cancel, s.done
	s.cancel = nil
	s.done = nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	s.mu.Lock()
	versions := s.versions
	s.versions = map[string]*nativeLexicalVersion{}
	s.mu.Unlock()
	var result error
	for _, version := range versions {
		s.registry.Unregister(version.version.SpaceID, version.version.DomainID, version.version.ID)
		result = errors.Join(result, version.owner.Close())
	}
	return result
}

func (s *nativeLexicalRuntimeService) reconcile(ctx context.Context) {
	if !s.reconcileLock.TryLock() {
		return
	}
	defer s.reconcileLock.Unlock()
	scopes, err := s.scopes.ListIndexBuildScopes(ctx)
	if err != nil {
		s.logFailure("scope-discovery", err)
		return
	}
	seen := make(map[string]struct{})
	listedScopes := make(map[string]struct{}, len(scopes))
	preservedScopes := make(map[string]struct{})
	for _, scope := range scopes {
		if err := ctx.Err(); err != nil {
			return
		}
		scopeKey := nativeLexicalScopeKey(scope.SpaceID, scope.DomainID)
		listedScopes[scopeKey] = struct{}{}
		versions, _, err := s.catalog.ListVersions(ctx, scope, "", []indexmodel.VersionLifecycle{indexmodel.VersionLifecyclePreparing, indexmodel.VersionLifecycleActive}, 0)
		if err != nil {
			s.logFailure(scopeKey, err)
			preservedScopes[scopeKey] = struct{}{}
			continue
		}
		lexical := make([]indexmodel.Version, 0)
		for _, version := range versions {
			if version.Kind == indexmodel.KindLexical && (version.Lifecycle == indexmodel.VersionLifecyclePreparing || version.Lifecycle == indexmodel.VersionLifecycleActive) {
				lexical = append(lexical, version)
			}
		}
		sort.Slice(lexical, func(i, j int) bool {
			if lexical[i].IndexID != lexical[j].IndexID {
				return lexical[i].IndexID < lexical[j].IndexID
			}
			return lexical[i].ID < lexical[j].ID
		})
		ready := make([]indexmodel.Version, 0, len(lexical))
		for _, version := range lexical {
			key := nativeLexicalVersionKey(version)
			seen[key] = struct{}{}
			if err := s.reconcileVersion(ctx, version); err != nil {
				s.logFailure(key, err)
				continue
			}
			if version.Lifecycle == indexmodel.VersionLifecycleActive && version.Readiness == catalogmodel.ReadinessReady {
				ready = append(ready, version)
			}
			s.clearFailure(key)
		}
		s.registry.ClearDomainDefault(scope.SpaceID, scope.DomainID)
		if len(ready) == 1 {
			if err := s.registry.SetDomainDefault(scope.SpaceID, scope.DomainID, ready[0].ID); err != nil {
				s.logFailure(scope.SpaceID+"/"+scope.DomainID+"/default", err)
			}
		}
	}
	if ctx.Err() != nil {
		return
	}
	s.preserveUnlistedScopes(ctx, listedScopes, preservedScopes)
	s.removeMissing(seen, preservedScopes)
}

func (s *nativeLexicalRuntimeService) preserveUnlistedScopes(ctx context.Context, listed, preserved map[string]struct{}) {
	verifier, hasVerifier := s.scopes.(nativeLexicalScopeVerifier)
	s.mu.Lock()
	known := make(map[string]indexservice.Scope)
	for _, state := range s.versions {
		scope := indexservice.Scope{SpaceID: state.version.SpaceID, DomainID: state.version.DomainID}
		key := nativeLexicalScopeKey(scope.SpaceID, scope.DomainID)
		if _, ok := listed[key]; !ok {
			known[key] = scope
		}
	}
	s.mu.Unlock()
	for key, scope := range known {
		if _, ok := preserved[key]; ok {
			continue
		}
		if !hasVerifier {
			preserved[key] = struct{}{}
			continue
		}
		exists, err := verifier.IndexBuildScopeExists(ctx, scope)
		if err != nil {
			s.logFailure(key+"/scope-presence", err)
			preserved[key] = struct{}{}
			continue
		}
		s.clearFailure(key + "/scope-presence")
		if exists {
			preserved[key] = struct{}{}
		}
	}
}

func (s *nativeLexicalRuntimeService) reconcileVersion(ctx context.Context, version indexmodel.Version) error {
	ctx = graphservice.WithReplicaIndexBuildRead(ctx)
	if version.Lifecycle != indexmodel.VersionLifecycleActive || version.Readiness != catalogmodel.ReadinessReady {
		s.registry.Unregister(version.SpaceID, version.DomainID, version.ID)
	}
	revision, err := s.graph.IndexBuildCurrentRevision(ctx, version.SpaceID, version.DomainID)
	if err != nil {
		return err
	}
	if revision == 0 {
		return errors.New("native lexical graph revision is unavailable")
	}
	key := nativeLexicalVersionKey(version)
	s.mu.Lock()
	current := s.versions[key]
	s.mu.Unlock()
	if current != nil && current.published == revision {
		current.version = version
		if err := s.finishBuildOperation(ctx, current); err != nil {
			return err
		}
		return s.registerActive(current)
	}
	permit, err := s.maintenance.Acquire(ctx, maintenancescheduler.Request{Class: maintenancescheduler.WorkIndexBuild, SpaceID: version.SpaceID, DomainID: version.DomainID, CPUUnits: 1, MemoryBytes: nativeLexicalMaximumWorkingMemoryBytes, IOBytes: nativeLexicalMaximumWorkingMemoryBytes})
	if err != nil {
		return err
	}
	defer permit.Release()
	if current == nil {
		current, err = s.prepareVersion(ctx, version, revision)
		if err != nil {
			return err
		}
	}
	if err := s.publishRevision(ctx, current, revision); err != nil {
		if current.published == 0 {
			_ = current.owner.Close()
		}
		return err
	}
	if current.published == revision {
		current.version = version
		// Retain the published owner before catalog completion or registry work.
		// Either dependency may fail transiently; dropping the owner here would
		// leak its graph-generation pin and rebuild the same immutable revision.
		s.mu.Lock()
		if _, exists := s.versions[key]; !exists {
			s.versions[key] = current
		}
		s.mu.Unlock()
		if err := s.finishBuildOperation(ctx, current); err != nil {
			return err
		}
		if err := s.registerActive(current); err != nil {
			return err
		}
	}
	return nil
}

func (s *nativeLexicalRuntimeService) finishBuildOperation(ctx context.Context, state *nativeLexicalVersion) error {
	catalog, ok := s.catalog.(nativeLexicalOperationCatalog)
	if !ok {
		return nil
	}
	scope := indexservice.Scope{SpaceID: state.version.SpaceID, DomainID: state.version.DomainID}
	operations, _, err := catalog.ListOperations(ctx, scope, []indexmodel.OperationState{indexmodel.OperationPending}, 0)
	if err != nil {
		return err
	}
	for _, operation := range operations {
		if operation.Kind != indexmodel.OperationBuildVersion || operation.TargetVersionID != state.version.ID {
			continue
		}
		_, err := catalog.FinishOperation(ctx, indexservice.FinishOperationInput{
			Scope: scope, OperationID: operation.ID, State: indexmodel.OperationSucceeded,
			IdempotencyKey: fmt.Sprintf("native-lexical-build:%s:%d", state.version.ID, state.published),
		})
		return err
	}
	return nil
}

func (s *nativeLexicalRuntimeService) registerActive(state *nativeLexicalVersion) error {
	if state.version.Lifecycle != indexmodel.VersionLifecycleActive || state.version.Readiness != catalogmodel.ReadinessReady {
		return nil
	}
	request := retrievalservice.LexicalExecuteRequest{Scope: indexservice.Scope{SpaceID: state.version.SpaceID, DomainID: state.version.DomainID}, IndexVersionID: state.version.ID}
	if _, err := s.registry.Describe(context.Background(), request); err == nil {
		return nil
	}
	return s.registry.Register(lexicalruntime.Registration{
		SpaceID: state.version.SpaceID, DomainID: state.version.DomainID, IndexID: state.version.IndexID, IndexVersionID: state.version.ID,
		DefaultForIndex: true, Acquirer: state.acquirer, AnalyzerResolver: state.resolver, AnalyzerBindings: state.analyzerBindings,
	})
}

func (s *nativeLexicalRuntimeService) ReadyForLexicalActivation(ctx context.Context, scope indexservice.Scope, version indexmodel.Version) (bool, error) {
	ctx = graphservice.WithReplicaIndexBuildRead(ctx)
	if version.Kind != indexmodel.KindLexical || scope.SpaceID != version.SpaceID || scope.DomainID != version.DomainID {
		return false, indexservice.ErrInvalidArgument
	}
	s.reconcileLock.Lock()
	defer s.reconcileLock.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	for attempt := 0; attempt < 3; attempt++ {
		if err := s.reconcileVersion(ctx, version); err != nil {
			return false, err
		}
		s.mu.Lock()
		state := s.versions[nativeLexicalVersionKey(version)]
		s.mu.Unlock()
		if state == nil {
			return false, nil
		}
		current, err := s.graph.IndexBuildCurrentRevision(ctx, version.SpaceID, version.DomainID)
		if err != nil {
			return false, err
		}
		if state.published == current && state.binding.SourceRevision == current {
			return true, nil
		}
	}
	return false, nil
}

func (s *nativeLexicalRuntimeService) PromotionScopes(ctx context.Context) ([]nativeLexicalPromotionScope, error) {
	ctx = graphservice.WithReplicaIndexBuildRead(ctx)
	if s == nil {
		return nil, errors.New("native lexical runtime is unavailable")
	}
	s.reconcileLock.Lock()
	defer s.reconcileLock.Unlock()
	scopes, err := s.scopes.ListIndexBuildScopes(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]nativeLexicalPromotionScope, 0)
	for _, scope := range scopes {
		versions, _, err := s.catalog.ListVersions(ctx, scope, "", []indexmodel.VersionLifecycle{indexmodel.VersionLifecycleActive}, 0)
		if err != nil {
			return nil, err
		}
		for _, version := range versions {
			if version.Kind != indexmodel.KindLexical || version.Lifecycle != indexmodel.VersionLifecycleActive {
				continue
			}
			if version.Readiness != catalogmodel.ReadinessReady {
				return nil, fmt.Errorf("native lexical version %s is not ready", version.ID)
			}
			ready := false
			for attempt := 0; attempt < 3; attempt++ {
				if err := s.reconcileVersion(ctx, version); err != nil {
					return nil, err
				}
				current, err := s.graph.IndexBuildCurrentRevision(ctx, version.SpaceID, version.DomainID)
				if err != nil {
					return nil, err
				}
				s.mu.Lock()
				state := s.versions[nativeLexicalVersionKey(version)]
				s.mu.Unlock()
				if state != nil && state.published == current && state.binding.SourceRevision == current {
					if _, err := s.registry.Describe(ctx, retrievalservice.LexicalExecuteRequest{Scope: scope, IndexVersionID: version.ID}); err != nil {
						return nil, err
					}
					out = append(out, nativeLexicalPromotionScope{IndexVersionID: string(version.ID), SpaceID: version.SpaceID, DomainID: version.DomainID, Revision: current})
					ready = true
					break
				}
			}
			if !ready {
				return nil, fmt.Errorf("native lexical version %s did not reach the current graph revision", version.ID)
			}
		}
	}
	if len(out) == 0 {
		return nil, errors.New("no active ready native lexical versions are available")
	}
	sort.Slice(out, func(i, j int) bool { return out[i].IndexVersionID < out[j].IndexVersionID })
	return out, nil
}

func (s *nativeLexicalRuntimeService) prepareVersion(ctx context.Context, version indexmodel.Version, revision uint64) (*nativeLexicalVersion, error) {
	domainID, err := uuid.Parse(version.DomainID)
	if err != nil || domainID == uuid.Nil {
		return nil, errors.New("native lexical domain identity is invalid")
	}
	// The authority returns the schema revision at which the schema last
	// changed, not the requested graph transaction revision. A graph can have
	// later data-only transactions while the schema remains valid for this
	// historical build snapshot.
	schema, _, err := s.graph.ReadDomainSchemaAtTransaction(ctx, version.SpaceID, graphmodel.DomainID(domainID), revision)
	if err != nil {
		return nil, err
	}
	plan, err := lexicaldocument.Compile(schema, version)
	if err != nil {
		return nil, err
	}
	analyzerBindings, resolver, err := nativeAnalyzerContract(schema, version)
	if err != nil {
		return nil, err
	}
	binding := nativeLexicalBinding(version, plan, revision)
	store, err := lexicalmerge.OpenStoreWithOptions(ctx, s.root, string(version.ID), binding, lexicalmerge.StoreOptions{Encryption: s.encryption})
	if err != nil {
		return nil, err
	}
	owner, err := lexicalserving.NewOwner(string(version.ID), binding, lexicalserving.Options{RequireEncryption: s.encryption != nil && s.encryption.Enabled()})
	if err != nil {
		return nil, err
	}
	source := &nativeEntitySource{spaceID: version.SpaceID, domainID: version.DomainID, indexVersionID: string(version.ID), graph: s.graph, documents: map[string]retrievalmodel.EntityRef{}}
	materializer, err := lexicalacquisition.NewMaterializingSource(string(version.ID), binding, plan, source)
	if err != nil {
		_ = owner.Close()
		return nil, err
	}
	certification := nativePopulationCertification(version, plan, analyzerBindings)
	certifier := &nativePopulationCertifier{certification: certification}
	acquirer, err := lexicalacquisition.New(string(version.ID), owner, s.security, certifier, materializer)
	if err != nil {
		_ = owner.Close()
		return nil, err
	}
	return &nativeLexicalVersion{version: version, plan: plan, binding: binding, analyzerBindings: analyzerBindings, resolver: resolver, certifier: certifier, source: source, materializer: materializer, owner: owner, acquirer: acquirer, store: store}, nil
}

func (s *nativeLexicalRuntimeService) publishRevision(ctx context.Context, state *nativeLexicalVersion, revision uint64) error {
	if state.published > revision {
		return errors.New("native lexical serving revision moved backwards")
	}
	if state.published == revision {
		return nil
	}
	releaseGraph, err := s.graph.PinDomainRevision(ctx, state.version.SpaceID, state.version.DomainID, revision)
	if err != nil {
		return err
	}
	graphPinTransferred := false
	defer func() {
		if !graphPinTransferred {
			_ = releaseGraph()
		}
	}()
	// The schema revision may be older than the graph transaction revision;
	// schema history is valid for later data-only graph snapshots.
	schema, _, err := s.graph.ReadDomainSchemaAtTransaction(ctx, state.version.SpaceID, graphmodel.DomainID(uuid.MustParse(state.version.DomainID)), revision)
	if err != nil {
		return err
	}
	plan, err := lexicaldocument.Compile(schema, state.version)
	if err != nil {
		return err
	}
	if plan.CompatibilityFingerprint != state.plan.CompatibilityFingerprint {
		return retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "publish native lexical generation", "immutable lexical document plan changed", nil)
	}
	nodes, edges, sourceBytes, graphDigest, err := s.captureGraph(ctx, state.version.SpaceID, state.version.DomainID, revision)
	if err != nil {
		return err
	}
	documents := make([]lexicaldocument.Document, 0, len(nodes)+len(edges))
	documentEntities := make(map[string]retrievalmodel.EntityRef)
	workingBytes := sourceBytes
	for _, node := range nodes {
		built, err := plan.BuildNode(node)
		if err != nil {
			return err
		}
		for _, document := range built {
			documentEntities[document.ID] = retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: node.ID.String()}
			workingBytes += encodedSize(document)
			if workingBytes > nativeLexicalMaximumWorkingMemoryBytes {
				return lexicaltarget.ErrAdmission
			}
		}
		documents = append(documents, built...)
	}
	for _, edge := range edges {
		built, err := plan.BuildEdge(edge)
		if err != nil {
			return err
		}
		for _, document := range built {
			documentEntities[document.ID] = retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindEdge, ID: edge.ID.String()}
			workingBytes += encodedSize(document)
			if workingBytes > nativeLexicalMaximumWorkingMemoryBytes {
				return lexicaltarget.ErrAdmission
			}
		}
		documents = append(documents, built...)
	}
	sort.Slice(documents, func(i, j int) bool { return documents[i].ID < documents[j].ID })
	binding := state.binding
	binding.SourceRevision = revision
	if err := state.store.AdvanceBinding(binding); err != nil {
		return err
	}
	var segments []lexicalmerge.SegmentReference
	var statistics lexicaltarget.Statistics
	predecessor := ""
	if current, ok := state.store.Current(); ok && current.SourceRevision == revision {
		segments = current.Segments
		statistics = current.Statistics
	} else {
		if ok {
			predecessor = current.Digest
		}
		segments, statistics, err = publishNativeSegments(ctx, state.store, string(state.version.ID), binding, revision, documents)
		if err != nil {
			_ = state.store.Reclaim()
			return err
		}
	}
	if !nativeManifestCurrent(state.store, revision) {
		generationID := uuid.NewSHA1(uuid.NameSpaceOID, []byte(string(state.version.ID)+fmt.Sprintf("/native/%d", revision))).String()
		if _, err := state.store.Publish(ctx, lexicalmerge.Manifest{GenerationID: generationID, Segments: segments, Statistics: statistics}, predecessor); err != nil {
			_ = state.store.Reclaim()
			return err
		}
	}
	// Retain the security identities before publishing the state. Older retained
	// generations remain in the map, so a concurrent historical reader can never
	// lose its current invalidation check while publication advances.
	if err := state.source.retainDocuments(documentEntities); err != nil {
		return err
	}
	generation, err := state.store.Pin(ctx)
	if err != nil {
		return err
	}
	_, err = state.owner.Publish(ctx, lexicalserving.Publication{
		Generation: generation, AnalyzerBindings: servingAnalyzerBindings(state.analyzerBindings),
		Watermarks:   lexicalserving.Watermarks{BaseIndexed: revision, Durable: revision, Searchable: revision, Visible: revision},
		GraphVersion: lexicalserving.GraphVersion{Revision: revision, Digest: graphDigest, Release: releaseGraph},
	})
	if err != nil {
		_ = generation.Close()
		return err
	}
	graphPinTransferred = true
	state.binding = binding
	state.published = revision
	if err := state.store.Reclaim(); err != nil {
		s.logFailure(nativeLexicalVersionKey(state.version)+"/reclaim", err)
	}
	if s.logger != nil {
		s.logger.Info("native lexical generation registered", "space_id", state.version.SpaceID, "domain_id", state.version.DomainID, "index_id", state.version.IndexID, "index_version_id", state.version.ID, "revision", revision, "documents", len(documents), "source_bytes", sourceBytes)
	}
	return nil
}

func (s *nativeLexicalRuntimeService) captureGraph(ctx context.Context, spaceID, domainID string, revision uint64) ([]graphmodel.Node, []graphmodel.Edge, uint64, string, error) {
	tx := nativeLexicalReadTransaction(spaceID, domainID, revision)
	var nodes []graphmodel.Node
	capturedBytes := uint64(0)
	for token := ""; ; {
		page, next, err := s.graph.ListNodes(ctx, tx, 1000, token)
		if err != nil {
			return nil, nil, 0, "", err
		}
		for _, node := range page {
			capturedBytes += encodedSize(node)
			if capturedBytes > nativeLexicalMaximumSourceBytes {
				return nil, nil, 0, "", lexicaltarget.ErrAdmission
			}
		}
		nodes = append(nodes, page...)
		if next == "" {
			break
		}
		token = next
	}
	var edges []graphmodel.Edge
	for token := ""; ; {
		page, next, err := s.graph.ListEdges(ctx, tx, 1000, token)
		if err != nil {
			return nil, nil, 0, "", err
		}
		for _, edge := range page {
			capturedBytes += encodedSize(edge)
			if capturedBytes > nativeLexicalMaximumSourceBytes {
				return nil, nil, 0, "", lexicaltarget.ErrAdmission
			}
		}
		edges = append(edges, page...)
		if next == "" {
			break
		}
		token = next
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID.String() < nodes[j].ID.String() })
	sort.Slice(edges, func(i, j int) bool { return edges[i].ID.String() < edges[j].ID.String() })
	hash := sha256.New()
	header, _ := json.Marshal(struct {
		Version  string `json:"version"`
		SpaceID  string `json:"space_id"`
		DomainID string `json:"domain_id"`
		Revision uint64 `json:"revision"`
	}{"native-lexical-graph-snapshot.v1", spaceID, domainID, revision})
	_, _ = hash.Write(header)
	sourceBytes := uint64(len(header))
	writeEntity := func(value any) error {
		payload, err := json.Marshal(value)
		if err != nil {
			return err
		}
		sourceBytes += uint64(len(payload))
		if sourceBytes > nativeLexicalMaximumSourceBytes {
			return lexicaltarget.ErrAdmission
		}
		_, _ = hash.Write([]byte{0})
		_, _ = hash.Write(payload)
		return nil
	}
	for _, node := range nodes {
		if err := writeEntity(node); err != nil {
			return nil, nil, 0, "", err
		}
	}
	for _, edge := range edges {
		if err := writeEntity(edge); err != nil {
			return nil, nil, 0, "", err
		}
	}
	return nodes, edges, sourceBytes, hex.EncodeToString(hash.Sum(nil)), nil
}

func (s *nativeLexicalRuntimeService) removeMissing(seen, preservedScopes map[string]struct{}) {
	s.mu.Lock()
	var removed []*nativeLexicalVersion
	for key, version := range s.versions {
		if _, ok := seen[key]; ok {
			continue
		}
		if _, preserve := preservedScopes[nativeLexicalScopeKey(version.version.SpaceID, version.version.DomainID)]; preserve {
			continue
		}
		removed = append(removed, version)
		delete(s.versions, key)
	}
	s.mu.Unlock()
	for _, version := range removed {
		s.registry.Unregister(version.version.SpaceID, version.version.DomainID, version.version.ID)
		if err := version.owner.Close(); err != nil {
			s.logFailure(nativeLexicalVersionKey(version.version)+"/close", err)
		}
	}
}

func (s *nativeLexicalRuntimeService) logFailure(key string, err error) {
	if err == nil {
		return
	}
	message := err.Error()
	s.mu.Lock()
	unchanged := s.lastErrors[key] == message
	s.lastErrors[key] = message
	s.mu.Unlock()
	if !unchanged && s.logger != nil {
		s.logger.Warn("native lexical runtime reconciliation failed", "target", key, "error", err)
	}
}

func (s *nativeLexicalRuntimeService) clearFailure(key string) {
	s.mu.Lock()
	delete(s.lastErrors, key)
	s.mu.Unlock()
}

func nativeLexicalBinding(version indexmodel.Version, plan *lexicaldocument.Plan, revision uint64) lexicaltarget.Binding {
	return lexicaltarget.Binding{
		IndexStructuralFingerprint: version.StructuralFingerprint, DocumentPlanFingerprint: plan.CompatibilityFingerprint,
		DomainID: version.DomainID, SecurityPopulationID: string(version.SecurityPopulation.SecurityPopulationID),
		SecurityPopulationVersionID: string(version.SecurityPopulation.SecurityPopulationVersionID), MembershipPolicyFingerprint: version.SecurityPopulation.MembershipPolicyFingerprint,
		SourceRevision: revision,
	}.Normalized()
}

func nativePopulationCertification(version indexmodel.Version, plan *lexicaldocument.Plan, bindings []lexicalreadview.AnalyzerBinding) lexicalacquisition.PopulationCertification {
	value := lexicalacquisition.PopulationCertification{
		IndexVersionID: string(version.ID), IndexStructuralFingerprint: version.StructuralFingerprint, DocumentPlanFingerprint: plan.CompatibilityFingerprint,
		DomainID: version.DomainID, SecurityPopulationID: string(version.SecurityPopulation.SecurityPopulationID), SecurityPopulationVersionID: string(version.SecurityPopulation.SecurityPopulationVersionID),
		MembershipPolicyFingerprint: version.SecurityPopulation.MembershipPolicyFingerprint, Class: indexmodel.SecurityPopulationHomogeneous, SharedStatisticsCertified: true,
		AnalyzerBindings: append([]lexicalreadview.AnalyzerBinding(nil), bindings...),
	}
	for _, projection := range version.Membership.LexicalProjections {
		value.Projections = append(value.Projections, lexicalacquisition.ProjectionBinding{ProjectionID: projection.ProjectionID, EntityKind: projection.EntityKind})
	}
	return value
}

func nativeAnalyzerContract(schema schemamodel.DomainSchema, version indexmodel.Version) ([]lexicalreadview.AnalyzerBinding, *nativeAnalyzerResolver, error) {
	compiled := make(map[analyzercatalog.VersionID]lexicalanalyzer.CompiledVersion)
	resolve := func(id string) (lexicalanalyzer.CompiledVersion, error) {
		versionID := analyzercatalog.VersionID(strings.TrimSpace(id))
		if value, ok := compiled[versionID]; ok {
			return value, nil
		}
		catalogVersion, ok := schema.Catalog.AnalyzerVersions[versionID]
		if !ok {
			return lexicalanalyzer.CompiledVersion{}, fmt.Errorf("native lexical analyzer version %s is unavailable", id)
		}
		value, err := lexicalanalyzer.CompileVersion(catalogVersion)
		if err != nil {
			return lexicalanalyzer.CompiledVersion{}, err
		}
		compiled[versionID] = value
		return value, nil
	}
	bindings := make([]lexicalreadview.AnalyzerBinding, 0)
	for _, projection := range version.Membership.LexicalProjections {
		for _, field := range projection.Fields {
			indexAnalyzer, err := resolve(field.IndexAnalyzerVersionID)
			if err != nil {
				return nil, nil, err
			}
			searchAnalyzer, err := resolve(field.SearchAnalyzerVersionID)
			if err != nil {
				return nil, nil, err
			}
			bindings = append(bindings, lexicalreadview.AnalyzerBinding{
				LexicalFieldID: field.LexicalFieldID, SourceFieldID: field.SourceFieldID,
				IndexAnalyzerVersionID: field.IndexAnalyzerVersionID, SearchAnalyzerVersionID: field.SearchAnalyzerVersionID,
				IndexAnalyzerCompatibilityFingerprint: indexAnalyzer.CompatibilityFingerprint, SearchAnalyzerCompatibilityFingerprint: searchAnalyzer.CompatibilityFingerprint,
				EmitPositions: field.EmitPositions, EmitOffsets: field.EmitOffsets,
			})
		}
	}
	sort.Slice(bindings, func(i, j int) bool { return bindings[i].LexicalFieldID < bindings[j].LexicalFieldID })
	return bindings, &nativeAnalyzerResolver{versions: compiled}, nil
}

func servingAnalyzerBindings(values []lexicalreadview.AnalyzerBinding) []lexicalserving.AnalyzerBinding {
	out := make([]lexicalserving.AnalyzerBinding, 0, len(values))
	for _, value := range values {
		out = append(out, lexicalserving.AnalyzerBinding{
			LexicalFieldID: value.LexicalFieldID, SourceFieldID: value.SourceFieldID,
			IndexAnalyzerVersionID: value.IndexAnalyzerVersionID, SearchAnalyzerVersionID: value.SearchAnalyzerVersionID,
			IndexAnalyzerCompatibilityFingerprint: value.IndexAnalyzerCompatibilityFingerprint, SearchAnalyzerCompatibilityFingerprint: value.SearchAnalyzerCompatibilityFingerprint,
			EmitPositions: value.EmitPositions, EmitOffsets: value.EmitOffsets,
		})
	}
	return out
}

func publishNativeSegments(ctx context.Context, store *lexicalmerge.Store, versionID string, binding lexicaltarget.Binding, revision uint64, documents []lexicaldocument.Document) ([]lexicalmerge.SegmentReference, lexicaltarget.Statistics, error) {
	var references []lexicalmerge.SegmentReference
	var statistics []lexicaltarget.Statistics
	ordinal := 0
	var publish func([]lexicaldocument.Document) error
	publish = func(chunk []lexicaldocument.Document) error {
		segmentID := uuid.NewSHA1(uuid.NameSpaceURL, []byte(versionID+fmt.Sprintf("/native/%d/segment/%d", revision, ordinal))).String()
		reference, value, err := store.PublishSegment(ctx, lexicaltarget.BuildInput{SegmentID: segmentID, IndexVersionID: versionID, Binding: binding, Documents: chunk})
		if errors.Is(err, lexicaltarget.ErrAdmission) && len(chunk) > 1 {
			middle := len(chunk) / 2
			if err := publish(chunk[:middle]); err != nil {
				return err
			}
			return publish(chunk[middle:])
		}
		if err != nil {
			return err
		}
		references = append(references, reference)
		statistics = append(statistics, value)
		ordinal++
		return nil
	}
	if err := publish(documents); err != nil {
		return nil, lexicaltarget.Statistics{}, err
	}
	aggregate, err := aggregateNativeStatistics(binding, statistics)
	return references, aggregate, err
}

func aggregateNativeStatistics(binding lexicaltarget.Binding, values []lexicaltarget.Statistics) (lexicaltarget.Statistics, error) {
	out := lexicaltarget.Statistics{Binding: binding}
	fields := map[string]lexicaltarget.FieldStatistics{}
	global := map[string]lexicaltarget.TermStatistics{}
	type fieldTermKey struct{ field, term string }
	fieldTerms := map[fieldTermKey]lexicaltarget.FieldTermStatistics{}
	for _, value := range values {
		if value.Binding.Normalized() != binding.Normalized() {
			return lexicaltarget.Statistics{}, lexicalmerge.ErrIncompatible
		}
		out.LiveDocuments += value.LiveDocuments
		out.FieldRecords += value.FieldRecords
		out.Postings += value.Postings
		out.Positions += value.Positions
		out.Offsets += value.Offsets
		for _, field := range value.Fields {
			current := fields[field.LexicalFieldID]
			current.LexicalFieldID = field.LexicalFieldID
			current.DocumentCount += field.DocumentCount
			current.TotalLength += field.TotalLength
			fields[field.LexicalFieldID] = current
		}
		for _, term := range value.GlobalTerms {
			current := global[term.Term]
			current.Term = term.Term
			current.DocumentFrequency += term.DocumentFrequency
			current.TermFrequency += term.TermFrequency
			global[term.Term] = current
		}
		for _, term := range value.FieldTerms {
			key := fieldTermKey{term.LexicalFieldID, term.Term}
			current := fieldTerms[key]
			current.LexicalFieldID = term.LexicalFieldID
			current.Term = term.Term
			current.DocumentFrequency += term.DocumentFrequency
			current.TermFrequency += term.TermFrequency
			fieldTerms[key] = current
		}
	}
	for _, field := range fields {
		out.Fields = append(out.Fields, field)
	}
	for _, term := range global {
		out.GlobalTerms = append(out.GlobalTerms, term)
	}
	for _, term := range fieldTerms {
		out.FieldTerms = append(out.FieldTerms, term)
	}
	out.Terms = uint64(len(out.FieldTerms))
	sort.Slice(out.Fields, func(i, j int) bool { return out.Fields[i].LexicalFieldID < out.Fields[j].LexicalFieldID })
	sort.Slice(out.GlobalTerms, func(i, j int) bool { return out.GlobalTerms[i].Term < out.GlobalTerms[j].Term })
	sort.Slice(out.FieldTerms, func(i, j int) bool {
		if out.FieldTerms[i].LexicalFieldID != out.FieldTerms[j].LexicalFieldID {
			return out.FieldTerms[i].LexicalFieldID < out.FieldTerms[j].LexicalFieldID
		}
		return out.FieldTerms[i].Term < out.FieldTerms[j].Term
	})
	return out, nil
}

func nativeManifestCurrent(store *lexicalmerge.Store, revision uint64) bool {
	current, ok := store.Current()
	return ok && current.SourceRevision == revision
}

func nativeLexicalReadTransaction(spaceID, domainID string, revision uint64) sessionmodel.GraphTransaction {
	now := time.Now().UTC()
	return sessionmodel.GraphTransaction{
		ID: "native-lexical-" + uuid.NewString(), PrincipalID: "native-lexical", SpaceID: spaceID, DomainID: domainID,
		Mode: sessionmodel.TransactionModeReadOnly, State: sessionmodel.TransactionStateActive, BaseRevision: int64(revision),
		CreatedAt: now, LastSeen: now, ExpiresAt: now.Add(time.Minute),
	}
}

func entityDataRef(entity retrievalmodel.EntityRef) derivedmodel.DataRef {
	return derivedmodel.DataRef{EntityKind: entity.Kind, EntityID: entity.ID, Kind: derivedmodel.DataKindEntity}
}

func encodedSize(value any) uint64 {
	payload, _ := json.Marshal(value)
	return uint64(len(payload))
}

func nativeLexicalScopeKey(spaceID, domainID string) string {
	return strings.Join([]string{strings.TrimSpace(spaceID), strings.TrimSpace(domainID)}, "/")
}

func nativeLexicalVersionKey(version indexmodel.Version) string {
	return strings.Join([]string{strings.TrimSpace(version.SpaceID), strings.TrimSpace(version.DomainID), strings.TrimSpace(string(version.ID))}, "/")
}

var (
	_ lexicalexecution.AnalyzerResolver      = (*nativeAnalyzerResolver)(nil)
	_ lexicalacquisition.PopulationCertifier = (*nativePopulationCertifier)(nil)
	_ lexicalacquisition.EntitySource        = (*nativeEntitySource)(nil)
)
