package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	maintenancescheduler "github.com/myceldb/mycel/internal/maintenance/scheduler"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalsecurity "github.com/myceldb/mycel/internal/retrieval/security"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	lexicalexecution "github.com/myceldb/mycel/internal/search/lexical/execution"
	lexicalmerge "github.com/myceldb/mycel/internal/search/lexical/merge"
	lexicalruntime "github.com/myceldb/mycel/internal/search/lexical/runtime"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

type nativeLexicalTestCatalog struct {
	version   *indexmodel.Version
	operation *indexmodel.OperationIntent
	listErr   error
}

func (c *nativeLexicalTestCatalog) ListVersions(_ context.Context, scope indexservice.Scope, _ indexmodel.IndexID, _ []indexmodel.VersionLifecycle, _ uint64) ([]indexmodel.Version, uint64, error) {
	if c.listErr != nil {
		return nil, 0, c.listErr
	}
	if c.version == nil || scope.SpaceID != c.version.SpaceID || scope.DomainID != c.version.DomainID {
		return nil, 0, nil
	}
	return []indexmodel.Version{*c.version}, c.version.Revision, nil
}

func (c *nativeLexicalTestCatalog) ListOperations(_ context.Context, scope indexservice.Scope, states []indexmodel.OperationState, _ uint64) ([]indexmodel.OperationIntent, uint64, error) {
	if c.operation == nil || c.version == nil || scope.SpaceID != c.version.SpaceID || scope.DomainID != c.version.DomainID {
		return nil, 0, nil
	}
	for _, state := range states {
		if c.operation.State == state {
			return []indexmodel.OperationIntent{*c.operation}, c.version.Revision, nil
		}
	}
	return nil, c.version.Revision, nil
}

func (c *nativeLexicalTestCatalog) FinishOperation(_ context.Context, input indexservice.FinishOperationInput) (indexservice.OperationResult, error) {
	if c.operation == nil || input.OperationID != c.operation.ID {
		return indexservice.OperationResult{}, indexservice.ErrNotFound
	}
	c.operation.State = input.State
	return indexservice.OperationResult{Operation: *c.operation, Revision: c.version.Revision}, nil
}

type nativeLexicalTestScopes struct {
	scopes    []indexservice.Scope
	existing  map[string]bool
	listErr   error
	existsErr error
}

func (s *nativeLexicalTestScopes) ListIndexBuildScopes(context.Context) ([]indexservice.Scope, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	return append([]indexservice.Scope(nil), s.scopes...), nil
}

func (s *nativeLexicalTestScopes) IndexBuildScopeExists(_ context.Context, scope indexservice.Scope) (bool, error) {
	if s.existsErr != nil {
		return false, s.existsErr
	}
	for _, listed := range s.scopes {
		if listed == scope {
			return true, nil
		}
	}
	exists, ok := s.existing[nativeLexicalScopeKey(scope.SpaceID, scope.DomainID)]
	return exists && ok, nil
}

type nativeLexicalTestGraph struct {
	revision       uint64
	schemaRevision uint64
	schema         schemamodel.DomainSchema
	node           graphmodel.Node
	pins           int
}

func (g *nativeLexicalTestGraph) IndexBuildCurrentRevision(context.Context, string, string) (uint64, error) {
	return g.revision, nil
}
func (g *nativeLexicalTestGraph) ReadDomainSchemaAtTransaction(context.Context, string, graphmodel.DomainID, uint64) (schemamodel.DomainSchema, uint64, error) {
	served := g.schemaRevision
	if served == 0 {
		served = g.revision
	}
	return g.schema, served, nil
}
func (g *nativeLexicalTestGraph) ListNodes(_ context.Context, _ sessionmodel.GraphTransaction, _ int, token string) ([]graphmodel.Node, string, error) {
	if token != "" {
		return nil, "", nil
	}
	return []graphmodel.Node{g.node}, "", nil
}
func (*nativeLexicalTestGraph) ListEdges(context.Context, sessionmodel.GraphTransaction, int, string) ([]graphmodel.Edge, string, error) {
	return nil, "", nil
}
func (g *nativeLexicalTestGraph) GetNode(context.Context, sessionmodel.GraphTransaction, string) (graphmodel.Node, error) {
	return g.node, nil
}
func (*nativeLexicalTestGraph) GetEdge(context.Context, sessionmodel.GraphTransaction, string) (graphmodel.Edge, error) {
	return graphmodel.Edge{}, errors.New("not found")
}
func (*nativeLexicalTestGraph) IndexSecurityRevision(context.Context, string, string) (uint64, error) {
	return 1, nil
}
func (*nativeLexicalTestGraph) IndexEntitySecurityVisible(context.Context, string, string, derivedmodel.DataRef) (bool, error) {
	return true, nil
}
func (g *nativeLexicalTestGraph) PinDomainRevision(context.Context, string, string, uint64) (func() error, error) {
	g.pins++
	return func() error { g.pins--; return nil }, nil
}

func TestPublishNativeSegmentsSupportsEmptyPopulation(t *testing.T) {
	binding := lexicaltarget.Binding{
		IndexStructuralFingerprint: nativeLexicalDigest("empty-index"), DocumentPlanFingerprint: nativeLexicalDigest("empty-plan"),
		DomainID: uuid.NewString(), SecurityPopulationID: uuid.NewString(), SecurityPopulationVersionID: uuid.NewString(),
		MembershipPolicyFingerprint: nativeLexicalDigest("empty-membership"), SourceRevision: 1,
	}
	versionID := uuid.NewString()
	store, err := lexicalmerge.OpenStore(context.Background(), t.TempDir(), versionID, binding)
	if err != nil {
		t.Fatal(err)
	}
	segments, statistics, err := publishNativeSegments(context.Background(), store, versionID, binding, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) != 1 || statistics.LiveDocuments != 0 {
		t.Fatalf("segments=%d statistics=%+v", len(segments), statistics)
	}
}

func TestNativeLexicalRuntimeReconcilesActiveVersionAcrossRestartAndDiscoveryGaps(t *testing.T) {
	ctx := context.Background()
	spaceID := uuid.NewString()
	domainID := uuid.New()
	fieldID := uuid.New()
	analyzerID := analyzercatalog.VersionID(uuid.NewString())
	analyzerVersion := analyzercatalog.Version{
		ID: analyzerID, AnalyzerID: analyzercatalog.ID(uuid.NewString()), SpaceID: spaceID, DomainID: domainID.String(),
		IndexPipeline: nativeLexicalTestPipeline(), SearchPipeline: nativeLexicalTestPipeline(), StructuralFingerprint: nativeLexicalDigest("analyzer"),
		Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
	}
	schema := schemamodel.DomainSchema{
		DomainID: domainID, Mode: schemamodel.SchemaModeStrict,
		NodeTypes: []schemamodel.NodeType{{ID: uuid.New(), Properties: []schemamodel.FieldSpec{{ID: fieldID, Type: schemamodel.FieldTypeString}}}},
		Catalog:   schemamodel.DomainCatalog{AnalyzerVersions: map[analyzercatalog.VersionID]analyzercatalog.Version{analyzerID: analyzerVersion}},
	}
	populationID := indexmodel.SecurityPopulationID(uuid.NewString())
	populationVersionID := indexmodel.SecurityPopulationVersionID(uuid.NewString())
	membershipFingerprint := nativeLexicalDigest("membership")
	indexID := indexmodel.IndexID(uuid.NewString())
	version := indexmodel.Version{
		ID: indexmodel.IndexVersionID(uuid.NewString()), IndexID: indexID, Version: 1, SpaceID: spaceID, DomainID: domainID.String(), Kind: indexmodel.KindLexical,
		Membership: indexmodel.MembershipDefinition{LexicalProjections: []indexmodel.LexicalDocumentProjection{{
			ProjectionID: uuid.NewString(), EntityKind: derivedmodel.EntityKindNode,
			Fields: []indexmodel.LexicalFieldConfiguration{{LexicalFieldID: uuid.NewString(), SourceFieldID: fieldID.String(), IndexAnalyzerVersionID: string(analyzerID), SearchAnalyzerVersionID: string(analyzerID), EmitPositions: true, EmitOffsets: true}},
		}}},
		Partitioning: indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle}, LexicalConfiguration: &indexmodel.LexicalConfiguration{DefaultRanking: indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25}},
		SecurityPopulation:    indexmodel.SecurityPopulationBinding{SecurityPopulationID: populationID, SecurityPopulationVersionID: populationVersionID, MembershipPolicyFingerprint: membershipFingerprint},
		StructuralFingerprint: nativeLexicalDigest("index"), Lifecycle: indexmodel.VersionLifecyclePreparing, Readiness: catalogmodel.ReadinessPending, Revision: 1,
	}
	nodeID := uuid.New()
	ref := derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: nodeID.String(), Kind: derivedmodel.DataKindProperty, FieldID: fieldID.String()}
	graph := &nativeLexicalTestGraph{revision: 1, schemaRevision: 1, schema: schema, node: graphmodel.Node{ID: nodeID, DomainID: domainID, EntityRevision: 1, CanonicalFields: map[string]any{ref.Key(): "Graph Memory"}, DataRevisions: map[string]uint64{ref.Key(): 1}}}
	binding := retrievalmodel.SecurityBinding{
		PrincipalID: "principal", SpaceID: spaceID, DomainID: domainID.String(), AuthorizationRevision: "authorization-1",
		SecurityPopulationID: populationID, SecurityPopulationVersionID: populationVersionID, MembershipPolicyFingerprint: membershipFingerprint, Class: indexmodel.SecurityPopulationHomogeneous,
	}
	security, err := retrievalsecurity.NewStaticController(binding, []retrievalmodel.EntityRef{{Kind: derivedmodel.EntityKindNode, ID: nodeID.String()}})
	if err != nil {
		t.Fatal(err)
	}
	maintenance, err := maintenancescheduler.New(maintenancescheduler.Config{MaximumConcurrent: 1, MaximumPerDomain: 1, MaximumCPUUnits: 1, MaximumMemoryBytes: 512 << 20, MaximumIOBytes: 512 << 20})
	if err != nil {
		t.Fatal(err)
	}
	registry := lexicalruntime.NewRegistry()
	operation := indexmodel.OperationIntent{ID: indexmodel.OperationID(uuid.NewString()), Kind: indexmodel.OperationBuildVersion, State: indexmodel.OperationPending, TargetVersionID: version.ID}
	catalog := &nativeLexicalTestCatalog{version: &version, operation: &operation}
	root := t.TempDir()
	scope := indexservice.Scope{SpaceID: spaceID, DomainID: domainID.String()}
	scopeLister := &nativeLexicalTestScopes{scopes: []indexservice.Scope{scope}}
	service, err := newNativeLexicalRuntimeService(root, registry, catalog, scopeLister, graph, security, nil, maintenance, nil)
	if err != nil {
		t.Fatal(err)
	}
	service.reconcile(ctx)
	if _, err := registry.Describe(ctx, retrievalservice.LexicalExecuteRequest{Scope: indexservice.Scope{SpaceID: spaceID, DomainID: domainID.String()}, IndexVersionID: version.ID}); err == nil {
		t.Fatal("preparing lexical version was registered for serving")
	}
	ready, err := service.ReadyForLexicalActivation(ctx, indexservice.Scope{SpaceID: spaceID, DomainID: domainID.String()}, version)
	if err != nil || !ready {
		t.Fatalf("lexical activation readiness=%v err=%v", ready, err)
	}
	if operation.State != indexmodel.OperationSucceeded {
		t.Fatalf("lexical build operation state=%s", operation.State)
	}
	version.Lifecycle = indexmodel.VersionLifecycleActive
	version.Readiness = catalogmodel.ReadinessReady
	service.reconcile(ctx)
	promotionScopes, err := service.PromotionScopes(ctx)
	if err != nil || len(promotionScopes) != 1 || promotionScopes[0].IndexVersionID != string(version.ID) || promotionScopes[0].Revision != 1 {
		t.Fatalf("promotion scopes=%+v err=%v", promotionScopes, err)
	}
	runtime, err := lexicalruntime.New(registry)
	if err != nil {
		t.Fatal(err)
	}
	result, err := runtime.ExecuteLexical(ctx, retrievalservice.LexicalExecuteRequest{
		Scope: indexservice.Scope{SpaceID: spaceID, DomainID: domainID.String()}, PrincipalID: "principal", RequestedRevision: 1, IndexID: indexID,
		Expression: lexicalexecution.Term("graph"), Limit: 10,
		Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact, PartialResults: retrievalmodel.PartialResultsDisallow},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Result.Results) != 1 || result.Result.Results[0].Entity.ID != nodeID.String() || result.Result.Evidence.ServedRevision != 1 {
		t.Fatalf("native lexical result = %+v", result.Result)
	}
	if graph.pins != 1 {
		t.Fatalf("graph pins=%d, want 1", graph.pins)
	}
	graph.revision = 2
	graph.node.EntityRevision = 2
	graph.node.CanonicalFields[ref.Key()] = "Native Search"
	graph.node.DataRevisions[ref.Key()] = 2
	service.reconcile(ctx)
	result, err = runtime.ExecuteLexical(ctx, retrievalservice.LexicalExecuteRequest{
		Scope: indexservice.Scope{SpaceID: spaceID, DomainID: domainID.String()}, PrincipalID: "principal", RequestedRevision: 2, IndexID: indexID,
		Expression: lexicalexecution.Term("native"), Limit: 10,
		Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact, PartialResults: retrievalmodel.PartialResultsDisallow},
	})
	if err != nil || len(result.Result.Results) != 1 || result.Result.Evidence.ServedRevision != 2 {
		t.Fatalf("advanced native lexical result=%+v err=%v", result.Result, err)
	}
	historical, err := runtime.ExecuteLexical(ctx, retrievalservice.LexicalExecuteRequest{
		Scope: indexservice.Scope{SpaceID: spaceID, DomainID: domainID.String()}, PrincipalID: "principal", RequestedRevision: 1, IndexID: indexID,
		Expression: lexicalexecution.Term("graph"), Limit: 10,
		Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact, PartialResults: retrievalmodel.PartialResultsDisallow},
	})
	if err != nil || len(historical.Result.Results) != 1 || historical.Result.Evidence.ServedRevision != 1 {
		t.Fatalf("historical native lexical result=%+v err=%v", historical.Result, err)
	}
	if graph.pins != 2 {
		t.Fatalf("graph pins after advance=%d, want 2", graph.pins)
	}

	request := retrievalservice.LexicalExecuteRequest{
		Scope: scope, PrincipalID: "principal", RequestedRevision: 2, IndexID: indexID,
		Expression: lexicalexecution.Term("native"), Limit: 10,
		Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact, PartialResults: retrievalmodel.PartialResultsDisallow},
	}
	scopeLister.existing = map[string]bool{nativeLexicalScopeKey(spaceID, domainID.String()): true}
	scopeLister.scopes = nil
	service.reconcile(ctx)
	if _, err := runtime.ExecuteLexical(ctx, request); err != nil {
		t.Fatalf("temporary scope omission made active lexical retrieval unavailable: %v", err)
	}
	if graph.pins != 2 {
		t.Fatalf("graph pins after temporary scope omission=%d, want 2", graph.pins)
	}
	scopeLister.listErr = errors.New("temporary scope discovery failure")
	service.reconcile(ctx)
	scopeLister.listErr = nil
	if _, err := runtime.ExecuteLexical(ctx, request); err != nil {
		t.Fatalf("scope discovery failure made active lexical retrieval unavailable: %v", err)
	}

	scopeLister.scopes = []indexservice.Scope{scope}
	catalog.listErr = errors.New("temporary catalog read failure")
	service.reconcile(ctx)
	catalog.listErr = nil
	if _, err := runtime.ExecuteLexical(ctx, request); err != nil {
		t.Fatalf("per-scope catalog failure made active lexical retrieval unavailable: %v", err)
	}

	if err := service.Close(); err != nil {
		t.Fatal(err)
	}
	if graph.pins != 0 {
		t.Fatalf("graph pins after close=%d, want 0", graph.pins)
	}

	// A fresh process-local registry must rehydrate the durable active version
	// from catalog state after restart, without a manual registration call.
	restartedRegistry := lexicalruntime.NewRegistry()
	restartedRuntime, err := lexicalruntime.New(restartedRegistry)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restartedRuntime.ExecuteLexical(ctx, request); err == nil {
		t.Fatal("native lexical request unexpectedly succeeded before runtime rehydration")
	} else {
		var retrievalErr *retrievalmodel.Error
		if !errors.As(err, &retrievalErr) || retrievalErr.Reason != retrievalmodel.ReasonIndexNotReady {
			t.Fatalf("pre-rehydration error = %v, want INDEX_NOT_READY", err)
		}
	}
	restarted, err := newNativeLexicalRuntimeService(root, restartedRegistry, catalog, scopeLister, graph, security, nil, maintenance, nil)
	if err != nil {
		t.Fatal(err)
	}
	restarted.reconcile(ctx)
	result, err = restartedRuntime.ExecuteLexical(ctx, request)
	if err != nil || len(result.Result.Results) != 1 || result.Result.Evidence.ServedRevision != 2 {
		t.Fatalf("restarted required lexical result=%+v err=%v", result.Result, err)
	}
	catalog.version.Readiness = catalogmodel.ReadinessBlocked
	restarted.reconcile(ctx)
	if _, err := restartedRuntime.ExecuteLexical(ctx, request); err == nil {
		t.Fatal("non-ready catalog version remained registered for retrieval")
	}
	catalog.version.Readiness = catalogmodel.ReadinessReady
	restarted.reconcile(ctx)
	if _, err := restartedRuntime.ExecuteLexical(ctx, request); err != nil {
		t.Fatalf("ready catalog version was not re-registered: %v", err)
	}
	scopeLister.scopes = nil
	scopeLister.existing[nativeLexicalScopeKey(spaceID, domainID.String())] = false
	restarted.reconcile(ctx)
	if _, err := restartedRegistry.Describe(ctx, request); err == nil {
		t.Fatal("scope remained registered after authoritative scope deletion")
	}
	if err := restarted.Close(); err != nil {
		t.Fatal(err)
	}
	if graph.pins != 0 {
		t.Fatalf("graph pins after restarted service close=%d, want 0", graph.pins)
	}
}

func nativeLexicalTestPipeline() analyzercatalog.Pipeline {
	return analyzercatalog.Pipeline{
		Tokenizer:     analyzercatalog.Component{Kind: analyzercatalog.ComponentTokenizer, Implementation: "standard"},
		TokenFilters:  []analyzercatalog.Component{{Kind: analyzercatalog.ComponentTokenFilter, Implementation: "lowercase"}},
		EmitPositions: true, EmitOffsets: true, OffsetUnit: lexicalanalyzer.OffsetUnitUTF8Bytes,
	}
}

func nativeLexicalDigest(value string) string {
	digest := sha256.Sum256([]byte(value))
	return hex.EncodeToString(digest[:])
}
