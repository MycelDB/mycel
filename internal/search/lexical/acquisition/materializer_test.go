package acquisition

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalsecurity "github.com/myceldb/mycel/internal/retrieval/security"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

const (
	materializerEdgeProjection = "00000000-0000-4000-8000-000000000061"
	materializerEdgeField      = "00000000-0000-4000-8000-000000000074"
)

type fakeEntitySource struct {
	current      uint64
	overlay      SecurityOverlay
	catchup      EntityMaterialization
	fallback     EntityMaterialization
	lastCatchup  CatchupRequest
	lastFallback FallbackRequest
}

func (f *fakeEntitySource) CurrentRevision(context.Context, retrievalsecurity.Scope) (uint64, error) {
	return f.current, nil
}

func (f *fakeEntitySource) SecurityOverlay(context.Context, retrievalsecurity.Scope, string, retrievalmodel.SecurityBinding) (SecurityOverlay, error) {
	return f.overlay, nil
}

func (f *fakeEntitySource) CaptureCatchup(_ context.Context, request CatchupRequest) (EntityMaterialization, error) {
	f.lastCatchup = request
	return f.catchup, nil
}

func (f *fakeEntitySource) CaptureAuthorizedFallback(_ context.Context, request FallbackRequest) (EntityMaterialization, error) {
	f.lastFallback = request
	return f.fallback, nil
}

func TestMaterializingSourceBuildsStableCatchupDocuments(t *testing.T) {
	plan, binding := materializerPlan(t)
	node := materializerNode(t, "00000000-0000-4000-8000-000000000091", 3, "Graph Memory")
	source := &fakeEntitySource{catchup: EntityMaterialization{CompleteThrough: 3, Nodes: []graphmodel.Node{node}, SourceBytes: 64, WorkingMemoryBytes: 32}}
	materializer, err := NewMaterializingSource(acquisitionIndex, binding, plan, source)
	if err != nil {
		t.Fatal(err)
	}
	security := acquisitionSecurity(indexmodel.SecurityPopulationHomogeneous)
	result, err := materializer.MaterializeCatchup(context.Background(), CatchupRequest{IndexVersionID: acquisitionIndex, AfterRevision: 2, ThroughRevision: 3, Security: security})
	if err != nil {
		t.Fatal(err)
	}
	if result.CompleteThrough != 3 || result.SourceBytes != 64 || result.WorkingMemoryBytes == 0 || len(result.Snapshots) != 1 || source.lastCatchup.AfterRevision != 2 {
		t.Fatalf("materialization = %+v request=%+v", result, source.lastCatchup)
	}
	snapshot := result.Snapshots[0]
	wantID, _ := lexicaldocument.LogicalDocumentID(acquisitionProjection, derivedmodel.EntityKindNode, node.ID.String())
	if len(snapshot.Documents) != 1 || snapshot.Documents[0].DocumentID != wantID || snapshot.Documents[0].ProjectionID != acquisitionProjection || snapshot.Statistics.Binding.SourceRevision != 3 {
		t.Fatalf("snapshot documents = %+v binding=%+v", snapshot.Documents, snapshot.Statistics.Binding)
	}
	terms := map[string]bool{}
	for _, entry := range snapshot.Index.Terms {
		terms[entry.Term] = true
	}
	if !terms["graph"] || !terms["memory"] {
		t.Fatalf("analyzed terms = %v", terms)
	}
}

func TestMaterializingSourceAuthorizedFallbackReadsExactNodeAndEdgeSet(t *testing.T) {
	plan, binding := materializerPlan(t)
	node := materializerNode(t, "00000000-0000-4000-8000-000000000091", 4, "Node Text")
	edge := materializerEdge(t, "00000000-0000-4000-8000-000000000092", 4, "Edge Text")
	authorized := []retrievalmodel.EntityRef{{Kind: derivedmodel.EntityKindNode, ID: node.ID.String()}, {Kind: derivedmodel.EntityKindEdge, ID: edge.ID.String()}}
	source := &fakeEntitySource{fallback: EntityMaterialization{CompleteThrough: 4, Nodes: []graphmodel.Node{node}, Edges: []graphmodel.Edge{edge}}}
	materializer, err := NewMaterializingSource(acquisitionIndex, binding, plan, source)
	if err != nil {
		t.Fatal(err)
	}
	result, err := materializer.MaterializeAuthorizedFallback(context.Background(), FallbackRequest{IndexVersionID: acquisitionIndex, Revision: 4, Security: acquisitionSecurity(indexmodel.SecurityPopulationMixed), AuthorizedEntities: authorized})
	if err != nil {
		t.Fatal(err)
	}
	if result.MissingRepresentations != 0 || len(result.Snapshots) != 1 || len(result.Snapshots[0].Documents) != 2 || len(source.lastFallback.AuthorizedEntities) != 2 {
		t.Fatalf("fallback materialization = %+v request=%+v", result, source.lastFallback)
	}
	observed := map[string]string{}
	for _, document := range result.Snapshots[0].Documents {
		observed[document.OwnerID] = document.ProjectionID
	}
	if observed[node.ID.String()] != acquisitionProjection || observed[edge.ID.String()] != materializerEdgeProjection {
		t.Fatalf("owner/projection mapping = %v", observed)
	}
}

func TestMaterializingSourceFallbackFailsClosedForOmissionAndUnauthorizedCapture(t *testing.T) {
	plan, binding := materializerPlan(t)
	first := materializerNode(t, "00000000-0000-4000-8000-000000000091", 4, "First")
	second := materializerNode(t, "00000000-0000-4000-8000-000000000092", 4, "Second")
	authorized := []retrievalmodel.EntityRef{{Kind: derivedmodel.EntityKindNode, ID: first.ID.String()}, {Kind: derivedmodel.EntityKindNode, ID: second.ID.String()}}
	omittedSource := &fakeEntitySource{fallback: EntityMaterialization{CompleteThrough: 4, Nodes: []graphmodel.Node{first}}}
	omitted, _ := NewMaterializingSource(acquisitionIndex, binding, plan, omittedSource)
	result, err := omitted.MaterializeAuthorizedFallback(context.Background(), FallbackRequest{IndexVersionID: acquisitionIndex, Revision: 4, Security: acquisitionSecurity(indexmodel.SecurityPopulationMixed), AuthorizedEntities: authorized})
	if err != nil || result.MissingRepresentations == 0 || len(result.Snapshots) != 0 {
		t.Fatalf("omitted fallback = %+v err=%v", result, err)
	}

	unauthorized := materializerNode(t, "00000000-0000-4000-8000-000000000099", 4, "Secret")
	unauthorizedSource := &fakeEntitySource{fallback: EntityMaterialization{CompleteThrough: 4, Nodes: []graphmodel.Node{first, second, unauthorized}}}
	denied, _ := NewMaterializingSource(acquisitionIndex, binding, plan, unauthorizedSource)
	_, err = denied.MaterializeAuthorizedFallback(context.Background(), FallbackRequest{IndexVersionID: acquisitionIndex, Revision: 4, Security: acquisitionSecurity(indexmodel.SecurityPopulationMixed), AuthorizedEntities: authorized})
	assertReason(t, err, retrievalmodel.ReasonAuthorizationChanged)
}

func TestMaterializingSourceEnforcesEffectiveAnalysisBudgets(t *testing.T) {
	plan, binding := materializerPlan(t)
	node := materializerNode(t, "00000000-0000-4000-8000-000000000091", 3, "Graph Memory")
	security := acquisitionSecurity(indexmodel.SecurityPopulationHomogeneous)
	cases := []struct {
		name   string
		reason retrievalmodel.Reason
		budget func() retrievalmodel.CoverageBudget
		batch  EntityMaterialization
	}{
		{name: "source bytes", reason: retrievalmodel.ReasonLexicalCatchupByteLimitExceeded, budget: func() retrievalmodel.CoverageBudget {
			value := retrievalmodel.DefaultCoverageBudget()
			value.MaximumLexicalSourceBytes = 64
			return value
		}, batch: EntityMaterialization{CompleteThrough: 3, Nodes: []graphmodel.Node{node}, SourceBytes: 65}},
		{name: "documents", reason: retrievalmodel.ReasonLexicalCatchupDocumentLimitExceeded, budget: func() retrievalmodel.CoverageBudget {
			value := retrievalmodel.DefaultCoverageBudget()
			value.MaximumQueryLocalLexicalDocuments = 1
			return value
		}, batch: EntityMaterialization{CompleteThrough: 3, Nodes: []graphmodel.Node{node, materializerNode(t, "00000000-0000-4000-8000-000000000092", 3, "Second")}}},
		{name: "working memory", reason: retrievalmodel.ReasonCoverageMemoryLimitExceeded, budget: func() retrievalmodel.CoverageBudget {
			value := retrievalmodel.DefaultCoverageBudget()
			value.MaximumWorkingMemoryBytes = 1
			return value
		}, batch: EntityMaterialization{CompleteThrough: 3, Nodes: []graphmodel.Node{node}}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			source := &fakeEntitySource{catchup: test.batch}
			materializer, _ := NewMaterializingSource(acquisitionIndex, binding, plan, source)
			_, err := materializer.MaterializeCatchup(context.Background(), CatchupRequest{IndexVersionID: acquisitionIndex, AfterRevision: 2, ThroughRevision: 3, Security: security, Budget: test.budget()})
			assertReason(t, err, test.reason)
		})
	}
}

func TestMaterializingSourceHonorsCancellationAndPlanBinding(t *testing.T) {
	plan, binding := materializerPlan(t)
	source := &fakeEntitySource{catchup: EntityMaterialization{CompleteThrough: 3, Nodes: []graphmodel.Node{materializerNode(t, "00000000-0000-4000-8000-000000000091", 3, "Text")}}}
	badBinding := binding
	badBinding.DocumentPlanFingerprint = acquisitionDigest("wrong-plan")
	if _, err := NewMaterializingSource(acquisitionIndex, badBinding, plan, source); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad plan binding error = %v", err)
	}
	materializer, _ := NewMaterializingSource(acquisitionIndex, binding, plan, source)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := materializer.MaterializeCatchup(ctx, CatchupRequest{IndexVersionID: acquisitionIndex, AfterRevision: 2, ThroughRevision: 3, Security: acquisitionSecurity(indexmodel.SecurityPopulationHomogeneous)})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation error = %v", err)
	}
}

func materializerPlan(t *testing.T) (*lexicaldocument.Plan, lexicaltarget.Binding) {
	t.Helper()
	domainID := uuid.MustParse(acquisitionDomain)
	sourceFieldID := uuid.MustParse(acquisitionSource)
	analyzerVersion := analyzercatalog.Version{
		ID:         analyzercatalog.VersionID(acquisitionIndexAV),
		AnalyzerID: analyzercatalog.ID("00000000-0000-4000-8000-000000000075"),
		SpaceID:    acquisitionSpace,
		DomainID:   acquisitionDomain,
		IndexPipeline: analyzercatalog.Pipeline{
			Tokenizer: analyzercatalog.Component{Kind: analyzercatalog.ComponentTokenizer, Implementation: "standard"},
			TokenFilters: []analyzercatalog.Component{{
				Kind: analyzercatalog.ComponentTokenFilter, Implementation: "lowercase",
			}},
			EmitPositions: true,
			EmitOffsets:   true,
			OffsetUnit:    lexicalanalyzer.OffsetUnitUTF8Bytes,
		},
		SearchPipeline: analyzercatalog.Pipeline{
			Tokenizer: analyzercatalog.Component{Kind: analyzercatalog.ComponentTokenizer, Implementation: "standard"},
			TokenFilters: []analyzercatalog.Component{{
				Kind: analyzercatalog.ComponentTokenFilter, Implementation: "lowercase",
			}},
			EmitPositions: true,
			EmitOffsets:   true,
			OffsetUnit:    lexicalanalyzer.OffsetUnitUTF8Bytes,
		},
		StructuralFingerprint: acquisitionDigest("materializer-analyzer"),
		Lifecycle:             catalogmodel.LifecycleActive,
		Readiness:             catalogmodel.ReadinessReady,
	}
	schema := schemamodel.DomainSchema{
		DomainID:  domainID,
		NodeTypes: []schemamodel.NodeType{{ID: uuid.MustParse("00000000-0000-4000-8000-000000000081"), Payload: []schemamodel.FieldSpec{{ID: sourceFieldID, Name: "body", Type: schemamodel.FieldTypeString}}}},
		EdgeTypes: []schemamodel.EdgeType{{ID: uuid.MustParse("00000000-0000-4000-8000-000000000082"), Payload: []schemamodel.FieldSpec{{ID: sourceFieldID, Name: "body", Type: schemamodel.FieldTypeString}}}},
		Catalog:   schemamodel.DomainCatalog{AnalyzerVersions: map[analyzercatalog.VersionID]analyzercatalog.Version{analyzerVersion.ID: analyzerVersion}},
	}
	version := indexmodel.Version{
		ID:       indexmodel.IndexVersionID(acquisitionIndex),
		SpaceID:  acquisitionSpace,
		DomainID: acquisitionDomain,
		Kind:     indexmodel.KindLexical,
		Membership: indexmodel.MembershipDefinition{LexicalProjections: []indexmodel.LexicalDocumentProjection{
			{ProjectionID: acquisitionProjection, EntityKind: derivedmodel.EntityKindNode, Fields: []indexmodel.LexicalFieldConfiguration{{LexicalFieldID: acquisitionField, SourceFieldID: acquisitionSource, IndexAnalyzerVersionID: acquisitionIndexAV, SearchAnalyzerVersionID: acquisitionIndexAV, EmitPositions: true, EmitOffsets: true}}},
			{ProjectionID: materializerEdgeProjection, EntityKind: derivedmodel.EntityKindEdge, Fields: []indexmodel.LexicalFieldConfiguration{{LexicalFieldID: materializerEdgeField, SourceFieldID: acquisitionSource, IndexAnalyzerVersionID: acquisitionIndexAV, SearchAnalyzerVersionID: acquisitionIndexAV, EmitPositions: true, EmitOffsets: true}}},
		}},
	}
	plan, err := lexicaldocument.Compile(schema, version)
	if err != nil {
		t.Fatal(err)
	}
	binding := acquisitionBinding(acquisitionSecurity(indexmodel.SecurityPopulationHomogeneous), 1)
	binding.DocumentPlanFingerprint = plan.CompatibilityFingerprint
	return plan, binding
}

func materializerNode(t *testing.T, id string, revision uint64, text string) graphmodel.Node {
	t.Helper()
	nodeID := uuid.MustParse(id)
	ref := derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: nodeID.String(), Kind: derivedmodel.DataKindPayload, FieldID: acquisitionSource}
	return graphmodel.Node{ID: nodeID, DomainID: uuid.MustParse(acquisitionDomain), EntityRevision: revision, DataRevisions: map[string]uint64{ref.Key(): revision}, CanonicalFields: map[string]any{ref.Key(): text}}
}

func materializerEdge(t *testing.T, id string, revision uint64, text string) graphmodel.Edge {
	t.Helper()
	edgeID := uuid.MustParse(id)
	ref := derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindEdge, EntityID: edgeID.String(), Kind: derivedmodel.DataKindPayload, FieldID: acquisitionSource}
	return graphmodel.Edge{ID: edgeID, DomainID: uuid.MustParse(acquisitionDomain), EntityRevision: revision, DataRevisions: map[string]uint64{ref.Key(): revision}, CanonicalFields: map[string]any{ref.Key(): text}}
}
