package runtime

import (
	"context"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalsecurity "github.com/myceldb/mycel/internal/retrieval/security"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	lexicalacquisition "github.com/myceldb/mycel/internal/search/lexical/acquisition"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalexecution "github.com/myceldb/mycel/internal/search/lexical/execution"
	lexicalmerge "github.com/myceldb/mycel/internal/search/lexical/merge"
	lexicalreadview "github.com/myceldb/mycel/internal/search/lexical/readview"
	lexicalserving "github.com/myceldb/mycel/internal/search/lexical/serving"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

const (
	runtimeSpace       = "space-runtime"
	runtimeDomain      = "00000000-0000-4000-8000-000000000010"
	runtimeIndexID     = "00000000-0000-4000-8000-000000000040"
	runtimeVersionID   = "00000000-0000-4000-8000-000000000050"
	runtimeProjection  = "00000000-0000-4000-8000-000000000060"
	runtimeField       = "00000000-0000-4000-8000-000000000070"
	runtimeSourceField = "00000000-0000-4000-8000-000000000071"
	runtimeAnalyzer    = "00000000-0000-4000-8000-000000000072"
	runtimePopulation  = "00000000-0000-4000-8000-000000000110"
	runtimePopVersion  = "00000000-0000-4000-8000-000000000111"
	runtimeOwner       = "00000000-0000-4000-8000-000000000091"
)

type runtimeProvider struct {
	resolved    Resolved
	description Description
}

func (p runtimeProvider) Resolve(context.Context, retrievalservice.LexicalExecuteRequest) (Resolved, error) {
	return p.resolved, nil
}

func (p runtimeProvider) Describe(context.Context, retrievalservice.LexicalExecuteRequest) (Description, error) {
	return p.description, nil
}

type runtimeResolver map[analyzercatalog.VersionID]lexicalanalyzer.CompiledVersion

func (r runtimeResolver) ResolveAnalyzerVersion(_ context.Context, id analyzercatalog.VersionID) (lexicalanalyzer.CompiledVersion, error) {
	value, ok := r[id]
	if !ok {
		return lexicalanalyzer.CompiledVersion{}, fmt.Errorf("missing analyzer %s", id)
	}
	return value, nil
}

type runtimeCertifier struct {
	certification lexicalacquisition.PopulationCertification
}

func (c runtimeCertifier) Certify(context.Context, retrievalmodel.SecurityBinding, string) (lexicalacquisition.PopulationCertification, error) {
	return c.certification, nil
}

type runtimeSource struct {
	current  uint64
	fallback lexicalacquisition.Materialization
}

func (s runtimeSource) CurrentRevision(context.Context, retrievalsecurity.Scope) (uint64, error) {
	return s.current, nil
}
func (runtimeSource) SecurityOverlay(context.Context, retrievalsecurity.Scope, string, retrievalmodel.SecurityBinding) (lexicalacquisition.SecurityOverlay, error) {
	return lexicalacquisition.SecurityOverlay{}, nil
}
func (runtimeSource) MaterializeCatchup(context.Context, lexicalacquisition.CatchupRequest) (lexicalacquisition.Materialization, error) {
	return lexicalacquisition.Materialization{}, fmt.Errorf("unexpected catch-up")
}
func (s runtimeSource) MaterializeAuthorizedFallback(context.Context, lexicalacquisition.FallbackRequest) (lexicalacquisition.Materialization, error) {
	return s.fallback, nil
}

func TestRuntimeExecutesHomogeneousExactDAATAndExplainsWithoutServing(t *testing.T) {
	compiled := runtimeCompiledAnalyzer(t)
	security := runtimeSecurity(indexmodel.SecurityPopulationHomogeneous)
	binding := runtimeBinding(security, 1)
	document := runtimeDocument(compiled.CompatibilityFingerprint, 1, "graph")
	owner, store := runtimeOwnerFor(t, binding, compiled.CompatibilityFingerprint, document)
	defer owner.Close()
	defer store.Reclaim()
	controller, err := retrievalsecurity.NewStaticController(security, nil)
	if err != nil {
		t.Fatal(err)
	}
	certification := runtimeCertification(security, compiled.CompatibilityFingerprint, true)
	acquirer, err := lexicalacquisition.New(runtimeVersionID, owner, controller, runtimeCertifier{certification}, runtimeSource{current: 1})
	if err != nil {
		t.Fatal(err)
	}
	bindings := certification.AnalyzerBindings
	runtime, err := New(runtimeProvider{
		resolved:    Resolved{IndexID: runtimeIndexID, IndexVersionID: runtimeVersionID, Acquirer: acquirer, AnalyzerResolver: runtimeResolver{analyzercatalog.VersionID(runtimeAnalyzer): compiled}},
		description: Description{IndexID: runtimeIndexID, IndexVersionID: runtimeVersionID, AnalyzerBindings: bindings},
	})
	if err != nil {
		t.Fatal(err)
	}
	request := runtimeRequest(security, lexicalexecution.Term("Graph"))
	result, err := runtime.ExecuteLexical(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Result.Results) != 1 || result.Result.Results[0].Entity.ID != runtimeOwner || result.Result.Results[0].LexicalEvidence == nil || result.Result.Statistics.PostingsDecoded == 0 {
		t.Fatalf("result=%+v", result)
	}
	explained, err := runtime.ExplainLexical(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(explained.Operators) != 3 || explained.Operators[0].Kind != retrievalservice.LexicalOperatorTermScan || explained.ResolvedIndexVersionID != runtimeVersionID {
		t.Fatalf("explain=%+v", explained)
	}
}

func TestRuntimeExecutesAuthorizedMixedPopulationFallback(t *testing.T) {
	compiled := runtimeCompiledAnalyzer(t)
	security := runtimeSecurity(indexmodel.SecurityPopulationMixed)
	binding := runtimeBinding(security, 1)
	owner, err := lexicalserving.NewOwner(runtimeVersionID, binding, lexicalserving.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	entity := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: runtimeOwner}
	controller, err := retrievalsecurity.NewStaticController(security, []retrievalmodel.EntityRef{entity})
	if err != nil {
		t.Fatal(err)
	}
	fallback := runtimeSnapshot(t, runtimeBinding(security, 2), runtimeDocument(compiled.CompatibilityFingerprint, 2, "authorized"))
	certification := runtimeCertification(security, compiled.CompatibilityFingerprint, false)
	acquirer, err := lexicalacquisition.New(runtimeVersionID, owner, controller, runtimeCertifier{certification}, runtimeSource{current: 2, fallback: lexicalacquisition.Materialization{Snapshots: []lexicaltarget.Snapshot{fallback}, CompleteThrough: 2}})
	if err != nil {
		t.Fatal(err)
	}
	runtime, _ := New(runtimeProvider{resolved: Resolved{IndexID: runtimeIndexID, IndexVersionID: runtimeVersionID, Acquirer: acquirer, AnalyzerResolver: runtimeResolver{analyzercatalog.VersionID(runtimeAnalyzer): compiled}}})
	request := runtimeRequest(security, lexicalexecution.Term("authorized"))
	request.RequestedRevision = 2
	request.EligibleEntities = []retrievalmodel.EntityRef{entity}
	request.Policy.Coverage = retrievalmodel.CoverageSnapshotComplete
	result, err := runtime.ExecuteLexical(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Result.Results) != 1 || result.Result.Evidence.AccessPaths[0].Fallback != retrievalmodel.FallbackAuthorizedExactScan {
		t.Fatalf("result=%+v", result)
	}
}

func runtimeRequest(security retrievalmodel.SecurityBinding, expression *lexicalexecution.Expression) retrievalservice.LexicalExecuteRequest {
	return retrievalservice.LexicalExecuteRequest{
		Scope: indexservice.Scope{SpaceID: runtimeSpace, DomainID: runtimeDomain}, PrincipalID: security.PrincipalID, AuthSessionID: security.AuthSessionID,
		IndexID: runtimeIndexID, IndexVersionID: runtimeVersionID, Expression: expression, Limit: 10,
		Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyExact},
	}
}

func runtimeCompiledAnalyzer(t *testing.T) lexicalanalyzer.CompiledVersion {
	t.Helper()
	pipeline := analyzercatalog.Pipeline{
		Tokenizer:     analyzercatalog.Component{Kind: analyzercatalog.ComponentTokenizer, Implementation: "standard"},
		TokenFilters:  []analyzercatalog.Component{{Kind: analyzercatalog.ComponentTokenFilter, Implementation: "lowercase"}},
		EmitPositions: true, EmitOffsets: true, OffsetUnit: lexicalanalyzer.OffsetUnitUTF8Bytes,
	}
	compiled, err := lexicalanalyzer.CompileVersion(analyzercatalog.Version{
		ID: runtimeAnalyzer, AnalyzerID: "00000000-0000-4000-8000-000000000073", StructuralFingerprint: runtimeDigest("analyzer-structure"),
		IndexPipeline: pipeline, SearchPipeline: pipeline, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
	})
	if err != nil {
		t.Fatal(err)
	}
	return compiled
}

func runtimeOwnerFor(t *testing.T, binding lexicaltarget.Binding, fingerprint string, documents ...lexicaldocument.Document) (*lexicalserving.Owner, *lexicalmerge.Store) {
	t.Helper()
	store, err := lexicalmerge.OpenStore(context.Background(), t.TempDir(), runtimeVersionID, binding)
	if err != nil {
		t.Fatal(err)
	}
	segment, statistics, err := store.PublishSegment(context.Background(), lexicaltarget.BuildInput{SegmentID: uuid.NewString(), IndexVersionID: runtimeVersionID, Binding: binding, Documents: documents})
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.Publish(context.Background(), lexicalmerge.Manifest{GenerationID: uuid.NewString(), Segments: []lexicalmerge.SegmentReference{segment}, Statistics: statistics}, "")
	if err != nil {
		t.Fatal(err)
	}
	generation, err := store.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	owner, err := lexicalserving.NewOwner(runtimeVersionID, binding, lexicalserving.Options{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = owner.Publish(context.Background(), lexicalserving.Publication{
		Generation: generation, AnalyzerBindings: runtimeServingAnalyzers(fingerprint),
		Watermarks:   lexicalserving.Watermarks{BaseIndexed: 1, Durable: 1, Searchable: 1, Visible: 1},
		GraphVersion: lexicalserving.GraphVersion{Revision: 1, Digest: runtimeDigest("graph-1"), Release: func() error { return nil }},
	})
	if err != nil {
		t.Fatal(err)
	}
	return owner, store
}

func runtimeSnapshot(t *testing.T, binding lexicaltarget.Binding, documents ...lexicaldocument.Document) lexicaltarget.Snapshot {
	t.Helper()
	segmentID := uuid.NewString()
	payload, metadata, err := lexicaltarget.BuildBytes(context.Background(), lexicaltarget.BuildInput{SegmentID: segmentID, IndexVersionID: runtimeVersionID, Binding: binding, Documents: documents})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := lexicaltarget.OpenBytes(payload, lexicaltarget.OpenOptions{ExpectedSegmentID: segmentID, ExpectedIndexVersionID: runtimeVersionID, ExpectedSHA256: metadata.SHA256, ExpectedBinding: &binding})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	snapshot, err := reader.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func runtimeDocument(fingerprint string, revision uint64, term string) lexicaldocument.Document {
	documentID, _ := lexicaldocument.LogicalDocumentID(runtimeProjection, derivedmodel.EntityKindNode, runtimeOwner)
	return lexicaldocument.Document{
		ID: documentID, ProjectionID: runtimeProjection, OwnerKind: derivedmodel.EntityKindNode, OwnerID: runtimeOwner, DomainID: runtimeDomain, SourceRevision: revision,
		Fields: []lexicaldocument.Field{{LexicalFieldID: runtimeField, SourceFieldID: runtimeSourceField, IndexAnalyzerVersionID: runtimeAnalyzer, SearchAnalyzerVersionID: runtimeAnalyzer, IndexAnalyzerCompatibilityFingerprint: fingerprint, SearchAnalyzerCompatibilityFingerprint: fingerprint, EmitPositions: true, EmitOffsets: true, Length: 1,
			Values: []lexicaldocument.AnalyzedValue{{SourceRevision: revision, Tokens: []lexicalanalyzer.PipelineToken{{Term: term, Position: 0, PositionIncrement: 1, EndByte: uint32(len(term))}}}}}},
	}
}

func runtimeSecurity(class indexmodel.SecurityPopulationClass) retrievalmodel.SecurityBinding {
	return retrievalmodel.SecurityBinding{PrincipalID: "principal-runtime", AuthSessionID: "session-runtime", SpaceID: runtimeSpace, DomainID: runtimeDomain, AuthorizationRevision: runtimeDigest("authorization"), SecurityPopulationID: runtimePopulation, SecurityPopulationVersionID: runtimePopVersion, MembershipPolicyFingerprint: runtimeDigest("population"), Class: class}
}

func runtimeBinding(security retrievalmodel.SecurityBinding, revision uint64) lexicaltarget.Binding {
	return lexicaltarget.Binding{IndexStructuralFingerprint: runtimeDigest("index"), DocumentPlanFingerprint: runtimeDigest("plan"), DomainID: runtimeDomain, SecurityPopulationID: string(security.SecurityPopulationID), SecurityPopulationVersionID: string(security.SecurityPopulationVersionID), MembershipPolicyFingerprint: security.MembershipPolicyFingerprint, SourceRevision: revision}
}

func runtimeCertification(security retrievalmodel.SecurityBinding, fingerprint string, shared bool) lexicalacquisition.PopulationCertification {
	binding := runtimeBinding(security, 1)
	return lexicalacquisition.PopulationCertification{
		IndexVersionID: runtimeVersionID, IndexStructuralFingerprint: binding.IndexStructuralFingerprint, DocumentPlanFingerprint: binding.DocumentPlanFingerprint, DomainID: runtimeDomain,
		SecurityPopulationID: binding.SecurityPopulationID, SecurityPopulationVersionID: binding.SecurityPopulationVersionID, MembershipPolicyFingerprint: binding.MembershipPolicyFingerprint,
		Class: security.Class, SharedStatisticsCertified: shared, Projections: []lexicalacquisition.ProjectionBinding{{ProjectionID: runtimeProjection, EntityKind: derivedmodel.EntityKindNode}},
		AnalyzerBindings: runtimeReadAnalyzers(fingerprint),
	}
}

func runtimeServingAnalyzers(fingerprint string) []lexicalserving.AnalyzerBinding {
	return []lexicalserving.AnalyzerBinding{{LexicalFieldID: runtimeField, SourceFieldID: runtimeSourceField, IndexAnalyzerVersionID: runtimeAnalyzer, SearchAnalyzerVersionID: runtimeAnalyzer, IndexAnalyzerCompatibilityFingerprint: fingerprint, SearchAnalyzerCompatibilityFingerprint: fingerprint, EmitPositions: true, EmitOffsets: true}}
}

func runtimeReadAnalyzers(fingerprint string) []lexicalreadview.AnalyzerBinding {
	return []lexicalreadview.AnalyzerBinding{{LexicalFieldID: runtimeField, SourceFieldID: runtimeSourceField, IndexAnalyzerVersionID: runtimeAnalyzer, SearchAnalyzerVersionID: runtimeAnalyzer, IndexAnalyzerCompatibilityFingerprint: fingerprint, SearchAnalyzerCompatibilityFingerprint: fingerprint, EmitPositions: true, EmitOffsets: true}}
}

func runtimeDigest(seed string) string {
	digest := sha256.Sum256([]byte(seed))
	return fmt.Sprintf("%x", digest[:])
}
