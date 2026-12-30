package service

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	"github.com/myceldb/mycel/internal/embedding/numerical"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	indexhnsw "github.com/myceldb/mycel/internal/index/hnsw"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	indexstorage "github.com/myceldb/mycel/internal/index/storage"
	"github.com/myceldb/mycel/internal/projection"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalsecurity "github.com/myceldb/mycel/internal/retrieval/security"
)

func TestExactReadViewCoveragePoliciesRemainIndependent(t *testing.T) {
	fixture := newIndexedFixture(t)
	request := fixture.request()
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyExact}
	result, err := fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 1 || result.Results[0].Entity.ID != fixture.entityA.ID || result.Evidence.AchievedPolicy.Coverage != retrievalmodel.CoverageIndexOnly {
		t.Fatalf("index-only result=%+v evidence=%+v", result.Results, result.Evidence)
	}
	if result.Statistics.VectorsScored != 1 {
		t.Fatalf("index-only stats=%+v", result.Statistics)
	}

	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact}
	result, err = fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 2 || result.Results[0].Entity.ID != fixture.entityB.ID || result.Results[1].Entity.ID != fixture.entityA.ID {
		t.Fatalf("snapshot-complete results=%+v", result.Results)
	}
	if result.Results[0].Evidence[0].Fallback != retrievalmodel.FallbackPendingExactScan || result.Results[1].Evidence[0].Fallback != retrievalmodel.FallbackNone {
		t.Fatalf("fallback evidence=%+v", result.Results)
	}
	if result.Evidence.AchievedPolicy.Coverage != retrievalmodel.CoverageSnapshotComplete || result.Evidence.Partial {
		t.Fatalf("snapshot evidence=%+v", result.Evidence)
	}

	request.Policy = retrievalmodel.RetrievalPolicy{
		Coverage: retrievalmodel.CoverageWaitForIndex, Accuracy: retrievalmodel.AccuracyExact,
		CoverageBudget: &retrievalmodel.CoverageBudget{MaximumWait: 10 * time.Millisecond},
	}
	_, err = fixture.module.ExecuteExact(context.Background(), request)
	assertReason(t, err, retrievalmodel.ReasonIndexWaitTimeout)
}

func TestVectorReadViewPinsGenerationUntilReaderCloses(t *testing.T) {
	fixture := newIndexedFixture(t)
	request := fixture.request()
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly}
	view, err := fixture.module.OpenVectorReadView(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.GenerationHandles) != 1 {
		t.Fatalf("handles=%d", len(view.GenerationHandles))
	}
	manifest := view.GenerationHandles[0].Manifest()
	if _, err := fixture.store.Deactivate(context.Background(), fixture.version.ID, manifest.Header.PartitionID); err != nil {
		t.Fatal(err)
	}
	if err := fixture.store.Retire(context.Background(), manifest.Header.GenerationID); !errors.Is(err, indexstorage.ErrPinned) {
		t.Fatalf("retire while pinned error=%v", err)
	}
	if err := view.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fixture.store.Retire(context.Background(), manifest.Header.GenerationID); err != nil {
		t.Fatalf("retire after close: %v", err)
	}
}

func TestSnapshotCompleteUsesFullFallbackOrExplicitPartialResult(t *testing.T) {
	fixture := newIndexedFixture(t)
	request := fixture.request()
	request.Policy = retrievalmodel.RetrievalPolicy{
		Coverage:       retrievalmodel.CoverageSnapshotComplete,
		CoverageBudget: &retrievalmodel.CoverageBudget{MaximumPendingRevisionSpan: 1},
	}
	result, err := fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 2 {
		t.Fatalf("results=%+v", result.Results)
	}
	for _, item := range result.Results {
		if item.Evidence[0].Fallback != retrievalmodel.FallbackFullExactScan || item.Evidence[0].IndexGenerationID != "" {
			t.Fatalf("full fallback evidence=%+v", item.Evidence)
		}
	}

	request.DisableFullFallback = true
	request.Policy.PartialResults = retrievalmodel.PartialResultsAllow
	result, err = fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 1 || result.Results[0].Entity.ID != fixture.entityA.ID || !result.Evidence.Partial || !result.Evidence.Truncated || result.Evidence.AchievedPolicy.Coverage != retrievalmodel.CoverageIndexOnly {
		t.Fatalf("partial result=%+v evidence=%+v", result.Results, result.Evidence)
	}
	foundUncovered := false
	for _, path := range result.Evidence.AccessPaths {
		if path.PathID == "vector-uncovered" && path.OutstandingWork == 1 && path.Partial {
			foundUncovered = true
		}
	}
	if !foundUncovered {
		t.Fatalf("partial paths=%+v", result.Evidence.AccessPaths)
	}
}

func TestSnapshotCompleteFailsAtEveryVectorCoverageLimit(t *testing.T) {
	fixture := newIndexedFixture(t)
	request := fixture.request()
	request.DisableFullFallback = true
	request.Policy = retrievalmodel.RetrievalPolicy{
		Coverage:       retrievalmodel.CoverageSnapshotComplete,
		CoverageBudget: &retrievalmodel.CoverageBudget{MaximumPendingExactVectors: 1, MaximumPendingRevisionSpan: 1},
	}
	// Two pending vectors force the count reason before any vector read.
	fixture.population.refs = append(fixture.population.refs, retrievalmodel.EmbeddingReference{
		EmbeddingID: uuid.NewString(), SetID: uuid.NewString(), DefinitionVersionID: fixture.definitionID,
		Entity: retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: uuid.NewString()}, PartitionKey: indexmodel.SinglePartitionKey,
	})
	_, err := fixture.module.ExecuteExact(context.Background(), request)
	assertReason(t, err, retrievalmodel.ReasonPendingExactVectorLimitExceeded)

	request.Policy.CoverageBudget.MaximumPendingExactVectors = 10
	_, err = fixture.module.ExecuteExact(context.Background(), request)
	assertReason(t, err, retrievalmodel.ReasonPendingRevisionSpanLimitExceeded)
}

func TestCoverageSelectionReportsEachIndependentLimit(t *testing.T) {
	base := retrievalmodel.DefaultCoverageBudget()
	tests := []struct {
		name        string
		direct      bool
		class       indexmodel.SecurityPopulationClass
		searchable  uint64
		visible     uint64
		pending     uint64
		population  uint64
		vectorBytes uint64
		budget      retrievalmodel.CoverageBudget
		disableFull bool
		reason      retrievalmodel.Reason
	}{
		{name: "pending revision span", class: indexmodel.SecurityPopulationHomogeneous, searchable: 1, visible: 3, pending: 1, population: 1, vectorBytes: 4, budget: withCoverage(base, func(value *retrievalmodel.CoverageBudget) { value.MaximumPendingRevisionSpan = 1 }), disableFull: true, reason: retrievalmodel.ReasonPendingRevisionSpanLimitExceeded},
		{name: "pending vectors", class: indexmodel.SecurityPopulationHomogeneous, searchable: 1, visible: 2, pending: 2, population: 2, vectorBytes: 4, budget: withCoverage(base, func(value *retrievalmodel.CoverageBudget) { value.MaximumPendingExactVectors = 1 }), disableFull: true, reason: retrievalmodel.ReasonPendingExactVectorLimitExceeded},
		{name: "pending bytes", class: indexmodel.SecurityPopulationHomogeneous, searchable: 1, visible: 2, pending: 1, population: 1, vectorBytes: 5, budget: withCoverage(base, func(value *retrievalmodel.CoverageBudget) { value.MaximumAuthoritativeVectorBytes = 4 }), disableFull: true, reason: retrievalmodel.ReasonAuthoritativeVectorBytesLimitExceeded},
		{name: "pending memory", class: indexmodel.SecurityPopulationHomogeneous, searchable: 1, visible: 2, pending: 1, population: 1, vectorBytes: 4, budget: withCoverage(base, func(value *retrievalmodel.CoverageBudget) { value.MaximumWorkingMemoryBytes = 95 }), disableFull: true, reason: retrievalmodel.ReasonCoverageMemoryLimitExceeded},
		{name: "full population", direct: true, class: indexmodel.SecurityPopulationHomogeneous, pending: 2, population: 2, vectorBytes: 4, budget: withCoverage(base, func(value *retrievalmodel.CoverageBudget) { value.MaximumFullFallbackPopulation = 1 }), reason: retrievalmodel.ReasonVectorFullFallbackPopulationLimitExceeded},
		{name: "full bytes", direct: true, class: indexmodel.SecurityPopulationHomogeneous, pending: 1, population: 1, vectorBytes: 5, budget: withCoverage(base, func(value *retrievalmodel.CoverageBudget) { value.MaximumAuthoritativeVectorBytes = 4 }), reason: retrievalmodel.ReasonAuthoritativeVectorBytesLimitExceeded},
		{name: "full memory", direct: true, class: indexmodel.SecurityPopulationHomogeneous, pending: 2, population: 2, vectorBytes: 4, budget: withCoverage(base, func(value *retrievalmodel.CoverageBudget) { value.MaximumWorkingMemoryBytes = 191 }), reason: retrievalmodel.ReasonVectorFullFallbackMemoryLimitExceeded},
		{name: "authorized population", direct: true, class: indexmodel.SecurityPopulationMixed, pending: 2, population: 2, vectorBytes: 4, budget: withCoverage(base, func(value *retrievalmodel.CoverageBudget) { value.MaximumFullFallbackPopulation = 1 }), reason: retrievalmodel.ReasonAuthorizedFallbackPopulationLimitExceeded},
		{name: "authorized bytes", direct: true, class: indexmodel.SecurityPopulationMixed, pending: 1, population: 1, vectorBytes: 5, budget: withCoverage(base, func(value *retrievalmodel.CoverageBudget) { value.MaximumAuthoritativeVectorBytes = 4 }), reason: retrievalmodel.ReasonAuthorizedFallbackLimitExceeded},
		{name: "authorized memory", direct: true, class: indexmodel.SecurityPopulationFineGrained, pending: 2, population: 2, vectorBytes: 4, budget: withCoverage(base, func(value *retrievalmodel.CoverageBudget) { value.MaximumWorkingMemoryBytes = 191 }), reason: retrievalmodel.ReasonAuthorizedFallbackMemoryLimitExceeded},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := selectSnapshotFallback(testCase.direct, testCase.class, testCase.searchable, testCase.visible, testCase.pending, testCase.population, testCase.vectorBytes, testCase.budget, testCase.disableFull)
			assertReason(t, err, testCase.reason)
		})
	}
}

func TestSnapshotExpiryIsPreservedAsStructuredRetrievalFailure(t *testing.T) {
	assertReason(t, normalizeSnapshotError("resolve read view", graphservice.ErrSnapshotExpired), retrievalmodel.ReasonSnapshotExpired)
}

func TestVectorRetrievalAcceptsGlobalEmbeddingTypeForTenantScopedIndex(t *testing.T) {
	fixture := newIndexedFixture(t)
	if fixture.typeItem.SpaceID == fixture.version.SpaceID {
		t.Fatal("test embedding type must use a global provider/model vector space")
	}
	result, err := fixture.module.ExecuteExact(context.Background(), fixture.request())
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 2 {
		t.Fatalf("retrieval results = %d, want 2", len(result.Results))
	}
}

func TestIndexOnlyWithoutIndexFailsBeforePopulationOrVectorWork(t *testing.T) {
	typeItem := testEmbeddingType()
	population := &fakePopulationSource{current: 1, securityRevision: 1}
	population.captureHook = func(graphservice.EmbeddingPopulationSelector) {
		t.Fatal("INDEX_ONLY performed authoritative population work without an index")
	}
	module := newDirectModule(t, population, typeItem, homogeneousController(t))
	_, err := module.ExecuteExact(context.Background(), ExecuteRequest{
		Scope: indexservice.Scope{SpaceID: "space", DomainID: uuid.NewString()}, PrincipalID: "principal", DataRevision: 1,
		DefinitionVersionIDs: []string{"definition"}, EmbeddingTypeID: string(typeItem.ID), QueryVectorFloat32LE: vectorBytes(t, 1, 0), Limit: 1,
		Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly},
	})
	assertReason(t, err, retrievalmodel.ReasonIndexCoverageUnavailable)
	if len(population.readIDs()) != 0 {
		t.Fatalf("vector reads=%v", population.readIDs())
	}
}

func TestMixedSecurityFallbackAuthorizesEntitiesBeforePopulationOrVectorAccess(t *testing.T) {
	typeItem := testEmbeddingType()
	entityA := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: uuid.NewString()}
	entityB := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: uuid.NewString()}
	idA, idB := uuid.NewString(), uuid.NewString()
	population := &fakePopulationSource{
		current: 4, securityRevision: 2,
		refs: []retrievalmodel.EmbeddingReference{
			{EmbeddingID: idA, SetID: uuid.NewString(), DefinitionVersionID: "definition", Entity: entityA, PartitionKey: indexmodel.SinglePartitionKey},
			{EmbeddingID: idB, SetID: uuid.NewString(), DefinitionVersionID: "definition", Entity: entityB, PartitionKey: indexmodel.SinglePartitionKey},
		},
		vectors: map[string][]byte{idA: vectorBytes(t, 1, 0), idB: vectorBytes(t, 10, 0)},
	}
	population.captureHook = func(selector graphservice.EmbeddingPopulationSelector) {
		if !selector.RestrictToEligibleEntities || len(selector.EligibleEntities) != 1 || selector.EligibleEntities[0].EntityID != entityA.ID {
			t.Fatalf("population capture was not authorized-first: %+v", selector)
		}
	}
	binding := retrievalmodel.SecurityBinding{
		PrincipalID: "principal", AuthorizationRevision: "auth-1",
		SecurityPopulationID: indexmodel.SecurityPopulationID(uuid.NewString()), SecurityPopulationVersionID: indexmodel.SecurityPopulationVersionID(uuid.NewString()),
		MembershipPolicyFingerprint: strings.Repeat("a", 64), Class: indexmodel.SecurityPopulationMixed,
	}
	controller, err := retrievalsecurity.NewStaticController(binding, []retrievalmodel.EntityRef{entityA})
	if err != nil {
		t.Fatal(err)
	}
	module := newDirectModule(t, population, typeItem, controller)
	result, err := module.ExecuteExact(context.Background(), ExecuteRequest{
		Scope: indexservice.Scope{SpaceID: "space", DomainID: uuid.NewString()}, PrincipalID: "principal", DataRevision: 4,
		DefinitionVersionIDs: []string{"definition"}, EmbeddingTypeID: string(typeItem.ID), EligibleEntities: []retrievalmodel.EntityRef{entityA, entityB},
		QueryVectorFloat32LE: vectorBytes(t, 1, 0), Limit: 10,
		Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 1 || result.Results[0].Entity.ID != entityA.ID || result.Results[0].Evidence[0].Fallback != retrievalmodel.FallbackAuthorizedExactScan {
		t.Fatalf("results=%+v", result.Results)
	}
	if got := population.readIDs(); len(got) != 1 || got[0] != idA {
		t.Fatalf("vector reads=%v", got)
	}
}

func TestFreshnessPolicyIsIndependentFromCoverageAndAccuracy(t *testing.T) {
	typeItem := testEmbeddingType()
	currentEntity := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: uuid.NewString()}
	staleEntity := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: uuid.NewString()}
	currentID, staleID := uuid.NewString(), uuid.NewString()
	population := &fakePopulationSource{
		current: 3, securityRevision: 1,
		refs: []retrievalmodel.EmbeddingReference{
			{EmbeddingID: currentID, SetID: uuid.NewString(), DefinitionVersionID: "definition", Entity: currentEntity, PartitionKey: indexmodel.SinglePartitionKey, Freshness: derivedmodel.FreshnessCurrent},
			{EmbeddingID: staleID, SetID: uuid.NewString(), DefinitionVersionID: "definition", Entity: staleEntity, PartitionKey: indexmodel.SinglePartitionKey, Freshness: derivedmodel.FreshnessStale},
		},
		vectors: map[string][]byte{currentID: vectorBytes(t, 1, 0), staleID: vectorBytes(t, 10, 0)},
	}
	module := newDirectModule(t, population, typeItem, homogeneousController(t))
	request := ExecuteRequest{
		Scope: indexservice.Scope{SpaceID: "space", DomainID: uuid.NewString()}, PrincipalID: "principal", DataRevision: 3,
		DefinitionVersionIDs: []string{"definition"}, EmbeddingTypeID: string(typeItem.ID), EligibleEntities: []retrievalmodel.EntityRef{currentEntity, staleEntity}, QueryVectorFloat32LE: vectorBytes(t, 1, 0), Limit: 10,
		Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact, Freshness: retrievalmodel.FreshnessCurrentOnly},
	}
	result, err := module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 1 || result.Results[0].Entity.ID != currentEntity.ID || result.Results[0].Freshness != derivedmodel.FreshnessCurrent || result.Evidence.MissingDerivedData != 0 {
		t.Fatalf("current-only results=%+v", result.Results)
	}
	request.Policy.Freshness = retrievalmodel.FreshnessAllowStale
	result, err = module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 2 || result.Results[0].Entity.ID != staleEntity.ID || result.Results[0].Freshness != derivedmodel.FreshnessStale {
		t.Fatalf("allow-stale results=%+v", result.Results)
	}
}

func TestMissingAuthorizedEmbeddingsRemainDistinctFromIndexLag(t *testing.T) {
	typeItem := testEmbeddingType()
	entityA := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: uuid.NewString()}
	entityMissing := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: uuid.NewString()}
	idA := uuid.NewString()
	population := &fakePopulationSource{
		current: 3, securityRevision: 1,
		refs:    []retrievalmodel.EmbeddingReference{{EmbeddingID: idA, SetID: uuid.NewString(), DefinitionVersionID: "definition", Entity: entityA, PartitionKey: indexmodel.SinglePartitionKey}},
		vectors: map[string][]byte{idA: vectorBytes(t, 1, 0)},
	}
	controller := homogeneousController(t)
	module := newDirectModule(t, population, typeItem, controller)
	result, err := module.ExecuteExact(context.Background(), ExecuteRequest{
		Scope: indexservice.Scope{SpaceID: "space", DomainID: uuid.NewString()}, PrincipalID: "principal", DataRevision: 3,
		DefinitionVersionIDs: []string{"definition"}, EmbeddingTypeID: string(typeItem.ID), EligibleEntities: []retrievalmodel.EntityRef{entityA, entityMissing},
		QueryVectorFloat32LE: vectorBytes(t, 1, 0), Limit: 10,
		Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete},
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Evidence.MissingDerivedData != 1 || result.Evidence.Partial || result.Results[0].Evidence[0].Fallback != retrievalmodel.FallbackFullExactScan {
		t.Fatalf("evidence=%+v results=%+v", result.Evidence, result.Results)
	}
}

type retrievalRevisionLagObserver struct{ lag uint64 }

func (o *retrievalRevisionLagObserver) SetRevisionLag(subsystem, kind string, lag uint64) {
	if subsystem == "retrieval" && kind == "security" {
		o.lag = lag
	}
}

func TestAuthorizationAndSecurityOverlayChangesAbortFinalization(t *testing.T) {
	for _, testCase := range []struct {
		name   string
		change func(*fakePopulationSource, *retrievalsecurity.StaticController)
	}{
		{name: "authorization", change: func(_ *fakePopulationSource, controller *retrievalsecurity.StaticController) {
			controller.SetAuthorizationRevision("auth-2")
		}},
		{name: "security-overlay", change: func(population *fakePopulationSource, _ *retrievalsecurity.StaticController) {
			population.setSecurityRevision(2)
		}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			typeItem := testEmbeddingType()
			entity := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: uuid.NewString()}
			id := uuid.NewString()
			population := &fakePopulationSource{
				current: 2, securityRevision: 1,
				refs:    []retrievalmodel.EmbeddingReference{{EmbeddingID: id, SetID: uuid.NewString(), DefinitionVersionID: "definition", Entity: entity, PartitionKey: indexmodel.SinglePartitionKey}},
				vectors: map[string][]byte{id: vectorBytes(t, 1, 0)},
			}
			controller := homogeneousController(t)
			population.readHook = func() { testCase.change(population, controller) }
			module := newDirectModule(t, population, typeItem, controller)
			observer := &retrievalRevisionLagObserver{}
			module.SetObservabilityObserver(observer)
			_, err := module.ExecuteExact(context.Background(), ExecuteRequest{
				Scope: indexservice.Scope{SpaceID: "space", DomainID: uuid.NewString()}, PrincipalID: "principal", DataRevision: 2,
				DefinitionVersionIDs: []string{"definition"}, EmbeddingTypeID: string(typeItem.ID), EligibleEntities: []retrievalmodel.EntityRef{entity},
				QueryVectorFloat32LE: vectorBytes(t, 1, 0), Limit: 1,
				Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete},
			})
			assertReason(t, err, retrievalmodel.ReasonAuthorizationChanged)
			if observer.lag != 1 {
				t.Fatalf("security lag=%d, want 1", observer.lag)
			}
		})
	}
}

func TestExactRetrievalUsesHNSWIdentitySectionButAuthoritativeScores(t *testing.T) {
	fixture := newIndexedFixture(t)
	idA := fixture.population.refs[0].EmbeddingID
	configureFixtureHNSW(t, &fixture, 8, map[string][]byte{idA: fixture.population.vectors[idA]})
	request := fixture.request()
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact}
	result, err := fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 2 || result.Results[0].Score != 2 || result.Results[1].Score != 1 {
		t.Fatalf("exact HNSW-backed results = %+v", result.Results)
	}
	if result.Evidence.AchievedPolicy.Accuracy != retrievalmodel.AccuracyExact {
		t.Fatalf("achieved accuracy = %s", result.Evidence.AchievedPolicy.Accuracy)
	}
}

func TestBenchmarkCandidateANNRuntimePolicyRemainsOptIn(t *testing.T) {
	fixture := newIndexedFixture(t)
	if fixture.module.annRuntime != (ANNRuntimePolicy{MinimumSearchEffort: minimumANNSearchEffort, MaximumSearchEffort: maximumANNSearchEffort}) {
		t.Fatalf("default ANN runtime policy = %+v", fixture.module.annRuntime)
	}
	candidate := BenchmarkCandidateANNRuntimePolicy()
	if err := candidate.Validate(); err != nil {
		t.Fatal(err)
	}
	if candidate.MinimumSearchEffort != 200 || candidate.MinimumInnerProductSearchEffort != 1_600 || candidate.MaximumSearchEffort != 4_096 || candidate.ExactFilteredCandidateThreshold != 2_048 || candidate.MinimumCandidateBudget != 500_000 || candidate.ProgressiveSegmentSearch {
		t.Fatalf("candidate ANN runtime policy = %+v", candidate)
	}
	diagnostic := ProgressiveDiagnosticANNRuntimePolicy()
	if err := diagnostic.Validate(); err != nil {
		t.Fatal(err)
	}
	if !diagnostic.ProgressiveSegmentSearch || diagnostic.MinimumSearchEffort != candidate.MinimumSearchEffort || diagnostic.MinimumInnerProductSearchEffort != candidate.MinimumInnerProductSearchEffort || diagnostic.MaximumSearchEffort != candidate.MaximumSearchEffort || diagnostic.ExactFilteredCandidateThreshold != candidate.ExactFilteredCandidateThreshold || diagnostic.MinimumCandidateBudget != candidate.MinimumCandidateBudget {
		t.Fatalf("progressive diagnostic ANN runtime policy = %+v, finalist = %+v", diagnostic, candidate)
	}
	if _, err := NewWithANNRuntimePolicy(fixture.module.catalog, fixture.module.generations, fixture.module.population, fixture.module.types, fixture.module.security, nil, nil, &candidate); err == nil {
		t.Fatal("candidate ANN runtime policy accepted the default 50000-candidate execution budget")
	}
	hard := retrievalmodel.HardExecutionBudget()
	if _, err := NewWithANNRuntimePolicy(fixture.module.catalog, fixture.module.generations, fixture.module.population, fixture.module.types, fixture.module.security, nil, &hard, &candidate); err != nil {
		t.Fatalf("candidate ANN runtime policy with hard bounded budget: %v", err)
	}
	for _, invalid := range []ANNRuntimePolicy{
		{MinimumSearchEffort: 199, MaximumSearchEffort: 4_096},
		{MinimumSearchEffort: 1_600, MaximumSearchEffort: 800},
		{MinimumSearchEffort: 400, MinimumInnerProductSearchEffort: 200, MaximumSearchEffort: 4_096},
		{MinimumSearchEffort: 200, MinimumInnerProductSearchEffort: 4_097, MaximumSearchEffort: 4_096},
		{MinimumSearchEffort: 200, MaximumSearchEffort: 4_097},
		{MinimumSearchEffort: 200, MaximumSearchEffort: 4_096, ExactFilteredCandidateThreshold: 10_001},
		{MinimumSearchEffort: 200, MaximumSearchEffort: 4_096, MinimumCandidateBudget: 500_001},
	} {
		if err := invalid.Validate(); err == nil {
			t.Fatalf("Validate() accepted %+v", invalid)
		}
	}
}

func TestBenchmarkCandidateANNRuntimePolicyUsesCurrentSafeExactFilteredEnumeration(t *testing.T) {
	fixture := newIndexedFixture(t)
	idA, idB := fixture.population.refs[0].EmbeddingID, fixture.population.refs[1].EmbeddingID
	configureFixtureSegmentedHNSW(t, &fixture, 10, map[string][]byte{idA: vectorBytes(t, 100, 0), idB: vectorBytes(t, -100, 0)})
	fixture.module.annRuntime = BenchmarkCandidateANNRuntimePolicy()
	fixture.module.executionBudget = retrievalmodel.HardExecutionBudget()
	request := fixture.request()
	request.Limit = 1
	request.EligibleEntities = []retrievalmodel.EntityRef{fixture.entityB}
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyApproximate}
	result, err := fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 1 || result.Results[0].Entity.ID != fixture.entityB.ID || result.Results[0].Score != 2 {
		t.Fatalf("exact-filtered candidate result = %+v", result.Results)
	}
	if result.Evidence.RequestedPolicy.Accuracy != retrievalmodel.AccuracyApproximate || result.Evidence.AchievedPolicy.Accuracy != retrievalmodel.AccuracyExact {
		t.Fatalf("exact-filtered accuracy evidence = %+v", result.Evidence)
	}
	if result.Statistics.CandidatesExamined != 1 || result.Statistics.VectorsScored != 1 {
		t.Fatalf("exact-filtered statistics = %+v", result.Statistics)
	}
	for _, id := range fixture.population.readIDs() {
		if id == idA {
			t.Fatalf("non-eligible embedding %s was scored", idA)
		}
	}

	fixture.population.resetReads()
	fixture.population.visible = map[string]bool{fixture.entityA.Key(): false, fixture.entityB.Key(): true}
	request.EligibleEntities = nil
	result, err = fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 1 || result.Results[0].Entity.ID != fixture.entityB.ID {
		t.Fatalf("current-safe exact-filtered result = %+v", result.Results)
	}
	for _, id := range fixture.population.readIDs() {
		if id == idA {
			t.Fatalf("currently erased embedding %s was scored", idA)
		}
	}
}

func TestProgressiveANNSegmentSelectionIsDeterministicAndScoreOrdered(t *testing.T) {
	generationA := indexmodel.IndexGenerationID("00000000-0000-0000-0000-000000000001")
	generationB := indexmodel.IndexGenerationID("00000000-0000-0000-0000-000000000002")
	jobs := []annSegmentSearchJob{
		{segment: vectorANNSegment{generationID: generationB, segmentOrdinal: 2}},
		{segment: vectorANNSegment{generationID: generationA, segmentOrdinal: 3}},
		{segment: vectorANNSegment{generationID: generationA, segmentOrdinal: 1}},
		{segment: vectorANNSegment{generationID: generationA, segmentOrdinal: 0}},
	}
	outcomes := []annSegmentSearchOutcome{
		{result: indexhnsw.SearchResult{Candidates: []indexhnsw.Candidate{{ID: uuid.NewString(), Score: 8}}}},
		{result: indexhnsw.SearchResult{Candidates: []indexhnsw.Candidate{{ID: uuid.NewString(), Score: 10}}}},
		{result: indexhnsw.SearchResult{Candidates: []indexhnsw.Candidate{{ID: uuid.NewString(), Score: 10}}}},
		{},
	}
	selected := selectProgressiveANNSegments(jobs, outcomes, 3)
	if len(selected) != 3 || selected[0].segmentOrdinal != 1 || selected[1].segmentOrdinal != 3 || selected[2].generationID != generationB {
		t.Fatalf("progressive segment selection = %+v", selected)
	}
	if selected := selectProgressiveANNSegments(jobs, outcomes[:3], 3); selected != nil {
		t.Fatalf("mismatched progressive selection = %+v", selected)
	}
}

func TestProgressiveDiagnosticANNRuntimePolicySearchesEverySegmentBeforeBoundedDeepening(t *testing.T) {
	fixture := newIndexedFixture(t)
	indexVectors := make(map[string][]byte)
	for _, reference := range fixture.population.refs {
		indexVectors[reference.EmbeddingID] = fixture.population.vectors[reference.EmbeddingID]
	}
	for index := 0; index < 38; index++ {
		id := uuid.NewString()
		entity := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: uuid.NewString()}
		fixture.population.refs = append(fixture.population.refs, retrievalmodel.EmbeddingReference{
			EmbeddingID: id, SetID: uuid.NewString(), DefinitionVersionID: fixture.definitionID, Entity: entity, PartitionKey: indexmodel.SinglePartitionKey,
		})
		fixture.population.vectors[id] = vectorBytes(t, float64(index+3), 0)
		indexVectors[id] = fixture.population.vectors[id]
	}
	configureFixtureSegmentedHNSW(t, &fixture, 10, indexVectors)
	policy := ProgressiveDiagnosticANNRuntimePolicy()
	policy.ExactFilteredCandidateThreshold = 0
	fixture.module.annRuntime = policy
	fixture.module.executionBudget = retrievalmodel.HardExecutionBudget()
	request := fixture.request()
	request.Limit = 10
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyApproximate}
	result, err := fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	wantExamined := uint64(len(indexVectors) + maximumProgressiveANNSegments)
	if result.Evidence.Truncated || result.Statistics.CandidatesExamined != wantExamined || result.Statistics.VectorsScored != uint64(len(indexVectors)) {
		t.Fatalf("progressive result evidence=%+v statistics=%+v, want examined=%d scored=%d", result.Evidence, result.Statistics, wantExamined, len(indexVectors))
	}
}

func TestSegmentedHNSWPreservesExactCoverageAndSupportsApproximateExecution(t *testing.T) {
	fixture := newIndexedFixture(t)
	idA, idB := fixture.population.refs[0].EmbeddingID, fixture.population.refs[1].EmbeddingID
	configureFixtureSegmentedHNSW(t, &fixture, 10, map[string][]byte{idA: fixture.population.vectors[idA], idB: fixture.population.vectors[idB]})
	exactRequest := fixture.request()
	exactRequest.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyExact}
	exactResult, err := fixture.module.ExecuteExact(context.Background(), exactRequest)
	if err != nil {
		t.Fatal(err)
	}
	if len(exactResult.Results) != 2 || exactResult.Results[0].Score != 2 || exactResult.Results[1].Score != 1 {
		t.Fatalf("segmented exact results = %+v", exactResult.Results)
	}
	approximateRequest := fixture.request()
	approximateRequest.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyApproximate}
	approximateResult, err := fixture.module.ExecuteExact(context.Background(), approximateRequest)
	if err != nil {
		t.Fatal(err)
	}
	if len(approximateResult.Results) != 2 || approximateResult.Results[0].Entity.ID != exactResult.Results[0].Entity.ID || approximateResult.Results[1].Entity.ID != exactResult.Results[1].Entity.ID || approximateResult.Results[0].Score != 2 || approximateResult.Results[1].Score != 1 {
		t.Fatalf("segmented approximate results = %+v, exact = %+v", approximateResult.Results, exactResult.Results)
	}
	if approximateResult.Evidence.AchievedPolicy.Accuracy != retrievalmodel.AccuracyApproximate || approximateResult.Evidence.Partial || approximateResult.Evidence.Truncated {
		t.Fatalf("segmented approximate evidence = %+v", approximateResult.Evidence)
	}
	if approximateResult.Statistics.CandidatesExamined != 2 || approximateResult.Statistics.VectorsScored != 2 {
		t.Fatalf("segmented approximate statistics = %+v", approximateResult.Statistics)
	}
}

func TestSegmentedANNMergeMatchesExactAuthoritativeReference(t *testing.T) {
	fixture := newIndexedFixture(t)
	indexVectors := make(map[string][]byte)
	for _, reference := range fixture.population.refs {
		indexVectors[reference.EmbeddingID] = vectorBytes(t, -100, 0)
	}
	for index := 0; index < 6; index++ {
		id := uuid.NewString()
		entity := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: uuid.NewString()}
		fixture.population.refs = append(fixture.population.refs, retrievalmodel.EmbeddingReference{
			EmbeddingID: id, SetID: uuid.NewString(), DefinitionVersionID: fixture.definitionID, Entity: entity, PartitionKey: indexmodel.SinglePartitionKey,
		})
		fixture.population.vectors[id] = vectorBytes(t, float64(index+3), 0)
		indexVectors[id] = vectorBytes(t, float64(100-index), 0)
	}
	configureFixtureSegmentedHNSW(t, &fixture, 10, indexVectors)

	exactRequest := fixture.request()
	exactRequest.Limit = 3
	exactRequest.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyExact}
	exactResult, err := fixture.module.ExecuteExact(context.Background(), exactRequest)
	if err != nil {
		t.Fatal(err)
	}
	approximateRequest := exactRequest
	approximateRequest.Policy.Accuracy = retrievalmodel.AccuracyApproximate
	approximateResult, err := fixture.module.ExecuteExact(context.Background(), approximateRequest)
	if err != nil {
		t.Fatal(err)
	}
	if len(exactResult.Results) != 3 || len(approximateResult.Results) != len(exactResult.Results) {
		t.Fatalf("exact=%+v approximate=%+v", exactResult.Results, approximateResult.Results)
	}
	for index := range exactResult.Results {
		if approximateResult.Results[index].Entity != exactResult.Results[index].Entity || approximateResult.Results[index].Score != exactResult.Results[index].Score {
			t.Fatalf("result %d: exact=%+v approximate=%+v", index, exactResult.Results[index], approximateResult.Results[index])
		}
		if len(approximateResult.Results[index].Evidence) == 0 || approximateResult.Results[index].Evidence[0].IndexGenerationID == "" {
			t.Fatalf("result %d lacks segmented generation evidence: %+v", index, approximateResult.Results[index])
		}
	}
	if approximateResult.Statistics.CandidatesExamined != 8 || approximateResult.Statistics.VectorsScored != 8 {
		t.Fatalf("segmented merge statistics = %+v", approximateResult.Statistics)
	}
}

func TestSegmentedANNSearchUsesBoundedConcurrency(t *testing.T) {
	fixture := newIndexedFixture(t)
	indexVectors := make(map[string][]byte)
	for _, reference := range fixture.population.refs {
		indexVectors[reference.EmbeddingID] = fixture.population.vectors[reference.EmbeddingID]
	}
	for index := 0; index < 14; index++ {
		id := uuid.NewString()
		entity := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: uuid.NewString()}
		fixture.population.refs = append(fixture.population.refs, retrievalmodel.EmbeddingReference{
			EmbeddingID: id, SetID: uuid.NewString(), DefinitionVersionID: fixture.definitionID, Entity: entity, PartitionKey: indexmodel.SinglePartitionKey,
		})
		fixture.population.vectors[id] = vectorBytes(t, float64(index+3), 0)
		indexVectors[id] = fixture.population.vectors[id]
	}
	configureFixtureSegmentedHNSW(t, &fixture, 10, indexVectors)
	var active atomic.Int32
	var maximum atomic.Int32
	fixture.population.visibilityHook = func() {
		current := active.Add(1)
		for observed := maximum.Load(); current > observed && !maximum.CompareAndSwap(observed, current); observed = maximum.Load() {
		}
		time.Sleep(2 * time.Millisecond)
		active.Add(-1)
	}
	request := fixture.request()
	request.Limit = 1
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyApproximate}
	if _, err := fixture.module.ExecuteExact(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if got := maximum.Load(); got < 2 || got > maximumConcurrentANNSegmentSearches {
		t.Fatalf("maximum concurrent segment searches = %d, want 2..%d", got, maximumConcurrentANNSegmentSearches)
	}
}

func TestSegmentedApproximateCandidateBudgetUsesExplicitPartialPolicy(t *testing.T) {
	fixture := newIndexedFixture(t)
	idA, idB := fixture.population.refs[0].EmbeddingID, fixture.population.refs[1].EmbeddingID
	configureFixtureSegmentedHNSW(t, &fixture, 10, map[string][]byte{idA: fixture.population.vectors[idA], idB: fixture.population.vectors[idB]})
	fixture.module.executionBudget = retrievalmodel.ExecutionBudget{MaximumCandidatesExamined: 1, MaximumVectorsScored: 10, MaximumAuthoritativeVectorBytes: 1 << 20}
	request := fixture.request()
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyApproximate}
	_, err := fixture.module.ExecuteExact(context.Background(), request)
	assertReason(t, err, retrievalmodel.ReasonQueryResourceLimitExceeded)
	if reads := fixture.population.readIDs(); len(reads) != 0 {
		t.Fatalf("vectors read before segmented budget rejection: %v", reads)
	}

	request.Policy.PartialResults = retrievalmodel.PartialResultsAllow
	result, err := fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Evidence.Partial || !result.Evidence.Truncated || len(result.Results) != 1 || result.Statistics.CandidatesExamined != 1 || result.Statistics.VectorsScored != 1 {
		t.Fatalf("segmented partial result = %+v", result)
	}
	if len(result.Evidence.AccessPaths) != 1 || !result.Evidence.AccessPaths[0].Partial || !result.Evidence.AccessPaths[0].Truncated {
		t.Fatalf("segmented partial paths = %+v", result.Evidence.AccessPaths)
	}
}

func TestSegmentedApproximateErasureDuringTraversalPreventsScoringAndPublication(t *testing.T) {
	fixture := newIndexedFixture(t)
	idA, idB := fixture.population.refs[0].EmbeddingID, fixture.population.refs[1].EmbeddingID
	configureFixtureSegmentedHNSW(t, &fixture, 10, map[string][]byte{idA: fixture.population.vectors[idA], idB: fixture.population.vectors[idB]})
	fixture.population.visible = map[string]bool{fixture.entityA.Key(): true, fixture.entityB.Key(): true}
	var once sync.Once
	fixture.population.visibilityHook = func() {
		once.Do(func() {
			fixture.population.mu.Lock()
			fixture.population.visible[fixture.entityA.Key()] = false
			fixture.population.visible[fixture.entityB.Key()] = false
			fixture.population.mu.Unlock()
		})
	}
	request := fixture.request()
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyApproximate}
	result, err := fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 0 || result.Statistics.VectorsScored != 0 {
		t.Fatalf("result after traversal-time erasure = %+v", result)
	}
	if reads := fixture.population.readIDs(); len(reads) != 0 {
		t.Fatalf("erased segmented candidates were authoritatively scored: %v", reads)
	}
}

func TestSegmentedApproximateRevocationDuringTraversalPreventsScoringAndPublication(t *testing.T) {
	fixture := newIndexedFixture(t)
	idA, idB := fixture.population.refs[0].EmbeddingID, fixture.population.refs[1].EmbeddingID
	configureFixtureSegmentedHNSW(t, &fixture, 10, map[string][]byte{idA: fixture.population.vectors[idA], idB: fixture.population.vectors[idB]})
	var once sync.Once
	fixture.population.visibilityHook = func() {
		once.Do(func() { fixture.controller.SetAuthorizationRevision("auth-2") })
	}
	request := fixture.request()
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyApproximate}
	_, err := fixture.module.ExecuteExact(context.Background(), request)
	assertReason(t, err, retrievalmodel.ReasonAuthorizationChanged)
	if reads := fixture.population.readIDs(); len(reads) != 0 {
		t.Fatalf("revoked segmented candidates were authoritatively scored: %v", reads)
	}
}

func TestSegmentedApproximateTraversalExcludesCurrentlyErasedEntity(t *testing.T) {
	fixture := newIndexedFixture(t)
	idA, idB := fixture.population.refs[0].EmbeddingID, fixture.population.refs[1].EmbeddingID
	configureFixtureSegmentedHNSW(t, &fixture, 10, map[string][]byte{idA: fixture.population.vectors[idA], idB: fixture.population.vectors[idB]})
	fixture.population.visible = map[string]bool{fixture.entityA.Key(): false, fixture.entityB.Key(): true}
	request := fixture.request()
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyApproximate}
	result, err := fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 1 || result.Results[0].Entity.ID != fixture.entityB.ID {
		t.Fatalf("segmented visible results = %+v", result.Results)
	}
	for _, id := range fixture.population.readIDs() {
		if id == idA {
			t.Fatalf("erased segmented embedding %s was authoritatively scored", idA)
		}
	}
}

func TestApproximateHNSWReranksAuthoritativeVectorsAndReportsAccuracy(t *testing.T) {
	fixture := newIndexedFixture(t)
	idA, idB := fixture.population.refs[0].EmbeddingID, fixture.population.refs[1].EmbeddingID
	configureFixtureHNSW(t, &fixture, 10, map[string][]byte{idA: vectorBytes(t, 100, 0), idB: vectorBytes(t, -100, 0)})
	request := fixture.request()
	request.Limit = 1
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyApproximate}
	result, err := fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 1 || result.Results[0].Entity.ID != fixture.entityB.ID || result.Results[0].Score != 2 {
		t.Fatalf("authoritatively reranked results = %+v", result.Results)
	}
	if result.Evidence.RequestedPolicy.Accuracy != retrievalmodel.AccuracyApproximate || result.Evidence.AchievedPolicy.Accuracy != retrievalmodel.AccuracyApproximate {
		t.Fatalf("accuracy evidence = requested %s achieved %s", result.Evidence.RequestedPolicy.Accuracy, result.Evidence.AchievedPolicy.Accuracy)
	}
	if result.Statistics.VectorsScored != 2 || result.Statistics.AuthoritativeVectorBytesRead != 16 {
		t.Fatalf("statistics = %+v", result.Statistics)
	}
}

func TestAutoUsesExactFlatPathAndPreservesRequestedAccuracy(t *testing.T) {
	fixture := newIndexedFixture(t)
	request := fixture.request()
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyAuto}
	result, err := fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if result.Evidence.RequestedPolicy.Accuracy != retrievalmodel.AccuracyAuto || result.Evidence.AchievedPolicy.Accuracy != retrievalmodel.AccuracyExact {
		t.Fatalf("accuracy evidence = requested %s achieved %s", result.Evidence.RequestedPolicy.Accuracy, result.Evidence.AchievedPolicy.Accuracy)
	}
}

func TestCorruptGenerationIsFencedBeforeRetrievalFailsClosed(t *testing.T) {
	fixture := newIndexedFixture(t)
	store := &corruptGenerationStore{}
	fixture.module.generations = store
	_, err := fixture.module.ExecuteExact(context.Background(), fixture.request())
	var retrievalErr *retrievalmodel.Error
	if !errors.As(err, &retrievalErr) || retrievalErr.Reason != retrievalmodel.ReasonIndexGenerationLost {
		t.Fatalf("error = %v", err)
	}
	if store.fenceCalls != 1 {
		t.Fatalf("fence calls = %d", store.fenceCalls)
	}
	if reads := fixture.population.readIDs(); len(reads) != 0 {
		t.Fatalf("vectors read from corrupt generation: %v", reads)
	}
}

func TestApproximateIndexOnlyRejectsFlatGenerationBeforeVectorReads(t *testing.T) {
	fixture := newIndexedFixture(t)
	request := fixture.request()
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyApproximate}
	_, err := fixture.module.ExecuteExact(context.Background(), request)
	var retrievalErr *retrievalmodel.Error
	if !errors.As(err, &retrievalErr) || retrievalErr.Reason != retrievalmodel.ReasonRetrievalAccuracyUnsupported {
		t.Fatalf("error = %v", err)
	}
	if reads := fixture.population.readIDs(); len(reads) != 0 {
		t.Fatalf("authoritative vectors read before approximate rejection: %v", reads)
	}
}

func TestApproximateSnapshotCompleteCombinesANNBaseAndExactPending(t *testing.T) {
	fixture := newIndexedFixture(t)
	idA := fixture.population.refs[0].EmbeddingID
	configureFixtureHNSW(t, &fixture, 8, map[string][]byte{idA: fixture.population.vectors[idA]})
	request := fixture.request()
	request.Limit = 2
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyApproximate}
	result, err := fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 2 || result.Results[0].Entity.ID != fixture.entityB.ID || result.Results[1].Entity.ID != fixture.entityA.ID {
		t.Fatalf("combined results = %+v", result.Results)
	}
	if result.Evidence.AchievedPolicy.Accuracy != retrievalmodel.AccuracyApproximate || result.Evidence.AchievedPolicy.Coverage != retrievalmodel.CoverageSnapshotComplete {
		t.Fatalf("achieved policy = %+v", result.Evidence.AchievedPolicy)
	}
}

func TestApproximateFilterTraversesAuthorizedPopulationButPublishesOnlyEligibleEntities(t *testing.T) {
	fixture := newIndexedFixture(t)
	idA, idB := fixture.population.refs[0].EmbeddingID, fixture.population.refs[1].EmbeddingID
	configureFixtureHNSW(t, &fixture, 10, map[string][]byte{idA: fixture.population.vectors[idA], idB: fixture.population.vectors[idB]})
	fixture.population.captureHook = func(selector graphservice.EmbeddingPopulationSelector) {
		if selector.RestrictToEligibleEntities {
			t.Fatal("approximate homogeneous capture restricted traversal population to the result filter")
		}
	}
	request := fixture.request()
	request.EligibleEntities = []retrievalmodel.EntityRef{fixture.entityB}
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyApproximate}
	result, err := fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 1 || result.Results[0].Entity.ID != fixture.entityB.ID {
		t.Fatalf("filtered results = %+v", result.Results)
	}
	for _, id := range fixture.population.readIDs() {
		if id == idA {
			t.Fatalf("non-eligible embedding %s was authoritatively scored", idA)
		}
	}
}

func TestApproximateTraversalExcludesCurrentlyErasedEntity(t *testing.T) {
	fixture := newIndexedFixture(t)
	idA, idB := fixture.population.refs[0].EmbeddingID, fixture.population.refs[1].EmbeddingID
	configureFixtureHNSW(t, &fixture, 10, map[string][]byte{idA: fixture.population.vectors[idA], idB: fixture.population.vectors[idB]})
	fixture.population.visible = map[string]bool{fixture.entityA.Key(): false, fixture.entityB.Key(): true}
	request := fixture.request()
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyApproximate}
	result, err := fixture.module.ExecuteExact(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 1 || result.Results[0].Entity.ID != fixture.entityB.ID {
		t.Fatalf("visible results = %+v", result.Results)
	}
	for _, id := range fixture.population.readIDs() {
		if id == idA {
			t.Fatalf("erased embedding %s was authoritatively scored", idA)
		}
	}
}

func TestApproximateCandidateBudgetHonorsPartialResultPolicy(t *testing.T) {
	for _, test := range []struct {
		name    string
		partial retrievalmodel.PartialResultPolicy
		wantErr bool
	}{
		{name: "disallow", partial: retrievalmodel.PartialResultsDisallow, wantErr: true},
		{name: "allow", partial: retrievalmodel.PartialResultsAllow},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newIndexedFixture(t)
			idA, idB := fixture.population.refs[0].EmbeddingID, fixture.population.refs[1].EmbeddingID
			configureFixtureHNSW(t, &fixture, 10, map[string][]byte{idA: fixture.population.vectors[idA], idB: fixture.population.vectors[idB]})
			fixture.module.executionBudget = retrievalmodel.ExecutionBudget{MaximumCandidatesExamined: 1, MaximumVectorsScored: 10, MaximumAuthoritativeVectorBytes: 1 << 20}
			request := fixture.request()
			request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyApproximate, PartialResults: test.partial}
			result, err := fixture.module.ExecuteExact(context.Background(), request)
			if test.wantErr {
				var retrievalErr *retrievalmodel.Error
				if !errors.As(err, &retrievalErr) || retrievalErr.Reason != retrievalmodel.ReasonQueryResourceLimitExceeded {
					t.Fatalf("error = %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !result.Evidence.Partial || !result.Evidence.Truncated || len(result.Results) == 0 {
				t.Fatalf("partial result = %+v", result)
			}
		})
	}
}

func TestApproximateRejectsFineGrainedSecurityPopulation(t *testing.T) {
	fixture := newIndexedFixture(t)
	catalog := fixture.module.catalog.(*fakeCatalog)
	catalog.population.Class = indexmodel.SecurityPopulationFineGrained
	binding := retrievalmodel.SecurityBinding{
		PrincipalID: "principal", AuthorizationRevision: "auth-1",
		SecurityPopulationID:        fixture.version.SecurityPopulation.SecurityPopulationID,
		SecurityPopulationVersionID: fixture.version.SecurityPopulation.SecurityPopulationVersionID,
		MembershipPolicyFingerprint: fixture.version.SecurityPopulation.MembershipPolicyFingerprint,
		Class:                       indexmodel.SecurityPopulationFineGrained,
	}
	controller, err := retrievalsecurity.NewStaticController(binding, []retrievalmodel.EntityRef{fixture.entityA, fixture.entityB})
	if err != nil {
		t.Fatal(err)
	}
	fixture.module.security = controller
	request := fixture.request()
	request.EligibleEntities = []retrievalmodel.EntityRef{fixture.entityA, fixture.entityB}
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyApproximate}
	_, err = fixture.module.ExecuteExact(context.Background(), request)
	var retrievalErr *retrievalmodel.Error
	if !errors.As(err, &retrievalErr) || retrievalErr.Reason != retrievalmodel.ReasonSecurityPopulationUnsupported {
		t.Fatalf("error = %v", err)
	}
}

func TestApproximateRechecksSecurityBeforeTraversal(t *testing.T) {
	fixture := newIndexedFixture(t)
	idA, idB := fixture.population.refs[0].EmbeddingID, fixture.population.refs[1].EmbeddingID
	configureFixtureHNSW(t, &fixture, 10, map[string][]byte{idA: fixture.population.vectors[idA], idB: fixture.population.vectors[idB]})
	request := fixture.request()
	request.Policy = retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly, Accuracy: retrievalmodel.AccuracyApproximate}
	view, err := fixture.module.OpenVectorReadView(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	fixture.population.setSecurityRevision(view.SecurityRevision + 1)
	tracker, err := newExecutionTracker(retrievalmodel.DefaultExecutionBudget())
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = fixture.module.vectorANNSearch(context.Background(), view, request.QueryVectorFloat32LE, request.Limit, false, tracker)
	var retrievalErr *retrievalmodel.Error
	if !errors.As(err, &retrievalErr) || retrievalErr.Reason != retrievalmodel.ReasonAuthorizationChanged {
		t.Fatalf("error = %v", err)
	}
	if tracker.stats.CandidatesExamined != 0 {
		t.Fatalf("candidates examined before security rejection = %d", tracker.stats.CandidatesExamined)
	}
}

func TestExactOperatorsUseInclusiveThresholdStableTiesAndMaximumEntityAggregation(t *testing.T) {
	binding := retrievalmodel.CandidateBinding{
		DataRevision: 1, IdentityDomain: retrievalmodel.IdentityDomainEmbedding,
		Security: retrievalmodel.SecurityBinding{PrincipalID: "p", AuthorizationRevision: "a", SecurityPopulationID: "s", SecurityPopulationVersionID: "sv", MembershipPolicyFingerprint: "f", Class: indexmodel.SecurityPopulationHomogeneous},
	}
	idA1, idA2, idB := uuid.NewString(), uuid.NewString(), uuid.NewString()
	entityA := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "node-a"}
	entityB := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "node-b"}
	references := map[string]retrievalmodel.EmbeddingReference{
		idA1: {EmbeddingID: idA1, Entity: entityA}, idA2: {EmbeddingID: idA2, Entity: entityA}, idB: {EmbeddingID: idB, Entity: entityB},
	}
	set, err := retrievalmodel.NewCandidateSet(binding, []retrievalmodel.CandidateID{retrievalmodel.CandidateID(idB), retrievalmodel.CandidateID(idA1), retrievalmodel.CandidateID(idA2)})
	if err != nil {
		t.Fatal(err)
	}
	entityBinding := binding
	entityBinding.IdentityDomain = retrievalmodel.IdentityDomainEntity
	entities, err := retrievalmodel.NewCandidateSet(entityBinding, []retrievalmodel.CandidateID{retrievalmodel.CandidateID(entityA.Key())})
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := ResolveEmbeddings(entities, references)
	if err != nil {
		t.Fatal(err)
	}
	if count, _ := resolved.Count(); count != 2 || !resolved.Contains(retrievalmodel.CandidateID(idA1)) || !resolved.Contains(retrievalmodel.CandidateID(idA2)) {
		t.Fatalf("resolved embeddings=%v", candidateSetValues(resolved))
	}
	vectors := &fakeVectorHandle{revision: 1, vectors: map[string][]byte{idA1: vectorBytes(t, 1, 0), idA2: vectorBytes(t, 2, 0), idB: vectorBytes(t, 2, 0)}}
	threshold := 2.0
	scored, err := VectorExactSearch(context.Background(), set, references, vectors, testEmbeddingType(), vectorBytes(t, 1, 0), &threshold, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	aggregated, err := EntityAggregate(scored)
	if err != nil {
		t.Fatal(err)
	}
	results := TopK(aggregated, 10)
	if len(results) != 2 || results[0].Entity.ID != "node-a" || results[1].Entity.ID != "node-b" || results[0].Score != 2 || results[1].Score != 2 {
		t.Fatalf("results=%+v", results)
	}
	reranked, err := VectorRerank(context.Background(), []retrievalmodel.ScoredCandidate{{EmbeddingID: idA1, Score: 999}, {EmbeddingID: idB, Score: -999}}, references, vectors, testEmbeddingType(), vectorBytes(t, 1, 0), nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(reranked) != 2 || reranked[0].Score != 1 || reranked[1].Score != 2 {
		t.Fatalf("reranked=%+v", reranked)
	}
}

type indexedFixture struct {
	module       *Module
	population   *fakePopulationSource
	controller   *retrievalsecurity.StaticController
	entityA      retrievalmodel.EntityRef
	entityB      retrievalmodel.EntityRef
	definitionID string
	typeItem     catalogmodel.EmbeddingType
	index        indexmodel.Index
	version      indexmodel.Version
	store        *indexstorage.Store
}

func newIndexedFixture(t *testing.T) indexedFixture {
	t.Helper()
	typeItem := testEmbeddingType()
	definitionID := uuid.NewString()
	entityA := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: uuid.NewString()}
	entityB := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: uuid.NewString()}
	idA, idB := uuid.NewString(), uuid.NewString()
	populationBinding := indexmodel.SecurityPopulationBinding{
		SecurityPopulationID: indexmodel.SecurityPopulationID(uuid.NewString()), SecurityPopulationVersionID: indexmodel.SecurityPopulationVersionID(uuid.NewString()),
		MembershipPolicyFingerprint: strings.Repeat("b", 64),
	}
	version := indexmodel.Version{
		ID: indexmodel.IndexVersionID(uuid.NewString()), IndexID: indexmodel.IndexID(uuid.NewString()), SpaceID: "space", DomainID: uuid.NewString(), Kind: indexmodel.KindVector,
		Membership:          indexmodel.MembershipDefinition{EmbeddingDefinitionVersionIDs: []string{definitionID}},
		Partitioning:        indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle, MissingValuePolicy: indexmodel.MissingPartitionValueReject},
		VectorConfiguration: indexmodel.VectorConfiguration{EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, Metric: indexmodel.MetricInnerProduct, PermittedAlgorithms: []indexmodel.Algorithm{indexmodel.AlgorithmFlat}},
		SecurityPopulation:  populationBinding, StructuralFingerprint: strings.Repeat("c", 64), Lifecycle: indexmodel.VersionLifecycleActive,
	}
	index := indexmodel.Index{ID: version.IndexID, SpaceID: version.SpaceID, DomainID: version.DomainID, Kind: indexmodel.KindVector, ActiveVersionID: version.ID}
	catalog := &fakeCatalog{
		index: index, version: version,
		population: indexmodel.SecurityPopulationVersion{ID: populationBinding.SecurityPopulationVersionID, SecurityPopulationID: populationBinding.SecurityPopulationID, Class: indexmodel.SecurityPopulationHomogeneous, MembershipPolicyFingerprint: populationBinding.MembershipPolicyFingerprint},
	}
	store := buildGeneration(t, version, 8, []string{idA})
	population := &fakePopulationSource{
		current: 10, securityRevision: 3,
		refs: []retrievalmodel.EmbeddingReference{
			{EmbeddingID: idA, SetID: uuid.NewString(), DefinitionVersionID: definitionID, Entity: entityA, PartitionKey: indexmodel.SinglePartitionKey},
			{EmbeddingID: idB, SetID: uuid.NewString(), DefinitionVersionID: definitionID, Entity: entityB, PartitionKey: indexmodel.SinglePartitionKey},
		},
		vectors: map[string][]byte{idA: vectorBytes(t, 1, 0), idB: vectorBytes(t, 2, 0)},
	}
	securityBinding := retrievalmodel.SecurityBinding{
		PrincipalID: "principal", AuthorizationRevision: "auth-1", SecurityPopulationID: populationBinding.SecurityPopulationID,
		SecurityPopulationVersionID: populationBinding.SecurityPopulationVersionID, MembershipPolicyFingerprint: populationBinding.MembershipPolicyFingerprint,
		Class: indexmodel.SecurityPopulationHomogeneous,
	}
	controller, err := retrievalsecurity.NewStaticController(securityBinding, nil)
	if err != nil {
		t.Fatal(err)
	}
	module, err := New(catalog, store, population, fakeTypeReader{value: typeItem}, controller, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return indexedFixture{module: module, population: population, controller: controller, entityA: entityA, entityB: entityB, definitionID: definitionID, typeItem: typeItem, index: index, version: version, store: store}
}

func (f indexedFixture) request() ExecuteRequest {
	return ExecuteRequest{
		Scope: indexservice.Scope{SpaceID: f.version.SpaceID, DomainID: f.version.DomainID}, PrincipalID: "principal", DataRevision: 10,
		IndexID: f.index.ID, EmbeddingTypeID: string(f.typeItem.ID), QueryVectorFloat32LE: vectorBytesNoTest(1, 0), Limit: 10,
	}
}

func newDirectModule(t *testing.T, population *fakePopulationSource, typeItem catalogmodel.EmbeddingType, controller *retrievalsecurity.StaticController) *Module {
	t.Helper()
	module, err := New(&fakeCatalog{}, emptyGenerationStore{}, population, fakeTypeReader{value: typeItem}, controller, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return module
}

func homogeneousController(t *testing.T) *retrievalsecurity.StaticController {
	t.Helper()
	controller, err := retrievalsecurity.NewStaticController(retrievalmodel.SecurityBinding{
		PrincipalID: "principal", AuthorizationRevision: "auth-1",
		SecurityPopulationID: indexmodel.SecurityPopulationID(uuid.NewString()), SecurityPopulationVersionID: indexmodel.SecurityPopulationVersionID(uuid.NewString()),
		MembershipPolicyFingerprint: strings.Repeat("d", 64), Class: indexmodel.SecurityPopulationHomogeneous,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return controller
}

type fakeCatalog struct {
	index      indexmodel.Index
	version    indexmodel.Version
	population indexmodel.SecurityPopulationVersion
}

func (f *fakeCatalog) GetIndex(context.Context, indexservice.Scope, indexmodel.IndexID, uint64) (indexmodel.Index, uint64, error) {
	if f.index.ID == "" {
		return indexmodel.Index{}, 0, indexservice.ErrNotFound
	}
	return f.index, 10, nil
}

func (f *fakeCatalog) GetVersion(context.Context, indexservice.Scope, indexmodel.IndexVersionID, uint64) (indexmodel.Version, uint64, error) {
	if f.version.ID == "" {
		return indexmodel.Version{}, 0, indexservice.ErrNotFound
	}
	return f.version, 10, nil
}

func (f *fakeCatalog) GetSecurityPopulationVersion(context.Context, indexservice.Scope, indexmodel.SecurityPopulationVersionID, uint64) (indexmodel.SecurityPopulationVersion, uint64, error) {
	if f.population.ID == "" {
		return indexmodel.SecurityPopulationVersion{}, 0, indexservice.ErrNotFound
	}
	return f.population, 10, nil
}

type fakeTypeReader struct{ value catalogmodel.EmbeddingType }

func (f fakeTypeReader) GetEmbeddingType(context.Context, catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error) {
	return f.value, nil
}

type corruptGenerationStore struct{ fenceCalls int }

func (s *corruptGenerationStore) ActiveManifests(context.Context) ([]indexstorage.Manifest, error) {
	return nil, indexstorage.ErrCorruptArtifact
}
func (s *corruptGenerationStore) OpenActive(context.Context, indexmodel.IndexVersionID, indexmodel.IndexPartitionID) (*indexstorage.Handle, error) {
	return nil, indexstorage.ErrCorruptArtifact
}
func (s *corruptGenerationStore) FenceCorruptActive(context.Context) error {
	s.fenceCalls++
	return nil
}

type emptyGenerationStore struct{}

func (emptyGenerationStore) ActiveManifests(context.Context) ([]indexstorage.Manifest, error) {
	return nil, nil
}
func (emptyGenerationStore) OpenActive(context.Context, indexmodel.IndexVersionID, indexmodel.IndexPartitionID) (*indexstorage.Handle, error) {
	return nil, indexstorage.ErrGenerationNotFound
}
func (emptyGenerationStore) FenceCorruptActive(context.Context) error { return nil }

type fakePopulationSource struct {
	mu               sync.Mutex
	current          uint64
	securityRevision uint64
	refs             []retrievalmodel.EmbeddingReference
	vectors          map[string][]byte
	visible          map[string]bool
	reads            []string
	captureHook      func(graphservice.EmbeddingPopulationSelector)
	readHook         func()
	visibilityHook   func()
}

func (f *fakePopulationSource) CurrentRevision(context.Context, indexservice.Scope) (uint64, error) {
	return f.current, nil
}

func (f *fakePopulationSource) CapturePopulation(_ context.Context, _ indexservice.Scope, selector graphservice.EmbeddingPopulationSelector, revision uint64) ([]retrievalmodel.EmbeddingReference, uint64, uint64, error) {
	if f.captureHook != nil {
		f.captureHook(selector)
	}
	allowed := map[string]struct{}{}
	for _, ref := range selector.EligibleEntities {
		allowed[string(ref.EntityKind)+"\x00"+ref.EntityID] = struct{}{}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]retrievalmodel.EmbeddingReference, 0, len(f.refs))
	for _, ref := range f.refs {
		freshness := ref.Freshness
		if freshness == "" {
			freshness = derivedmodel.FreshnessCurrent
		}
		if freshness != derivedmodel.FreshnessCurrent && !selector.AllowStale {
			continue
		}
		if selector.RestrictToEligibleEntities {
			if _, ok := allowed[ref.Entity.Key()]; !ok {
				continue
			}
		}
		out = append(out, ref)
	}
	return out, revision, f.securityRevision, nil
}

func (f *fakePopulationSource) OpenVectorReadHandle(_ context.Context, _ indexservice.Scope, revision uint64) (VectorReadHandle, error) {
	return &fakeVectorHandle{revision: revision, vectors: f.vectors, owner: f}, nil
}

func (f *fakePopulationSource) SecurityRevision(context.Context, indexservice.Scope) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.securityRevision, nil
}

func (f *fakePopulationSource) EntitySecurityVisible(_ context.Context, _ indexservice.Scope, entity retrievalmodel.EntityRef) (bool, error) {
	f.mu.Lock()
	hook := f.visibilityHook
	allowed := true
	if f.visible != nil {
		allowed = f.visible[entity.Key()]
	}
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return allowed, nil
}

func (f *fakePopulationSource) setSecurityRevision(revision uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.securityRevision = revision
}

func (f *fakePopulationSource) readIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.reads...)
}

func (f *fakePopulationSource) resetReads() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads = nil
}

type fakeVectorHandle struct {
	revision uint64
	vectors  map[string][]byte
	owner    *fakePopulationSource
}

func (h *fakeVectorHandle) Revision() uint64 { return h.revision }
func (h *fakeVectorHandle) Get(id embeddingmodel.EmbeddingID) ([]byte, error) {
	value, ok := h.vectors[string(id)]
	if !ok {
		return nil, errors.New("missing vector")
	}
	if h.owner != nil {
		h.owner.mu.Lock()
		h.owner.reads = append(h.owner.reads, string(id))
		hook := h.owner.readHook
		h.owner.readHook = nil
		h.owner.mu.Unlock()
		if hook != nil {
			hook()
		}
	}
	return append([]byte(nil), value...), nil
}
func (h *fakeVectorHandle) Close() error { return nil }

func buildGeneration(t *testing.T, version indexmodel.Version, revision uint64, ids []string) *indexstorage.Store {
	t.Helper()
	ctx := context.Background()
	store, err := indexstorage.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	partitionKey := indexmodel.SinglePartitionKey
	partitionID := indexmodel.StablePartitionID(version.ID, partitionKey)
	header := indexstorage.GenerationHeader{
		GenerationID:   indexmodel.StableGenerationID(version.ID, partitionKey, 1, 1, indexmodel.AlgorithmFlat),
		IndexVersionID: version.ID, PartitionID: partitionID, PartitionKey: partitionKey, NodeID: 1, BuildEpoch: 1, Algorithm: indexmodel.AlgorithmFlat,
		BuildRevision: revision, AppliedRevision: revision, DurableRevision: revision,
		EmbeddingTypeID: version.VectorConfiguration.EmbeddingTypeID, EmbeddingTypeFingerprint: version.VectorConfiguration.EmbeddingTypeFingerprint,
		ConfigurationFingerprint: version.StructuralFingerprint, SecurityPopulation: version.SecurityPopulation, CreateTime: time.Now().UTC(),
	}
	scope := projection.Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	projectionID, err := projection.IDFor(projection.KindVectorIndex, scope, "vector-index/"+string(version.ID)+"/"+string(partitionID))
	if err != nil {
		t.Fatal(err)
	}
	publication, err := store.BeginBuild(ctx, indexstorage.BuildRequest{
		Header: header, EmbeddingIDs: ids, ProjectionID: projectionID, Scope: scope, ConfigurationEpoch: 1, FencingEpoch: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := publication.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	return store
}

func configureFixtureHNSW(t *testing.T, fixture *indexedFixture, revision uint64, vectors map[string][]byte) {
	t.Helper()
	version := fixture.version
	version.VectorConfiguration.Dimensions = fixture.typeItem.Dimensions
	version.VectorConfiguration.PermittedAlgorithms = []indexmodel.Algorithm{indexmodel.AlgorithmHNSW}
	version.VectorConfiguration.HNSW = &indexmodel.HNSWConstructionConfiguration{MaximumConnections: indexmodel.HNSWDefaultMaximumConnections, ConstructionEffort: indexmodel.HNSWDefaultConstructionEffort}
	version = version.Normalized()
	var err error
	version.StructuralFingerprint, err = indexmodel.StructuralFingerprint(version)
	if err != nil {
		t.Fatal(err)
	}
	fixture.version = version
	fixture.module.catalog.(*fakeCatalog).version = version
	fixture.store = buildHNSWGeneration(t, version, revision, vectors)
	fixture.module.generations = fixture.store
}

func configureFixtureSegmentedHNSW(t *testing.T, fixture *indexedFixture, revision uint64, vectors map[string][]byte) {
	t.Helper()
	version := fixture.version
	version.VectorConfiguration.Dimensions = fixture.typeItem.Dimensions
	version.VectorConfiguration.PermittedAlgorithms = []indexmodel.Algorithm{indexmodel.AlgorithmHNSW}
	version.VectorConfiguration.HNSW = &indexmodel.HNSWConstructionConfiguration{MaximumConnections: indexmodel.HNSWDefaultMaximumConnections, ConstructionEffort: indexmodel.HNSWDefaultConstructionEffort}
	version = version.Normalized()
	var err error
	version.StructuralFingerprint, err = indexmodel.StructuralFingerprint(version)
	if err != nil {
		t.Fatal(err)
	}
	fixture.version = version
	fixture.module.catalog.(*fakeCatalog).version = version
	fixture.store = buildSegmentedHNSWGeneration(t, version, revision, vectors)
	fixture.module.generations = fixture.store
}

func buildSegmentedHNSWGeneration(t *testing.T, version indexmodel.Version, revision uint64, vectors map[string][]byte) *indexstorage.Store {
	t.Helper()
	ctx := context.Background()
	store, err := indexstorage.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(vectors))
	for id := range vectors {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	partitionKey := indexmodel.SinglePartitionKey
	partitionID := indexmodel.StablePartitionID(version.ID, partitionKey)
	header := indexstorage.GenerationHeader{
		GenerationID:   indexmodel.StableGenerationID(version.ID, partitionKey, 1, 1, indexmodel.AlgorithmHNSW),
		IndexVersionID: version.ID, PartitionID: partitionID, PartitionKey: partitionKey, NodeID: 1, BuildEpoch: 1, Algorithm: indexmodel.AlgorithmHNSW,
		BuildRevision: revision, AppliedRevision: revision, DurableRevision: revision, EntryCount: uint64(len(ids)),
		EmbeddingTypeID: version.VectorConfiguration.EmbeddingTypeID, EmbeddingTypeFingerprint: version.VectorConfiguration.EmbeddingTypeFingerprint,
		ConfigurationFingerprint: version.StructuralFingerprint, SecurityPopulation: version.SecurityPopulation, CreateTime: time.Now().UTC(),
	}
	scope := projection.Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	projectionID, err := projection.IDFor(projection.KindVectorIndex, scope, "vector-index/"+string(version.ID)+"/"+string(partitionID))
	if err != nil {
		t.Fatal(err)
	}
	publication, err := store.BeginBuild(ctx, indexstorage.BuildRequest{
		Header: header, HNSWSegmentCount: uint32(len(ids)), ProjectionID: projectionID, Scope: scope, ConfigurationEpoch: 1, FencingEpoch: 1,
		BuildHNSWSegment: func(ctx context.Context, ordinal uint32) (*indexhnsw.Graph, error) {
			id := ids[ordinal]
			values, decodeErr := numerical.DecodeAndValidate(testEmbeddingType(), vectors[id])
			if decodeErr != nil {
				return nil, decodeErr
			}
			return indexhnsw.BuildContext(ctx, []indexhnsw.Entry{{ID: id, Vector: values}}, indexhnsw.Configuration{Dimensions: version.VectorConfiguration.Dimensions, Metric: version.VectorConfiguration.Metric, MaximumConnections: version.VectorConfiguration.HNSW.MaximumConnections, ConstructionEffort: version.VectorConfiguration.HNSW.ConstructionEffort})
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := publication.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	return store
}

func buildHNSWGeneration(t *testing.T, version indexmodel.Version, revision uint64, vectors map[string][]byte) *indexstorage.Store {
	t.Helper()
	ctx := context.Background()
	store, err := indexstorage.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	entries := make([]indexhnsw.Entry, 0, len(vectors))
	for id, raw := range vectors {
		values, decodeErr := numerical.DecodeAndValidate(testEmbeddingType(), raw)
		if decodeErr != nil {
			t.Fatal(decodeErr)
		}
		entries = append(entries, indexhnsw.Entry{ID: id, Vector: values})
	}
	graph, err := indexhnsw.Build(entries, indexhnsw.Configuration{Dimensions: version.VectorConfiguration.Dimensions, Metric: version.VectorConfiguration.Metric, MaximumConnections: version.VectorConfiguration.HNSW.MaximumConnections, ConstructionEffort: version.VectorConfiguration.HNSW.ConstructionEffort})
	if err != nil {
		t.Fatal(err)
	}
	partitionKey := indexmodel.SinglePartitionKey
	partitionID := indexmodel.StablePartitionID(version.ID, partitionKey)
	header := indexstorage.GenerationHeader{
		GenerationID:   indexmodel.StableGenerationID(version.ID, partitionKey, 1, 1, indexmodel.AlgorithmHNSW),
		IndexVersionID: version.ID, PartitionID: partitionID, PartitionKey: partitionKey, NodeID: 1, BuildEpoch: 1, Algorithm: indexmodel.AlgorithmHNSW,
		BuildRevision: revision, AppliedRevision: revision, DurableRevision: revision,
		EmbeddingTypeID: version.VectorConfiguration.EmbeddingTypeID, EmbeddingTypeFingerprint: version.VectorConfiguration.EmbeddingTypeFingerprint,
		ConfigurationFingerprint: version.StructuralFingerprint, SecurityPopulation: version.SecurityPopulation, CreateTime: time.Now().UTC(),
	}
	scope := projection.Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	projectionID, err := projection.IDFor(projection.KindVectorIndex, scope, "vector-index/"+string(version.ID)+"/"+string(partitionID))
	if err != nil {
		t.Fatal(err)
	}
	publication, err := store.BeginBuild(ctx, indexstorage.BuildRequest{Header: header, HNSWGraph: graph, ProjectionID: projectionID, Scope: scope, ConfigurationEpoch: 1, FencingEpoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := publication.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	return store
}

func testEmbeddingType() catalogmodel.EmbeddingType {
	return catalogmodel.EmbeddingType{
		ID: catalogmodel.EmbeddingTypeID(uuid.NewString()), SpaceID: "openai/text-embedding-3-small/v1", Dimensions: 2, StructuralFingerprint: strings.Repeat("a", 64), Lifecycle: catalogmodel.LifecycleActive,
		NumericalContract: catalogmodel.NumericalContract{
			ComponentFormat: catalogmodel.ComponentFloat32, Metric: catalogmodel.MetricInnerProduct, Normalization: catalogmodel.NormalizationNone,
			PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true,
		},
	}
}

func vectorBytes(t *testing.T, values ...float64) []byte {
	t.Helper()
	value, err := numerical.EncodeFloat64(values)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func vectorBytesNoTest(values ...float64) []byte {
	value, err := numerical.EncodeFloat64(values)
	if err != nil {
		panic(err)
	}
	return value
}

func candidateSetValues(set retrievalmodel.CandidateSet) []string {
	iterator := set.Iterator()
	var out []string
	for value, ok := iterator.Next(); ok; value, ok = iterator.Next() {
		out = append(out, string(value))
	}
	return out
}

func withCoverage(value retrievalmodel.CoverageBudget, change func(*retrievalmodel.CoverageBudget)) retrievalmodel.CoverageBudget {
	change(&value)
	return value
}

func assertReason(t *testing.T, err error, reason retrievalmodel.Reason) {
	t.Helper()
	var retrievalErr *retrievalmodel.Error
	if !errors.As(err, &retrievalErr) || retrievalErr.Reason != reason {
		t.Fatalf("error=%v reason=%v", err, reason)
	}
}
