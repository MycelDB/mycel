package service

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
)

type fakeAuthority struct {
	mu          sync.Mutex
	current     schemamodel.DomainSchema
	revision    uint64
	history     map[uint64]schemamodel.DomainSchema
	commitCount int
	batches     []graphstorage.ChangeBatchInput
}

func newFakeAuthority(domainID uuid.UUID) *fakeAuthority {
	schema := schemamodel.DomainSchema{ID: uuid.New(), DomainID: domainID, Name: "test", Mode: schemamodel.SchemaModeStrict, Catalog: schemamodel.DomainCatalog{Revision: 1}}
	schema = schema.Normalize()
	return &fakeAuthority{current: schema, revision: 1, history: map[uint64]schemamodel.DomainSchema{1: cloneSchema(schema)}}
}

func (a *fakeAuthority) ReadDomainSchemaTransaction(_ context.Context, _ string, domainID uuid.UUID) (schemamodel.DomainSchema, uint64, uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.current.DomainID != domainID {
		return schemamodel.DomainSchema{}, 0, 0, ErrNotFound
	}
	return cloneSchema(a.current), a.revision, a.current.Catalog.Revision, nil
}

func (a *fakeAuthority) ReadDomainSchemaAtTransaction(_ context.Context, _ string, domainID uuid.UUID, revision uint64) (schemamodel.DomainSchema, uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	value, ok := a.history[revision]
	if !ok || value.DomainID != domainID {
		return schemamodel.DomainSchema{}, 0, ErrNotFound
	}
	return cloneSchema(value), value.Catalog.Revision, nil
}

func (a *fakeAuthority) CommitDomainSchemaTransaction(ctx context.Context, spaceID string, value schemamodel.DomainSchema, deleteSchema bool, expectedRevision uint64, expectedCatalogRevision *uint64, commandID string) (uint64, error) {
	return a.commit(value, expectedRevision, expectedCatalogRevision, graphstorage.ChangeBatchInput{})
}

func (a *fakeAuthority) CommitDomainSchemaTransactionWithChangeBatch(_ context.Context, _ string, value schemamodel.DomainSchema, _ bool, expectedRevision uint64, expectedCatalogRevision *uint64, _ string, kind string, payload []byte) (uint64, error) {
	return a.commit(value, expectedRevision, expectedCatalogRevision, graphstorage.ChangeBatchInput{Kind: kind, Payload: append([]byte(nil), payload...)})
}

func (a *fakeAuthority) commit(value schemamodel.DomainSchema, expectedRevision uint64, expectedCatalogRevision *uint64, batch graphstorage.ChangeBatchInput) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if expectedRevision != a.revision || expectedCatalogRevision == nil || *expectedCatalogRevision != a.current.Catalog.Revision {
		return 0, ErrPreconditionChanged
	}
	if value.Catalog.Revision != a.revision+1 {
		return 0, errors.New("invalid next revision")
	}
	if err := schemamodel.Validate(value); err != nil {
		return 0, err
	}
	a.revision++
	a.current = cloneSchema(value)
	a.history[a.revision] = cloneSchema(value)
	a.commitCount++
	a.batches = append(a.batches, batch)
	return a.revision, nil
}

type fakeContracts struct {
	calls        int
	lexicalCalls int
	value        VectorContract
	lexicalValue LexicalContract
}

func (f *fakeContracts) ResolveVectorContract(_ context.Context, _ Scope, _ []string, _ string) (VectorContract, error) {
	f.calls++
	return f.value, nil
}

func (f *fakeContracts) ResolveLexicalContract(_ context.Context, _ Scope, _ []indexmodel.LexicalDocumentProjection) (LexicalContract, error) {
	f.lexicalCalls++
	return f.lexicalValue, nil
}

type fakePopulations struct {
	calls int
	value PopulationClassification
}

func (f *fakePopulations) ClassifyDomainPopulation(_ context.Context, _ Scope) (PopulationClassification, error) {
	f.calls++
	return f.value, nil
}

type fakeReadiness struct {
	calls int
	ready bool
}

func (f *fakeReadiness) ReadyForActivation(_ context.Context, _ Scope, _ indexmodel.Version) (bool, error) {
	f.calls++
	return f.ready, nil
}

type fixedClock struct{ now time.Time }

func (f fixedClock) Now() time.Time { return f.now }

func TestResolveVectorAlgorithmsDefaultsAndValidatesHNSW(t *testing.T) {
	algorithms, configuration, err := resolveVectorAlgorithms(nil, nil)
	if err != nil || len(algorithms) != 1 || algorithms[0] != indexmodel.AlgorithmFlat || configuration != nil {
		t.Fatalf("Flat defaults = %v %+v error=%v", algorithms, configuration, err)
	}
	algorithms, configuration, err = resolveVectorAlgorithms([]indexmodel.Algorithm{indexmodel.AlgorithmHNSW, indexmodel.AlgorithmFlat, indexmodel.AlgorithmHNSW}, &indexmodel.HNSWConstructionConfiguration{})
	if err != nil {
		t.Fatal(err)
	}
	if len(algorithms) != 2 || algorithms[0] != indexmodel.AlgorithmFlat || algorithms[1] != indexmodel.AlgorithmHNSW || configuration == nil || configuration.MaximumConnections != indexmodel.HNSWDefaultMaximumConnections || configuration.ConstructionEffort != indexmodel.HNSWDefaultConstructionEffort {
		t.Fatalf("HNSW defaults = %v %+v", algorithms, configuration)
	}
	if _, _, err := resolveVectorAlgorithms([]indexmodel.Algorithm{indexmodel.AlgorithmHNSW}, &indexmodel.HNSWConstructionConfiguration{MaximumConnections: 64, ConstructionEffort: 32}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("invalid HNSW error = %v", err)
	}
	if _, _, err := resolveVectorAlgorithms([]indexmodel.Algorithm{indexmodel.AlgorithmFlat}, &indexmodel.HNSWConstructionConfiguration{}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("unpermitted HNSW error = %v", err)
	}
}

func TestLexicalIndexVersionCatalogLifecycle(t *testing.T) {
	ctx := context.Background()
	domainID := uuid.New()
	scope := Scope{SpaceID: "space-a", DomainID: domainID.String()}
	authority := newFakeAuthority(domainID)
	dependencyFingerprint, _ := indexmodel.RequestDigest("lexical-dependency")
	entityTypeID := uuid.NewString()
	sourceFieldID := uuid.NewString()
	analyzerID := uuid.NewString()
	analyzerVersionID := uuid.NewString()
	contracts := &fakeContracts{lexicalValue: LexicalContract{Dependencies: []catalogmodel.ResolvedDependency{
		{Identity: catalogmodel.ResourceIdentity{ResourceType: "schema_field", ResourceID: entityTypeID, VersionID: sourceFieldID, SpaceID: scope.SpaceID, DomainID: scope.DomainID}, StructuralFingerprint: dependencyFingerprint, DependencyKind: "LEXICAL_SOURCE"},
		{Identity: catalogmodel.ResourceIdentity{ResourceType: "analyzer_version", ResourceID: analyzerID, VersionID: analyzerVersionID, SpaceID: scope.SpaceID, DomainID: scope.DomainID}, StructuralFingerprint: dependencyFingerprint, DependencyKind: "LEXICAL_ANALYZER"},
	}}}
	policyFingerprint, _ := indexmodel.RequestDigest("policy")
	populations := &fakePopulations{value: PopulationClassification{Class: indexmodel.SecurityPopulationHomogeneous, MembershipPolicyFingerprint: policyFingerprint, AuthorizationRevision: "opaque-auth-1"}}
	module, err := New(authority, contracts, populations, &fakeReadiness{}, fixedClock{now: time.Date(2027, 2, 3, 4, 5, 6, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	created, _, err := module.CreateIndex(ctx, CreateIndexInput{Scope: scope, PrincipalID: "principal-a", Key: "lexical", DisplayName: "Lexical", Kind: indexmodel.KindLexical, IdempotencyKey: "create-lexical"})
	if err != nil {
		t.Fatalf("CreateIndex() error = %v", err)
	}
	fieldID := uuid.NewString()
	result, err := module.CreateVersion(ctx, CreateVersionInput{
		Scope: scope, PrincipalID: "principal-a", IndexID: created.ID, IndexETag: created.ETag, IdempotencyKey: "create-lexical-v1",
		Membership: indexmodel.MembershipDefinition{
			LexicalProjections: []indexmodel.LexicalDocumentProjection{
				{
					ProjectionID: uuid.NewString(), EntityKind: "node",
					Fields: []indexmodel.LexicalFieldConfiguration{
						{LexicalFieldID: fieldID, SourceFieldID: sourceFieldID, IndexAnalyzerVersionID: analyzerVersionID, SearchAnalyzerVersionID: analyzerVersionID, EmitPositions: true},
					},
				},
			},
		},
		Partitioning:         indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle, MissingValuePolicy: indexmodel.MissingPartitionValueReject},
		LexicalConfiguration: &indexmodel.LexicalConfiguration{DefaultRanking: indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25}},
	})
	if err != nil {
		t.Fatalf("CreateVersion() error = %v", err)
	}
	if contracts.calls != 0 || contracts.lexicalCalls != 1 {
		t.Fatalf("vector/lexical contract calls = %d/%d", contracts.calls, contracts.lexicalCalls)
	}
	if result.Version.Kind != indexmodel.KindLexical || result.Version.LexicalConfiguration == nil || result.Version.LexicalConfiguration.DefaultRanking.K1 == nil || *result.Version.LexicalConfiguration.DefaultRanking.K1 != indexmodel.LexicalDefaultK1 {
		t.Fatalf("CreateVersion() = %#v", result.Version)
	}
	if len(result.Version.VectorConfiguration.PermittedAlgorithms) != 0 || result.Version.VectorConfiguration.EmbeddingTypeID != "" {
		t.Fatalf("lexical version retained vector configuration: %#v", result.Version.VectorConfiguration)
	}
	authority.mu.Lock()
	usageCount := len(authority.current.Catalog.Usage)
	authority.mu.Unlock()
	if usageCount != 2 {
		t.Fatalf("lexical dependency usage count = %d, want 2", usageCount)
	}
}

func TestIndexCatalogLifecycleReplayAndHistoricalReads(t *testing.T) {
	ctx := context.Background()
	domainID := uuid.New()
	scope := Scope{SpaceID: "space-a", DomainID: domainID.String()}
	authority := newFakeAuthority(domainID)
	definitionVersionID := uuid.NewString()
	typeID := uuid.NewString()
	dependencyID := uuid.NewString()
	fingerprint, _ := indexmodel.RequestDigest("embedding-type")
	policyFingerprint, _ := indexmodel.RequestDigest("policy")
	contracts := &fakeContracts{value: VectorContract{
		EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: fingerprint, Metric: indexmodel.MetricCosine,
		Dependencies: []catalogmodel.ResolvedDependency{{
			Identity:              catalogmodel.ResourceIdentity{ResourceType: "embedding_definition", ResourceID: dependencyID, VersionID: definitionVersionID, SpaceID: scope.SpaceID, DomainID: scope.DomainID},
			StructuralFingerprint: fingerprint, DependencyKind: "INDEX_MEMBERSHIP",
		}},
	}}
	populations := &fakePopulations{value: PopulationClassification{Class: indexmodel.SecurityPopulationHomogeneous, MembershipPolicyFingerprint: policyFingerprint, AuthorizationRevision: "opaque-auth-1"}}
	readiness := &fakeReadiness{ready: true}
	module, err := New(authority, contracts, populations, readiness, fixedClock{now: time.Date(2027, 2, 3, 4, 5, 6, 0, time.UTC)})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	created, createRevision, err := module.CreateIndex(ctx, CreateIndexInput{
		Scope: scope, PrincipalID: "principal-a", Key: "primary", DisplayName: "Primary", Kind: indexmodel.KindVector, IdempotencyKey: "create-index",
	})
	if err != nil {
		t.Fatalf("CreateIndex() error = %v", err)
	}
	if createRevision != 2 || authority.commitCount != 1 {
		t.Fatalf("create revision/commits = %d/%d, want 2/1", createRevision, authority.commitCount)
	}
	if len(authority.batches) != 1 || authority.batches[0].Kind != graphstorage.ChangeBatchKindIndexCatalog || !strings.Contains(string(authority.batches[0].Payload), `"operation":"CREATE_INDEX"`) {
		t.Fatalf("create change batch = %#v", authority.batches)
	}
	replayed, replayRevision, err := module.CreateIndex(ctx, CreateIndexInput{
		Scope: scope, PrincipalID: "principal-a", Key: "primary", DisplayName: "Primary", Kind: indexmodel.KindVector, IdempotencyKey: "create-index",
	})
	if err != nil {
		t.Fatalf("CreateIndex(replay) error = %v", err)
	}
	if replayRevision != createRevision || !reflect.DeepEqual(replayed, created) || authority.commitCount != 1 {
		t.Fatalf("create replay = (%#v, %d, commits=%d), want original", replayed, replayRevision, authority.commitCount)
	}
	if _, _, err := module.CreateIndex(ctx, CreateIndexInput{
		Scope: scope, PrincipalID: "principal-a", Key: "primary", DisplayName: "Changed", Kind: indexmodel.KindVector, IdempotencyKey: "create-index",
	}); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("CreateIndex(conflict) error = %v, want idempotency conflict", err)
	}
	if authority.commitCount != 1 {
		t.Fatalf("rejected idempotency conflict consumed a revision: commits=%d", authority.commitCount)
	}

	commitsBeforeInvalidPartition := authority.commitCount
	if _, err := module.CreateVersion(ctx, CreateVersionInput{
		Scope: scope, PrincipalID: "principal-a", IndexID: created.ID,
		Membership:      indexmodel.MembershipDefinition{EmbeddingDefinitionVersionIDs: []string{definitionVersionID}},
		Partitioning:    indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeField, FieldID: uuid.NewString(), MissingValuePolicy: indexmodel.MissingPartitionValueReject},
		EmbeddingTypeID: typeID, IndexETag: created.ETag, IdempotencyKey: "invalid-partition",
	}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("CreateVersion(invalid partition) error = %v", err)
	}
	if authority.commitCount != commitsBeforeInvalidPartition {
		t.Fatalf("invalid partition consumed a revision: commits=%d", authority.commitCount)
	}
	version1Result, err := module.CreateVersion(ctx, CreateVersionInput{
		Scope: scope, PrincipalID: "principal-a", IndexID: created.ID,
		Membership:      indexmodel.MembershipDefinition{EmbeddingDefinitionVersionIDs: []string{definitionVersionID}},
		Partitioning:    indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle, MissingValuePolicy: indexmodel.MissingPartitionValueReject},
		EmbeddingTypeID: typeID, IndexETag: created.ETag, IdempotencyKey: "create-v1",
	})
	if err != nil {
		t.Fatalf("CreateVersion() error = %v", err)
	}
	if version1Result.Revision != 3 || version1Result.Version.Lifecycle != indexmodel.VersionLifecyclePreparing || version1Result.Operation.Kind != indexmodel.OperationBuildVersion {
		t.Fatalf("CreateVersion() = %#v", version1Result)
	}
	if contracts.calls != 2 || populations.calls != 2 {
		t.Fatalf("resolver/classifier calls = %d/%d, want 2/2", contracts.calls, populations.calls)
	}
	replayedVersion, err := module.CreateVersion(ctx, CreateVersionInput{
		Scope: scope, PrincipalID: "principal-a", IndexID: created.ID, VersionID: version1Result.Version.ID,
		Membership:      indexmodel.MembershipDefinition{EmbeddingDefinitionVersionIDs: []string{definitionVersionID}},
		Partitioning:    indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle, MissingValuePolicy: indexmodel.MissingPartitionValueReject},
		EmbeddingTypeID: typeID, IndexETag: created.ETag, IdempotencyKey: "create-v1",
	})
	if err != nil {
		t.Fatalf("CreateVersion(replay) error = %v", err)
	}
	if replayedVersion.Revision != 3 || contracts.calls != 2 || populations.calls != 2 || authority.commitCount != 2 {
		t.Fatalf("create-version replay caused effects: %#v calls=%d/%d commits=%d", replayedVersion, contracts.calls, populations.calls, authority.commitCount)
	}
	if _, err := module.CreateVersion(ctx, CreateVersionInput{
		Scope: scope, PrincipalID: "principal-a", IndexID: created.ID,
		Membership:      indexmodel.MembershipDefinition{EmbeddingDefinitionVersionIDs: []string{definitionVersionID}},
		Partitioning:    indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle, MissingValuePolicy: indexmodel.MissingPartitionValueReject},
		EmbeddingTypeID: typeID, IndexETag: "stale", IdempotencyKey: "stale-version",
	}); !errors.Is(err, ErrPreconditionChanged) {
		t.Fatalf("CreateVersion(stale) error = %v", err)
	}
	if authority.commitCount != 2 {
		t.Fatalf("stale create-version consumed revision: commits=%d", authority.commitCount)
	}

	activated1, err := module.ActivateVersion(ctx, MutateVersionInput{Scope: scope, PrincipalID: "principal-a", VersionID: version1Result.Version.ID, ETag: version1Result.Version.ETag, IdempotencyKey: "activate-v1"})
	if err != nil {
		t.Fatalf("ActivateVersion() error = %v", err)
	}
	if activated1.Revision != 4 || activated1.Version.Lifecycle != indexmodel.VersionLifecycleActive || activated1.Index.ActiveVersionID != version1Result.Version.ID {
		t.Fatalf("ActivateVersion() = %#v", activated1)
	}
	activationCalls := readiness.calls
	activationReplay, err := module.ActivateVersion(ctx, MutateVersionInput{Scope: scope, PrincipalID: "principal-a", VersionID: version1Result.Version.ID, ETag: version1Result.Version.ETag, IdempotencyKey: "activate-v1"})
	if err != nil {
		t.Fatalf("ActivateVersion(replay) error = %v", err)
	}
	if activationReplay.Revision != 4 || readiness.calls != activationCalls || authority.commitCount != 3 {
		t.Fatalf("activation replay caused effects: %#v readiness=%d commits=%d", activationReplay, readiness.calls, authority.commitCount)
	}

	populations.value.AuthorizationRevision = "opaque-auth-2"
	version2Result, err := module.CreateVersion(ctx, CreateVersionInput{
		Scope: scope, PrincipalID: "principal-a", IndexID: created.ID,
		Membership:      indexmodel.MembershipDefinition{EmbeddingDefinitionVersionIDs: []string{definitionVersionID}},
		Partitioning:    indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle, MissingValuePolicy: indexmodel.MissingPartitionValueReject},
		EmbeddingTypeID: typeID, IndexETag: activated1.Index.ETag, IdempotencyKey: "create-v2",
	})
	if err != nil {
		t.Fatalf("CreateVersion(v2) error = %v", err)
	}
	authority.mu.Lock()
	populationVersionCount := len(authority.current.Catalog.SecurityPopulationVersions)
	authority.mu.Unlock()
	if populationVersionCount != 1 {
		t.Fatalf("ordinary authorization revision change created %d population versions, want 1", populationVersionCount)
	}
	activated2, err := module.ActivateVersion(ctx, MutateVersionInput{Scope: scope, PrincipalID: "principal-a", VersionID: version2Result.Version.ID, ETag: version2Result.Version.ETag, IdempotencyKey: "activate-v2"})
	if err != nil {
		t.Fatalf("ActivateVersion(v2) error = %v", err)
	}
	if activated2.PredecessorVersionID != version1Result.Version.ID {
		t.Fatalf("predecessor = %q, want %q", activated2.PredecessorVersionID, version1Result.Version.ID)
	}
	currentV1, _, err := module.GetVersion(ctx, scope, version1Result.Version.ID, 0)
	if err != nil {
		t.Fatalf("GetVersion(v1 predecessor) error = %v", err)
	}
	if _, err := module.RetireVersion(ctx, MutateVersionInput{Scope: scope, PrincipalID: "principal-a", VersionID: currentV1.ID, ETag: currentV1.ETag, IdempotencyKey: "retire-v1"}); err != nil {
		t.Fatalf("RetireVersion(v1) error = %v", err)
	}
	activation2Replay, err := module.ActivateVersion(ctx, MutateVersionInput{Scope: scope, PrincipalID: "principal-a", VersionID: version2Result.Version.ID, ETag: version2Result.Version.ETag, IdempotencyKey: "activate-v2"})
	if err != nil {
		t.Fatalf("ActivateVersion(v2 replay) error = %v", err)
	}
	if activation2Replay.PredecessorVersionID != version1Result.Version.ID || activation2Replay.Revision != activated2.Revision {
		t.Fatalf("activation replay predecessor/result = %#v", activation2Replay)
	}

	deprecate, deprecateRevision, err := module.DeprecateVersion(ctx, MutateVersionInput{Scope: scope, PrincipalID: "principal-a", VersionID: version2Result.Version.ID, ETag: activated2.Version.ETag, Reason: "planned replacement", IdempotencyKey: "deprecate-v2"})
	if err != nil {
		t.Fatalf("DeprecateVersion() error = %v", err)
	}
	if deprecate.Lifecycle != indexmodel.VersionLifecycleDeprecated || deprecateRevision == 0 {
		t.Fatalf("DeprecateVersion() = %#v revision=%d", deprecate, deprecateRevision)
	}
	reactivated, err := module.ReactivateVersion(ctx, MutateVersionInput{Scope: scope, PrincipalID: "principal-a", VersionID: version2Result.Version.ID, ETag: deprecate.ETag, IdempotencyKey: "reactivate-v2"})
	if err != nil {
		t.Fatalf("ReactivateVersion() error = %v", err)
	}
	deprecateAgain, _, err := module.DeprecateVersion(ctx, MutateVersionInput{Scope: scope, PrincipalID: "principal-a", VersionID: version2Result.Version.ID, ETag: reactivated.Version.ETag, IdempotencyKey: "deprecate-v2-again"})
	if err != nil {
		t.Fatalf("DeprecateVersion(again) error = %v", err)
	}
	retired, err := module.RetireVersion(ctx, MutateVersionInput{Scope: scope, PrincipalID: "principal-a", VersionID: version2Result.Version.ID, ETag: deprecateAgain.ETag, IdempotencyKey: "retire-v2"})
	if err != nil {
		t.Fatalf("RetireVersion() error = %v", err)
	}
	if retired.Operation.Kind != indexmodel.OperationRetireVersion || retired.Operation.State != indexmodel.OperationPending {
		t.Fatalf("RetireVersion() = %#v", retired)
	}
	currentIndex, _, err := module.GetIndex(ctx, scope, created.ID, 0)
	if err != nil {
		t.Fatalf("GetIndex(before delete) error = %v", err)
	}
	deleted, err := module.DeleteIndex(ctx, DeleteIndexInput{Scope: scope, PrincipalID: "principal-a", IndexID: created.ID, ETag: currentIndex.ETag, IdempotencyKey: "delete-index"})
	if err != nil {
		t.Fatalf("DeleteIndex() error = %v", err)
	}
	if deleted.Operation.Kind != indexmodel.OperationDeleteIndex || deleted.Operation.State != indexmodel.OperationPending {
		t.Fatalf("DeleteIndex() = %#v", deleted)
	}
	deletedIndex, _, err := module.GetIndex(ctx, scope, created.ID, 0)
	if err != nil {
		t.Fatalf("GetIndex(deleted) error = %v", err)
	}
	if deletedIndex.DeleteTime.IsZero() || deletedIndex.ActiveVersionID != "" {
		t.Fatalf("deleted index = %#v", deletedIndex)
	}
	authority.mu.Lock()
	remainingUsage := len(authority.current.Catalog.Usage)
	remainingReverseDependencies := len(authority.current.Catalog.ReverseDependencies)
	authority.mu.Unlock()
	if remainingUsage != 0 || remainingReverseDependencies != 0 {
		t.Fatalf("deleted index retained dependency usage: usage=%d reverse=%d", remainingUsage, remainingReverseDependencies)
	}

	historical, historicalRevision, err := module.GetIndex(ctx, scope, created.ID, createRevision)
	if err != nil {
		t.Fatalf("GetIndex(historical) error = %v", err)
	}
	if historicalRevision != createRevision || historical.ActiveVersionID != "" || !historical.DeleteTime.IsZero() {
		t.Fatalf("historical index = %#v revision=%d", historical, historicalRevision)
	}
}

func TestFinishOperationMarksPreparingVersionReadyAndReplaysExactly(t *testing.T) {
	ctx := context.Background()
	domainID := uuid.New()
	scope := Scope{SpaceID: "space-finish", DomainID: domainID.String()}
	authority := newFakeAuthority(domainID)
	definitionVersionID := uuid.NewString()
	typeID := uuid.NewString()
	fingerprint, _ := indexmodel.RequestDigest("finish-type")
	policyFingerprint, _ := indexmodel.RequestDigest("finish-policy")
	module, err := New(authority, &fakeContracts{value: VectorContract{EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: fingerprint, Metric: indexmodel.MetricCosine}}, &fakePopulations{value: PopulationClassification{Class: indexmodel.SecurityPopulationHomogeneous, MembershipPolicyFingerprint: policyFingerprint, AuthorizationRevision: "auth-finish"}}, &fakeReadiness{ready: true}, fixedClock{now: time.Date(2027, 3, 4, 5, 6, 7, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	index, _, err := module.CreateIndex(ctx, CreateIndexInput{Scope: scope, PrincipalID: "principal", Key: "finish", DisplayName: "Finish", Kind: indexmodel.KindVector, IdempotencyKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	created, err := module.CreateVersion(ctx, CreateVersionInput{Scope: scope, PrincipalID: "principal", IndexID: index.ID, Membership: indexmodel.MembershipDefinition{EmbeddingDefinitionVersionIDs: []string{definitionVersionID}}, Partitioning: indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle, MissingValuePolicy: indexmodel.MissingPartitionValueReject}, EmbeddingTypeID: typeID, IndexETag: index.ETag, IdempotencyKey: "version"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := module.FinishOperation(ctx, FinishOperationInput{Scope: scope, OperationID: created.Operation.ID, State: indexmodel.OperationSucceeded, IdempotencyKey: "finish-success"})
	if err != nil {
		t.Fatal(err)
	}
	if result.Operation.State != indexmodel.OperationSucceeded || result.Revision != 4 {
		t.Fatalf("result = %#v", result)
	}
	version, served, err := module.GetVersion(ctx, scope, created.Version.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if served != 4 || version.Lifecycle != indexmodel.VersionLifecyclePreparing || version.Readiness != catalogmodel.ReadinessReady {
		t.Fatalf("version = %#v served=%d", version, served)
	}
	commits := authority.commitCount
	replayed, err := module.FinishOperation(ctx, FinishOperationInput{Scope: scope, OperationID: created.Operation.ID, State: indexmodel.OperationSucceeded, IdempotencyKey: "finish-success"})
	if err != nil || replayed.Revision != result.Revision || authority.commitCount != commits {
		t.Fatalf("replay = %#v, %v commits=%d", replayed, err, authority.commitCount)
	}
	if _, err := module.FinishOperation(ctx, FinishOperationInput{Scope: scope, OperationID: created.Operation.ID, State: indexmodel.OperationFailed, IdempotencyKey: "finish-success"}); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("conflicting replay error = %v", err)
	}
	duplicate, err := module.FinishOperation(ctx, FinishOperationInput{Scope: scope, OperationID: created.Operation.ID, State: indexmodel.OperationSucceeded, IdempotencyKey: "other-worker-finish"})
	if err != nil || duplicate.Revision != result.Revision || authority.commitCount != commits {
		t.Fatalf("duplicate worker completion = %#v, %v commits=%d", duplicate, err, authority.commitCount)
	}
}

func TestMixedPopulationFailsWithoutCatalogRevision(t *testing.T) {
	domainID := uuid.New()
	scope := Scope{SpaceID: "space-a", DomainID: domainID.String()}
	authority := newFakeAuthority(domainID)
	fingerprint, _ := indexmodel.RequestDigest("type")
	contracts := &fakeContracts{value: VectorContract{EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: fingerprint, Metric: indexmodel.MetricCosine}}
	policyFingerprint, _ := indexmodel.RequestDigest("mixed")
	populations := &fakePopulations{value: PopulationClassification{Class: indexmodel.SecurityPopulationMixed, MembershipPolicyFingerprint: policyFingerprint, AuthorizationRevision: "opaque-auth"}}
	module, err := New(authority, contracts, populations, &fakeReadiness{ready: true}, fixedClock{now: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	index, _, err := module.CreateIndex(context.Background(), CreateIndexInput{Scope: scope, PrincipalID: "p", Key: "i", DisplayName: "I", Kind: indexmodel.KindVector, IdempotencyKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	commits := authority.commitCount
	_, err = module.CreateVersion(context.Background(), CreateVersionInput{
		Scope: scope, PrincipalID: "p", IndexID: index.ID,
		Membership:      indexmodel.MembershipDefinition{EmbeddingDefinitionVersionIDs: []string{uuid.NewString()}},
		Partitioning:    indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle, MissingValuePolicy: indexmodel.MissingPartitionValueReject},
		EmbeddingTypeID: contracts.value.EmbeddingTypeID, IndexETag: index.ETag, IdempotencyKey: "version",
	})
	if !errors.Is(err, ErrSecurityPopulationUnsupported) {
		t.Fatalf("CreateVersion(mixed) error = %v", err)
	}
	if authority.commitCount != commits {
		t.Fatalf("mixed population rejection consumed a revision: commits=%d want=%d", authority.commitCount, commits)
	}
}

func TestMaintenanceOperationCatalogFencesAttemptsAndReplays(t *testing.T) {
	domainID := uuid.New()
	scope := Scope{SpaceID: "space-a", DomainID: domainID.String()}
	authority := newFakeAuthority(domainID)
	module, err := New(authority, &fakeContracts{}, &fakePopulations{}, nil, fixedClock{now: time.Date(2027, 2, 3, 4, 5, 6, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	requestDigest, _ := indexmodel.RequestDigest("maintenance request")
	operation := indexmodel.MaintenanceOperation{
		ID: indexmodel.OperationID(uuid.NewString()), Kind: "RETRIEVAL_MAINTENANCE_KIND_RECONCILIATION",
		RequestDigest: requestDigest, State: indexmodel.MaintenanceOperationRunning, Cancellable: true,
		Attempt: 1, OwnerNodeID: 1, OwnerTerm: 7, OwnerEpoch: uuid.NewString(),
	}
	created, revision, err := module.CreateMaintenanceOperation(context.Background(), CreateMaintenanceOperationInput{Scope: scope, PrincipalID: "principal-a", IdempotencyKey: "maintenance-start-1", Operation: operation})
	if err != nil {
		t.Fatal(err)
	}
	if created.State != indexmodel.MaintenanceOperationRunning || created.LogicalRevision != revision || created.Attempt != 1 {
		t.Fatalf("created operation = %+v revision=%d", created, revision)
	}
	commits := authority.commitCount
	replayed, _, err := module.CreateMaintenanceOperation(context.Background(), CreateMaintenanceOperationInput{Scope: scope, PrincipalID: "principal-a", IdempotencyKey: "maintenance-start-1", Operation: operation})
	if err != nil || replayed.ID != created.ID || authority.commitCount != commits {
		t.Fatalf("start replay = %+v err=%v commits=%d", replayed, err, authority.commitCount)
	}

	transition := TransitionMaintenanceOperationInput{
		Scope: scope, OperationID: created.ID, ExpectedLogicalRevision: created.LogicalRevision,
		ExpectedAttempt: created.Attempt, ExpectedOwnerNodeID: created.OwnerNodeID,
		ExpectedOwnerTerm: created.OwnerTerm, ExpectedOwnerEpoch: created.OwnerEpoch,
		State: indexmodel.MaintenanceOperationFailed, TerminalErrorReason: "MAINTENANCE_LEADER_CHANGED",
		TerminalErrorRetryDisposition: "OPERATOR_ACTION", TerminalErrorMetadata: map[string]string{"cause_code": "Unavailable"},
	}
	failed, _, err := module.TransitionMaintenanceOperation(context.Background(), transition)
	if err != nil {
		t.Fatal(err)
	}
	repeatedFailure, _, err := module.TransitionMaintenanceOperation(context.Background(), transition)
	if err != nil || repeatedFailure.LogicalRevision != failed.LogicalRevision || repeatedFailure.State != indexmodel.MaintenanceOperationFailed {
		t.Fatalf("terminal replay = %+v err=%v", repeatedFailure, err)
	}

	retry := RetryMaintenanceOperationInput{
		Scope: scope, OperationID: failed.ID, ExpectedLogicalRevision: failed.LogicalRevision,
		ExpectedAttempt: failed.Attempt, OwnerNodeID: 2, OwnerTerm: 8, OwnerEpoch: uuid.NewString(),
	}
	retried, _, err := module.RetryMaintenanceOperation(context.Background(), retry)
	if err != nil {
		t.Fatal(err)
	}
	replayedRetry, _, err := module.RetryMaintenanceOperation(context.Background(), retry)
	if err != nil || replayedRetry.Attempt != 2 || replayedRetry.LogicalRevision != retried.LogicalRevision {
		t.Fatalf("retry replay = %+v err=%v", replayedRetry, err)
	}
	if _, _, err := module.TransitionMaintenanceOperation(context.Background(), TransitionMaintenanceOperationInput{
		Scope: scope, OperationID: created.ID, ExpectedLogicalRevision: created.LogicalRevision,
		ExpectedAttempt: created.Attempt, ExpectedOwnerNodeID: created.OwnerNodeID,
		ExpectedOwnerTerm: created.OwnerTerm, ExpectedOwnerEpoch: created.OwnerEpoch,
		State: indexmodel.MaintenanceOperationSucceeded,
	}); !errors.Is(err, ErrPreconditionChanged) {
		t.Fatalf("old attempt completion error = %v", err)
	}
	completed, _, err := module.TransitionMaintenanceOperation(context.Background(), TransitionMaintenanceOperationInput{
		Scope: scope, OperationID: retried.ID, ExpectedLogicalRevision: retried.LogicalRevision,
		ExpectedAttempt: retried.Attempt, ExpectedOwnerNodeID: retried.OwnerNodeID,
		ExpectedOwnerTerm: retried.OwnerTerm, ExpectedOwnerEpoch: retried.OwnerEpoch,
		State: indexmodel.MaintenanceOperationSucceeded,
	})
	if err != nil {
		t.Fatal(err)
	}
	listed, _, err := module.ListMaintenanceOperations(context.Background(), scope, 0)
	if err != nil || len(listed) != 1 || listed[0].State != completed.State || listed[0].Attempt != 2 {
		t.Fatalf("listed maintenance operations = %+v err=%v", listed, err)
	}
}
