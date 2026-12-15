package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
)

type fakeAuthority struct {
	mu       sync.Mutex
	current  schemamodel.DomainSchema
	revision uint64
	history  map[uint64]schemamodel.DomainSchema
	batches  []graphstorage.ChangeBatchInput
}

func newFakeAuthority(domainID uuid.UUID) *fakeAuthority {
	schema := (schemamodel.DomainSchema{ID: uuid.New(), DomainID: domainID, Name: "test", Version: "schema-v1", Mode: schemamodel.SchemaModeStrict, Catalog: schemamodel.DomainCatalog{Revision: 1}}).Normalize()
	copy, _ := cloneSchema(schema)
	return &fakeAuthority{current: schema, revision: 1, history: map[uint64]schemamodel.DomainSchema{1: copy}}
}
func (a *fakeAuthority) ReadDomainSchemaTransaction(_ context.Context, _ string, id uuid.UUID) (schemamodel.DomainSchema, uint64, uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.current.DomainID != id {
		return schemamodel.DomainSchema{}, 0, 0, ErrNotFound
	}
	copy, _ := cloneSchema(a.current)
	return copy, a.revision, a.current.Catalog.Revision, nil
}
func (a *fakeAuthority) ReadDomainSchemaAtTransaction(_ context.Context, _ string, id uuid.UUID, revision uint64) (schemamodel.DomainSchema, uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	value, ok := a.history[revision]
	if !ok || value.DomainID != id {
		return schemamodel.DomainSchema{}, 0, ErrNotFound
	}
	copy, _ := cloneSchema(value)
	return copy, value.Catalog.Revision, nil
}
func (a *fakeAuthority) CommitDomainSchemaTransaction(_ context.Context, _ string, value schemamodel.DomainSchema, _ bool, expected uint64, catalog *uint64, _ string) (uint64, error) {
	return a.commit(value, expected, catalog, graphstorage.ChangeBatchInput{})
}
func (a *fakeAuthority) CommitDomainSchemaTransactionWithChangeBatch(_ context.Context, _ string, value schemamodel.DomainSchema, _ bool, expected uint64, catalog *uint64, _ string, kind string, payload []byte) (uint64, error) {
	return a.commit(value, expected, catalog, graphstorage.ChangeBatchInput{Kind: kind, Payload: append([]byte(nil), payload...)})
}
func (a *fakeAuthority) commit(value schemamodel.DomainSchema, expected uint64, catalog *uint64, batch graphstorage.ChangeBatchInput) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if expected != a.revision || catalog == nil || *catalog != a.current.Catalog.Revision {
		return 0, ErrPreconditionChanged
	}
	if err := schemamodel.Validate(value); err != nil {
		return 0, err
	}
	a.revision++
	copy, _ := cloneSchema(value)
	a.current = copy
	a.history[a.revision] = copy
	a.batches = append(a.batches, batch)
	return a.revision, nil
}

type indexContracts struct {
	dependency catalogmodel.ResolvedDependency
}

func (f indexContracts) ResolveVectorContract(context.Context, indexservice.Scope, []string, string) (indexservice.VectorContract, error) {
	return indexservice.VectorContract{}, errors.New("unused")
}
func (f indexContracts) ResolveLexicalContract(context.Context, indexservice.Scope, []indexmodel.LexicalDocumentProjection) (indexservice.LexicalContract, error) {
	return indexservice.LexicalContract{Dependencies: []catalogmodel.ResolvedDependency{f.dependency}}, nil
}

type populations struct{ fingerprint string }

func (p populations) ClassifyDomainPopulation(context.Context, indexservice.Scope) (indexservice.PopulationClassification, error) {
	return indexservice.PopulationClassification{Class: indexmodel.SecurityPopulationHomogeneous, MembershipPolicyFingerprint: p.fingerprint, AuthorizationRevision: "auth-1"}, nil
}

type readiness struct{}

func (readiness) ReadyForActivation(context.Context, indexservice.Scope, indexmodel.Version) (bool, error) {
	return true, nil
}

type fixedClock struct{ now time.Time }

func (f fixedClock) Now() time.Time { return f.now }

func provisionLexicalIndex(t *testing.T, authority *fakeAuthority, scope Scope) (indexmodel.Index, indexmodel.Version) {
	t.Helper()
	fingerprint, _ := indexmodel.RequestDigest("dependency")
	policy, _ := indexmodel.RequestDigest("policy")
	indexes, err := indexservice.New(authority, indexContracts{dependency: catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "schema_field", ResourceID: uuid.NewString(), VersionID: uuid.NewString(), SpaceID: scope.SpaceID, DomainID: scope.DomainID}, StructuralFingerprint: fingerprint, DependencyKind: "LEXICAL_SOURCE"}}, populations{fingerprint: policy}, readiness{}, fixedClock{time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	index, _, err := indexes.CreateIndex(context.Background(), indexservice.CreateIndexInput{Scope: indexservice.Scope(scope), PrincipalID: "principal", Key: "lexical", DisplayName: "Lexical", Kind: indexmodel.KindLexical, IdempotencyKey: "index-create"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := indexes.CreateVersion(context.Background(), indexservice.CreateVersionInput{Scope: indexservice.Scope(scope), PrincipalID: "principal", IndexID: index.ID, IndexETag: index.ETag, IdempotencyKey: "index-version", Membership: indexmodel.MembershipDefinition{LexicalProjections: []indexmodel.LexicalDocumentProjection{{ProjectionID: uuid.NewString(), EntityKind: "node", Fields: []indexmodel.LexicalFieldConfiguration{{LexicalFieldID: uuid.NewString(), SourceFieldID: uuid.NewString(), IndexAnalyzerVersionID: uuid.NewString(), SearchAnalyzerVersionID: uuid.NewString()}}}}}, Partitioning: indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle, MissingValuePolicy: indexmodel.MissingPartitionValueReject}, LexicalConfiguration: &indexmodel.LexicalConfiguration{DefaultRanking: indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25}}})
	if err != nil {
		t.Fatal(err)
	}
	activated, err := indexes.ActivateVersion(context.Background(), indexservice.MutateVersionInput{Scope: indexservice.Scope(scope), PrincipalID: "principal", VersionID: result.Version.ID, ETag: result.Version.ETag, IdempotencyKey: "index-activate"})
	if err != nil {
		t.Fatal(err)
	}
	return activated.Index, activated.Version
}

func profileVersion(index indexmodel.Index, version indexmodel.Version) profilemodel.Version {
	return profilemodel.Version{Parameters: []profilemodel.ParameterDefinition{{Name: "query", ValueType: "STRING", Required: true}}, RetrievalPaths: []profilemodel.RetrievalPath{{ID: "lexical", Stage: profilemodel.PathStageDiscovery, FailurePolicy: profilemodel.PathFailureRequired, Lexical: &profilemodel.LexicalPath{IndexID: index.ID, IndexVersionID: version.ID, QueryParameter: "query", Ranking: indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25}, CandidateLimit: 100}}}, Projection: profilemodel.Projection{Target: profilemodel.ProjectionMatchedEntity, Deduplicate: true}, Fusion: profilemodel.Fusion{Algorithm: profilemodel.FusionWeightedReciprocalRank, ReciprocalRankConstant: 60, Inputs: []profilemodel.FusionInput{{PathID: "lexical", Weight: 1}}, ResultLimit: 20}, Policy: retrievalmodel.RetrievalPolicy{Freshness: retrievalmodel.FreshnessCurrentOnly, Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact, PartialResults: retrievalmodel.PartialResultsDisallow}}
}

func TestProfileLifecycleValidationAndStaleActivation(t *testing.T) {
	ctx := context.Background()
	domainID := uuid.New()
	scope := Scope{SpaceID: "space-a", DomainID: domainID.String()}
	authority := newFakeAuthority(domainID)
	index, indexVersion := provisionLexicalIndex(t, authority, scope)
	module, err := New(authority, nil, fixedClock{time.Date(2027, 2, 3, 4, 5, 6, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	root, _, err := module.CreateProfile(ctx, CreateProfileInput{Scope: scope, PrincipalID: "principal", Key: "knowledge", DisplayName: "Knowledge", IdempotencyKey: "profile-create"})
	if err != nil {
		t.Fatal(err)
	}
	version, _, err := module.CreateVersion(ctx, CreateVersionRequest{Scope: scope, PrincipalID: "principal", ProfileID: root.ID, Version: profileVersion(index, indexVersion), ProfileETag: root.ETag, IdempotencyKey: "profile-version-1"})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := module.ValidateVersion(ctx, scope, version.ID, version.ETag)
	if err != nil || !plan.Valid {
		t.Fatalf("ValidateVersion() plan=%+v err=%v", plan, err)
	}
	activated, err := module.ActivateVersion(ctx, MutateVersionInput{Scope: scope, PrincipalID: "principal", VersionID: version.ID, ETag: version.ETag, ValidationPlanID: plan.ID, ValidationDigest: plan.Digest, IdempotencyKey: "profile-activate-1"})
	if err != nil {
		t.Fatal(err)
	}
	if activated.Profile.ActiveVersionID != version.ID || activated.Version.Lifecycle != profilemodel.VersionLifecycleActive {
		t.Fatalf("activation=%+v", activated)
	}

	deprecated, _, err := module.DeprecateVersion(ctx, MutateVersionInput{Scope: scope, PrincipalID: "principal", VersionID: version.ID, ETag: activated.Version.ETag, IdempotencyKey: "profile-deprecate-1"})
	if err != nil {
		t.Fatal(err)
	}
	stalePlan, err := module.ValidateVersion(ctx, scope, deprecated.ID, deprecated.ETag)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := module.CreateProfile(ctx, CreateProfileInput{Scope: scope, PrincipalID: "principal", Key: "other", DisplayName: "Other", IdempotencyKey: "profile-create-other"}); err != nil {
		t.Fatal(err)
	}
	if _, err := module.ReactivateVersion(ctx, MutateVersionInput{Scope: scope, PrincipalID: "principal", VersionID: deprecated.ID, ETag: deprecated.ETag, ValidationPlanID: stalePlan.ID, ValidationDigest: stalePlan.Digest, IdempotencyKey: "profile-reactivate-stale"}); !errors.Is(err, ErrValidationStale) {
		t.Fatalf("stale activation error=%v", err)
	}
}

func TestProfileDependencyChangeInvalidatesValidation(t *testing.T) {
	ctx := context.Background()
	domainID := uuid.New()
	scope := Scope{SpaceID: "space-a", DomainID: domainID.String()}
	authority := newFakeAuthority(domainID)
	index, indexVersion := provisionLexicalIndex(t, authority, scope)
	module, err := New(authority, nil, fixedClock{time.Date(2027, 2, 3, 4, 5, 6, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	root, _, err := module.CreateProfile(ctx, CreateProfileInput{Scope: scope, PrincipalID: "principal", Key: "knowledge", DisplayName: "Knowledge", IdempotencyKey: "profile-create"})
	if err != nil {
		t.Fatal(err)
	}
	version, _, err := module.CreateVersion(ctx, CreateVersionRequest{Scope: scope, PrincipalID: "principal", ProfileID: root.ID, Version: profileVersion(index, indexVersion), ProfileETag: root.ETag, IdempotencyKey: "profile-version"})
	if err != nil {
		t.Fatal(err)
	}
	changed, _ := indexmodel.RequestDigest("changed-dependency")
	authority.mu.Lock()
	stored := authority.current.Catalog.IndexVersions[indexVersion.ID]
	stored.StructuralFingerprint = changed
	authority.current.Catalog.IndexVersions[indexVersion.ID] = stored
	authority.mu.Unlock()
	plan, err := module.ValidateVersion(ctx, scope, version.ID, version.ETag)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Valid || len(plan.Diagnostics) == 0 || plan.Diagnostics[0].Code != "DEPENDENCY_CHANGED" {
		t.Fatalf("dependency-changed plan=%+v", plan)
	}
}

func TestProfileIdempotencyAndJournalEvidence(t *testing.T) {
	ctx := context.Background()
	domainID := uuid.New()
	scope := Scope{SpaceID: "space-a", DomainID: domainID.String()}
	authority := newFakeAuthority(domainID)
	module, _ := New(authority, nil, fixedClock{time.Now().UTC()})
	input := CreateProfileInput{Scope: scope, PrincipalID: "principal", Key: "one", DisplayName: "One", IdempotencyKey: "same"}
	first, revision, err := module.CreateProfile(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	second, replayRevision, err := module.CreateProfile(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if first.ID != second.ID || revision != replayRevision {
		t.Fatalf("replay=%+v/%d %+v/%d", first, revision, second, replayRevision)
	}
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if len(authority.batches) != 1 || authority.batches[0].Kind != graphstorage.ChangeBatchKindSearchProfileCatalog {
		t.Fatalf("batches=%+v", authority.batches)
	}
}
