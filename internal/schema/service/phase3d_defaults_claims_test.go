package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	inference "github.com/myceldb/mycel/internal/inference/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	"github.com/myceldb/mycel/internal/schema/storage"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeEmbeddingTypeAuthority struct {
	item catalogmodel.EmbeddingType
}

func (f *fakeEmbeddingTypeAuthority) GetEmbeddingType(_ context.Context, id catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error) {
	if id != f.item.ID {
		return catalogmodel.EmbeddingType{}, status.Error(codes.NotFound, "embedding type not found")
	}
	return f.item, nil
}

type fakeInferenceDefaultAuthority struct {
	profiles map[string]inference.InferenceProfileVersion
	budgets  map[string]inference.InferenceBudgetPolicyVersion
}

func (f *fakeInferenceDefaultAuthority) GetInferenceProfileVersion(_ context.Context, _ inference.ResourceScope, id string) (inference.InferenceProfileVersion, error) {
	item, ok := f.profiles[id]
	if !ok {
		return inference.InferenceProfileVersion{}, status.Error(codes.NotFound, "profile not found")
	}
	return item, nil
}

func (f *fakeInferenceDefaultAuthority) GetInferenceBudgetPolicyVersion(_ context.Context, _ inference.ResourceScope, id string) (inference.InferenceBudgetPolicyVersion, error) {
	item, ok := f.budgets[id]
	if !ok {
		return inference.InferenceBudgetPolicyVersion{}, status.Error(codes.NotFound, "budget not found")
	}
	return item, nil
}

type fakeSchemaClaimAuthority struct {
	typeFingerprint string
	onReserve       func()
	reserved        []catalogmodel.UsageClaim
	bound           []catalogmodel.UsageClaimID
	released        []catalogmodel.UsageClaimID
	bindErr         error
	reserveErr      error
}

func (f *fakeSchemaClaimAuthority) ReserveSchemaUsageClaim(_ context.Context, input SchemaUsageClaimInput) (catalogmodel.UsageClaim, error) {
	claimID := input.ID
	if claimID == "" {
		claimID = catalogmodel.UsageClaimID(uuid.NewSHA1(schemaBackfillNamespace, []byte(input.OperationIdentity)).String())
	}
	claim := catalogmodel.UsageClaim{ID: claimID, EmbeddingTypeID: input.EmbeddingTypeID, EmbeddingTypeFingerprint: f.typeFingerprint, OwnerPartitionID: input.OwnerPartitionID, Root: input.Root, RootClass: input.RootClass, State: catalogmodel.ClaimReserved, OperationIdentity: input.OperationIdentity, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()}
	f.reserved = append(f.reserved, claim)
	if f.onReserve != nil {
		callback := f.onReserve
		f.onReserve = nil
		callback()
	}
	if f.reserveErr != nil {
		return catalogmodel.UsageClaim{}, f.reserveErr
	}
	return claim, nil
}

func (f *fakeSchemaClaimAuthority) BindSchemaUsageClaim(_ context.Context, id catalogmodel.UsageClaimID, _ string) (catalogmodel.UsageClaim, error) {
	f.bound = append(f.bound, id)
	if f.bindErr != nil {
		return catalogmodel.UsageClaim{}, f.bindErr
	}
	return catalogmodel.UsageClaim{ID: id, State: catalogmodel.ClaimBound}, nil
}

func (f *fakeSchemaClaimAuthority) ReleaseSchemaUsageClaim(_ context.Context, id catalogmodel.UsageClaimID, _ string) (catalogmodel.UsageClaim, error) {
	f.released = append(f.released, id)
	return catalogmodel.UsageClaim{ID: id, State: catalogmodel.ClaimReleased}, nil
}

func TestDirectSchemaPutRejectsManagedPlanningDirectives(t *testing.T) {
	ctx := context.Background()
	manager := NewManager(storage.NewMemoryStore())
	domainID := graphmodel.DomainID(uuid.New())
	source := "schema \"documents\" version \"v1\" mode permissive domain " + domainID.String() + "\nnode Document {\n  summary?: string promote properties.summary backfill\n}"
	if err := manager.PutDomainSchemaGWL(ctx, domainID, source); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("PutDomainSchemaGWL() error=%v, want FAILED_PRECONDITION", err)
	}
}

func TestSchemaPlanResolvesDefaultsCreatesClaimedDefinitionAndDurableBackfills(t *testing.T) {
	ctx := context.Background()
	manager, graphs, domain := newAuthoritativeSchemaManager(t)
	typeID := uuid.NewString()
	managedProfileID := uuid.NewString()
	queryProfileID := uuid.NewString()
	budgetID := uuid.NewString()
	analyzerID := analyzercatalog.ID(uuid.NewString())
	analyzerVersionID := analyzercatalog.VersionID(uuid.NewString())
	fingerprint := "type-fingerprint"
	manager.SetEmbeddingTypeAuthority(&fakeEmbeddingTypeAuthority{item: catalogmodel.EmbeddingType{ID: catalogmodel.EmbeddingTypeID(typeID), StructuralFingerprint: fingerprint, Lifecycle: catalogmodel.LifecycleActive}})
	manager.SetInferenceDefaultAuthority(&fakeInferenceDefaultAuthority{
		profiles: map[string]inference.InferenceProfileVersion{
			managedProfileID: {ID: managedProfileID, ProfileID: uuid.NewString(), Scope: inference.ResourceScope{SpaceID: domain.SpaceID.String(), DomainID: domain.ID.String()}, UsageModes: []inference.WorkloadMode{inference.WorkloadManagedGeneration}, EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: fingerprint, StructuralFingerprint: "managed-profile-fingerprint", Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady},
			queryProfileID:   {ID: queryProfileID, ProfileID: uuid.NewString(), Scope: inference.ResourceScope{SpaceID: domain.SpaceID.String(), DomainID: domain.ID.String()}, UsageModes: []inference.WorkloadMode{inference.WorkloadRetrieval}, EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: fingerprint, StructuralFingerprint: "query-profile-fingerprint", Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady},
		},
		budgets: map[string]inference.InferenceBudgetPolicyVersion{
			budgetID: {ID: budgetID, PolicyID: uuid.NewString(), Scope: inference.ResourceScope{SpaceID: domain.SpaceID.String(), DomainID: domain.ID.String()}, StructuralFingerprint: "budget-fingerprint", Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady},
		},
	})
	claims := &fakeSchemaClaimAuthority{typeFingerprint: fingerprint}
	manager.SetSchemaClaimAuthority(claims)
	initial := schemamodel.DomainSchema{DomainID: domain.ID, Name: "documents", Mode: schemamodel.SchemaModePermissive, Catalog: schemamodel.DomainCatalog{AnalyzerVersions: map[analyzercatalog.VersionID]analyzercatalog.Version{analyzerVersionID: {ID: analyzerVersionID, AnalyzerID: analyzerID, SpaceID: domain.SpaceID.String(), DomainID: domain.ID.String(), StructuralFingerprint: "analyzer-fingerprint", Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady}}}, NodeTypes: []schemamodel.NodeType{{Name: "Document", Labels: []string{"Document"}, Properties: []schemamodel.FieldSpec{{Name: "body", Type: schemamodel.FieldTypeString}}}}}
	if err := manager.PutDomainSchema(ctx, initial); err != nil {
		t.Fatal(err)
	}
	source := "schema \"documents\" version \"v2\" mode permissive domain " + domain.ID.String() + "\n" +
		"default embedding_type " + typeID + "\n" +
		"default analyzer_version " + string(analyzerVersionID) + "\n" +
		"default managed_profile_version " + managedProfileID + "\n" +
		"default query_profile_version " + queryProfileID + "\n" +
		"default budget_version " + budgetID + "\n" +
		"node Document {\n" +
		"  body: string embedding discovery generation managed embedding_backfill\n" +
		"  summary?: string promote properties.summary backfill\n" +
		"}\n" +
		"index body_idx on node Document field properties.body"
	base := uint64(1)
	plan, err := manager.PlanSchema(ctx, domain.ID, source, &base)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Applicable || len(plan.ResolvedDefaults) != 5 || len(plan.DefinitionIntents) != 1 {
		t.Fatalf("plan applicable=%v defaults=%d intents=%d diagnostics=%+v", plan.Applicable, len(plan.ResolvedDefaults), len(plan.DefinitionIntents), plan.DependencyDiagnostics)
	}
	if !hasSchemaAction(plan.Actions, SchemaActionUpdate) || !hasSchemaAction(plan.Actions, SchemaActionPromoteDynamicField) || countSchemaActions(plan.Actions, SchemaActionBackfill) != 2 {
		t.Fatalf("schema actions=%+v", plan.Actions)
	}
	result, err := manager.ApplySchemaPlan(ctx, domain.ID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "apply-defaults-and-definitions")
	if err != nil {
		t.Fatal(err)
	}
	if result.Revision != 2 || len(claims.reserved) != 1 || len(claims.bound) != 1 || len(claims.released) != 0 {
		t.Fatalf("result=%+v reserved=%d bound=%d released=%d", result, len(claims.reserved), len(claims.bound), len(claims.released))
	}
	stored, domainRevision, schemaRevision, err := graphs.ReadDomainSchemaTransaction(ctx, domain.SpaceID.String(), domain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if domainRevision != 2 || schemaRevision != 2 || len(stored.Catalog.EmbeddingDefinitions) != 1 || len(stored.Catalog.EmbeddingDefinitionVersions) != 1 || len(stored.Catalog.BackfillActions) != 2 {
		t.Fatalf("authority domain=%d schema=%d catalog=%+v", domainRevision, schemaRevision, stored.Catalog)
	}
	for _, version := range stored.Catalog.EmbeddingDefinitionVersions {
		if version.EmbeddingTypeID != typeID || version.EmbeddingTypeFingerprint != fingerprint || version.ClaimBindingState != catalogmodel.LocalClaimBound || version.ManagedGenerationProfileVersionID != managedProfileID || version.QueryInferenceProfileVersionID != queryProfileID || version.BudgetPolicyVersionID != budgetID {
			t.Fatalf("definition version=%+v", version)
		}
	}
	backfillKinds := map[schemamodel.SchemaBackfillKind]int{}
	for _, action := range stored.Catalog.BackfillActions {
		if action.State != schemamodel.SchemaBackfillPending || action.CreateRevision != 2 {
			t.Fatalf("backfill=%+v", action)
		}
		backfillKinds[action.Kind]++
	}
	if backfillKinds[schemamodel.SchemaBackfillDynamicField] != 1 || backfillKinds[schemamodel.SchemaBackfillEmbedding] != 1 {
		t.Fatalf("backfill kinds=%v", backfillKinds)
	}
	bodyField := stored.NodeTypes[0].Properties[0]
	fieldKey := schemaDependencyIdentityKey(catalogmodel.ResourceIdentity{ResourceType: "schema_field", ResourceID: stored.NodeTypes[0].ID.String(), VersionID: bodyField.ID.String(), DomainID: domain.ID.String()})
	analyzerKey := schemaDependencyIdentityKey(catalogmodel.ResourceIdentity{ResourceType: "analyzer_version", VersionID: string(analyzerVersionID), DomainID: domain.ID.String()})
	if len(stored.Catalog.AffectedIndexes[fieldKey]) != 1 || len(stored.Catalog.AffectedIndexes[analyzerKey]) != 1 {
		t.Fatalf("affected indexes=%+v", stored.Catalog.AffectedIndexes)
	}
	pending, err := manager.ListSchemaBackfillActions(ctx, DomainCatalogScope{SpaceID: domain.SpaceID.String(), DomainID: domain.ID}, schemamodel.SchemaBackfillPending)
	if err != nil || len(pending) != 2 {
		t.Fatalf("pending backfills=%+v err=%v", pending, err)
	}
	selected := pending[0]
	running, err := manager.UpdateSchemaBackfillAction(ctx, UpdateSchemaBackfillInput{Scope: DomainCatalogScope{SpaceID: domain.SpaceID.String(), DomainID: domain.ID}, ID: selected.ID, ExpectedState: schemamodel.SchemaBackfillPending, TargetState: schemamodel.SchemaBackfillRunning, Checkpoint: "start", IdempotencyKey: "start-backfill"})
	if err != nil || running.State != schemamodel.SchemaBackfillRunning || running.AttemptCount != 1 || running.UpdateRevision != 3 {
		t.Fatalf("running backfill=%+v err=%v", running, err)
	}
	progress, err := manager.UpdateSchemaBackfillAction(ctx, UpdateSchemaBackfillInput{Scope: DomainCatalogScope{SpaceID: domain.SpaceID.String(), DomainID: domain.ID}, ID: selected.ID, ExpectedState: schemamodel.SchemaBackfillRunning, TargetState: schemamodel.SchemaBackfillRunning, Checkpoint: "cursor-100", ProcessedCount: 100, FailedCount: 2, IdempotencyKey: "progress-backfill-100"})
	if err != nil || progress.Checkpoint != "cursor-100" || progress.ProcessedCount != 100 || progress.FailedCount != 2 || progress.UpdateRevision != 4 {
		t.Fatalf("progress backfill=%+v err=%v", progress, err)
	}
	replayedProgress, err := manager.UpdateSchemaBackfillAction(ctx, UpdateSchemaBackfillInput{Scope: DomainCatalogScope{SpaceID: domain.SpaceID.String(), DomainID: domain.ID}, ID: selected.ID, ExpectedState: schemamodel.SchemaBackfillRunning, TargetState: schemamodel.SchemaBackfillRunning, Checkpoint: "cursor-100", ProcessedCount: 100, FailedCount: 2, IdempotencyKey: "progress-backfill-100"})
	if err != nil || replayedProgress.UpdateRevision != progress.UpdateRevision {
		t.Fatalf("replayed progress=%+v err=%v", replayedProgress, err)
	}
	restarted := NewManager(storage.NewMemoryStore())
	restarted.SetDomainSpaceResolver(fixedDomainSpaceResolver{domain: domain})
	restarted.SetDomainTransactionAuthority(graphs)
	runningAfterRestart, err := restarted.ListSchemaBackfillActions(ctx, DomainCatalogScope{SpaceID: domain.SpaceID.String(), DomainID: domain.ID}, schemamodel.SchemaBackfillRunning)
	if err != nil || len(runningAfterRestart) != 1 || runningAfterRestart[0].Checkpoint != "cursor-100" {
		t.Fatalf("running after restart=%+v err=%v", runningAfterRestart, err)
	}
}

func TestSchemaApplyPersistsAbandonedEvidenceAfterLostReserveResponse(t *testing.T) {
	ctx := context.Background()
	manager, graphs, domain := newAuthoritativeSchemaManager(t)
	typeID := uuid.NewString()
	fingerprint := "ambiguous-reserve-fingerprint"
	manager.SetEmbeddingTypeAuthority(&fakeEmbeddingTypeAuthority{item: catalogmodel.EmbeddingType{ID: catalogmodel.EmbeddingTypeID(typeID), StructuralFingerprint: fingerprint, Lifecycle: catalogmodel.LifecycleActive}})
	claims := &fakeSchemaClaimAuthority{typeFingerprint: fingerprint, reserveErr: status.Error(codes.Unavailable, "lost reserve response")}
	manager.SetSchemaClaimAuthority(claims)
	if err := manager.PutDomainSchemaGWL(ctx, domain.ID, schemaSource(domain.ID, "  body: string")); err != nil {
		t.Fatal(err)
	}
	source := "schema \"documents\" version \"v2\" mode permissive domain " + domain.ID.String() + "\n" +
		"default embedding_type " + typeID + "\n" +
		"node Document {\n  body: string embedding discovery generation external\n}"
	base := uint64(1)
	plan, err := manager.PlanSchema(ctx, domain.ID, source, &base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ApplySchemaPlan(ctx, domain.ID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "lost-reserve"); status.Code(err) != codes.Unavailable {
		t.Fatalf("ApplySchemaPlan() error=%v, want UNAVAILABLE", err)
	}
	if len(claims.reserved) != 1 || len(claims.bound) != 0 || len(claims.released) != 1 {
		t.Fatalf("reserved=%d bound=%d released=%d", len(claims.reserved), len(claims.bound), len(claims.released))
	}
	stored, domainRevision, schemaRevision, err := graphs.ReadDomainSchemaTransaction(ctx, domain.SpaceID.String(), domain.ID)
	if err != nil {
		t.Fatal(err)
	}
	claimID := string(claims.reserved[0].ID)
	if domainRevision != 2 || schemaRevision != 2 || stored.Catalog.ClaimTombstones[claimID].State != catalogmodel.LocalClaimAbandoned || len(stored.Catalog.EmbeddingDefinitionVersions) != 0 {
		t.Fatalf("authority domain=%d schema=%d catalog=%+v", domainRevision, schemaRevision, stored.Catalog)
	}
}

func TestSchemaApplyRejectsStaleResolvedDefaultFingerprintBeforeClaimReservation(t *testing.T) {
	ctx := context.Background()
	manager, _, domain := newAuthoritativeSchemaManager(t)
	typeID := uuid.NewString()
	types := &fakeEmbeddingTypeAuthority{item: catalogmodel.EmbeddingType{ID: catalogmodel.EmbeddingTypeID(typeID), StructuralFingerprint: "planned-fingerprint", Lifecycle: catalogmodel.LifecycleActive}}
	claims := &fakeSchemaClaimAuthority{typeFingerprint: "changed-fingerprint"}
	manager.SetEmbeddingTypeAuthority(types)
	manager.SetSchemaClaimAuthority(claims)
	if err := manager.PutDomainSchemaGWL(ctx, domain.ID, schemaSource(domain.ID, "  body: string")); err != nil {
		t.Fatal(err)
	}
	source := "schema \"documents\" version \"v2\" mode permissive domain " + domain.ID.String() + "\n" +
		"default embedding_type " + typeID + "\n" +
		"node Document {\n  body: string embedding discovery generation external\n}"
	base := uint64(1)
	plan, err := manager.PlanSchema(ctx, domain.ID, source, &base)
	if err != nil {
		t.Fatal(err)
	}
	types.item.StructuralFingerprint = "changed-fingerprint"
	if _, err := manager.ApplySchemaPlan(ctx, domain.ID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "stale-default"); status.Code(err) != codes.Aborted {
		t.Fatalf("ApplySchemaPlan() error=%v, want ABORTED", err)
	}
	if len(claims.reserved) != 0 {
		t.Fatalf("reserved claims=%d, want 0", len(claims.reserved))
	}
}

func TestSchemaApplyRetainsReservedClaimAfterLostBindAcknowledgement(t *testing.T) {
	ctx := context.Background()
	manager, graphs, domain := newAuthoritativeSchemaManager(t)
	typeID := uuid.NewString()
	fingerprint := "ambiguous-type-fingerprint"
	manager.SetEmbeddingTypeAuthority(&fakeEmbeddingTypeAuthority{item: catalogmodel.EmbeddingType{ID: catalogmodel.EmbeddingTypeID(typeID), StructuralFingerprint: fingerprint, Lifecycle: catalogmodel.LifecycleActive}})
	claims := &fakeSchemaClaimAuthority{typeFingerprint: fingerprint, bindErr: status.Error(codes.Unavailable, "lost bind acknowledgement")}
	manager.SetSchemaClaimAuthority(claims)
	if err := manager.PutDomainSchemaGWL(ctx, domain.ID, schemaSource(domain.ID, "  body: string")); err != nil {
		t.Fatal(err)
	}
	source := "schema \"documents\" version \"v2\" mode permissive domain " + domain.ID.String() + "\n" +
		"default embedding_type " + typeID + "\n" +
		"node Document {\n  body: string embedding discovery generation external\n}"
	base := uint64(1)
	plan, err := manager.PlanSchema(ctx, domain.ID, source, &base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ApplySchemaPlan(ctx, domain.ID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "ambiguous-bind"); status.Code(err) != codes.Unavailable {
		t.Fatalf("ApplySchemaPlan() error=%v, want UNAVAILABLE", err)
	}
	if len(claims.reserved) != 1 || len(claims.bound) != 1 || len(claims.released) != 0 {
		t.Fatalf("reserved=%d bound_attempts=%d released=%d", len(claims.reserved), len(claims.bound), len(claims.released))
	}
	claims.bindErr = nil
	replayed, err := manager.ApplySchemaPlan(ctx, domain.ID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "ambiguous-bind")
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Revision != 2 || len(claims.reserved) != 1 || len(claims.released) != 0 {
		t.Fatalf("replay=%+v reserved=%d released=%d", replayed, len(claims.reserved), len(claims.released))
	}
	stored, domainRevision, schemaRevision, err := graphs.ReadDomainSchemaTransaction(ctx, domain.SpaceID.String(), domain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if domainRevision != 2 || schemaRevision != 2 || len(stored.Catalog.EmbeddingDefinitionVersions) != 1 {
		t.Fatalf("authority domain=%d schema=%d catalog=%+v", domainRevision, schemaRevision, stored.Catalog)
	}
}

func TestSchemaApplyPersistsAbandonedClaimBeforeReleaseOnStaleCommit(t *testing.T) {
	ctx := context.Background()
	manager, graphs, domain := newAuthoritativeSchemaManager(t)
	typeID := uuid.NewString()
	fingerprint := "stale-type-fingerprint"
	manager.SetEmbeddingTypeAuthority(&fakeEmbeddingTypeAuthority{item: catalogmodel.EmbeddingType{ID: catalogmodel.EmbeddingTypeID(typeID), StructuralFingerprint: fingerprint, Lifecycle: catalogmodel.LifecycleActive}})
	if err := manager.PutDomainSchemaGWL(ctx, domain.ID, schemaSource(domain.ID, "  body: string")); err != nil {
		t.Fatal(err)
	}
	claims := &fakeSchemaClaimAuthority{typeFingerprint: fingerprint}
	manager.SetSchemaClaimAuthority(claims)
	source := "schema \"documents\" version \"v2\" mode permissive domain " + domain.ID.String() + "\n" +
		"default embedding_type " + typeID + "\n" +
		"node Document {\n  body: string embedding discovery generation external\n}"
	base := uint64(1)
	plan, err := manager.PlanSchema(ctx, domain.ID, source, &base)
	if err != nil {
		t.Fatal(err)
	}
	claims.onReserve = func() {
		tx := authoritativeGraphTx(domain, 1)
		if _, createErr := graphs.CreateNode(ctx, tx, graphmodel.NodeInput{Labels: []string{"Document"}, Properties: map[string]any{"body": "concurrent"}}); createErr != nil {
			t.Fatalf("concurrent create: %v", createErr)
		}
		if _, commitErr := graphs.CommitTransactionGraph(ctx, tx); commitErr != nil {
			t.Fatalf("concurrent commit: %v", commitErr)
		}
	}
	_, err = manager.ApplySchemaPlan(ctx, domain.ID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "stale-after-reserve")
	if status.Code(err) != codes.Aborted {
		t.Fatalf("ApplySchemaPlan() error=%v, want ABORTED", err)
	}
	if len(claims.reserved) != 1 || len(claims.bound) != 0 || len(claims.released) != 1 {
		t.Fatalf("reserved=%d bound=%d released=%d", len(claims.reserved), len(claims.bound), len(claims.released))
	}
	stored, domainRevision, schemaRevision, readErr := graphs.ReadDomainSchemaTransaction(ctx, domain.SpaceID.String(), domain.ID)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if domainRevision != 3 || schemaRevision != 3 || len(stored.Catalog.EmbeddingDefinitionVersions) != 0 {
		t.Fatalf("authority domain=%d schema=%d catalog=%+v", domainRevision, schemaRevision, stored.Catalog)
	}
	claimID := string(claims.reserved[0].ID)
	tombstone, ok := stored.Catalog.ClaimTombstones[claimID]
	if !ok || tombstone.State != catalogmodel.LocalClaimAbandoned {
		t.Fatalf("claim tombstone=%+v ok=%v", tombstone, ok)
	}
	retryBase := uint64(3)
	retryPlan, err := manager.PlanSchema(ctx, domain.ID, source, &retryBase)
	if err != nil {
		t.Fatal(err)
	}
	retryResult, err := manager.ApplySchemaPlan(ctx, domain.ID, retryPlan.ID, retryPlan.StructuralFingerprint, retryPlan.BaseRevision, "retry-after-abandoned")
	if err != nil {
		t.Fatal(err)
	}
	if retryResult.Revision != 4 || len(claims.reserved) != 2 || len(claims.bound) != 1 || len(claims.released) != 1 || claims.reserved[0].ID == claims.reserved[1].ID {
		t.Fatalf("retry=%+v reserved=%+v bound=%d released=%d", retryResult, claims.reserved, len(claims.bound), len(claims.released))
	}
	retried, retriedDomainRevision, retriedSchemaRevision, err := graphs.ReadDomainSchemaTransaction(ctx, domain.SpaceID.String(), domain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if retriedDomainRevision != 4 || retriedSchemaRevision != 4 || len(retried.Catalog.EmbeddingDefinitionVersions) != 1 || retried.Catalog.ClaimTombstones[claimID].State != catalogmodel.LocalClaimAbandoned {
		t.Fatalf("retried authority domain=%d schema=%d catalog=%+v", retriedDomainRevision, retriedSchemaRevision, retried.Catalog)
	}
}

func hasSchemaAction(actions []SchemaPlanAction, kind SchemaPlanActionKind) bool {
	return countSchemaActions(actions, kind) > 0
}

func countSchemaActions(actions []SchemaPlanAction, kind SchemaPlanActionKind) int {
	count := 0
	for _, action := range actions {
		if action.Kind == kind {
			count++
		}
	}
	return count
}
