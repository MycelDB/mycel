package admin

import (
	"context"
	"testing"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graph "github.com/myceldb/mycel/internal/graph/model"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	"github.com/myceldb/mycel/internal/schema/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newDomainCatalogAPI(t *testing.T) (*AdminInferenceService, *catalogservice.Module, *schemaservice.SchemaManager, *commonv1.ResourceScope) {
	t.Helper()
	ctx := context.Background()
	global := catalogservice.NewModule()
	if result := global.Init(ctx, runtimetest.New(t.TempDir(), nil)); !result.OK {
		t.Fatalf("catalog init: %#v", result)
	}
	domain := schemaservice.NewManager(storage.NewMemoryStore())
	scope := &commonv1.ResourceScope{SpaceId: uuid.NewString(), DomainId: uuid.NewString()}
	service := NewAdminInferenceService(nil, nil, fakeAuthorizer{allowed: true}).WithEmbeddingTypeCatalog(global).WithDomainCatalog(domain)
	return service, global, domain, scope
}

func TestEmbeddingDefinitionAPIBindsAndReleasesGlobalClaim(t *testing.T) {
	ctx := authenticatedContext()
	service, global, _, scope := newDomainCatalogAPI(t)
	typeItem, err := global.CreateEmbeddingType(context.Background(), catalogservice.CreateEmbeddingTypeInput{Key: "definition-type", DisplayName: "Definition type", SpaceID: "fixture/definition/v1", Dimensions: 8, NumericalContract: catalogmodel.NumericalContract{ComponentFormat: catalogmodel.ComponentFloat32, Metric: catalogmodel.MetricCosine, Normalization: catalogmodel.NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true, UnitL2Tolerance: 1e-4}, IdempotencyKey: "definition-type"})
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.CreateEmbeddingDefinition(ctx, &adminv1.CreateEmbeddingDefinitionRequest{Scope: scope, Key: "body", DisplayName: "Body", IdempotencyKey: "definition"})
	if err != nil {
		t.Fatal(err)
	}
	version, err := service.CreateEmbeddingDefinitionVersion(ctx, &adminv1.CreateEmbeddingDefinitionVersionRequest{Scope: scope, EmbeddingDefinitionId: created.GetEmbeddingDefinition().GetEmbeddingDefinitionId(), EmbeddingTypeId: string(typeItem.ID), GenerationMode: adminv1.EmbeddingGenerationMode_EMBEDDING_GENERATION_MODE_EXTERNAL, FieldBindings: []*adminv1.EmbeddingFieldBinding{{OutputName: "text", Source: &adminv1.EmbeddingSourceSelector{ValueKind: adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_DYNAMIC_PATH, DynamicPath: "payload.text", Cardinality: adminv1.EmbeddingSourceCardinality_EMBEDDING_SOURCE_CARDINALITY_SINGLE, Required: true}}}, DefinitionPrecondition: &commonv1.EtagPrecondition{Etag: created.GetEmbeddingDefinition().GetEtag()}, IdempotencyKey: "definition-v1"})
	if err != nil {
		t.Fatal(err)
	}
	claimID := catalogmodel.UsageClaimID(version.GetEmbeddingDefinitionVersion().GetEmbeddingTypeUsageClaimId())
	claim, err := global.GetUsageClaim(context.Background(), claimID)
	if err != nil {
		t.Fatal(err)
	}
	if claim.State != catalogmodel.ClaimBound || claim.EmbeddingTypeFingerprint != typeItem.StructuralFingerprint || claim.OwnerPartitionID != "domain:"+scope.GetDomainId() {
		t.Fatalf("bound global claim = %+v", claim)
	}
	activated, err := service.ActivateEmbeddingDefinitionVersion(ctx, &adminv1.ActivateEmbeddingDefinitionVersionRequest{Scope: scope, EmbeddingDefinitionVersionId: version.GetEmbeddingDefinitionVersion().GetEmbeddingDefinitionVersionId(), Precondition: &commonv1.EtagPrecondition{Etag: version.GetEmbeddingDefinitionVersion().GetEtag()}, IdempotencyKey: "activate"})
	if err != nil {
		t.Fatal(err)
	}
	deprecated, err := service.DeprecateEmbeddingDefinitionVersion(ctx, &adminv1.DeprecateEmbeddingDefinitionVersionRequest{Scope: scope, EmbeddingDefinitionVersionId: version.GetEmbeddingDefinitionVersion().GetEmbeddingDefinitionVersionId(), Precondition: &commonv1.EtagPrecondition{Etag: version.GetEmbeddingDefinitionVersion().GetEtag()}, IdempotencyKey: "deprecate"})
	if err != nil {
		t.Fatal(err)
	}
	retired, err := service.RetireEmbeddingDefinitionVersion(ctx, &adminv1.RetireEmbeddingDefinitionVersionRequest{Scope: scope, EmbeddingDefinitionVersionId: version.GetEmbeddingDefinitionVersion().GetEmbeddingDefinitionVersionId(), Precondition: &commonv1.EtagPrecondition{Etag: deprecated.GetEmbeddingDefinitionVersion().GetEtag()}, IdempotencyKey: "retire"})
	if err != nil {
		t.Fatal(err)
	}
	if retired.GetOperation().GetState() != commonv1.OperationState_OPERATION_STATE_SUCCEEDED || retired.GetOperation().GetLogicalIntentRevision().GetRevision() == 0 {
		t.Fatalf("retire operation = %+v", retired.GetOperation())
	}
	current, err := service.GetEmbeddingDefinition(ctx, &adminv1.GetEmbeddingDefinitionRequest{Scope: scope, EmbeddingDefinitionId: activated.GetEmbeddingDefinition().GetEmbeddingDefinitionId()})
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := service.DeleteEmbeddingDefinition(ctx, &adminv1.DeleteEmbeddingDefinitionRequest{Scope: scope, EmbeddingDefinitionId: current.GetEmbeddingDefinition().GetEmbeddingDefinitionId(), Precondition: &commonv1.EtagPrecondition{Etag: current.GetEmbeddingDefinition().GetEtag()}, IdempotencyKey: "delete"})
	if err != nil {
		t.Fatal(err)
	}
	if deleted.GetOperation().GetState() != commonv1.OperationState_OPERATION_STATE_SUCCEEDED {
		t.Fatalf("delete operation = %+v", deleted.GetOperation())
	}
	claim, err = global.GetUsageClaim(context.Background(), claimID)
	if err != nil {
		t.Fatal(err)
	}
	if claim.State != catalogmodel.ClaimReleased {
		t.Fatalf("claim state = %s, want RELEASED", claim.State)
	}
}

func TestEmbeddingDefinitionRejectedCreatePersistsAbandonedTombstoneBeforeRelease(t *testing.T) {
	ctx := authenticatedContext()
	service, global, domain, scope := newDomainCatalogAPI(t)
	typeItem, err := global.CreateEmbeddingType(context.Background(), catalogservice.CreateEmbeddingTypeInput{Key: "abandoned-type", DisplayName: "Abandoned type", SpaceID: "fixture/abandoned/v1", Dimensions: 4, NumericalContract: catalogmodel.NumericalContract{ComponentFormat: catalogmodel.ComponentFloat32, Metric: catalogmodel.MetricCosine, Normalization: catalogmodel.NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true, UnitL2Tolerance: 1e-4}, IdempotencyKey: "abandoned-type"})
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.CreateEmbeddingDefinition(ctx, &adminv1.CreateEmbeddingDefinitionRequest{Scope: scope, Key: "abandoned", DisplayName: "Abandoned", IdempotencyKey: "abandoned-definition"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.CreateEmbeddingDefinitionVersion(ctx, &adminv1.CreateEmbeddingDefinitionVersionRequest{Scope: scope, EmbeddingDefinitionId: created.GetEmbeddingDefinition().GetEmbeddingDefinitionId(), EmbeddingTypeId: string(typeItem.ID), GenerationMode: adminv1.EmbeddingGenerationMode_EMBEDDING_GENERATION_MODE_EXTERNAL, FieldBindings: []*adminv1.EmbeddingFieldBinding{{OutputName: "text", Source: &adminv1.EmbeddingSourceSelector{ValueKind: adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_DYNAMIC_PATH, DynamicPath: "payload.text", Cardinality: adminv1.EmbeddingSourceCardinality_EMBEDDING_SOURCE_CARDINALITY_SINGLE}}}, DefinitionPrecondition: &commonv1.EtagPrecondition{Etag: []byte("stale")}, IdempotencyKey: "rejected-version"})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("rejected create code = %v, want ABORTED (err=%v)", status.Code(err), err)
	}
	claims, err := global.ListUsageClaims(context.Background(), typeItem.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(claims) != 1 || claims[0].State != catalogmodel.ClaimReleased {
		t.Fatalf("released rejected claim = %+v", claims)
	}
	domainID := graph.DomainID(uuid.MustParse(scope.GetDomainId()))
	stored, err := domain.GetDomainSchema(context.Background(), domainID)
	if err != nil {
		t.Fatal(err)
	}
	tombstone, ok := stored.Catalog.ClaimTombstones[string(claims[0].ID)]
	if !ok || tombstone.State != catalogmodel.LocalClaimAbandoned {
		t.Fatalf("abandoned local tombstone = %+v, present=%v", tombstone, ok)
	}
}

func TestEmbeddingTypeClaimReconciliationUsesAuthoritativeLocalTombstones(t *testing.T) {
	ctx := authenticatedContext()
	service, global, domain, rawScope := newDomainCatalogAPI(t)
	scope := schemaservice.DomainCatalogScope{SpaceID: rawScope.GetSpaceId(), DomainID: graph.DomainID(uuid.MustParse(rawScope.GetDomainId()))}
	typeItem, err := global.CreateEmbeddingType(context.Background(), catalogservice.CreateEmbeddingTypeInput{Key: "reconcile-type", DisplayName: "Reconcile type", SpaceID: "fixture/reconcile/v1", Dimensions: 4, NumericalContract: catalogmodel.NumericalContract{ComponentFormat: catalogmodel.ComponentFloat32, Metric: catalogmodel.MetricCosine, Normalization: catalogmodel.NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true, UnitL2Tolerance: 1e-4}, IdempotencyKey: "reconcile-type"})
	if err != nil {
		t.Fatal(err)
	}
	parent, err := domain.CreateEmbeddingDefinition(context.Background(), schemaservice.CreateEmbeddingDefinitionInput{Scope: scope, Key: "reconciled", DisplayName: "Reconciled", IdempotencyKey: "reconciled-definition"})
	if err != nil {
		t.Fatal(err)
	}
	versionID := definition.VersionID(uuid.NewString())
	root := catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: string(parent.ID), VersionID: string(versionID), SpaceID: scope.SpaceID, DomainID: scope.DomainID.String()}
	claim, err := global.ReserveUsageClaim(context.Background(), catalogservice.ReserveUsageClaimInput{EmbeddingTypeID: typeItem.ID, OwnerPartitionID: domain.CatalogOwnerPartitionID(scope.DomainID), Root: root, RootClass: catalogmodel.ClaimRootDefinitionVersion, OperationIdentity: "reconcile-bound-reservation"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := domain.CreateEmbeddingDefinitionVersion(context.Background(), schemaservice.CreateEmbeddingDefinitionVersionInput{Scope: scope, DefinitionID: parent.ID, ID: versionID, EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, EmbeddingTypeUsageClaimID: string(claim.ID), GenerationMode: definition.GenerationExternal, FieldBindings: []definition.FieldBinding{{OutputName: "text", Source: definition.SourceSelector{ValueKind: definition.SourceDynamicPath, DynamicPath: "payload.text", Cardinality: definition.SourceSingle}}}, DefinitionExpectedETag: parent.ETag, IdempotencyKey: "reconciled-version"}); err != nil {
		t.Fatal(err)
	}
	response, err := service.ReconcileEmbeddingTypeUsageClaims(ctx, &adminv1.ReconcileEmbeddingTypeUsageClaimsRequest{EmbeddingTypeId: string(typeItem.ID), IdempotencyKey: "reconcile-bound"})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetOperation().GetState() != commonv1.OperationState_OPERATION_STATE_SUCCEEDED {
		t.Fatalf("reconcile operation = %+v", response.GetOperation())
	}
	claim, err = global.GetUsageClaim(context.Background(), claim.ID)
	if err != nil {
		t.Fatal(err)
	}
	if claim.State != catalogmodel.ClaimBound {
		t.Fatalf("reconciled claim state = %s, want BOUND", claim.State)
	}

	abandonedRoot := catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: string(parent.ID), VersionID: uuid.NewString(), SpaceID: scope.SpaceID, DomainID: scope.DomainID.String()}
	abandoned, err := global.ReserveUsageClaim(context.Background(), catalogservice.ReserveUsageClaimInput{EmbeddingTypeID: typeItem.ID, OwnerPartitionID: domain.CatalogOwnerPartitionID(scope.DomainID), Root: abandonedRoot, RootClass: catalogmodel.ClaimRootDefinitionVersion, OperationIdentity: "reconcile-abandoned-reservation"})
	if err != nil {
		t.Fatal(err)
	}
	if err := domain.RecordAbandonedEmbeddingDefinitionClaim(context.Background(), scope, catalogmodel.LocalClaimTombstone{UsageClaimID: string(abandoned.ID), EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, Root: abandonedRoot}, "record-reconcile-abandoned"); err != nil {
		t.Fatal(err)
	}
	if _, err := service.ReconcileEmbeddingTypeUsageClaims(ctx, &adminv1.ReconcileEmbeddingTypeUsageClaimsRequest{EmbeddingTypeId: string(typeItem.ID), IdempotencyKey: "reconcile-abandoned"}); err != nil {
		t.Fatal(err)
	}
	abandoned, err = global.GetUsageClaim(context.Background(), abandoned.ID)
	if err != nil {
		t.Fatal(err)
	}
	if abandoned.State != catalogmodel.ClaimReleased {
		t.Fatalf("abandoned claim state = %s, want RELEASED", abandoned.State)
	}

	missing, err := global.ReserveUsageClaim(context.Background(), catalogservice.ReserveUsageClaimInput{EmbeddingTypeID: typeItem.ID, OwnerPartitionID: "missing-partition", Root: catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: uuid.NewString(), VersionID: uuid.NewString(), SpaceID: scope.SpaceID, DomainID: scope.DomainID.String()}, RootClass: catalogmodel.ClaimRootDefinitionVersion, OperationIdentity: "reconcile-missing-reservation"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.ReconcileEmbeddingTypeUsageClaims(ctx, &adminv1.ReconcileEmbeddingTypeUsageClaimsRequest{EmbeddingTypeId: string(typeItem.ID), OwnerPartitionIds: []string{"missing-partition"}, IdempotencyKey: "reconcile-missing"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("missing-root reconciliation code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	missing, err = global.GetUsageClaim(context.Background(), missing.ID)
	if err != nil {
		t.Fatal(err)
	}
	if missing.State != catalogmodel.ClaimUnresolved || missing.Diagnostic == "" {
		t.Fatalf("missing-root claim = %+v", missing)
	}
}

func TestAnalyzerAPIExposesImmutableVersionAndTypedPipeline(t *testing.T) {
	ctx := authenticatedContext()
	service, _, domain, scope := newDomainCatalogAPI(t)
	created, err := service.CreateAnalyzer(ctx, &adminv1.CreateAnalyzerRequest{Scope: scope, Key: "keyword-lowercase", DisplayName: "Keyword lowercase", IdempotencyKey: "analyzer"})
	if err != nil {
		t.Fatal(err)
	}
	pipeline := &adminv1.AnalyzerPipeline{Tokenizer: &adminv1.AnalyzerComponent{Kind: adminv1.AnalyzerComponentKind_ANALYZER_COMPONENT_KIND_TOKENIZER, Implementation: "keyword"}, TokenFilters: []*adminv1.AnalyzerComponent{{Kind: adminv1.AnalyzerComponentKind_ANALYZER_COMPONENT_KIND_TOKEN_FILTER, Implementation: "lowercase"}}, EmitPositions: true}
	version, err := service.CreateAnalyzerVersion(ctx, &adminv1.CreateAnalyzerVersionRequest{Scope: scope, AnalyzerId: created.GetAnalyzer().GetAnalyzerId(), IndexPipeline: pipeline, SearchPipeline: pipeline, AnalyzerPrecondition: &commonv1.EtagPrecondition{Etag: created.GetAnalyzer().GetEtag()}, IdempotencyKey: "analyzer-v1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(version.GetAnalyzerVersion().GetStructuralFingerprint()) != 32 || version.GetAnalyzerVersion().GetIndexPipeline().GetTokenizer().GetComponentId() == "" || version.GetAnalyzerVersion().GetCreateRevision().GetRevision() == 0 {
		t.Fatalf("analyzer version = %+v", version.GetAnalyzerVersion())
	}
	domainID := graph.DomainID(uuid.MustParse(scope.GetDomainId()))
	if err := domain.SeedAnalyzerBuiltins(context.Background(), schemaservice.DomainCatalogScope{SpaceID: scope.GetSpaceId(), DomainID: domainID}); err != nil {
		t.Fatal(err)
	}
	listed, err := service.ListAnalyzers(ctx, &adminv1.ListAnalyzersRequest{Scope: scope})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.GetAnalyzers()) != 6 {
		t.Fatalf("analyzer count = %d, want custom plus five built-ins", len(listed.GetAnalyzers()))
	}
}
