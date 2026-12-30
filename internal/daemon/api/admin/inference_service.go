package admin

import (
	"context"
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	graph "github.com/myceldb/mycel/internal/graph/model"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	daemoninference "github.com/myceldb/mycel/internal/inference/service"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	daemonsemantic "github.com/myceldb/mycel/internal/semantic/service"
)

const adminInferenceMaxPageSize = 500

type InferenceCatalogAuthority interface {
	CreateInferenceCatalogResource(context.Context, daemoninference.CreateInferenceCatalogResourceInput) (domaininference.InferenceCatalogResource, domaininference.InferenceCatalogVersion, error)
	CreateInferenceCatalogVersion(context.Context, daemoninference.CreateInferenceCatalogVersionInput) (domaininference.InferenceCatalogVersion, error)
	GetInferenceCatalogResource(context.Context, domaininference.ResourceScope, domaininference.CatalogResourceKind, string) (domaininference.InferenceCatalogResource, error)
	ListInferenceCatalogResources(context.Context, domaininference.ResourceScope, domaininference.CatalogResourceKind) ([]domaininference.InferenceCatalogResource, error)
	GetInferenceCatalogVersion(context.Context, domaininference.ResourceScope, string) (domaininference.InferenceCatalogVersion, error)
	ListInferenceCatalogVersions(context.Context, domaininference.ResourceScope, domaininference.CatalogResourceKind, string) ([]domaininference.InferenceCatalogVersion, error)
	ActivateInferenceCatalogVersion(context.Context, domaininference.ResourceScope, string, string, string) (domaininference.InferenceCatalogVersion, error)
	RetireInferenceCatalogVersion(context.Context, domaininference.ResourceScope, string, string, string) (domaininference.InferenceCatalogVersion, error)
	InferenceControlPlaneRevision(context.Context) (uint64, error)
}

type ManagedInferenceAuthority interface {
	CreateInferenceProfile(context.Context, daemoninference.CreateInferenceProfileInput) (domaininference.InferenceProfile, error)
	GetInferenceProfile(context.Context, domaininference.ResourceScope, string) (domaininference.InferenceProfile, error)
	ListInferenceProfiles(context.Context, domaininference.ResourceScope, bool) ([]domaininference.InferenceProfile, error)
	CreateInferenceProfileVersion(context.Context, daemoninference.CreateInferenceProfileVersionInput) (domaininference.InferenceProfileVersion, error)
	GetInferenceProfileVersion(context.Context, domaininference.ResourceScope, string) (domaininference.InferenceProfileVersion, error)
	ListInferenceProfileVersions(context.Context, domaininference.ResourceScope, string) ([]domaininference.InferenceProfileVersion, error)
	ActivateInferenceProfileVersion(context.Context, domaininference.ResourceScope, string, string, string) (domaininference.InferenceProfile, domaininference.InferenceProfileVersion, error)
	SetInferenceProfileVersionLifecycle(context.Context, domaininference.ResourceScope, string, catalogmodel.Lifecycle, string, string) (domaininference.InferenceProfileVersion, error)
	DeleteInferenceProfile(context.Context, domaininference.ResourceScope, string, string, string) (domaininference.InferenceProfile, []catalogmodel.LocalClaimTombstone, error)
	GetInferenceProfileClaim(context.Context, domaininference.ResourceScope, string) (catalogmodel.LocalClaimTombstone, error)
	RecordAbandonedInferenceProfileClaim(context.Context, domaininference.ResourceScope, catalogmodel.LocalClaimTombstone, string) error
	ListInferenceProfileUsage(context.Context, domaininference.ResourceScope, string, string) ([]catalogmodel.UsageReference, error)
	CreateInferenceBudgetPolicy(context.Context, daemoninference.CreateInferenceBudgetPolicyInput) (domaininference.InferenceBudgetPolicy, error)
	GetInferenceBudgetPolicy(context.Context, domaininference.ResourceScope, string) (domaininference.InferenceBudgetPolicy, error)
	ListInferenceBudgetPolicies(context.Context, domaininference.ResourceScope) ([]domaininference.InferenceBudgetPolicy, error)
	CreateInferenceBudgetPolicyVersion(context.Context, daemoninference.CreateInferenceBudgetPolicyVersionInput) (domaininference.InferenceBudgetPolicyVersion, error)
	GetInferenceBudgetPolicyVersion(context.Context, domaininference.ResourceScope, string) (domaininference.InferenceBudgetPolicyVersion, error)
	ListInferenceBudgetPolicyVersions(context.Context, domaininference.ResourceScope, string) ([]domaininference.InferenceBudgetPolicyVersion, error)
	ActivateInferenceBudgetPolicyVersion(context.Context, domaininference.ResourceScope, string, string, string) (domaininference.InferenceBudgetPolicy, domaininference.InferenceBudgetPolicyVersion, error)
	GetInferenceBudgetUsage(context.Context, domaininference.ResourceScope, string, domaininference.InferenceWorkloadScope) (domaininference.InferenceBudgetUsageStatus, error)
	InferenceControlPlaneRevision(context.Context) (uint64, error)
}

type InferenceCredentialAuthority interface {
	CreateInferenceCredential(context.Context, daemoninference.CreateInferenceCredentialInput) (domaininference.InferenceCredential, error)
	GetInferenceCredential(context.Context, domaininference.ResourceScope, string) (domaininference.InferenceCredential, error)
	ListInferenceCredentials(context.Context, domaininference.ResourceScope) ([]domaininference.InferenceCredential, error)
	RotateInferenceCredential(context.Context, daemoninference.RotateInferenceCredentialInput) (domaininference.InferenceCredential, error)
	SetInferenceCredentialStatus(context.Context, domaininference.ResourceScope, string, domaininference.ManagedCredentialStatus, string, string, string) (domaininference.InferenceCredential, error)
	DeleteInferenceCredential(context.Context, domaininference.ResourceScope, string, string, string) (domaininference.InferenceCredential, error)
}

type InferenceAuthorizationAuthority interface {
	CreateInferenceCredentialGrant(context.Context, daemoninference.CreateInferenceCredentialGrantInput) (domaininference.InferenceCredentialGrant, error)
	GetInferenceCredentialGrant(context.Context, domaininference.ResourceScope, string) (domaininference.InferenceCredentialGrant, error)
	ListInferenceCredentialGrants(context.Context, domaininference.ResourceScope) ([]domaininference.InferenceCredentialGrant, error)
	RevokeInferenceCredentialGrant(context.Context, domaininference.ResourceScope, string, string, string, string) (domaininference.InferenceCredentialGrant, error)
	CreateInferenceAuthorizationPolicy(context.Context, daemoninference.CreateInferenceAuthorizationPolicyInput) (domaininference.InferenceAuthorizationPolicy, error)
	GetInferenceAuthorizationPolicy(context.Context, domaininference.ResourceScope, string) (domaininference.InferenceAuthorizationPolicy, error)
	ListInferenceAuthorizationPolicies(context.Context, domaininference.ResourceScope) ([]domaininference.InferenceAuthorizationPolicy, error)
	ExpireInferenceAuthorizationPolicy(context.Context, domaininference.ResourceScope, string, string, string, string) (domaininference.InferenceAuthorizationPolicy, error)
}

type ManagedEmbeddingCompletionAuthority interface {
	CompleteManagedEmbeddingAttempt(context.Context, inferenceruntime.ManagedEmbeddingCompletionRequest) (domaininference.InferenceAttempt, domaininference.UsageEvent, error)
}

type InferenceAttemptAuthority interface {
	GetInferenceAttempt(context.Context, domaininference.ResourceScope, string) (domaininference.InferenceAttempt, error)
	ListInferenceAttempts(context.Context, domaininference.ResourceScope) ([]domaininference.InferenceAttempt, error)
	ListInferenceAttemptEvents(context.Context, domaininference.ResourceScope, uint64) ([]domaininference.InferenceAttemptEvent, error)
	NewInferenceAttemptWatchCursor(domaininference.ResourceScope, uint64, time.Time) (daemoninference.InferenceAttemptWatchCursor, error)
	ValidateInferenceAttemptWatchCursor(domaininference.ResourceScope, daemoninference.InferenceAttemptWatchCursor, time.Time) error
}

type InferenceDomainResolver interface {
	GetDomain(context.Context, string) (graph.Domain, error)
}

type DomainCatalogManager interface {
	CreateEmbeddingDefinition(context.Context, schemaservice.CreateEmbeddingDefinitionInput) (definition.Definition, error)
	GetEmbeddingDefinition(context.Context, schemaservice.DomainCatalogScope, definition.ID) (definition.Definition, error)
	ListEmbeddingDefinitions(context.Context, schemaservice.DomainCatalogScope, bool) ([]definition.Definition, error)
	CreateEmbeddingDefinitionVersion(context.Context, schemaservice.CreateEmbeddingDefinitionVersionInput) (definition.Version, error)
	GetEmbeddingDefinitionVersion(context.Context, schemaservice.DomainCatalogScope, definition.VersionID) (definition.Version, error)
	ListEmbeddingDefinitionVersions(context.Context, schemaservice.DomainCatalogScope, definition.ID) ([]definition.Version, error)
	ActivateEmbeddingDefinitionVersion(context.Context, schemaservice.DomainCatalogScope, definition.VersionID, string, string) (definition.Definition, definition.Version, error)
	SetEmbeddingDefinitionVersionLifecycle(context.Context, schemaservice.DomainCatalogScope, definition.VersionID, catalogmodel.Lifecycle, string, string) (definition.Version, error)
	DeleteEmbeddingDefinition(context.Context, schemaservice.DomainCatalogScope, definition.ID, string, string) (definition.Definition, []catalogmodel.LocalClaimTombstone, error)
	GetEmbeddingDefinitionClaim(context.Context, schemaservice.DomainCatalogScope, string) (catalogmodel.LocalClaimTombstone, error)
	RecordAbandonedEmbeddingDefinitionClaim(context.Context, schemaservice.DomainCatalogScope, catalogmodel.LocalClaimTombstone, string) error
	ListEmbeddingDefinitionUsage(context.Context, schemaservice.DomainCatalogScope, definition.ID, definition.VersionID) ([]catalogmodel.UsageReference, error)
	CatalogOwnerPartitionID(graph.DomainID) string
	CreateAnalyzer(context.Context, schemaservice.CreateAnalyzerInput) (analyzercatalog.Analyzer, error)
	GetAnalyzer(context.Context, schemaservice.DomainCatalogScope, analyzercatalog.ID) (analyzercatalog.Analyzer, error)
	ListAnalyzers(context.Context, schemaservice.DomainCatalogScope, bool) ([]analyzercatalog.Analyzer, error)
	CreateAnalyzerVersion(context.Context, schemaservice.CreateAnalyzerVersionInput) (analyzercatalog.Version, error)
	GetAnalyzerVersion(context.Context, schemaservice.DomainCatalogScope, analyzercatalog.VersionID) (analyzercatalog.Version, error)
	ListAnalyzerVersions(context.Context, schemaservice.DomainCatalogScope, analyzercatalog.ID) ([]analyzercatalog.Version, error)
	ActivateAnalyzerVersion(context.Context, schemaservice.DomainCatalogScope, analyzercatalog.VersionID, string, string) (analyzercatalog.Analyzer, analyzercatalog.Version, error)
	SetAnalyzerVersionLifecycle(context.Context, schemaservice.DomainCatalogScope, analyzercatalog.VersionID, catalogmodel.Lifecycle, string, string) (analyzercatalog.Version, error)
	DeleteAnalyzer(context.Context, schemaservice.DomainCatalogScope, analyzercatalog.ID, string, string) (analyzercatalog.Analyzer, error)
	ListAnalyzerUsage(context.Context, schemaservice.DomainCatalogScope, analyzercatalog.ID, analyzercatalog.VersionID) ([]catalogmodel.UsageReference, error)
	SeedAnalyzerBuiltins(context.Context, schemaservice.DomainCatalogScope) error
}

type AdminInferenceService struct {
	adminv1.UnimplementedAdminEmbeddingTypeServiceServer
	adminv1.UnimplementedAdminEmbeddingDefinitionServiceServer
	adminv1.UnimplementedAdminAnalyzerServiceServer
	adminv1.UnimplementedAdminInferenceCatalogServiceServer
	adminv1.UnimplementedAdminInferenceProfileServiceServer
	adminv1.UnimplementedAdminInferenceBudgetServiceServer
	adminv1.UnimplementedAdminInferenceCredentialServiceServer
	adminv1.UnimplementedAdminInferenceAuthorizationServiceServer
	adminv1.UnimplementedAdminInferenceAttemptServiceServer
	semantic             daemonsemantic.Manager
	inference            daemoninference.Manager
	embeddingTypeCatalog *catalogservice.Module
	embeddingCatalogRaft *embeddingCatalogRaft
	domainCatalog        DomainCatalogManager
	domainResolver       InferenceDomainResolver
	authorizer           OperatorAuthorizer
}

func NewAdminInferenceService(semantic daemonsemantic.Manager, inference daemoninference.Manager, authorizer OperatorAuthorizer) *AdminInferenceService {
	return &AdminInferenceService{semantic: semantic, inference: inference, authorizer: authorizer}
}

func (s *AdminInferenceService) WithEmbeddingTypeCatalog(catalog *catalogservice.Module) *AdminInferenceService {
	s.embeddingTypeCatalog = catalog
	return s
}

func (s *AdminInferenceService) WithDomainCatalog(catalog DomainCatalogManager) *AdminInferenceService {
	s.domainCatalog = catalog
	return s
}

func (s *AdminInferenceService) WithDomainResolver(resolver InferenceDomainResolver) *AdminInferenceService {
	s.domainResolver = resolver
	return s
}

func (s *AdminInferenceService) beginSemanticMutation(ctx context.Context) (context.Context, func(), error) {
	ctx, release, err := s.semantic.BeginMutation(ctx)
	if err != nil {
		return ctx, nil, mapAdminInferenceError(err, "begin semantic mutation")
	}
	return ctx, release, nil
}
