package app

import (
	"context"
	"strings"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	graph "github.com/myceldb/mycel/internal/graph/model"
	inference "github.com/myceldb/mycel/internal/inference/model"
	inferenceservice "github.com/myceldb/mycel/internal/inference/service"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type schemaClaimAuthorityAdapter struct {
	catalog *catalogservice.Module
}

func (a schemaClaimAuthorityAdapter) ReserveSchemaUsageClaim(ctx context.Context, input schemaservice.SchemaUsageClaimInput) (catalogmodel.UsageClaim, error) {
	return a.catalog.ReserveUsageClaim(ctx, catalogservice.ReserveUsageClaimInput{ID: input.ID, EmbeddingTypeID: input.EmbeddingTypeID, OwnerPartitionID: input.OwnerPartitionID, Root: input.Root, RootClass: input.RootClass, OperationIdentity: input.OperationIdentity})
}

func (a schemaClaimAuthorityAdapter) BindSchemaUsageClaim(ctx context.Context, id catalogmodel.UsageClaimID, operationIdentity string) (catalogmodel.UsageClaim, error) {
	return a.catalog.BindUsageClaim(ctx, id, operationIdentity)
}

func (a schemaClaimAuthorityAdapter) ReleaseSchemaUsageClaim(ctx context.Context, id catalogmodel.UsageClaimID, operationIdentity string) (catalogmodel.UsageClaim, error) {
	return a.catalog.ReleaseUsageClaim(ctx, id, operationIdentity)
}

type catalogClaimRootReader struct {
	schema    *schemaservice.Module
	inference *inferenceservice.Module
}

func (r catalogClaimRootReader) ReadUsageClaimRoot(ctx context.Context, claim catalogmodel.UsageClaim) (catalogmodel.LocalClaimTombstone, error) {
	switch claim.RootClass {
	case catalogmodel.ClaimRootDefinitionVersion:
		if claim.Root.ResourceType != "embedding_definition_version" || r.schema == nil {
			return catalogmodel.LocalClaimTombstone{}, status.Error(codes.FailedPrecondition, "embedding definition claim authority is unavailable")
		}
		domainID, err := uuid.Parse(strings.TrimSpace(claim.Root.DomainID))
		if err != nil || strings.TrimSpace(claim.Root.SpaceID) == "" {
			return catalogmodel.LocalClaimTombstone{}, status.Error(codes.FailedPrecondition, "embedding definition claim scope is invalid")
		}
		return r.schema.GetEmbeddingDefinitionClaim(ctx, schemaservice.DomainCatalogScope{SpaceID: claim.Root.SpaceID, DomainID: graph.DomainID(domainID)}, string(claim.ID))
	case catalogmodel.ClaimRootInferenceProfileVersion:
		if claim.Root.ResourceType != "inference_profile_version" || r.inference == nil {
			return catalogmodel.LocalClaimTombstone{}, status.Error(codes.FailedPrecondition, "inference profile claim authority is unavailable")
		}
		return r.inference.GetInferenceProfileClaim(ctx, inference.ResourceScope{SpaceID: claim.Root.SpaceID, DomainID: claim.Root.DomainID}, string(claim.ID))
	default:
		return catalogmodel.LocalClaimTombstone{}, status.Error(codes.FailedPrecondition, "usage claim root reconciliation is unsupported")
	}
}
