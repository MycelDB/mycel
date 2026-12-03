package app

import (
	"context"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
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
