package app

import (
	"context"

	"github.com/google/uuid"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
)

type embeddingDefinitionResolver struct {
	schema *schemaservice.Module
}

func (r embeddingDefinitionResolver) ResolveEmbeddingDefinitionVersion(ctx context.Context, spaceID, domainID string, id definitionmodel.VersionID) (definitionmodel.Version, error) {
	parsed, err := uuid.Parse(domainID)
	if err != nil {
		return definitionmodel.Version{}, err
	}
	return r.schema.GetEmbeddingDefinitionVersion(ctx, schemaservice.DomainCatalogScope{SpaceID: spaceID, DomainID: graphmodel.DomainID(parsed)}, id)
}
