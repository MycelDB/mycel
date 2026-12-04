package app

import (
	"context"
	"errors"

	"github.com/google/uuid"
	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	clientapi "github.com/myceldb/mycel/internal/daemon/api/client"
	"github.com/myceldb/mycel/internal/daemon/auth"
	"github.com/myceldb/mycel/internal/daemon/config"
	derivedservice "github.com/myceldb/mycel/internal/derived/service"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingservice "github.com/myceldb/mycel/internal/embedding/service"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	runtime "github.com/myceldb/mycel/internal/runtime"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
)

const phase4DataServicesModuleName = "phase4-embedding-derived-data"

type phase4DataServices struct {
	tokens     *auth.TokenManager
	embeddings *embeddingservice.Module
	derived    *derivedservice.Module
}

func newPhase4DataServices(cfg config.Config, spaces *spaceservice.Module, graphs *graphservice.Module, schemas *schemaservice.Module, catalog *catalogservice.Module) (*phase4DataServices, error) {
	if spaces == nil || graphs == nil || schemas == nil || catalog == nil {
		return nil, errors.New("phase 4 embedding and derived data dependencies are incomplete")
	}
	tokens, err := auth.NewPersistentTokenManager(cfg.AccessTokenSigningSecretB64, cfg.AccessTokenSigningSecretFile, cfg.AccessTokenTTL)
	if err != nil {
		return nil, err
	}
	embeddingKey, err := tokens.DeriveKey("embedding-service-evidence-v1")
	if err != nil {
		return nil, err
	}
	derivedKey, err := tokens.DeriveKey("derived-data-evidence-v1")
	if err != nil {
		return nil, err
	}
	derivedTokens, err := derivedservice.NewTokenManager(derivedKey, clientapi.NewDerivedSecurityBindingProvider(spaces, graphs))
	if err != nil {
		return nil, err
	}
	embeddings, err := embeddingservice.NewModule(graphs, embeddingDefinitionResolver{schema: schemas}, catalog, embeddingKey)
	if err != nil {
		return nil, err
	}
	embeddings.WithSourceSnapshotTokenValidator(derivedTokens)
	derived, err := derivedservice.NewModule(graphs, derivedTokens)
	if err != nil {
		return nil, err
	}
	return &phase4DataServices{tokens: tokens, embeddings: embeddings, derived: derived}, nil
}

func (s *phase4DataServices) Name() string { return phase4DataServicesModuleName }

func (s *phase4DataServices) Init(context.Context, runtime.Host) runtime.InitResult {
	if s == nil || s.tokens == nil || s.embeddings == nil || s.derived == nil {
		return runtime.Abort(phase4DataServicesModuleName, "dependencies", "phase 4 embedding and derived data services are incomplete", errors.New("token, embedding, and derived data managers are required"))
	}
	return runtime.OK(phase4DataServicesModuleName)
}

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
