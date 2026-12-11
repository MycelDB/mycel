package service

import (
	"context"
	"errors"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	indexstorage "github.com/myceldb/mycel/internal/index/storage"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
)

type Catalog interface {
	GetIndex(context.Context, indexservice.Scope, indexmodel.IndexID, uint64) (indexmodel.Index, uint64, error)
	GetVersion(context.Context, indexservice.Scope, indexmodel.IndexVersionID, uint64) (indexmodel.Version, uint64, error)
	GetSecurityPopulationVersion(context.Context, indexservice.Scope, indexmodel.SecurityPopulationVersionID, uint64) (indexmodel.SecurityPopulationVersion, uint64, error)
}

type EmbeddingTypeReader interface {
	GetEmbeddingType(context.Context, catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error)
}

type GenerationStore interface {
	ActiveManifests(context.Context) ([]indexstorage.Manifest, error)
	OpenActive(context.Context, indexmodel.IndexVersionID, indexmodel.IndexPartitionID) (*indexstorage.Handle, error)
	FenceCorruptActive(context.Context) error
}

type VectorReadHandle interface {
	Revision() uint64
	Get(embeddingmodel.EmbeddingID) ([]byte, error)
	Close() error
}

type PopulationSource interface {
	CurrentRevision(context.Context, indexservice.Scope) (uint64, error)
	CapturePopulation(context.Context, indexservice.Scope, graphservice.EmbeddingPopulationSelector, uint64) ([]retrievalmodel.EmbeddingReference, uint64, uint64, error)
	OpenVectorReadHandle(context.Context, indexservice.Scope, uint64) (VectorReadHandle, error)
	SecurityRevision(context.Context, indexservice.Scope) (uint64, error)
	EntitySecurityVisible(context.Context, indexservice.Scope, retrievalmodel.EntityRef) (bool, error)
}

type GraphPopulationSource struct {
	Graph *graphservice.Module
}

func (s GraphPopulationSource) CurrentRevision(ctx context.Context, scope indexservice.Scope) (uint64, error) {
	if s.Graph == nil {
		return 0, errors.New("retrieval graph source is unavailable")
	}
	return s.Graph.IndexBuildCurrentRevision(ctx, scope.SpaceID, scope.DomainID)
}

func (s GraphPopulationSource) CapturePopulation(ctx context.Context, scope indexservice.Scope, selector graphservice.EmbeddingPopulationSelector, revision uint64) ([]retrievalmodel.EmbeddingReference, uint64, uint64, error) {
	if s.Graph == nil {
		return nil, 0, 0, errors.New("retrieval graph source is unavailable")
	}
	values, served, securityRevision, err := s.Graph.CaptureEmbeddingPopulation(ctx, scope.SpaceID, scope.DomainID, selector, revision)
	if errors.Is(err, graphstorage.ErrSnapshotExpired) || errors.Is(err, graphservice.ErrSnapshotExpired) {
		return nil, served, securityRevision, retrievalmodel.NewError(retrievalmodel.ReasonSnapshotExpired, "capture embedding population", "the selected data snapshot is no longer retained", err)
	}
	if err != nil {
		return nil, served, securityRevision, err
	}
	out := make([]retrievalmodel.EmbeddingReference, 0, len(values))
	for _, value := range values {
		out = append(out, retrievalmodel.EmbeddingReference{
			EmbeddingID: string(value.EmbeddingID), SetID: string(value.SetID), DefinitionVersionID: value.DefinitionVersionID,
			Entity: retrievalmodel.EntityRef{Kind: value.Entity.EntityKind, ID: value.Entity.EntityID}, PartitionKey: value.PartitionKey,
			Freshness: value.Freshness,
		})
	}
	return out, served, securityRevision, nil
}

func (s GraphPopulationSource) OpenVectorReadHandle(ctx context.Context, scope indexservice.Scope, revision uint64) (VectorReadHandle, error) {
	if s.Graph == nil {
		return nil, errors.New("retrieval graph source is unavailable")
	}
	handle, err := s.Graph.NewEmbeddingReadHandleAt(ctx, scope.SpaceID, scope.DomainID, revision)
	if errors.Is(err, graphstorage.ErrSnapshotExpired) || errors.Is(err, graphservice.ErrSnapshotExpired) {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonSnapshotExpired, "open vector read handle", "the selected data snapshot is no longer retained", err)
	}
	return handle, err
}

func (s GraphPopulationSource) SecurityRevision(ctx context.Context, scope indexservice.Scope) (uint64, error) {
	if s.Graph == nil {
		return 0, errors.New("retrieval graph source is unavailable")
	}
	return s.Graph.IndexSecurityRevision(ctx, scope.SpaceID, scope.DomainID)
}

func (s GraphPopulationSource) EntitySecurityVisible(ctx context.Context, scope indexservice.Scope, entity retrievalmodel.EntityRef) (bool, error) {
	if s.Graph == nil {
		return false, errors.New("retrieval graph source is unavailable")
	}
	return s.Graph.IndexEntitySecurityVisible(ctx, scope.SpaceID, scope.DomainID, entity.DataRef())
}

func normalizeSnapshotError(operation string, err error) error {
	if errors.Is(err, graphstorage.ErrSnapshotExpired) || errors.Is(err, graphservice.ErrSnapshotExpired) {
		return retrievalmodel.NewError(retrievalmodel.ReasonSnapshotExpired, operation, "the selected data snapshot is no longer retained", err)
	}
	return err
}

var _ VectorReadHandle = (*embeddingstorage.ReadHandle)(nil)
