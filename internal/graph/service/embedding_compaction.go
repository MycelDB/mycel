package service

import (
	"context"
	"strings"

	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
)

// CompactEmbeddingVectors rewrites the replica-local authoritative vector
// family without changing the domain revision. Logical placement remains local
// and is conditionally published only if no embedding mapping changed.
func (m *Module) CompactEmbeddingVectors(ctx context.Context, spaceID, domainID string) (graphstorage.EmbeddingVectorCompactionResult, error) {
	store, err := m.embeddingStore(ctx, strings.TrimSpace(spaceID), strings.TrimSpace(domainID))
	if err != nil {
		return graphstorage.EmbeddingVectorCompactionResult{}, err
	}
	result, err := store.CompactEmbeddingVectors(ctx)
	if err != nil {
		return graphstorage.EmbeddingVectorCompactionResult{}, mapStorageError(err)
	}
	return result, nil
}
