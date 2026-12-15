package service

import (
	"context"
	"strings"

	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
)

// ValidateEmbeddingVectors performs read-only authoritative vector validation
// on the local graph-owned store. Corruption is returned without repair.
func (m *Module) ValidateEmbeddingVectors(ctx context.Context, spaceID, domainID string) (graphstorage.EmbeddingVectorIntegrityResult, error) {
	store, err := m.embeddingStore(ctx, strings.TrimSpace(spaceID), strings.TrimSpace(domainID))
	if err != nil {
		return graphstorage.EmbeddingVectorIntegrityResult{}, err
	}
	result, err := store.ValidateEmbeddingVectors(ctx)
	if err != nil {
		return graphstorage.EmbeddingVectorIntegrityResult{}, mapStorageError(err)
	}
	return result, nil
}
