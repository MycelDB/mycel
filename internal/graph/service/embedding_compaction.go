package service

import (
	"context"
	"strings"

	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	maintenancescheduler "github.com/myceldb/mycel/internal/maintenance/scheduler"
)

// CompactEmbeddingVectors rewrites the replica-local authoritative vector
// family without changing the domain revision. Logical placement remains local
// and is conditionally published only if no embedding mapping changed.
func (m *Module) CompactEmbeddingVectors(ctx context.Context, spaceID, domainID string) (graphstorage.EmbeddingVectorCompactionResult, error) {
	spaceID = strings.TrimSpace(spaceID)
	domainID = strings.TrimSpace(domainID)
	m.mu.Lock()
	scheduler := m.storageMaintenance
	m.mu.Unlock()
	if scheduler != nil {
		permit, err := scheduler.Acquire(ctx, maintenancescheduler.Request{
			Class: maintenancescheduler.WorkAuthoritativeVectorCompact, SpaceID: spaceID, DomainID: domainID,
			CPUUnits: 1, MemoryBytes: 64 << 20, IOBytes: 256 << 20,
		})
		if err != nil {
			return graphstorage.EmbeddingVectorCompactionResult{}, err
		}
		defer permit.Release()
	}
	store, err := m.embeddingStore(ctx, spaceID, domainID)
	if err != nil {
		return graphstorage.EmbeddingVectorCompactionResult{}, err
	}
	result, err := store.CompactEmbeddingVectors(ctx)
	if err != nil {
		return graphstorage.EmbeddingVectorCompactionResult{}, mapStorageError(err)
	}
	return result, nil
}
