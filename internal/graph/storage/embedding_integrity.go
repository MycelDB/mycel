package graphstorage

import (
	"context"
	"fmt"

	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
)

type EmbeddingVectorIntegrityResult struct {
	Revision           uint64
	MappingGeneration  uint64
	MappingCount       uint64
	ReferencedSegments uint64
}

// ValidateEmbeddingVectors validates authoritative vector bytes and binds
// their durable checksum evidence back to the graph-owned logical mapping at
// one local revision. It performs no repair or physical mutation.
func (s *LocalStore) ValidateEmbeddingVectors(ctx context.Context) (EmbeddingVectorIntegrityResult, error) {
	s.vectorMaintenanceMu.Lock()
	defer s.vectorMaintenanceMu.Unlock()
	return s.validateEmbeddingVectors(ctx)
}

func (s *LocalStore) validateEmbeddingVectors(ctx context.Context) (EmbeddingVectorIntegrityResult, error) {
	if err := ctx.Err(); err != nil {
		return EmbeddingVectorIntegrityResult{}, err
	}
	s.mu.RLock()
	if err := s.ensureReady(); err != nil {
		s.mu.RUnlock()
		return EmbeddingVectorIntegrityResult{}, err
	}
	revision := s.revision
	logical := make(map[embeddingmodel.EmbeddingID]embeddingstorage.Location, len(s.embeddingMappings))
	for id, location := range s.embeddingMappings {
		logical[id] = location
	}
	hashes := make(map[embeddingmodel.EmbeddingID]string, len(s.embeddingMappingSHA256))
	for id, digest := range s.embeddingMappingSHA256 {
		hashes[id] = digest
	}
	var table *embeddingstorage.MappingTable
	if s.vectorMappingTable != nil {
		copy := *s.vectorMappingTable
		copy.Entries = append([]embeddingstorage.MappingEntry(nil), s.vectorMappingTable.Entries...)
		table = &copy
	}
	s.mu.RUnlock()

	generation := uint64(0)
	if table != nil {
		generation = table.Generation
	}
	entries := make([]embeddingstorage.MappingEntry, 0, len(logical))
	for id, location := range logical {
		digest, ok := hashes[id]
		if !ok || digest == "" {
			return EmbeddingVectorIntegrityResult{}, fmt.Errorf("authoritative vector checksum evidence is not bound to the logical mapping")
		}
		entries = append(entries, embeddingstorage.MappingEntry{EmbeddingID: id, Location: location, VectorSHA256: digest})
	}
	report, err := s.vectors.ValidateMappings(ctx, entries)
	if err != nil {
		return EmbeddingVectorIntegrityResult{}, err
	}
	return EmbeddingVectorIntegrityResult{Revision: revision, MappingGeneration: generation, MappingCount: report.MappedVectors, ReferencedSegments: report.ReferencedSegments}, nil
}
