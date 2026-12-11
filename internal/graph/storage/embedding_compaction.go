package graphstorage

import (
	"context"
	"errors"

	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
)

var ErrEmbeddingVectorCompactionConflict = errors.New("embedding vector compaction crossed a newer embedding publication")

type EmbeddingVectorCompactionResult struct {
	Revision        uint64
	MappingCount    int
	CreatedSegments []embeddingstorage.SegmentID
	RetiredSegments []embeddingstorage.SegmentID
}

func (s *LocalStore) CompactEmbeddingVectors(ctx context.Context) (EmbeddingVectorCompactionResult, error) {
	s.vectorCompactionMu.Lock()
	defer s.vectorCompactionMu.Unlock()
	if err := ctx.Err(); err != nil {
		return EmbeddingVectorCompactionResult{}, err
	}
	s.mu.RLock()
	if err := s.ensureReady(); err != nil {
		s.mu.RUnlock()
		return EmbeddingVectorCompactionResult{}, err
	}
	revision := s.revision
	mappings := make(map[embeddingmodel.EmbeddingID]embeddingstorage.Location, len(s.embeddingMappings))
	descriptors := make(map[embeddingmodel.EmbeddingID]embeddingstorage.TypeDescriptor, len(s.embeddingMappings))
	for id, location := range s.embeddingMappings {
		record, ok := s.embeddingInstances[id]
		if !ok {
			s.mu.RUnlock()
			return EmbeddingVectorCompactionResult{}, ErrInvalidRecord
		}
		descriptor, ok := s.embeddingSetDescriptors[record.Instance.SetID]
		if !ok {
			s.mu.RUnlock()
			return EmbeddingVectorCompactionResult{}, ErrInvalidRecord
		}
		mappings[id] = location
		descriptors[id] = descriptor
	}
	s.mu.RUnlock()
	if len(mappings) == 0 {
		return EmbeddingVectorCompactionResult{Revision: revision}, nil
	}
	rewritten, created, err := s.vectors.RewriteMappings(ctx, revision, mappings, descriptors)
	if err != nil {
		_, _ = s.vectors.RetireSegments(created)
		return EmbeddingVectorCompactionResult{}, err
	}
	if err := ctx.Err(); err != nil {
		_, _ = s.vectors.RetireSegments(created)
		return EmbeddingVectorCompactionResult{}, err
	}
	s.vectorMaintenanceMu.Lock()
	defer s.vectorMaintenanceMu.Unlock()
	s.mu.RLock()
	unchanged := sameEmbeddingMappings(s.embeddingMappings, mappings)
	s.mu.RUnlock()
	if !unchanged {
		_, _ = s.vectors.RetireSegments(created)
		return EmbeddingVectorCompactionResult{}, ErrEmbeddingVectorCompactionConflict
	}
	table, err := s.vectors.PublishMappingTable(revision, rewritten)
	if err != nil {
		return EmbeddingVectorCompactionResult{}, err
	}
	s.mu.Lock()
	if !sameEmbeddingMappings(s.embeddingMappings, mappings) {
		s.mu.Unlock()
		return EmbeddingVectorCompactionResult{}, ErrEmbeddingVectorCompactionConflict
	}
	s.embeddingMappings = rewritten
	s.vectorMappingTable = &table
	s.vectorMappingOverrides = make(map[embeddingmodel.EmbeddingID]embeddingstorage.MappingEntry, len(table.Entries))
	for _, entry := range table.Entries {
		s.vectorMappingOverrides[entry.EmbeddingID] = entry
	}
	s.mu.Unlock()
	retired, err := s.vectors.RetireUnmappedSegments()
	if err != nil {
		return EmbeddingVectorCompactionResult{}, err
	}
	return EmbeddingVectorCompactionResult{Revision: revision, MappingCount: len(rewritten), CreatedSegments: created, RetiredSegments: retired}, nil
}

func sameEmbeddingMappings(left, right map[embeddingmodel.EmbeddingID]embeddingstorage.Location) bool {
	if len(left) != len(right) {
		return false
	}
	for id, location := range left {
		if right[id] != location {
			return false
		}
	}
	return true
}
