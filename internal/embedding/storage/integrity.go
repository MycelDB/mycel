package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// IntegrityReport summarizes validation of the authoritative mapping table and
// every vector byte range reachable from it. Unmapped physical segments are not
// treated as authoritative and are deliberately excluded.
type IntegrityReport struct {
	MappingGeneration  uint64
	MappingRevision    uint64
	MappedVectors      uint64
	ReferencedSegments uint64
}

func (s *Store) ValidateIntegrity(ctx context.Context) (IntegrityReport, error) {
	if err := ctx.Err(); err != nil {
		return IntegrityReport{}, err
	}
	table, present, err := s.LoadMappingTable()
	if err != nil {
		return IntegrityReport{}, err
	}
	if !present {
		return IntegrityReport{}, nil
	}
	report, err := s.ValidateMappings(ctx, table.Entries)
	if err != nil {
		return IntegrityReport{}, err
	}
	report.MappingGeneration = table.Generation
	report.MappingRevision = table.Revision
	return report, nil
}

// ValidateMappings verifies caller-bound authoritative mapping evidence against
// the physical vector bytes without changing either the mapping or segment.
func (s *Store) ValidateMappings(ctx context.Context, entries []MappingEntry) (IntegrityReport, error) {
	segments := make(map[SegmentID]struct{})
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return IntegrityReport{}, err
		}
		vector, err := s.Read(entry.Location)
		if err != nil {
			return IntegrityReport{}, fmt.Errorf("authoritative vector mapping %s is unreadable: %w", entry.EmbeddingID, err)
		}
		digest := sha256.Sum256(vector)
		if hex.EncodeToString(digest[:]) != entry.VectorSHA256 {
			return IntegrityReport{}, fmt.Errorf("authoritative vector mapping %s checksum mismatch", entry.EmbeddingID)
		}
		segments[entry.Location.SegmentID] = struct{}{}
	}
	return IntegrityReport{MappedVectors: uint64(len(entries)), ReferencedSegments: uint64(len(segments))}, nil
}
