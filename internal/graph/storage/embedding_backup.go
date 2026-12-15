package graphstorage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"

	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
)

type EmbeddingBackupEvidence struct {
	SpaceID            string
	DomainID           string
	Revision           uint64
	PoolIdentitySHA256 string
	MappingCount       uint64
	ReferencedSegments uint64
	PublishedSets      []EmbeddingSetBackupEvidence
}

type EmbeddingSetBackupEvidence struct {
	SetID               string
	DefinitionVersionID string
	Generation          uint64
	State               string
	SetDigestSHA256     string
	Revision            uint64
}

type embeddingPoolIdentityEntry struct {
	EmbeddingID string                    `json:"embedding_id"`
	Location    embeddingstorage.Location `json:"location"`
	SHA256      string                    `json:"sha256"`
}

// BackupEmbeddingEvidence captures bounded, path-free authoritative vector and
// embedding-set publication identities. It validates physical bytes and never
// repairs or rewrites storage.
func (s *LocalStore) BackupEmbeddingEvidence(ctx context.Context, spaceID, domainID string) (EmbeddingBackupEvidence, error) {
	s.vectorMaintenanceMu.Lock()
	defer s.vectorMaintenanceMu.Unlock()
	integrity, err := s.validateEmbeddingVectors(ctx)
	if err != nil {
		return EmbeddingBackupEvidence{}, err
	}
	s.mu.RLock()
	entries := make([]embeddingPoolIdentityEntry, 0, len(s.embeddingMappings))
	for id, location := range s.embeddingMappings {
		digest := s.embeddingMappingSHA256[id]
		if digest == "" {
			s.mu.RUnlock()
			return EmbeddingBackupEvidence{}, fmt.Errorf("authoritative vector checksum evidence is unavailable")
		}
		entries = append(entries, embeddingPoolIdentityEntry{EmbeddingID: string(id), Location: location, SHA256: digest})
	}
	sets := make([]EmbeddingSetBackupEvidence, 0)
	for _, set := range s.embeddingSets {
		if set.State != embeddingmodel.SetStatePublished && set.State != embeddingmodel.SetStateSuperseded {
			continue
		}
		sets = append(sets, EmbeddingSetBackupEvidence{SetID: string(set.ID), DefinitionVersionID: string(set.DefinitionVersionID), Generation: set.Generation, State: string(set.State), SetDigestSHA256: hex.EncodeToString(set.SetDigest[:]), Revision: set.Revision})
	}
	s.mu.RUnlock()
	sort.Slice(entries, func(i, j int) bool { return entries[i].EmbeddingID < entries[j].EmbeddingID })
	sort.Slice(sets, func(i, j int) bool { return sets[i].SetID < sets[j].SetID })
	identity := struct {
		Version  int                          `json:"version"`
		SpaceID  string                       `json:"space_id"`
		DomainID string                       `json:"domain_id"`
		Revision uint64                       `json:"revision"`
		Entries  []embeddingPoolIdentityEntry `json:"entries"`
	}{Version: 1, SpaceID: spaceID, DomainID: domainID, Revision: integrity.Revision, Entries: entries}
	raw, err := json.Marshal(identity)
	if err != nil {
		return EmbeddingBackupEvidence{}, err
	}
	digest := sha256.Sum256(raw)
	return EmbeddingBackupEvidence{SpaceID: spaceID, DomainID: domainID, Revision: integrity.Revision, PoolIdentitySHA256: hex.EncodeToString(digest[:]), MappingCount: integrity.MappingCount, ReferencedSegments: integrity.ReferencedSegments, PublishedSets: sets}, nil
}
