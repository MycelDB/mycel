package service

import (
	"context"
	"os"
	"path/filepath"
	"sort"

	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
)

// BackupEmbeddingEvidence returns bounded authoritative retrieval identities for
// every initialized or durable domain store without exposing local paths.
func (m *Module) BackupEmbeddingEvidence(ctx context.Context) ([]graphstorage.EmbeddingBackupEvidence, error) {
	keys := map[domainStoreKey]struct{}{}
	m.mu.Lock()
	for key := range m.stores {
		keys[key] = struct{}{}
	}
	m.mu.Unlock()
	spaces, err := os.ReadDir(m.dataDir)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	for _, space := range spaces {
		if !space.IsDir() {
			continue
		}
		domains, readErr := os.ReadDir(filepath.Join(m.dataDir, space.Name(), "domains"))
		if readErr != nil {
			if os.IsNotExist(readErr) {
				continue
			}
			return nil, readErr
		}
		for _, domain := range domains {
			if !domain.IsDir() {
				continue
			}
			key, keyErr := newDomainStoreKey(space.Name(), domain.Name())
			if keyErr == nil {
				keys[key] = struct{}{}
			}
		}
	}
	ordered := make([]domainStoreKey, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].SpaceID != ordered[j].SpaceID {
			return ordered[i].SpaceID < ordered[j].SpaceID
		}
		return ordered[i].DomainID < ordered[j].DomainID
	})
	out := make([]graphstorage.EmbeddingBackupEvidence, 0, len(ordered))
	for _, key := range ordered {
		store, err := m.existingDomainStore(ctx, key)
		if err != nil {
			return nil, err
		}
		evidence, err := store.BackupEmbeddingEvidence(ctx, key.SpaceID, key.DomainID)
		if err != nil {
			return nil, err
		}
		if evidence.Revision != 0 {
			out = append(out, evidence)
		}
	}
	return out, nil
}
