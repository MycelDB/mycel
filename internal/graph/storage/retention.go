package graphstorage

import (
	"context"
	"encoding/json"
	"sort"
	"time"

	graph "github.com/myceldb/mycel/internal/graph/model"
)

// HistoricalTimeWatermark returns the oldest revision required to cover every
// transaction committed at or after cutoff. Missing legacy timestamps retain
// the complete history rather than guessing.
func (s *LocalStore) HistoricalTimeWatermark(ctx context.Context, cutoff time.Time) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.revision == 0 {
		return 0, nil
	}
	for revision := uint64(1); revision <= s.revision; revision++ {
		batch, ok := s.changeBatches[revision]
		if !ok || len(batch.Payload) == 0 {
			return 1, nil
		}
		var event struct {
			CommittedAt time.Time
		}
		if err := json.Unmarshal(batch.Payload, &event); err != nil || event.CommittedAt.IsZero() || event.CommittedAt.Equal(time.Unix(0, 0).UTC()) {
			return 1, nil
		}
		if !event.CommittedAt.Before(cutoff) {
			return revision, nil
		}
	}
	return s.revision, nil
}

// PruneHistoryBefore advances the exact-read retention watermark and reclaims
// obsolete in-memory MVCC versions. One pre-watermark anchor is retained per
// entity so every still-supported revision can resolve unchanged data.
func (s *LocalStore) PruneHistoryBefore(ctx context.Context, watermark uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureReady(); err != nil {
		return err
	}
	s.pruneHistoryBeforeLocked(watermark)
	return nil
}

func (s *LocalStore) pruneHistoryBeforeLocked(watermark uint64) {
	if s.revision == 0 || watermark <= 1 || watermark <= s.retentionWatermark {
		return
	}
	if watermark > s.revision {
		watermark = s.revision
	}
	for id, versions := range s.nodeHistory {
		s.nodeHistory[id] = pruneEntityVersions(versions, watermark)
	}
	for id, versions := range s.edgeHistory {
		s.edgeHistory[id] = pruneEntityVersions(versions, watermark)
	}
	for id, versions := range s.embeddingSetHistory {
		s.embeddingSetHistory[id] = pruneEmbeddingSetVersions(versions, watermark)
	}
	s.retentionWatermark = watermark
	s.rebuildRetainedHistoryIndexesLocked()
}

func pruneEntityVersions[T any](versions []entityVersion[T], watermark uint64) []entityVersion[T] {
	if len(versions) <= 1 {
		return versions
	}
	firstSupported := sort.Search(len(versions), func(i int) bool { return versions[i].Revision >= watermark })
	if firstSupported == 0 {
		return versions
	}
	anchor := firstSupported - 1
	out := append([]entityVersion[T](nil), versions[anchor:]...)
	return out
}

func pruneEmbeddingSetVersions(versions []embeddingSetVersion, watermark uint64) []embeddingSetVersion {
	if len(versions) <= 1 {
		return versions
	}
	firstSupported := sort.Search(len(versions), func(i int) bool { return versions[i].Revision >= watermark })
	if firstSupported == 0 {
		return versions
	}
	anchor := firstSupported - 1
	return append([]embeddingSetVersion(nil), versions[anchor:]...)
}

func (s *LocalStore) snapshotRevisionErrorLocked(revision uint64) error {
	watermark := s.retentionWatermark
	if watermark == 0 && s.revision > 0 {
		watermark = 1
	}
	if revision > 0 && watermark > 0 && revision < watermark {
		return ErrSnapshotExpired
	}
	return nil
}

func (s *LocalStore) rebuildRetainedHistoryIndexesLocked() {
	s.historyNodeOrder = map[graph.DomainID]*orderedTree[graph.NodeID, struct{}]{}
	for id, versions := range s.nodeHistory {
		for _, version := range versions {
			if version.Entity.DomainID != (graph.DomainID{}) {
				order := s.historyNodeOrder[version.Entity.DomainID]
				if order == nil {
					order = newOrderedTree[graph.NodeID, struct{}](func(left, right graph.NodeID) bool { return left.String() < right.String() }, func(value graph.NodeID) uint64 { return hashOrderedBytes([]byte(value.String())) })
					s.historyNodeOrder[version.Entity.DomainID] = order
				}
				order.Put(id, struct{}{})
			}
		}
	}
	s.rebuildNodePropertyOrdersLocked()
	s.historyAdjacencyOrder = map[adjacencyOrderIdentity]*orderedTree[string, graph.EdgeID]{}
	for _, versions := range s.edgeHistory {
		for _, version := range versions {
			if version.Deleted {
				continue
			}
			s.addRetainedHistoryAdjacencyLocked(version.Entity)
		}
	}
}

func (s *LocalStore) addRetainedHistoryAdjacencyLocked(edge graph.Edge) {
	key := encodeAdjacencyKey(edge)
	labels := append([]string{""}, edge.Labels...)
	for index, label := range labels {
		if label == "" && index != 0 {
			continue
		}
		out := adjacencyOrderIdentity{DomainID: edge.DomainID, NodeID: edge.FromID, Label: label, Direction: AdjacencyDirectionOut}
		in := adjacencyOrderIdentity{DomainID: edge.DomainID, NodeID: edge.ToID, Label: label, Direction: AdjacencyDirectionIn}
		s.ensureAdjacencyOrder(s.historyAdjacencyOrder, out).Put(key, edge.ID)
		if label != "" || edge.FromID != edge.ToID {
			s.ensureAdjacencyOrder(s.historyAdjacencyOrder, in).Put(key, edge.ID)
		}
	}
}
