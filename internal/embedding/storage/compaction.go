package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"

	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
)

func (s *Store) RewriteMappings(ctx context.Context, revision uint64, mappings map[embeddingmodel.EmbeddingID]Location, descriptors map[embeddingmodel.EmbeddingID]TypeDescriptor) (map[embeddingmodel.EmbeddingID]Location, []SegmentID, error) {
	handle, err := s.NewReadHandle(revision, mappings)
	if err != nil {
		return nil, nil, err
	}
	defer handle.Close()
	ids := make([]embeddingmodel.EmbeddingID, 0, len(mappings))
	for id := range mappings {
		if _, ok := descriptors[id]; !ok {
			return nil, nil, fmt.Errorf("embedding %s is missing its compaction type descriptor", id)
		}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	rewritten := make(map[embeddingmodel.EmbeddingID]Location, len(ids))
	created := make([]SegmentID, 0)
	var current *Segment
	var currentDescriptor TypeDescriptor
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, created, err
		}
		descriptor := descriptors[id]
		if current == nil || currentDescriptor != descriptor || current.Manifest().SlotCount >= current.Header().SlotCapacity {
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				return nil, created, errors.New("authoritative vector store is closed")
			}
			current, err = s.createSegmentLocked(descriptor)
			s.mu.Unlock()
			if err != nil {
				return nil, created, err
			}
			currentDescriptor = descriptor
			created = append(created, current.Header().SegmentID)
		}
		vector, err := handle.Get(id)
		if err != nil {
			return nil, created, err
		}
		slot, err := current.Append(vector)
		if err != nil {
			return nil, created, err
		}
		rewritten[id] = Location{SegmentID: current.Header().SegmentID, Slot: slot}
	}
	if err := s.Checkpoint(created); err != nil {
		return nil, created, err
	}
	return rewritten, created, nil
}

func (s *Store) RetireUnmappedSegments() ([]SegmentID, error) {
	table, present, err := s.LoadMappingTable()
	if err != nil {
		return nil, err
	}
	protected := make(map[SegmentID]struct{})
	if present {
		for _, entry := range table.Entries {
			protected[entry.Location.SegmentID] = struct{}{}
		}
	}
	return s.retireSegmentsExcept(protected)
}

func (s *Store) RetireSegmentsNotReferenced(mappings map[embeddingmodel.EmbeddingID]Location) ([]SegmentID, error) {
	protected := make(map[SegmentID]struct{})
	for _, location := range mappings {
		protected[location.SegmentID] = struct{}{}
	}
	return s.retireSegmentsExcept(protected)
}

func (s *Store) retireSegmentsExcept(protected map[SegmentID]struct{}) ([]SegmentID, error) {
	s.mu.RLock()
	ids := make([]SegmentID, 0, len(s.segments))
	for id := range s.segments {
		ids = append(ids, id)
	}
	s.mu.RUnlock()
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return s.retireSegments(ids, protected)
}

func (s *Store) RetireSegments(ids []SegmentID) ([]SegmentID, error) {
	return s.retireSegments(ids, nil)
}

func (s *Store) retireSegments(ids []SegmentID, explicitlyProtected map[SegmentID]struct{}) ([]SegmentID, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	table, present, err := s.LoadMappingTable()
	if err != nil {
		return nil, err
	}
	protected := make(map[SegmentID]struct{}, len(explicitlyProtected))
	for id := range explicitlyProtected {
		protected[id] = struct{}{}
	}
	if present {
		for _, entry := range table.Entries {
			protected[entry.Location.SegmentID] = struct{}{}
		}
	}
	retired := make([]SegmentID, 0, len(ids))
	for _, id := range ids {
		if _, keep := protected[id]; keep {
			continue
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return retired, errors.New("authoritative vector store is closed")
		}
		if s.pins[id] != 0 {
			s.retirePending[id] = struct{}{}
			s.mu.Unlock()
			continue
		}
		segment, ok := s.segments[id]
		if !ok {
			s.mu.Unlock()
			continue
		}
		delete(s.segments, id)
		s.mu.Unlock()
		if err := segment.Close(); err != nil {
			return retired, err
		}
		if err := os.Remove(s.segmentPath(id)); err != nil && !os.IsNotExist(err) {
			return retired, err
		}
		if err := os.Remove(s.manifestPath(id)); err != nil && !os.IsNotExist(err) {
			return retired, err
		}
		retired = append(retired, id)
	}
	if len(retired) > 0 {
		directory, err := os.Open(s.directory)
		if err != nil {
			return retired, err
		}
		err = directory.Sync()
		_ = directory.Close()
		if err != nil {
			return retired, err
		}
	}
	return retired, nil
}
