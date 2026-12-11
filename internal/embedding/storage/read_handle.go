package storage

import (
	"errors"
	"sort"
	"sync"

	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
)

type VectorRecord struct {
	EmbeddingID embeddingmodel.EmbeddingID
	Bytes       []byte
}

// ReadHandle pins one immutable logical mapping snapshot. Returned byte slices
// are caller-owned copies and remain valid independently, while further handle
// operations fail after Close.
type ReadHandle struct {
	mu       sync.RWMutex
	store    *Store
	revision uint64
	mappings map[embeddingmodel.EmbeddingID]Location
	pinned   map[SegmentID]struct{}
	closed   bool
}

func (h *ReadHandle) Revision() uint64 { return h.revision }

func (h *ReadHandle) Get(id embeddingmodel.EmbeddingID) ([]byte, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed {
		return nil, errors.New("vector read handle is closed")
	}
	location, ok := h.mappings[id]
	if !ok {
		return nil, errors.New("embedding vector is not present in the pinned mapping")
	}
	return h.store.Read(location)
}

// GetBatch preserves the caller's identity order.
func (h *ReadHandle) GetBatch(ids []embeddingmodel.EmbeddingID) ([]VectorRecord, error) {
	records := make([]VectorRecord, 0, len(ids))
	for _, id := range ids {
		value, err := h.Get(id)
		if err != nil {
			return nil, err
		}
		records = append(records, VectorRecord{EmbeddingID: id, Bytes: value})
	}
	return records, nil
}

func (h *ReadHandle) Scan() (*VectorIterator, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed {
		return nil, errors.New("vector read handle is closed")
	}
	ids := make([]embeddingmodel.EmbeddingID, 0, len(h.mappings))
	for id := range h.mappings {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return &VectorIterator{handle: h, ids: ids}, nil
}

func (h *ReadHandle) Close() error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	pinned := h.pinned
	h.pinned = nil
	h.mu.Unlock()
	h.store.releasePins(pinned)
	return nil
}

type VectorIterator struct {
	handle *ReadHandle
	ids    []embeddingmodel.EmbeddingID
	index  int
}

func (i *VectorIterator) Next() (VectorRecord, bool, error) {
	if i.index >= len(i.ids) {
		return VectorRecord{}, false, nil
	}
	id := i.ids[i.index]
	value, err := i.handle.Get(id)
	if err != nil {
		return VectorRecord{}, false, err
	}
	i.index++
	return VectorRecord{EmbeddingID: id, Bytes: value}, true, nil
}
