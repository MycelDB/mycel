package graphstorage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"reflect"
	"sort"

	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
)

type EmbeddingSetVersionSnapshot struct {
	Revision   uint64                          `json:"revision"`
	Set        embeddingmodel.Set              `json:"set"`
	Descriptor embeddingstorage.TypeDescriptor `json:"descriptor"`
}

type EmbeddingBatchSnapshot struct {
	Progress embeddingmodel.BatchProgress `json:"progress"`
}

type EmbeddingInstanceSnapshot struct {
	Instance embeddingmodel.Instance   `json:"instance"`
	Revision uint64                    `json:"revision"`
	BatchID  embeddingmodel.BatchID    `json:"batch_id"`
	Location embeddingstorage.Location `json:"location"`
}

type EmbeddingSnapshot struct {
	Revision             uint64                          `json:"revision"`
	VectorBatchWatermark uint64                          `json:"vector_batch_watermark"`
	Sets                 []EmbeddingSetVersionSnapshot   `json:"sets,omitempty"`
	Batches              []EmbeddingBatchSnapshot        `json:"batches,omitempty"`
	Instances            []EmbeddingInstanceSnapshot     `json:"instances,omitempty"`
	Vectors              embeddingstorage.VectorSnapshot `json:"vectors"`
}

func ValidateEmbeddingSnapshot(snapshot EmbeddingSnapshot, revision uint64) error {
	if snapshot.Revision == 0 || snapshot.Revision != revision {
		return errors.New("embedding snapshot revision does not match the domain watermark")
	}
	if err := embeddingstorage.ValidateVectorSnapshot(snapshot.Vectors); err != nil {
		return err
	}
	if snapshot.Vectors.MappingTable.Revision != revision {
		return errors.New("embedding snapshot location-table boundary does not match the domain watermark")
	}
	lastSetRevision := make(map[embeddingmodel.SetID]uint64)
	descriptors := make(map[embeddingmodel.SetID]embeddingstorage.TypeDescriptor)
	for _, version := range snapshot.Sets {
		if version.Revision == 0 || version.Revision > revision || version.Revision <= lastSetRevision[version.Set.ID] || version.Set.Revision != version.Revision || version.Set.ValidateMetadata() != nil {
			return errors.New("embedding snapshot set history is invalid")
		}
		if current, ok := descriptors[version.Set.ID]; ok && current != version.Descriptor {
			return errors.New("embedding snapshot set descriptor changed")
		}
		lastSetRevision[version.Set.ID] = version.Revision
		descriptors[version.Set.ID] = version.Descriptor
	}
	batches := make(map[embeddingmodel.BatchID]embeddingmodel.BatchProgress)
	batchWatermark := uint64(0)
	for _, item := range snapshot.Batches {
		batch := item.Progress.Batch
		if batch.CommittedRevision == 0 || batch.CommittedRevision > revision || batch.SetID == "" || batch.ID == "" {
			return errors.New("embedding snapshot batch is invalid")
		}
		if _, exists := batches[batch.ID]; exists {
			return errors.New("embedding snapshot contains a duplicate batch")
		}
		batches[batch.ID] = item.Progress
		if batch.CommittedRevision > batchWatermark {
			batchWatermark = batch.CommittedRevision
		}
	}
	if snapshot.VectorBatchWatermark != batchWatermark {
		return errors.New("embedding snapshot vector batch watermark is invalid")
	}
	mappings := make(map[embeddingmodel.EmbeddingID]embeddingstorage.MappingEntry, len(snapshot.Vectors.MappingTable.Entries))
	for _, entry := range snapshot.Vectors.MappingTable.Entries {
		mappings[entry.EmbeddingID] = entry
	}
	seenInstances := make(map[embeddingmodel.EmbeddingID]struct{}, len(snapshot.Instances))
	for _, item := range snapshot.Instances {
		if item.Revision == 0 || item.Revision > revision || item.Instance.ID == "" || item.Instance.SetID == "" || item.BatchID == "" || len(item.Instance.VectorFloat32LE) != 0 || item.Instance.ValidateIdentity() != nil {
			return errors.New("embedding snapshot instance is invalid")
		}
		if _, exists := seenInstances[item.Instance.ID]; exists {
			return errors.New("embedding snapshot contains a duplicate instance")
		}
		if batch, ok := batches[item.BatchID]; !ok || batch.Batch.SetID != item.Instance.SetID || batch.Batch.CommittedRevision != item.Revision {
			return errors.New("embedding snapshot instance batch is invalid")
		}
		entry, ok := mappings[item.Instance.ID]
		if !ok || entry.Location != item.Location {
			return errors.New("embedding snapshot instance mapping is invalid")
		}
		seenInstances[item.Instance.ID] = struct{}{}
	}
	if len(seenInstances) != len(mappings) {
		return errors.New("embedding snapshot mapping count does not match instances")
	}
	return nil
}

func (s *LocalStore) ValidateEmbeddingRestore(ctx context.Context, snapshot EmbeddingSnapshot) error {
	if err := ValidateEmbeddingSnapshot(snapshot, s.Revision()); err != nil {
		return err
	}
	s.mu.RLock()
	setVersionCount := 0
	for _, versions := range s.embeddingSetHistory {
		setVersionCount += len(versions)
	}
	batchCount := 0
	for _, values := range s.embeddingBatchProgress {
		batchCount += len(values)
	}
	if len(snapshot.Sets) != setVersionCount || len(snapshot.Batches) != batchCount || len(snapshot.Instances) != len(s.embeddingInstances) {
		s.mu.RUnlock()
		return errors.New("restored embedding logical counts do not match snapshot")
	}
	for _, version := range snapshot.Sets {
		versions := s.embeddingSetHistory[version.Set.ID]
		found := false
		for _, current := range versions {
			if current.Revision == version.Revision && reflect.DeepEqual(current.Set, version.Set) {
				found = true
				break
			}
		}
		if !found || s.embeddingSetDescriptors[version.Set.ID] != version.Descriptor {
			s.mu.RUnlock()
			return errors.New("restored embedding set history does not match snapshot")
		}
	}
	for _, item := range snapshot.Batches {
		current, ok := s.embeddingBatchProgress[item.Progress.Batch.SetID][item.Progress.Batch.ID]
		if !ok || !reflect.DeepEqual(current, item.Progress) {
			s.mu.RUnlock()
			return errors.New("restored embedding batch progress does not match snapshot")
		}
	}
	locations := make(map[embeddingmodel.EmbeddingID]embeddingstorage.Location, len(snapshot.Instances))
	for _, item := range snapshot.Instances {
		current, ok := s.embeddingInstances[item.Instance.ID]
		if !ok || current.Revision != item.Revision || current.BatchID != item.BatchID || !reflect.DeepEqual(current.Instance, item.Instance) {
			s.mu.RUnlock()
			return errors.New("restored embedding instance metadata does not match snapshot")
		}
		locations[item.Instance.ID] = s.embeddingMappings[item.Instance.ID]
	}
	s.mu.RUnlock()
	hashes := make(map[embeddingmodel.EmbeddingID]string, len(snapshot.Vectors.MappingTable.Entries))
	for _, entry := range snapshot.Vectors.MappingTable.Entries {
		hashes[entry.EmbeddingID] = entry.VectorSHA256
	}
	for id, location := range locations {
		if err := ctx.Err(); err != nil {
			return err
		}
		vector, err := s.vectors.Read(location)
		if err != nil {
			return err
		}
		digest := sha256.Sum256(vector)
		if hex.EncodeToString(digest[:]) != hashes[id] {
			return errors.New("restored embedding vector bytes do not match snapshot")
		}
	}
	return nil
}

func (s *LocalStore) EmbeddingSnapshot(ctx context.Context, chunkSize uint32) (EmbeddingSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return EmbeddingSnapshot{}, err
	}
	s.mu.RLock()
	if err := s.ensureReady(); err != nil {
		s.mu.RUnlock()
		return EmbeddingSnapshot{}, err
	}
	revision := s.revision
	sets := make([]EmbeddingSetVersionSnapshot, 0)
	for id, versions := range s.embeddingSetHistory {
		descriptor := s.embeddingSetDescriptors[id]
		for _, version := range versions {
			sets = append(sets, EmbeddingSetVersionSnapshot{Revision: version.Revision, Set: cloneEmbeddingSetValue(version.Set), Descriptor: descriptor})
		}
	}
	batches := make([]EmbeddingBatchSnapshot, 0)
	vectorBatchWatermark := uint64(0)
	for _, byID := range s.embeddingBatchProgress {
		for _, progress := range byID {
			progress.Batch = cloneEmbeddingBatch(progress.Batch)
			batches = append(batches, EmbeddingBatchSnapshot{Progress: progress})
			if progress.Batch.CommittedRevision > vectorBatchWatermark {
				vectorBatchWatermark = progress.Batch.CommittedRevision
			}
		}
	}
	instances := make([]EmbeddingInstanceSnapshot, 0, len(s.embeddingInstances))
	mappings := make(map[embeddingmodel.EmbeddingID]embeddingstorage.Location, len(s.embeddingMappings))
	for id, record := range s.embeddingInstances {
		location, ok := s.embeddingMappings[id]
		if !ok {
			s.mu.RUnlock()
			return EmbeddingSnapshot{}, ErrInvalidRecord
		}
		instance := cloneEmbeddingInstance(record.Instance)
		instance.VectorFloat32LE = nil
		instances = append(instances, EmbeddingInstanceSnapshot{Instance: instance, Revision: record.Revision, BatchID: record.BatchID, Location: location})
		mappings[id] = location
	}
	vectorGuard, err := s.vectors.NewReadHandle(revision, mappings)
	if err != nil {
		s.mu.RUnlock()
		return EmbeddingSnapshot{}, err
	}
	s.mu.RUnlock()
	defer vectorGuard.Close()
	sort.Slice(sets, func(i, j int) bool {
		if sets[i].Revision != sets[j].Revision {
			return sets[i].Revision < sets[j].Revision
		}
		return sets[i].Set.ID < sets[j].Set.ID
	})
	sort.Slice(batches, func(i, j int) bool {
		if batches[i].Progress.Batch.CommittedRevision != batches[j].Progress.Batch.CommittedRevision {
			return batches[i].Progress.Batch.CommittedRevision < batches[j].Progress.Batch.CommittedRevision
		}
		return batches[i].Progress.Batch.ID < batches[j].Progress.Batch.ID
	})
	sort.Slice(instances, func(i, j int) bool {
		if instances[i].Revision != instances[j].Revision {
			return instances[i].Revision < instances[j].Revision
		}
		return instances[i].Instance.ID < instances[j].Instance.ID
	})
	vectors, err := s.vectors.CaptureSnapshotWithContext(ctx, revision, mappings, chunkSize)
	if err != nil {
		return EmbeddingSnapshot{}, err
	}
	return EmbeddingSnapshot{Revision: revision, VectorBatchWatermark: vectorBatchWatermark, Sets: sets, Batches: batches, Instances: instances, Vectors: vectors}, nil
}
