package graphstorage

import (
	"encoding/binary"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
)

func (t *localTxn) PutEmbeddingSet(mutation EmbeddingSetMutation) error {
	if t.closed {
		return ErrTxnClosed
	}
	value := cloneEmbeddingSetValue(mutation.Set)
	if err := value.ValidateMetadata(); err != nil {
		return fmt.Errorf("%w: invalid embedding set: %v", ErrInvalidRecord, err)
	}
	fingerprint, err := embeddingFingerprintBytes(value.EmbeddingTypeFingerprint)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if mutation.Descriptor.EmbeddingTypeID != string(value.EmbeddingTypeID) || mutation.Descriptor.EmbeddingTypeFingerprint != fingerprint || mutation.Descriptor.Dimensions == 0 || mutation.Descriptor.Dimensions > embeddingstorage.MaximumDimensions {
		return fmt.Errorf("%w: embedding set type descriptor mismatch", ErrInvalidRecord)
	}
	if value.CreateTime.IsZero() || value.UpdateTime.IsZero() || value.UpdateTime.Before(value.CreateTime) {
		return fmt.Errorf("%w: embedding set create and monotonic update times are required", ErrInvalidRecord)
	}
	if spaceID, domainID := inferCheckpointStoreIDs(t.store.path); (spaceID != "" && spaceID != value.SpaceID) || (domainID != "" && domainID != value.DomainID) {
		return fmt.Errorf("%w: embedding set scope does not match its consistency-domain store", ErrInvalidRecord)
	}
	t.embeddingSetPut = &EmbeddingSetMutation{Set: value, Descriptor: mutation.Descriptor}
	return nil
}

const hardMaximumEmbeddingVectorsPerTransaction = 1024

func (t *localTxn) PutEmbeddingBatch(mutation EmbeddingBatchMutation) error {
	if t.closed {
		return ErrTxnClosed
	}
	if len(mutation.Instances) > hardMaximumEmbeddingVectorsPerTransaction {
		return fmt.Errorf("%w: embedding batch exceeds %d vectors", ErrUnsupported, hardMaximumEmbeddingVectorsPerTransaction)
	}
	if _, err := uuid.Parse(string(mutation.Batch.ID)); err != nil {
		return fmt.Errorf("%w: embedding batch id must be a UUID", ErrInvalidRecord)
	}
	if _, err := uuid.Parse(string(mutation.Batch.SetID)); err != nil {
		return fmt.Errorf("%w: embedding batch set id must be a UUID", ErrInvalidRecord)
	}
	if mutation.Batch.ContentDigest == ([32]byte{}) || mutation.Batch.CreateTime.IsZero() {
		return fmt.Errorf("%w: embedding batch digest and create time are required", ErrInvalidRecord)
	}
	if len(mutation.Instances) == 0 {
		return fmt.Errorf("%w: embedding batch must contain at least one vector", ErrInvalidRecord)
	}
	if mutation.Descriptor.Dimensions == 0 || mutation.Descriptor.Dimensions > embeddingstorage.MaximumDimensions {
		return fmt.Errorf("%w: embedding vector dimensions are out of range", ErrInvalidRecord)
	}
	if mutation.Descriptor.EmbeddingTypeFingerprint == ([32]byte{}) {
		return fmt.Errorf("%w: embedding vector type fingerprint is required", ErrInvalidRecord)
	}
	if _, err := uuid.Parse(mutation.Descriptor.EmbeddingTypeID); err != nil {
		return fmt.Errorf("%w: embedding vector type id must be a UUID", ErrInvalidRecord)
	}
	instances := make([]embeddingmodel.Instance, len(mutation.Instances))
	ids := make(map[embeddingmodel.EmbeddingID]struct{}, len(instances))
	keys := make(map[string]struct{}, len(instances))
	rawBytes := uint64(mutation.Descriptor.Dimensions) * embeddingstorage.ComponentWidthBytes
	for index, instance := range mutation.Instances {
		instance = cloneEmbeddingInstance(instance)
		if instance.SetID != mutation.Batch.SetID {
			return fmt.Errorf("%w: embedding instance belongs to a different set", ErrInvalidRecord)
		}
		if err := instance.ValidateIdentity(); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
		}
		if uint64(len(instance.VectorFloat32LE)) != rawBytes {
			return fmt.Errorf("%w: embedding vector has %d bytes; expected %d", ErrInvalidRecord, len(instance.VectorFloat32LE), rawBytes)
		}
		for offset := 0; offset < len(instance.VectorFloat32LE); offset += 4 {
			bits := binary.LittleEndian.Uint32(instance.VectorFloat32LE[offset : offset+4])
			if bits&0x7f800000 == 0x7f800000 {
				return fmt.Errorf("%w: embedding vectors must contain only finite Float32 values", ErrInvalidRecord)
			}
		}
		if _, exists := ids[instance.ID]; exists {
			return fmt.Errorf("%w: duplicate embedding id %s", ErrEmbeddingEntityConflict, instance.ID)
		}
		ids[instance.ID] = struct{}{}
		if _, exists := keys[instance.InstanceKey]; exists {
			return fmt.Errorf("%w: duplicate embedding instance key %q", ErrEmbeddingEntityConflict, instance.InstanceKey)
		}
		keys[instance.InstanceKey] = struct{}{}
		instances[index] = instance
	}
	digest, err := embeddingmodel.CanonicalBatchDigest(mutation.Batch.SetID, instances)
	if err != nil {
		return fmt.Errorf("%w: canonical embedding batch digest: %v", ErrInvalidRecord, err)
	}
	if digest != mutation.Batch.ContentDigest {
		return fmt.Errorf("%w: embedding batch content digest mismatch", ErrEmbeddingBatchConflict)
	}
	batch := cloneEmbeddingBatch(mutation.Batch)
	batch.VectorCount = uint64(len(instances))
	batch.VectorBytes = uint64(len(instances)) * rawBytes
	batch.CommittedRevision = 0
	t.embeddingBatchPut = &EmbeddingBatchMutation{Batch: batch, Descriptor: mutation.Descriptor, Instances: instances}
	return nil
}

func (t *localTxn) embeddingBatchReplayLocked(timing CommitTiming, totalStart time.Time) (CommitInfo, bool, error) {
	if t.embeddingBatchPut == nil {
		return CommitInfo{}, false, nil
	}
	batch := t.embeddingBatchPut.Batch
	existing, ok := t.store.embeddingBatches[batch.SetID][batch.ID]
	if !ok {
		return CommitInfo{}, false, nil
	}
	if existing.ContentDigest != batch.ContentDigest || existing.VectorCount != batch.VectorCount || existing.VectorBytes != batch.VectorBytes {
		return CommitInfo{}, false, ErrEmbeddingBatchConflict
	}
	t.closed = true
	timing.Total = time.Since(totalStart)
	return CommitInfo{TxnID: t.id, CommandID: t.commandID, NextRevision: existing.CommittedRevision, Timing: timing, IdempotentReplay: true}, true, nil
}

func (t *localTxn) prepareEmbeddingMutationsLocked(nextRevision uint64) error {
	if t.embeddingSetPut != nil && t.embeddingBatchPut != nil {
		return fmt.Errorf("%w: embedding set lifecycle and vector batch mutations must use separate transactions", ErrUnsupported)
	}
	if t.embeddingSetPut != nil {
		next := cloneEmbeddingSetValue(t.embeddingSetPut.Set)
		current, exists := t.store.embeddingSets[next.ID]
		if !exists {
			if next.State != embeddingmodel.SetStateBuilding || next.EmbeddingCount != 0 || next.VectorBytes != 0 || next.CommittedBatchCount != 0 {
				return fmt.Errorf("%w: new embedding sets must be empty and BUILDING", ErrInvalidRecord)
			}
			identity := embeddingSetIdentity(next)
			if existingID, claimed := t.store.embeddingSetIdentity[identity]; claimed && existingID != next.ID {
				return ErrEmbeddingEntityConflict
			}
		} else if err := validateEmbeddingSetReplacement(current, next); err != nil {
			return err
		} else if t.store.embeddingSetDescriptors[next.ID] != t.embeddingSetPut.Descriptor {
			return fmt.Errorf("%w: immutable embedding set type descriptor changed", ErrConflict)
		}
		next.Revision = nextRevision
		t.embeddingSetPut.Set = next
	}
	if t.embeddingBatchPut == nil {
		return nil
	}
	mutation := t.embeddingBatchPut
	set, ok := t.store.embeddingSets[mutation.Batch.SetID]
	if !ok {
		return ErrNotFound
	}
	if set.State != embeddingmodel.SetStateBuilding {
		return fmt.Errorf("%w: only BUILDING embedding sets accept vector batches", ErrConflict)
	}
	if mutation.Batch.CreateTime.Before(set.UpdateTime) {
		return fmt.Errorf("%w: embedding batch create time precedes the set watermark", ErrConflict)
	}
	fingerprint, err := embeddingFingerprintBytes(set.EmbeddingTypeFingerprint)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if mutation.Descriptor.EmbeddingTypeID != string(set.EmbeddingTypeID) || mutation.Descriptor.EmbeddingTypeFingerprint != fingerprint || mutation.Descriptor != t.store.embeddingSetDescriptors[set.ID] {
		return fmt.Errorf("%w: embedding batch type does not match its set", ErrEmbeddingEntityConflict)
	}
	keys := t.store.embeddingInstanceKeys[set.ID]
	for _, instance := range mutation.Instances {
		if _, exists := t.store.embeddingInstances[instance.ID]; exists {
			return ErrEmbeddingEntityConflict
		}
		if keys != nil {
			if _, exists := keys[instance.InstanceKey]; exists {
				return ErrEmbeddingEntityConflict
			}
		}
	}
	mutation.Batch.CommittedRevision = nextRevision
	set.EmbeddingCount += mutation.Batch.VectorCount
	set.VectorBytes += mutation.Batch.VectorBytes
	set.CommittedBatchCount++
	set.Revision = nextRevision
	set.UpdateTime = mutation.Batch.CreateTime.UTC()
	progress := embeddingmodel.BatchProgress{Batch: mutation.Batch, CommittedBatchCount: set.CommittedBatchCount, CommittedVectorCount: set.EmbeddingCount, CommittedVectorBytes: set.VectorBytes}
	t.embeddingBatchProgress = &progress
	t.embeddingSetPut = &EmbeddingSetMutation{Set: set, Descriptor: mutation.Descriptor}
	return nil
}

func (t *localTxn) appendEmbeddingRecords(ordinal *uint32, references *[]PreparedRecordReference) ([]embeddingstorage.Location, error) {
	if t.embeddingSetPut == nil && t.embeddingBatchPut == nil {
		return nil, nil
	}
	locations := make([]embeddingstorage.Location, 0)
	if t.embeddingBatchPut != nil {
		locations = make([]embeddingstorage.Location, len(t.embeddingBatchPut.Instances))
		seenSegments := map[embeddingstorage.SegmentID]struct{}{}
		for index, instance := range t.embeddingBatchPut.Instances {
			location, err := t.store.vectors.Append(t.embeddingBatchPut.Descriptor, instance.VectorFloat32LE)
			if err != nil {
				return nil, err
			}
			locations[index] = location
			*references = append(*references, vectorPreparedReference(instance.ID, *ordinal, location, instance.VectorFloat32LE))
			(*ordinal)++
			seenSegments[location.SegmentID] = struct{}{}
		}
		t.preparedVectorSegments = t.preparedVectorSegments[:0]
		for id := range seenSegments {
			t.preparedVectorSegments = append(t.preparedVectorSegments, id)
		}
		sortSegmentIDs(t.preparedVectorSegments)
	}
	setPayload, err := encodeEmbeddingSet(t.embeddingSetPut.Set, t.embeddingSetPut.Descriptor)
	if err != nil {
		return nil, err
	}
	setID := uuid.MustParse(string(t.embeddingSetPut.Set.ID))
	_, reference, err := t.appendPreparedRecord(t.store.embeddings, FamilyEmbeddingSet, RecordKindEmbeddingSetPut, setID, *ordinal, setPayload)
	if err != nil {
		return nil, err
	}
	*references = append(*references, reference)
	(*ordinal)++
	if t.embeddingBatchPut == nil {
		return locations, nil
	}
	if t.embeddingBatchProgress == nil {
		return nil, fmt.Errorf("%w: embedding batch progress was not prepared", ErrInvalidRecord)
	}
	batchPayload, err := encodeEmbeddingBatch(*t.embeddingBatchProgress)
	if err != nil {
		return nil, err
	}
	batchID := uuid.MustParse(string(t.embeddingBatchPut.Batch.ID))
	_, reference, err = t.appendPreparedRecord(t.store.embeddings, FamilyEmbeddingBatch, RecordKindEmbeddingBatchPut, batchID, *ordinal, batchPayload)
	if err != nil {
		return nil, err
	}
	*references = append(*references, reference)
	(*ordinal)++
	for _, instance := range t.embeddingBatchPut.Instances {
		payload, err := encodeEmbeddingInstance(instance)
		if err != nil {
			return nil, err
		}
		id := uuid.MustParse(string(instance.ID))
		_, reference, err := t.appendPreparedRecord(t.store.embeddings, FamilyEmbeddingInstance, RecordKindEmbeddingInstancePut, id, *ordinal, payload)
		if err != nil {
			return nil, err
		}
		*references = append(*references, reference)
		(*ordinal)++
	}
	for index, instance := range t.embeddingBatchPut.Instances {
		mapping := embeddingLocationRecord{Version: embeddingLocationRecordVersion, EmbeddingID: instance.ID, SetID: instance.SetID, BatchID: t.embeddingBatchPut.Batch.ID, Location: locations[index], EmbeddingTypeID: t.embeddingBatchPut.Descriptor.EmbeddingTypeID, EmbeddingTypeFingerprint: t.embeddingBatchPut.Descriptor.EmbeddingTypeFingerprint, Dimensions: t.embeddingBatchPut.Descriptor.Dimensions, VectorBytes: uint32(len(instance.VectorFloat32LE)), VectorSHA256: sha256Hex(instance.VectorFloat32LE)}
		payload, err := encodeEmbeddingLocation(mapping)
		if err != nil {
			return nil, err
		}
		id := uuid.MustParse(string(instance.ID))
		_, reference, err := t.appendPreparedRecord(t.store.embeddings, FamilyEmbeddingLocation, RecordKindEmbeddingLocationPut, id, *ordinal, payload)
		if err != nil {
			return nil, err
		}
		*references = append(*references, reference)
		(*ordinal)++
	}
	return locations, nil
}

func sortSegmentIDs(values []embeddingstorage.SegmentID) {
	for i := 1; i < len(values); i++ {
		for j := i; j > 0 && values[j] < values[j-1]; j-- {
			values[j], values[j-1] = values[j-1], values[j]
		}
	}
}

func (t *localTxn) applyEmbeddingMutations(revision uint64, locations []embeddingstorage.Location) {
	if t.embeddingSetPut != nil {
		t.store.applyEmbeddingSet(t.embeddingSetPut.Set, t.embeddingSetPut.Descriptor, revision)
	}
	if t.embeddingBatchPut == nil {
		return
	}
	t.store.applyEmbeddingBatch(*t.embeddingBatchProgress)
	for index, instance := range t.embeddingBatchPut.Instances {
		metadata := cloneEmbeddingInstance(instance)
		metadata.VectorFloat32LE = nil
		t.store.embeddingInstances[instance.ID] = embeddingInstanceRecord{Instance: metadata, BatchID: t.embeddingBatchPut.Batch.ID, Revision: revision}
		keys := t.store.embeddingInstanceKeys[instance.SetID]
		if keys == nil {
			keys = map[string]embeddingmodel.EmbeddingID{}
			t.store.embeddingInstanceKeys[instance.SetID] = keys
		}
		keys[instance.InstanceKey] = instance.ID
		t.store.embeddingMappings[instance.ID] = locations[index]
	}
}

func embeddingLocationMatchesReference(location embeddingLocationRecord, reference PreparedRecordReference) bool {
	return reference.Family == FamilyEmbeddingVector && reference.RecordKind == RecordKindEmbeddingVectorPut && reference.EntityID == string(location.EmbeddingID) && reference.Location.Segment == string(location.Location.SegmentID) && reference.Location.Offset == int64(location.Location.Slot) && reference.PayloadLength == location.VectorBytes && reference.PayloadSHA256 == strings.ToLower(location.VectorSHA256)
}

func (s *LocalStore) validateEmbeddingTransactionMappings(vectors map[string]PreparedRecordReference, mappings map[string]embeddingLocationRecord) error {
	if len(vectors) != len(mappings) {
		return fmt.Errorf("%w: committed embedding vectors and mappings differ", ErrInvalidRecord)
	}
	for id, vector := range vectors {
		mapping, ok := mappings[id]
		if !ok || !embeddingLocationMatchesReference(mapping, vector) {
			return fmt.Errorf("%w: committed embedding mapping does not match vector %s", ErrInvalidRecord, id)
		}
		descriptor, err := s.vectors.Descriptor(mapping.Location)
		if err != nil || descriptor.EmbeddingTypeID != mapping.EmbeddingTypeID || descriptor.EmbeddingTypeFingerprint != mapping.EmbeddingTypeFingerprint || descriptor.Dimensions != mapping.Dimensions {
			return fmt.Errorf("%w: committed embedding mapping type does not match vector %s", ErrInvalidRecord, id)
		}
		set, ok := s.embeddingSets[mapping.SetID]
		if !ok || string(set.EmbeddingTypeID) != mapping.EmbeddingTypeID || s.embeddingSetDescriptors[mapping.SetID] != descriptor {
			return fmt.Errorf("%w: committed embedding mapping type does not match set %s", ErrInvalidRecord, mapping.SetID)
		}
		fingerprint, err := embeddingFingerprintBytes(set.EmbeddingTypeFingerprint)
		if err != nil || fingerprint != mapping.EmbeddingTypeFingerprint {
			return fmt.Errorf("%w: committed embedding mapping fingerprint does not match set %s", ErrInvalidRecord, mapping.SetID)
		}
	}
	return nil
}
