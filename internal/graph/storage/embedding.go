package graphstorage

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
)

const (
	embeddingSetRecordVersion      = 1
	embeddingBatchRecordVersion    = 1
	embeddingLocationRecordVersion = 1
)

// EmbeddingSetMutation writes one complete logical embedding-set aggregate.
// Revision is assigned by the authoritative transaction substrate at commit.
type EmbeddingSetMutation struct {
	Set        embeddingmodel.Set              `json:"set"`
	Descriptor embeddingstorage.TypeDescriptor `json:"descriptor"`
}

// EmbeddingBatchMutation appends one idempotent logical batch and its exact
// Float32 vector bytes. Descriptor determines the homogeneous replica-local
// vector pool; physical locations are deliberately not supplied by callers.
type EmbeddingBatchMutation struct {
	Batch      embeddingmodel.Batch
	Descriptor embeddingstorage.TypeDescriptor
	Instances  []embeddingmodel.Instance
}

type embeddingSetRecord struct {
	Version    int                             `json:"version"`
	Set        embeddingmodel.Set              `json:"set"`
	Descriptor embeddingstorage.TypeDescriptor `json:"descriptor"`
}

type embeddingBatchRecord struct {
	Version  int                          `json:"version"`
	Progress embeddingmodel.BatchProgress `json:"progress"`
}

type embeddingLocationRecord struct {
	Version                  int                        `json:"version"`
	EmbeddingID              embeddingmodel.EmbeddingID `json:"embedding_id"`
	SetID                    embeddingmodel.SetID       `json:"set_id"`
	BatchID                  embeddingmodel.BatchID     `json:"batch_id"`
	Location                 embeddingstorage.Location  `json:"location"`
	EmbeddingTypeID          string                     `json:"embedding_type_id"`
	EmbeddingTypeFingerprint [32]byte                   `json:"embedding_type_fingerprint"`
	Dimensions               uint32                     `json:"dimensions"`
	VectorBytes              uint32                     `json:"vector_bytes"`
	VectorSHA256             string                     `json:"vector_sha256"`
}

func cloneEmbeddingSetValue(value embeddingmodel.Set) embeddingmodel.Set {
	value.Sources = append([]derivedmodel.SourceSnapshot(nil), value.Sources...)
	for index := range value.Sources {
		value.Sources[index].Fingerprint = append([]byte(nil), value.Sources[index].Fingerprint...)
	}
	value.SourcePreconditions = append([]derivedmodel.SourcePrecondition(nil), value.SourcePreconditions...)
	value.SourceFingerprint = append([]byte(nil), value.SourceFingerprint...)
	if value.ExpectedCount != nil {
		count := *value.ExpectedCount
		value.ExpectedCount = &count
	}
	return value
}

func cloneEmbeddingInstance(value embeddingmodel.Instance) embeddingmodel.Instance {
	if value.SourceSegment != nil {
		segment := *value.SourceSegment
		segment.Sources = append([]derivedmodel.DataRef(nil), segment.Sources...)
		segment.SourceFingerprint = append([]byte(nil), segment.SourceFingerprint...)
		value.SourceSegment = &segment
	}
	value.RepresentedSources = append([]derivedmodel.DataRef(nil), value.RepresentedSources...)
	value.VectorFloat32LE = append([]byte(nil), value.VectorFloat32LE...)
	return value
}

func cloneEmbeddingBatch(value embeddingmodel.Batch) embeddingmodel.Batch { return value }

func embeddingSetIdentity(value embeddingmodel.Set) string {
	return embeddingPublicationIdentity(value) + fmt.Sprintf("\x00%d", value.Generation)
}

func embeddingPublicationIdentity(value embeddingmodel.Set) string {
	return string(value.Owner.EntityKind) + "\x00" + strings.TrimSpace(value.Owner.EntityID) + "\x00" + string(value.DefinitionVersionID)
}

func embeddingFingerprintBytes(value string) ([32]byte, error) {
	var out [32]byte
	raw, err := hex.DecodeString(strings.TrimSpace(value))
	if err != nil || len(raw) != len(out) {
		return out, errors.New("embedding type fingerprint must be a 32-byte hexadecimal digest")
	}
	copy(out[:], raw)
	return out, nil
}

func validateEmbeddingSetReplacement(current, next embeddingmodel.Set) error {
	if current.ID != next.ID || current.SpaceID != next.SpaceID || current.DomainID != next.DomainID || current.Owner != next.Owner || current.DefinitionVersionID != next.DefinitionVersionID || current.EmbeddingTypeID != next.EmbeddingTypeID || current.EmbeddingTypeFingerprint != next.EmbeddingTypeFingerprint || current.Generation != next.Generation || current.Origin != next.Origin || current.WorkEpochID != next.WorkEpochID || current.CreateTime != next.CreateTime || current.MaximumVectorBytes != next.MaximumVectorBytes || current.PublicationBaseSetID != next.PublicationBaseSetID || current.PublicationBaseRevision != next.PublicationBaseRevision || !reflect.DeepEqual(current.Sources, next.Sources) || !reflect.DeepEqual(current.SourcePreconditions, next.SourcePreconditions) || !reflect.DeepEqual(current.SourceFingerprint, next.SourceFingerprint) || !reflect.DeepEqual(current.ExpectedCount, next.ExpectedCount) {
		return fmt.Errorf("%w: immutable embedding set metadata changed", ErrConflict)
	}
	if current.State == next.State {
		return fmt.Errorf("%w: embedding set state is already %s", ErrEmbeddingEntityConflict, current.State)
	}
	if err := embeddingmodel.ValidateStateTransition(current.State, next.State); err != nil {
		return fmt.Errorf("%w: %v", ErrConflict, err)
	}
	if current.EmbeddingCount != next.EmbeddingCount || current.VectorBytes != next.VectorBytes || current.CommittedBatchCount != next.CommittedBatchCount {
		return fmt.Errorf("%w: embedding set contents may change only through vector batch transactions", ErrConflict)
	}
	if current.SetDigest != next.SetDigest && !(current.State == embeddingmodel.SetStateBuilding && next.State == embeddingmodel.SetStateReady && current.SetDigest == ([32]byte{}) && next.SetDigest != ([32]byte{})) {
		return fmt.Errorf("%w: embedding set digest may be assigned only during finalization", ErrConflict)
	}
	if next.UpdateTime.Before(current.UpdateTime) {
		return fmt.Errorf("%w: embedding set update time moved backwards", ErrConflict)
	}
	return nil
}

func encodeEmbeddingSet(value embeddingmodel.Set, descriptor embeddingstorage.TypeDescriptor) ([]byte, error) {
	return json.Marshal(embeddingSetRecord{Version: embeddingSetRecordVersion, Set: value, Descriptor: descriptor})
}

func decodeEmbeddingSet(payload []byte) (embeddingmodel.Set, embeddingstorage.TypeDescriptor, error) {
	var record embeddingSetRecord
	if err := json.Unmarshal(payload, &record); err != nil {
		return embeddingmodel.Set{}, embeddingstorage.TypeDescriptor{}, fmt.Errorf("%w: decode embedding set: %v", ErrInvalidRecord, err)
	}
	if record.Version != embeddingSetRecordVersion {
		return embeddingmodel.Set{}, embeddingstorage.TypeDescriptor{}, fmt.Errorf("%w: unsupported embedding set record version %d", ErrUnsupported, record.Version)
	}
	if err := record.Set.ValidateMetadata(); err != nil {
		return embeddingmodel.Set{}, embeddingstorage.TypeDescriptor{}, fmt.Errorf("%w: invalid embedding set: %v", ErrInvalidRecord, err)
	}
	fingerprint, err := embeddingFingerprintBytes(record.Set.EmbeddingTypeFingerprint)
	if err != nil || record.Descriptor.EmbeddingTypeID != string(record.Set.EmbeddingTypeID) || record.Descriptor.EmbeddingTypeFingerprint != fingerprint || record.Descriptor.Dimensions == 0 || record.Descriptor.Dimensions > embeddingstorage.MaximumDimensions {
		return embeddingmodel.Set{}, embeddingstorage.TypeDescriptor{}, fmt.Errorf("%w: embedding set type descriptor mismatch", ErrInvalidRecord)
	}
	return record.Set, record.Descriptor, nil
}

func encodeEmbeddingBatch(value embeddingmodel.BatchProgress) ([]byte, error) {
	return json.Marshal(embeddingBatchRecord{Version: embeddingBatchRecordVersion, Progress: value})
}

func decodeEmbeddingBatch(payload []byte) (embeddingmodel.BatchProgress, error) {
	var record embeddingBatchRecord
	if err := json.Unmarshal(payload, &record); err != nil {
		return embeddingmodel.BatchProgress{}, fmt.Errorf("%w: decode embedding batch: %v", ErrInvalidRecord, err)
	}
	if record.Version != embeddingBatchRecordVersion {
		return embeddingmodel.BatchProgress{}, fmt.Errorf("%w: unsupported embedding batch record version %d", ErrUnsupported, record.Version)
	}
	value := record.Progress.Batch
	if _, err := uuid.Parse(string(value.ID)); err != nil {
		return embeddingmodel.BatchProgress{}, fmt.Errorf("%w: embedding batch id must be a UUID", ErrInvalidRecord)
	}
	if _, err := uuid.Parse(string(value.SetID)); err != nil || value.ContentDigest == ([32]byte{}) || value.CommittedRevision == 0 || record.Progress.CommittedBatchCount == 0 || record.Progress.CommittedVectorCount < value.VectorCount || record.Progress.CommittedVectorBytes < value.VectorBytes || record.Progress.AlreadyCommitted {
		return embeddingmodel.BatchProgress{}, fmt.Errorf("%w: invalid embedding batch progress", ErrInvalidRecord)
	}
	return record.Progress, nil
}

func encodeEmbeddingInstance(value embeddingmodel.Instance) ([]byte, error) {
	value = cloneEmbeddingInstance(value)
	value.VectorFloat32LE = nil
	return json.Marshal(value)
}

func decodeEmbeddingInstance(payload []byte) (embeddingmodel.Instance, error) {
	var value embeddingmodel.Instance
	if err := json.Unmarshal(payload, &value); err != nil {
		return embeddingmodel.Instance{}, fmt.Errorf("%w: decode embedding instance: %v", ErrInvalidRecord, err)
	}
	if err := value.ValidateIdentity(); err != nil || len(value.VectorFloat32LE) != 0 {
		return embeddingmodel.Instance{}, fmt.Errorf("%w: invalid embedding instance metadata", ErrInvalidRecord)
	}
	return value, nil
}

func encodeEmbeddingLocation(value embeddingLocationRecord) ([]byte, error) {
	return json.Marshal(value)
}

func decodeEmbeddingLocation(payload []byte) (embeddingLocationRecord, error) {
	var value embeddingLocationRecord
	if err := json.Unmarshal(payload, &value); err != nil {
		return embeddingLocationRecord{}, fmt.Errorf("%w: decode embedding location: %v", ErrInvalidRecord, err)
	}
	if value.Version != embeddingLocationRecordVersion || value.EmbeddingTypeFingerprint == ([32]byte{}) || value.Dimensions == 0 || value.Dimensions > embeddingstorage.MaximumDimensions || value.VectorBytes != value.Dimensions*embeddingstorage.ComponentWidthBytes || len(value.VectorSHA256) != 64 {
		return embeddingLocationRecord{}, fmt.Errorf("%w: invalid embedding location record", ErrInvalidRecord)
	}
	if _, err := uuid.Parse(string(value.EmbeddingID)); err != nil {
		return embeddingLocationRecord{}, fmt.Errorf("%w: invalid embedding location identity", ErrInvalidRecord)
	}
	if _, err := uuid.Parse(string(value.SetID)); err != nil {
		return embeddingLocationRecord{}, fmt.Errorf("%w: invalid embedding location set identity", ErrInvalidRecord)
	}
	if _, err := uuid.Parse(string(value.BatchID)); err != nil {
		return embeddingLocationRecord{}, fmt.Errorf("%w: invalid embedding location batch identity", ErrInvalidRecord)
	}
	if _, err := uuid.Parse(string(value.Location.SegmentID)); err != nil {
		return embeddingLocationRecord{}, fmt.Errorf("%w: invalid embedding location segment identity", ErrInvalidRecord)
	}
	if _, err := uuid.Parse(value.EmbeddingTypeID); err != nil {
		return embeddingLocationRecord{}, fmt.Errorf("%w: invalid embedding location type identity", ErrInvalidRecord)
	}
	return value, nil
}

func (s *LocalStore) replayEmbeddingSegmentFrom(path string, offset int64, commitRevision map[uuid.UUID]uint64) error {
	return scanSegmentFromFilter(path, SegmentKindEmbedding, s.encryption, offset, func(header recordHeader) bool {
		_, ok := commitRevision[header.txnID]
		return ok
	}, func(record scannedRecord) error {
		revision := commitRevision[record.header.txnID]
		envelope, wrapped, err := decodePreparedRecord(record.payload)
		if err != nil {
			return err
		}
		if !wrapped {
			return fmt.Errorf("%w: embedding family record is not prepared", ErrInvalidRecord)
		}
		switch record.header.kind {
		case RecordKindEmbeddingSetPut:
			value, descriptor, err := decodeEmbeddingSet(envelope.Payload)
			if err != nil {
				return err
			}
			if record.header.entityID.String() != string(value.ID) {
				return fmt.Errorf("%w: embedding set record identity mismatch", ErrInvalidRecord)
			}
			if value.Revision != revision {
				return fmt.Errorf("%w: embedding set revision mismatch", ErrInvalidRecord)
			}
			s.applyEmbeddingSet(value, descriptor, revision)
		case RecordKindEmbeddingBatchPut:
			progress, err := decodeEmbeddingBatch(envelope.Payload)
			if err != nil {
				return err
			}
			if record.header.entityID.String() != string(progress.Batch.ID) {
				return fmt.Errorf("%w: embedding batch record identity mismatch", ErrInvalidRecord)
			}
			if progress.Batch.CommittedRevision != revision {
				return fmt.Errorf("%w: embedding batch revision mismatch", ErrInvalidRecord)
			}
			s.applyEmbeddingBatch(progress)
		case RecordKindEmbeddingInstancePut:
			value, err := decodeEmbeddingInstance(envelope.Payload)
			if err != nil {
				return err
			}
			if record.header.entityID.String() != string(value.ID) {
				return fmt.Errorf("%w: embedding instance record identity mismatch", ErrInvalidRecord)
			}
			s.embeddingInstances[value.ID] = embeddingInstanceRecord{Instance: value, Revision: revision}
			keys := s.embeddingInstanceKeys[value.SetID]
			if keys == nil {
				keys = map[string]embeddingmodel.EmbeddingID{}
				s.embeddingInstanceKeys[value.SetID] = keys
			}
			keys[value.InstanceKey] = value.ID
		case RecordKindEmbeddingLocationPut:
			value, err := decodeEmbeddingLocation(envelope.Payload)
			if err != nil {
				return err
			}
			if record.header.entityID.String() != string(value.EmbeddingID) {
				return fmt.Errorf("%w: embedding mapping record identity mismatch", ErrInvalidRecord)
			}
			if override, ok := s.vectorMappingOverrides[value.EmbeddingID]; ok {
				if override.VectorSHA256 != value.VectorSHA256 {
					return fmt.Errorf("%w: embedding mapping override checksum mismatch", ErrInvalidRecord)
				}
				value.Location = override.Location
			}
			physicalDescriptor, err := s.vectors.Descriptor(value.Location)
			if err != nil || physicalDescriptor.EmbeddingTypeID != value.EmbeddingTypeID || physicalDescriptor.EmbeddingTypeFingerprint != value.EmbeddingTypeFingerprint || physicalDescriptor.Dimensions != value.Dimensions {
				return fmt.Errorf("%w: embedding mapping type does not match its vector segment", ErrInvalidRecord)
			}
			set, ok := s.embeddingSets[value.SetID]
			if !ok || string(set.EmbeddingTypeID) != value.EmbeddingTypeID || s.embeddingSetDescriptors[value.SetID] != physicalDescriptor {
				return fmt.Errorf("%w: embedding mapping type does not match its set", ErrInvalidRecord)
			}
			fingerprint, err := embeddingFingerprintBytes(set.EmbeddingTypeFingerprint)
			if err != nil || fingerprint != value.EmbeddingTypeFingerprint {
				return fmt.Errorf("%w: embedding mapping fingerprint does not match its set", ErrInvalidRecord)
			}
			record, ok := s.embeddingInstances[value.EmbeddingID]
			if !ok || record.Instance.SetID != value.SetID {
				return fmt.Errorf("%w: embedding mapping does not match its instance", ErrInvalidRecord)
			}
			batch, ok := s.embeddingBatches[value.SetID][value.BatchID]
			if !ok || batch.CommittedRevision != revision {
				return fmt.Errorf("%w: embedding mapping does not match its batch", ErrInvalidRecord)
			}
			record.BatchID = value.BatchID
			s.embeddingInstances[value.EmbeddingID] = record
			s.embeddingMappings[value.EmbeddingID] = value.Location
			s.embeddingMappingSHA256[value.EmbeddingID] = value.VectorSHA256
		default:
			return fmt.Errorf("%w: unsupported embedding record kind %d", ErrInvalidRecord, record.header.kind)
		}
		return nil
	})
}

func (s *LocalStore) applyEmbeddingSet(value embeddingmodel.Set, descriptor embeddingstorage.TypeDescriptor, revision uint64) {
	value = cloneEmbeddingSetValue(value)
	s.embeddingSets[value.ID] = value
	s.embeddingSetHistory[value.ID] = append(s.embeddingSetHistory[value.ID], embeddingSetVersion{Revision: revision, Set: value})
	s.embeddingSetModRev[value.ID] = revision
	s.embeddingSetIdentity[embeddingSetIdentity(value)] = value.ID
	s.embeddingSetDescriptors[value.ID] = descriptor
}

func (s *LocalStore) applyEmbeddingBatch(progress embeddingmodel.BatchProgress) {
	value := progress.Batch
	batches := s.embeddingBatches[value.SetID]
	if batches == nil {
		batches = map[embeddingmodel.BatchID]embeddingmodel.Batch{}
		s.embeddingBatches[value.SetID] = batches
	}
	batches[value.ID] = cloneEmbeddingBatch(value)
	progressBySet := s.embeddingBatchProgress[value.SetID]
	if progressBySet == nil {
		progressBySet = map[embeddingmodel.BatchID]embeddingmodel.BatchProgress{}
		s.embeddingBatchProgress[value.SetID] = progressBySet
	}
	progress.Batch = cloneEmbeddingBatch(progress.Batch)
	progressBySet[value.ID] = progress
}

func (s *LocalStore) GetEmbeddingSet(ctx context.Context, id embeddingmodel.SetID) (embeddingmodel.Set, error) {
	return s.GetEmbeddingSetAt(ctx, id, 0)
}

// GetEmbeddingSetAt resolves one logical set at an exact retained domain
// revision. Revision zero selects the latest committed value.
func (s *LocalStore) GetEmbeddingSetAt(ctx context.Context, id embeddingmodel.SetID, revision uint64) (embeddingmodel.Set, error) {
	if err := ctx.Err(); err != nil {
		return embeddingmodel.Set{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return embeddingmodel.Set{}, err
	}
	if revision == 0 {
		value, ok := s.embeddingSets[id]
		if !ok {
			return embeddingmodel.Set{}, ErrNotFound
		}
		return cloneEmbeddingSetValue(value), nil
	}
	if err := s.snapshotRevisionErrorLocked(revision); err != nil {
		return embeddingmodel.Set{}, err
	}
	if revision > s.revision {
		return embeddingmodel.Set{}, ErrNotFound
	}
	versions := s.embeddingSetHistory[id]
	index := sort.Search(len(versions), func(index int) bool { return versions[index].Revision > revision }) - 1
	if index < 0 {
		return embeddingmodel.Set{}, ErrNotFound
	}
	return cloneEmbeddingSetValue(versions[index].Set), nil
}

func (s *LocalStore) GetEmbeddingSetDescriptor(ctx context.Context, id embeddingmodel.SetID) (embeddingstorage.TypeDescriptor, error) {
	if err := ctx.Err(); err != nil {
		return embeddingstorage.TypeDescriptor{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return embeddingstorage.TypeDescriptor{}, err
	}
	value, ok := s.embeddingSetDescriptors[id]
	if !ok {
		return embeddingstorage.TypeDescriptor{}, ErrNotFound
	}
	return value, nil
}

// ListEmbeddingSetsAt returns the retained set aggregates visible at one domain
// revision in stable identity order. Revision zero selects the latest state.
func (s *LocalStore) ListEmbeddingSetsAt(ctx context.Context, revision uint64) ([]embeddingmodel.Set, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, err
	}
	if revision != 0 {
		if err := s.snapshotRevisionErrorLocked(revision); err != nil {
			return nil, err
		}
		if revision > s.revision {
			return nil, ErrNotFound
		}
	}
	out := make([]embeddingmodel.Set, 0, len(s.embeddingSets))
	for id, current := range s.embeddingSets {
		value := current
		if revision != 0 {
			versions := s.embeddingSetHistory[id]
			index := sort.Search(len(versions), func(index int) bool { return versions[index].Revision > revision }) - 1
			if index < 0 {
				continue
			}
			value = versions[index].Set
		}
		out = append(out, cloneEmbeddingSetValue(value))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (s *LocalStore) GetEmbeddingBatch(ctx context.Context, setID embeddingmodel.SetID, batchID embeddingmodel.BatchID) (embeddingmodel.Batch, error) {
	if err := ctx.Err(); err != nil {
		return embeddingmodel.Batch{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return embeddingmodel.Batch{}, err
	}
	value, ok := s.embeddingBatches[setID][batchID]
	if !ok {
		return embeddingmodel.Batch{}, ErrNotFound
	}
	return cloneEmbeddingBatch(value), nil
}

func (s *LocalStore) GetEmbeddingBatchProgress(ctx context.Context, setID embeddingmodel.SetID, batchID embeddingmodel.BatchID) (embeddingmodel.BatchProgress, error) {
	if err := ctx.Err(); err != nil {
		return embeddingmodel.BatchProgress{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return embeddingmodel.BatchProgress{}, err
	}
	value, ok := s.embeddingBatchProgress[setID][batchID]
	if !ok {
		return embeddingmodel.BatchProgress{}, ErrNotFound
	}
	value.Batch = cloneEmbeddingBatch(value.Batch)
	return value, nil
}

func (s *LocalStore) GetEmbeddingInstance(ctx context.Context, id embeddingmodel.EmbeddingID) (embeddingmodel.Instance, uint64, error) {
	if err := ctx.Err(); err != nil {
		return embeddingmodel.Instance{}, 0, err
	}
	s.mu.RLock()
	if err := s.ensureReady(); err != nil {
		s.mu.RUnlock()
		return embeddingmodel.Instance{}, 0, err
	}
	record, ok := s.embeddingInstances[id]
	location, mapped := s.embeddingMappings[id]
	if !ok || !mapped {
		s.mu.RUnlock()
		return embeddingmodel.Instance{}, 0, ErrNotFound
	}
	vector, err := s.vectors.Read(location)
	s.mu.RUnlock()
	if err != nil {
		return embeddingmodel.Instance{}, 0, fmt.Errorf("%w: read committed embedding vector: %v", ErrInvalidRecord, err)
	}
	instance := cloneEmbeddingInstance(record.Instance)
	instance.VectorFloat32LE = vector
	return instance, record.Revision, nil
}

// HasAuthoritativeEmbeddingData reports whether this consistency domain has any
// committed embedding metadata or mappings that must participate in snapshots.
func (s *LocalStore) HasAuthoritativeEmbeddingData(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return false, err
	}
	return len(s.embeddingSets) != 0 || len(s.embeddingBatches) != 0 || len(s.embeddingInstances) != 0 || len(s.embeddingMappings) != 0, nil
}

// NewEmbeddingReadHandle pins the currently committed logical mapping table at
// one domain revision. Replica-local locations remain encapsulated by the
// returned handle and are never part of public or Raft contracts.
func (s *LocalStore) NewEmbeddingReadHandle(ctx context.Context) (*embeddingstorage.ReadHandle, error) {
	return s.NewEmbeddingReadHandleAt(ctx, 0)
}

// NewEmbeddingReadHandleAt pins authoritative vectors visible at one retained
// domain revision. Embedding identities and bytes are immutable after commit,
// so compaction may supply the current physical location while the revision
// filter preserves the historical logical mapping.
func (s *LocalStore) NewEmbeddingReadHandleAt(ctx context.Context, revision uint64) (*embeddingstorage.ReadHandle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, err
	}
	if revision == 0 {
		revision = s.revision
	} else {
		if err := s.snapshotRevisionErrorLocked(revision); err != nil {
			return nil, err
		}
		if revision > s.revision {
			return nil, ErrNotFound
		}
	}
	if revision == 0 {
		return nil, ErrNotFound
	}
	mappings := make(map[embeddingmodel.EmbeddingID]embeddingstorage.Location, len(s.embeddingMappings))
	for id, location := range s.embeddingMappings {
		record, ok := s.embeddingInstances[id]
		if ok && record.Revision <= revision {
			mappings[id] = location
		}
	}
	return s.vectors.NewReadHandle(revision, mappings)
}

func (s *LocalStore) EmbeddingMappings(ctx context.Context) (map[embeddingmodel.EmbeddingID]embeddingstorage.Location, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, 0, err
	}
	out := make(map[embeddingmodel.EmbeddingID]embeddingstorage.Location, len(s.embeddingMappings))
	for id, location := range s.embeddingMappings {
		out[id] = location
	}
	return out, s.revision, nil
}

func (s *LocalStore) ListEmbeddingInstanceIDsAt(ctx context.Context, setID embeddingmodel.SetID, revision uint64) ([]embeddingmodel.EmbeddingID, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, err
	}
	if revision != 0 {
		if err := s.snapshotRevisionErrorLocked(revision); err != nil {
			return nil, err
		}
		if revision > s.revision {
			return nil, ErrNotFound
		}
	}
	ids := make([]embeddingmodel.EmbeddingID, 0)
	for id, record := range s.embeddingInstances {
		if record.Instance.SetID == setID && (revision == 0 || record.Revision <= revision) {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

func (s *LocalStore) ListEmbeddingInstances(ctx context.Context, setID embeddingmodel.SetID) ([]embeddingmodel.Instance, error) {
	return s.ListEmbeddingInstancesAt(ctx, setID, 0)
}

func (s *LocalStore) ListEmbeddingInstancesAt(ctx context.Context, setID embeddingmodel.SetID, revision uint64) ([]embeddingmodel.Instance, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	if err := s.ensureReady(); err != nil {
		s.mu.RUnlock()
		return nil, err
	}
	if revision != 0 {
		if err := s.snapshotRevisionErrorLocked(revision); err != nil {
			s.mu.RUnlock()
			return nil, err
		}
		if revision > s.revision {
			s.mu.RUnlock()
			return nil, ErrNotFound
		}
	}
	ids := make([]embeddingmodel.EmbeddingID, 0)
	for id, record := range s.embeddingInstances {
		if record.Instance.SetID == setID && (revision == 0 || record.Revision <= revision) {
			ids = append(ids, id)
		}
	}
	s.mu.RUnlock()
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make([]embeddingmodel.Instance, 0, len(ids))
	for _, id := range ids {
		value, committedRevision, err := s.GetEmbeddingInstance(ctx, id)
		if err != nil {
			return nil, err
		}
		if revision == 0 || committedRevision <= revision {
			out = append(out, value)
		}
	}
	return out, nil
}

func isEmbeddingPreparedFamily(family FamilyKind) bool {
	switch family {
	case FamilyEmbeddingSet, FamilyEmbeddingBatch, FamilyEmbeddingInstance, FamilyEmbeddingVector, FamilyEmbeddingLocation:
		return true
	default:
		return false
	}
}

func vectorPreparedReference(id embeddingmodel.EmbeddingID, ordinal uint32, location embeddingstorage.Location, vector []byte) PreparedRecordReference {
	return PreparedRecordReference{
		Family:        FamilyEmbeddingVector,
		RecordKind:    RecordKindEmbeddingVectorPut,
		Ordinal:       ordinal,
		EntityID:      string(id),
		Location:      RecordLocation{Segment: string(location.SegmentID), Offset: int64(location.Slot), Length: uint32(len(vector))},
		PayloadLength: uint32(len(vector)),
		PayloadSHA256: sha256Hex(vector),
	}
}

func (s *LocalStore) validateCommittedVectorReference(reference PreparedRecordReference) ([]byte, error) {
	location := embeddingstorage.Location{SegmentID: embeddingstorage.SegmentID(reference.Location.Segment), Slot: uint64(reference.Location.Offset)}
	if override, ok := s.vectorMappingOverrides[embeddingmodel.EmbeddingID(reference.EntityID)]; ok {
		if override.VectorSHA256 != reference.PayloadSHA256 {
			return nil, fmt.Errorf("%w: committed vector mapping override checksum mismatch", ErrInvalidRecord)
		}
		location = override.Location
	}
	vector, err := s.vectors.Read(location)
	if err != nil {
		return nil, err
	}
	if uint32(len(vector)) != reference.PayloadLength || reference.Location.Length != reference.PayloadLength || sha256Hex(vector) != reference.PayloadSHA256 {
		return nil, fmt.Errorf("%w: committed vector payload checksum mismatch", ErrInvalidRecord)
	}
	return vector, nil
}
