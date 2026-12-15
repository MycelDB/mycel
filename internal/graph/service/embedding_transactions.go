package service

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	DefaultEmbeddingCommandBytes      = 4 * 1024 * 1024
	HardEmbeddingCommandBytes         = 8 * 1024 * 1024
	DefaultEmbeddingVectorsPerCommand = 256
	HardEmbeddingVectorsPerCommand    = 1024
	DefaultPendingEmbeddingProposals  = 8
	MaximumEmbeddingVectorBytes       = embeddingstorage.MaximumDimensions * embeddingstorage.ComponentWidthBytes
	EmbeddingReasonCommandBytes       = "EMBEDDING_COMMAND_BYTES_EXHAUSTED"
	EmbeddingReasonVectorCount        = "EMBEDDING_VECTOR_COUNT_EXHAUSTED"
	EmbeddingReasonVectorDimensions   = "EMBEDDING_VECTOR_DIMENSIONS_EXHAUSTED"
	EmbeddingReasonVectorBytes        = "EMBEDDING_VECTOR_BYTES_EXHAUSTED"
	EmbeddingReasonPendingProposals   = "EMBEDDING_PENDING_PROPOSALS_EXHAUSTED"
)

type embeddingChangeBatch struct {
	Version int                    `json:"version"`
	Events  []embeddingChangeEvent `json:"events"`
}

type embeddingChangeEvent struct {
	Operation     string                  `json:"operation"`
	SetID         embeddingmodel.SetID    `json:"set_id"`
	BatchID       embeddingmodel.BatchID  `json:"batch_id,omitempty"`
	State         embeddingmodel.SetState `json:"state,omitempty"`
	Generation    uint64                  `json:"generation,omitempty"`
	VectorCount   uint64                  `json:"vector_count,omitempty"`
	VectorBytes   uint64                  `json:"vector_bytes,omitempty"`
	ContentDigest string                  `json:"content_digest,omitempty"`
}

// EmbeddingAdmissionError is a stable pre-proposal rejection. It deliberately
// reports only bounded counts and never source values, raw vectors, or physical
// vector locations.
type EmbeddingAdmissionError struct {
	Reason string
	Limit  int64
	Actual int64
}

func (e *EmbeddingAdmissionError) Error() string {
	return fmt.Sprintf("embedding admission rejected: reason=%s limit=%d actual=%d", e.Reason, e.Limit, e.Actual)
}

func embeddingResourceExhausted(reason string, limit, actual int64) error {
	admission := &EmbeddingAdmissionError{Reason: reason, Limit: limit, Actual: actual}
	retry := "OPERATOR_ACTION"
	if reason == EmbeddingReasonPendingProposals {
		retry = "AFTER_STATE_CHANGE"
	}
	st := status.New(codes.ResourceExhausted, admission.Error())
	withDetails, err := st.WithDetails(&errdetails.ErrorInfo{Reason: reason, Domain: "myceldb.io", Metadata: map[string]string{"limit": strconv.FormatInt(limit, 10), "actual": strconv.FormatInt(actual, 10), "retry_disposition": retry}})
	if err != nil {
		return st.Err()
	}
	return withDetails.Err()
}

func recordHasEmbeddingMutation(record graphCommitRecord) bool {
	return record.EmbeddingSet != nil || len(record.EmbeddingSets) != 0 || record.EmbeddingBatch != nil || record.EmbeddingTypeDescriptor != nil || len(record.EmbeddingInstances) != 0
}

func embeddingSetMutations(record graphCommitRecord) ([]graphstorage.EmbeddingSetMutation, error) {
	if record.EmbeddingSet != nil && len(record.EmbeddingSets) != 0 {
		return nil, fmt.Errorf("%w: legacy and multi-set embedding mutations cannot be combined", ErrInvalidInput)
	}
	if record.EmbeddingSet != nil {
		if record.EmbeddingTypeDescriptor == nil {
			return nil, fmt.Errorf("%w: embedding set mutation requires its exact type descriptor", ErrInvalidInput)
		}
		return []graphstorage.EmbeddingSetMutation{{Set: *record.EmbeddingSet, Descriptor: *record.EmbeddingTypeDescriptor}}, nil
	}
	out := make([]graphstorage.EmbeddingSetMutation, len(record.EmbeddingSets))
	copy(out, record.EmbeddingSets)
	return out, nil
}

func validateEmbeddingCommitRecordShape(record graphCommitRecord) error {
	if !recordHasEmbeddingMutation(record) {
		return nil
	}
	if len(record.PutNodes) != 0 || len(record.NodePatches) != 0 || len(record.DeleteNodeIDs) != 0 || len(record.PutEdges) != 0 || len(record.DeleteEdgeIDs) != 0 || len(record.DependencyPublications) != 0 || len(record.SecurityMutations) != 0 || record.DomainSchema != nil || record.DeleteDomainSchema || record.ExpectedCatalogRevision != nil {
		return fmt.Errorf("%w: embedding mutations must use a bounded embedding-only transaction", ErrInvalidInput)
	}
	setMutations, err := embeddingSetMutations(record)
	if err != nil {
		return err
	}
	if len(setMutations) != 0 {
		if record.EmbeddingBatch == nil && len(record.EmbeddingInstances) != 0 {
			return fmt.Errorf("%w: embedding set mutations cannot include vectors without an atomic replacement batch", ErrInvalidInput)
		}
		seen := make(map[embeddingmodel.SetID]struct{}, len(setMutations))
		for _, mutation := range setMutations {
			value := mutation.Set
			if _, exists := seen[value.ID]; exists {
				return fmt.Errorf("%w: duplicate embedding set mutation", ErrInvalidInput)
			}
			seen[value.ID] = struct{}{}
			if err := value.ValidateMetadata(); err != nil {
				return fmt.Errorf("%w: %v", ErrInvalidInput, err)
			}
			fingerprint, err := hex.DecodeString(strings.TrimSpace(value.EmbeddingTypeFingerprint))
			if err != nil || len(fingerprint) != sha256.Size {
				return fmt.Errorf("%w: embedding type fingerprint must be a 32-byte hexadecimal digest", ErrInvalidInput)
			}
			var expectedFingerprint [32]byte
			copy(expectedFingerprint[:], fingerprint)
			if mutation.Descriptor.EmbeddingTypeID != string(value.EmbeddingTypeID) || mutation.Descriptor.EmbeddingTypeFingerprint != expectedFingerprint || mutation.Descriptor.Dimensions == 0 || mutation.Descriptor.Dimensions > embeddingstorage.MaximumDimensions {
				return fmt.Errorf("%w: embedding set type descriptor mismatch", ErrInvalidInput)
			}
			if value.CreateTime.IsZero() || value.UpdateTime.IsZero() || value.UpdateTime.Before(value.CreateTime) {
				return fmt.Errorf("%w: embedding set create and monotonic update times are required", ErrInvalidInput)
			}
			if strings.TrimSpace(value.SpaceID) != strings.TrimSpace(record.SpaceID) || strings.TrimSpace(value.DomainID) != strings.TrimSpace(record.DomainID) {
				return fmt.Errorf("%w: embedding set scope does not match transaction scope", ErrInvalidInput)
			}
		}
		if record.EmbeddingBatch == nil {
			return nil
		}
		if len(setMutations) > 2 {
			return fmt.Errorf("%w: atomic embedding replacement may mutate at most the target and prior publication", ErrInvalidInput)
		}
		foundTarget := false
		for _, mutation := range setMutations {
			if mutation.Set.ID == record.EmbeddingBatch.SetID {
				foundTarget = mutation.Set.State == embeddingmodel.SetStatePublished && mutation.Descriptor == *record.EmbeddingTypeDescriptor
			} else if mutation.Set.State != embeddingmodel.SetStateSuperseded {
				return fmt.Errorf("%w: atomic embedding replacement may only supersede the prior publication", ErrInvalidInput)
			}
		}
		if !foundTarget {
			return fmt.Errorf("%w: atomic embedding replacement requires a PUBLISHED target matching its batch", ErrInvalidInput)
		}
	}
	if record.EmbeddingBatch == nil || record.EmbeddingTypeDescriptor == nil || len(record.EmbeddingInstances) == 0 {
		return fmt.Errorf("%w: embedding batch, type descriptor, and vectors are required", ErrInvalidInput)
	}
	if _, err := uuid.Parse(string(record.EmbeddingBatch.ID)); err != nil {
		return fmt.Errorf("%w: embedding batch id must be a UUID", ErrInvalidInput)
	}
	if _, err := uuid.Parse(string(record.EmbeddingBatch.SetID)); err != nil {
		return fmt.Errorf("%w: embedding set id must be a UUID", ErrInvalidInput)
	}
	if record.EmbeddingBatch.ContentDigest == ([32]byte{}) || record.EmbeddingBatch.CreateTime.IsZero() {
		return fmt.Errorf("%w: embedding batch digest and create time are required", ErrInvalidInput)
	}
	if _, err := uuid.Parse(record.EmbeddingTypeDescriptor.EmbeddingTypeID); err != nil || record.EmbeddingTypeDescriptor.EmbeddingTypeFingerprint == ([32]byte{}) {
		return fmt.Errorf("%w: embedding type descriptor is invalid", ErrInvalidInput)
	}
	ids := make(map[embeddingmodel.EmbeddingID]struct{}, len(record.EmbeddingInstances))
	keys := make(map[string]struct{}, len(record.EmbeddingInstances))
	for _, instance := range record.EmbeddingInstances {
		if instance.SetID != record.EmbeddingBatch.SetID {
			return fmt.Errorf("%w: embedding instance belongs to a different set", ErrInvalidInput)
		}
		if err := instance.ValidateIdentity(); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidInput, err)
		}
		if _, exists := ids[instance.ID]; exists {
			return fmt.Errorf("%w: duplicate embedding id", ErrInvalidInput)
		}
		ids[instance.ID] = struct{}{}
		if _, exists := keys[instance.InstanceKey]; exists {
			return fmt.Errorf("%w: duplicate embedding instance key", ErrInvalidInput)
		}
		keys[instance.InstanceKey] = struct{}{}
		for offset := 0; offset+4 <= len(instance.VectorFloat32LE); offset += 4 {
			bits := binary.LittleEndian.Uint32(instance.VectorFloat32LE[offset : offset+4])
			if bits&0x7f800000 == 0x7f800000 {
				return fmt.Errorf("%w: embedding vectors must contain only finite Float32 values", ErrInvalidInput)
			}
		}
	}
	digest, err := embeddingmodel.CanonicalBatchDigest(record.EmbeddingBatch.SetID, record.EmbeddingInstances)
	if err != nil {
		return fmt.Errorf("%w: canonical embedding batch digest: %v", ErrInvalidInput, err)
	}
	if digest != record.EmbeddingBatch.ContentDigest {
		return fmt.Errorf("%w: embedding batch content digest mismatch", ErrEmbeddingConflict)
	}
	return nil
}

func embeddingChangeBatchPayload(record graphCommitRecord) ([]byte, error) {
	change := embeddingChangeBatch{Version: 2}
	if record.EmbeddingBatch != nil {
		event := embeddingChangeEvent{Operation: "BATCH_PUT", SetID: record.EmbeddingBatch.SetID, BatchID: record.EmbeddingBatch.ID, VectorCount: uint64(len(record.EmbeddingInstances)), ContentDigest: hex.EncodeToString(record.EmbeddingBatch.ContentDigest[:])}
		for _, instance := range record.EmbeddingInstances {
			event.VectorBytes += uint64(len(instance.VectorFloat32LE))
		}
		change.Events = append(change.Events, event)
	}
	mutations, err := embeddingSetMutations(record)
	if err != nil {
		return nil, err
	}
	for _, mutation := range mutations {
		value := mutation.Set
		event := embeddingChangeEvent{SetID: value.ID, State: value.State, Generation: value.Generation}
		switch value.State {
		case embeddingmodel.SetStateBuilding:
			event.Operation = "SET_CREATED"
		case embeddingmodel.SetStateReady:
			event.Operation = "SET_FINALIZED"
		case embeddingmodel.SetStatePublished:
			event.Operation = "SET_PUBLISHED"
		case embeddingmodel.SetStateSuperseded:
			event.Operation = "SET_SUPERSEDED"
		case embeddingmodel.SetStateAborted:
			event.Operation = "SET_ABORTED"
		case embeddingmodel.SetStateDeleted:
			event.Operation = "SET_DELETED"
		default:
			return nil, fmt.Errorf("unsupported embedding set state %q", value.State)
		}
		change.Events = append(change.Events, event)
	}
	if len(change.Events) == 0 {
		return nil, fmt.Errorf("embedding change batch has no logical mutation")
	}
	return json.Marshal(change)
}

func validateEmbeddingAdmission(record graphCommitRecord, commandLimit, vectorLimit int) error {
	if !recordHasEmbeddingMutation(record) {
		return nil
	}
	if err := validateEmbeddingCommitRecordShape(record); err != nil {
		return err
	}
	if vectorLimit > 0 && len(record.EmbeddingInstances) > vectorLimit {
		return embeddingResourceExhausted(EmbeddingReasonVectorCount, int64(vectorLimit), int64(len(record.EmbeddingInstances)))
	}
	if record.EmbeddingTypeDescriptor != nil {
		dimensions := record.EmbeddingTypeDescriptor.Dimensions
		if dimensions == 0 || dimensions > embeddingstorage.MaximumDimensions {
			return embeddingResourceExhausted(EmbeddingReasonVectorDimensions, embeddingstorage.MaximumDimensions, int64(dimensions))
		}
		expectedBytes := int(dimensions) * embeddingstorage.ComponentWidthBytes
		if expectedBytes > MaximumEmbeddingVectorBytes {
			return embeddingResourceExhausted(EmbeddingReasonVectorBytes, MaximumEmbeddingVectorBytes, int64(expectedBytes))
		}
		for _, instance := range record.EmbeddingInstances {
			if len(instance.VectorFloat32LE) != expectedBytes {
				return fmt.Errorf("%w: embedding vector has %d bytes; expected %d", ErrInvalidInput, len(instance.VectorFloat32LE), expectedBytes)
			}
		}
	}
	payload, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if commandLimit > 0 && len(payload) > commandLimit {
		return embeddingResourceExhausted(EmbeddingReasonCommandBytes, int64(commandLimit), int64(len(payload)))
	}
	return nil
}

func validateEmbeddingHardLimits(record graphCommitRecord) error {
	return validateEmbeddingAdmission(record, HardEmbeddingCommandBytes, HardEmbeddingVectorsPerCommand)
}

func (m *Module) beginEmbeddingProposal(partitionID uint32) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pendingEmbeddingProposals == nil {
		m.pendingEmbeddingProposals = map[uint32]int{}
	}
	pending := m.pendingEmbeddingProposals[partitionID]
	if pending >= DefaultPendingEmbeddingProposals {
		return embeddingResourceExhausted(EmbeddingReasonPendingProposals, DefaultPendingEmbeddingProposals, int64(pending+1))
	}
	m.pendingEmbeddingProposals[partitionID] = pending + 1
	return nil
}

func (m *Module) endEmbeddingProposal(partitionID uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pendingEmbeddingProposals[partitionID] <= 1 {
		delete(m.pendingEmbeddingProposals, partitionID)
		return
	}
	m.pendingEmbeddingProposals[partitionID]--
}

func (m *Module) proposeEmbeddingRaftCommand(ctx context.Context, cmd consensus.RaftCommand) (consensus.ProposalResult, error) {
	if err := m.beginEmbeddingProposal(cmd.PartitionID); err != nil {
		return consensus.ProposalResult{}, err
	}
	defer m.endEmbeddingProposal(cmd.PartitionID)
	return m.proposeGraphRaftCommand(ctx, cmd)
}

// CommitEmbeddingSetTransaction commits one create or lifecycle state change at
// the owning consistency-domain revision.
func (m *Module) CommitEmbeddingSetTransaction(ctx context.Context, value embeddingmodel.Set, descriptor embeddingstorage.TypeDescriptor, expectedDomainRevision uint64, commandID string) (uint64, error) {
	return m.CommitEmbeddingSetTransactions(ctx, []graphstorage.EmbeddingSetMutation{{Set: value, Descriptor: descriptor}}, expectedDomainRevision, commandID)
}

// CommitEmbeddingSetTransactions atomically commits a bounded group of set
// lifecycle changes. Publication uses this path to publish the replacement and
// supersede the previous current set at one domain revision.
func (m *Module) CommitEmbeddingSetTransactions(ctx context.Context, mutations []graphstorage.EmbeddingSetMutation, expectedDomainRevision uint64, commandID string) (uint64, error) {
	if len(mutations) == 0 {
		return 0, fmt.Errorf("at least one embedding set mutation is required")
	}
	spaceID := strings.TrimSpace(mutations[0].Set.SpaceID)
	domainID := strings.TrimSpace(mutations[0].Set.DomainID)
	for _, mutation := range mutations {
		if strings.TrimSpace(mutation.Set.SpaceID) != spaceID || strings.TrimSpace(mutation.Set.DomainID) != domainID {
			return 0, fmt.Errorf("embedding set mutations must belong to one consistency domain")
		}
	}
	return m.commitEmbeddingTransaction(ctx, graphCommitRecord{
		EmbeddingSets:  append([]graphstorage.EmbeddingSetMutation(nil), mutations...),
		SpaceID:        spaceID,
		DomainID:       domainID,
		BaseRevision:   int64(expectedDomainRevision),
		OperationCount: int32(len(mutations)),
	}, expectedDomainRevision, commandID)
}

// CommitEmbeddingReplacementTransaction atomically commits one single-vector
// finalized publication, its exact vector batch, and an optional supersession.
func (m *Module) CommitEmbeddingReplacementTransaction(ctx context.Context, mutations []graphstorage.EmbeddingSetMutation, batch embeddingmodel.Batch, descriptor embeddingstorage.TypeDescriptor, instance embeddingmodel.Instance, expectedDomainRevision uint64, commandID string) (uint64, error) {
	if len(mutations) == 0 {
		return 0, fmt.Errorf("atomic embedding replacement requires a publication mutation")
	}
	spaceID := strings.TrimSpace(mutations[0].Set.SpaceID)
	domainID := strings.TrimSpace(mutations[0].Set.DomainID)
	for _, mutation := range mutations {
		if strings.TrimSpace(mutation.Set.SpaceID) != spaceID || strings.TrimSpace(mutation.Set.DomainID) != domainID {
			return 0, fmt.Errorf("atomic embedding replacement mutations must belong to one consistency domain")
		}
	}
	return m.commitEmbeddingTransaction(ctx, graphCommitRecord{
		EmbeddingSets:           append([]graphstorage.EmbeddingSetMutation(nil), mutations...),
		EmbeddingBatch:          &batch,
		EmbeddingTypeDescriptor: &descriptor,
		EmbeddingInstances:      []embeddingmodel.Instance{instance},
		SpaceID:                 spaceID,
		DomainID:                domainID,
		BaseRevision:            int64(expectedDomainRevision),
		OperationCount:          int32(len(mutations) + 1),
	}, expectedDomainRevision, commandID)
}

// CommitEmbeddingBatchTransaction commits one bounded idempotent vector batch.
// Raft/WAL payloads contain logical identities and exact bytes, never physical
// segment or slot locations.
func (m *Module) CommitEmbeddingBatchTransaction(ctx context.Context, spaceID, domainID string, batch embeddingmodel.Batch, descriptor embeddingstorage.TypeDescriptor, instances []embeddingmodel.Instance, expectedDomainRevision uint64, commandID string) (embeddingmodel.BatchProgress, error) {
	record := graphCommitRecord{
		SpaceID:                 strings.TrimSpace(spaceID),
		DomainID:                strings.TrimSpace(domainID),
		BaseRevision:            int64(expectedDomainRevision),
		EmbeddingBatch:          &batch,
		EmbeddingTypeDescriptor: &descriptor,
		EmbeddingInstances:      instances,
	}
	if err := validateEmbeddingAdmission(record, DefaultEmbeddingCommandBytes, DefaultEmbeddingVectorsPerCommand); err != nil {
		return embeddingmodel.BatchProgress{}, mapEmbeddingCommitError(err)
	}
	store, err := m.store(ctx, record.SpaceID, record.DomainID)
	if err != nil {
		return embeddingmodel.BatchProgress{}, err
	}
	_, commandExisted, err := store.CommittedRevisionForCommand(ctx, strings.TrimSpace(commandID))
	if err != nil {
		return embeddingmodel.BatchProgress{}, mapStorageError(err)
	}
	_, err = m.commitEmbeddingTransaction(ctx, record, expectedDomainRevision, commandID)
	if err != nil {
		return embeddingmodel.BatchProgress{}, err
	}
	progress, err := store.GetEmbeddingBatchProgress(ctx, batch.SetID, batch.ID)
	if err != nil {
		return embeddingmodel.BatchProgress{}, mapStorageError(err)
	}
	_, commandCommitted, err := store.CommittedRevisionForCommand(ctx, strings.TrimSpace(commandID))
	if err != nil {
		return embeddingmodel.BatchProgress{}, mapStorageError(err)
	}
	progress.AlreadyCommitted = commandExisted || !commandCommitted
	return progress, nil
}

func (m *Module) commitEmbeddingTransaction(ctx context.Context, record graphCommitRecord, expectedDomainRevision uint64, commandID string) (uint64, error) {
	commandID = strings.TrimSpace(commandID)
	record.SpaceID = strings.TrimSpace(record.SpaceID)
	record.DomainID = strings.TrimSpace(record.DomainID)
	if commandID == "" || record.SpaceID == "" || record.DomainID == "" {
		return 0, fmt.Errorf("space_id, domain_id, and command_id are required")
	}
	domainID, err := uuid.Parse(record.DomainID)
	if err != nil || domainID == uuid.Nil {
		return 0, fmt.Errorf("domain_id must be a UUID")
	}
	record.Version = 2
	record.CommandID = commandID
	record.TransactionID = uuid.NewSHA1(uuid.NameSpaceURL, []byte("mycel:embedding-transaction:"+commandID)).String()
	record.CommittedAt = time.Now().UTC()
	record.RevisionFences = []graphstorage.RevisionFence{{Kind: "domain", ID: domainID, Revision: expectedDomainRevision}}
	if record.OperationCount == 0 {
		record.OperationCount = 1
	}
	if err := normalizeGraphCommitRecordDomain(&record); err != nil {
		return 0, mapEmbeddingCommitError(err)
	}
	if err := validateEmbeddingAdmission(record, DefaultEmbeddingCommandBytes, DefaultEmbeddingVectorsPerCommand); err != nil {
		return 0, mapEmbeddingCommitError(err)
	}
	store, err := m.store(ctx, record.SpaceID, record.DomainID)
	if err != nil {
		return 0, err
	}
	if m.raftGroups != nil {
		cmd, err := m.buildGraphCommitRaftCommand(record, m.raftPartitionCount, commandID)
		if err != nil {
			return 0, err
		}
		if len(cmd.Payload) > DefaultEmbeddingCommandBytes {
			return 0, embeddingResourceExhausted(EmbeddingReasonCommandBytes, DefaultEmbeddingCommandBytes, int64(len(cmd.Payload)))
		}
		if _, err := m.proposeEmbeddingRaftCommand(ctx, cmd); err != nil {
			return 0, mapEmbeddingCommitError(err)
		}
	} else if m.wal == nil {
		if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, record, commandID); err != nil {
			return 0, mapEmbeddingCommitError(err)
		}
	} else {
		payload, err := json.Marshal(record)
		if err != nil {
			return 0, err
		}
		if len(payload) > DefaultEmbeddingCommandBytes {
			return 0, embeddingResourceExhausted(EmbeddingReasonCommandBytes, DefaultEmbeddingCommandBytes, int64(len(payload)))
		}
		lsn, err := m.wal.Append(ctx, wal.PendingRecord{Type: recordTypeGraphCommit, SchemaVersion: 2, Encoding: wal.PayloadEncodingJSON, Payload: payload})
		if err != nil {
			return 0, err
		}
		if err := m.wal.Sync(ctx, lsn); err != nil {
			return 0, err
		}
		if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, record, commandID); err != nil {
			return 0, mapEmbeddingCommitError(err)
		}
		if err := m.markWALApplied(ctx, lsn); err != nil {
			return 0, err
		}
	}
	if record.EmbeddingBatch != nil {
		batch, err := store.GetEmbeddingBatch(ctx, record.EmbeddingBatch.SetID, record.EmbeddingBatch.ID)
		if err != nil {
			return 0, mapStorageError(err)
		}
		return batch.CommittedRevision, nil
	}
	revision, ok, err := store.CommittedRevisionForCommand(ctx, commandID)
	if err != nil {
		return 0, mapStorageError(err)
	}
	if !ok {
		return 0, fmt.Errorf("embedding command %q committed without a local transaction result", commandID)
	}
	return revision, nil
}

func mapEmbeddingCommitError(err error) error {
	if err == nil {
		return nil
	}
	if status.Code(err) == codes.ResourceExhausted || status.Code(err) == codes.InvalidArgument {
		return err
	}
	if errors.Is(err, ErrInvalidInput) || errors.Is(err, graphstorage.ErrInvalidRecord) || errors.Is(err, graphstorage.ErrUnsupported) {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if errors.Is(err, ErrConflict) || errors.Is(err, ErrRevisionFenceConflict) {
		return status.Error(codes.Aborted, "embedding domain revision precondition changed")
	}
	if errors.Is(err, ErrEmbeddingConflict) {
		return status.Error(codes.Aborted, "embedding batch or instance identity conflicts with committed content")
	}
	if errors.Is(err, graphstorage.ErrEmbeddingPublicationConflict) {
		return status.Error(codes.FailedPrecondition, "obsolete embedding publication")
	}
	if errors.Is(err, graphstorage.ErrEmbeddingQuota) {
		return status.Error(codes.ResourceExhausted, "embedding ingestion quota exceeded")
	}
	if errors.Is(err, ErrNotFound) {
		return status.Error(codes.FailedPrecondition, "embedding set is not available in the consistency domain")
	}
	return err
}
