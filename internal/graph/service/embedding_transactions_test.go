package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	walstore "github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func serviceEmbeddingFixture(t *testing.T) (embeddingmodel.Set, embeddingstorage.TypeDescriptor, embeddingmodel.Batch, []embeddingmodel.Instance) {
	t.Helper()
	fingerprint := sha256.Sum256([]byte("service-phase-4-type"))
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	set := embeddingmodel.Set{
		ID:                       embeddingmodel.SetID(uuid.NewString()),
		SpaceID:                  uuid.NewString(),
		DomainID:                 uuid.NewString(),
		Owner:                    embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString()},
		DefinitionVersionID:      definitionmodel.VersionID(uuid.NewString()),
		EmbeddingTypeID:          catalogmodel.EmbeddingTypeID(uuid.NewString()),
		EmbeddingTypeFingerprint: hex.EncodeToString(fingerprint[:]),
		Generation:               1,
		State:                    embeddingmodel.SetStateBuilding,
		Origin:                   embeddingmodel.SetOriginCallerUpload,
		CreateTime:               now,
		UpdateTime:               now,
	}
	descriptor := embeddingstorage.TypeDescriptor{EmbeddingTypeID: string(set.EmbeddingTypeID), EmbeddingTypeFingerprint: fingerprint, Dimensions: 2}
	instances := []embeddingmodel.Instance{
		{ID: embeddingmodel.EmbeddingID(uuid.NewString()), SetID: set.ID, InstanceKey: "first", VectorFloat32LE: []byte{0, 0, 0, 128, 1, 0, 0, 0}},
		{ID: embeddingmodel.EmbeddingID(uuid.NewString()), SetID: set.ID, InstanceKey: "second", VectorFloat32LE: []byte{0, 0, 128, 63, 0, 0, 0, 0}},
	}
	digest, err := embeddingmodel.CanonicalBatchDigest(set.ID, instances)
	if err != nil {
		t.Fatal(err)
	}
	batch := embeddingmodel.Batch{ID: embeddingmodel.BatchID(uuid.NewString()), SetID: set.ID, ContentDigest: digest, CreateTime: now.Add(time.Minute)}
	return set, descriptor, batch, instances
}

func embeddingSetRecord(set embeddingmodel.Set, descriptor embeddingstorage.TypeDescriptor, commandID string) graphCommitRecord {
	return graphCommitRecord{
		Version:                 2,
		CommandID:               commandID,
		TransactionID:           uuid.NewSHA1(uuid.NameSpaceURL, []byte(commandID)).String(),
		CommittedAt:             set.CreateTime,
		SpaceID:                 set.SpaceID,
		DomainID:                set.DomainID,
		RevisionFences:          []graphstorage.RevisionFence{{Kind: "domain", ID: uuid.MustParse(set.DomainID), Revision: 0}},
		EmbeddingSet:            &set,
		EmbeddingTypeDescriptor: &descriptor,
		OperationCount:          1,
	}
}

func embeddingBatchRecord(set embeddingmodel.Set, descriptor embeddingstorage.TypeDescriptor, batch embeddingmodel.Batch, instances []embeddingmodel.Instance, commandID string) graphCommitRecord {
	return graphCommitRecord{
		Version:                 2,
		CommandID:               commandID,
		TransactionID:           uuid.NewSHA1(uuid.NameSpaceURL, []byte(commandID)).String(),
		CommittedAt:             batch.CreateTime,
		SpaceID:                 set.SpaceID,
		DomainID:                set.DomainID,
		BaseRevision:            1,
		RevisionFences:          []graphstorage.RevisionFence{{Kind: "domain", ID: uuid.MustParse(set.DomainID), Revision: 1}},
		EmbeddingBatch:          &batch,
		EmbeddingTypeDescriptor: &descriptor,
		EmbeddingInstances:      instances,
		OperationCount:          1,
	}
}

func TestDirectWALAndRaftEmbeddingBatchesProduceEquivalentLogicalState(t *testing.T) {
	ctx := context.Background()
	set, descriptor, batch, instances := serviceEmbeddingFixture(t)
	setRecord := embeddingSetRecord(set, descriptor, "embedding-equivalence-set")
	batchRecord := embeddingBatchRecord(set, descriptor, batch, instances, "embedding-equivalence-batch")

	direct := newTestGraphRaftModule(t, ctx, t.TempDir())
	if _, _, _, err := direct.applyGraphCommitRecordCommand(ctx, setRecord, setRecord.CommandID); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := direct.applyGraphCommitRecordCommand(ctx, batchRecord, batchRecord.CommandID); err != nil {
		t.Fatal(err)
	}

	walModule := newTestGraphRaftModule(t, ctx, t.TempDir())
	for index, record := range []graphCommitRecord{setRecord, batchRecord} {
		payload, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		if err := walModule.applyGraphCommit(ctx, walstore.Record{Type: recordTypeGraphCommit, Payload: payload, LSN: walstore.LSN(index + 1), Timestamp: record.CommittedAt}); err != nil {
			t.Fatal(err)
		}
	}

	raftModule := newTestGraphRaftModule(t, ctx, t.TempDir())
	for index, record := range []graphCommitRecord{setRecord, batchRecord} {
		command, err := raftModule.buildGraphCommitRaftCommand(record, 1, record.CommandID)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(command.Payload), "segment_id") || strings.Contains(string(command.Payload), `"slot"`) || strings.Contains(string(command.Payload), "location") {
			t.Fatalf("Raft payload exposes physical vector placement: %s", command.Payload)
		}
		if err := raftModule.applyGraphRaftCommand(ctx, consensus.ApplyContext{RaftIndex: uint64(50 + index), RaftTerm: 8}, command, 1); err != nil {
			t.Fatal(err)
		}
	}

	observe := func(module *Module) []byte {
		store, err := module.store(ctx, set.SpaceID, set.DomainID)
		if err != nil {
			t.Fatal(err)
		}
		storedSet, err := store.GetEmbeddingSet(ctx, set.ID)
		if err != nil {
			t.Fatal(err)
		}
		storedBatch, err := store.GetEmbeddingBatch(ctx, set.ID, batch.ID)
		if err != nil {
			t.Fatal(err)
		}
		storedInstances := make([]embeddingmodel.Instance, len(instances))
		for index, instance := range instances {
			storedInstances[index], _, err = store.GetEmbeddingInstance(ctx, instance.ID)
			if err != nil {
				t.Fatal(err)
			}
		}
		batches, err := store.CommittedChangeBatches(ctx, 0)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := json.Marshal(struct {
			Revision  uint64
			Set       embeddingmodel.Set
			Batch     embeddingmodel.Batch
			Instances []embeddingmodel.Instance
			Changes   []graphstorage.CommittedChangeBatch
		}{store.VisibleWatermark(), storedSet, storedBatch, storedInstances, batches})
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	want := observe(direct)
	if got := observe(walModule); string(got) != string(want) {
		t.Fatalf("WAL logical embedding state differs\n got: %s\nwant: %s", got, want)
	}
	if got := observe(raftModule); string(got) != string(want) {
		t.Fatalf("Raft logical embedding state differs\n got: %s\nwant: %s", got, want)
	}
}

func TestEmbeddingBatchRaftReplayAndConflictingIdentity(t *testing.T) {
	ctx := context.Background()
	set, descriptor, batch, instances := serviceEmbeddingFixture(t)
	module := newTestGraphRaftModule(t, ctx, t.TempDir())
	setCommand, err := module.buildGraphCommitRaftCommand(embeddingSetRecord(set, descriptor, "raft-batch-replay-set"), 1, "raft-batch-replay-set")
	if err != nil {
		t.Fatal(err)
	}
	if err := module.applyGraphRaftCommand(ctx, consensus.ApplyContext{}, setCommand, 1); err != nil {
		t.Fatal(err)
	}
	firstRecord := embeddingBatchRecord(set, descriptor, batch, instances, "raft-batch-first")
	first, err := module.buildGraphCommitRaftCommand(firstRecord, 1, "raft-batch-first")
	if err != nil {
		t.Fatal(err)
	}
	if err := module.applyGraphRaftCommand(ctx, consensus.ApplyContext{}, first, 1); err != nil {
		t.Fatal(err)
	}
	replayRecord := firstRecord
	replayRecord.CommandID = "raft-batch-second-command"
	replayRecord.TransactionID = ""
	replay, err := module.buildGraphCommitRaftCommand(replayRecord, 1, replayRecord.CommandID)
	if err != nil {
		t.Fatal(err)
	}
	if err := module.applyGraphRaftCommand(ctx, consensus.ApplyContext{}, replay, 1); err != nil {
		t.Fatal(err)
	}
	store, err := module.store(ctx, set.SpaceID, set.DomainID)
	if err != nil {
		t.Fatal(err)
	}
	if store.VisibleWatermark() != 2 {
		t.Fatalf("batch replay advanced watermark=%d", store.VisibleWatermark())
	}
	conflictingInstances := append([]embeddingmodel.Instance(nil), instances...)
	conflictingInstances[0] = embeddingmodel.Instance{ID: embeddingmodel.EmbeddingID(uuid.NewString()), SetID: set.ID, InstanceKey: "replacement", VectorFloat32LE: append([]byte(nil), instances[0].VectorFloat32LE...)}
	conflictingDigest, err := embeddingmodel.CanonicalBatchDigest(set.ID, conflictingInstances)
	if err != nil {
		t.Fatal(err)
	}
	conflictingBatch := batch
	conflictingBatch.ContentDigest = conflictingDigest
	conflictRecord := embeddingBatchRecord(set, descriptor, conflictingBatch, conflictingInstances, "raft-batch-conflict")
	conflict, err := module.buildGraphCommitRaftCommand(conflictRecord, 1, conflictRecord.CommandID)
	if err != nil {
		t.Fatal(err)
	}
	if err := module.applyGraphRaftCommand(ctx, consensus.ApplyContext{}, conflict, 1); !errors.Is(err, ErrEmbeddingConflict) {
		t.Fatalf("conflict error=%v", err)
	}
	if store.VisibleWatermark() != 2 {
		t.Fatalf("conflicting batch advanced watermark=%d", store.VisibleWatermark())
	}
}

func TestEmbeddingBatchReplayReturnsOriginalProgressAfterLaterBatches(t *testing.T) {
	ctx := context.Background()
	set, descriptor, firstBatch, firstInstances := serviceEmbeddingFixture(t)
	module := newTestGraphRaftModule(t, ctx, t.TempDir())
	if _, err := module.CommitEmbeddingSetTransaction(ctx, set, descriptor, 0, "progress-set"); err != nil {
		t.Fatal(err)
	}
	first, err := module.CommitEmbeddingBatchTransaction(ctx, set.SpaceID, set.DomainID, firstBatch, descriptor, firstInstances, 1, "progress-first")
	if err != nil {
		t.Fatal(err)
	}
	secondInstances := []embeddingmodel.Instance{{ID: embeddingmodel.EmbeddingID(uuid.NewString()), SetID: set.ID, InstanceKey: "third", VectorFloat32LE: []byte{0, 0, 0, 0, 0, 0, 128, 63}}}
	secondDigest, err := embeddingmodel.CanonicalBatchDigest(set.ID, secondInstances)
	if err != nil {
		t.Fatal(err)
	}
	secondBatch := embeddingmodel.Batch{ID: embeddingmodel.BatchID(uuid.NewString()), SetID: set.ID, ContentDigest: secondDigest, CreateTime: firstBatch.CreateTime.Add(time.Minute)}
	if _, err := module.CommitEmbeddingBatchTransaction(ctx, set.SpaceID, set.DomainID, secondBatch, descriptor, secondInstances, 2, "progress-second"); err != nil {
		t.Fatal(err)
	}
	replayed, err := module.CommitEmbeddingBatchTransaction(ctx, set.SpaceID, set.DomainID, firstBatch, descriptor, firstInstances, 3, "progress-first-retry")
	if err != nil {
		t.Fatal(err)
	}
	if !replayed.AlreadyCommitted || replayed.Batch.CommittedRevision != 2 || replayed.CommittedBatchCount != first.CommittedBatchCount || replayed.CommittedVectorCount != first.CommittedVectorCount || replayed.CommittedVectorBytes != first.CommittedVectorBytes {
		t.Fatalf("first=%+v replayed=%+v", first, replayed)
	}
}

func TestEmbeddingAdmissionRejectsVectorCountBeforeRevision(t *testing.T) {
	ctx := context.Background()
	set, descriptor, _, _ := serviceEmbeddingFixture(t)
	descriptor.Dimensions = 1
	module := newTestGraphRaftModule(t, ctx, t.TempDir())
	if revision, err := module.CommitEmbeddingSetTransaction(ctx, set, descriptor, 0, "admission-set"); err != nil || revision != 1 {
		t.Fatalf("set revision=%d err=%v", revision, err)
	}
	instances := make([]embeddingmodel.Instance, DefaultEmbeddingVectorsPerCommand+1)
	for index := range instances {
		instances[index] = embeddingmodel.Instance{ID: embeddingmodel.EmbeddingID(uuid.NewString()), SetID: set.ID, InstanceKey: uuid.NewString(), VectorFloat32LE: []byte{0, 0, 0, 0}}
	}
	digest, err := embeddingmodel.CanonicalBatchDigest(set.ID, instances)
	if err != nil {
		t.Fatal(err)
	}
	batch := embeddingmodel.Batch{ID: embeddingmodel.BatchID(uuid.NewString()), SetID: set.ID, ContentDigest: digest, CreateTime: set.CreateTime.Add(time.Minute)}
	_, err = module.CommitEmbeddingBatchTransaction(ctx, set.SpaceID, set.DomainID, batch, descriptor, instances, 1, "admission-too-many-vectors")
	if status.Code(err) != codes.ResourceExhausted || !strings.Contains(err.Error(), EmbeddingReasonVectorCount) {
		t.Fatalf("admission error=%v code=%v", err, status.Code(err))
	}
	store, err := module.store(ctx, set.SpaceID, set.DomainID)
	if err != nil {
		t.Fatal(err)
	}
	if store.VisibleWatermark() != 1 {
		t.Fatalf("admission rejection advanced watermark=%d", store.VisibleWatermark())
	}
}

func TestGraphRaftSnapshotFailsClosedBeforeEmbeddingVectorTransport(t *testing.T) {
	ctx := context.Background()
	set, descriptor, _, _ := serviceEmbeddingFixture(t)
	module := newTestGraphRaftModule(t, ctx, t.TempDir())
	if revision, err := module.CommitEmbeddingSetTransaction(ctx, set, descriptor, 0, "snapshot-embedding-set"); err != nil || revision != 1 {
		t.Fatalf("set revision=%d err=%v", revision, err)
	}
	if _, err := module.snapshotRaftPartition(ctx, 0, 1); err == nil || !strings.Contains(err.Error(), "vector snapshot transport") {
		t.Fatalf("snapshot error=%v", err)
	}
}

func TestEmbeddingPendingProposalAdmissionIsPartitionScoped(t *testing.T) {
	module := NewModule()
	partitionID := uint32(7)
	for index := 0; index < DefaultPendingEmbeddingProposals; index++ {
		if err := module.beginEmbeddingProposal(partitionID); err != nil {
			t.Fatalf("begin %d: %v", index, err)
		}
	}
	if err := module.beginEmbeddingProposal(partitionID); status.Code(err) != codes.ResourceExhausted || !strings.Contains(err.Error(), EmbeddingReasonPendingProposals) {
		t.Fatalf("pending admission error=%v", err)
	}
	if err := module.beginEmbeddingProposal(partitionID + 1); err != nil {
		t.Fatalf("other partition rejected: %v", err)
	}
	module.endEmbeddingProposal(partitionID + 1)
	for index := 0; index < DefaultPendingEmbeddingProposals; index++ {
		module.endEmbeddingProposal(partitionID)
	}
}
