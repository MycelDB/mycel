package graphstorage

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
	"github.com/myceldb/mycel/internal/runtime/faultinject"
)

func testEmbeddingSet(spaceID, domainID string) (embeddingmodel.Set, embeddingstorage.TypeDescriptor) {
	fingerprint := sha256.Sum256([]byte("phase-4-test-type"))
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	set := embeddingmodel.Set{
		ID:                       embeddingmodel.SetID(uuid.NewString()),
		SpaceID:                  spaceID,
		DomainID:                 domainID,
		Owner:                    embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString()},
		DefinitionVersionID:      definitionmodel.VersionID(uuid.NewString()),
		EmbeddingTypeID:          catalogmodel.EmbeddingTypeID(uuid.NewString()),
		EmbeddingTypeFingerprint: fmtHex(fingerprint[:]),
		Generation:               1,
		State:                    embeddingmodel.SetStateBuilding,
		Origin:                   embeddingmodel.SetOriginCallerUpload,
		CreateTime:               now,
		UpdateTime:               now,
	}
	return set, embeddingstorage.TypeDescriptor{EmbeddingTypeID: string(set.EmbeddingTypeID), EmbeddingTypeFingerprint: fingerprint, Dimensions: 3}
}

func fmtHex(value []byte) string {
	const alphabet = "0123456789abcdef"
	out := make([]byte, len(value)*2)
	for index, item := range value {
		out[index*2] = alphabet[item>>4]
		out[index*2+1] = alphabet[item&0x0f]
	}
	return string(out)
}

func exactVector(values ...uint32) []byte {
	out := make([]byte, len(values)*4)
	for index, value := range values {
		binary.LittleEndian.PutUint32(out[index*4:], value)
	}
	return out
}

func commitEmbeddingSetForTest(t *testing.T, ctx context.Context, store *LocalStore, set embeddingmodel.Set, descriptor embeddingstorage.TypeDescriptor, command string) uint64 {
	t.Helper()
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.SetIdentity(command, uuid.NewSHA1(uuid.NameSpaceURL, []byte(command))); err != nil {
		t.Fatal(err)
	}
	if err := tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindEmbedding, Payload: []byte(`{"operation":"SET_PUT"}`)}); err != nil {
		t.Fatal(err)
	}
	tx.ExpectRevisionFence(RevisionFence{Kind: "domain", ID: uuid.MustParse(set.DomainID), Revision: store.Revision()})
	if err := tx.PutEmbeddingSet(EmbeddingSetMutation{Set: set, Descriptor: descriptor}); err != nil {
		t.Fatal(err)
	}
	info, err := tx.CommitWithInfo()
	if err != nil {
		t.Fatal(err)
	}
	return info.NextRevision
}

func embeddingBatchForTest(t *testing.T, set embeddingmodel.Set, vectors ...[]byte) (embeddingmodel.Batch, []embeddingmodel.Instance) {
	t.Helper()
	instances := make([]embeddingmodel.Instance, len(vectors))
	for index, vector := range vectors {
		instances[index] = embeddingmodel.Instance{ID: embeddingmodel.EmbeddingID(uuid.NewString()), SetID: set.ID, InstanceKey: uuid.NewString(), VectorFloat32LE: append([]byte(nil), vector...)}
	}
	digest, err := embeddingmodel.CanonicalBatchDigest(set.ID, instances)
	if err != nil {
		t.Fatal(err)
	}
	return embeddingmodel.Batch{ID: embeddingmodel.BatchID(uuid.NewString()), SetID: set.ID, ContentDigest: digest, CreateTime: set.CreateTime.Add(time.Minute)}, instances
}

func commitEmbeddingBatchForTest(t *testing.T, ctx context.Context, store *LocalStore, descriptor embeddingstorage.TypeDescriptor, batch embeddingmodel.Batch, instances []embeddingmodel.Instance, command string) (CommitInfo, error) {
	t.Helper()
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.SetIdentity(command, uuid.NewSHA1(uuid.NameSpaceURL, []byte(command))); err != nil {
		t.Fatal(err)
	}
	if err := tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindEmbedding, Payload: []byte(`{"operation":"BATCH_PUT"}`)}); err != nil {
		t.Fatal(err)
	}
	tx.ExpectRevisionFence(RevisionFence{Kind: "domain", ID: uuid.MustParse(string(store.embeddingSets[batch.SetID].DomainID)), Revision: store.Revision()})
	if err := tx.PutEmbeddingBatch(EmbeddingBatchMutation{Batch: batch, Descriptor: descriptor, Instances: instances}); err != nil {
		return CommitInfo{}, err
	}
	return tx.CommitWithInfo()
}

func TestEmbeddingVectorIntegrityBindsPhysicalMappingsToGraphRevision(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	store, err := Open(ctx, directory)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	spaceID, domainID := uuid.NewString(), uuid.NewString()
	set, descriptor := testEmbeddingSet(spaceID, domainID)
	commitEmbeddingSetForTest(t, ctx, store, set, descriptor, "integrity-set")
	batch, instances := embeddingBatchForTest(t, set, exactVector(0x3f800000, 0x40000000, 0x40400000))
	if _, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, batch, instances, "integrity-batch"); err != nil {
		t.Fatal(err)
	}
	result, err := store.ValidateEmbeddingVectors(ctx)
	if err != nil || result.Revision != store.Revision() || result.MappingCount != 1 || result.ReferencedSegments != 1 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	location := store.embeddingMappings[instances[0].ID]
	file, err := os.OpenFile(filepath.Join(directory, "vectors", string(location.SegmentID)+".vec"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte{1}, int64(embeddingstorage.HeaderSize)+int64(location.Slot)*embeddingstorage.SlotAlignment); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ValidateEmbeddingVectors(ctx); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("integrity error=%v", err)
	}
}

func TestEmbeddingBatchCommitsMetadataVectorsMappingsAndChangeBatchAtomically(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	spaceID, domainID := uuid.NewString(), uuid.NewString()
	set, descriptor := testEmbeddingSet(spaceID, domainID)
	commitEmbeddingSetForTest(t, ctx, store, set, descriptor, "embedding-set-create")
	vectors := [][]byte{
		exactVector(0x80000000, 0x00000001, 0x3f800000),
		exactVector(0x00000000, 0x3f000000, 0xbf800000),
	}
	batch, instances := embeddingBatchForTest(t, set, vectors...)
	info, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, batch, instances, "embedding-batch-one")
	if err != nil {
		t.Fatal(err)
	}
	if info.NextRevision != 2 || info.IdempotentReplay || store.VisibleWatermark() != 2 {
		t.Fatalf("commit=%+v watermark=%d", info, store.VisibleWatermark())
	}
	storedSet, err := store.GetEmbeddingSet(ctx, set.ID)
	if err != nil {
		t.Fatal(err)
	}
	if storedSet.Revision != 2 || storedSet.EmbeddingCount != 2 || storedSet.VectorBytes != 24 || storedSet.CommittedBatchCount != 1 {
		t.Fatalf("stored set=%+v", storedSet)
	}
	for index, want := range instances {
		got, revision, err := store.GetEmbeddingInstance(ctx, want.ID)
		if err != nil {
			t.Fatal(err)
		}
		if revision != 2 || string(got.VectorFloat32LE) != string(vectors[index]) || got.InstanceKey != want.InstanceKey {
			t.Fatalf("instance[%d]=%+v revision=%d bytes=%x", index, got, revision, got.VectorFloat32LE)
		}
	}
	handle, err := store.NewEmbeddingReadHandle(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if handle.Revision() != 2 {
		t.Fatalf("read handle revision=%d", handle.Revision())
	}
	if got, err := handle.Get(instances[0].ID); err != nil || string(got) != string(vectors[0]) {
		t.Fatalf("read handle vector=%x err=%v", got, err)
	}
	if err := handle.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := handle.Get(instances[0].ID); err == nil {
		t.Fatal("closed read handle remained usable")
	}
	transactions, err := store.TransactionSnapshots(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(transactions) != 2 {
		t.Fatalf("transactions=%+v", transactions)
	}
	families := transactions[1].Commit.ParticipatingFamilies
	wantFamilies := []FamilyKind{FamilyEmbeddingVector, FamilyEmbeddingSet, FamilyEmbeddingBatch, FamilyEmbeddingInstance, FamilyEmbeddingLocation, FamilyJournal}
	if len(families) != len(wantFamilies) {
		t.Fatalf("families=%+v", families)
	}
	for index, want := range wantFamilies {
		if families[index].Family != want {
			t.Fatalf("families[%d]=%s want %s", index, families[index].Family, want)
		}
	}
	if transactions[1].ChangeBatch.Kind != ChangeBatchKindEmbedding || string(transactions[1].ChangeBatch.Payload) != `{"operation":"BATCH_PUT"}` {
		t.Fatalf("change batch=%+v", transactions[1].ChangeBatch)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for index, want := range instances {
		got, revision, err := store.GetEmbeddingInstance(ctx, want.ID)
		if err != nil {
			t.Fatal(err)
		}
		if revision != 2 || string(got.VectorFloat32LE) != string(vectors[index]) {
			t.Fatalf("recovered instance[%d]=%+v revision=%d", index, got, revision)
		}
	}
}

func TestEmbeddingReadHandleAtPinsHistoricalLogicalMappings(t *testing.T) {
	ctx := context.Background()
	store, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	set, descriptor := testEmbeddingSet(uuid.NewString(), uuid.NewString())
	commitEmbeddingSetForTest(t, ctx, store, set, descriptor, "historical-handle-set")
	firstBatch, firstInstances := embeddingBatchForTest(t, set, exactVector(1, 2, 3))
	if _, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, firstBatch, firstInstances, "historical-handle-first"); err != nil {
		t.Fatal(err)
	}
	secondBatch, secondInstances := embeddingBatchForTest(t, set, exactVector(4, 5, 6))
	if _, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, secondBatch, secondInstances, "historical-handle-second"); err != nil {
		t.Fatal(err)
	}

	handle, err := store.NewEmbeddingReadHandleAt(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	if handle.Revision() != 2 {
		t.Fatalf("revision=%d", handle.Revision())
	}
	if _, err := handle.Get(firstInstances[0].ID); err != nil {
		t.Fatalf("first historical vector: %v", err)
	}
	if _, err := handle.Get(secondInstances[0].ID); err == nil {
		t.Fatal("historical handle exposed a later embedding")
	}
}

func TestEmbeddingBatchIdentityReplayAndConflictConsumeNoRevision(t *testing.T) {
	ctx := context.Background()
	store, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	set, descriptor := testEmbeddingSet(uuid.NewString(), uuid.NewString())
	commitEmbeddingSetForTest(t, ctx, store, set, descriptor, "batch-replay-set")
	batch, instances := embeddingBatchForTest(t, set, exactVector(1, 2, 3))
	first, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, batch, instances, "batch-replay-first")
	if err != nil {
		t.Fatal(err)
	}
	second, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, batch, instances, "batch-replay-second")
	if err != nil {
		t.Fatal(err)
	}
	if first.NextRevision != 2 || second.NextRevision != 2 || !second.IdempotentReplay || store.VisibleWatermark() != 2 {
		t.Fatalf("first=%+v second=%+v watermark=%d", first, second, store.VisibleWatermark())
	}
	conflictingInstances := []embeddingmodel.Instance{{ID: embeddingmodel.EmbeddingID(uuid.NewString()), SetID: set.ID, InstanceKey: uuid.NewString(), VectorFloat32LE: exactVector(4, 5, 6)}}
	conflictingDigest, err := embeddingmodel.CanonicalBatchDigest(set.ID, conflictingInstances)
	if err != nil {
		t.Fatal(err)
	}
	conflictingBatch := batch
	conflictingBatch.ContentDigest = conflictingDigest
	if _, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, conflictingBatch, conflictingInstances, "batch-replay-conflict"); !errors.Is(err, ErrEmbeddingBatchConflict) {
		t.Fatalf("conflict error=%v", err)
	}
	if store.VisibleWatermark() != 2 {
		t.Fatalf("conflict advanced watermark=%d", store.VisibleWatermark())
	}
}

func TestEmbeddingBatchRejectsDescriptorDriftWithoutRevision(t *testing.T) {
	ctx := context.Background()
	store, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	set, descriptor := testEmbeddingSet(uuid.NewString(), uuid.NewString())
	commitEmbeddingSetForTest(t, ctx, store, set, descriptor, "descriptor-set")
	drifted := descriptor
	drifted.Dimensions = 2
	batch, instances := embeddingBatchForTest(t, set, exactVector(1, 2))
	if _, err := commitEmbeddingBatchForTest(t, ctx, store, drifted, batch, instances, "descriptor-drift"); !errors.Is(err, ErrEmbeddingEntityConflict) {
		t.Fatalf("descriptor drift error=%v", err)
	}
	if store.VisibleWatermark() != 1 {
		t.Fatalf("descriptor drift advanced watermark=%d", store.VisibleWatermark())
	}
}

func TestEmbeddingPreparedBytesRemainInvisibleWithoutCommitRecord(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	controller := &faultinject.Controller{}
	store, err := OpenWithOptions(ctx, dir, Options{Faults: controller})
	if err != nil {
		t.Fatal(err)
	}
	set, descriptor := testEmbeddingSet(uuid.NewString(), uuid.NewString())
	commitEmbeddingSetForTest(t, ctx, store, set, descriptor, "prepared-vector-set")
	batch, instances := embeddingBatchForTest(t, set, exactVector(1, 2, 3))
	injected := errors.New("stop before transaction commit")
	if err := controller.Arm(faultinject.CommitRecordAppend, 1, injected); err != nil {
		t.Fatal(err)
	}
	if _, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, batch, instances, "prepared-vector-batch"); !errors.Is(err, injected) {
		t.Fatalf("commit error=%v", err)
	}
	if store.VisibleWatermark() != 1 {
		t.Fatalf("failed batch advanced watermark=%d", store.VisibleWatermark())
	}
	if _, _, err := store.GetEmbeddingInstance(ctx, instances[0].ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("uncommitted mapping visible: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if store.VisibleWatermark() != 1 {
		t.Fatalf("recovered watermark=%d", store.VisibleWatermark())
	}
	if _, _, err := store.GetEmbeddingInstance(ctx, instances[0].ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("recovered uncommitted mapping visible: %v", err)
	}
}

func TestCheckpointRecoveryPreservesAuthoritativeEmbeddingWatermark(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	set, descriptor := testEmbeddingSet(uuid.NewString(), uuid.NewString())
	commitEmbeddingSetForTest(t, ctx, store, set, descriptor, "checkpoint-embedding-set")
	firstBatch, firstInstances := embeddingBatchForTest(t, set, exactVector(1, 2, 3))
	if _, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, firstBatch, firstInstances, "checkpoint-embedding-first"); err != nil {
		t.Fatal(err)
	}
	if err := store.WriteCheckpoint(ctx); err != nil {
		t.Fatal(err)
	}
	secondBatch, secondInstances := embeddingBatchForTest(t, set, exactVector(4, 5, 6))
	secondBatch.CreateTime = firstBatch.CreateTime.Add(time.Minute)
	if _, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, secondBatch, secondInstances, "checkpoint-embedding-second"); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	storedSet, err := store.GetEmbeddingSet(ctx, set.ID)
	if err != nil {
		t.Fatal(err)
	}
	if store.VisibleWatermark() != 3 || storedSet.Revision != 3 || storedSet.EmbeddingCount != 2 || storedSet.CommittedBatchCount != 2 {
		t.Fatalf("watermark=%d set=%+v", store.VisibleWatermark(), storedSet)
	}
	for _, instance := range append(firstInstances, secondInstances...) {
		if _, _, err := store.GetEmbeddingInstance(ctx, instance.ID); err != nil {
			t.Fatalf("recovered instance %s: %v", instance.ID, err)
		}
	}
}

func TestRecoveryFailsClosedForCorruptCommittedVectorBytes(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	set, descriptor := testEmbeddingSet(uuid.NewString(), uuid.NewString())
	commitEmbeddingSetForTest(t, ctx, store, set, descriptor, "corrupt-vector-set")
	batch, instances := embeddingBatchForTest(t, set, exactVector(1, 2, 3))
	if _, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, batch, instances, "corrupt-vector-batch"); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "vectors", "*.vec"))
	if err != nil || len(files) != 1 {
		t.Fatalf("vector files=%v err=%v", files, err)
	}
	file, err := os.OpenFile(files[0], os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte{0xff}, embeddingstorage.HeaderSize); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if reopened, err := Open(ctx, dir); err == nil {
		_ = reopened.Close()
		t.Fatal("Open() succeeded with corrupt committed vector bytes")
	}
}

func TestEmbeddingPublicationSwitchesCurrentSetAtomically(t *testing.T) {
	ctx := context.Background()
	store, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	spaceID, domainID := uuid.NewString(), uuid.NewString()
	first, descriptor := testEmbeddingSet(spaceID, domainID)
	commitEmbeddingSetForTest(t, ctx, store, first, descriptor, "publication-first-create")
	batch, instances := embeddingBatchForTest(t, first, exactVector(1, 2, 3))
	if _, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, batch, instances, "publication-first-batch"); err != nil {
		t.Fatal(err)
	}
	first, err = store.GetEmbeddingSet(ctx, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	first.State = embeddingmodel.SetStateReady
	first.SetDigest, err = embeddingmodel.CanonicalSetDigest(first.ID, instances)
	if err != nil {
		t.Fatal(err)
	}
	first.FinalizeTime = first.UpdateTime.Add(time.Minute)
	first.UpdateTime = first.FinalizeTime
	commitEmbeddingSetForTest(t, ctx, store, first, descriptor, "publication-first-finalize")
	first, _ = store.GetEmbeddingSet(ctx, first.ID)
	first.State = embeddingmodel.SetStatePublished
	first.PublishTime = first.UpdateTime.Add(time.Minute)
	first.UpdateTime = first.PublishTime
	commitEmbeddingSetForTest(t, ctx, store, first, descriptor, "publication-first-publish")
	first, _ = store.GetEmbeddingSet(ctx, first.ID)

	second := first
	second.ID = embeddingmodel.SetID(uuid.NewString())
	second.Generation = 2
	second.State = embeddingmodel.SetStateBuilding
	second.EmbeddingCount = 0
	second.VectorBytes = 0
	second.CommittedBatchCount = 0
	second.SetDigest = [32]byte{}
	second.PublicationBaseSetID = first.ID
	second.PublicationBaseRevision = first.Revision
	second.CreateTime = first.UpdateTime.Add(time.Minute)
	second.UpdateTime = second.CreateTime
	second.FinalizeTime = time.Time{}
	second.PublishTime = time.Time{}
	second.Revision = 0
	commitEmbeddingSetForTest(t, ctx, store, second, descriptor, "publication-second-create")
	secondBatch, secondInstances := embeddingBatchForTest(t, second, exactVector(4, 5, 6))
	secondBatch.CreateTime = second.UpdateTime.Add(time.Minute)
	if _, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, secondBatch, secondInstances, "publication-second-batch"); err != nil {
		t.Fatal(err)
	}
	second, _ = store.GetEmbeddingSet(ctx, second.ID)
	second.State = embeddingmodel.SetStateReady
	second.SetDigest, err = embeddingmodel.CanonicalSetDigest(second.ID, secondInstances)
	if err != nil {
		t.Fatal(err)
	}
	second.FinalizeTime = second.UpdateTime.Add(time.Minute)
	second.UpdateTime = second.FinalizeTime
	commitEmbeddingSetForTest(t, ctx, store, second, descriptor, "publication-second-finalize")
	second, _ = store.GetEmbeddingSet(ctx, second.ID)

	before := store.Revision()
	second.State = embeddingmodel.SetStatePublished
	second.PublishTime = second.UpdateTime.Add(time.Minute)
	second.UpdateTime = second.PublishTime
	first.State = embeddingmodel.SetStateSuperseded
	first.UpdateTime = second.UpdateTime
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.SetIdentity("publication-switch", uuid.NewSHA1(uuid.NameSpaceURL, []byte("publication-switch"))); err != nil {
		t.Fatal(err)
	}
	if err := tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindEmbedding, Payload: []byte(`{"events":[{"operation":"SET_PUBLISHED"},{"operation":"SET_SUPERSEDED"}]}`)}); err != nil {
		t.Fatal(err)
	}
	tx.ExpectRevisionFence(RevisionFence{Kind: "domain", ID: uuid.MustParse(domainID), Revision: before})
	if err := tx.PutEmbeddingSet(EmbeddingSetMutation{Set: second, Descriptor: descriptor}); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutEmbeddingSet(EmbeddingSetMutation{Set: first, Descriptor: descriptor}); err != nil {
		t.Fatal(err)
	}
	info, err := tx.CommitWithInfo()
	if err != nil {
		t.Fatal(err)
	}
	if info.NextRevision != before+1 {
		t.Fatalf("revision=%d want %d", info.NextRevision, before+1)
	}
	firstBefore, err := store.GetEmbeddingSetAt(ctx, first.ID, before)
	if err != nil || firstBefore.State != embeddingmodel.SetStatePublished {
		t.Fatalf("first before=%+v err=%v", firstBefore, err)
	}
	secondBefore, err := store.GetEmbeddingSetAt(ctx, second.ID, before)
	if err != nil || secondBefore.State != embeddingmodel.SetStateReady {
		t.Fatalf("second before=%+v err=%v", secondBefore, err)
	}
	firstAfter, _ := store.GetEmbeddingSet(ctx, first.ID)
	secondAfter, _ := store.GetEmbeddingSet(ctx, second.ID)
	if firstAfter.State != embeddingmodel.SetStateSuperseded || secondAfter.State != embeddingmodel.SetStatePublished || firstAfter.Revision != info.NextRevision || secondAfter.Revision != info.NextRevision {
		t.Fatalf("first=%+v second=%+v", firstAfter, secondAfter)
	}
	evidence, err := store.BackupEmbeddingEvidence(ctx, spaceID, domainID)
	if err != nil {
		t.Fatal(err)
	}
	if evidence.Revision != info.NextRevision || evidence.MappingCount != 2 || evidence.PoolIdentitySHA256 == "" || len(evidence.PublishedSets) != 2 || evidence.PublishedSets[0].SetDigestSHA256 == "" || evidence.PublishedSets[1].SetDigestSHA256 == "" {
		t.Fatalf("backup evidence=%+v", evidence)
	}
}

func TestEmbeddingPublicationRejectsStaleBaseWithoutRevision(t *testing.T) {
	ctx := context.Background()
	store, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	first, descriptor := testEmbeddingSet(uuid.NewString(), uuid.NewString())
	commitEmbeddingSetForTest(t, ctx, store, first, descriptor, "stale-base-first")
	first, _ = store.GetEmbeddingSet(ctx, first.ID)
	first.State = embeddingmodel.SetStateReady
	first.SetDigest = sha256.Sum256([]byte("finalized"))
	first.FinalizeTime = first.UpdateTime.Add(time.Minute)
	first.UpdateTime = first.FinalizeTime
	commitEmbeddingSetForTest(t, ctx, store, first, descriptor, "stale-base-finalize")
	first, _ = store.GetEmbeddingSet(ctx, first.ID)
	first.State = embeddingmodel.SetStatePublished
	first.PublishTime = first.UpdateTime.Add(time.Minute)
	first.UpdateTime = first.PublishTime
	commitEmbeddingSetForTest(t, ctx, store, first, descriptor, "stale-base-publish")
	first, _ = store.GetEmbeddingSet(ctx, first.ID)

	second := first
	second.ID = embeddingmodel.SetID(uuid.NewString())
	second.Generation = 2
	second.State = embeddingmodel.SetStateBuilding
	second.SetDigest = [32]byte{}
	second.PublicationBaseSetID = first.ID
	second.PublicationBaseRevision = first.Revision - 1
	second.CreateTime = first.UpdateTime.Add(time.Minute)
	second.UpdateTime = second.CreateTime
	second.FinalizeTime = time.Time{}
	second.PublishTime = time.Time{}
	second.Revision = 0
	commitEmbeddingSetForTest(t, ctx, store, second, descriptor, "stale-base-second")
	second, _ = store.GetEmbeddingSet(ctx, second.ID)
	second.State = embeddingmodel.SetStateReady
	second.SetDigest = sha256.Sum256([]byte("second-finalized"))
	second.FinalizeTime = second.UpdateTime.Add(time.Minute)
	second.UpdateTime = second.FinalizeTime
	commitEmbeddingSetForTest(t, ctx, store, second, descriptor, "stale-base-second-finalize")
	second, _ = store.GetEmbeddingSet(ctx, second.ID)

	before := store.Revision()
	second.State = embeddingmodel.SetStatePublished
	second.PublishTime = second.UpdateTime.Add(time.Minute)
	second.UpdateTime = second.PublishTime
	first.State = embeddingmodel.SetStateSuperseded
	first.UpdateTime = second.UpdateTime
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = tx.SetIdentity("stale-base-switch", uuid.NewSHA1(uuid.NameSpaceURL, []byte("stale-base-switch")))
	_ = tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindEmbedding})
	tx.ExpectRevisionFence(RevisionFence{Kind: "domain", ID: uuid.MustParse(second.DomainID), Revision: before})
	_ = tx.PutEmbeddingSet(EmbeddingSetMutation{Set: second, Descriptor: descriptor})
	_ = tx.PutEmbeddingSet(EmbeddingSetMutation{Set: first, Descriptor: descriptor})
	if _, err := tx.CommitWithInfo(); !errors.Is(err, ErrEmbeddingPublicationConflict) {
		t.Fatalf("publication error=%v", err)
	}
	if store.Revision() != before {
		t.Fatalf("stale publication advanced revision=%d", store.Revision())
	}
}

func TestAtomicEmbeddingReplacementCommitsVectorAndPublicationTogether(t *testing.T) {
	ctx := context.Background()
	store, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	spaceID, domainID := uuid.NewString(), uuid.NewString()
	target, descriptor := testEmbeddingSet(spaceID, domainID)
	target.Generation = 1
	vector := exactVector(1, 2, 3)
	batch, instances := embeddingBatchForTest(t, target, vector)
	target.State = embeddingmodel.SetStatePublished
	target.ExpectedCount = func() *uint64 { value := uint64(1); return &value }()
	target.EmbeddingCount = 1
	target.VectorBytes = uint64(len(vector))
	target.CommittedBatchCount = 1
	target.SetDigest, err = embeddingmodel.CanonicalSetDigest(target.ID, instances)
	if err != nil {
		t.Fatal(err)
	}
	target.FinalizeTime = batch.CreateTime
	target.PublishTime = batch.CreateTime
	target.UpdateTime = batch.CreateTime
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.SetIdentity("atomic-replace", uuid.NewSHA1(uuid.NameSpaceURL, []byte("atomic-replace"))); err != nil {
		t.Fatal(err)
	}
	if err := tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindEmbedding, Payload: []byte(`{"events":[{"operation":"SET_PUBLISHED"}]}`)}); err != nil {
		t.Fatal(err)
	}
	tx.ExpectRevisionFence(RevisionFence{Kind: "domain", ID: uuid.MustParse(domainID), Revision: 0})
	if err := tx.PutEmbeddingSet(EmbeddingSetMutation{Set: target, Descriptor: descriptor}); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutEmbeddingBatch(EmbeddingBatchMutation{Batch: batch, Descriptor: descriptor, Instances: instances}); err != nil {
		t.Fatal(err)
	}
	info, err := tx.CommitWithInfo()
	if err != nil {
		t.Fatal(err)
	}
	if info.NextRevision != 1 {
		t.Fatalf("revision=%d", info.NextRevision)
	}
	stored, err := store.GetEmbeddingSet(ctx, target.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.State != embeddingmodel.SetStatePublished || stored.Revision != 1 || stored.EmbeddingCount != 1 {
		t.Fatalf("stored=%+v", stored)
	}
	got, revision, err := store.GetEmbeddingInstance(ctx, instances[0].ID)
	if err != nil || revision != 1 || string(got.VectorFloat32LE) != string(vector) {
		t.Fatalf("instance=%+v revision=%d err=%v", got, revision, err)
	}
}

func TestEmbeddingCompactionOrphanBeforePublicationIsReclaimedOnRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	set, descriptor := testEmbeddingSet(uuid.NewString(), uuid.NewString())
	commitEmbeddingSetForTest(t, ctx, store, set, descriptor, "embedding-compaction-orphan-set")
	batch, instances := embeddingBatchForTest(t, set, exactVector(1, 2, 3))
	if _, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, batch, instances, "embedding-compaction-orphan-batch"); err != nil {
		t.Fatal(err)
	}
	mappings := make(map[embeddingmodel.EmbeddingID]embeddingstorage.Location, len(store.embeddingMappings))
	descriptors := make(map[embeddingmodel.EmbeddingID]embeddingstorage.TypeDescriptor, len(store.embeddingMappings))
	for id, location := range store.embeddingMappings {
		mappings[id] = location
		descriptors[id] = descriptor
	}
	_, created, err := store.vectors.RewriteMappings(ctx, store.Revision(), mappings, descriptors)
	if err != nil || len(created) == 0 {
		t.Fatalf("created=%+v err=%v", created, err)
	}
	orphanPath := filepath.Join(dir, "vectors", string(created[0])+".vec")
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if _, err := os.Stat(orphanPath); !os.IsNotExist(err) {
		t.Fatalf("orphan segment remained after restart: %v", err)
	}
	got, _, err := reopened.GetEmbeddingInstance(ctx, instances[0].ID)
	if err != nil || string(got.VectorFloat32LE) != string(instances[0].VectorFloat32LE) {
		t.Fatalf("instance=%+v err=%v", got, err)
	}
}

func TestEmbeddingMappingPublicationRecoversAfterCrashBeforeInMemorySwitch(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	set, descriptor := testEmbeddingSet(uuid.NewString(), uuid.NewString())
	commitEmbeddingSetForTest(t, ctx, store, set, descriptor, "embedding-compaction-crash-set")
	batch, instances := embeddingBatchForTest(t, set, exactVector(1, 2, 3))
	if _, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, batch, instances, "embedding-compaction-crash-batch"); err != nil {
		t.Fatal(err)
	}
	original := make(map[embeddingmodel.EmbeddingID]embeddingstorage.Location, len(store.embeddingMappings))
	descriptors := make(map[embeddingmodel.EmbeddingID]embeddingstorage.TypeDescriptor, len(store.embeddingMappings))
	for id, location := range store.embeddingMappings {
		original[id] = location
		descriptors[id] = descriptor
	}
	rewritten, _, err := store.vectors.RewriteMappings(ctx, store.Revision(), original, descriptors)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.vectors.PublishMappingTable(store.Revision(), rewritten); err != nil {
		t.Fatal(err)
	}
	if retired, err := store.vectors.RetireUnmappedSegments(); err != nil || len(retired) == 0 {
		t.Fatalf("retired=%+v err=%v", retired, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, revision, err := reopened.GetEmbeddingInstance(ctx, instances[0].ID)
	if err != nil || revision != 2 || string(got.VectorFloat32LE) != string(instances[0].VectorFloat32LE) {
		t.Fatalf("instance=%+v revision=%d err=%v", got, revision, err)
	}
	if reopened.embeddingMappings[instances[0].ID] != rewritten[instances[0].ID] {
		t.Fatalf("mapping=%+v want=%+v", reopened.embeddingMappings[instances[0].ID], rewritten[instances[0].ID])
	}
}

func TestEmbeddingVectorCompactionPreservesPinnedReadersAndRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	spaceID, domainID := uuid.NewString(), uuid.NewString()
	set, descriptor := testEmbeddingSet(spaceID, domainID)
	commitEmbeddingSetForTest(t, ctx, store, set, descriptor, "embedding-compaction-set")
	vectors := [][]byte{exactVector(0x3f800000, 0x40000000, 0x40400000), exactVector(0x40800000, 0x40a00000, 0x40c00000)}
	batch, instances := embeddingBatchForTest(t, set, vectors...)
	if _, err := commitEmbeddingBatchForTest(t, ctx, store, descriptor, batch, instances, "embedding-compaction-batch"); err != nil {
		t.Fatal(err)
	}
	oldLocations := make(map[embeddingmodel.EmbeddingID]embeddingstorage.Location, len(store.embeddingMappings))
	for id, location := range store.embeddingMappings {
		oldLocations[id] = location
	}
	pinned, err := store.NewEmbeddingReadHandle(ctx)
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.CompactEmbeddingVectors(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result.Revision != 2 || result.MappingCount != len(instances) || len(result.CreatedSegments) == 0 {
		t.Fatalf("result=%+v", result)
	}
	for _, instance := range instances {
		if store.embeddingMappings[instance.ID] == oldLocations[instance.ID] {
			t.Fatalf("embedding %s was not relocated", instance.ID)
		}
		if got, err := pinned.Get(instance.ID); err != nil || string(got) != string(instance.VectorFloat32LE) {
			t.Fatalf("pinned vector=%x err=%v", got, err)
		}
	}
	if len(result.RetiredSegments) != 0 {
		t.Fatalf("pinned source segments were retired: %+v", result.RetiredSegments)
	}
	if err := pinned.Close(); err != nil {
		t.Fatal(err)
	}
	for _, location := range oldLocations {
		path := filepath.Join(dir, "vectors", string(location.SegmentID)+".vec")
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("unpinned predecessor segment remained: %v", err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for _, instance := range instances {
		got, revision, err := reopened.GetEmbeddingInstance(ctx, instance.ID)
		if err != nil || revision != 2 || string(got.VectorFloat32LE) != string(instance.VectorFloat32LE) {
			t.Fatalf("reopened instance=%+v revision=%d err=%v", got, revision, err)
		}
	}
}
