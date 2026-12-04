package graphstorage

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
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
