package storage

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"

	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
)

const testEmbeddingTypeID = "11111111-1111-4111-8111-111111111111"

func testDescriptor() TypeDescriptor {
	return TypeDescriptor{
		EmbeddingTypeID:          testEmbeddingTypeID,
		EmbeddingTypeFingerprint: [32]byte{1, 2, 3},
		Dimensions:               2,
	}
}

func openTestStore(t *testing.T, directory string, capacity uint64) *Store {
	t.Helper()
	targetBytes := int64(HeaderSize + capacity*SlotAlignment)
	store, err := Open(Config{Directory: directory, TargetSegmentBytes: targetBytes, ChecksumBlockSize: MinimumChecksumBlockSize})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	return store
}

func vector(first, second uint32) []byte {
	raw := make([]byte, 8)
	binary.LittleEndian.PutUint32(raw[:4], first)
	binary.LittleEndian.PutUint32(raw[4:], second)
	return raw
}

func TestSegmentHeaderRoundTripAndChecksum(t *testing.T) {
	header, err := NewSegmentHeader("22222222-2222-4222-8222-222222222222", testDescriptor(), HeaderSize+2*SlotAlignment, MinimumChecksumBlockSize)
	if err != nil {
		t.Fatalf("NewSegmentHeader() error = %v", err)
	}
	if header.SlotStride != SlotAlignment || header.SlotCapacity != 2 || header.DataOffset != HeaderSize {
		t.Fatalf("header layout = %+v", header)
	}
	raw, err := header.Encode()
	if err != nil {
		t.Fatalf("Encode() error = %v", err)
	}
	if len(raw) != HeaderSize {
		t.Fatalf("header bytes = %d, want %d", len(raw), HeaderSize)
	}
	decoded, err := DecodeSegmentHeader(raw)
	if err != nil {
		t.Fatalf("DecodeSegmentHeader() error = %v", err)
	}
	if decoded != header {
		t.Fatalf("decoded header = %+v, want %+v", decoded, header)
	}
	raw[120] ^= 1
	if _, err := DecodeSegmentHeader(raw); err == nil {
		t.Fatal("DecodeSegmentHeader() accepted corrupted header")
	}
}

func TestStorePreservesExactVectorBytesAcrossRestart(t *testing.T) {
	directory := t.TempDir()
	store := openTestStore(t, directory, 2)
	positiveAndNegativeZero := vector(0x00000000, 0x80000000)
	location, err := store.Append(testDescriptor(), positiveAndNegativeZero)
	if err != nil {
		t.Fatalf("Append() error = %v", err)
	}
	if err := store.Checkpoint([]SegmentID{location.SegmentID}); err != nil {
		t.Fatalf("Checkpoint() error = %v", err)
	}
	if err := store.VerifyAll(); err != nil {
		t.Fatalf("VerifyAll() error = %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := openTestStore(t, directory, 2)
	defer reopened.Close()
	got, err := reopened.Read(location)
	if err != nil {
		t.Fatalf("Read() after restart error = %v", err)
	}
	if string(got) != string(positiveAndNegativeZero) {
		t.Fatalf("vector bytes = %x, want %x", got, positiveAndNegativeZero)
	}
}

func TestOpenTruncatesUncommittedPreparedTail(t *testing.T) {
	directory := t.TempDir()
	store := openTestStore(t, directory, 3)
	committed, err := store.Append(testDescriptor(), vector(0x3f800000, 0))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint([]SegmentID{committed.SegmentID}); err != nil {
		t.Fatal(err)
	}
	prepared, err := store.Append(testDescriptor(), vector(0x40000000, 0))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Read(prepared); err == nil {
		t.Fatal("uncheckpointed prepared slot was readable")
	}
	preparedID := embeddingmodel.EmbeddingID("55555555-5555-4555-8555-555555555555")
	if _, err := store.NewReadHandle(2, map[embeddingmodel.EmbeddingID]Location{preparedID: prepared}); err == nil {
		t.Fatal("NewReadHandle() accepted uncheckpointed prepared mapping")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := openTestStore(t, directory, 3)
	defer reopened.Close()
	if _, err := reopened.Read(committed); err != nil {
		t.Fatalf("committed slot read error = %v", err)
	}
	if _, err := reopened.Read(prepared); err == nil {
		t.Fatal("uncommitted prepared slot remained visible after restart")
	}
	info, err := os.Stat(reopened.segmentPath(committed.SegmentID))
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(HeaderSize + SlotAlignment); info.Size() != want {
		t.Fatalf("segment size = %d, want committed watermark %d", info.Size(), want)
	}
}

func TestOpenFailsClosedOnCommittedVectorCorruption(t *testing.T) {
	directory := t.TempDir()
	store := openTestStore(t, directory, 2)
	location, err := store.Append(testDescriptor(), vector(0x3f800000, 0x40000000))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint([]SegmentID{location.SegmentID}); err != nil {
		t.Fatal(err)
	}
	path := store.segmentPath(location.SegmentID)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte{0xff}, HeaderSize); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(Config{Directory: directory, TargetSegmentBytes: HeaderSize + 2*SlotAlignment, ChecksumBlockSize: MinimumChecksumBlockSize}); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("Open() corruption error = %v, want checksum mismatch", err)
	}
}

func TestStoreRollsFullSegmentsAndKeepsTypesHomogeneous(t *testing.T) {
	store := openTestStore(t, t.TempDir(), 1)
	defer store.Close()
	first, err := store.Append(testDescriptor(), vector(0, 0))
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.Append(testDescriptor(), vector(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	if first.SegmentID == second.SegmentID {
		t.Fatal("full segment did not roll to a new segment")
	}
	if err := store.Checkpoint([]SegmentID{first.SegmentID, second.SegmentID}); err != nil {
		t.Fatal(err)
	}
	if got := len(store.SegmentIDs()); got != 2 {
		t.Fatalf("segment count = %d, want 2", got)
	}
}

func TestReadHandlePinsMappingPreservesBatchOrderAndRejectsUseAfterClose(t *testing.T) {
	store := openTestStore(t, t.TempDir(), 2)
	defer store.Close()
	firstLocation, err := store.Append(testDescriptor(), vector(1, 2))
	if err != nil {
		t.Fatal(err)
	}
	secondLocation, err := store.Append(testDescriptor(), vector(3, 4))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint([]SegmentID{firstLocation.SegmentID}); err != nil {
		t.Fatal(err)
	}
	firstID := embeddingmodel.EmbeddingID("33333333-3333-4333-8333-333333333333")
	secondID := embeddingmodel.EmbeddingID("44444444-4444-4444-8444-444444444444")
	handle, err := store.NewReadHandle(7, map[embeddingmodel.EmbeddingID]Location{firstID: firstLocation, secondID: secondLocation})
	if err != nil {
		t.Fatal(err)
	}
	if handle.Revision() != 7 {
		t.Fatalf("Revision() = %d, want 7", handle.Revision())
	}
	batch, err := handle.GetBatch([]embeddingmodel.EmbeddingID{secondID, firstID})
	if err != nil {
		t.Fatal(err)
	}
	if batch[0].EmbeddingID != secondID || batch[1].EmbeddingID != firstID {
		t.Fatalf("batch order = %v", batch)
	}
	iterator, err := handle.Scan()
	if err != nil {
		t.Fatal(err)
	}
	record, ok, err := iterator.Next()
	if err != nil || !ok || record.EmbeddingID != firstID {
		t.Fatalf("first scan record = %+v, %v, %v", record, ok, err)
	}

	if err := store.SealSegment(firstLocation.SegmentID); err != nil {
		t.Fatal(err)
	}
	if err := store.RetireSegment(firstLocation.SegmentID); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteRetiredSegment(firstLocation.SegmentID); err == nil {
		t.Fatal("DeleteRetiredSegment() succeeded while read handle pinned")
	}
	if _, err := handle.Get(firstID); err != nil {
		t.Fatalf("pinned handle read after retirement error = %v", err)
	}
	if err := handle.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := handle.Get(firstID); err == nil {
		t.Fatal("Get() succeeded after handle close")
	}
	if err := store.DeleteRetiredSegment(firstLocation.SegmentID); err != nil {
		t.Fatalf("DeleteRetiredSegment() after unpin error = %v", err)
	}
}

func TestLoadRejectsManifestWithoutSegment(t *testing.T) {
	directory := t.TempDir()
	if err := os.WriteFile(filepath.Join(directory, "orphan.manifest.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(Config{Directory: directory, TargetSegmentBytes: HeaderSize + SlotAlignment}); err == nil {
		t.Fatal("Open() accepted orphan authoritative manifest")
	}
}
