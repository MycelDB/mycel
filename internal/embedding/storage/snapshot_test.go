package storage

import (
	"bytes"
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
)

func TestVectorSnapshotInstallPreservesMappingsAndBytes(t *testing.T) {
	descriptor := TypeDescriptor{EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: sha256.Sum256([]byte("type")), Dimensions: 3}
	source, err := Open(Config{Directory: t.TempDir(), TargetSegmentBytes: HeaderSize + 2*SlotAlignment, ChecksumBlockSize: MinimumChecksumBlockSize})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	first := make([]byte, descriptor.Dimensions*ComponentWidthBytes)
	second := bytes.Repeat([]byte{7}, int(descriptor.Dimensions*ComponentWidthBytes))
	firstLocation, err := source.Append(descriptor, first)
	if err != nil {
		t.Fatal(err)
	}
	secondLocation, err := source.Append(descriptor, second)
	if err != nil {
		t.Fatal(err)
	}
	if err := source.Checkpoint([]SegmentID{firstLocation.SegmentID, secondLocation.SegmentID}); err != nil {
		t.Fatal(err)
	}
	firstID := embeddingmodel.EmbeddingID(uuid.NewString())
	secondID := embeddingmodel.EmbeddingID(uuid.NewString())
	snapshot, err := source.CaptureSnapshot(9, map[embeddingmodel.EmbeddingID]Location{firstID: firstLocation, secondID: secondLocation}, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.MappingTable.Revision != 9 || len(snapshot.Segments) != 1 || len(snapshot.Segments[0].Chunks) < 2 {
		t.Fatalf("snapshot=%+v", snapshot)
	}
	destination := t.TempDir()
	if err := InstallSnapshot(destination, snapshot); err != nil {
		t.Fatal(err)
	}
	restored, err := Open(Config{Directory: destination})
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	table, present, err := restored.LoadMappingTable()
	if err != nil || !present || table.Revision != 9 || len(table.Entries) != 2 {
		t.Fatalf("table=%+v present=%t err=%v", table, present, err)
	}
	for _, entry := range table.Entries {
		value, err := restored.Read(entry.Location)
		if err != nil {
			t.Fatal(err)
		}
		if entry.EmbeddingID == firstID && !bytes.Equal(value, first) {
			t.Fatalf("first=%v", value)
		}
		if entry.EmbeddingID == secondID && !bytes.Equal(value, second) {
			t.Fatalf("second=%v", value)
		}
	}
}

func TestVectorSnapshotCreationRejectsCorruptCommittedSource(t *testing.T) {
	descriptor := TypeDescriptor{EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: sha256.Sum256([]byte("corrupt-source")), Dimensions: 1}
	directory := t.TempDir()
	store, err := Open(Config{Directory: directory, TargetSegmentBytes: HeaderSize + SlotAlignment, ChecksumBlockSize: MinimumChecksumBlockSize})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	location, err := store.Append(descriptor, []byte{0, 0, 128, 63})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint([]SegmentID{location.SegmentID}); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(filepath.Join(directory, string(location.SegmentID)+".vec"), os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte{0xff}, HeaderSize); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	id := embeddingmodel.EmbeddingID(uuid.NewString())
	if _, err := store.CaptureSnapshot(1, map[embeddingmodel.EmbeddingID]Location{id: location}, DefaultSnapshotChunkSize); err == nil {
		t.Fatal("snapshot creation accepted corrupt committed vector bytes")
	}
}

func TestVectorSnapshotExcludesUncommittedPreparedTail(t *testing.T) {
	descriptor := TypeDescriptor{EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: sha256.Sum256([]byte("prepared-tail")), Dimensions: 1}
	store, err := Open(Config{Directory: t.TempDir(), TargetSegmentBytes: HeaderSize + 2*SlotAlignment, ChecksumBlockSize: MinimumChecksumBlockSize})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	committed, err := store.Append(descriptor, []byte{0, 0, 128, 63})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint([]SegmentID{committed.SegmentID}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Append(descriptor, []byte{0, 0, 0, 64}); err != nil {
		t.Fatal(err)
	}
	id := embeddingmodel.EmbeddingID(uuid.NewString())
	snapshot, err := store.CaptureSnapshot(1, map[embeddingmodel.EmbeddingID]Location{id: committed}, DefaultSnapshotChunkSize)
	if err != nil {
		t.Fatal(err)
	}
	if got := snapshot.Segments[0].Manifest.SlotCount; got != 1 {
		t.Fatalf("snapshot slot watermark=%d want=1", got)
	}
	if got := snapshot.Segments[0].Manifest.FileSize; got != HeaderSize+SlotAlignment {
		t.Fatalf("snapshot file size=%d want=%d", got, HeaderSize+SlotAlignment)
	}
}

func TestVectorSnapshotInstallResumesAtVerifiedChunkBoundary(t *testing.T) {
	descriptor := TypeDescriptor{EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: sha256.Sum256([]byte("resume-type")), Dimensions: 1}
	store, err := Open(Config{Directory: t.TempDir(), TargetSegmentBytes: HeaderSize + SlotAlignment, ChecksumBlockSize: MinimumChecksumBlockSize})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	location, err := store.Append(descriptor, []byte{0, 0, 128, 63})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint([]SegmentID{location.SegmentID}); err != nil {
		t.Fatal(err)
	}
	id := embeddingmodel.EmbeddingID(uuid.NewString())
	snapshot, err := store.CaptureSnapshot(3, map[embeddingmodel.EmbeddingID]Location{id: location}, 4096)
	if err != nil {
		t.Fatal(err)
	}
	destination := t.TempDir()
	segment := snapshot.Segments[0]
	first := segment.Chunks[0]
	if err := os.WriteFile(filepath.Join(destination, string(segment.Header.SegmentID)+".vec"), first.Data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeSnapshotInstallProgress(filepath.Join(destination, "install-progress.json"), snapshotInstallProgress{Version: 1, SegmentID: string(segment.Header.SegmentID), CompletedSize: int64(first.Length)}); err != nil {
		t.Fatal(err)
	}
	if err := InstallSnapshot(destination, snapshot); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(destination, "install-progress.json")); !os.IsNotExist(err) {
		t.Fatalf("progress file remained after install: %v", err)
	}
}

func TestVectorMappingTableCorruptionFailsStoreOpen(t *testing.T) {
	directory := t.TempDir()
	descriptor := TypeDescriptor{EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: sha256.Sum256([]byte("mapping-corruption")), Dimensions: 1}
	store, err := Open(Config{Directory: directory, TargetSegmentBytes: HeaderSize + SlotAlignment, ChecksumBlockSize: MinimumChecksumBlockSize})
	if err != nil {
		t.Fatal(err)
	}
	location, err := store.Append(descriptor, []byte{0, 0, 0, 0})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint([]SegmentID{location.SegmentID}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PublishMappingTable(1, map[embeddingmodel.EmbeddingID]Location{embeddingmodel.EmbeddingID(uuid.NewString()): location}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, mappingTableFilename)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)/2] ^= 0xff
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if reopened, err := Open(Config{Directory: directory}); err == nil {
		_ = reopened.Close()
		t.Fatal("corrupt vector mapping table was accepted")
	}
}

func TestVectorSnapshotRejectsCorruptAndOversizedChunks(t *testing.T) {
	descriptor := TypeDescriptor{EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: sha256.Sum256([]byte("type")), Dimensions: 1}
	store, err := Open(Config{Directory: t.TempDir(), TargetSegmentBytes: HeaderSize + SlotAlignment, ChecksumBlockSize: MinimumChecksumBlockSize})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	location, err := store.Append(descriptor, []byte{0, 0, 0, 0})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint([]SegmentID{location.SegmentID}); err != nil {
		t.Fatal(err)
	}
	id := embeddingmodel.EmbeddingID(uuid.NewString())
	snapshot, err := store.CaptureSnapshot(1, map[embeddingmodel.EmbeddingID]Location{id: location}, DefaultSnapshotChunkSize)
	if err != nil {
		t.Fatal(err)
	}
	snapshot.Segments[0].Chunks[0].Data[0] ^= 0xff
	if err := ValidateVectorSnapshot(snapshot); err == nil {
		t.Fatal("corrupt snapshot chunk was accepted")
	}
	if _, err := store.CaptureSnapshot(1, map[embeddingmodel.EmbeddingID]Location{id: location}, HardMaximumSnapshotChunkSize+1); err == nil {
		t.Fatal("oversized snapshot chunk was accepted")
	}
}
