package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
)

func TestStageSnapshotPreservesAuthoritativeVectorFamily(t *testing.T) {
	dataDir := t.TempDir()
	vectorDir := filepath.Join(dataDir, "graphs", uuid.NewString(), "domains", uuid.NewString(), "vectors")
	store, err := embeddingstorage.Open(embeddingstorage.Config{Directory: vectorDir})
	if err != nil {
		t.Fatal(err)
	}
	descriptor := embeddingstorage.TypeDescriptor{EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: sha256.Sum256([]byte("backup-vector-type")), Dimensions: 3}
	vector := []byte{0, 0, 0, 128, 1, 0, 0, 0, 0, 0, 128, 63}
	location, err := store.Append(descriptor, vector)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint([]embeddingstorage.SegmentID{location.SegmentID}); err != nil {
		t.Fatal(err)
	}
	id := embeddingmodel.EmbeddingID(uuid.NewString())
	if _, err := store.PublishMappingTable(7, map[embeddingmodel.EmbeddingID]embeddingstorage.Location{id: location}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	staging := t.TempDir()
	if err := stageSnapshot(context.Background(), dataDir, staging, false); err != nil {
		t.Fatal(err)
	}
	restored, err := embeddingstorage.Open(embeddingstorage.Config{Directory: filepath.Join(staging, mustRelative(t, dataDir, vectorDir))})
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	table, present, err := restored.LoadMappingTable()
	if err != nil || !present || table.Revision != 7 || len(table.Entries) != 1 || table.Entries[0].EmbeddingID != id {
		t.Fatalf("table=%+v present=%t err=%v", table, present, err)
	}
	got, err := restored.Read(table.Entries[0].Location)
	if err != nil || !bytes.Equal(got, vector) {
		t.Fatalf("vector=%x err=%v", got, err)
	}
}

func mustRelative(t *testing.T, base, path string) string {
	t.Helper()
	relative, err := filepath.Rel(base, path)
	if err != nil {
		t.Fatal(err)
	}
	return relative
}
