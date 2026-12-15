package storage

import (
	"context"
	"crypto/sha256"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
)

func TestValidateIntegrityChecksEveryAuthoritativeMapping(t *testing.T) {
	directory := t.TempDir()
	store, err := Open(Config{Directory: directory, TargetSegmentBytes: HeaderSize + 4*SlotAlignment, ChecksumBlockSize: MinimumChecksumBlockSize})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	descriptor := TypeDescriptor{EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: sha256.Sum256([]byte("integrity-type")), Dimensions: 2}
	vector := []byte{0, 0, 128, 63, 0, 0, 0, 64}
	location, err := store.Append(descriptor, vector)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint([]SegmentID{location.SegmentID}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PublishMappingTable(11, map[embeddingmodel.EmbeddingID]Location{embeddingmodel.EmbeddingID(uuid.NewString()): location}); err != nil {
		t.Fatal(err)
	}
	report, err := store.ValidateIntegrity(context.Background())
	if err != nil || report.MappingRevision != 11 || report.MappedVectors != 1 || report.ReferencedSegments != 1 {
		t.Fatalf("report=%+v err=%v", report, err)
	}

	segment, err := os.OpenFile(filepath.Join(directory, string(location.SegmentID)+".vec"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	offset := int64(HeaderSize) + int64(location.Slot)*SlotAlignment
	if _, err := segment.WriteAt([]byte{1}, offset); err != nil {
		_ = segment.Close()
		t.Fatal(err)
	}
	if err := segment.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ValidateIntegrity(context.Background()); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("integrity error=%v", err)
	}
}
