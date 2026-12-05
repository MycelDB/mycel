package flat

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

func TestFlatFormatRoundTripStoresOnlySortedEmbeddingIdentities(t *testing.T) {
	header := testHeader()
	ids := []string{uuid.NewString(), uuid.NewString(), uuid.NewString()}
	path := filepath.Join(t.TempDir(), "generation.flat")
	written, err := WriteFile(context.Background(), path, header, []string{ids[2], ids[0], ids[1]})
	if err != nil {
		t.Fatal(err)
	}
	reader, observed, err := Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if observed != written || reader.Count() != 3 || reader.Header().EntryCount != 3 {
		t.Fatalf("metadata/header = %#v/%#v", observed, reader.Header())
	}
	var got []string
	if err := reader.Iterate(context.Background(), func(id string) error {
		got = append(got, id)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for index := 1; index < len(got); index++ {
		left := uuid.MustParse(got[index-1])
		right := uuid.MustParse(got[index])
		if string(left[:]) >= string(right[:]) {
			t.Fatalf("entries are not strictly sorted: %v", got)
		}
	}
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if containsBytes(payload, []byte(id)) {
			t.Fatalf("file contains textual embedding identity %q", id)
		}
	}
}

func TestFlatFormatRejectsDuplicateAndCorruptEntries(t *testing.T) {
	header := testHeader()
	id := uuid.NewString()
	if _, err := WriteFile(context.Background(), filepath.Join(t.TempDir(), "duplicate.flat"), header, []string{id, id}); !errors.Is(err, ErrDuplicateEntry) {
		t.Fatalf("WriteFile(duplicate) error = %v", err)
	}
	path := filepath.Join(t.TempDir(), "corrupt.flat")
	if _, err := WriteFile(context.Background(), path, header, []string{uuid.NewString()}); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte{0xff}, 96+32); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()
	if _, _, err := Open(context.Background(), path); !errors.Is(err, ErrChecksum) {
		t.Fatalf("Open(corrupt) error = %v", err)
	}
}

func TestFlatFormatRejectsUnknownVersionAndIdentityMismatch(t *testing.T) {
	header := testHeader()
	header.Version = 2
	if _, err := WriteFile(context.Background(), filepath.Join(t.TempDir(), "unknown.flat"), header, nil); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("WriteFile(unknown) error = %v", err)
	}
	header = testHeader()
	header.GenerationID = indexmodel.IndexGenerationID(uuid.NewString())
	if _, err := WriteFile(context.Background(), filepath.Join(t.TempDir(), "identity.flat"), header, nil); err == nil {
		t.Fatal("WriteFile() accepted mismatched stable generation identity")
	}
}

func testHeader() Header {
	versionID := indexmodel.StableIndexVersionID("version")
	partitionID := indexmodel.StablePartitionID(versionID, indexmodel.SinglePartitionKey)
	populationID := indexmodel.StableSecurityPopulationID("space", uuid.NewString())
	fingerprint, _ := indexmodel.RequestDigest("fingerprint")
	header := Header{
		Version: FormatVersion, IndexVersionID: versionID, PartitionID: partitionID, PartitionKey: indexmodel.SinglePartitionKey,
		NodeID: 7, BuildEpoch: 3, Algorithm: indexmodel.AlgorithmFlat,
		BuildRevision: 10, AppliedRevision: 12, DurableRevision: 12,
		EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: fingerprint, ConfigurationFingerprint: fingerprint,
		SecurityPopulation: indexmodel.SecurityPopulationBinding{SecurityPopulationID: populationID, SecurityPopulationVersionID: indexmodel.StableSecurityPopulationVersionID(populationID, 1, fingerprint), MembershipPolicyFingerprint: fingerprint},
		CreateTime:         time.Now().UTC(),
	}
	header.GenerationID = indexmodel.StableGenerationID(versionID, header.PartitionKey, header.NodeID, header.BuildEpoch, header.Algorithm)
	return header
}

func containsBytes(haystack, needle []byte) bool {
	if len(needle) == 0 || len(needle) > len(haystack) {
		return false
	}
	for index := 0; index+len(needle) <= len(haystack); index++ {
		matched := true
		for offset := range needle {
			if haystack[index+offset] != needle[offset] {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}
