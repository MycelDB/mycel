package hnsw

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

func TestFormatRoundTripAndFileBackedSearch(t *testing.T) {
	graph, err := Build(testEntries(256, 24, 71), DefaultConfiguration(24, indexmodel.MetricInnerProduct))
	if err != nil {
		t.Fatal(err)
	}
	header := validFormatHeader()
	path := filepath.Join(t.TempDir(), "generation.mycelhnsw")
	written, err := WriteFile(context.Background(), path, header, graph)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %o, want 600", info.Mode().Perm())
	}
	reader, opened, err := Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if written != opened || reader.Count() != graph.Count() {
		t.Fatalf("metadata/count mismatch: written=%+v opened=%+v count=%d", written, opened, reader.Count())
	}
	gotHeader := reader.Header()
	if gotHeader.Algorithm != indexmodel.AlgorithmHNSW || gotHeader.Dimensions != 24 || gotHeader.EntryCount != graph.Count() || gotHeader.MaximumConnections != DefaultMaximumConnections || gotHeader.ConstructionEffort != DefaultConstructionEffort {
		t.Fatalf("header = %+v", gotHeader)
	}
	query := testVector(24, 99)
	options := SearchOptions{Limit: 20, Effort: 100, MaximumCandidates: 10_000}
	memoryResult, err := graph.Search(query, options)
	if err != nil {
		t.Fatal(err)
	}
	fileResult, err := reader.Search(query, options)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(memoryResult, fileResult) {
		t.Fatalf("file-backed result differs\nmemory=%+v\nfile=%+v", memoryResult, fileResult)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Search(query, options); err == nil {
		t.Fatal("Search() accepted a closed reader")
	}
}

func TestFormatDetectsSectionCorruptionAndUnknownVersion(t *testing.T) {
	graph, err := Build(testEntries(32, 8, 81), DefaultConfiguration(8, indexmodel.MetricSquaredL2))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "generation.mycelhnsw")
	if _, err := WriteFile(context.Background(), path, validFormatHeader(), graph); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	headerLength := int(binary.LittleEndian.Uint32(raw[12:16]))
	idsLength := int(binary.LittleEndian.Uint64(raw[24:32]))
	vectorsLength := int(binary.LittleEndian.Uint64(raw[32:40]))
	offsets := []int{
		fixedHeaderLength,
		fixedHeaderLength + headerLength,
		fixedHeaderLength + headerLength + idsLength,
		fixedHeaderLength + headerLength + idsLength + vectorsLength,
	}
	for index, offset := range offsets {
		corrupt := append([]byte(nil), raw...)
		corrupt[offset] ^= 0x40
		corruptPath := filepath.Join(t.TempDir(), "corrupt")
		if err := os.WriteFile(corruptPath, corrupt, 0o600); err != nil {
			t.Fatal(err)
		}
		if reader, _, err := Open(context.Background(), corruptPath); err == nil {
			reader.Close()
			t.Fatalf("Open() accepted corrupt section %d", index)
		}
	}
	unsupported := append([]byte(nil), raw...)
	binary.LittleEndian.PutUint32(unsupported[8:12], FormatVersion+1)
	unsupportedPath := filepath.Join(t.TempDir(), "unsupported")
	if err := os.WriteFile(unsupportedPath, unsupported, 0o600); err != nil {
		t.Fatal(err)
	}
	if reader, _, err := Open(context.Background(), unsupportedPath); !errors.Is(err, ErrUnsupported) {
		if reader != nil {
			reader.Close()
		}
		t.Fatalf("Open() error = %v, want ErrUnsupported", err)
	}
}

func TestFormatRejectsMalformedTopologyBeforePublication(t *testing.T) {
	graph, err := Build(testEntries(16, 8, 91), DefaultConfiguration(8, indexmodel.MetricInnerProduct))
	if err != nil {
		t.Fatal(err)
	}
	graph.nodes[0].neighbors[0] = []uint32{0}
	path := filepath.Join(t.TempDir(), "malformed")
	if _, err := WriteFile(context.Background(), path, validFormatHeader(), graph); !errors.Is(err, ErrInvalidFormat) {
		t.Fatalf("WriteFile() error = %v, want ErrInvalidFormat", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("malformed artifact exists: %v", err)
	}
}

func TestFormatCancellationLeavesNoArtifact(t *testing.T) {
	graph, err := Build(testEntries(16, 8, 101), DefaultConfiguration(8, indexmodel.MetricInnerProduct))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	path := filepath.Join(t.TempDir(), "cancelled")
	if _, err := WriteFile(ctx, path, validFormatHeader(), graph); !errors.Is(err, context.Canceled) {
		t.Fatalf("WriteFile() error = %v, want context cancellation", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("cancelled artifact exists: %v", err)
	}
}

func validFormatHeader() Header {
	indexVersionID := indexmodel.IndexVersionID(uuid.NewString())
	partitionKey := indexmodel.SinglePartitionKey
	nodeID, buildEpoch := uint64(7), uint64(11)
	return Header{
		GenerationID:             indexmodel.StableGenerationID(indexVersionID, partitionKey, nodeID, buildEpoch, indexmodel.AlgorithmHNSW),
		IndexVersionID:           indexVersionID,
		PartitionID:              indexmodel.StablePartitionID(indexVersionID, partitionKey),
		PartitionKey:             partitionKey,
		NodeID:                   nodeID,
		BuildEpoch:               buildEpoch,
		BuildRevision:            5,
		AppliedRevision:          8,
		DurableRevision:          8,
		EmbeddingTypeID:          uuid.NewString(),
		EmbeddingTypeFingerprint: formatTestDigest("embedding"),
		ConfigurationFingerprint: formatTestDigest("configuration"),
		SecurityPopulation: indexmodel.SecurityPopulationBinding{
			SecurityPopulationID:        indexmodel.SecurityPopulationID(uuid.NewString()),
			SecurityPopulationVersionID: indexmodel.SecurityPopulationVersionID(uuid.NewString()),
			MembershipPolicyFingerprint: formatTestDigest("population"),
		},
		CreateTime: time.Date(2027, 2, 3, 4, 5, 6, 0, time.UTC),
	}
}

func formatTestDigest(value string) string {
	digest := sha256.Sum256([]byte(value))
	return fmtHex(digest[:])
}

func fmtHex(value []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, len(value)*2)
	for index, item := range value {
		out[index*2] = digits[item>>4]
		out[index*2+1] = digits[item&0x0f]
	}
	return string(out)
}
