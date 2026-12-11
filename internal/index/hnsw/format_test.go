package hnsw

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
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
	if got, want := reader.VectorSectionBytes(), graph.Count()*24*4; got != want {
		t.Fatalf("vector section bytes = %d, want %d", got, want)
	}
	gotHeader := reader.Header()
	if gotHeader.Version != FormatVersion || gotHeader.Algorithm != indexmodel.AlgorithmHNSW || gotHeader.Dimensions != 24 || gotHeader.EntryCount != graph.Count() || gotHeader.MaximumConnections != DefaultMaximumConnections || gotHeader.MaximumBaseConnections != DefaultMaximumConnections*2 || gotHeader.ConstructionEffort != DefaultConstructionEffort || gotHeader.NavigationMode != NavigationModeDirectMetric || gotHeader.NavigationNormalization != 0 || gotHeader.NeighborSelectionMode != NeighborSelectionDiversified || gotHeader.CandidateExtension || gotHeader.SegmentCount != 1 || gotHeader.SegmentOrdinal != 0 || gotHeader.SegmentID != StableSegmentID(gotHeader.GenerationID, 0, 1) {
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

func TestMappedVectorAdmissionBoundsAndFallsBackWithoutBlocking(t *testing.T) {
	var admission mappedVectorAdmission
	release, admitted := admission.tryAcquire(MaximumMappedVectorSearchBytes)
	if !admitted {
		t.Fatal("full mapped-vector admission was rejected")
	}
	if _, admitted := admission.tryAcquire(1); admitted {
		t.Fatal("mapped-vector admission exceeded its ceiling")
	}
	release()
	release()
	releaseSmall, admitted := admission.tryAcquire(1)
	if !admitted {
		t.Fatal("released mapped-vector admission remained unavailable")
	}
	releaseSmall()
	if _, admitted := admission.tryAcquire(MaximumMappedVectorSearchBytes + 1); admitted {
		t.Fatal("oversized mapped-vector admission was accepted")
	}
}

func TestFormatCurrentPersistsSegmentIdentity(t *testing.T) {
	graph, err := Build(testEntries(64, 8, 72), DefaultConfiguration(8, indexmodel.MetricInnerProduct))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "segment.mycelhnsw")
	header := validFormatHeader()
	if _, err := WriteSegmentFile(context.Background(), path, header, graph, WriteOptions{SegmentOrdinal: 2, SegmentCount: 4}); err != nil {
		t.Fatal(err)
	}
	reader, _, err := Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	got := reader.Header()
	if got.SegmentOrdinal != 2 || got.SegmentCount != 4 || got.SegmentID != StableSegmentID(got.GenerationID, 2, 4) {
		t.Fatalf("segment header = %+v", got)
	}
	if _, err := WriteSegmentFile(context.Background(), filepath.Join(t.TempDir(), "invalid"), header, graph, WriteOptions{SegmentOrdinal: 4, SegmentCount: 4}); !errors.Is(err, ErrInvalidFormat) {
		t.Fatalf("WriteSegmentFile(invalid) error = %v, want ErrInvalidFormat", err)
	}
}

func TestFormatCurrentPersistsControlledBaseConnectionCapacity(t *testing.T) {
	configuration := DefaultConfiguration(8, indexmodel.MetricInnerProduct)
	configuration = configuration.WithMaximumBaseConnections(configuration.MaximumConnections)
	graph, err := Build(testEntries(128, 8, 73), configuration)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "controlled-m0.mycelhnsw")
	if _, err := WriteFile(context.Background(), path, validFormatHeader(), graph); err != nil {
		t.Fatal(err)
	}
	reader, _, err := Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if got := reader.Header().MaximumBaseConnections; got != configuration.MaximumConnections {
		t.Fatalf("persisted M0 = %d, want M=%d", got, configuration.MaximumConnections)
	}
	if got := reader.Header().Configuration().MaximumBaseConnections(); got != configuration.MaximumConnections {
		t.Fatalf("reopened M0 = %d, want M=%d", got, configuration.MaximumConnections)
	}
}

func TestFormatCurrentPersistsMetricAwareConstruction(t *testing.T) {
	configuration := DefaultConfiguration(16, indexmodel.MetricInnerProduct)
	configuration.NavigationMode = NavigationModeMIPSAugmentedL2
	configuration.CandidateExtension = true
	graph, err := Build(testEntries(128, 16, 74), configuration)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "mips.mycelhnsw")
	if _, err := WriteFile(context.Background(), path, validFormatHeader(), graph); err != nil {
		t.Fatal(err)
	}
	reader, _, err := Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	header := reader.Header()
	if header.NavigationMode != NavigationModeMIPSAugmentedL2 || header.NavigationNormalization != graph.NavigationNormalization() || header.NeighborSelectionMode != NeighborSelectionDiversified || !header.CandidateExtension {
		t.Fatalf("metric-aware header = %+v", header)
	}
	query := testVector(16, 111)
	options := SearchOptions{Limit: 10, Effort: 100, MaximumCandidates: 10_000}
	memoryResult, err := graph.Search(query, options)
	if err != nil {
		t.Fatal(err)
	}
	fileResult, err := reader.Search(query, options)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(memoryResult, fileResult) {
		t.Fatalf("metric-aware file-backed result differs\nmemory=%+v\nfile=%+v", memoryResult, fileResult)
	}
}

func TestFormatReopensTopologyV2AndPreservesSearch(t *testing.T) {
	configuration := DefaultConfiguration(16, indexmodel.MetricInnerProduct)
	configuration.NeighborSelectionMode = NeighborSelectionNearest
	graph, err := Build(testEntries(128, 16, 75), configuration)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "topology-v2.mycelhnsw")
	if _, err := WriteLegacyFileV2(context.Background(), path, validFormatHeader(), graph); err != nil {
		t.Fatal(err)
	}
	reader, _, err := Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	header := reader.Header()
	if header.Version != TopologyFormatVersion || header.MaximumBaseConnections != header.MaximumConnections*2 || header.NavigationMode != NavigationModeDirectMetric || header.NavigationNormalization != 0 || header.NeighborSelectionMode != "" || header.CandidateExtension || header.SegmentCount != 1 {
		t.Fatalf("version-2 header = %+v", header)
	}
	query := testVector(16, 113)
	options := SearchOptions{Limit: 10, Effort: 100, MaximumCandidates: 10_000}
	memoryResult, err := graph.Search(query, options)
	if err != nil {
		t.Fatal(err)
	}
	fileResult, err := reader.Search(query, options)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(memoryResult, fileResult) {
		t.Fatalf("version-2 file-backed result differs\nmemory=%+v\nfile=%+v", memoryResult, fileResult)
	}
}

func TestFormatReopensLegacyV1AndPreservesSearch(t *testing.T) {
	graph, err := Build(testEntries(12, 24, 73), DefaultConfiguration(24, indexmodel.MetricInnerProduct))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "legacy-v1.mycelhnsw")
	if _, err := WriteLegacyFileV1(context.Background(), path, validFormatHeader(), graph); err != nil {
		t.Fatal(err)
	}
	reader, _, err := Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	header := reader.Header()
	if header.Version != LegacyFormatVersion || header.MaximumBaseConnections != 0 || header.NavigationMode != "" || header.NavigationNormalization != 0 || header.NeighborSelectionMode != "" || header.CandidateExtension || header.SegmentID != "" || header.SegmentCount != 0 {
		t.Fatalf("legacy header = %+v", header)
	}
	query := testVector(24, 101)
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
		t.Fatalf("legacy file-backed result differs\nmemory=%+v\nfile=%+v", memoryResult, fileResult)
	}
}

func TestFormatCurrentUsesLevelSpecificDegreeBounds(t *testing.T) {
	configuration := Configuration{Dimensions: 8, Metric: indexmodel.MetricInnerProduct, MaximumConnections: 4, ConstructionEffort: 32}
	graph, err := Build(testEntries(512, 8, 79), configuration)
	if err != nil {
		t.Fatal(err)
	}
	levelZeroNode := 0
	for len(graph.nodes[levelZeroNode].neighbors[0]) <= int(configuration.MaximumConnections) {
		before := len(graph.nodes[levelZeroNode].neighbors[0])
		graph.nodes[levelZeroNode].neighbors[0] = appendMissingNeighbor(graph.nodes[levelZeroNode].neighbors[0], uint32(levelZeroNode), graph.nodes, 0)
		if len(graph.nodes[levelZeroNode].neighbors[0]) == before {
			t.Fatal("test graph cannot extend level-zero adjacency")
		}
	}
	if _, err := WriteFile(context.Background(), filepath.Join(t.TempDir(), "v2"), validFormatHeader(), graph); err != nil {
		t.Fatalf("WriteFile(v2) rejected M0 degree: %v", err)
	}
	if _, err := WriteLegacyFileV1(context.Background(), filepath.Join(t.TempDir(), "v1"), validFormatHeader(), graph); !errors.Is(err, ErrInvalidFormat) {
		t.Fatalf("WriteLegacyFileV1() error = %v, want ErrInvalidFormat", err)
	}

	upperGraph, err := Build(testEntries(512, 8, 83), configuration)
	if err != nil {
		t.Fatal(err)
	}
	upperNode := -1
	for index := range upperGraph.nodes {
		if upperGraph.nodes[index].level >= 1 {
			upperNode = index
			break
		}
	}
	if upperNode < 0 {
		t.Fatal("test graph has no upper-level node")
	}
	for len(upperGraph.nodes[upperNode].neighbors[1]) <= int(configuration.MaximumConnections) {
		before := len(upperGraph.nodes[upperNode].neighbors[1])
		upperGraph.nodes[upperNode].neighbors[1] = appendMissingNeighbor(upperGraph.nodes[upperNode].neighbors[1], uint32(upperNode), upperGraph.nodes, 1)
		if len(upperGraph.nodes[upperNode].neighbors[1]) == before {
			t.Fatal("test graph cannot extend upper-level adjacency")
		}
	}
	if _, err := WriteFile(context.Background(), filepath.Join(t.TempDir(), "invalid-upper"), validFormatHeader(), upperGraph); !errors.Is(err, ErrInvalidFormat) {
		t.Fatalf("WriteFile() upper-level error = %v, want ErrInvalidFormat", err)
	}
}

func TestFormatCurrentRejectsInvalidNavigationAndSegmentIdentity(t *testing.T) {
	graph, err := Build(testEntries(32, 8, 87), DefaultConfiguration(8, indexmodel.MetricInnerProduct))
	if err != nil {
		t.Fatal(err)
	}
	header := populatedFormatHeader(validFormatHeader(), graph)
	invalidNavigation := header
	invalidNavigation.NavigationMode = "UNKNOWN"
	if err := invalidNavigation.Validate(); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("Validate(navigation) error = %v, want ErrUnsupported", err)
	}
	invalidSelection := header
	invalidSelection.NeighborSelectionMode = "UNKNOWN"
	if err := invalidSelection.Validate(); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("Validate(selection) error = %v, want ErrUnsupported", err)
	}
	invalidSegment := header
	invalidSegment.SegmentID = uuid.NewString()
	if err := invalidSegment.Validate(); !errors.Is(err, ErrInvalidFormat) {
		t.Fatalf("Validate(segment) error = %v, want ErrInvalidFormat", err)
	}
	invalidBase := header
	invalidBase.MaximumBaseConnections = invalidBase.MaximumConnections - 1
	if err := invalidBase.Validate(); !errors.Is(err, ErrInvalidFormat) {
		t.Fatalf("Validate(M0) error = %v, want ErrInvalidFormat", err)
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
	mismatched := append([]byte(nil), raw...)
	binary.LittleEndian.PutUint32(mismatched[8:12], LegacyFormatVersion)
	mismatchedPath := filepath.Join(t.TempDir(), "mismatched")
	if err := os.WriteFile(mismatchedPath, mismatched, 0o600); err != nil {
		t.Fatal(err)
	}
	if reader, _, err := Open(context.Background(), mismatchedPath); !errors.Is(err, ErrInvalidFormat) {
		if reader != nil {
			reader.Close()
		}
		t.Fatalf("Open(prefix/header mismatch) error = %v, want ErrInvalidFormat", err)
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

func appendMissingNeighbor(neighbors []uint32, nodeIndex uint32, nodes []node, level int) []uint32 {
	seen := make(map[uint32]struct{}, len(neighbors)+1)
	for _, neighbor := range neighbors {
		seen[neighbor] = struct{}{}
	}
	for index, candidate := range nodes {
		value := uint32(index)
		if value == nodeIndex || int(candidate.level) < level {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		neighbors = append(neighbors, value)
		sort.Slice(neighbors, func(left, right int) bool { return neighbors[left] < neighbors[right] })
		return neighbors
	}
	return neighbors
}

func populatedFormatHeader(header Header, graph *Graph) Header {
	header.Version = FormatVersion
	header.Algorithm = indexmodel.AlgorithmHNSW
	header.Dimensions = graph.configuration.Dimensions
	header.Metric = graph.configuration.Metric
	header.MaximumConnections = graph.configuration.MaximumConnections
	header.MaximumBaseConnections = graph.configuration.MaximumBaseConnections()
	header.ConstructionEffort = graph.configuration.ConstructionEffort
	header.NavigationMode = graph.configuration.NavigationMode
	header.NavigationNormalization = graph.navigationNormalization
	header.NeighborSelectionMode = graph.configuration.NeighborSelectionMode
	header.CandidateExtension = graph.configuration.CandidateExtension
	header.SegmentOrdinal = 0
	header.SegmentCount = 1
	header.SegmentID = StableSegmentID(header.GenerationID, 0, 1)
	header.EntryPoint = graph.entryPoint
	header.MaximumLevel = graph.maximumLevel
	header.EntryCount = graph.Count()
	return header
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
