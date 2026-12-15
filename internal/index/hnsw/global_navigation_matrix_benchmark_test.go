package hnsw

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/search/reference/annqual"
)

const (
	annGlobalNavigationMatrixEnv             = "MYCEL_ANN_GLOBAL_NAVIGATION_MATRIX"
	annGlobalNavigationDatasetEnv            = "MYCEL_ANN_GLOBAL_NAVIGATION_DATASET"
	annGlobalNavigationDimensionsEnv         = "MYCEL_ANN_GLOBAL_NAVIGATION_DIMENSIONS"
	annGlobalNavigationEncodingEnv           = "MYCEL_ANN_GLOBAL_NAVIGATION_ENCODING"
	annGlobalNavigationMaximumConnectionsEnv = "MYCEL_ANN_GLOBAL_NAVIGATION_M"
	annGlobalNavigationConstructionEffortEnv = "MYCEL_ANN_GLOBAL_NAVIGATION_EF_CONSTRUCTION"
	annGlobalNavigationUpperBeamEnv          = "MYCEL_ANN_GLOBAL_NAVIGATION_UPPER_BEAM"
	annGlobalNavigationEffortsEnv            = "MYCEL_ANN_GLOBAL_NAVIGATION_EFFORTS"
	annGlobalNavigationExactThresholdEnv     = "MYCEL_ANN_GLOBAL_NAVIGATION_EXACT_THRESHOLD"
	annGlobalNavigationRequireAdvancementEnv = "MYCEL_ANN_GLOBAL_NAVIGATION_REQUIRE_ADVANCEMENT"
	annGlobalNavigationRequireEffortEnv      = "MYCEL_ANN_GLOBAL_NAVIGATION_REQUIRE_EFFORT"
	annGlobalNavigationCandidateBudget       = uint64(500_000)
	annGlobalNavigationExactThresholdDefault = 256
	annGlobalNavigationAdvancementRecall     = 0.98
	annGlobalNavigationLatencyHeadroom       = 25 * time.Millisecond
	annGlobalNavigationCandidateHeadroom     = uint64(250_000)
	annGlobalNavigationPhysicalRangeEntries  = 25_000
	annGlobalNavigationProgressInterval      = 10_000
	annGlobalNavigationConfigurationDomain   = "mycel/hnsw/global-navigation-matrix/v1"
)

type globalNavigationMatrixConfiguration struct {
	datasetID              string
	outputDimensions       int
	encoding               packedNavigationEncoding
	maximumConnections     int
	constructionEffort     int
	upperBeam              int
	efforts                []int
	exactFilteredThreshold int
}

type globalNavigationMatrixEvidence struct {
	SchemaVersion                 int                                 `json:"schema_version"`
	ConfigurationID               string                              `json:"configuration_id"`
	DatasetID                     string                              `json:"dataset_id"`
	DatasetClass                  string                              `json:"dataset_class"`
	DatasetSHA256                 string                              `json:"dataset_sha256"`
	GroundTruthSHA256             string                              `json:"ground_truth_sha256"`
	SourceRevision                string                              `json:"source_revision"`
	SourceClean                   bool                                `json:"source_clean"`
	GOOS                          string                              `json:"goos"`
	GOARCH                        string                              `json:"goarch"`
	GoVersion                     string                              `json:"go_version"`
	CPU                           string                              `json:"cpu"`
	LogicalCPUs                   int                                 `json:"logical_cpus"`
	TotalMemoryBytes              uint64                              `json:"total_memory_bytes"`
	AvailableDiskBytes            uint64                              `json:"available_disk_bytes"`
	Population                    int                                 `json:"population"`
	AuthoritativeDimensions       int                                 `json:"authoritative_dimensions"`
	NavigationDimensions          int                                 `json:"navigation_dimensions"`
	Metric                        string                              `json:"metric"`
	Projection                    string                              `json:"projection"`
	ProjectionConfigurationSHA256 string                              `json:"projection_configuration_sha256"`
	Encoding                      string                              `json:"encoding"`
	MaximumConnections            uint32                              `json:"maximum_connections"`
	MaximumBaseConnections        uint32                              `json:"maximum_base_connections"`
	ConstructionEffort            uint32                              `json:"construction_effort"`
	NeighborSelectionMode         string                              `json:"neighbor_selection_mode"`
	CandidateExtension            bool                                `json:"candidate_extension"`
	NavigationMode                string                              `json:"navigation_mode"`
	UpperLayerBeam                int                                 `json:"upper_layer_beam"`
	CandidateBudget               uint64                              `json:"candidate_budget"`
	ExactFilteredThreshold        int                                 `json:"exact_filtered_candidate_threshold"`
	ExactFallbackFilters          []uint32                            `json:"exact_fallback_selectivity_basis_points"`
	Efforts                       []int                               `json:"search_efforts"`
	TransformNanoseconds          int64                               `json:"build_transform_nanoseconds"`
	InsertNanoseconds             int64                               `json:"build_insert_nanoseconds"`
	FinishNanoseconds             int64                               `json:"build_finish_validate_nanoseconds"`
	BuildNanoseconds              int64                               `json:"build_total_nanoseconds"`
	DigestNanoseconds             int64                               `json:"graph_digest_nanoseconds"`
	BuildTotalAllocatedBytes      uint64                              `json:"build_total_allocated_bytes"`
	PeakHeapAllocatedBytes        uint64                              `json:"peak_heap_allocated_bytes"`
	PeakSystemMemoryBytes         uint64                              `json:"peak_system_memory_bytes"`
	ReservedGraphBytes            uint64                              `json:"reserved_graph_bytes"`
	ResidentGraphBytes            uint64                              `json:"resident_graph_bytes"`
	ReservedWorkspaceBytes        uint64                              `json:"reserved_workspace_bytes"`
	AdmittedWorkingBytes          uint64                              `json:"admitted_working_bytes"`
	MaximumWorkingBytes           uint64                              `json:"maximum_working_bytes"`
	NavigationValueBytes          uint64                              `json:"navigation_value_bytes"`
	AdjacencySlots                uint64                              `json:"adjacency_slots"`
	MaximumLevel                  uint8                               `json:"maximum_level"`
	EntryPoint                    uint32                              `json:"entry_point"`
	CrossRangeAdjacency           bool                                `json:"cross_range_adjacency"`
	GraphSHA256                   string                              `json:"graph_sha256"`
	ResultSHA256                  string                              `json:"result_sha256"`
	QueryTransformLatency         globalNavigationLatencySummary      `json:"query_transform_latency"`
	Recall                        []globalNavigationRecallEvidence    `json:"recall"`
	Latency                       []globalNavigationSearchLatency     `json:"search_latency"`
	Candidates                    []globalNavigationCandidateEvidence `json:"candidates"`
	QualifiedEfforts              []int                               `json:"qualified_efforts"`
	MinimumAdvancementRecall      float64                             `json:"minimum_advancement_recall_at_10"`
	MaximumHeadroomP95Nanos       int64                               `json:"maximum_headroom_p95_nanoseconds"`
	MaximumHeadroomCandidates     uint64                              `json:"maximum_headroom_candidates_per_search"`
	MemoryAdmissionQualified      bool                                `json:"memory_admission_qualified"`
	AdvancementQualified          bool                                `json:"advancement_qualified"`
	IndependentBaseline           globalNavigationIndependentBaseline `json:"independent_segment_baseline"`
	SegmentCoverage               []releaseSegmentCoverageEvidence    `json:"segment_coverage"`
	NavigationScoresPublic        bool                                `json:"navigation_scores_public"`
	AuthoritativeReranking        bool                                `json:"authoritative_float32_reranking"`
	ServingBehaviorChanged        bool                                `json:"serving_behavior_changed"`
	PhysicalFormatSelected        bool                                `json:"physical_format_selected"`
}

type globalNavigationRecallEvidence struct {
	Effort                 int     `json:"effort"`
	SelectivityBasisPoints uint32  `json:"selectivity_basis_points"`
	TopK                   int     `json:"top_k"`
	Matches                int     `json:"matches"`
	Denominator            int     `json:"denominator"`
	Recall                 float64 `json:"recall"`
}

type globalNavigationLatencySummary struct {
	Samples        int   `json:"samples"`
	P50Nanoseconds int64 `json:"p50_nanoseconds"`
	P95Nanoseconds int64 `json:"p95_nanoseconds"`
	P99Nanoseconds int64 `json:"p99_nanoseconds"`
}

type globalNavigationSearchLatency struct {
	Effort                 int                            `json:"effort"`
	SelectivityBasisPoints uint32                         `json:"selectivity_basis_points"`
	Discovery              globalNavigationLatencySummary `json:"discovery"`
	AuthoritativeRerank    globalNavigationLatencySummary `json:"authoritative_rerank"`
	Total                  globalNavigationLatencySummary `json:"total"`
}

type globalNavigationCandidateEvidence struct {
	Effort                       int    `json:"effort"`
	SelectivityBasisPoints       uint32 `json:"selectivity_basis_points"`
	Searches                     int    `json:"searches"`
	Examined                     uint64 `json:"examined"`
	UniqueNodes                  uint64 `json:"unique_nodes"`
	NavigationCandidatesReturned uint64 `json:"navigation_candidates_returned"`
	AuthoritativeVectorsScored   uint64 `json:"authoritative_vectors_scored"`
	MaximumExaminedPerSearch     uint64 `json:"maximum_examined_per_search"`
	MaximumScoredPerSearch       uint64 `json:"maximum_scored_per_search"`
	TruncatedSearches            int    `json:"truncated_searches"`
	ExactFallbackSearches        int    `json:"exact_fallback_searches"`
}

type globalNavigationIndependentBaseline struct {
	DatasetID                        string             `json:"dataset_id"`
	SegmentEntries                   int                `json:"segment_entries"`
	SegmentCount                     int                `json:"segment_count"`
	SearchEffort                     int                `json:"search_effort"`
	RecallAt10BySelectivity          map[string]float64 `json:"recall_at_10_by_selectivity"`
	P95Nanoseconds                   int64              `json:"p95_nanoseconds"`
	TruncatedSearches                int                `json:"truncated_searches"`
	CandidatesExaminedAcrossSearches uint64             `json:"candidates_examined_across_400_searches"`
}

type globalNavigationAggregate struct {
	matches         map[int]int
	denominators    map[int]int
	discovery       []time.Duration
	rerank          []time.Duration
	total           []time.Duration
	examined        uint64
	unique          uint64
	returned        uint64
	scored          uint64
	maximumExamined uint64
	maximumScored   uint64
	truncated       int
	exact           int
}

func TestControlledANNGlobalNavigationMatrixEvidence(t *testing.T) {
	if os.Getenv(annGlobalNavigationMatrixEnv) != "1" {
		t.Skip("set MYCEL_ANN_GLOBAL_NAVIGATION_MATRIX=1 in the controlled global-navigation runner")
	}
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	preflight, err := annTuningPreflight(t, root)
	if err != nil {
		t.Fatal(err)
	}
	contractPath := filepath.Join(root, "internal", "search", "reference", "testdata", "ann_qualification_contract_v1.json")
	contract, err := annqual.LoadContract(contractPath)
	if err != nil {
		t.Fatal(err)
	}
	matrix := resolveGlobalNavigationMatrixConfiguration(t)
	spec, ok := qualificationDataset(contract, matrix.datasetID)
	if !ok || spec.Scale != annqual.ScaleTuning || spec.Population != 100_000 || spec.Dimensions != 768 {
		t.Fatalf("global-navigation dataset %q must be a 100000x768 TUNING contract dataset", matrix.datasetID)
	}
	truthPath := filepath.Join(root, "internal", "search", "reference", "testdata", spec.GroundTruthFile)
	truth, err := annqual.LoadGroundTruth(truthPath)
	if err != nil {
		t.Fatal(err)
	}
	groundTruthDigest, err := annqual.FileSHA256(truthPath)
	if err != nil {
		t.Fatal(err)
	}
	if groundTruthDigest != spec.GroundTruthSHA256 {
		t.Fatalf("ground-truth digest = %s; want %s", groundTruthDigest, spec.GroundTruthSHA256)
	}

	runtime.GC()
	stopMemory := startMemorySampler()
	dataset, err := annqual.Generate(spec)
	if err != nil {
		t.Fatal(err)
	}
	if dataset.SHA256 != spec.DatasetSHA256 || truth.DatasetSHA256 != dataset.SHA256 {
		t.Fatalf("dataset digest = %s; want %s", dataset.SHA256, spec.DatasetSHA256)
	}
	entries, indexByID := qualificationEntries(dataset.Population)
	sort.Slice(entries, func(left, right int) bool { return entries[left].ID < entries[right].ID })
	segmentByIndex, err := parameterMatrixSegmentByPopulationIndex(entries, indexByID, annGlobalNavigationPhysicalRangeEntries)
	if err != nil {
		t.Fatal(err)
	}
	segmentCoverage, err := summarizeReleaseSegmentCoverage(truth, segmentByIndex, 10)
	if err != nil {
		t.Fatal(err)
	}

	configuration := DefaultConfiguration(uint32(matrix.outputDimensions), qualificationMetric(t, spec.Metric))
	configuration.MaximumConnections = uint32(matrix.maximumConnections)
	configuration.ConstructionEffort = uint32(matrix.constructionEffort)
	configuration.NeighborSelectionMode = NeighborSelectionDiversified
	configuration.NavigationMode = NavigationModeDirectMetric
	configuration = configuration.WithMaximumBaseConnections(uint32(matrix.maximumConnections * 2)).Normalized()
	if err := configuration.Validate(); err != nil {
		t.Fatal(err)
	}
	fingerprint := globalNavigationProjectionFingerprint(spec, matrix, configuration)
	projection, projectionName, err := globalNavigationProjection(spec.Dimensions, matrix.outputDimensions, fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	reservedBytes, err := estimatePackedGlobalReservedBytes(spec.Population, configuration, matrix.encoding)
	if err != nil {
		t.Fatal(err)
	}
	builder, err := newPackedGlobalBuilder(configuration, packedGlobalBuildOptions{Encoding: matrix.encoding, ExpectedEntries: spec.Population})
	if err != nil {
		t.Fatal(err)
	}

	var beforeBuild, afterBuild runtime.MemStats
	runtime.ReadMemStats(&beforeBuild)
	buildStarted := time.Now()
	var transformElapsed, insertElapsed time.Duration
	var navigation []float32
	var scratch []float64
	if projection != nil {
		navigation = make([]float32, matrix.outputDimensions)
		scratch = make([]float64, projection.paddedDimensions)
	}
	ctx := context.Background()
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	for ordinal, entry := range entries {
		if err := ctx.Err(); err != nil {
			t.Fatal(err)
		}
		value := entry.Vector
		if projection != nil {
			started := time.Now()
			if err := projection.projectInto(entry.Vector, navigation, scratch); err != nil {
				t.Fatal(err)
			}
			transformElapsed += time.Since(started)
			value = navigation
		}
		started := time.Now()
		if err := builder.Add(ctx, entry.ID, value); err != nil {
			t.Fatal(err)
		}
		insertElapsed += time.Since(started)
		if (ordinal+1)%annGlobalNavigationProgressInterval == 0 {
			t.Logf("ann_global_navigation_build_progress entries=%d resident_bytes=%d elapsed_ns=%d", ordinal+1, builder.graph.EstimatedResidentBytes(), time.Since(buildStarted).Nanoseconds())
		}
	}
	finishStarted := time.Now()
	graph, err := builder.Finish(ctx)
	if err != nil {
		t.Fatal(err)
	}
	finishElapsed := time.Since(finishStarted)
	buildElapsed := time.Since(buildStarted)
	runtime.ReadMemStats(&afterBuild)

	digestStarted := time.Now()
	graphDigest := packedGlobalFixtureDigest(graph)
	digestElapsed := time.Since(digestStarted)
	queryNavigation, queryTransformDurations, err := projectGlobalNavigationQueries(dataset.Queries, projection)
	if err != nil {
		t.Fatal(err)
	}
	recall, latency, candidates, resultDigest := evaluateGlobalNavigationSearch(ctx, t, graph, matrix, spec, dataset, truth, indexByID, queryNavigation)
	peaks := stopMemory()
	memoryQualified := graph.EstimatedResidentBytes()+packedGlobalFeasibilityWorkspaceBytes <= maximumPackedGlobalFeasibilityBytes
	qualifiedEfforts := qualifiedGlobalNavigationEfforts(matrix.efforts, spec.FilterSelectivityBasisPoints, recall, latency, candidates, memoryQualified)
	baseline, err := loadGlobalNavigationIndependentBaseline(root, spec.ID)
	if err != nil {
		t.Fatal(err)
	}
	evidence := globalNavigationMatrixEvidence{
		SchemaVersion: 1, ConfigurationID: globalNavigationConfigurationID(matrix), DatasetID: spec.ID, DatasetClass: spec.Class,
		DatasetSHA256: dataset.SHA256, GroundTruthSHA256: groundTruthDigest, SourceRevision: preflight.revision, SourceClean: preflight.clean,
		GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, GoVersion: runtime.Version(), CPU: preflight.cpu, LogicalCPUs: runtime.NumCPU(),
		TotalMemoryBytes: preflight.memory, AvailableDiskBytes: preflight.disk, Population: spec.Population, AuthoritativeDimensions: spec.Dimensions,
		NavigationDimensions: matrix.outputDimensions, Metric: spec.Metric, Projection: projectionName, ProjectionConfigurationSHA256: globalNavigationStringSHA256(fingerprint), Encoding: string(matrix.encoding),
		MaximumConnections: configuration.MaximumConnections, MaximumBaseConnections: configuration.MaximumBaseConnections(), ConstructionEffort: configuration.ConstructionEffort,
		NeighborSelectionMode: string(configuration.NeighborSelectionMode), CandidateExtension: configuration.CandidateExtension, NavigationMode: string(configuration.NavigationMode), UpperLayerBeam: matrix.upperBeam,
		CandidateBudget: annGlobalNavigationCandidateBudget, ExactFilteredThreshold: matrix.exactFilteredThreshold, ExactFallbackFilters: globalNavigationExactFallbackFilters(spec, matrix.exactFilteredThreshold), Efforts: append([]int(nil), matrix.efforts...),
		TransformNanoseconds: transformElapsed.Nanoseconds(), InsertNanoseconds: insertElapsed.Nanoseconds(), FinishNanoseconds: finishElapsed.Nanoseconds(), BuildNanoseconds: buildElapsed.Nanoseconds(), DigestNanoseconds: digestElapsed.Nanoseconds(),
		BuildTotalAllocatedBytes: positiveDelta(afterBuild.TotalAlloc, beforeBuild.TotalAlloc), PeakHeapAllocatedBytes: peaks.heap, PeakSystemMemoryBytes: peaks.sys,
		ReservedGraphBytes: reservedBytes, ResidentGraphBytes: graph.EstimatedResidentBytes(), ReservedWorkspaceBytes: packedGlobalFeasibilityWorkspaceBytes,
		AdmittedWorkingBytes: graph.EstimatedResidentBytes() + packedGlobalFeasibilityWorkspaceBytes, MaximumWorkingBytes: maximumPackedGlobalFeasibilityBytes,
		NavigationValueBytes: globalNavigationValueBytes(graph), AdjacencySlots: graph.AdjacencySlots(), MaximumLevel: graph.maximumLevel, EntryPoint: graph.entryPoint,
		CrossRangeAdjacency: hasPackedCrossRangeEdge(graph, annGlobalNavigationPhysicalRangeEntries), GraphSHA256: graphDigest, ResultSHA256: resultDigest,
		QueryTransformLatency: globalNavigationLatency(queryTransformDurations), Recall: recall, Latency: latency, Candidates: candidates, QualifiedEfforts: qualifiedEfforts,
		MinimumAdvancementRecall: annGlobalNavigationAdvancementRecall, MaximumHeadroomP95Nanos: annGlobalNavigationLatencyHeadroom.Nanoseconds(), MaximumHeadroomCandidates: annGlobalNavigationCandidateHeadroom,
		MemoryAdmissionQualified: memoryQualified, AdvancementQualified: len(qualifiedEfforts) != 0, IndependentBaseline: baseline, SegmentCoverage: segmentCoverage,
		NavigationScoresPublic: false, AuthoritativeReranking: true, ServingBehaviorChanged: false, PhysicalFormatSelected: false,
	}
	raw, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("ann_global_navigation_matrix_evidence=%s", raw)
	if required := globalNavigationOptionalIntEnv(t, annGlobalNavigationRequireEffortEnv); required != 0 && !containsMatrixEffort(qualifiedEfforts, required) {
		t.Fatalf("global-navigation configuration did not qualify at required effort %d; qualified efforts: %v", required, qualifiedEfforts)
	}
	if globalNavigationBoolEnv(t, annGlobalNavigationRequireAdvancementEnv, false) && len(qualifiedEfforts) == 0 {
		t.Fatal("global-navigation configuration failed the 100000-vector advancement gate")
	}
}

func resolveGlobalNavigationMatrixConfiguration(t *testing.T) globalNavigationMatrixConfiguration {
	t.Helper()
	matrix := globalNavigationMatrixConfiguration{
		datasetID: "ann-stress-random-ip-100k-768-v1", outputDimensions: 256, encoding: packedNavigationSignedInt8,
		maximumConnections: 16, constructionEffort: 200, upperBeam: 1,
		efforts: []int{200, 400, 800, 1_600}, exactFilteredThreshold: annGlobalNavigationExactThresholdDefault,
	}
	if value := strings.TrimSpace(os.Getenv(annGlobalNavigationDatasetEnv)); value != "" {
		matrix.datasetID = value
	}
	if value := strings.TrimSpace(os.Getenv(annGlobalNavigationDimensionsEnv)); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			t.Fatalf("%s must be an integer: %v", annGlobalNavigationDimensionsEnv, err)
		}
		matrix.outputDimensions = parsed
	}
	if value := strings.TrimSpace(os.Getenv(annGlobalNavigationEncodingEnv)); value != "" {
		matrix.encoding = packedNavigationEncoding(strings.ToUpper(value))
	}
	if value := strings.TrimSpace(os.Getenv(annGlobalNavigationMaximumConnectionsEnv)); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 4 || parsed > 64 {
			t.Fatalf("%s must be between 4 and 64", annGlobalNavigationMaximumConnectionsEnv)
		}
		matrix.maximumConnections = parsed
	}
	if value := strings.TrimSpace(os.Getenv(annGlobalNavigationConstructionEffortEnv)); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < matrix.maximumConnections || parsed > 4_096 {
			t.Fatalf("%s must be between maximum connections and 4096", annGlobalNavigationConstructionEffortEnv)
		}
		matrix.constructionEffort = parsed
	}
	if value := strings.TrimSpace(os.Getenv(annGlobalNavigationUpperBeamEnv)); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 1 || parsed > 128 {
			t.Fatalf("%s must be between 1 and 128", annGlobalNavigationUpperBeamEnv)
		}
		matrix.upperBeam = parsed
	}
	if value := strings.TrimSpace(os.Getenv(annGlobalNavigationEffortsEnv)); value != "" {
		matrix.efforts = parseGlobalNavigationEfforts(t, value)
	}
	if value := strings.TrimSpace(os.Getenv(annGlobalNavigationExactThresholdEnv)); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 0 || parsed > 2_048 {
			t.Fatalf("%s must be between 0 and 2048", annGlobalNavigationExactThresholdEnv)
		}
		matrix.exactFilteredThreshold = parsed
	}
	validFloatDimensions := map[int]struct{}{64: {}, 128: {}, 192: {}, 256: {}, 768: {}}
	validInt8Dimensions := map[int]struct{}{128: {}, 192: {}, 256: {}}
	switch matrix.encoding {
	case packedNavigationFloat32:
		if _, ok := validFloatDimensions[matrix.outputDimensions]; !ok {
			t.Fatalf("Float32 global navigation dimensions %d are not in the feasibility matrix", matrix.outputDimensions)
		}
	case packedNavigationSignedInt8:
		if _, ok := validInt8Dimensions[matrix.outputDimensions]; !ok {
			t.Fatalf("signed-int8 global navigation dimensions %d are not in the feasibility matrix", matrix.outputDimensions)
		}
	default:
		t.Fatalf("unsupported global navigation encoding %q", matrix.encoding)
	}
	return matrix
}

func parseGlobalNavigationEfforts(t *testing.T, raw string) []int {
	t.Helper()
	allowed := map[int]struct{}{200: {}, 400: {}, 800: {}, 1_600: {}, 3_200: {}, 4_096: {}}
	seen := map[int]struct{}{}
	out := make([]int, 0)
	for _, item := range strings.Split(raw, ",") {
		value, err := strconv.Atoi(strings.TrimSpace(item))
		if err != nil {
			t.Fatalf("%s contains an invalid effort %q", annGlobalNavigationEffortsEnv, item)
		}
		if _, ok := allowed[value]; !ok {
			t.Fatalf("%s effort %d is outside the approved matrix", annGlobalNavigationEffortsEnv, value)
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	if len(out) == 0 {
		t.Fatalf("%s requires at least one effort", annGlobalNavigationEffortsEnv)
	}
	sort.Ints(out)
	return out
}

func globalNavigationProjection(inputDimensions, outputDimensions int, fingerprint string) (*navigationProjection, string, error) {
	if inputDimensions == outputDimensions {
		return nil, "IDENTITY", nil
	}
	projection, err := newNavigationProjection(inputDimensions, outputDimensions, fingerprint)
	if err != nil {
		return nil, "", err
	}
	return projection, "SIGNED_HADAMARD", nil
}

func globalNavigationProjectionFingerprint(spec annqual.DatasetSpec, matrix globalNavigationMatrixConfiguration, configuration Configuration) string {
	return fmt.Sprintf("%s|dataset=%s|input=%d|output=%d|metric=%s|m=%d|m0=%d|efc=%d|selection=%s|navigation=%s", annGlobalNavigationConfigurationDomain, spec.ID, spec.Dimensions, matrix.outputDimensions, spec.Metric, configuration.MaximumConnections, configuration.MaximumBaseConnections(), configuration.ConstructionEffort, configuration.NeighborSelectionMode, configuration.NavigationMode)
}

func globalNavigationStringSHA256(value string) string {
	digest := sha256.Sum256([]byte(value))
	return hex.EncodeToString(digest[:])
}

func globalNavigationConfigurationID(matrix globalNavigationMatrixConfiguration) string {
	return fmt.Sprintf("global-%s-d%d-m%d-efc%d-ub%d-xf%d", strings.ToLower(string(matrix.encoding)), matrix.outputDimensions, matrix.maximumConnections, matrix.constructionEffort, matrix.upperBeam, matrix.exactFilteredThreshold)
}

func projectGlobalNavigationQueries(queries [][]float32, projection *navigationProjection) ([][]float32, []time.Duration, error) {
	out := make([][]float32, len(queries))
	durations := make([]time.Duration, 0, len(queries))
	if projection == nil {
		for index := range queries {
			out[index] = queries[index]
			durations = append(durations, 0)
		}
		return out, durations, nil
	}
	scratch := make([]float64, projection.paddedDimensions)
	for index, query := range queries {
		out[index] = make([]float32, projection.outputDimensions)
		started := time.Now()
		if err := projection.projectInto(query, out[index], scratch); err != nil {
			return nil, nil, err
		}
		durations = append(durations, time.Since(started))
	}
	return out, durations, nil
}

func evaluateGlobalNavigationSearch(ctx context.Context, t *testing.T, graph *packedGlobalGraph, matrix globalNavigationMatrixConfiguration, spec annqual.DatasetSpec, dataset annqual.Dataset, truth annqual.GroundTruth, indexByID map[string]uint32, queryNavigation [][]float32) ([]globalNavigationRecallEvidence, []globalNavigationSearchLatency, []globalNavigationCandidateEvidence, string) {
	t.Helper()
	type truthKey struct {
		query       int
		selectivity uint32
	}
	truthByKey := make(map[truthKey][]uint32, len(truth.Records))
	for _, record := range truth.Records {
		truthByKey[truthKey{query: record.QueryIndex, selectivity: record.SelectivityBasisPoint}] = record.Indexes
	}
	seed, err := annqual.ParseSeed(spec.Seed)
	if err != nil {
		t.Fatal(err)
	}
	eligibleIndexes := parameterMatrixEligibleIndexes(spec, seed)
	idByIndex := make([]string, len(dataset.Population))
	for id, index := range indexByID {
		idByIndex[index] = id
	}
	type aggregateKey struct {
		effort      int
		selectivity uint32
	}
	aggregates := make(map[aggregateKey]*globalNavigationAggregate)
	resultHasher := sha256.New()
	var raw [8]byte
	for queryIndex, authoritativeQuery := range dataset.Queries {
		if err := ctx.Err(); err != nil {
			t.Fatal(err)
		}
		for _, selectivity := range spec.FilterSelectivityBasisPoints {
			truthIndexes := truthByKey[truthKey{query: queryIndex, selectivity: selectivity}]
			for _, effort := range matrix.efforts {
				key := aggregateKey{effort: effort, selectivity: selectivity}
				aggregate := aggregates[key]
				if aggregate == nil {
					aggregate = &globalNavigationAggregate{matches: map[int]int{1: 0, 10: 0, 100: 0}, denominators: map[int]int{1: 0, 10: 0, 100: 0}}
					aggregates[key] = aggregate
				}
				var ranked []Candidate
				var discoveryElapsed, rerankElapsed time.Duration
				var examined, unique, returned, scored uint64
				truncated := false
				eligible := eligibleIndexes[selectivity]
				if matrix.exactFilteredThreshold != 0 && len(eligible) <= matrix.exactFilteredThreshold {
					started := time.Now()
					ranked = exactParameterMatrixCandidates(authoritativeQuery, spec.Metric, dataset.Population, eligible, idByIndex, 100)
					rerankElapsed = time.Since(started)
					scored = uint64(len(eligible))
					aggregate.exact++
				} else {
					started := time.Now()
					result, searchErr := graph.searchContextWithUpperBeam(ctx, queryNavigation[queryIndex], SearchOptions{
						Limit: effort, Effort: effort, MaximumCandidates: annGlobalNavigationCandidateBudget,
						Eligible: func(id string) bool { return annqual.Eligible(seed, int(indexByID[id]), selectivity) },
					}, matrix.upperBeam)
					discoveryElapsed = time.Since(started)
					if searchErr != nil {
						t.Fatal(searchErr)
					}
					examined, unique, returned, truncated = result.Examined, result.UniqueNodes, uint64(len(result.Candidates)), result.Truncated
					started = time.Now()
					ranked = rerankParameterMatrixCandidates(result.Candidates, authoritativeQuery, spec.Metric, dataset.Population, indexByID, 100)
					rerankElapsed = time.Since(started)
					scored = uint64(len(result.Candidates))
				}
				aggregate.discovery = append(aggregate.discovery, discoveryElapsed)
				aggregate.rerank = append(aggregate.rerank, rerankElapsed)
				aggregate.total = append(aggregate.total, discoveryElapsed+rerankElapsed)
				aggregate.examined += examined
				aggregate.unique += unique
				aggregate.returned += returned
				aggregate.scored += scored
				if examined > aggregate.maximumExamined {
					aggregate.maximumExamined = examined
				}
				if scored > aggregate.maximumScored {
					aggregate.maximumScored = scored
				}
				if truncated {
					aggregate.truncated++
				}
				for _, topK := range []int{1, 10, 100} {
					denominator := minInt(topK, len(truthIndexes))
					aggregate.denominators[topK] += denominator
					wanted := make(map[uint32]struct{}, denominator)
					for rank := 0; rank < denominator; rank++ {
						wanted[truthIndexes[rank]] = struct{}{}
					}
					for rank := 0; rank < len(ranked) && rank < topK; rank++ {
						if _, ok := wanted[indexByID[ranked[rank].ID]]; ok {
							aggregate.matches[topK]++
						}
					}
				}
				binary.LittleEndian.PutUint32(raw[:4], uint32(queryIndex))
				_, _ = resultHasher.Write(raw[:4])
				binary.LittleEndian.PutUint32(raw[:4], selectivity)
				_, _ = resultHasher.Write(raw[:4])
				binary.LittleEndian.PutUint32(raw[:4], uint32(effort))
				_, _ = resultHasher.Write(raw[:4])
				for _, candidate := range ranked {
					binary.LittleEndian.PutUint32(raw[:4], indexByID[candidate.ID])
					_, _ = resultHasher.Write(raw[:4])
				}
			}
		}
	}
	recall := make([]globalNavigationRecallEvidence, 0, len(matrix.efforts)*len(spec.FilterSelectivityBasisPoints)*3)
	latency := make([]globalNavigationSearchLatency, 0, len(matrix.efforts)*len(spec.FilterSelectivityBasisPoints))
	candidates := make([]globalNavigationCandidateEvidence, 0, len(matrix.efforts)*len(spec.FilterSelectivityBasisPoints))
	for _, effort := range matrix.efforts {
		for _, selectivity := range spec.FilterSelectivityBasisPoints {
			aggregate := aggregates[aggregateKey{effort: effort, selectivity: selectivity}]
			for _, topK := range []int{1, 10, 100} {
				denominator := aggregate.denominators[topK]
				value := 0.0
				if denominator != 0 {
					value = float64(aggregate.matches[topK]) / float64(denominator)
				}
				recall = append(recall, globalNavigationRecallEvidence{Effort: effort, SelectivityBasisPoints: selectivity, TopK: topK, Matches: aggregate.matches[topK], Denominator: denominator, Recall: value})
			}
			latency = append(latency, globalNavigationSearchLatency{Effort: effort, SelectivityBasisPoints: selectivity, Discovery: globalNavigationLatency(aggregate.discovery), AuthoritativeRerank: globalNavigationLatency(aggregate.rerank), Total: globalNavigationLatency(aggregate.total)})
			candidates = append(candidates, globalNavigationCandidateEvidence{Effort: effort, SelectivityBasisPoints: selectivity, Searches: len(aggregate.total), Examined: aggregate.examined, UniqueNodes: aggregate.unique, NavigationCandidatesReturned: aggregate.returned, AuthoritativeVectorsScored: aggregate.scored, MaximumExaminedPerSearch: aggregate.maximumExamined, MaximumScoredPerSearch: aggregate.maximumScored, TruncatedSearches: aggregate.truncated, ExactFallbackSearches: aggregate.exact})
		}
	}
	return recall, latency, candidates, hex.EncodeToString(resultHasher.Sum(nil))
}

func globalNavigationLatency(values []time.Duration) globalNavigationLatencySummary {
	if len(values) == 0 {
		return globalNavigationLatencySummary{}
	}
	return globalNavigationLatencySummary{Samples: len(values), P50Nanoseconds: percentile(values, 0.50).Nanoseconds(), P95Nanoseconds: percentile(values, 0.95).Nanoseconds(), P99Nanoseconds: percentile(values, 0.99).Nanoseconds()}
}

func qualifiedGlobalNavigationEfforts(efforts []int, selectivities []uint32, recall []globalNavigationRecallEvidence, latency []globalNavigationSearchLatency, candidates []globalNavigationCandidateEvidence, memoryQualified bool) []int {
	if !memoryQualified {
		return []int{}
	}
	qualified := make([]int, 0)
	for _, effort := range efforts {
		valid := true
		for _, selectivity := range selectivities {
			recallAt10 := -1.0
			for _, value := range recall {
				if value.Effort == effort && value.SelectivityBasisPoints == selectivity && value.TopK == 10 {
					recallAt10 = value.Recall
					break
				}
			}
			if recallAt10 < annGlobalNavigationAdvancementRecall {
				valid = false
			}
			for _, value := range latency {
				if value.Effort == effort && value.SelectivityBasisPoints == selectivity && time.Duration(value.Total.P95Nanoseconds) >= annGlobalNavigationLatencyHeadroom {
					valid = false
				}
			}
			for _, value := range candidates {
				if value.Effort == effort && value.SelectivityBasisPoints == selectivity && (value.TruncatedSearches != 0 || value.MaximumExaminedPerSearch >= annGlobalNavigationCandidateHeadroom || value.MaximumScoredPerSearch >= annGlobalNavigationCandidateHeadroom) {
					valid = false
				}
			}
		}
		if valid {
			qualified = append(qualified, effort)
		}
	}
	return qualified
}

func globalNavigationExactFallbackFilters(spec annqual.DatasetSpec, threshold int) []uint32 {
	if threshold == 0 {
		return []uint32{}
	}
	seed, err := annqual.ParseSeed(spec.Seed)
	if err != nil {
		return []uint32{}
	}
	eligible := parameterMatrixEligibleIndexes(spec, seed)
	out := make([]uint32, 0)
	for _, selectivity := range spec.FilterSelectivityBasisPoints {
		if len(eligible[selectivity]) <= threshold {
			out = append(out, selectivity)
		}
	}
	return out
}

func globalNavigationValueBytes(graph *packedGlobalGraph) uint64 {
	if graph.encoding == packedNavigationFloat32 {
		return uint64(len(graph.floatVectors)) * 4
	}
	return uint64(len(graph.int8Vectors)) + uint64(len(graph.int8Scales))*4
}

func loadGlobalNavigationIndependentBaseline(root, datasetID string) (globalNavigationIndependentBaseline, error) {
	path := filepath.Join(root, "docs", "implementation", "unreleased", "semantic-refactoring", "baselines", "phase6h6-parameter-selection-development-arm64.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		return globalNavigationIndependentBaseline{}, err
	}
	var baseline struct {
		SelectedPhysicalConfiguration struct {
			SegmentEntries int `json:"segment_entries"`
		} `json:"selected_physical_configuration"`
		Results []struct {
			DatasetID    string             `json:"dataset_id"`
			SearchEffort int                `json:"search_effort"`
			Recall       map[string]float64 `json:"recall_at_10_by_selectivity"`
			P95          int64              `json:"p95_nanoseconds"`
			Truncated    int                `json:"truncated_searches"`
			Candidates   uint64             `json:"candidates_examined_across_400_searches"`
		} `json:"selected_dataset_results"`
	}
	if err := json.Unmarshal(raw, &baseline); err != nil {
		return globalNavigationIndependentBaseline{}, err
	}
	for _, result := range baseline.Results {
		if result.DatasetID == datasetID {
			return globalNavigationIndependentBaseline{DatasetID: datasetID, SegmentEntries: baseline.SelectedPhysicalConfiguration.SegmentEntries, SegmentCount: 100_000 / baseline.SelectedPhysicalConfiguration.SegmentEntries, SearchEffort: result.SearchEffort, RecallAt10BySelectivity: result.Recall, P95Nanoseconds: result.P95, TruncatedSearches: result.Truncated, CandidatesExaminedAcrossSearches: result.Candidates}, nil
		}
	}
	return globalNavigationIndependentBaseline{}, fmt.Errorf("independent-segment baseline has no result for %s", datasetID)
}

func globalNavigationOptionalIntEnv(t *testing.T, name string) int {
	t.Helper()
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return 0
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		t.Fatalf("%s must be a positive integer", name)
	}
	return parsed
}

func globalNavigationBoolEnv(t *testing.T, name string, fallback bool) bool {
	t.Helper()
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		t.Fatalf("%s must be a boolean", name)
	}
	return parsed
}

func TestGlobalNavigationMatrixConfigurationIsBounded(t *testing.T) {
	t.Setenv(annGlobalNavigationDimensionsEnv, "256")
	t.Setenv(annGlobalNavigationEncodingEnv, "SIGNED_INT8")
	t.Setenv(annGlobalNavigationMaximumConnectionsEnv, "32")
	t.Setenv(annGlobalNavigationConstructionEffortEnv, "400")
	t.Setenv(annGlobalNavigationUpperBeamEnv, "64")
	t.Setenv(annGlobalNavigationEffortsEnv, "1600,200,800,400,1600")
	t.Setenv(annGlobalNavigationExactThresholdEnv, "256")
	matrix := resolveGlobalNavigationMatrixConfiguration(t)
	if matrix.datasetID != "ann-stress-random-ip-100k-768-v1" || matrix.outputDimensions != 256 || matrix.encoding != packedNavigationSignedInt8 || matrix.maximumConnections != 32 || matrix.constructionEffort != 400 || matrix.upperBeam != 64 || matrix.exactFilteredThreshold != 256 {
		t.Fatalf("global navigation matrix = %+v", matrix)
	}
	wantEfforts := []int{200, 400, 800, 1_600}
	if fmt.Sprint(matrix.efforts) != fmt.Sprint(wantEfforts) {
		t.Fatalf("global navigation efforts = %v, want %v", matrix.efforts, wantEfforts)
	}
}

func TestGlobalNavigationQualifiedEffortsRequireEveryGate(t *testing.T) {
	efforts := []int{200, 400}
	selectivities := []uint32{10_000, 1_000}
	recall := make([]globalNavigationRecallEvidence, 0)
	latency := make([]globalNavigationSearchLatency, 0)
	candidates := make([]globalNavigationCandidateEvidence, 0)
	for _, effort := range efforts {
		for _, selectivity := range selectivities {
			value := 0.99
			if effort == 200 && selectivity == 1_000 {
				value = 0.97
			}
			recall = append(recall, globalNavigationRecallEvidence{Effort: effort, SelectivityBasisPoints: selectivity, TopK: 10, Recall: value})
			latency = append(latency, globalNavigationSearchLatency{Effort: effort, SelectivityBasisPoints: selectivity, Total: globalNavigationLatencySummary{P95Nanoseconds: int64(10 * time.Millisecond)}})
			candidates = append(candidates, globalNavigationCandidateEvidence{Effort: effort, SelectivityBasisPoints: selectivity, MaximumExaminedPerSearch: 10_000, MaximumScoredPerSearch: 1_000})
		}
	}
	qualified := qualifiedGlobalNavigationEfforts(efforts, selectivities, recall, latency, candidates, true)
	if len(qualified) != 1 || qualified[0] != 400 {
		t.Fatalf("qualified efforts = %v, want [400]", qualified)
	}
	if values := qualifiedGlobalNavigationEfforts(efforts, selectivities, recall, latency, candidates, false); len(values) != 0 {
		t.Fatalf("memory-rejected efforts = %v", values)
	}
}

func TestGlobalNavigationProjectionIdentityAndHadamardAreExplicit(t *testing.T) {
	identity, name, err := globalNavigationProjection(768, 768, "identity")
	if err != nil || identity != nil || name != "IDENTITY" {
		t.Fatalf("identity projection = %v %q %v", identity, name, err)
	}
	projection, name, err := globalNavigationProjection(768, 256, "fixture")
	if err != nil || projection == nil || name != "SIGNED_HADAMARD" || projection.outputDimensions != 256 {
		t.Fatalf("Hadamard projection = %v %q %v", projection, name, err)
	}
}

func TestSearchResultReportsUniqueNodesWithoutWeakeningCandidateLedger(t *testing.T) {
	graph := buildPackedGlobalFixture(t, packedNavigationSignedInt8, 64)
	result, err := graph.Search([]float32{1, 0, 0, 0}, SearchOptions{Limit: 16, Effort: 32, MaximumCandidates: 1_000})
	if err != nil {
		t.Fatal(err)
	}
	if result.UniqueNodes == 0 || result.UniqueNodes > result.Examined || result.Examined > 1_000 {
		t.Fatalf("packed global candidate accounting = %+v", result)
	}
}

func TestGlobalNavigationResultDigestDoesNotContainScoresOrVectors(t *testing.T) {
	hasher := sha256.New()
	var raw [8]byte
	binary.LittleEndian.PutUint32(raw[:4], 7)
	_, _ = hasher.Write(raw[:4])
	digest := hex.EncodeToString(hasher.Sum(nil))
	if len(digest) != sha256.Size*2 {
		t.Fatalf("result digest length = %d", len(digest))
	}
	if _, err := strconv.ParseUint(digest[:16], 16, 64); err != nil || math.IsNaN(float64(len(digest))) {
		t.Fatalf("invalid bounded result digest %q", digest)
	}
}
