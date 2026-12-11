package hnsw

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/search/reference/annqual"
)

const (
	annParameterMatrixEnv                  = "MYCEL_ANN_PARAMETER_MATRIX"
	annMatrixDatasetEnv                    = "MYCEL_ANN_MATRIX_DATASET"
	annMatrixMaximumConnectionsEnv         = "MYCEL_ANN_MATRIX_M"
	annMatrixBaseConnectionMultiplierEnv   = "MYCEL_ANN_MATRIX_M0_MULTIPLIER"
	annMatrixConstructionEffortEnv         = "MYCEL_ANN_MATRIX_EF_CONSTRUCTION"
	annMatrixSegmentEntriesEnv             = "MYCEL_ANN_MATRIX_SEGMENT_ENTRIES"
	annMatrixSelectionModeEnv              = "MYCEL_ANN_MATRIX_SELECTION_MODE"
	annMatrixCandidateExtensionEnv         = "MYCEL_ANN_MATRIX_CANDIDATE_EXTENSION"
	annMatrixNavigationModeEnv             = "MYCEL_ANN_MATRIX_NAVIGATION_MODE"
	annMatrixCandidateBudgetEnv            = "MYCEL_ANN_MATRIX_CANDIDATE_BUDGET"
	annMatrixExactFilteredThresholdEnv     = "MYCEL_ANN_MATRIX_EXACT_FILTERED_THRESHOLD"
	annMatrixRequireQualifiedEffortEnv     = "MYCEL_ANN_MATRIX_REQUIRE_QUALIFIED_EFFORT"
	maximumConcurrentMatrixSegmentSearches = 8
)

type parameterMatrixEvidence struct {
	SchemaVersion            int                              `json:"schema_version"`
	ConfigurationID          string                           `json:"configuration_id"`
	DatasetID                string                           `json:"dataset_id"`
	DatasetClass             string                           `json:"dataset_class"`
	DatasetSHA256            string                           `json:"dataset_sha256"`
	GroundTruthSHA256        string                           `json:"ground_truth_sha256"`
	SourceRevision           string                           `json:"source_revision"`
	SourceClean              bool                             `json:"source_clean"`
	GOOS                     string                           `json:"goos"`
	GOARCH                   string                           `json:"goarch"`
	GoVersion                string                           `json:"go_version"`
	CPU                      string                           `json:"cpu"`
	LogicalCPUs              int                              `json:"logical_cpus"`
	TotalMemoryBytes         uint64                           `json:"total_memory_bytes"`
	AvailableDiskBytes       uint64                           `json:"available_disk_bytes"`
	Population               int                              `json:"population"`
	Dimensions               int                              `json:"dimensions"`
	Metric                   string                           `json:"metric"`
	MaximumConnections       uint32                           `json:"maximum_connections"`
	MaximumBaseConnections   uint32                           `json:"maximum_base_connections"`
	ConstructionEffort       uint32                           `json:"construction_effort"`
	NeighborSelectionMode    string                           `json:"neighbor_selection_mode"`
	CandidateExtension       bool                             `json:"candidate_extension"`
	NavigationMode           string                           `json:"navigation_mode"`
	SegmentEntries           int                              `json:"segment_entries"`
	SegmentCount             int                              `json:"segment_count"`
	CandidateBudget          uint64                           `json:"candidate_budget"`
	ExactFilteredThreshold   int                              `json:"exact_filtered_candidate_threshold"`
	ExactFallbackFilters     []uint32                         `json:"exact_fallback_selectivity_basis_points"`
	BuildNanoseconds         int64                            `json:"build_nanoseconds"`
	WriteNanoseconds         int64                            `json:"write_nanoseconds"`
	OpenNanoseconds          int64                            `json:"open_nanoseconds"`
	BuildTotalAllocatedBytes uint64                           `json:"build_total_allocated_bytes"`
	PeakHeapAllocatedBytes   uint64                           `json:"peak_heap_allocated_bytes"`
	PeakSystemMemoryBytes    uint64                           `json:"peak_system_memory_bytes"`
	ArtifactBytes            uint64                           `json:"artifact_bytes"`
	ArtifactSHA256           string                           `json:"artifact_sha256"`
	VectorSectionBytes       uint64                           `json:"vector_section_bytes"`
	MaximumMappedSearchBytes uint64                           `json:"maximum_mapped_search_bytes"`
	NavigationMinimum        float64                          `json:"navigation_normalization_minimum"`
	NavigationMaximum        float64                          `json:"navigation_normalization_maximum"`
	Recall                   []tuningRecallEvidence           `json:"recall"`
	SearchLatency            []tuningLatencyEvidence          `json:"search_latency"`
	CandidatesExamined       []tuningCandidateEvidence        `json:"candidates_examined"`
	QualifiedEfforts         []int                            `json:"qualified_efforts"`
	MinimumRecallAt10        float64                          `json:"minimum_recall_at_10"`
	MaximumP95Nanoseconds    int64                            `json:"maximum_p95_nanoseconds"`
	SegmentCoverage          []releaseSegmentCoverageEvidence `json:"segment_coverage"`
}

type parameterMatrixConfiguration struct {
	configuration          Configuration
	segmentEntries         int
	candidateBudget        uint64
	exactFilteredThreshold int
}

type parameterMatrixIndex struct {
	readers  []*Reader
	artifact Metadata
	normMin  float64
	normMax  float64
}

func TestControlledANNParameterMatrixEvidence(t *testing.T) {
	if os.Getenv(annParameterMatrixEnv) != "1" {
		t.Skip("set MYCEL_ANN_PARAMETER_MATRIX=1 in the controlled parameter-matrix runner")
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
	datasetID := strings.TrimSpace(os.Getenv(annMatrixDatasetEnv))
	if datasetID == "" {
		datasetID = "ann-representative-clustered-100k-768-v1"
	}
	spec, ok := qualificationDataset(contract, datasetID)
	if !ok || spec.Scale != annqual.ScaleTuning {
		t.Fatalf("ANN parameter-matrix dataset %q must be a TUNING contract dataset", datasetID)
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
	matrix := resolveParameterMatrixConfiguration(t, spec)

	runtime.GC()
	stopMemory := startMemorySampler()
	var beforeBuild, afterBuild runtime.MemStats
	dataset, err := annqual.Generate(spec)
	if err != nil {
		t.Fatal(err)
	}
	if dataset.SHA256 != spec.DatasetSHA256 || truth.DatasetSHA256 != dataset.SHA256 {
		t.Fatalf("dataset digest = %s; want %s", dataset.SHA256, spec.DatasetSHA256)
	}
	entries, indexByID := qualificationEntries(dataset.Population)
	sort.Slice(entries, func(left, right int) bool { return entries[left].ID < entries[right].ID })
	segmentByIndex, err := parameterMatrixSegmentByPopulationIndex(entries, indexByID, matrix.segmentEntries)
	if err != nil {
		t.Fatal(err)
	}
	segmentCoverage, err := summarizeReleaseSegmentCoverage(truth, segmentByIndex, 10)
	if err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&beforeBuild)
	index, buildElapsed, writeElapsed, openElapsed, err := buildParameterMatrixIndex(context.Background(), t.TempDir(), entries, matrix)
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	runtime.ReadMemStats(&afterBuild)
	peaks := stopMemory()

	efforts := []int{200, 400, 800, 1_600, 3_200, 4_096}
	recall, latency, candidates := evaluateParameterMatrixSearch(t, index, matrix.candidateBudget, matrix.exactFilteredThreshold, spec, dataset, truth, indexByID, efforts)
	qualifiedEfforts := qualifiedMatrixEfforts(recall, latency, candidates, contract.MinimumRecallAt10, 50*time.Millisecond)
	evidence := parameterMatrixEvidence{
		SchemaVersion: 1, ConfigurationID: parameterMatrixConfigurationID(matrix), DatasetID: spec.ID, DatasetClass: spec.Class,
		DatasetSHA256: dataset.SHA256, GroundTruthSHA256: groundTruthDigest, SourceRevision: preflight.revision, SourceClean: preflight.clean,
		GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, GoVersion: runtime.Version(), CPU: preflight.cpu, LogicalCPUs: runtime.NumCPU(),
		TotalMemoryBytes: preflight.memory, AvailableDiskBytes: preflight.disk, Population: spec.Population, Dimensions: spec.Dimensions, Metric: spec.Metric,
		MaximumConnections: matrix.configuration.MaximumConnections, MaximumBaseConnections: matrix.configuration.MaximumBaseConnections(),
		ConstructionEffort: matrix.configuration.ConstructionEffort, NeighborSelectionMode: string(matrix.configuration.NeighborSelectionMode),
		CandidateExtension: matrix.configuration.CandidateExtension, NavigationMode: string(matrix.configuration.NavigationMode),
		SegmentEntries: matrix.segmentEntries, SegmentCount: len(index.readers), CandidateBudget: matrix.candidateBudget,
		ExactFilteredThreshold: matrix.exactFilteredThreshold, ExactFallbackFilters: exactFallbackSelectivities(spec, matrix.exactFilteredThreshold),
		BuildNanoseconds: buildElapsed.Nanoseconds(), WriteNanoseconds: writeElapsed.Nanoseconds(), OpenNanoseconds: openElapsed.Nanoseconds(),
		BuildTotalAllocatedBytes: positiveDelta(afterBuild.TotalAlloc, beforeBuild.TotalAlloc), PeakHeapAllocatedBytes: peaks.heap, PeakSystemMemoryBytes: peaks.sys,
		ArtifactBytes: index.artifact.Bytes, ArtifactSHA256: index.artifact.SHA256, VectorSectionBytes: index.VectorSectionBytes(), MaximumMappedSearchBytes: MaximumMappedVectorSearchBytes, NavigationMinimum: index.normMin, NavigationMaximum: index.normMax,
		Recall: recall, SearchLatency: latency, CandidatesExamined: candidates, QualifiedEfforts: qualifiedEfforts,
		MinimumRecallAt10: contract.MinimumRecallAt10, MaximumP95Nanoseconds: int64(50 * time.Millisecond), SegmentCoverage: segmentCoverage,
	}
	raw, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("ann_parameter_matrix_evidence=%s", raw)
	if required := matrixNonNegativeIntEnv(t, annMatrixRequireQualifiedEffortEnv, 0); required != 0 && !containsMatrixEffort(qualifiedEfforts, required) {
		t.Fatalf("ANN parameter-matrix configuration did not qualify at required effort %d; qualified efforts: %v", required, qualifiedEfforts)
	}
}

func resolveParameterMatrixConfiguration(t *testing.T, spec annqual.DatasetSpec) parameterMatrixConfiguration {
	t.Helper()
	maximumConnections := matrixIntEnv(t, annMatrixMaximumConnectionsEnv, 16)
	if maximumConnections != 16 && maximumConnections != 32 && maximumConnections != 64 {
		t.Fatalf("%s must be 16, 32 or 64", annMatrixMaximumConnectionsEnv)
	}
	baseMultiplier := matrixIntEnv(t, annMatrixBaseConnectionMultiplierEnv, 2)
	if baseMultiplier != 1 && baseMultiplier != 2 {
		t.Fatalf("%s must be 1 or 2", annMatrixBaseConnectionMultiplierEnv)
	}
	constructionEffort := matrixIntEnv(t, annMatrixConstructionEffortEnv, 200)
	if constructionEffort != 200 && constructionEffort != 400 && constructionEffort != 800 {
		t.Fatalf("%s must be 200, 400 or 800", annMatrixConstructionEffortEnv)
	}
	segmentEntries := matrixIntEnv(t, annMatrixSegmentEntriesEnv, 25_000)
	if segmentEntries != 25_000 && segmentEntries != 50_000 && segmentEntries != 100_000 {
		t.Fatalf("%s must be 25000, 50000 or 100000", annMatrixSegmentEntriesEnv)
	}
	candidateBudget := uint64(matrixIntEnv(t, annMatrixCandidateBudgetEnv, 500_000))
	if candidateBudget != 50_000 && candidateBudget != 500_000 {
		t.Fatalf("%s must be 50000 or 500000", annMatrixCandidateBudgetEnv)
	}
	exactFilteredThreshold := matrixNonNegativeIntEnv(t, annMatrixExactFilteredThresholdEnv, 0)
	if exactFilteredThreshold > 10_000 {
		t.Fatalf("%s must not exceed 10000", annMatrixExactFilteredThresholdEnv)
	}
	configuration := DefaultConfiguration(uint32(spec.Dimensions), qualificationMetric(t, spec.Metric))
	configuration.MaximumConnections = uint32(maximumConnections)
	configuration.ConstructionEffort = uint32(constructionEffort)
	configuration = configuration.WithMaximumBaseConnections(uint32(maximumConnections * baseMultiplier))
	if value := strings.TrimSpace(os.Getenv(annMatrixSelectionModeEnv)); value != "" {
		configuration.NeighborSelectionMode = NeighborSelectionMode(value)
	}
	if value := strings.TrimSpace(os.Getenv(annMatrixCandidateExtensionEnv)); value != "" {
		parsed, err := strconv.ParseBool(value)
		if err != nil {
			t.Fatalf("%s must be a boolean: %v", annMatrixCandidateExtensionEnv, err)
		}
		configuration.CandidateExtension = parsed
	}
	if value := strings.TrimSpace(os.Getenv(annMatrixNavigationModeEnv)); value != "" {
		configuration.NavigationMode = NavigationMode(value)
	}
	configuration = configuration.Normalized()
	if err := configuration.Validate(); err != nil {
		t.Fatalf("ANN parameter-matrix construction configuration: %v", err)
	}
	return parameterMatrixConfiguration{configuration: configuration, segmentEntries: segmentEntries, candidateBudget: candidateBudget, exactFilteredThreshold: exactFilteredThreshold}
}

func matrixNonNegativeIntEnv(t *testing.T, name string, fallback int) int {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 0 {
		t.Fatalf("%s must be a non-negative integer", name)
	}
	return value
}

func matrixIntEnv(t *testing.T, name string, fallback int) int {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		t.Fatalf("%s must be a positive integer", name)
	}
	return value
}

func parameterMatrixConfigurationID(matrix parameterMatrixConfiguration) string {
	selection := strings.ToLower(string(matrix.configuration.NeighborSelectionMode))
	navigation := strings.ToLower(string(matrix.configuration.NavigationMode))
	return fmt.Sprintf("m%d-m0%d-efc%d-seg%d-%s-ext%t-%s-cb%d-xf%d", matrix.configuration.MaximumConnections, matrix.configuration.MaximumBaseConnections(), matrix.configuration.ConstructionEffort, matrix.segmentEntries, selection, matrix.configuration.CandidateExtension, navigation, matrix.candidateBudget, matrix.exactFilteredThreshold)
}

func buildParameterMatrixIndex(ctx context.Context, directory string, entries []Entry, matrix parameterMatrixConfiguration) (*parameterMatrixIndex, time.Duration, time.Duration, time.Duration, error) {
	segmentCount := (len(entries) + matrix.segmentEntries - 1) / matrix.segmentEntries
	if segmentCount < 1 {
		return nil, 0, 0, 0, errors.New("ANN parameter matrix requires a non-empty population")
	}
	index := &parameterMatrixIndex{normMin: 0, normMax: 0}
	artifactHasher := sha256.New()
	var buildElapsed, writeElapsed, openElapsed time.Duration
	var artifactBytes uint64
	var length [8]byte
	for ordinal := 0; ordinal < segmentCount; ordinal++ {
		if err := ctx.Err(); err != nil {
			index.Close()
			return nil, 0, 0, 0, err
		}
		start := ordinal * matrix.segmentEntries
		end := minInt(start+matrix.segmentEntries, len(entries))
		buildStarted := time.Now()
		// The qualification runner retains the source population for authoritative
		// reranking after construction, so it must not transfer vector ownership.
		graph, err := BuildContext(ctx, entries[start:end], matrix.configuration)
		buildElapsed += time.Since(buildStarted)
		if err != nil {
			index.Close()
			return nil, 0, 0, 0, err
		}
		normalization := graph.NavigationNormalization()
		if ordinal == 0 || normalization < index.normMin {
			index.normMin = normalization
		}
		if ordinal == 0 || normalization > index.normMax {
			index.normMax = normalization
		}
		path := filepath.Join(directory, fmt.Sprintf("segment-%06d.mycelhnsw", ordinal))
		writeStarted := time.Now()
		metadata, err := WriteSegmentFile(ctx, path, validFormatHeader(), graph, WriteOptions{
			NavigationMode: matrix.configuration.NavigationMode, SegmentOrdinal: uint32(ordinal), SegmentCount: uint32(segmentCount),
		})
		writeElapsed += time.Since(writeStarted)
		if err != nil {
			index.Close()
			return nil, 0, 0, 0, err
		}
		openStarted := time.Now()
		reader, opened, err := Open(ctx, path)
		openElapsed += time.Since(openStarted)
		if err != nil {
			index.Close()
			return nil, 0, 0, 0, err
		}
		if metadata != opened {
			_ = reader.Close()
			index.Close()
			return nil, 0, 0, 0, errors.New("ANN parameter-matrix segment metadata changed on reopen")
		}
		index.readers = append(index.readers, reader)
		artifactBytes += metadata.Bytes
		binary.LittleEndian.PutUint64(length[:], metadata.Bytes)
		_, _ = artifactHasher.Write(length[:])
		_, _ = artifactHasher.Write([]byte(metadata.SHA256))
		graph = nil
		runtime.GC()
	}
	index.artifact = Metadata{Bytes: artifactBytes, SHA256: hex.EncodeToString(artifactHasher.Sum(nil))}
	return index, buildElapsed, writeElapsed, openElapsed, nil
}

func (index *parameterMatrixIndex) VectorSectionBytes() uint64 {
	if index == nil {
		return 0
	}
	var total uint64
	for _, reader := range index.readers {
		if reader != nil {
			total += reader.VectorSectionBytes()
		}
	}
	return total
}

func (index *parameterMatrixIndex) Close() error {
	if index == nil {
		return nil
	}
	var joined error
	for _, reader := range index.readers {
		joined = errors.Join(joined, reader.Close())
	}
	index.readers = nil
	return joined
}

func evaluateParameterMatrixSearch(t *testing.T, index *parameterMatrixIndex, candidateBudget uint64, exactFilteredThreshold int, spec annqual.DatasetSpec, dataset annqual.Dataset, truth annqual.GroundTruth, indexByID map[string]uint32, efforts []int) ([]tuningRecallEvidence, []tuningLatencyEvidence, []tuningCandidateEvidence) {
	t.Helper()
	type key struct {
		query       int
		selectivity uint32
	}
	expected := make(map[key]map[uint32]struct{}, len(truth.Records))
	for _, record := range truth.Records {
		values := make(map[uint32]struct{}, minInt(10, len(record.Indexes)))
		for rank := 0; rank < len(record.Indexes) && rank < 10; rank++ {
			values[record.Indexes[rank]] = struct{}{}
		}
		expected[key{query: record.QueryIndex, selectivity: record.SelectivityBasisPoint}] = values
	}
	type aggregate struct {
		matches, denominator int
		durations            []time.Duration
		examined             uint64
		truncated            int
	}
	aggregates := make(map[[2]uint64]*aggregate)
	seed, err := annqual.ParseSeed(spec.Seed)
	if err != nil {
		t.Fatal(err)
	}
	idByIndex := make([]string, len(dataset.Population))
	for id, index := range indexByID {
		idByIndex[index] = id
	}
	eligibleIndexes := parameterMatrixEligibleIndexes(spec, seed)
	for queryIndex, query := range dataset.Queries {
		for _, selectivity := range spec.FilterSelectivityBasisPoints {
			want := expected[key{query: queryIndex, selectivity: selectivity}]
			for _, effort := range efforts {
				started := time.Now()
				var result SearchResult
				var reranked []Candidate
				eligible := eligibleIndexes[selectivity]
				if exactFilteredThreshold != 0 && len(eligible) <= exactFilteredThreshold {
					reranked = exactParameterMatrixCandidates(query, spec.Metric, dataset.Population, eligible, idByIndex, 10)
					result.Examined = uint64(len(eligible))
				} else {
					var searchErr error
					result, searchErr = searchParameterMatrixSegments(context.Background(), index.readers, candidateBudget, query, effort, func(id string) bool {
						return annqual.Eligible(seed, int(indexByID[id]), selectivity)
					})
					if searchErr != nil {
						t.Fatal(searchErr)
					}
					reranked = rerankParameterMatrixCandidates(result.Candidates, query, spec.Metric, dataset.Population, indexByID, 10)
				}
				valueKey := [2]uint64{uint64(effort), uint64(selectivity)}
				value := aggregates[valueKey]
				if value == nil {
					value = &aggregate{}
					aggregates[valueKey] = value
				}
				value.durations = append(value.durations, time.Since(started))
				value.denominator += len(want)
				value.examined += result.Examined
				if result.Truncated {
					value.truncated++
				}
				for _, candidate := range reranked {
					if _, ok := want[indexByID[candidate.ID]]; ok {
						value.matches++
					}
				}
			}
		}
	}
	recall := make([]tuningRecallEvidence, 0, len(efforts)*len(spec.FilterSelectivityBasisPoints))
	latency := make([]tuningLatencyEvidence, 0, len(efforts))
	candidates := make([]tuningCandidateEvidence, 0, len(efforts))
	for _, effort := range efforts {
		allDurations := make([]time.Duration, 0, len(dataset.Queries)*len(spec.FilterSelectivityBasisPoints))
		var examined uint64
		truncated := 0
		for _, selectivity := range spec.FilterSelectivityBasisPoints {
			value := aggregates[[2]uint64{uint64(effort), uint64(selectivity)}]
			recall = append(recall, tuningRecallEvidence{Effort: effort, SelectivityBasisPoints: selectivity, Matches: value.matches, Denominator: value.denominator, RecallAt10: float64(value.matches) / float64(value.denominator)})
			allDurations = append(allDurations, value.durations...)
			examined += value.examined
			truncated += value.truncated
		}
		latency = append(latency, tuningLatencyEvidence{Effort: effort, Samples: len(allDurations), P50Nanoseconds: percentile(allDurations, 0.50).Nanoseconds(), P95Nanoseconds: percentile(allDurations, 0.95).Nanoseconds(), P99Nanoseconds: percentile(allDurations, 0.99).Nanoseconds()})
		candidates = append(candidates, tuningCandidateEvidence{Effort: effort, Examined: examined, TruncatedSearches: truncated})
	}
	return recall, latency, candidates
}

func parameterMatrixEligibleIndexes(spec annqual.DatasetSpec, seed uint64) map[uint32][]uint32 {
	out := make(map[uint32][]uint32, len(spec.FilterSelectivityBasisPoints))
	for _, selectivity := range spec.FilterSelectivityBasisPoints {
		values := make([]uint32, 0)
		for index := 0; index < spec.Population; index++ {
			if annqual.Eligible(seed, index, selectivity) {
				values = append(values, uint32(index))
			}
		}
		out[selectivity] = values
	}
	return out
}

func exactFallbackSelectivities(spec annqual.DatasetSpec, threshold int) []uint32 {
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

func exactParameterMatrixCandidates(query []float32, metric string, population [][]float32, eligible []uint32, idByIndex []string, limit int) []Candidate {
	type scored struct {
		index uint32
		score float64
	}
	values := make([]scored, 0, len(eligible))
	for _, index := range eligible {
		values = append(values, scored{index: index, score: annqual.Score(metric, query, population[index])})
	}
	sort.Slice(values, func(left, right int) bool {
		return values[left].score > values[right].score || values[left].score == values[right].score && values[left].index < values[right].index
	})
	if len(values) > limit {
		values = values[:limit]
	}
	out := make([]Candidate, len(values))
	for index, value := range values {
		out[index] = Candidate{ID: idByIndex[value.index], Score: value.score}
	}
	return out
}

type parameterSegmentOutcome struct {
	result SearchResult
	err    error
}

func searchParameterMatrixSegments(ctx context.Context, readers []*Reader, candidateBudget uint64, query []float32, effort int, eligible func(string) bool) (SearchResult, error) {
	if len(readers) == 0 {
		return SearchResult{Candidates: []Candidate{}}, nil
	}
	budgets := make([]uint64, len(readers))
	base, remainder := candidateBudget/uint64(len(readers)), candidateBudget%uint64(len(readers))
	for index := range budgets {
		budgets[index] = base
		if uint64(index) < remainder {
			budgets[index]++
		}
	}
	outcomes := make([]parameterSegmentOutcome, len(readers))
	workers := minInt(len(readers), maximumConcurrentMatrixSegmentSearches)
	work := make(chan int)
	var wait sync.WaitGroup
	wait.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func() {
			defer wait.Done()
			for index := range work {
				if budgets[index] == 0 {
					outcomes[index].result.Truncated = true
					continue
				}
				limit := 10
				if budgets[index] < uint64(limit) {
					limit = int(budgets[index])
				}
				result, err := readers[index].SearchContext(ctx, query, SearchOptions{Limit: limit, Effort: effort, MaximumCandidates: budgets[index], Eligible: eligible})
				outcomes[index] = parameterSegmentOutcome{result: result, err: err}
			}
		}()
	}
	for index := range readers {
		work <- index
	}
	close(work)
	wait.Wait()
	merged := make(map[string]Candidate)
	result := SearchResult{}
	for _, outcome := range outcomes {
		if outcome.err != nil {
			return SearchResult{}, outcome.err
		}
		result.Examined += outcome.result.Examined
		result.UniqueNodes += outcome.result.UniqueNodes
		result.Truncated = result.Truncated || outcome.result.Truncated
		for _, candidate := range outcome.result.Candidates {
			merged[candidate.ID] = candidate
		}
	}
	result.Candidates = make([]Candidate, 0, len(merged))
	for _, candidate := range merged {
		result.Candidates = append(result.Candidates, candidate)
	}
	sort.Slice(result.Candidates, func(left, right int) bool { return result.Candidates[left].ID < result.Candidates[right].ID })
	return result, nil
}

func rerankParameterMatrixCandidates(candidates []Candidate, query []float32, metric string, population [][]float32, indexByID map[string]uint32, limit int) []Candidate {
	out := make([]Candidate, 0, len(candidates))
	for _, candidate := range candidates {
		index := indexByID[candidate.ID]
		candidate.Score = annqual.Score(metric, query, population[index])
		out = append(out, candidate)
	}
	sort.Slice(out, func(left, right int) bool {
		if out[left].Score == out[right].Score {
			return indexByID[out[left].ID] < indexByID[out[right].ID]
		}
		return out[left].Score > out[right].Score
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

func containsMatrixEffort(values []int, target int) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func qualifiedMatrixEfforts(recall []tuningRecallEvidence, latency []tuningLatencyEvidence, candidates []tuningCandidateEvidence, minimumRecall float64, maximumP95 time.Duration) []int {
	qualified := make([]int, 0)
	for _, latencyValue := range latency {
		if time.Duration(latencyValue.P95Nanoseconds) >= maximumP95 {
			continue
		}
		valid := true
		for _, recallValue := range recall {
			if recallValue.Effort == latencyValue.Effort && recallValue.RecallAt10 < minimumRecall {
				valid = false
				break
			}
		}
		for _, candidateValue := range candidates {
			if candidateValue.Effort == latencyValue.Effort && candidateValue.TruncatedSearches != 0 {
				valid = false
				break
			}
		}
		if valid {
			qualified = append(qualified, latencyValue.Effort)
		}
	}
	return qualified
}
