package vamana

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	"github.com/myceldb/mycel/internal/search/reference/annqual"
)

const (
	matrixEnabledEnv          = "MYCEL_ANN_VAMANA_MATRIX"
	matrixDatasetEnv          = "MYCEL_ANN_VAMANA_DATASET"
	matrixDegreeEnv           = "MYCEL_ANN_VAMANA_R"
	matrixConstructionListEnv = "MYCEL_ANN_VAMANA_L_BUILD"
	matrixAlphaEnv            = "MYCEL_ANN_VAMANA_ALPHA"
	matrixPassesEnv           = "MYCEL_ANN_VAMANA_PASSES"
	matrixEffortsEnv          = "MYCEL_ANN_VAMANA_EFFORTS"
	matrixExactThresholdEnv   = "MYCEL_ANN_VAMANA_EXACT_THRESHOLD"
	matrixRequireAdvanceEnv   = "MYCEL_ANN_VAMANA_REQUIRE_ADVANCEMENT"
	matrixCandidateBudget     = uint64(500_000)
	matrixCandidateHeadroom   = uint64(250_000)
	matrixExactThreshold      = 256
	matrixMinimumRecall       = 0.98
	matrixLatencyHeadroom     = 25 * time.Millisecond
)

type matrixConfiguration struct {
	datasetID      string
	degree         int
	constructionL  int
	alpha          float64
	passes         int
	efforts        []int
	exactThreshold int
}

type matrixEvidence struct {
	SchemaVersion              int                       `json:"schema_version"`
	ConfigurationID            string                    `json:"configuration_id"`
	Algorithm                  string                    `json:"algorithm"`
	DatasetID                  string                    `json:"dataset_id"`
	DatasetClass               string                    `json:"dataset_class"`
	DatasetSHA256              string                    `json:"dataset_sha256"`
	GroundTruthSHA256          string                    `json:"ground_truth_sha256"`
	SourceRevision             string                    `json:"source_revision"`
	SourceClean                bool                      `json:"source_clean"`
	GOOS                       string                    `json:"goos"`
	GOARCH                     string                    `json:"goarch"`
	GoVersion                  string                    `json:"go_version"`
	CPU                        string                    `json:"cpu"`
	LogicalCPUs                int                       `json:"logical_cpus"`
	TotalMemoryBytes           uint64                    `json:"total_memory_bytes"`
	AvailableDiskBytes         uint64                    `json:"available_disk_bytes"`
	Population                 int                       `json:"population"`
	Dimensions                 int                       `json:"dimensions"`
	Metric                     string                    `json:"metric"`
	Degree                     uint32                    `json:"degree"`
	ConstructionListSize       uint32                    `json:"construction_list_size"`
	Alpha                      float64                   `json:"alpha"`
	Passes                     uint32                    `json:"passes"`
	EntryPoint                 uint32                    `json:"entry_point"`
	CandidateBudget            uint64                    `json:"candidate_budget"`
	ExactFilteredThreshold     int                       `json:"exact_filtered_candidate_threshold"`
	ExactFallbackSelectivities []uint32                  `json:"exact_fallback_selectivity_basis_points"`
	SearchEfforts              []int                     `json:"search_efforts"`
	BuildNanoseconds           int64                     `json:"build_nanoseconds"`
	BuildTotalAllocatedBytes   uint64                    `json:"build_total_allocated_bytes"`
	PeakHeapAllocatedBytes     uint64                    `json:"peak_heap_allocated_bytes"`
	PeakSystemMemoryBytes      uint64                    `json:"peak_system_memory_bytes"`
	ReservedGraphBytes         uint64                    `json:"reserved_graph_bytes"`
	ResidentGraphBytes         uint64                    `json:"resident_graph_bytes"`
	ReservedWorkspaceBytes     uint64                    `json:"reserved_workspace_bytes"`
	AdmittedWorkingBytes       uint64                    `json:"admitted_working_bytes"`
	MaximumWorkingBytes        uint64                    `json:"maximum_working_bytes"`
	NavigationValueBytes       uint64                    `json:"navigation_value_bytes"`
	AdjacencySlots             uint64                    `json:"adjacency_slots"`
	GraphSHA256                string                    `json:"graph_sha256"`
	ResultSHA256               string                    `json:"result_sha256"`
	Recall                     []matrixRecall            `json:"recall"`
	Latency                    []matrixSearchLatency     `json:"search_latency"`
	Candidates                 []matrixCandidateEvidence `json:"candidates"`
	QualifiedEfforts           []int                     `json:"qualified_efforts"`
	MinimumAdvancementRecall   float64                   `json:"minimum_advancement_recall_at_10"`
	MaximumHeadroomP95Nanos    int64                     `json:"maximum_headroom_p95_nanoseconds"`
	MaximumHeadroomCandidates  uint64                    `json:"maximum_headroom_candidates_per_search"`
	MemoryAdmissionQualified   bool                      `json:"memory_admission_qualified"`
	AdvancementQualified       bool                      `json:"advancement_qualified"`
	NavigationScoresPublic     bool                      `json:"navigation_scores_public"`
	AuthoritativeReranking     bool                      `json:"authoritative_float32_reranking"`
	ServingBehaviorChanged     bool                      `json:"serving_behavior_changed"`
	PhysicalFormatSelected     bool                      `json:"physical_format_selected"`
}

type matrixRecall struct {
	Effort                 int     `json:"effort"`
	SelectivityBasisPoints uint32  `json:"selectivity_basis_points"`
	TopK                   int     `json:"top_k"`
	Matches                int     `json:"matches"`
	Denominator            int     `json:"denominator"`
	Recall                 float64 `json:"recall"`
}

type latencySummary struct {
	Samples        int   `json:"samples"`
	P50Nanoseconds int64 `json:"p50_nanoseconds"`
	P95Nanoseconds int64 `json:"p95_nanoseconds"`
	P99Nanoseconds int64 `json:"p99_nanoseconds"`
}

type matrixSearchLatency struct {
	Effort                 int            `json:"effort"`
	SelectivityBasisPoints uint32         `json:"selectivity_basis_points"`
	Discovery              latencySummary `json:"discovery"`
	AuthoritativeRerank    latencySummary `json:"authoritative_rerank"`
	Total                  latencySummary `json:"total"`
}

type matrixCandidateEvidence struct {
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

type matrixAggregate struct {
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

type qualificationEntry struct {
	id     string
	vector []float32
}

func TestControlledVamanaMatrixEvidence(t *testing.T) {
	if os.Getenv(matrixEnabledEnv) != "1" {
		t.Skip("set MYCEL_ANN_VAMANA_MATRIX=1 in the controlled Vamana runner")
	}
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	preflight, err := matrixPreflight(root)
	if err != nil {
		t.Fatal(err)
	}
	if !preflight.clean {
		t.Fatal("Vamana matrix requires a clean source tree")
	}
	contract, err := annqual.LoadContract(filepath.Join(root, "internal", "search", "reference", "testdata", "ann_qualification_contract_v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	matrix := resolveMatrixConfiguration(t)
	spec, ok := matrixDataset(contract, matrix.datasetID)
	if !ok || spec.Scale != annqual.ScaleTuning || spec.Population != 100_000 || spec.Dimensions != 768 {
		t.Fatalf("Vamana dataset %q must be a 100000x768 TUNING contract dataset", matrix.datasetID)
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
	stopMemory := startMatrixMemorySampler()
	memoryStopped := false
	defer func() {
		if !memoryStopped {
			_ = stopMemory()
		}
	}()
	dataset, err := annqual.Generate(spec)
	if err != nil {
		t.Fatal(err)
	}
	if dataset.SHA256 != spec.DatasetSHA256 || truth.DatasetSHA256 != dataset.SHA256 {
		t.Fatalf("dataset digest = %s; want %s", dataset.SHA256, spec.DatasetSHA256)
	}
	entries, indexByID := matrixEntries(dataset.Population)
	sort.Slice(entries, func(left, right int) bool { return entries[left].id < entries[right].id })
	configuration := defaultConfiguration(uint32(spec.Dimensions), matrixMetric(t, spec.Metric))
	configuration.Degree = uint32(matrix.degree)
	configuration.ConstructionListSize = uint32(matrix.constructionL)
	configuration.Alpha = matrix.alpha
	configuration.Passes = uint32(matrix.passes)
	reserved, err := estimateReservedBytes(spec.Population, configuration)
	if err != nil {
		t.Fatal(err)
	}

	var beforeBuild, afterBuild runtime.MemStats
	runtime.ReadMemStats(&beforeBuild)
	buildStarted := time.Now()
	builder, err := newBuilder(configuration, buildOptions{
		ExpectedEntries: spec.Population,
		Progress: func(progress buildProgress) {
			t.Logf("ann_vamana_build_progress pass=%d entries=%d resident_bytes=%d elapsed_ns=%d", progress.Pass, progress.ProcessedEntries, progress.ResidentBytes, time.Since(buildStarted).Nanoseconds())
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	for _, entry := range entries {
		if err := builder.add(ctx, entry.id, entry.vector); err != nil {
			t.Fatal(err)
		}
	}
	graph, err := builder.finish(ctx)
	if err != nil {
		t.Fatal(err)
	}
	buildElapsed := time.Since(buildStarted)
	runtime.ReadMemStats(&afterBuild)
	graphDigest := matrixGraphDigest(graph)
	recall, latency, candidates, resultDigest := evaluateMatrix(ctx, t, graph, matrix, spec, dataset, truth, indexByID)
	peaks := stopMemory()
	memoryStopped = true
	memoryQualified := graph.estimatedResidentBytes()+feasibilityWorkspaceBytes <= maximumFeasibilityBytes
	qualified := qualifiedMatrixEfforts(matrix.efforts, spec.FilterSelectivityBasisPoints, recall, latency, candidates, memoryQualified)
	evidence := matrixEvidence{
		SchemaVersion: 1, ConfigurationID: matrixConfigurationID(matrix), Algorithm: "VAMANA", DatasetID: spec.ID, DatasetClass: spec.Class,
		DatasetSHA256: dataset.SHA256, GroundTruthSHA256: groundTruthDigest, SourceRevision: preflight.revision, SourceClean: preflight.clean,
		GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, GoVersion: runtime.Version(), CPU: preflight.cpu, LogicalCPUs: runtime.NumCPU(),
		TotalMemoryBytes: preflight.memory, AvailableDiskBytes: preflight.disk, Population: spec.Population, Dimensions: spec.Dimensions, Metric: spec.Metric,
		Degree: configuration.Degree, ConstructionListSize: configuration.ConstructionListSize, Alpha: configuration.Alpha, Passes: configuration.Passes, EntryPoint: graph.entryPoint,
		CandidateBudget: matrixCandidateBudget, ExactFilteredThreshold: matrix.exactThreshold, ExactFallbackSelectivities: matrixExactFallbackSelectivities(spec, matrix.exactThreshold), SearchEfforts: append([]int(nil), matrix.efforts...),
		BuildNanoseconds: buildElapsed.Nanoseconds(), BuildTotalAllocatedBytes: positiveDelta(afterBuild.TotalAlloc, beforeBuild.TotalAlloc), PeakHeapAllocatedBytes: peaks.heap, PeakSystemMemoryBytes: peaks.sys,
		ReservedGraphBytes: reserved, ResidentGraphBytes: graph.estimatedResidentBytes(), ReservedWorkspaceBytes: feasibilityWorkspaceBytes, AdmittedWorkingBytes: graph.estimatedResidentBytes() + feasibilityWorkspaceBytes,
		MaximumWorkingBytes: maximumFeasibilityBytes, NavigationValueBytes: uint64(len(graph.vectors)) * 4, AdjacencySlots: graph.adjacencySlots(), GraphSHA256: graphDigest, ResultSHA256: resultDigest,
		Recall: recall, Latency: latency, Candidates: candidates, QualifiedEfforts: qualified, MinimumAdvancementRecall: matrixMinimumRecall, MaximumHeadroomP95Nanos: matrixLatencyHeadroom.Nanoseconds(),
		MaximumHeadroomCandidates: matrixCandidateHeadroom, MemoryAdmissionQualified: memoryQualified, AdvancementQualified: len(qualified) != 0,
		NavigationScoresPublic: false, AuthoritativeReranking: true, ServingBehaviorChanged: false, PhysicalFormatSelected: false,
	}
	raw, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("ann_vamana_matrix_evidence=%s", raw)
	if matrixBoolEnv(t, matrixRequireAdvanceEnv, false) && len(qualified) == 0 {
		t.Fatal("Vamana configuration failed the 100000-vector advancement gate")
	}
}

func resolveMatrixConfiguration(t *testing.T) matrixConfiguration {
	t.Helper()
	value := matrixConfiguration{
		datasetID: "ann-stress-random-ip-100k-768-v1", degree: 64, constructionL: 200,
		alpha: 1.2, passes: 2, efforts: []int{400, 800, 1_600}, exactThreshold: matrixExactThreshold,
	}
	if raw := strings.TrimSpace(os.Getenv(matrixDatasetEnv)); raw != "" {
		value.datasetID = raw
	}
	value.degree = matrixIntEnv(t, matrixDegreeEnv, value.degree, 32, 64)
	value.constructionL = matrixIntEnv(t, matrixConstructionListEnv, value.constructionL, value.degree, 400)
	if raw := strings.TrimSpace(os.Getenv(matrixAlphaEnv)); raw != "" {
		parsed, err := strconv.ParseFloat(raw, 64)
		if err != nil || parsed < 1 || parsed > 2 {
			t.Fatalf("%s must be between 1 and 2", matrixAlphaEnv)
		}
		value.alpha = parsed
	}
	value.passes = matrixIntEnv(t, matrixPassesEnv, value.passes, 1, 2)
	if raw := strings.TrimSpace(os.Getenv(matrixEffortsEnv)); raw != "" {
		value.efforts = parseMatrixEfforts(t, raw)
	}
	value.exactThreshold = matrixIntEnv(t, matrixExactThresholdEnv, value.exactThreshold, 0, 2_048)
	configuration := defaultConfiguration(768, indexmodel.MetricInnerProduct)
	configuration.Degree = uint32(value.degree)
	configuration.ConstructionListSize = uint32(value.constructionL)
	configuration.Alpha = value.alpha
	configuration.Passes = uint32(value.passes)
	if err := configuration.validate(); err != nil {
		t.Fatal(err)
	}
	return value
}

func parseMatrixEfforts(t *testing.T, raw string) []int {
	t.Helper()
	allowed := map[int]struct{}{100: {}, 200: {}, 400: {}, 800: {}, 1_600: {}, 3_200: {}, 4_096: {}}
	seen := map[int]struct{}{}
	out := make([]int, 0)
	for _, item := range strings.Split(raw, ",") {
		parsed, err := strconv.Atoi(strings.TrimSpace(item))
		if err != nil {
			t.Fatalf("%s contains invalid effort %q", matrixEffortsEnv, item)
		}
		if _, ok := allowed[parsed]; !ok {
			t.Fatalf("%s effort %d is outside the approved matrix", matrixEffortsEnv, parsed)
		}
		if _, ok := seen[parsed]; ok {
			continue
		}
		seen[parsed] = struct{}{}
		out = append(out, parsed)
	}
	if len(out) == 0 {
		t.Fatalf("%s requires at least one effort", matrixEffortsEnv)
	}
	sort.Ints(out)
	return out
}

func matrixIntEnv(t *testing.T, name string, fallback, minimum, maximum int) int {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < minimum || parsed > maximum {
		t.Fatalf("%s must be between %d and %d", name, minimum, maximum)
	}
	return parsed
}

func matrixBoolEnv(t *testing.T, name string, fallback bool) bool {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(raw)
	if err != nil {
		t.Fatalf("%s must be a boolean", name)
	}
	return parsed
}

func matrixConfigurationID(value matrixConfiguration) string {
	alpha := strings.ReplaceAll(strconv.FormatFloat(value.alpha, 'f', -1, 64), ".", "p")
	return fmt.Sprintf("vamana-f32-d768-r%d-lb%d-a%s-p%d-xf%d", value.degree, value.constructionL, alpha, value.passes, value.exactThreshold)
}

func evaluateMatrix(ctx context.Context, t *testing.T, graph *graph, matrix matrixConfiguration, spec annqual.DatasetSpec, dataset annqual.Dataset, truth annqual.GroundTruth, indexByID map[string]uint32) ([]matrixRecall, []matrixSearchLatency, []matrixCandidateEvidence, string) {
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
	eligibleIndexes := matrixEligibleIndexes(spec, seed)
	idByIndex := make([]string, len(dataset.Population))
	for id, index := range indexByID {
		idByIndex[index] = id
	}
	type aggregateKey struct {
		effort      int
		selectivity uint32
	}
	aggregates := make(map[aggregateKey]*matrixAggregate)
	resultHasher := sha256.New()
	var raw [8]byte
	for queryIndex, query := range dataset.Queries {
		if err := ctx.Err(); err != nil {
			t.Fatal(err)
		}
		for _, selectivity := range spec.FilterSelectivityBasisPoints {
			truthIndexes := truthByKey[truthKey{query: queryIndex, selectivity: selectivity}]
			for _, effort := range matrix.efforts {
				key := aggregateKey{effort: effort, selectivity: selectivity}
				aggregate := aggregates[key]
				if aggregate == nil {
					aggregate = &matrixAggregate{matches: map[int]int{1: 0, 10: 0, 100: 0}, denominators: map[int]int{1: 0, 10: 0, 100: 0}}
					aggregates[key] = aggregate
				}
				eligible := eligibleIndexes[selectivity]
				var ranked []candidate
				var discoveryElapsed, rerankElapsed time.Duration
				var examined, unique, returned, scored uint64
				truncated := false
				if matrix.exactThreshold != 0 && len(eligible) <= matrix.exactThreshold {
					started := time.Now()
					ranked = exactCandidates(query, spec.Metric, dataset.Population, eligible, idByIndex, 100)
					rerankElapsed = time.Since(started)
					scored = uint64(len(eligible))
					aggregate.exact++
				} else {
					started := time.Now()
					result, searchErr := graph.searchContext(ctx, query, searchOptions{
						Limit: effort, Effort: effort, MaximumCandidates: matrixCandidateBudget,
						Eligible: func(id string) bool { return annqual.Eligible(seed, int(indexByID[id]), selectivity) },
					})
					discoveryElapsed = time.Since(started)
					if searchErr != nil {
						t.Fatal(searchErr)
					}
					examined, unique, returned, truncated = result.Examined, result.UniqueNodes, uint64(len(result.Candidates)), result.Truncated
					started = time.Now()
					ranked = rerankCandidates(result.Candidates, query, spec.Metric, dataset.Population, indexByID, 100)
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
					denominator := min(topK, len(truthIndexes))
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
				for _, item := range ranked {
					binary.LittleEndian.PutUint32(raw[:4], indexByID[item.ID])
					_, _ = resultHasher.Write(raw[:4])
				}
			}
		}
	}
	recall := make([]matrixRecall, 0, len(matrix.efforts)*len(spec.FilterSelectivityBasisPoints)*3)
	latency := make([]matrixSearchLatency, 0, len(matrix.efforts)*len(spec.FilterSelectivityBasisPoints))
	candidates := make([]matrixCandidateEvidence, 0, len(matrix.efforts)*len(spec.FilterSelectivityBasisPoints))
	for _, effort := range matrix.efforts {
		for _, selectivity := range spec.FilterSelectivityBasisPoints {
			aggregate := aggregates[aggregateKey{effort: effort, selectivity: selectivity}]
			for _, topK := range []int{1, 10, 100} {
				denominator := aggregate.denominators[topK]
				value := 0.0
				if denominator != 0 {
					value = float64(aggregate.matches[topK]) / float64(denominator)
				}
				recall = append(recall, matrixRecall{Effort: effort, SelectivityBasisPoints: selectivity, TopK: topK, Matches: aggregate.matches[topK], Denominator: denominator, Recall: value})
			}
			latency = append(latency, matrixSearchLatency{Effort: effort, SelectivityBasisPoints: selectivity, Discovery: summarizeLatency(aggregate.discovery), AuthoritativeRerank: summarizeLatency(aggregate.rerank), Total: summarizeLatency(aggregate.total)})
			candidates = append(candidates, matrixCandidateEvidence{Effort: effort, SelectivityBasisPoints: selectivity, Searches: len(aggregate.total), Examined: aggregate.examined, UniqueNodes: aggregate.unique, NavigationCandidatesReturned: aggregate.returned, AuthoritativeVectorsScored: aggregate.scored, MaximumExaminedPerSearch: aggregate.maximumExamined, MaximumScoredPerSearch: aggregate.maximumScored, TruncatedSearches: aggregate.truncated, ExactFallbackSearches: aggregate.exact})
		}
	}
	return recall, latency, candidates, hex.EncodeToString(resultHasher.Sum(nil))
}

func exactCandidates(query []float32, metric string, population [][]float32, eligible []uint32, idByIndex []string, limit int) []candidate {
	values := make([]scoredNode, 0, len(eligible))
	for _, index := range eligible {
		values = append(values, scoredNode{index: index, score: annqual.Score(metric, query, population[index])})
	}
	sortScored(values)
	if len(values) > limit {
		values = values[:limit]
	}
	out := make([]candidate, len(values))
	for index, value := range values {
		out[index] = candidate{ID: idByIndex[value.index], Score: value.score}
	}
	return out
}

func rerankCandidates(values []candidate, query []float32, metric string, population [][]float32, indexByID map[string]uint32, limit int) []candidate {
	out := make([]candidate, len(values))
	for index, value := range values {
		value.Score = annqual.Score(metric, query, population[indexByID[value.ID]])
		out[index] = value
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

func matrixEligibleIndexes(spec annqual.DatasetSpec, seed uint64) map[uint32][]uint32 {
	out := make(map[uint32][]uint32, len(spec.FilterSelectivityBasisPoints))
	for _, selectivity := range spec.FilterSelectivityBasisPoints {
		for index := 0; index < spec.Population; index++ {
			if annqual.Eligible(seed, index, selectivity) {
				out[selectivity] = append(out[selectivity], uint32(index))
			}
		}
	}
	return out
}

func matrixExactFallbackSelectivities(spec annqual.DatasetSpec, threshold int) []uint32 {
	if threshold == 0 {
		return []uint32{}
	}
	seed, err := annqual.ParseSeed(spec.Seed)
	if err != nil {
		return []uint32{}
	}
	eligible := matrixEligibleIndexes(spec, seed)
	out := make([]uint32, 0)
	for _, selectivity := range spec.FilterSelectivityBasisPoints {
		if len(eligible[selectivity]) <= threshold {
			out = append(out, selectivity)
		}
	}
	return out
}

func qualifiedMatrixEfforts(efforts []int, selectivities []uint32, recall []matrixRecall, latency []matrixSearchLatency, candidates []matrixCandidateEvidence, memoryQualified bool) []int {
	if !memoryQualified {
		return []int{}
	}
	out := make([]int, 0)
	for _, effort := range efforts {
		valid := true
		for _, selectivity := range selectivities {
			for _, value := range recall {
				if value.Effort == effort && value.SelectivityBasisPoints == selectivity && value.TopK == 10 && value.Recall < matrixMinimumRecall {
					valid = false
				}
			}
			for _, value := range latency {
				if value.Effort == effort && value.SelectivityBasisPoints == selectivity && time.Duration(value.Total.P95Nanoseconds) >= matrixLatencyHeadroom {
					valid = false
				}
			}
			for _, value := range candidates {
				if value.Effort == effort && value.SelectivityBasisPoints == selectivity && (value.TruncatedSearches != 0 || value.MaximumExaminedPerSearch >= matrixCandidateHeadroom || value.MaximumScoredPerSearch >= matrixCandidateHeadroom) {
					valid = false
				}
			}
		}
		if valid {
			out = append(out, effort)
		}
	}
	return out
}

func summarizeLatency(values []time.Duration) latencySummary {
	if len(values) == 0 {
		return latencySummary{}
	}
	return latencySummary{Samples: len(values), P50Nanoseconds: matrixPercentile(values, .50).Nanoseconds(), P95Nanoseconds: matrixPercentile(values, .95).Nanoseconds(), P99Nanoseconds: matrixPercentile(values, .99).Nanoseconds()}
}

func matrixPercentile(values []time.Duration, quantile float64) time.Duration {
	ordered := append([]time.Duration(nil), values...)
	sort.Slice(ordered, func(left, right int) bool { return ordered[left] < ordered[right] })
	return ordered[int(float64(len(ordered)-1)*quantile)]
}

func matrixEntries(population [][]float32) ([]qualificationEntry, map[string]uint32) {
	entries := make([]qualificationEntry, len(population))
	indexes := make(map[string]uint32, len(population))
	for index, vector := range population {
		id := uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("ann-qualification-%08d", index))).String()
		entries[index] = qualificationEntry{id: id, vector: vector}
		indexes[id] = uint32(index)
	}
	return entries, indexes
}

func matrixDataset(contract annqual.Contract, id string) (annqual.DatasetSpec, bool) {
	for _, dataset := range contract.Datasets {
		if dataset.ID == id {
			return dataset, true
		}
	}
	return annqual.DatasetSpec{}, false
}

func matrixMetric(t *testing.T, metric string) indexmodel.Metric {
	t.Helper()
	switch metric {
	case annqual.MetricInnerProduct:
		return indexmodel.MetricInnerProduct
	case annqual.MetricCosine:
		return indexmodel.MetricCosine
	case annqual.MetricSquaredL2:
		return indexmodel.MetricSquaredL2
	default:
		t.Fatalf("unsupported metric %q", metric)
		return ""
	}
}

func matrixGraphDigest(graph *graph) string {
	hasher := sha256.New()
	var raw [8]byte
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.Dimensions)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.Degree)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.ConstructionListSize)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint64(raw[:], math.Float64bits(graph.configuration.Alpha))
	_, _ = hasher.Write(raw[:])
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.Passes)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.entryPoint)
	_, _ = hasher.Write(raw[:4])
	for index, id := range graph.ids {
		_, _ = hasher.Write(id[:])
		binary.LittleEndian.PutUint32(raw[:4], graph.mandatory[index])
		_, _ = hasher.Write(raw[:4])
		for _, neighbor := range graph.neighbors(uint32(index)) {
			binary.LittleEndian.PutUint32(raw[:4], neighbor)
			_, _ = hasher.Write(raw[:4])
		}
		raw[0] = 0xff
		_, _ = hasher.Write(raw[:1])
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

type preflightEvidence struct {
	revision string
	clean    bool
	cpu      string
	memory   uint64
	disk     uint64
}

func matrixPreflight(root string) (preflightEvidence, error) {
	revisionRaw, err := exec.Command("git", "-C", root, "rev-parse", "HEAD").Output()
	if err != nil {
		return preflightEvidence{}, err
	}
	statusRaw, err := exec.Command("git", "-C", root, "status", "--porcelain", "--untracked-files=normal").Output()
	if err != nil {
		return preflightEvidence{}, err
	}
	var stats syscall.Statfs_t
	if err := syscall.Statfs(root, &stats); err != nil {
		return preflightEvidence{}, err
	}
	return preflightEvidence{
		revision: strings.TrimSpace(string(revisionRaw)), clean: len(strings.TrimSpace(string(statusRaw))) == 0,
		cpu: matrixCPU(), memory: matrixMemory(), disk: uint64(stats.Bavail) * uint64(stats.Bsize),
	}, nil
}

func matrixCPU() string {
	if runtime.GOOS == "darwin" {
		if raw, err := exec.Command("sysctl", "-n", "machdep.cpu.brand_string").Output(); err == nil {
			return strings.TrimSpace(string(raw))
		}
	}
	if raw, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(line, "model name") {
				if _, value, ok := strings.Cut(line, ":"); ok {
					return strings.TrimSpace(value)
				}
			}
		}
	}
	return runtime.GOARCH
}

func matrixMemory() uint64 {
	if runtime.GOOS == "darwin" {
		if raw, err := exec.Command("sysctl", "-n", "hw.memsize").Output(); err == nil {
			value, _ := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
			return value
		}
	}
	if raw, err := os.ReadFile("/proc/meminfo"); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(line, "MemTotal:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					value, _ := strconv.ParseUint(fields[1], 10, 64)
					return value * 1024
				}
			}
		}
	}
	return 0
}

type memoryPeaks struct{ heap, sys uint64 }

func startMatrixMemorySampler() func() memoryPeaks {
	stop := make(chan struct{})
	done := make(chan struct{})
	var once sync.Once
	peaks := memoryPeaks{}
	sample := func() {
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		if stats.Alloc > peaks.heap {
			peaks.heap = stats.Alloc
		}
		if stats.Sys > peaks.sys {
			peaks.sys = stats.Sys
		}
	}
	sample()
	go func() {
		defer close(done)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				sample()
			case <-stop:
				sample()
				return
			}
		}
	}()
	return func() memoryPeaks {
		once.Do(func() { close(stop) })
		<-done
		return peaks
	}
}

func positiveDelta(after, before uint64) uint64 {
	if after <= before {
		return 0
	}
	return after - before
}

func TestMatrixConfigurationIsBounded(t *testing.T) {
	t.Setenv(matrixDegreeEnv, "32")
	t.Setenv(matrixConstructionListEnv, "100")
	t.Setenv(matrixAlphaEnv, "1.2")
	t.Setenv(matrixPassesEnv, "2")
	t.Setenv(matrixEffortsEnv, "1600,400,800,400")
	t.Setenv(matrixExactThresholdEnv, "256")
	value := resolveMatrixConfiguration(t)
	if value.degree != 32 || value.constructionL != 100 || value.alpha != 1.2 || value.passes != 2 || value.exactThreshold != 256 || fmt.Sprint(value.efforts) != "[400 800 1600]" {
		t.Fatalf("matrix configuration = %+v", value)
	}
}

func TestQualifiedMatrixEffortsRequireEveryGate(t *testing.T) {
	efforts := []int{400, 800}
	selectivities := []uint32{10_000, 1_000}
	recall := make([]matrixRecall, 0)
	latency := make([]matrixSearchLatency, 0)
	candidates := make([]matrixCandidateEvidence, 0)
	for _, effort := range efforts {
		for _, selectivity := range selectivities {
			value := .99
			if effort == 400 && selectivity == 1_000 {
				value = .97
			}
			recall = append(recall, matrixRecall{Effort: effort, SelectivityBasisPoints: selectivity, TopK: 10, Recall: value})
			latency = append(latency, matrixSearchLatency{Effort: effort, SelectivityBasisPoints: selectivity, Total: latencySummary{P95Nanoseconds: int64(10 * time.Millisecond)}})
			candidates = append(candidates, matrixCandidateEvidence{Effort: effort, SelectivityBasisPoints: selectivity, MaximumExaminedPerSearch: 10_000, MaximumScoredPerSearch: 1_000})
		}
	}
	qualified := qualifiedMatrixEfforts(efforts, selectivities, recall, latency, candidates, true)
	if fmt.Sprint(qualified) != "[800]" {
		t.Fatalf("qualified efforts = %v", qualified)
	}
	if values := qualifiedMatrixEfforts(efforts, selectivities, recall, latency, candidates, false); len(values) != 0 {
		t.Fatalf("memory-rejected efforts = %v", values)
	}
}
