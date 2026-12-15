package ivf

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
	matrixEnabledEnv            = "MYCEL_ANN_IVF_MATRIX"
	matrixDatasetEnv            = "MYCEL_ANN_IVF_DATASET"
	matrixListsEnv              = "MYCEL_ANN_IVF_LISTS"
	matrixTrainingSamplesEnv    = "MYCEL_ANN_IVF_TRAINING_SAMPLES"
	matrixTrainingIterationsEnv = "MYCEL_ANN_IVF_TRAINING_ITERATIONS"
	matrixNProbesEnv            = "MYCEL_ANN_IVF_NPROBES"
	matrixCandidateLimitEnv     = "MYCEL_ANN_IVF_CANDIDATE_LIMIT"
	matrixExactThresholdEnv     = "MYCEL_ANN_IVF_EXACT_THRESHOLD"
	matrixRequireAdvanceEnv     = "MYCEL_ANN_IVF_REQUIRE_ADVANCEMENT"
	matrixCandidateBudget       = uint64(500_000)
	matrixCandidateHeadroom     = uint64(250_000)
	matrixDefaultExactThreshold = 256
	matrixMinimumRecall         = 0.98
	matrixLatencyHeadroom       = 25 * time.Millisecond
)

type matrixConfiguration struct {
	datasetID          string
	lists              int
	trainingSamples    int
	trainingIterations int
	nprobes            []int
	candidateLimit     int
	exactThreshold     int
}

type matrixEvidence struct {
	SchemaVersion              int                       `json:"schema_version"`
	ConfigurationID            string                    `json:"configuration_id"`
	Algorithm                  string                    `json:"algorithm"`
	RoutingMode                string                    `json:"routing_mode"`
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
	NavigationDimensions       int                       `json:"navigation_dimensions"`
	Metric                     string                    `json:"metric"`
	Lists                      uint32                    `json:"lists"`
	TrainingSamples            uint32                    `json:"training_samples"`
	TrainingIterations         uint32                    `json:"training_iterations"`
	NProbes                    []int                     `json:"nprobes"`
	CandidateLimit             int                       `json:"navigation_candidate_limit"`
	CandidateBudget            uint64                    `json:"candidate_budget"`
	ExactFilteredThreshold     int                       `json:"exact_filtered_candidate_threshold"`
	ExactFallbackSelectivities []uint32                  `json:"exact_fallback_selectivity_basis_points"`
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
	CentroidBytes              uint64                    `json:"centroid_bytes"`
	MinimumListPopulation      int                       `json:"minimum_list_population"`
	P50ListPopulation          int                       `json:"p50_list_population"`
	P95ListPopulation          int                       `json:"p95_list_population"`
	MaximumListPopulation      int                       `json:"maximum_list_population"`
	GraphSHA256                string                    `json:"graph_sha256"`
	ResultSHA256               string                    `json:"result_sha256"`
	Recall                     []matrixRecall            `json:"recall"`
	Latency                    []matrixSearchLatency     `json:"search_latency"`
	Candidates                 []matrixCandidateEvidence `json:"candidates"`
	QualifiedNProbes           []int                     `json:"qualified_nprobes"`
	MinimumAdvancementRecall   float64                   `json:"minimum_advancement_recall_at_10"`
	MaximumHeadroomP95Nanos    int64                     `json:"maximum_headroom_p95_nanoseconds"`
	MaximumHeadroomCandidates  uint64                    `json:"maximum_headroom_candidates_per_search"`
	MemoryAdmissionQualified   bool                      `json:"memory_admission_qualified"`
	AdvancementQualified       bool                      `json:"advancement_qualified"`
	NavigationScoresPublic     bool                      `json:"navigation_scores_public"`
	AuthoritativeReranking     bool                      `json:"authoritative_float32_reranking"`
	ServingBehaviorChanged     bool                      `json:"serving_behavior_changed"`
	PhysicalFormatSelected     bool                      `json:"physical_format_selected"`
	PQCodebooksBuilt           bool                      `json:"pq_codebooks_built"`
}

type matrixRecall struct {
	NProbe                 int     `json:"nprobe"`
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
	NProbe                 int            `json:"nprobe"`
	SelectivityBasisPoints uint32         `json:"selectivity_basis_points"`
	Discovery              latencySummary `json:"discovery"`
	AuthoritativeRerank    latencySummary `json:"authoritative_rerank"`
	Total                  latencySummary `json:"total"`
}

type matrixCandidateEvidence struct {
	NProbe                       int    `json:"nprobe"`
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
	matches, denominators              map[int]int
	discovery, rerank, total           []time.Duration
	examined, unique, returned, scored uint64
	maximumExamined, maximumScored     uint64
	truncated, exact                   int
}

type qualificationEntry struct {
	id     string
	vector []float32
}

func TestControlledIVFMatrixEvidence(t *testing.T) {
	if os.Getenv(matrixEnabledEnv) != "1" {
		t.Skip("set MYCEL_ANN_IVF_MATRIX=1 in the controlled IVF runner")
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
		t.Fatal("IVF matrix requires a clean source tree")
	}
	contract, err := annqual.LoadContract(filepath.Join(root, "internal", "search", "reference", "testdata", "ann_qualification_contract_v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	matrix := resolveMatrixConfiguration(t)
	spec, ok := matrixDataset(contract, matrix.datasetID)
	if !ok || spec.Scale != annqual.ScaleTuning || spec.Population != 100_000 || spec.Dimensions != 768 {
		t.Fatalf("IVF dataset %q must be a 100000x768 TUNING contract dataset", matrix.datasetID)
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
	configuration.Lists = uint32(matrix.lists)
	configuration.TrainingSamples = uint32(matrix.trainingSamples)
	configuration.TrainingIterations = uint32(matrix.trainingIterations)
	reserved, err := estimateReservedBytes(spec.Population, configuration)
	if err != nil {
		t.Fatal(err)
	}
	var beforeBuild, afterBuild runtime.MemStats
	runtime.ReadMemStats(&beforeBuild)
	buildStarted := time.Now()
	builder, err := newBuilder(configuration, buildOptions{ExpectedEntries: spec.Population, Progress: func(progress buildProgress) {
		t.Logf("ann_ivf_build_progress stage=%s iteration=%d processed=%d resident_bytes=%d elapsed_ns=%d", progress.Stage, progress.Iteration, progress.Processed, progress.ResidentBytes, time.Since(buildStarted).Nanoseconds())
	}})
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
	qualified := qualifiedMatrixNProbes(matrix.nprobes, spec.FilterSelectivityBasisPoints, recall, latency, candidates, memoryQualified)
	minList, p50List, p95List, maxList := matrixListPopulations(graph)
	evidence := matrixEvidence{
		SchemaVersion: 1, ConfigurationID: matrixConfigurationID(matrix), Algorithm: "IVF_FLAT", RoutingMode: "MIPS_AUGMENTED_L2", DatasetID: spec.ID, DatasetClass: spec.Class,
		DatasetSHA256: dataset.SHA256, GroundTruthSHA256: groundTruthDigest, SourceRevision: preflight.revision, SourceClean: preflight.clean,
		GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, GoVersion: runtime.Version(), CPU: preflight.cpu, LogicalCPUs: runtime.NumCPU(), TotalMemoryBytes: preflight.memory, AvailableDiskBytes: preflight.disk,
		Population: spec.Population, Dimensions: spec.Dimensions, NavigationDimensions: graph.navigationDimensions, Metric: spec.Metric, Lists: configuration.Lists, TrainingSamples: configuration.TrainingSamples, TrainingIterations: configuration.TrainingIterations,
		NProbes: append([]int(nil), matrix.nprobes...), CandidateLimit: matrix.candidateLimit, CandidateBudget: matrixCandidateBudget, ExactFilteredThreshold: matrix.exactThreshold, ExactFallbackSelectivities: matrixExactFallbackSelectivities(spec, matrix.exactThreshold),
		BuildNanoseconds: buildElapsed.Nanoseconds(), BuildTotalAllocatedBytes: positiveDelta(afterBuild.TotalAlloc, beforeBuild.TotalAlloc), PeakHeapAllocatedBytes: peaks.heap, PeakSystemMemoryBytes: peaks.sys,
		ReservedGraphBytes: reserved, ResidentGraphBytes: graph.estimatedResidentBytes(), ReservedWorkspaceBytes: feasibilityWorkspaceBytes, AdmittedWorkingBytes: graph.estimatedResidentBytes() + feasibilityWorkspaceBytes, MaximumWorkingBytes: maximumFeasibilityBytes,
		NavigationValueBytes: uint64(len(graph.vectors)) * 4, CentroidBytes: uint64(len(graph.centroids)) * 4, MinimumListPopulation: minList, P50ListPopulation: p50List, P95ListPopulation: p95List, MaximumListPopulation: maxList,
		GraphSHA256: graphDigest, ResultSHA256: resultDigest, Recall: recall, Latency: latency, Candidates: candidates, QualifiedNProbes: qualified,
		MinimumAdvancementRecall: matrixMinimumRecall, MaximumHeadroomP95Nanos: matrixLatencyHeadroom.Nanoseconds(), MaximumHeadroomCandidates: matrixCandidateHeadroom, MemoryAdmissionQualified: memoryQualified, AdvancementQualified: len(qualified) != 0,
		NavigationScoresPublic: false, AuthoritativeReranking: true, ServingBehaviorChanged: false, PhysicalFormatSelected: false, PQCodebooksBuilt: false,
	}
	raw, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("ann_ivf_matrix_evidence=%s", raw)
	if matrixBoolEnv(t, matrixRequireAdvanceEnv, false) && len(qualified) == 0 {
		t.Fatal("IVF configuration failed the 100000-vector advancement gate")
	}
}

func resolveMatrixConfiguration(t *testing.T) matrixConfiguration {
	t.Helper()
	value := matrixConfiguration{datasetID: "ann-stress-random-ip-100k-768-v1", lists: 256, trainingSamples: 16_384, trainingIterations: 8, nprobes: []int{16, 32, 64, 128, 192}, candidateLimit: 1600, exactThreshold: matrixDefaultExactThreshold}
	if raw := strings.TrimSpace(os.Getenv(matrixDatasetEnv)); raw != "" {
		value.datasetID = raw
	}
	value.lists = matrixIntEnv(t, matrixListsEnv, value.lists, 64, 1024)
	value.trainingSamples = matrixIntEnv(t, matrixTrainingSamplesEnv, value.trainingSamples, value.lists, 65_536)
	value.trainingIterations = matrixIntEnv(t, matrixTrainingIterationsEnv, value.trainingIterations, 1, 16)
	if raw := strings.TrimSpace(os.Getenv(matrixNProbesEnv)); raw != "" {
		value.nprobes = parseNProbes(t, raw, value.lists)
	}
	value.candidateLimit = matrixIntEnv(t, matrixCandidateLimitEnv, value.candidateLimit, 100, 4096)
	value.exactThreshold = matrixIntEnv(t, matrixExactThresholdEnv, value.exactThreshold, 0, 2048)
	configuration := defaultConfiguration(768, indexmodel.MetricInnerProduct)
	configuration.Lists = uint32(value.lists)
	configuration.TrainingSamples = uint32(value.trainingSamples)
	configuration.TrainingIterations = uint32(value.trainingIterations)
	if err := configuration.validate(100_000); err != nil {
		t.Fatal(err)
	}
	return value
}

func parseNProbes(t *testing.T, raw string, lists int) []int {
	t.Helper()
	seen := map[int]struct{}{}
	out := make([]int, 0)
	for _, item := range strings.Split(raw, ",") {
		value, err := strconv.Atoi(strings.TrimSpace(item))
		if err != nil || value <= 0 || value > lists {
			t.Fatalf("%s values must be between 1 and %d", matrixNProbesEnv, lists)
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	if len(out) == 0 {
		t.Fatalf("%s requires at least one value", matrixNProbesEnv)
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
	value, err := strconv.Atoi(raw)
	if err != nil || value < minimum || value > maximum {
		t.Fatalf("%s must be between %d and %d", name, minimum, maximum)
	}
	return value
}
func matrixBoolEnv(t *testing.T, name string, fallback bool) bool {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		t.Fatalf("%s must be boolean", name)
	}
	return value
}
func matrixConfigurationID(value matrixConfiguration) string {
	return fmt.Sprintf("ivf-flat-f32-d768-nl%d-ts%d-ti%d-cl%d-xf%d", value.lists, value.trainingSamples, value.trainingIterations, value.candidateLimit, value.exactThreshold)
}

type matrixSearchFunction func(context.Context, []float32, int, int, uint64, uint32, func(string) bool) (searchResult, error)

func evaluateMatrix(ctx context.Context, t *testing.T, graph *graph, matrix matrixConfiguration, spec annqual.DatasetSpec, dataset annqual.Dataset, truth annqual.GroundTruth, indexByID map[string]uint32) ([]matrixRecall, []matrixSearchLatency, []matrixCandidateEvidence, string) {
	return evaluateSearchMatrix(ctx, t, matrix, spec, dataset, truth, indexByID, func(ctx context.Context, query []float32, nprobe, candidateLimit int, maximumCandidates uint64, _ uint32, eligible func(string) bool) (searchResult, error) {
		return graph.searchContext(ctx, query, searchOptions{Limit: candidateLimit, CandidateLimit: candidateLimit, NProbe: nprobe, MaximumCandidates: maximumCandidates, Eligible: eligible})
	})
}

func evaluateSearchMatrix(ctx context.Context, t *testing.T, matrix matrixConfiguration, spec annqual.DatasetSpec, dataset annqual.Dataset, truth annqual.GroundTruth, indexByID map[string]uint32, search matrixSearchFunction) ([]matrixRecall, []matrixSearchLatency, []matrixCandidateEvidence, string) {
	t.Helper()
	type truthKey struct {
		query       int
		selectivity uint32
	}
	truthByKey := make(map[truthKey][]uint32, len(truth.Records))
	for _, record := range truth.Records {
		truthByKey[truthKey{record.QueryIndex, record.SelectivityBasisPoint}] = record.Indexes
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
		nprobe      int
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
			truthIndexes := truthByKey[truthKey{queryIndex, selectivity}]
			for _, nprobe := range matrix.nprobes {
				key := aggregateKey{nprobe, selectivity}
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
					result, searchErr := search(ctx, query, nprobe, matrix.candidateLimit, matrixCandidateBudget, selectivity, func(id string) bool { return annqual.Eligible(seed, int(indexByID[id]), selectivity) })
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
				binary.LittleEndian.PutUint32(raw[:4], uint32(nprobe))
				_, _ = resultHasher.Write(raw[:4])
				for _, item := range ranked {
					binary.LittleEndian.PutUint32(raw[:4], indexByID[item.ID])
					_, _ = resultHasher.Write(raw[:4])
				}
			}
		}
	}
	recall := make([]matrixRecall, 0, len(matrix.nprobes)*len(spec.FilterSelectivityBasisPoints)*3)
	latency := make([]matrixSearchLatency, 0, len(matrix.nprobes)*len(spec.FilterSelectivityBasisPoints))
	candidates := make([]matrixCandidateEvidence, 0, len(matrix.nprobes)*len(spec.FilterSelectivityBasisPoints))
	for _, nprobe := range matrix.nprobes {
		for _, selectivity := range spec.FilterSelectivityBasisPoints {
			aggregate := aggregates[aggregateKey{nprobe, selectivity}]
			for _, topK := range []int{1, 10, 100} {
				denominator := aggregate.denominators[topK]
				value := 0.0
				if denominator != 0 {
					value = float64(aggregate.matches[topK]) / float64(denominator)
				}
				recall = append(recall, matrixRecall{NProbe: nprobe, SelectivityBasisPoints: selectivity, TopK: topK, Matches: aggregate.matches[topK], Denominator: denominator, Recall: value})
			}
			latency = append(latency, matrixSearchLatency{NProbe: nprobe, SelectivityBasisPoints: selectivity, Discovery: summarizeLatency(aggregate.discovery), AuthoritativeRerank: summarizeLatency(aggregate.rerank), Total: summarizeLatency(aggregate.total)})
			candidates = append(candidates, matrixCandidateEvidence{NProbe: nprobe, SelectivityBasisPoints: selectivity, Searches: len(aggregate.total), Examined: aggregate.examined, UniqueNodes: aggregate.unique, NavigationCandidatesReturned: aggregate.returned, AuthoritativeVectorsScored: aggregate.scored, MaximumExaminedPerSearch: aggregate.maximumExamined, MaximumScoredPerSearch: aggregate.maximumScored, TruncatedSearches: aggregate.truncated, ExactFallbackSearches: aggregate.exact})
		}
	}
	return recall, latency, candidates, hex.EncodeToString(resultHasher.Sum(nil))
}

func exactCandidates(query []float32, metric string, population [][]float32, eligible []uint32, idByIndex []string, limit int) []candidate {
	values := make([]scoredItem, 0, len(eligible))
	for _, index := range eligible {
		values = append(values, scoredItem{index: index, score: annqual.Score(metric, query, population[index])})
	}
	sort.Slice(values, func(i, j int) bool {
		return values[i].score > values[j].score || values[i].score == values[j].score && values[i].index < values[j].index
	})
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
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score == out[j].Score {
			return indexByID[out[i].ID] < indexByID[out[j].ID]
		}
		return out[i].Score > out[j].Score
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

func qualifiedMatrixNProbes(nprobes []int, selectivities []uint32, recall []matrixRecall, latency []matrixSearchLatency, candidates []matrixCandidateEvidence, memoryQualified bool) []int {
	if !memoryQualified {
		return []int{}
	}
	out := make([]int, 0)
	for _, nprobe := range nprobes {
		valid := true
		for _, selectivity := range selectivities {
			foundRecall := false
			for _, value := range recall {
				if value.NProbe == nprobe && value.SelectivityBasisPoints == selectivity && value.TopK == 10 {
					foundRecall = true
					if value.Recall < matrixMinimumRecall {
						valid = false
					}
				}
			}
			if !foundRecall {
				valid = false
			}
			for _, value := range latency {
				if value.NProbe == nprobe && value.SelectivityBasisPoints == selectivity && time.Duration(value.Total.P95Nanoseconds) >= matrixLatencyHeadroom {
					valid = false
				}
			}
			for _, value := range candidates {
				if value.NProbe == nprobe && value.SelectivityBasisPoints == selectivity && (value.TruncatedSearches != 0 || value.MaximumExaminedPerSearch >= matrixCandidateHeadroom || value.MaximumScoredPerSearch >= matrixCandidateHeadroom) {
					valid = false
				}
			}
		}
		if valid {
			out = append(out, nprobe)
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
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	return ordered[int(float64(len(ordered)-1)*quantile)]
}
func matrixListPopulations(graph *graph) (int, int, int, int) {
	values := make([]int, int(graph.configuration.Lists))
	for list := range values {
		values[list] = graph.listPopulation(list)
	}
	sort.Ints(values)
	return values[0], values[len(values)/2], values[int(float64(len(values)-1)*.95)], values[len(values)-1]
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
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.Lists)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.TrainingSamples)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.TrainingIterations)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint64(raw[:], math.Float64bits(graph.maximumNormSquared))
	_, _ = hasher.Write(raw[:])
	for _, component := range graph.centroids {
		binary.LittleEndian.PutUint32(raw[:4], math.Float32bits(component))
		_, _ = hasher.Write(raw[:4])
	}
	for _, offset := range graph.offsets {
		binary.LittleEndian.PutUint32(raw[:4], offset)
		_, _ = hasher.Write(raw[:4])
	}
	for _, id := range graph.ids {
		_, _ = hasher.Write(id[:])
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

type preflightEvidence struct {
	revision     string
	clean        bool
	cpu          string
	memory, disk uint64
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
	return preflightEvidence{revision: strings.TrimSpace(string(revisionRaw)), clean: len(strings.TrimSpace(string(statusRaw))) == 0, cpu: matrixCPU(), memory: matrixMemory(), disk: uint64(stats.Bavail) * uint64(stats.Bsize)}, nil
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
	return func() memoryPeaks { once.Do(func() { close(stop) }); <-done; return peaks }
}
func positiveDelta(after, before uint64) uint64 {
	if after <= before {
		return 0
	}
	return after - before
}

func TestMatrixConfigurationIsBounded(t *testing.T) {
	t.Setenv(matrixListsEnv, "256")
	t.Setenv(matrixTrainingSamplesEnv, "16384")
	t.Setenv(matrixTrainingIterationsEnv, "8")
	t.Setenv(matrixNProbesEnv, "128,16,64,16")
	t.Setenv(matrixCandidateLimitEnv, "1600")
	t.Setenv(matrixExactThresholdEnv, "256")
	value := resolveMatrixConfiguration(t)
	if value.lists != 256 || value.trainingSamples != 16384 || value.trainingIterations != 8 || fmt.Sprint(value.nprobes) != "[16 64 128]" || value.candidateLimit != 1600 || value.exactThreshold != 256 {
		t.Fatalf("matrix configuration = %+v", value)
	}
}
func TestQualifiedMatrixNProbesRequireEveryGate(t *testing.T) {
	nprobes := []int{16, 32}
	selectivities := []uint32{10000, 1000}
	recall := make([]matrixRecall, 0)
	latency := make([]matrixSearchLatency, 0)
	candidates := make([]matrixCandidateEvidence, 0)
	for _, nprobe := range nprobes {
		for _, selectivity := range selectivities {
			value := .99
			if nprobe == 16 && selectivity == 1000 {
				value = .97
			}
			recall = append(recall, matrixRecall{NProbe: nprobe, SelectivityBasisPoints: selectivity, TopK: 10, Recall: value})
			latency = append(latency, matrixSearchLatency{NProbe: nprobe, SelectivityBasisPoints: selectivity, Total: latencySummary{P95Nanoseconds: int64(10 * time.Millisecond)}})
			candidates = append(candidates, matrixCandidateEvidence{NProbe: nprobe, SelectivityBasisPoints: selectivity, MaximumExaminedPerSearch: 10000, MaximumScoredPerSearch: 1600})
		}
	}
	qualified := qualifiedMatrixNProbes(nprobes, selectivities, recall, latency, candidates, true)
	if fmt.Sprint(qualified) != "[32]" {
		t.Fatalf("qualified nprobes = %v", qualified)
	}
	if values := qualifiedMatrixNProbes(nprobes, selectivities, recall, latency, candidates, false); len(values) != 0 {
		t.Fatalf("memory-rejected nprobes = %v", values)
	}
}
