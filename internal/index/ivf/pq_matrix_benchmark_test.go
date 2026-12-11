package ivf

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
	"github.com/myceldb/mycel/internal/search/reference/annqual"
)

const (
	pqMatrixEnabledEnv            = "MYCEL_ANN_IVF_PQ_MATRIX"
	pqMatrixSubquantizersEnv      = "MYCEL_ANN_IVF_PQ_SUBQUANTIZERS"
	pqMatrixTrainingSamplesEnv    = "MYCEL_ANN_IVF_PQ_TRAINING_SAMPLES"
	pqMatrixTrainingIterationsEnv = "MYCEL_ANN_IVF_PQ_TRAINING_ITERATIONS"
	pqMatrixRequireAdvanceEnv     = "MYCEL_ANN_IVF_PQ_REQUIRE_ADVANCEMENT"
)

type pqMatrixConfiguration struct {
	matrixConfiguration
	subquantizers        int
	pqTrainingSamples    int
	pqTrainingIterations int
}

type pqMatrixEvidence struct {
	SchemaVersion                int                       `json:"schema_version"`
	ConfigurationID              string                    `json:"configuration_id"`
	Algorithm                    string                    `json:"algorithm"`
	RoutingMode                  string                    `json:"routing_mode"`
	EncodingMode                 string                    `json:"encoding_mode"`
	DatasetID                    string                    `json:"dataset_id"`
	DatasetClass                 string                    `json:"dataset_class"`
	DatasetSHA256                string                    `json:"dataset_sha256"`
	GroundTruthSHA256            string                    `json:"ground_truth_sha256"`
	SourceRevision               string                    `json:"source_revision"`
	SourceClean                  bool                      `json:"source_clean"`
	GOOS                         string                    `json:"goos"`
	GOARCH                       string                    `json:"goarch"`
	GoVersion                    string                    `json:"go_version"`
	CPU                          string                    `json:"cpu"`
	LogicalCPUs                  int                       `json:"logical_cpus"`
	TotalMemoryBytes             uint64                    `json:"total_memory_bytes"`
	AvailableDiskBytes           uint64                    `json:"available_disk_bytes"`
	Population                   int                       `json:"population"`
	Dimensions                   int                       `json:"dimensions"`
	Metric                       string                    `json:"metric"`
	Lists                        uint32                    `json:"lists"`
	CoarseTrainingSamples        uint32                    `json:"coarse_training_samples"`
	CoarseTrainingIterations     uint32                    `json:"coarse_training_iterations"`
	Subquantizers                uint32                    `json:"subquantizers"`
	SubvectorDimensions          int                       `json:"subvector_dimensions"`
	CodewordsPerSubquantizer     int                       `json:"codewords_per_subquantizer"`
	BitsPerCode                  int                       `json:"bits_per_code"`
	PQTrainingSamples            uint32                    `json:"pq_training_samples"`
	PQTrainingIterations         uint32                    `json:"pq_training_iterations"`
	NProbes                      []int                     `json:"nprobes"`
	CandidateLimit               int                       `json:"navigation_candidate_limit"`
	CandidateBudget              uint64                    `json:"candidate_budget"`
	ExactFilteredThreshold       int                       `json:"exact_filtered_candidate_threshold"`
	ExactFallbackSelectivities   []uint32                  `json:"exact_fallback_selectivity_basis_points"`
	CoarseBuildNanoseconds       int64                     `json:"coarse_build_nanoseconds"`
	PQBuildNanoseconds           int64                     `json:"pq_build_nanoseconds"`
	BuildTotalAllocatedBytes     uint64                    `json:"build_total_allocated_bytes"`
	PeakHeapAllocatedBytes       uint64                    `json:"peak_heap_allocated_bytes"`
	PeakSystemMemoryBytes        uint64                    `json:"peak_system_memory_bytes"`
	BuildReservedBytes           uint64                    `json:"build_reserved_bytes"`
	ResidentGraphBytes           uint64                    `json:"resident_graph_bytes"`
	ReservedWorkspaceBytes       uint64                    `json:"reserved_workspace_bytes"`
	AdmittedWorkingBytes         uint64                    `json:"admitted_working_bytes"`
	MaximumWorkingBytes          uint64                    `json:"maximum_working_bytes"`
	ProjectedMillionGraphBytes   uint64                    `json:"projected_million_graph_bytes"`
	ProjectedMillionWorkingBytes uint64                    `json:"projected_million_working_bytes"`
	CentroidBytes                uint64                    `json:"centroid_bytes"`
	CodebookBytes                uint64                    `json:"codebook_bytes"`
	CodeBytes                    uint64                    `json:"code_bytes"`
	MinimumListPopulation        int                       `json:"minimum_list_population"`
	P50ListPopulation            int                       `json:"p50_list_population"`
	P95ListPopulation            int                       `json:"p95_list_population"`
	MaximumListPopulation        int                       `json:"maximum_list_population"`
	CoarseGraphSHA256            string                    `json:"coarse_graph_sha256"`
	PQGraphSHA256                string                    `json:"pq_graph_sha256"`
	ResultSHA256                 string                    `json:"result_sha256"`
	Recall                       []matrixRecall            `json:"recall"`
	Latency                      []matrixSearchLatency     `json:"search_latency"`
	Candidates                   []matrixCandidateEvidence `json:"candidates"`
	QualifiedNProbes             []int                     `json:"qualified_nprobes"`
	MinimumAdvancementRecall     float64                   `json:"minimum_advancement_recall_at_10"`
	MaximumHeadroomP95Nanos      int64                     `json:"maximum_headroom_p95_nanoseconds"`
	MaximumHeadroomCandidates    uint64                    `json:"maximum_headroom_candidates_per_search"`
	MemoryAdmissionQualified     bool                      `json:"memory_admission_qualified"`
	MillionProjectionQualified   bool                      `json:"million_projection_qualified"`
	AdvancementQualified         bool                      `json:"advancement_qualified"`
	NavigationScoresPublic       bool                      `json:"navigation_scores_public"`
	AuthoritativeReranking       bool                      `json:"authoritative_float32_reranking"`
	ServingBehaviorChanged       bool                      `json:"serving_behavior_changed"`
	PhysicalFormatSelected       bool                      `json:"physical_format_selected"`
	PQCodebooksBuilt             bool                      `json:"pq_codebooks_built"`
}

func TestControlledIVFPQMatrixEvidence(t *testing.T) {
	if os.Getenv(pqMatrixEnabledEnv) != "1" {
		t.Skip("set MYCEL_ANN_IVF_PQ_MATRIX=1 in the controlled IVF-PQ runner")
	}
	root, err := filepathAbsRoot()
	if err != nil {
		t.Fatal(err)
	}
	preflight, err := matrixPreflight(root)
	if err != nil {
		t.Fatal(err)
	}
	if !preflight.clean {
		t.Fatal("IVF-PQ matrix requires a clean source tree")
	}
	contract, err := annqual.LoadContract(root + "/internal/search/reference/testdata/ann_qualification_contract_v1.json")
	if err != nil {
		t.Fatal(err)
	}
	matrix := resolvePQMatrixConfiguration(t)
	spec, ok := matrixDataset(contract, matrix.datasetID)
	if !ok || spec.Scale != annqual.ScaleTuning || spec.Population != 100_000 || spec.Dimensions != 768 || spec.Metric != annqual.MetricInnerProduct {
		t.Fatalf("IVF-PQ dataset %q must be the 100000x768 inner-product TUNING contract dataset", matrix.datasetID)
	}
	truthPath := root + "/internal/search/reference/testdata/" + spec.GroundTruthFile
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
	sortQualificationEntries(entries)
	coarseConfiguration := defaultConfiguration(uint32(spec.Dimensions), indexmodel.MetricInnerProduct)
	coarseConfiguration.Lists = uint32(matrix.lists)
	coarseConfiguration.TrainingSamples = uint32(matrix.trainingSamples)
	coarseConfiguration.TrainingIterations = uint32(matrix.trainingIterations)
	pqConfiguration := pqConfiguration{Subquantizers: uint32(matrix.subquantizers), TrainingSamples: uint32(matrix.pqTrainingSamples), TrainingIterations: uint32(matrix.pqTrainingIterations)}

	var beforeBuild, afterBuild runtime.MemStats
	runtime.ReadMemStats(&beforeBuild)
	ctx := context.Background()
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	coarseStarted := time.Now()
	builder, err := newBuilder(coarseConfiguration, buildOptions{ExpectedEntries: spec.Population, Progress: func(progress buildProgress) {
		t.Logf("ann_ivf_pq_build_progress stage=COARSE_%s iteration=%d processed=%d resident_bytes=%d elapsed_ns=%d", progress.Stage, progress.Iteration, progress.Processed, progress.ResidentBytes, time.Since(coarseStarted).Nanoseconds())
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if err := builder.add(ctx, entry.id, entry.vector); err != nil {
			t.Fatal(err)
		}
	}
	coarseGraph, err := builder.finish(ctx)
	if err != nil {
		t.Fatal(err)
	}
	coarseElapsed := time.Since(coarseStarted)
	coarseDigest := matrixGraphDigest(coarseGraph)
	minList, p50List, p95List, maxList := matrixListPopulations(coarseGraph)
	buildReserved, err := estimatePQBuildReservedBytes(coarseGraph, pqConfiguration)
	if err != nil {
		t.Fatal(err)
	}
	pqStarted := time.Now()
	compactGraph, err := buildPQ(ctx, coarseGraph, pqConfiguration, pqBuildOptions{Progress: func(progress buildProgress) {
		t.Logf("ann_ivf_pq_build_progress stage=%s iteration=%d processed=%d resident_bytes=%d elapsed_ns=%d", progress.Stage, progress.Iteration, progress.Processed, progress.ResidentBytes, time.Since(pqStarted).Nanoseconds())
	}})
	if err != nil {
		t.Fatal(err)
	}
	pqElapsed := time.Since(pqStarted)
	runtime.ReadMemStats(&afterBuild)
	pqDigest := compactGraph.digest()
	builder = nil
	coarseGraph = nil
	entries = nil
	runtime.GC()

	seed, err := annqual.ParseSeed(spec.Seed)
	if err != nil {
		t.Fatal(err)
	}
	populationIndexByEntry := make([]uint32, len(compactGraph.ids))
	for entry, id := range compactGraph.ids {
		populationIndexByEntry[entry] = indexByID[id.String()]
	}
	recall, latency, candidates, resultDigest := evaluateSearchMatrix(ctx, t, matrix.matrixConfiguration, spec, dataset, truth, indexByID, func(ctx context.Context, query []float32, nprobe, candidateLimit int, maximumCandidates uint64, selectivity uint32, _ func(string) bool) (searchResult, error) {
		return compactGraph.searchContext(ctx, query, pqSearchOptions{Limit: candidateLimit, CandidateLimit: candidateLimit, NProbe: nprobe, MaximumCandidates: maximumCandidates, EligibleIndex: func(entry uint32) bool {
			return annqual.Eligible(seed, int(populationIndexByEntry[entry]), selectivity)
		}})
	})
	peaks := stopMemory()
	memoryStopped = true
	resident := compactGraph.estimatedResidentBytes()
	admitted := resident + feasibilityWorkspaceBytes
	projectedMillion, err := estimatePQResidentBytes(1_000_000, coarseConfiguration, pqConfiguration)
	if err != nil {
		t.Fatal(err)
	}
	projectedMillionWorking := projectedMillion + feasibilityWorkspaceBytes
	memoryQualified := admitted <= maximumFeasibilityBytes
	qualified := qualifiedMatrixNProbes(matrix.nprobes, spec.FilterSelectivityBasisPoints, recall, latency, candidates, memoryQualified)
	evidence := pqMatrixEvidence{
		SchemaVersion: 1, ConfigurationID: pqMatrixConfigurationID(matrix), Algorithm: "IVF_PQ", RoutingMode: "MIPS_AUGMENTED_L2", EncodingMode: "RESIDUAL_PRODUCT_QUANTIZATION",
		DatasetID: spec.ID, DatasetClass: spec.Class, DatasetSHA256: dataset.SHA256, GroundTruthSHA256: groundTruthDigest, SourceRevision: preflight.revision, SourceClean: preflight.clean,
		GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, GoVersion: runtime.Version(), CPU: preflight.cpu, LogicalCPUs: runtime.NumCPU(), TotalMemoryBytes: preflight.memory, AvailableDiskBytes: preflight.disk,
		Population: spec.Population, Dimensions: spec.Dimensions, Metric: spec.Metric, Lists: coarseConfiguration.Lists, CoarseTrainingSamples: coarseConfiguration.TrainingSamples, CoarseTrainingIterations: coarseConfiguration.TrainingIterations,
		Subquantizers: pqConfiguration.Subquantizers, SubvectorDimensions: compactGraph.subvectorSize, CodewordsPerSubquantizer: pqCodewords, BitsPerCode: 8, PQTrainingSamples: pqConfiguration.TrainingSamples, PQTrainingIterations: pqConfiguration.TrainingIterations,
		NProbes: append([]int(nil), matrix.nprobes...), CandidateLimit: matrix.candidateLimit, CandidateBudget: matrixCandidateBudget, ExactFilteredThreshold: matrix.exactThreshold, ExactFallbackSelectivities: matrixExactFallbackSelectivities(spec, matrix.exactThreshold),
		CoarseBuildNanoseconds: coarseElapsed.Nanoseconds(), PQBuildNanoseconds: pqElapsed.Nanoseconds(), BuildTotalAllocatedBytes: positiveDelta(afterBuild.TotalAlloc, beforeBuild.TotalAlloc), PeakHeapAllocatedBytes: peaks.heap, PeakSystemMemoryBytes: peaks.sys,
		BuildReservedBytes: buildReserved, ResidentGraphBytes: resident, ReservedWorkspaceBytes: feasibilityWorkspaceBytes, AdmittedWorkingBytes: admitted, MaximumWorkingBytes: maximumFeasibilityBytes,
		ProjectedMillionGraphBytes: projectedMillion, ProjectedMillionWorkingBytes: projectedMillionWorking, CentroidBytes: uint64(len(compactGraph.centroids)) * 4, CodebookBytes: uint64(len(compactGraph.codebooks)) * 4, CodeBytes: uint64(len(compactGraph.codes)),
		MinimumListPopulation: minList, P50ListPopulation: p50List, P95ListPopulation: p95List, MaximumListPopulation: maxList, CoarseGraphSHA256: coarseDigest, PQGraphSHA256: pqDigest, ResultSHA256: resultDigest,
		Recall: recall, Latency: latency, Candidates: candidates, QualifiedNProbes: qualified, MinimumAdvancementRecall: matrixMinimumRecall, MaximumHeadroomP95Nanos: matrixLatencyHeadroom.Nanoseconds(), MaximumHeadroomCandidates: matrixCandidateHeadroom,
		MemoryAdmissionQualified: memoryQualified, MillionProjectionQualified: projectedMillionWorking <= maximumFeasibilityBytes, AdvancementQualified: len(qualified) != 0,
		NavigationScoresPublic: false, AuthoritativeReranking: true, ServingBehaviorChanged: false, PhysicalFormatSelected: false, PQCodebooksBuilt: true,
	}
	raw, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("ann_ivf_pq_matrix_evidence=%s", raw)
	if matrixBoolEnv(t, pqMatrixRequireAdvanceEnv, false) && len(qualified) == 0 {
		t.Fatal("IVF-PQ configuration failed the 100000-vector advancement gate")
	}
}

func resolvePQMatrixConfiguration(t *testing.T) pqMatrixConfiguration {
	t.Helper()
	base := resolveMatrixConfiguration(t)
	if strings.TrimSpace(os.Getenv(matrixNProbesEnv)) == "" {
		base.nprobes = []int{128, 160, 192, 224}
	}
	if strings.TrimSpace(os.Getenv(matrixCandidateLimitEnv)) == "" {
		base.candidateLimit = 3200
	}
	return pqMatrixConfiguration{
		matrixConfiguration:  base,
		subquantizers:        matrixIntEnv(t, pqMatrixSubquantizersEnv, 96, pqMinimumSubquantizers, pqMaximumSubquantizers),
		pqTrainingSamples:    matrixIntEnv(t, pqMatrixTrainingSamplesEnv, 4096, pqCodewords, pqMaximumTrainingSample),
		pqTrainingIterations: matrixIntEnv(t, pqMatrixTrainingIterationsEnv, 4, 1, maximumTrainingIterations),
	}
}

func pqMatrixConfigurationID(value pqMatrixConfiguration) string {
	return fmt.Sprintf("ivf-pq-d768-nl%d-ts%d-ti%d-m%d-ks256-pts%d-pti%d-cl%d-xf%d", value.lists, value.trainingSamples, value.trainingIterations, value.subquantizers, value.pqTrainingSamples, value.pqTrainingIterations, value.candidateLimit, value.exactThreshold)
}

func filepathAbsRoot() (string, error) {
	return filepath.Abs(filepath.Join("..", "..", ".."))
}

func sortQualificationEntries(entries []qualificationEntry) {
	sort.Slice(entries, func(left, right int) bool { return entries[left].id < entries[right].id })
}

func TestPQMatrixConfigurationIsBounded(t *testing.T) {
	t.Setenv(matrixListsEnv, "256")
	t.Setenv(matrixTrainingSamplesEnv, "16384")
	t.Setenv(matrixTrainingIterationsEnv, "8")
	t.Setenv(matrixNProbesEnv, "128,192,224")
	t.Setenv(matrixCandidateLimitEnv, "3200")
	t.Setenv(matrixExactThresholdEnv, "256")
	t.Setenv(pqMatrixSubquantizersEnv, "96")
	t.Setenv(pqMatrixTrainingSamplesEnv, "4096")
	t.Setenv(pqMatrixTrainingIterationsEnv, "4")
	value := resolvePQMatrixConfiguration(t)
	if value.subquantizers != 96 || value.pqTrainingSamples != 4096 || value.pqTrainingIterations != 4 || fmt.Sprint(value.nprobes) != "[128 192 224]" || value.candidateLimit != 3200 {
		t.Fatalf("PQ matrix configuration = %+v", value)
	}
}
