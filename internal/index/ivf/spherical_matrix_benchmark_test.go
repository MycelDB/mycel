package ivf

import (
	"context"
	"encoding/json"
	"os"
	"runtime"
	"sort"
	"testing"
	"time"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	"github.com/myceldb/mycel/internal/search/reference/annqual"
)

const sphericalPQMatrixEnabledEnv = "MYCEL_ANN_IVF_PQ_SPHERICAL_MATRIX"

func TestControlledIVFSphericalPQMatrixEvidence(t *testing.T) {
	if os.Getenv(sphericalPQMatrixEnabledEnv) != "1" {
		t.Skip("set MYCEL_ANN_IVF_PQ_SPHERICAL_MATRIX=1 in the controlled spherical IVF-PQ runner")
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
		t.Fatal("spherical IVF-PQ matrix requires a clean source tree")
	}
	contract, err := annqual.LoadContract(root + "/internal/search/reference/testdata/ann_qualification_contract_v1.json")
	if err != nil {
		t.Fatal(err)
	}
	matrix := resolvePQMatrixConfiguration(t)
	spec, ok := matrixDataset(contract, matrix.datasetID)
	if !ok || spec.Scale != annqual.ScaleTuning || spec.Population != 100_000 || spec.Dimensions != 768 || spec.Metric != annqual.MetricInnerProduct {
		t.Fatalf("spherical IVF-PQ dataset %q must be the 100000x768 inner-product TUNING contract dataset", matrix.datasetID)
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
	entries, indexByID := matrixEntries(dataset.Population)
	sortQualificationEntries(entries)
	ids := make([]uuid.UUID, len(entries))
	vectors := make([][]float32, len(entries))
	for index, entry := range entries {
		ids[index], err = uuid.Parse(entry.id)
		if err != nil {
			t.Fatal(err)
		}
		vectors[index] = entry.vector
	}
	coarse := defaultConfiguration(uint32(spec.Dimensions), indexmodel.MetricInnerProduct)
	coarse.Lists = uint32(matrix.lists)
	coarse.TrainingSamples = uint32(matrix.trainingSamples)
	coarse.TrainingIterations = uint32(matrix.trainingIterations)
	pq := pqConfiguration{Subquantizers: uint32(matrix.subquantizers), TrainingSamples: uint32(matrix.pqTrainingSamples), TrainingIterations: uint32(matrix.pqTrainingIterations)}
	reserved, err := estimateCompactPQBuildReservedBytesForRouting(spec.Population, coarse, pq, pqRoutingSphericalIP)
	if err != nil {
		t.Fatal(err)
	}
	var beforeBuild, afterBuild runtime.MemStats
	runtime.ReadMemStats(&beforeBuild)
	ctx := context.Background()
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	buildStarted := time.Now()
	graph, err := buildCompactPQSpherical(ctx, ids, vectors, coarse, pq, pqBuildOptions{Progress: func(progress buildProgress) {
		t.Logf("ann_ivf_pq_spherical_build_progress stage=%s iteration=%d processed=%d resident_bytes=%d elapsed_ns=%d", progress.Stage, progress.Iteration, progress.Processed, progress.ResidentBytes, time.Since(buildStarted).Nanoseconds())
	}})
	if err != nil {
		t.Fatal(err)
	}
	buildElapsed := time.Since(buildStarted)
	runtime.ReadMemStats(&afterBuild)
	entries = nil
	ids = nil
	vectors = nil
	runtime.GC()

	seed, err := annqual.ParseSeed(spec.Seed)
	if err != nil {
		t.Fatal(err)
	}
	populationIndexByEntry := make([]uint32, len(graph.ids))
	for entry, id := range graph.ids {
		populationIndexByEntry[entry] = indexByID[id.String()]
	}
	recall, latency, candidates, resultDigest := evaluateSearchMatrix(ctx, t, matrix.matrixConfiguration, spec, dataset, truth, indexByID, func(ctx context.Context, query []float32, nprobe, candidateLimit int, maximumCandidates uint64, selectivity uint32, _ func(string) bool) (searchResult, error) {
		return graph.searchContext(ctx, query, pqSearchOptions{Limit: candidateLimit, CandidateLimit: candidateLimit, NProbe: nprobe, MaximumCandidates: maximumCandidates, EligibleIndex: func(entry uint32) bool {
			return annqual.Eligible(seed, int(populationIndexByEntry[entry]), selectivity)
		}})
	})
	peaks := stopMemory()
	memoryStopped = true
	resident := graph.estimatedResidentBytes()
	admitted := resident + feasibilityWorkspaceBytes
	projectedMillion, err := estimatePQResidentBytesForRouting(1_000_000, coarse, pq, pqRoutingSphericalIP)
	if err != nil {
		t.Fatal(err)
	}
	minList, p50List, p95List, maxList := pqListPopulations(graph)
	memoryQualified := admitted <= maximumFeasibilityBytes
	qualified := qualifiedMatrixNProbes(matrix.nprobes, spec.FilterSelectivityBasisPoints, recall, latency, candidates, memoryQualified)
	evidence := pqMatrixEvidence{
		SchemaVersion: 1, ConfigurationID: "spherical-" + pqMatrixConfigurationID(matrix), Algorithm: "IVF_PQ", RoutingMode: string(pqRoutingSphericalIP), EncodingMode: "RESIDUAL_PRODUCT_QUANTIZATION",
		DatasetID: spec.ID, DatasetClass: spec.Class, DatasetSHA256: dataset.SHA256, GroundTruthSHA256: groundTruthDigest, SourceRevision: preflight.revision, SourceClean: preflight.clean,
		GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, GoVersion: runtime.Version(), CPU: preflight.cpu, LogicalCPUs: runtime.NumCPU(), TotalMemoryBytes: preflight.memory, AvailableDiskBytes: preflight.disk,
		Population: spec.Population, Dimensions: spec.Dimensions, Metric: spec.Metric, Lists: coarse.Lists, CoarseTrainingSamples: coarse.TrainingSamples, CoarseTrainingIterations: coarse.TrainingIterations,
		Subquantizers: pq.Subquantizers, SubvectorDimensions: graph.subvectorSize, CodewordsPerSubquantizer: pqCodewords, BitsPerCode: 8, PQTrainingSamples: pq.TrainingSamples, PQTrainingIterations: pq.TrainingIterations,
		NProbes: append([]int(nil), matrix.nprobes...), CandidateLimit: matrix.candidateLimit, CandidateBudget: matrixCandidateBudget, ExactFilteredThreshold: matrix.exactThreshold, ExactFallbackSelectivities: matrixExactFallbackSelectivities(spec, matrix.exactThreshold),
		CoarseBuildNanoseconds: buildElapsed.Nanoseconds(), BuildTotalAllocatedBytes: positiveDelta(afterBuild.TotalAlloc, beforeBuild.TotalAlloc), PeakHeapAllocatedBytes: peaks.heap, PeakSystemMemoryBytes: peaks.sys,
		BuildReservedBytes: reserved, ResidentGraphBytes: resident, ReservedWorkspaceBytes: feasibilityWorkspaceBytes, AdmittedWorkingBytes: admitted, MaximumWorkingBytes: maximumFeasibilityBytes,
		ProjectedMillionGraphBytes: projectedMillion, ProjectedMillionWorkingBytes: projectedMillion + feasibilityWorkspaceBytes, CentroidBytes: uint64(len(graph.centroids)) * 4, CodebookBytes: uint64(len(graph.codebooks)) * 4, CodeBytes: uint64(len(graph.codes)),
		MinimumListPopulation: minList, P50ListPopulation: p50List, P95ListPopulation: p95List, MaximumListPopulation: maxList, PQGraphSHA256: graph.digest(), ResultSHA256: resultDigest,
		Recall: recall, Latency: latency, Candidates: candidates, QualifiedNProbes: qualified, MinimumAdvancementRecall: matrixMinimumRecall, MaximumHeadroomP95Nanos: matrixLatencyHeadroom.Nanoseconds(), MaximumHeadroomCandidates: matrixCandidateHeadroom,
		MemoryAdmissionQualified: memoryQualified, MillionProjectionQualified: projectedMillion+feasibilityWorkspaceBytes <= maximumFeasibilityBytes, AdvancementQualified: len(qualified) != 0,
		NavigationScoresPublic: false, AuthoritativeReranking: true, ServingBehaviorChanged: false, PhysicalFormatSelected: false, PQCodebooksBuilt: true,
	}
	raw, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("ann_ivf_pq_spherical_matrix_evidence=%s", raw)
}

func pqListPopulations(graph *pqGraph) (int, int, int, int) {
	values := make([]int, int(graph.coarse.Lists))
	for list := range values {
		values[list] = int(graph.offsets[list+1] - graph.offsets[list])
	}
	sort.Ints(values)
	return values[0], values[len(values)/2], values[int(float64(len(values)-1)*.95)], values[len(values)-1]
}
