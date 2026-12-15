package hnsw

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
	"github.com/myceldb/mycel/internal/search/reference/annqual"
)

const (
	annReleaseQualificationEnv = "MYCEL_ANN_RELEASE_QUALIFICATION"
	annReleaseDatasetEnv       = "MYCEL_ANN_RELEASE_DATASET"
	annReleaseIsolatedHostEnv  = "MYCEL_ANN_RELEASE_ISOLATED_HOST"

	annReleaseMinimumMemory    = uint64(32 << 30)
	annReleaseMinimumDisk      = uint64(20 << 30)
	annReleaseMinimumTimeout   = 12 * time.Hour
	annReleaseMaximumLoadRatio = 0.25
	annReleaseWarmupDuration   = 2 * time.Minute
	annReleaseMeasureDuration  = 10 * time.Minute
	annReleaseRepetitions      = 5
	annReleaseMaximumSamples   = 100_000
)

var annReleaseConcurrencies = []int{1, 8, 32}

type releaseQualificationEvidence struct {
	SchemaVersion            int                       `json:"schema_version"`
	DatasetID                string                    `json:"dataset_id"`
	DatasetClass             string                    `json:"dataset_class"`
	DatasetSHA256            string                    `json:"dataset_sha256"`
	GroundTruthSHA256        string                    `json:"ground_truth_sha256"`
	SourceRevision           string                    `json:"source_revision"`
	SourceClean              bool                      `json:"source_clean"`
	GOOS                     string                    `json:"goos"`
	GOARCH                   string                    `json:"goarch"`
	GoVersion                string                    `json:"go_version"`
	CPU                      string                    `json:"cpu"`
	LogicalCPUs              int                       `json:"logical_cpus"`
	TotalMemoryBytes         uint64                    `json:"total_memory_bytes"`
	AvailableDiskBytes       uint64                    `json:"available_disk_bytes"`
	PreflightLoadAverage1    float64                   `json:"preflight_load_average_1"`
	PreflightLoadPerCPU      float64                   `json:"preflight_load_per_cpu"`
	MaximumPreflightLoadRate float64                   `json:"maximum_preflight_load_per_cpu"`
	IsolatedHostAcknowledged bool                      `json:"isolated_host_acknowledged"`
	Population               int                       `json:"population"`
	Dimensions               int                       `json:"dimensions"`
	Metric                   string                    `json:"metric"`
	MaximumConnections       uint32                    `json:"maximum_connections"`
	MaximumBaseConnections   uint32                    `json:"maximum_base_connections"`
	ConstructionEffort       uint32                    `json:"construction_effort"`
	NeighborSelectionMode    string                    `json:"neighbor_selection_mode"`
	CandidateExtension       bool                      `json:"candidate_extension"`
	NavigationMode           string                    `json:"navigation_mode"`
	SegmentEntries           int                       `json:"segment_entries"`
	SegmentCount             int                       `json:"segment_count"`
	CandidateBudget          uint64                    `json:"candidate_budget"`
	ExactFilteredThreshold   int                       `json:"exact_filtered_candidate_threshold"`
	SearchEffort             int                       `json:"search_effort"`
	WarmupNanoseconds        int64                     `json:"warmup_nanoseconds"`
	MeasurementNanoseconds   int64                     `json:"measurement_nanoseconds"`
	Repetitions              int                       `json:"repetitions"`
	Concurrencies            []int                     `json:"concurrencies"`
	BuildNanoseconds         int64                     `json:"build_nanoseconds"`
	WriteNanoseconds         int64                     `json:"write_nanoseconds"`
	OpenNanoseconds          int64                     `json:"open_nanoseconds"`
	BuildTotalAllocatedBytes uint64                    `json:"build_total_allocated_bytes"`
	PeakHeapAllocatedBytes   uint64                    `json:"peak_heap_allocated_bytes"`
	PeakSystemMemoryBytes    uint64                    `json:"peak_system_memory_bytes"`
	ArtifactBytes            uint64                    `json:"artifact_bytes"`
	ArtifactSHA256           string                    `json:"artifact_sha256"`
	VectorSectionBytes       uint64                    `json:"vector_section_bytes"`
	MaximumMappedSearchBytes uint64                    `json:"maximum_mapped_search_bytes"`
	ColdRecall               []tuningRecallEvidence    `json:"cold_recall"`
	ColdLatency              []tuningLatencyEvidence   `json:"cold_latency"`
	ColdCandidates           []tuningCandidateEvidence `json:"cold_candidates"`
	Measurements             []releaseLoadEvidence     `json:"measurements"`
	MinimumRecallAt10        float64                   `json:"minimum_recall_at_10"`
	MaximumP95Nanoseconds    int64                     `json:"maximum_single_concurrency_p95_nanoseconds"`
	Qualified                bool                      `json:"qualified"`
}

type releaseLoadEvidence struct {
	Repetition         int    `json:"repetition"`
	Concurrency        int    `json:"concurrency"`
	Operations         uint64 `json:"operations"`
	LatencySamples     int    `json:"latency_samples"`
	P50Nanoseconds     int64  `json:"p50_nanoseconds"`
	P95Nanoseconds     int64  `json:"p95_nanoseconds"`
	P99Nanoseconds     int64  `json:"p99_nanoseconds"`
	CandidatesExamined uint64 `json:"candidates_examined"`
	TruncatedSearches  uint64 `json:"truncated_searches"`
}

type releasePreflight struct {
	tuningPreflight
	loadAverage1 float64
	loadPerCPU   float64
}

type releaseQueryCase struct {
	query       []float32
	selectivity uint32
	eligible    []uint32
}

type releaseDurationSamples struct {
	mu     sync.Mutex
	values []time.Duration
	count  uint64
}

func TestControlledANNReleaseQualificationEvidence(t *testing.T) {
	if os.Getenv(annReleaseQualificationEnv) != "1" {
		t.Skip("set MYCEL_ANN_RELEASE_QUALIFICATION=1 on an isolated release-qualification host")
	}
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	preflight, err := annReleasePreflight(t, root)
	if err != nil {
		t.Fatal(err)
	}
	deadline, _ := t.Deadline()
	runCtx, cancelRun := context.WithDeadline(context.Background(), deadline)
	defer cancelRun()
	contractPath := filepath.Join(root, "internal", "search", "reference", "testdata", "ann_qualification_contract_v1.json")
	contract, err := annqual.LoadContract(contractPath)
	if err != nil {
		t.Fatal(err)
	}
	datasetID := strings.TrimSpace(os.Getenv(annReleaseDatasetEnv))
	if datasetID == "" {
		datasetID = "ann-stress-random-ip-1m-768-v1"
	}
	spec, ok := qualificationDataset(contract, datasetID)
	if !ok || spec.Scale != annqual.ScaleRelease {
		t.Fatalf("ANN release dataset %q must be a RELEASE contract dataset", datasetID)
	}
	if spec.Queries < contract.ReleaseQueryMinimum || spec.Queries < 100 {
		t.Fatalf("ANN release dataset has %d queries; want at least %d", spec.Queries, maxInt(contract.ReleaseQueryMinimum, 100))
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
	stopMemory := startReleaseMemorySampler()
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
	matrix := selectedReleaseMatrix(spec)
	if err := matrix.configuration.Validate(); err != nil {
		t.Fatalf("ANN release finalist configuration: %v", err)
	}
	runtime.ReadMemStats(&beforeBuild)
	index, buildElapsed, writeElapsed, openElapsed, err := buildParameterMatrixIndex(runCtx, t.TempDir(), entries, matrix)
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	runtime.ReadMemStats(&afterBuild)

	effort := selectedReleaseEffort(spec)
	coldRecall, coldLatency, coldCandidates := evaluateParameterMatrixSearch(t, index, matrix.candidateBudget, matrix.exactFilteredThreshold, spec, dataset, truth, indexByID, []int{effort})
	qualified := releaseRecallQualified(coldRecall, coldCandidates, contract.MinimumRecallAt10)
	emitEvidence := func(peaks memoryPeaks, measurements []releaseLoadEvidence, qualified bool) {
		evidence := releaseQualificationEvidence{
			SchemaVersion: 1, DatasetID: spec.ID, DatasetClass: spec.Class, DatasetSHA256: dataset.SHA256, GroundTruthSHA256: groundTruthDigest,
			SourceRevision: preflight.revision, SourceClean: preflight.clean, GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, GoVersion: runtime.Version(),
			CPU: preflight.cpu, LogicalCPUs: runtime.NumCPU(), TotalMemoryBytes: preflight.memory, AvailableDiskBytes: preflight.disk,
			PreflightLoadAverage1: preflight.loadAverage1, PreflightLoadPerCPU: preflight.loadPerCPU, MaximumPreflightLoadRate: annReleaseMaximumLoadRatio, IsolatedHostAcknowledged: true,
			Population: spec.Population, Dimensions: spec.Dimensions, Metric: spec.Metric,
			MaximumConnections: matrix.configuration.MaximumConnections, MaximumBaseConnections: matrix.configuration.MaximumBaseConnections(), ConstructionEffort: matrix.configuration.ConstructionEffort,
			NeighborSelectionMode: string(matrix.configuration.NeighborSelectionMode), CandidateExtension: matrix.configuration.CandidateExtension, NavigationMode: string(matrix.configuration.NavigationMode),
			SegmentEntries: matrix.segmentEntries, SegmentCount: len(index.readers), CandidateBudget: matrix.candidateBudget, ExactFilteredThreshold: matrix.exactFilteredThreshold, SearchEffort: effort,
			WarmupNanoseconds: annReleaseWarmupDuration.Nanoseconds(), MeasurementNanoseconds: annReleaseMeasureDuration.Nanoseconds(), Repetitions: annReleaseRepetitions, Concurrencies: append([]int(nil), annReleaseConcurrencies...),
			BuildNanoseconds: buildElapsed.Nanoseconds(), WriteNanoseconds: writeElapsed.Nanoseconds(), OpenNanoseconds: openElapsed.Nanoseconds(), BuildTotalAllocatedBytes: positiveDelta(afterBuild.TotalAlloc, beforeBuild.TotalAlloc),
			PeakHeapAllocatedBytes: peaks.heap, PeakSystemMemoryBytes: peaks.sys, ArtifactBytes: index.artifact.Bytes, ArtifactSHA256: index.artifact.SHA256, VectorSectionBytes: index.VectorSectionBytes(), MaximumMappedSearchBytes: MaximumMappedVectorSearchBytes,
			ColdRecall: coldRecall, ColdLatency: coldLatency, ColdCandidates: coldCandidates, Measurements: measurements,
			MinimumRecallAt10: contract.MinimumRecallAt10, MaximumP95Nanoseconds: int64(50 * time.Millisecond), Qualified: qualified,
		}
		raw, marshalErr := json.Marshal(evidence)
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		t.Logf("ann_release_qualification_evidence=%s", raw)
	}
	if !qualified {
		emitEvidence(stopMemory(), nil, false)
		t.Fatal("ANN release finalist failed cold recall or no-truncation gates; repeated load measurement skipped")
	}
	seed, err := annqual.ParseSeed(spec.Seed)
	if err != nil {
		t.Fatal(err)
	}
	eligible := parameterMatrixEligibleIndexes(spec, seed)
	idByIndex := make([]string, len(dataset.Population))
	for id, indexValue := range indexByID {
		idByIndex[indexValue] = id
	}
	cases := make([]releaseQueryCase, 0, len(dataset.Queries)*len(spec.FilterSelectivityBasisPoints))
	for _, query := range dataset.Queries {
		for _, selectivity := range spec.FilterSelectivityBasisPoints {
			cases = append(cases, releaseQueryCase{query: query, selectivity: selectivity, eligible: eligible[selectivity]})
		}
	}
	operation := func(ctx context.Context, sequence uint64) (uint64, bool, error) {
		item := cases[sequence%uint64(len(cases))]
		if matrix.exactFilteredThreshold != 0 && len(item.eligible) <= matrix.exactFilteredThreshold {
			_ = exactParameterMatrixCandidates(item.query, spec.Metric, dataset.Population, item.eligible, idByIndex, 10)
			return uint64(len(item.eligible)), false, ctx.Err()
		}
		result, err := searchParameterMatrixSegments(ctx, index.readers, matrix.candidateBudget, item.query, effort, func(id string) bool {
			return annqual.Eligible(seed, int(indexByID[id]), item.selectivity)
		})
		if err != nil {
			return 0, false, err
		}
		_ = rerankParameterMatrixCandidates(result.Candidates, item.query, spec.Metric, dataset.Population, indexByID, 10)
		return result.Examined, result.Truncated, nil
	}

	measurements := make([]releaseLoadEvidence, 0, annReleaseRepetitions*len(annReleaseConcurrencies))
	for repetition := 1; repetition <= annReleaseRepetitions; repetition++ {
		for _, concurrency := range annReleaseConcurrencies {
			if _, err := runReleaseLoad(runCtx, annReleaseWarmupDuration, concurrency, false, operation); err != nil {
				t.Fatalf("release warm-up repetition=%d concurrency=%d: %v", repetition, concurrency, err)
			}
			measurement, err := runReleaseLoad(runCtx, annReleaseMeasureDuration, concurrency, true, operation)
			if err != nil {
				t.Fatalf("release measurement repetition=%d concurrency=%d: %v", repetition, concurrency, err)
			}
			measurement.Repetition = repetition
			measurement.Concurrency = concurrency
			measurements = append(measurements, measurement)
			if measurement.TruncatedSearches != 0 {
				qualified = false
			}
			if concurrency == 1 && time.Duration(measurement.P95Nanoseconds) >= 50*time.Millisecond {
				qualified = false
			}
		}
	}
	emitEvidence(stopMemory(), measurements, qualified)
	if !qualified {
		t.Fatal("ANN release finalist did not satisfy recall, single-concurrency p95 and no-truncation gates")
	}
}

func selectedReleaseMatrix(spec annqual.DatasetSpec) parameterMatrixConfiguration {
	configuration := DefaultConfiguration(uint32(spec.Dimensions), qualificationMetricNoTest(spec.Metric))
	configuration.MaximumConnections = 16
	configuration.ConstructionEffort = 200
	configuration = configuration.WithMaximumBaseConnections(32)
	configuration.NeighborSelectionMode = NeighborSelectionDiversified
	configuration.CandidateExtension = false
	configuration.NavigationMode = NavigationModeDirectMetric
	return parameterMatrixConfiguration{configuration: configuration.Normalized(), segmentEntries: 25_000, candidateBudget: 500_000, exactFilteredThreshold: 2_048}
}

func qualificationMetricNoTest(metric string) indexmodel.Metric {
	switch metric {
	case annqual.MetricInnerProduct:
		return indexmodel.MetricInnerProduct
	case annqual.MetricCosine:
		return indexmodel.MetricCosine
	case annqual.MetricSquaredL2:
		return indexmodel.MetricSquaredL2
	default:
		panic("unsupported qualification metric")
	}
}

func selectedReleaseEffort(spec annqual.DatasetSpec) int {
	if spec.Metric == annqual.MetricInnerProduct {
		return 1_600
	}
	return 200
}

func releaseRecallQualified(recall []tuningRecallEvidence, candidates []tuningCandidateEvidence, minimum float64) bool {
	for _, value := range recall {
		if value.RecallAt10 < minimum {
			return false
		}
	}
	for _, value := range candidates {
		if value.TruncatedSearches != 0 {
			return false
		}
	}
	return len(recall) != 0
}

func annReleasePreflight(t *testing.T, root string) (releasePreflight, error) {
	t.Helper()
	if os.Getenv(annReleaseIsolatedHostEnv) != "1" {
		return releasePreflight{}, fmt.Errorf("ANN release qualification requires %s=1", annReleaseIsolatedHostEnv)
	}
	deadline, ok := t.Deadline()
	if !ok || time.Until(deadline) < annReleaseMinimumTimeout {
		return releasePreflight{}, fmt.Errorf("ANN release qualification requires at least %s remaining timeout", annReleaseMinimumTimeout)
	}
	base, err := annTuningPreflight(t, root)
	if err != nil {
		return releasePreflight{}, err
	}
	if base.memory < annReleaseMinimumMemory {
		return releasePreflight{}, fmt.Errorf("ANN release qualification memory %d is below %d", base.memory, annReleaseMinimumMemory)
	}
	if base.disk < annReleaseMinimumDisk {
		return releasePreflight{}, fmt.Errorf("ANN release qualification disk %d is below %d", base.disk, annReleaseMinimumDisk)
	}
	load, err := hostLoadAverage1()
	if err != nil {
		return releasePreflight{}, err
	}
	loadPerCPU := load / float64(runtime.NumCPU())
	if loadPerCPU > annReleaseMaximumLoadRatio {
		return releasePreflight{}, fmt.Errorf("ANN release qualification host load %.4f per CPU exceeds %.4f", loadPerCPU, annReleaseMaximumLoadRatio)
	}
	return releasePreflight{tuningPreflight: base, loadAverage1: load, loadPerCPU: loadPerCPU}, nil
}

func hostLoadAverage1() (float64, error) {
	if raw, err := os.ReadFile("/proc/loadavg"); err == nil {
		return parseLoadAverage1(string(raw))
	}
	raw, err := exec.Command("sysctl", "-n", "vm.loadavg").Output()
	if err != nil {
		return 0, errors.New("ANN release qualification could not read host load average")
	}
	return parseLoadAverage1(string(raw))
}

func parseLoadAverage1(raw string) (float64, error) {
	value := strings.TrimSpace(raw)
	value = strings.TrimPrefix(value, "{")
	value = strings.TrimSpace(value)
	fields := strings.Fields(value)
	if len(fields) == 0 {
		return 0, errors.New("ANN release qualification host load average is empty")
	}
	load, err := strconv.ParseFloat(strings.Trim(fields[0], "{}"), 64)
	if err != nil || load < 0 {
		return 0, errors.New("ANN release qualification host load average is invalid")
	}
	return load, nil
}

func runReleaseLoad(ctx context.Context, duration time.Duration, concurrency int, record bool, operation func(context.Context, uint64) (uint64, bool, error)) (releaseLoadEvidence, error) {
	if duration <= 0 || concurrency <= 0 || operation == nil {
		return releaseLoadEvidence{}, errors.New("invalid ANN release load configuration")
	}
	loadCtx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()
	var sequence atomic.Uint64
	var operations atomic.Uint64
	var examined atomic.Uint64
	var truncated atomic.Uint64
	samples := &releaseDurationSamples{}
	failure := make(chan error, 1)
	var wait sync.WaitGroup
	wait.Add(concurrency)
	start := make(chan struct{})
	for worker := 0; worker < concurrency; worker++ {
		go func() {
			defer wait.Done()
			<-start
			for {
				if err := loadCtx.Err(); err != nil {
					return
				}
				item := sequence.Add(1) - 1
				started := time.Now()
				candidateCount, wasTruncated, err := operation(loadCtx, item)
				elapsed := time.Since(started)
				if err != nil {
					if loadCtx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
						return
					}
					select {
					case failure <- err:
						cancel()
					default:
					}
					return
				}
				operations.Add(1)
				examined.Add(candidateCount)
				if wasTruncated {
					truncated.Add(1)
				}
				if record {
					samples.Add(elapsed)
				}
			}
		}()
	}
	close(start)
	wait.Wait()
	select {
	case err := <-failure:
		return releaseLoadEvidence{}, err
	default:
	}
	values, total := samples.Snapshot()
	if record && len(values) == 0 {
		return releaseLoadEvidence{}, errors.New("ANN release load recorded no completed operations")
	}
	result := releaseLoadEvidence{Operations: operations.Load(), LatencySamples: total, CandidatesExamined: examined.Load(), TruncatedSearches: truncated.Load()}
	if record {
		result.P50Nanoseconds = percentile(values, 0.50).Nanoseconds()
		result.P95Nanoseconds = percentile(values, 0.95).Nanoseconds()
		result.P99Nanoseconds = percentile(values, 0.99).Nanoseconds()
	}
	return result, nil
}

func (samples *releaseDurationSamples) Add(value time.Duration) {
	samples.mu.Lock()
	defer samples.mu.Unlock()
	samples.count++
	if len(samples.values) < annReleaseMaximumSamples {
		samples.values = append(samples.values, value)
		return
	}
	position := int((samples.count - 1) % uint64(len(samples.values)))
	samples.values[position] = value
}

func (samples *releaseDurationSamples) Snapshot() ([]time.Duration, int) {
	samples.mu.Lock()
	defer samples.mu.Unlock()
	return append([]time.Duration(nil), samples.values...), len(samples.values)
}

func startReleaseMemorySampler() func() memoryPeaks {
	stop := make(chan struct{})
	done := make(chan memoryPeaks, 1)
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		peaks := memoryPeaks{}
		for {
			var stats runtime.MemStats
			runtime.ReadMemStats(&stats)
			if stats.HeapAlloc > peaks.heap {
				peaks.heap = stats.HeapAlloc
			}
			if stats.Sys > peaks.sys {
				peaks.sys = stats.Sys
			}
			select {
			case <-stop:
				done <- peaks
				return
			case <-ticker.C:
			}
		}
	}()
	return func() memoryPeaks {
		close(stop)
		return <-done
	}
}

func TestReleaseQualificationFinalistContract(t *testing.T) {
	matrix := selectedReleaseMatrix(annqual.DatasetSpec{Dimensions: 768, Metric: annqual.MetricInnerProduct})
	configuration := matrix.configuration
	if configuration.MaximumConnections != 16 || configuration.MaximumBaseConnections() != 32 || configuration.ConstructionEffort != 200 || configuration.NeighborSelectionMode != NeighborSelectionDiversified || configuration.CandidateExtension || configuration.NavigationMode != NavigationModeDirectMetric {
		t.Fatalf("release physical finalist = %+v", configuration)
	}
	if matrix.segmentEntries != 25_000 || matrix.candidateBudget != 500_000 || matrix.exactFilteredThreshold != 2_048 {
		t.Fatalf("release runtime finalist = %+v", matrix)
	}
	if selectedReleaseEffort(annqual.DatasetSpec{Metric: annqual.MetricInnerProduct}) != 1_600 || selectedReleaseEffort(annqual.DatasetSpec{Metric: annqual.MetricCosine}) != 200 {
		t.Fatal("release effort policy changed")
	}
	if annReleaseWarmupDuration != 2*time.Minute || annReleaseMeasureDuration != 10*time.Minute || annReleaseRepetitions != 5 || len(annReleaseConcurrencies) != 3 || annReleaseConcurrencies[0] != 1 || annReleaseConcurrencies[1] != 8 || annReleaseConcurrencies[2] != 32 {
		t.Fatal("release measurement protocol changed")
	}
	if annReleaseMinimumMemory != 32<<30 || annReleaseMinimumDisk != 20<<30 || annReleaseMinimumTimeout != 12*time.Hour || annReleaseMaximumLoadRatio != 0.25 {
		t.Fatal("release environment preflight changed")
	}
}

func TestParseLoadAverage1(t *testing.T) {
	for _, test := range []struct {
		raw  string
		want float64
	}{
		{raw: "0.42 0.31 0.20 1/100 123", want: 0.42},
		{raw: "{ 5.23 4.97 4.77 }", want: 5.23},
	} {
		got, err := parseLoadAverage1(test.raw)
		if err != nil || got != test.want {
			t.Fatalf("parseLoadAverage1(%q) = %v, %v; want %v", test.raw, got, err, test.want)
		}
	}
	for _, raw := range []string{"", "invalid", "-1 0 0"} {
		if _, err := parseLoadAverage1(raw); err == nil {
			t.Fatalf("parseLoadAverage1(%q) succeeded", raw)
		}
	}
}

func TestRunReleaseLoadRecordsBoundedMetrics(t *testing.T) {
	result, err := runReleaseLoad(context.Background(), 20*time.Millisecond, 4, true, func(context.Context, uint64) (uint64, bool, error) {
		return 3, false, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Operations == 0 || result.LatencySamples == 0 || result.CandidatesExamined != result.Operations*3 || result.TruncatedSearches != 0 || result.P95Nanoseconds <= 0 {
		t.Fatalf("release load metrics = %+v", result)
	}
}

func TestReleaseDurationSamplesRemainBounded(t *testing.T) {
	samples := &releaseDurationSamples{}
	for index := 0; index < annReleaseMaximumSamples+123; index++ {
		samples.Add(time.Duration(index + 1))
	}
	values, count := samples.Snapshot()
	if len(values) != annReleaseMaximumSamples || count != annReleaseMaximumSamples {
		t.Fatalf("bounded samples len=%d count=%d", len(values), count)
	}
}

func maxInt(left, right int) int {
	if left > right {
		return left
	}
	return right
}
