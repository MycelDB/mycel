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
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	"github.com/myceldb/mycel/internal/search/reference/annqual"
)

const (
	annTuningBenchmarkEnv          = "MYCEL_ANN_TUNING_BENCHMARK"
	annTuningDatasetEnv            = "MYCEL_ANN_TUNING_DATASET"
	annTuningSelectionModeEnv      = "MYCEL_ANN_TUNING_SELECTION_MODE"
	annTuningNavigationModeEnv     = "MYCEL_ANN_TUNING_NAVIGATION_MODE"
	annTuningCandidateExtensionEnv = "MYCEL_ANN_TUNING_CANDIDATE_EXTENSION"
	annAllowDirtySourceEnv         = "MYCEL_ANN_ALLOW_DIRTY_SOURCE"
	annTuningMinimumMemory         = uint64(16 << 30)
	annTuningMinimumDisk           = uint64(5 << 30)
	annTuningMinimumTimeout        = 20 * time.Minute
)

type tuningEvidence struct {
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
	Population               int                       `json:"population"`
	Dimensions               int                       `json:"dimensions"`
	Metric                   string                    `json:"metric"`
	MaximumConnections       uint32                    `json:"maximum_connections"`
	MaximumBaseConnections   uint32                    `json:"maximum_base_connections"`
	ConstructionEffort       uint32                    `json:"construction_effort"`
	NeighborSelectionMode    string                    `json:"neighbor_selection_mode"`
	CandidateExtension       bool                      `json:"candidate_extension"`
	NavigationMode           string                    `json:"navigation_mode"`
	NavigationNormalization  float64                   `json:"navigation_normalization"`
	BuildNanoseconds         int64                     `json:"build_nanoseconds"`
	WriteNanoseconds         int64                     `json:"write_nanoseconds"`
	BuildTotalAllocatedBytes uint64                    `json:"build_total_allocated_bytes"`
	PeakHeapAllocatedBytes   uint64                    `json:"peak_heap_allocated_bytes"`
	PeakSystemMemoryBytes    uint64                    `json:"peak_system_memory_bytes"`
	ArtifactBytes            uint64                    `json:"artifact_bytes"`
	ArtifactSHA256           string                    `json:"artifact_sha256"`
	Recall                   []tuningRecallEvidence    `json:"recall"`
	SearchLatency            []tuningLatencyEvidence   `json:"search_latency"`
	CandidatesExamined       []tuningCandidateEvidence `json:"candidates_examined"`
	QualifiedAtEffort200     bool                      `json:"qualified_at_effort_200"`
	MinimumRecallAt10        float64                   `json:"minimum_recall_at_10"`
}

type tuningRecallEvidence struct {
	Effort                 int     `json:"effort"`
	SelectivityBasisPoints uint32  `json:"selectivity_basis_points"`
	Matches                int     `json:"matches"`
	Denominator            int     `json:"denominator"`
	RecallAt10             float64 `json:"recall_at_10"`
}

type tuningLatencyEvidence struct {
	Effort         int   `json:"effort"`
	Samples        int   `json:"samples"`
	P50Nanoseconds int64 `json:"p50_nanoseconds"`
	P95Nanoseconds int64 `json:"p95_nanoseconds"`
	P99Nanoseconds int64 `json:"p99_nanoseconds"`
}

type tuningCandidateEvidence struct {
	Effort            int    `json:"effort"`
	Examined          uint64 `json:"examined"`
	TruncatedSearches int    `json:"truncated_searches"`
}

type memoryPeaks struct {
	heap uint64
	sys  uint64
}

func TestControlledANNTuningEvidence(t *testing.T) {
	if os.Getenv(annTuningBenchmarkEnv) != "1" {
		t.Skip("set MYCEL_ANN_TUNING_BENCHMARK=1 in the controlled tuning runner")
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
	datasetID := os.Getenv(annTuningDatasetEnv)
	if datasetID == "" {
		datasetID = "ann-stress-random-ip-100k-768-v1"
	}
	spec, ok := qualificationDataset(contract, datasetID)
	if !ok {
		t.Fatalf("ANN tuning dataset %q is not in the qualification contract", datasetID)
	}
	if spec.Scale != annqual.ScaleTuning {
		t.Fatalf("ANN tuning runner requires a TUNING dataset, got %s", spec.Scale)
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

	stopMemory := startMemorySampler()
	runtime.GC()
	var beforeBuild, afterBuild runtime.MemStats
	dataset, err := annqual.Generate(spec)
	if err != nil {
		t.Fatal(err)
	}
	if dataset.SHA256 != spec.DatasetSHA256 || truth.DatasetSHA256 != dataset.SHA256 {
		t.Fatalf("dataset digest = %s; want %s", dataset.SHA256, spec.DatasetSHA256)
	}
	entries, indexByID := qualificationEntries(dataset.Population)
	configuration := qualificationConfiguration(t, spec)
	runtime.ReadMemStats(&beforeBuild)
	buildStarted := time.Now()
	graph, err := Build(entries, configuration)
	if err != nil {
		t.Fatal(err)
	}
	buildElapsed := time.Since(buildStarted)
	runtime.ReadMemStats(&afterBuild)
	path := filepath.Join(t.TempDir(), "tuning-generation.mycelhnsw")
	writeStarted := time.Now()
	metadata, err := WriteFile(context.Background(), path, validFormatHeader(), graph)
	if err != nil {
		t.Fatal(err)
	}
	writeElapsed := time.Since(writeStarted)
	peaks := stopMemory()

	efforts := []int{200, 400, 800, 1_600, 3_200, 4_096}
	recall, latency, candidates := evaluateTuningSearch(t, graph, spec, dataset.Queries, truth, indexByID, efforts)
	qualified := true
	for _, value := range recall {
		if value.Effort == 200 && value.RecallAt10 < contract.MinimumRecallAt10 {
			qualified = false
		}
	}
	evidence := tuningEvidence{
		SchemaVersion: 1, DatasetID: spec.ID, DatasetClass: spec.Class, DatasetSHA256: dataset.SHA256,
		GroundTruthSHA256: groundTruthDigest, SourceRevision: preflight.revision, SourceClean: preflight.clean,
		GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, GoVersion: runtime.Version(), CPU: preflight.cpu,
		LogicalCPUs: runtime.NumCPU(), TotalMemoryBytes: preflight.memory, AvailableDiskBytes: preflight.disk,
		Population: spec.Population, Dimensions: spec.Dimensions, Metric: spec.Metric,
		MaximumConnections: configuration.MaximumConnections, MaximumBaseConnections: configuration.MaximumBaseConnections(), ConstructionEffort: configuration.ConstructionEffort,
		NeighborSelectionMode: string(configuration.NeighborSelectionMode), CandidateExtension: configuration.CandidateExtension,
		NavigationMode: string(configuration.NavigationMode), NavigationNormalization: graph.NavigationNormalization(),
		BuildNanoseconds: buildElapsed.Nanoseconds(), WriteNanoseconds: writeElapsed.Nanoseconds(),
		BuildTotalAllocatedBytes: positiveDelta(afterBuild.TotalAlloc, beforeBuild.TotalAlloc),
		PeakHeapAllocatedBytes:   peaks.heap, PeakSystemMemoryBytes: peaks.sys,
		ArtifactBytes: metadata.Bytes, ArtifactSHA256: metadata.SHA256,
		Recall: recall, SearchLatency: latency, CandidatesExamined: candidates,
		QualifiedAtEffort200: qualified, MinimumRecallAt10: contract.MinimumRecallAt10,
	}
	raw, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("ann_tuning_evidence=%s", raw)
}

type tuningPreflight struct {
	revision string
	clean    bool
	cpu      string
	memory   uint64
	disk     uint64
}

func annTuningPreflight(t *testing.T, root string) (tuningPreflight, error) {
	t.Helper()
	deadline, ok := t.Deadline()
	if !ok || time.Until(deadline) < annTuningMinimumTimeout {
		return tuningPreflight{}, fmt.Errorf("ANN tuning runner requires at least %s remaining timeout", annTuningMinimumTimeout)
	}
	revision, err := commandOutput(root, "git", "rev-parse", "HEAD")
	if err != nil {
		return tuningPreflight{}, err
	}
	status, err := commandOutput(root, "git", "status", "--porcelain", "--untracked-files=normal")
	if err != nil {
		return tuningPreflight{}, err
	}
	clean := status == ""
	if !clean && os.Getenv(annAllowDirtySourceEnv) != "1" {
		return tuningPreflight{}, errors.New("ANN tuning runner requires a clean source tree")
	}
	memory := hostMemoryBytes()
	if memory < annTuningMinimumMemory {
		return tuningPreflight{}, fmt.Errorf("ANN tuning runner memory %d is below %d", memory, annTuningMinimumMemory)
	}
	disk := availableDiskBytes(root)
	if disk < annTuningMinimumDisk {
		return tuningPreflight{}, fmt.Errorf("ANN tuning runner disk %d is below %d", disk, annTuningMinimumDisk)
	}
	return tuningPreflight{revision: revision, clean: clean, cpu: hostCPU(), memory: memory, disk: disk}, nil
}

func qualificationDataset(contract annqual.Contract, id string) (annqual.DatasetSpec, bool) {
	for _, dataset := range contract.Datasets {
		if dataset.ID == id {
			return dataset, true
		}
	}
	return annqual.DatasetSpec{}, false
}

func qualificationEntries(vectors [][]float32) ([]Entry, map[string]uint32) {
	entries := make([]Entry, len(vectors))
	indexes := make(map[string]uint32, len(vectors))
	for index, vector := range vectors {
		id := uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("ann-qualification-%08d", index))).String()
		entries[index] = Entry{ID: id, Vector: vector}
		indexes[id] = uint32(index)
	}
	return entries, indexes
}

func qualificationConfiguration(t *testing.T, spec annqual.DatasetSpec) Configuration {
	t.Helper()
	configuration := DefaultConfiguration(uint32(spec.Dimensions), qualificationMetric(t, spec.Metric))
	if value := strings.TrimSpace(os.Getenv(annTuningSelectionModeEnv)); value != "" {
		configuration.NeighborSelectionMode = NeighborSelectionMode(value)
	}
	if value := strings.TrimSpace(os.Getenv(annTuningNavigationModeEnv)); value != "" {
		configuration.NavigationMode = NavigationMode(value)
	}
	if value := strings.TrimSpace(os.Getenv(annTuningCandidateExtensionEnv)); value != "" {
		parsed, err := strconv.ParseBool(value)
		if err != nil {
			t.Fatalf("%s must be a boolean: %v", annTuningCandidateExtensionEnv, err)
		}
		configuration.CandidateExtension = parsed
	}
	configuration = configuration.Normalized()
	if err := configuration.Validate(); err != nil {
		t.Fatalf("ANN tuning construction configuration: %v", err)
	}
	return configuration
}

func qualificationMetric(t *testing.T, metric string) indexmodel.Metric {
	t.Helper()
	switch metric {
	case annqual.MetricInnerProduct:
		return indexmodel.MetricInnerProduct
	case annqual.MetricCosine:
		return indexmodel.MetricCosine
	case annqual.MetricSquaredL2:
		return indexmodel.MetricSquaredL2
	default:
		t.Fatalf("unsupported qualification metric %q", metric)
		return ""
	}
}

func evaluateTuningSearch(t *testing.T, graph *Graph, spec annqual.DatasetSpec, queries [][]float32, truth annqual.GroundTruth, indexByID map[string]uint32, efforts []int) ([]tuningRecallEvidence, []tuningLatencyEvidence, []tuningCandidateEvidence) {
	t.Helper()
	type key struct {
		query       int
		selectivity uint32
	}
	expected := make(map[key]map[uint32]struct{}, len(truth.Records))
	for _, record := range truth.Records {
		values := make(map[uint32]struct{}, minInt(10, len(record.Indexes)))
		for index := 0; index < len(record.Indexes) && index < 10; index++ {
			values[record.Indexes[index]] = struct{}{}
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
	for queryIndex, query := range queries {
		for _, selectivity := range spec.FilterSelectivityBasisPoints {
			want := expected[key{query: queryIndex, selectivity: selectivity}]
			for _, effort := range efforts {
				started := time.Now()
				result, searchErr := graph.Search(query, SearchOptions{
					Limit: 10, Effort: effort, MaximumCandidates: 500_000,
					Eligible: func(id string) bool { return annqual.Eligible(seed, int(indexByID[id]), selectivity) },
				})
				if searchErr != nil {
					t.Fatal(searchErr)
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
				for _, candidate := range result.Candidates {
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
		allDurations := make([]time.Duration, 0, len(queries)*len(spec.FilterSelectivityBasisPoints))
		var examined uint64
		truncated := 0
		for _, selectivity := range spec.FilterSelectivityBasisPoints {
			value := aggregates[[2]uint64{uint64(effort), uint64(selectivity)}]
			recall = append(recall, tuningRecallEvidence{
				Effort: effort, SelectivityBasisPoints: selectivity, Matches: value.matches, Denominator: value.denominator,
				RecallAt10: float64(value.matches) / float64(value.denominator),
			})
			allDurations = append(allDurations, value.durations...)
			examined += value.examined
			truncated += value.truncated
		}
		latency = append(latency, tuningLatencyEvidence{
			Effort: effort, Samples: len(allDurations), P50Nanoseconds: percentile(allDurations, 0.50).Nanoseconds(),
			P95Nanoseconds: percentile(allDurations, 0.95).Nanoseconds(), P99Nanoseconds: percentile(allDurations, 0.99).Nanoseconds(),
		})
		candidates = append(candidates, tuningCandidateEvidence{Effort: effort, Examined: examined, TruncatedSearches: truncated})
	}
	return recall, latency, candidates
}

func startMemorySampler() func() memoryPeaks {
	stop := make(chan struct{})
	done := make(chan memoryPeaks, 1)
	go func() {
		ticker := time.NewTicker(25 * time.Millisecond)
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

func commandOutput(directory, name string, args ...string) (string, error) {
	command := exec.Command(name, args...)
	command.Dir = directory
	raw, err := command.Output()
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

func hostMemoryBytes() uint64 {
	if raw, err := os.ReadFile("/proc/meminfo"); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			fields := strings.Fields(line)
			if len(fields) >= 2 && fields[0] == "MemTotal:" {
				value, _ := strconv.ParseUint(fields[1], 10, 64)
				return value * 1024
			}
		}
	}
	if raw, err := exec.Command("sysctl", "-n", "hw.memsize").Output(); err == nil {
		value, _ := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
		return value
	}
	return 0
}

func availableDiskBytes(path string) uint64 {
	raw, err := exec.Command("df", "-Pk", path).Output()
	if err != nil {
		return 0
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) < 2 {
		return 0
	}
	fields := strings.Fields(lines[len(lines)-1])
	if len(fields) < 4 {
		return 0
	}
	value, _ := strconv.ParseUint(fields[3], 10, 64)
	return value * 1024
}

func hostCPU() string {
	if raw, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(line, "model name") {
				parts := strings.SplitN(line, ":", 2)
				if len(parts) == 2 {
					return boundedHardwareValue(parts[1])
				}
			}
		}
	}
	for _, key := range []string{"machdep.cpu.brand_string", "hw.model"} {
		if raw, err := exec.Command("sysctl", "-n", key).Output(); err == nil {
			if value := boundedHardwareValue(string(raw)); value != "" {
				return value
			}
		}
	}
	return "unknown"
}

func boundedHardwareValue(value string) string {
	value = strings.TrimSpace(value)
	if len(value) > 128 {
		value = value[:128]
	}
	return value
}
