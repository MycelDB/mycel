package reference_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/myceldb/mycel/internal/search/reference/annqual"
)

const (
	updateANNQualificationGroundTruthEnv = "UPDATE_ANN_QUALIFICATION_GROUND_TRUTH"
	verifyANNQualificationGroundTruthEnv = "VERIFY_ANN_QUALIFICATION_GROUND_TRUTH"
	annQualificationDatasetEnv           = "ANN_QUALIFICATION_DATASET"
)

func TestANNQualificationContract(t *testing.T) {
	root := filepath.Join("testdata")
	contract, err := annqual.LoadContract(filepath.Join(root, "ann_qualification_contract_v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, dataset := range contract.Datasets {
		path := filepath.Join(root, dataset.GroundTruthFile)
		truth, err := annqual.LoadGroundTruth(path)
		if err != nil {
			t.Fatalf("dataset %s: %v", dataset.ID, err)
		}
		if truth.DatasetID != dataset.ID || truth.DatasetSHA256 != dataset.DatasetSHA256 || truth.Queries != dataset.Queries {
			t.Fatalf("dataset %s ground-truth identity mismatch", dataset.ID)
		}
		fileDigest, err := annqual.FileSHA256(path)
		if err != nil {
			t.Fatal(err)
		}
		if fileDigest != dataset.GroundTruthSHA256 {
			t.Fatalf("dataset %s ground-truth digest = %s; want %s", dataset.ID, fileDigest, dataset.GroundTruthSHA256)
		}
		validateGroundTruthRecords(t, dataset, truth)
	}
}

func TestANNQualificationBoundedTopKMatchesExhaustiveReference(t *testing.T) {
	for _, generator := range []string{annqual.GeneratorRandomInnerProduct, annqual.GeneratorNormalizedManifold, annqual.GeneratorClusteredSemantic} {
		spec := annqual.DatasetSpec{
			ID: "bounded-helper-" + generator, Class: annqual.ClassRepresentative, Scale: annqual.ScaleTuning,
			Generator: generator, Seed: "0x123456789abcdef1", QuerySeed: "0xfedcba9876543211",
			Metric: annqual.MetricCosine, Dimensions: 32, Population: 2_048, Queries: 3,
			FilterSelectivityBasisPoints: []uint32{10_000, 1_000}, LatentDimensions: 8, Clusters: 16, Noise: 0.08,
			DatasetSHA256: "test", GroundTruthFile: "test", GroundTruthSHA256: "test",
		}
		if generator == annqual.GeneratorRandomInnerProduct {
			spec.Metric = annqual.MetricInnerProduct
		}
		dataset, err := annqual.Generate(spec)
		if err != nil {
			t.Fatal(err)
		}
		bounded := annqual.ExactGroundTruth(spec, dataset, 100)
		exhaustive := exhaustiveQualificationGroundTruth(spec, dataset, 100)
		if got, want := groundTruthDigest(t, bounded), groundTruthDigest(t, exhaustive); got != want {
			t.Fatalf("generator %s bounded ground truth differs from exhaustive reference", generator)
		}
	}
}

func TestGenerateOrVerifyANNQualificationGroundTruth(t *testing.T) {
	update := os.Getenv(updateANNQualificationGroundTruthEnv) == "1"
	verify := os.Getenv(verifyANNQualificationGroundTruthEnv) == "1"
	if !update && !verify {
		t.Skip("set UPDATE_ANN_QUALIFICATION_GROUND_TRUTH=1 or VERIFY_ANN_QUALIFICATION_GROUND_TRUTH=1")
	}
	root := filepath.Join("testdata")
	contract, err := annqual.LoadContract(filepath.Join(root, "ann_qualification_contract_v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	selected := os.Getenv(annQualificationDatasetEnv)
	matched := false
	for _, spec := range contract.Datasets {
		if selected != "" && selected != spec.ID {
			continue
		}
		matched = true
		t.Run(spec.ID, func(t *testing.T) {
			dataset, err := annqual.Generate(spec)
			if err != nil {
				t.Fatal(err)
			}
			truth := annqual.ExactGroundTruth(spec, dataset, 100)
			path := filepath.Join(root, spec.GroundTruthFile)
			if update {
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				fileDigest, err := annqual.WriteGroundTruth(path, truth)
				if err != nil {
					t.Fatal(err)
				}
				t.Logf("dataset_id=%s dataset_sha256=%s ground_truth_sha256=%s exact_top_k_sha256=%s", spec.ID, dataset.SHA256, fileDigest, truth.ExactTopKSHA256)
				return
			}
			if dataset.SHA256 != spec.DatasetSHA256 {
				t.Fatalf("dataset digest = %s; want %s", dataset.SHA256, spec.DatasetSHA256)
			}
			expected, err := annqual.LoadGroundTruth(path)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := groundTruthDigest(t, truth), groundTruthDigest(t, expected); got != want {
				t.Fatalf("recomputed ground truth differs from committed ground truth")
			}
		})
	}
	if !matched {
		t.Fatalf("dataset %q is not in the ANN qualification contract", selected)
	}
}

func validateGroundTruthRecords(t *testing.T, spec annqual.DatasetSpec, truth annqual.GroundTruth) {
	t.Helper()
	wantRecords := spec.Queries * len(spec.FilterSelectivityBasisPoints)
	if len(truth.Records) != wantRecords {
		t.Fatalf("dataset %s records = %d; want %d", spec.ID, len(truth.Records), wantRecords)
	}
	seen := make(map[[2]uint32]struct{}, wantRecords)
	for _, record := range truth.Records {
		key := [2]uint32{uint32(record.QueryIndex), record.SelectivityBasisPoint}
		if _, ok := seen[key]; ok {
			t.Fatalf("dataset %s duplicate record %+v", spec.ID, key)
		}
		seen[key] = struct{}{}
		indexes := make(map[uint32]struct{}, len(record.Indexes))
		for _, index := range record.Indexes {
			if int(index) >= spec.Population {
				t.Fatalf("dataset %s index %d exceeds population", spec.ID, index)
			}
			if _, ok := indexes[index]; ok {
				t.Fatalf("dataset %s duplicate result index %d", spec.ID, index)
			}
			indexes[index] = struct{}{}
		}
	}
}

func exhaustiveQualificationGroundTruth(spec annqual.DatasetSpec, dataset annqual.Dataset, topK int) annqual.GroundTruth {
	type score struct {
		index uint32
		value float64
	}
	records := make([]annqual.GroundTruthRecord, 0, len(dataset.Queries)*len(spec.FilterSelectivityBasisPoints))
	seed, _ := annqual.ParseSeed(spec.Seed)
	for queryIndex, query := range dataset.Queries {
		for _, selectivity := range spec.FilterSelectivityBasisPoints {
			values := make([]score, 0, len(dataset.Population))
			for index, candidate := range dataset.Population {
				if !annqual.Eligible(seed, index, selectivity) {
					continue
				}
				values = append(values, score{index: uint32(index), value: annqual.Score(spec.Metric, query, candidate)})
			}
			sort.Slice(values, func(left, right int) bool {
				return values[left].value > values[right].value || values[left].value == values[right].value && values[left].index < values[right].index
			})
			if len(values) > topK {
				values = values[:topK]
			}
			indexes := make([]uint32, len(values))
			for index := range values {
				indexes[index] = values[index].index
			}
			records = append(records, annqual.GroundTruthRecord{QueryIndex: queryIndex, SelectivityBasisPoint: selectivity, Indexes: indexes})
		}
	}
	return annqual.GroundTruth{SchemaVersion: annqual.SchemaVersion, ContractID: annqual.ContractID, DatasetID: spec.ID, DatasetSHA256: dataset.SHA256, TopK: topK, Queries: len(dataset.Queries), Records: records}
}

func groundTruthDigest(t *testing.T, truth annqual.GroundTruth) string {
	t.Helper()
	truth.ExactTopKSHA256 = ""
	raw, err := json.Marshal(truth)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}
