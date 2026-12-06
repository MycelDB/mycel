package annqual

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

const (
	SchemaVersion = 1
	ContractID    = "myceldb-ann-qualification-v1"

	ClassStress         = "STRESS"
	ClassRepresentative = "REPRESENTATIVE"

	ScaleTuning  = "TUNING"
	ScaleRelease = "RELEASE"

	GeneratorRandomInnerProduct = "random-inner-product-v1"
	GeneratorNormalizedManifold = "normalized-manifold-v1"
	GeneratorClusteredSemantic  = "clustered-semantic-v1"

	MetricInnerProduct = "INNER_PRODUCT"
	MetricCosine       = "COSINE"
	MetricSquaredL2    = "SQUARED_L2"
)

type Contract struct {
	SchemaVersion       int           `json:"schema_version"`
	ContractID          string        `json:"contract_id"`
	MinimumRecallAt10   float64       `json:"minimum_recall_at_10"`
	ReleaseQueryMinimum int           `json:"release_query_minimum"`
	TopK                []int         `json:"top_k"`
	Datasets            []DatasetSpec `json:"datasets"`
}

type DatasetSpec struct {
	ID                           string   `json:"id"`
	Class                        string   `json:"class"`
	Scale                        string   `json:"scale"`
	Generator                    string   `json:"generator"`
	Seed                         string   `json:"seed"`
	QuerySeed                    string   `json:"query_seed"`
	Metric                       string   `json:"metric"`
	Dimensions                   int      `json:"dimensions"`
	Population                   int      `json:"population"`
	Queries                      int      `json:"queries"`
	FilterSelectivityBasisPoints []uint32 `json:"filter_selectivity_basis_points"`
	LatentDimensions             int      `json:"latent_dimensions,omitempty"`
	Clusters                     int      `json:"clusters,omitempty"`
	Noise                        float32  `json:"noise,omitempty"`
	DatasetSHA256                string   `json:"dataset_sha256"`
	GroundTruthFile              string   `json:"ground_truth_file"`
	GroundTruthSHA256            string   `json:"ground_truth_sha256"`
}

type GroundTruth struct {
	SchemaVersion   int                 `json:"schema_version"`
	ContractID      string              `json:"contract_id"`
	DatasetID       string              `json:"dataset_id"`
	DatasetSHA256   string              `json:"dataset_sha256"`
	TopK            int                 `json:"top_k"`
	Queries         int                 `json:"queries"`
	Records         []GroundTruthRecord `json:"records"`
	ExactTopKSHA256 string              `json:"exact_top_k_sha256"`
}

type GroundTruthRecord struct {
	QueryIndex            int      `json:"query_index"`
	SelectivityBasisPoint uint32   `json:"selectivity_basis_points"`
	Indexes               []uint32 `json:"indexes"`
}

func LoadContract(path string) (Contract, error) {
	var contract Contract
	if err := decodeStrict(path, &contract); err != nil {
		return Contract{}, err
	}
	if err := contract.Validate(); err != nil {
		return Contract{}, err
	}
	return contract, nil
}

func LoadGroundTruth(path string) (GroundTruth, error) {
	var truth GroundTruth
	if err := decodeStrict(path, &truth); err != nil {
		return GroundTruth{}, err
	}
	if err := truth.Validate(); err != nil {
		return GroundTruth{}, err
	}
	return truth, nil
}

func (contract Contract) Validate() error {
	if contract.SchemaVersion != SchemaVersion || contract.ContractID != ContractID {
		return errors.New("ANN qualification contract identity is invalid")
	}
	if contract.MinimumRecallAt10 != 0.95 {
		return fmt.Errorf("ANN qualification minimum recall@10 is %v; want 0.95", contract.MinimumRecallAt10)
	}
	if contract.ReleaseQueryMinimum < 100 {
		return errors.New("ANN qualification release query minimum must be at least 100")
	}
	if len(contract.TopK) != 3 || contract.TopK[0] != 1 || contract.TopK[1] != 10 || contract.TopK[2] != 100 {
		return errors.New("ANN qualification Top-K contract must be [1, 10, 100]")
	}
	if len(contract.Datasets) < 6 {
		return errors.New("ANN qualification requires tuning and release representative/stress datasets")
	}
	seen := make(map[string]struct{}, len(contract.Datasets))
	classes, scales := make(map[string]int), make(map[string]int)
	for _, dataset := range contract.Datasets {
		if err := dataset.Validate(contract.ReleaseQueryMinimum); err != nil {
			return fmt.Errorf("dataset %q: %w", dataset.ID, err)
		}
		if _, ok := seen[dataset.ID]; ok {
			return fmt.Errorf("duplicate dataset %q", dataset.ID)
		}
		seen[dataset.ID] = struct{}{}
		classes[dataset.Class]++
		scales[dataset.Scale]++
	}
	if classes[ClassStress] == 0 || classes[ClassRepresentative] == 0 || scales[ScaleTuning] == 0 || scales[ScaleRelease] == 0 {
		return errors.New("ANN qualification dataset classes or scales are incomplete")
	}
	return nil
}

func (dataset DatasetSpec) Validate(releaseQueryMinimum int) error {
	if dataset.ID == "" || dataset.GroundTruthFile == "" {
		return errors.New("identity and ground-truth file are required")
	}
	if dataset.Class != ClassStress && dataset.Class != ClassRepresentative {
		return fmt.Errorf("unsupported class %q", dataset.Class)
	}
	if dataset.Scale != ScaleTuning && dataset.Scale != ScaleRelease {
		return fmt.Errorf("unsupported scale %q", dataset.Scale)
	}
	switch dataset.Generator {
	case GeneratorRandomInnerProduct:
		if dataset.Metric != MetricInnerProduct {
			return errors.New("random inner-product generator requires INNER_PRODUCT")
		}
	case GeneratorNormalizedManifold:
		if dataset.Metric != MetricCosine || dataset.LatentDimensions <= 0 || dataset.LatentDimensions >= dataset.Dimensions {
			return errors.New("normalized manifold requires COSINE and bounded latent dimensions")
		}
	case GeneratorClusteredSemantic:
		if dataset.Metric != MetricCosine || dataset.Clusters < 2 || dataset.Noise <= 0 {
			return errors.New("clustered semantic generator requires COSINE, clusters and positive noise")
		}
	default:
		return fmt.Errorf("unsupported generator %q", dataset.Generator)
	}
	if dataset.Dimensions <= 0 || dataset.Population < 100 || dataset.Queries <= 0 {
		return errors.New("dimensions, population or queries are invalid")
	}
	if dataset.Scale == ScaleRelease && dataset.Queries < releaseQueryMinimum {
		return fmt.Errorf("release queries %d are below %d", dataset.Queries, releaseQueryMinimum)
	}
	if len(dataset.FilterSelectivityBasisPoints) == 0 {
		return errors.New("filter selectivities are required")
	}
	for _, value := range dataset.FilterSelectivityBasisPoints {
		if value == 0 || value > 10_000 {
			return fmt.Errorf("invalid filter selectivity %d", value)
		}
	}
	if !validSHA256(dataset.DatasetSHA256) || !validSHA256(dataset.GroundTruthSHA256) {
		return errors.New("dataset and ground-truth digests must be lowercase SHA-256 values")
	}
	return nil
}

func (truth GroundTruth) Validate() error {
	if truth.SchemaVersion != SchemaVersion || truth.ContractID != ContractID || truth.DatasetID == "" || truth.DatasetSHA256 == "" {
		return errors.New("ANN ground-truth identity is invalid")
	}
	if truth.TopK != 100 || truth.Queries < 1 || !validSHA256(truth.DatasetSHA256) || !validSHA256(truth.ExactTopKSHA256) {
		return errors.New("ANN ground-truth shape is invalid")
	}
	if len(truth.Records) == 0 {
		return errors.New("ANN ground-truth records are required")
	}
	for _, record := range truth.Records {
		if record.QueryIndex < 0 || record.QueryIndex >= truth.Queries || record.SelectivityBasisPoint == 0 || record.SelectivityBasisPoint > 10_000 || len(record.Indexes) > truth.TopK {
			return errors.New("ANN ground-truth record is invalid")
		}
	}
	return nil
}

func validSHA256(value string) bool {
	if len(value) != sha256HexLength {
		return false
	}
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256ByteLength
}

const (
	sha256ByteLength = 32
	sha256HexLength  = sha256ByteLength * 2
)

func decodeStrict(path string, out any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return fmt.Errorf("trailing JSON: %v", err)
	}
	return nil
}
