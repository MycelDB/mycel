package reference_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"testing"
)

type annRecallContract struct {
	SchemaVersion                int      `json:"schema_version"`
	ContractID                   string   `json:"contract_id"`
	Generator                    string   `json:"generator"`
	Seed                         string   `json:"seed"`
	Metric                       string   `json:"metric"`
	Dimensions                   int      `json:"dimensions"`
	Population                   int      `json:"population"`
	Queries                      int      `json:"queries"`
	TopK                         int      `json:"top_k"`
	FilterSelectivityBasisPoints []uint32 `json:"filter_selectivity_basis_points"`
	MinimumRecallAt10            float64  `json:"minimum_recall_at_10"`
	DatasetSHA256                string   `json:"dataset_sha256"`
	ExactTopKSHA256              string   `json:"exact_top_k_sha256"`
}

type annReferenceScore struct {
	index int
	score float64
}

func TestANNRecallReferenceContract(t *testing.T) {
	contract := loadANNRecallContract(t)
	if contract.SchemaVersion != 1 || contract.ContractID != "myceldb-ann-reference-v1" || contract.Generator != "xorshift64star-float32-v1" {
		t.Fatalf("unexpected ANN reference identity: %+v", contract)
	}
	if contract.Metric != "INNER_PRODUCT" || contract.Dimensions <= 0 || contract.Population < contract.TopK || contract.Queries <= 0 || contract.TopK != 10 {
		t.Fatalf("invalid ANN reference shape: %+v", contract)
	}
	if contract.MinimumRecallAt10 != 0.95 {
		t.Fatalf("minimum recall = %v, want 0.95", contract.MinimumRecallAt10)
	}
	if len(contract.FilterSelectivityBasisPoints) == 0 {
		t.Fatal("ANN reference requires filter selectivities")
	}
	for _, basisPoints := range contract.FilterSelectivityBasisPoints {
		if basisPoints == 0 || basisPoints > 10_000 {
			t.Fatalf("invalid filter selectivity %d", basisPoints)
		}
	}
	seed, err := strconv.ParseUint(contract.Seed, 10, 64)
	if err != nil || seed == 0 {
		t.Fatalf("invalid seed %q", contract.Seed)
	}

	population, queries, datasetDigest := generateANNReferenceDataset(seed, contract.Population, contract.Queries, contract.Dimensions)
	if got := hex.EncodeToString(datasetDigest[:]); got != contract.DatasetSHA256 {
		t.Fatalf("dataset digest = %s, want %s", got, contract.DatasetSHA256)
	}
	topKDigest := exactANNTopKDigest(seed, population, queries, contract.TopK, contract.FilterSelectivityBasisPoints)
	if got := hex.EncodeToString(topKDigest[:]); got != contract.ExactTopKSHA256 {
		t.Fatalf("exact Top-K digest = %s, want %s", got, contract.ExactTopKSHA256)
	}
}

func generateANNReferenceDataset(seed uint64, populationCount, queryCount, dimensions int) ([][]float32, [][]float32, [sha256.Size]byte) {
	generator := xorshift64Star{state: seed}
	hasher := sha256.New()
	writeVector := func(kind byte, index int) []float32 {
		vector := make([]float32, dimensions)
		_, _ = hasher.Write([]byte{kind})
		var number [8]byte
		binary.LittleEndian.PutUint64(number[:], uint64(index))
		_, _ = hasher.Write(number[:])
		for dimension := range vector {
			component := float32(int64(generator.next()%2001)-1000) / 1000
			vector[dimension] = component
			var raw [4]byte
			binary.LittleEndian.PutUint32(raw[:], math.Float32bits(component))
			_, _ = hasher.Write(raw[:])
		}
		return vector
	}
	population := make([][]float32, populationCount)
	for index := range population {
		population[index] = writeVector('p', index)
	}
	queries := make([][]float32, queryCount)
	for index := range queries {
		queries[index] = writeVector('q', index)
	}
	var digest [sha256.Size]byte
	copy(digest[:], hasher.Sum(nil))
	return population, queries, digest
}

func exactANNTopKDigest(seed uint64, population, queries [][]float32, topK int, selectivities []uint32) [sha256.Size]byte {
	hasher := sha256.New()
	var raw [8]byte
	for _, basisPoints := range selectivities {
		binary.LittleEndian.PutUint32(raw[:4], basisPoints)
		_, _ = hasher.Write(raw[:4])
		for queryIndex, query := range queries {
			binary.LittleEndian.PutUint32(raw[:4], uint32(queryIndex))
			_, _ = hasher.Write(raw[:4])
			scores := make([]annReferenceScore, 0, len(population))
			for candidateIndex, candidate := range population {
				if !annReferenceEligible(seed, candidateIndex, basisPoints) {
					continue
				}
				scores = append(scores, annReferenceScore{index: candidateIndex, score: annReferenceInnerProduct(query, candidate)})
			}
			sort.Slice(scores, func(left, right int) bool {
				if scores[left].score == scores[right].score {
					return scores[left].index < scores[right].index
				}
				return scores[left].score > scores[right].score
			})
			if len(scores) > topK {
				scores = scores[:topK]
			}
			for rank, score := range scores {
				binary.LittleEndian.PutUint32(raw[:4], uint32(rank+1))
				_, _ = hasher.Write(raw[:4])
				binary.LittleEndian.PutUint32(raw[:4], uint32(score.index))
				_, _ = hasher.Write(raw[:4])
				binary.LittleEndian.PutUint64(raw[:], math.Float64bits(score.score))
				_, _ = hasher.Write(raw[:])
			}
		}
	}
	var digest [sha256.Size]byte
	copy(digest[:], hasher.Sum(nil))
	return digest
}

func annReferenceInnerProduct(left, right []float32) float64 {
	if len(left) != len(right) {
		panic("ANN reference dimension mismatch")
	}
	total := 0.0
	for index := range left {
		total = math.FMA(float64(left[index]), float64(right[index]), total)
	}
	return total
}

func annReferenceEligible(seed uint64, candidateIndex int, basisPoints uint32) bool {
	if basisPoints == 10_000 {
		return true
	}
	value := uint64(candidateIndex) ^ seed ^ 0x9e3779b97f4a7c15
	value ^= value >> 30
	value *= 0xbf58476d1ce4e5b9
	value ^= value >> 27
	value *= 0x94d049bb133111eb
	value ^= value >> 31
	return value%10_000 < uint64(basisPoints)
}

type xorshift64Star struct{ state uint64 }

func (g *xorshift64Star) next() uint64 {
	value := g.state
	value ^= value >> 12
	value ^= value << 25
	value ^= value >> 27
	g.state = value
	return value * 0x2545f4914f6cdd1d
}

func loadANNRecallContract(t *testing.T) annRecallContract {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "ann_recall_contract_v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var contract annRecallContract
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&contract); err != nil {
		t.Fatal(err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		t.Fatalf("ANN reference contract trailing JSON: %v", err)
	}
	return contract
}
