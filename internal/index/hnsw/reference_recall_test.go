package hnsw

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"testing"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

type recallContract struct {
	Seed                         string   `json:"seed"`
	Dimensions                   int      `json:"dimensions"`
	Population                   int      `json:"population"`
	Queries                      int      `json:"queries"`
	TopK                         int      `json:"top_k"`
	FilterSelectivityBasisPoints []uint32 `json:"filter_selectivity_basis_points"`
	MinimumRecallAt10            float64  `json:"minimum_recall_at_10"`
}

func TestCommittedReferenceRecallAt10(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "search", "reference", "testdata", "ann_recall_contract_v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var contract recallContract
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}
	seed, err := strconv.ParseUint(contract.Seed, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	generator := testGenerator{state: seed}
	entries := make([]Entry, contract.Population)
	entryIndexes := make(map[string]int, contract.Population)
	for index := range entries {
		vector := make([]float32, contract.Dimensions)
		for dimension := range vector {
			vector[dimension] = float32(int64(generator.next()%2001)-1000) / 1000
		}
		id := uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("ann-reference-%08d", index))).String()
		entries[index] = Entry{ID: id, Vector: vector}
		entryIndexes[id] = index
	}
	queries := make([][]float32, contract.Queries)
	for index := range queries {
		queries[index] = make([]float32, contract.Dimensions)
		for dimension := range queries[index] {
			queries[index][dimension] = float32(int64(generator.next()%2001)-1000) / 1000
		}
	}
	graph, err := Build(entries, DefaultConfiguration(uint32(contract.Dimensions), indexmodel.MetricInnerProduct))
	if err != nil {
		t.Fatal(err)
	}
	total, matched := 0, 0
	for _, selectivity := range contract.FilterSelectivityBasisPoints {
		for queryIndex, query := range queries {
			expected := exactFilteredIndexes(seed, entries, query, contract.TopK, selectivity)
			result, searchErr := graph.Search(query, SearchOptions{
				Limit: contract.TopK, Effort: 400, MaximumCandidates: 100_000,
				Eligible: func(id string) bool { return referenceEligible(seed, entryIndexes[id], selectivity) },
			})
			if searchErr != nil {
				t.Fatalf("selectivity %d query %d: %v", selectivity, queryIndex, searchErr)
			}
			got := make(map[int]struct{}, len(result.Candidates))
			for _, candidate := range result.Candidates {
				got[entryIndexes[candidate.ID]] = struct{}{}
			}
			for _, index := range expected {
				total++
				if _, ok := got[index]; ok {
					matched++
				}
			}
		}
	}
	recall := float64(matched) / float64(total)
	t.Logf("committed reference recall@10 = %.4f (%d/%d)", recall, matched, total)
	if recall < contract.MinimumRecallAt10 {
		t.Fatalf("committed reference recall@10 = %.4f, want at least %.4f", recall, contract.MinimumRecallAt10)
	}
}

func exactFilteredIndexes(seed uint64, entries []Entry, query []float32, limit int, selectivity uint32) []int {
	type scoredIndex struct {
		index int
		score float64
	}
	values := make([]scoredIndex, 0, len(entries))
	for index, entry := range entries {
		if !referenceEligible(seed, index, selectivity) {
			continue
		}
		values = append(values, scoredIndex{index: index, score: vectorScore(indexmodel.MetricInnerProduct, query, entry.Vector)})
	}
	sort.Slice(values, func(left, right int) bool {
		return values[left].score > values[right].score || values[left].score == values[right].score && values[left].index < values[right].index
	})
	if len(values) > limit {
		values = values[:limit]
	}
	out := make([]int, len(values))
	for index := range values {
		out[index] = values[index].index
	}
	return out
}

func referenceEligible(seed uint64, candidateIndex int, basisPoints uint32) bool {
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
