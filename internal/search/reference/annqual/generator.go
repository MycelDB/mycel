package annqual

import (
	"container/heap"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
)

type Dataset struct {
	Population [][]float32
	Queries    [][]float32
	SHA256     string
}

func Generate(dataset DatasetSpec) (Dataset, error) {
	seed, err := ParseSeed(dataset.Seed)
	if err != nil {
		return Dataset{}, fmt.Errorf("dataset seed: %w", err)
	}
	querySeed, err := ParseSeed(dataset.QuerySeed)
	if err != nil {
		return Dataset{}, fmt.Errorf("query seed: %w", err)
	}
	centers := [][]float32(nil)
	if dataset.Generator == GeneratorClusteredSemantic {
		centers = generateCenters(seed^0x9e3779b97f4a7c15, dataset.Clusters, dataset.Dimensions)
	}
	hasher := sha256.New()
	populationGenerator := xorshift64Star{state: seed}
	population := make([][]float32, dataset.Population)
	for index := range population {
		population[index] = generateVector(dataset, &populationGenerator, centers)
		writeDigestVector(hasher, 'p', index, population[index])
	}
	queryGenerator := xorshift64Star{state: querySeed}
	queries := make([][]float32, dataset.Queries)
	for index := range queries {
		queries[index] = generateVector(dataset, &queryGenerator, centers)
		writeDigestVector(hasher, 'q', index, queries[index])
	}
	return Dataset{Population: population, Queries: queries, SHA256: hex.EncodeToString(hasher.Sum(nil))}, nil
}

func ExactGroundTruth(spec DatasetSpec, dataset Dataset, topK int) GroundTruth {
	records := make([]GroundTruthRecord, 0, len(dataset.Queries)*len(spec.FilterSelectivityBasisPoints))
	digest := sha256.New()
	seed := mustSeed(spec.Seed)
	var raw [8]byte
	for queryIndex, query := range dataset.Queries {
		heaps := make([]worstScoreHeap, len(spec.FilterSelectivityBasisPoints))
		for candidateIndex, candidate := range dataset.Population {
			score := Score(spec.Metric, query, candidate)
			for selectivityIndex, basisPoints := range spec.FilterSelectivityBasisPoints {
				if !Eligible(seed, candidateIndex, basisPoints) {
					continue
				}
				pushTopK(&heaps[selectivityIndex], scoredIndex{index: uint32(candidateIndex), score: score}, topK)
			}
		}
		for selectivityIndex, basisPoints := range spec.FilterSelectivityBasisPoints {
			ordered := heaps[selectivityIndex].ordered()
			indexes := make([]uint32, len(ordered))
			binary.LittleEndian.PutUint32(raw[:4], uint32(queryIndex))
			_, _ = digest.Write(raw[:4])
			binary.LittleEndian.PutUint32(raw[:4], basisPoints)
			_, _ = digest.Write(raw[:4])
			for rank, item := range ordered {
				indexes[rank] = item.index
				binary.LittleEndian.PutUint32(raw[:4], uint32(rank+1))
				_, _ = digest.Write(raw[:4])
				binary.LittleEndian.PutUint32(raw[:4], item.index)
				_, _ = digest.Write(raw[:4])
				binary.LittleEndian.PutUint64(raw[:], math.Float64bits(item.score))
				_, _ = digest.Write(raw[:])
			}
			records = append(records, GroundTruthRecord{QueryIndex: queryIndex, SelectivityBasisPoint: basisPoints, Indexes: indexes})
		}
	}
	return GroundTruth{
		SchemaVersion: SchemaVersion, ContractID: ContractID, DatasetID: spec.ID, DatasetSHA256: dataset.SHA256,
		TopK: topK, Queries: len(dataset.Queries), Records: records, ExactTopKSHA256: hex.EncodeToString(digest.Sum(nil)),
	}
}

func Eligible(seed uint64, candidateIndex int, basisPoints uint32) bool {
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

func ParseSeed(raw string) (uint64, error) {
	value, err := strconv.ParseUint(raw, 0, 64)
	if err != nil || value == 0 {
		return 0, fmt.Errorf("invalid seed %q", raw)
	}
	return value, nil
}

func mustSeed(raw string) uint64 {
	value, err := ParseSeed(raw)
	if err != nil {
		panic(err)
	}
	return value
}

func generateVector(dataset DatasetSpec, generator *xorshift64Star, centers [][]float32) []float32 {
	switch dataset.Generator {
	case GeneratorRandomInnerProduct:
		return randomVector(generator, dataset.Dimensions)
	case GeneratorNormalizedManifold:
		latent := randomVector(generator, dataset.LatentDimensions)
		vector := make([]float32, dataset.Dimensions)
		for dimension := range vector {
			first := latent[dimension%dataset.LatentDimensions]
			second := latent[(dimension*7+3)%dataset.LatentDimensions]
			third := latent[(dimension*13+5)%dataset.LatentDimensions]
			vector[dimension] = 0.72*first + 0.20*second + 0.08*third
		}
		normalize(vector)
		return vector
	case GeneratorClusteredSemantic:
		cluster := int(generator.next() % uint64(dataset.Clusters))
		if generator.next()%100 < 60 {
			cluster = int(generator.next() % uint64(maxInt(2, dataset.Clusters/8)))
		}
		vector := make([]float32, dataset.Dimensions)
		for dimension := range vector {
			noise := float32(int64(generator.next()%2001)-1000) / 1000
			vector[dimension] = centers[cluster][dimension] + dataset.Noise*noise
		}
		normalize(vector)
		return vector
	default:
		panic("unsupported ANN qualification generator")
	}
}

func generateCenters(seed uint64, count, dimensions int) [][]float32 {
	generator := xorshift64Star{state: seed}
	centers := make([][]float32, count)
	for index := range centers {
		centers[index] = randomVector(&generator, dimensions)
		normalize(centers[index])
	}
	return centers
}

func randomVector(generator *xorshift64Star, dimensions int) []float32 {
	vector := make([]float32, dimensions)
	for dimension := range vector {
		vector[dimension] = float32(int64(generator.next()%2001)-1000) / 1000
	}
	return vector
}

func normalize(vector []float32) {
	norm := 0.0
	for _, value := range vector {
		norm = math.FMA(float64(value), float64(value), norm)
	}
	if norm == 0 {
		vector[0] = 1
		return
	}
	scale := float32(1 / math.Sqrt(norm))
	for index := range vector {
		vector[index] *= scale
	}
}

func writeDigestVector(hasher interface{ Write([]byte) (int, error) }, kind byte, index int, vector []float32) {
	var prefix [9]byte
	prefix[0] = kind
	binary.LittleEndian.PutUint64(prefix[1:], uint64(index))
	_, _ = hasher.Write(prefix[:])
	raw := make([]byte, len(vector)*4)
	for dimension, value := range vector {
		binary.LittleEndian.PutUint32(raw[dimension*4:], math.Float32bits(value))
	}
	_, _ = hasher.Write(raw)
}

func Score(metric string, left, right []float32) float64 {
	switch metric {
	case MetricInnerProduct, MetricCosine:
		total := 0.0
		for index := range left {
			total = math.FMA(float64(left[index]), float64(right[index]), total)
		}
		return total
	case MetricSquaredL2:
		total := 0.0
		for index := range left {
			difference := float64(left[index]) - float64(right[index])
			total = math.FMA(difference, difference, total)
		}
		return -total
	default:
		panic("unsupported ANN qualification metric")
	}
}

type scoredIndex struct {
	index uint32
	score float64
}

type worstScoreHeap []scoredIndex

func (values worstScoreHeap) Len() int { return len(values) }
func (values worstScoreHeap) Less(left, right int) bool {
	return worse(values[left], values[right])
}
func (values worstScoreHeap) Swap(left, right int) {
	values[left], values[right] = values[right], values[left]
}
func (values *worstScoreHeap) Push(value any) { *values = append(*values, value.(scoredIndex)) }
func (values *worstScoreHeap) Pop() any {
	old := *values
	value := old[len(old)-1]
	*values = old[:len(old)-1]
	return value
}

func (values worstScoreHeap) ordered() []scoredIndex {
	out := append([]scoredIndex(nil), values...)
	sortScores(out)
	return out
}

func pushTopK(values *worstScoreHeap, candidate scoredIndex, limit int) {
	if values.Len() < limit {
		heap.Push(values, candidate)
		return
	}
	if better(candidate, (*values)[0]) {
		heap.Pop(values)
		heap.Push(values, candidate)
	}
}

func better(left, right scoredIndex) bool {
	return left.score > right.score || left.score == right.score && left.index < right.index
}

func worse(left, right scoredIndex) bool {
	return left.score < right.score || left.score == right.score && left.index > right.index
}

func sortScores(values []scoredIndex) {
	for index := 1; index < len(values); index++ {
		value := values[index]
		position := index
		for position > 0 && better(value, values[position-1]) {
			values[position] = values[position-1]
			position--
		}
		values[position] = value
	}
}

func maxInt(left, right int) int {
	if left > right {
		return left
	}
	return right
}

type xorshift64Star struct{ state uint64 }

func (generator *xorshift64Star) next() uint64 {
	value := generator.state
	value ^= value >> 12
	value ^= value << 25
	value ^= value >> 27
	generator.state = value
	return value * 0x2545f4914f6cdd1d
}
