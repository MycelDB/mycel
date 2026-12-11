package ivf

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

func buildCompactPQ(ctx context.Context, ids []uuid.UUID, vectors [][]float32, coarse configuration, pq pqConfiguration, options pqBuildOptions) (*pqGraph, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	population := len(ids)
	if population == 0 || len(vectors) != population {
		return nil, fmt.Errorf("%w: compact IVF-PQ population is invalid", errInvalidEntry)
	}
	if err := coarse.validate(population); err != nil {
		return nil, err
	}
	if err := pq.validateShape(coarse.Dimensions, coarse.Metric, population); err != nil {
		return nil, err
	}
	reserved, err := estimateCompactPQBuildReservedBytes(population, coarse, pq)
	if err != nil {
		return nil, err
	}
	if reserved > maximumFeasibilityBytes {
		return nil, errors.New("index build: compact IVF-PQ working memory ceiling exceeded")
	}
	for index, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if id == uuid.Nil || index > 0 && compareUUID(ids[index-1], id) >= 0 {
			return nil, fmt.Errorf("%w: compact IVF-PQ identities must be non-nil, unique and sorted", errInvalidEntry)
		}
		if err := validateVector(vectors[index], coarse); err != nil {
			return nil, err
		}
	}

	dimensions := int(coarse.Dimensions)
	navigationDimensions := dimensions + 1
	maximumNormSquared := 0.0
	for _, vector := range vectors {
		if norm := squaredNorm(vector); norm > maximumNormSquared {
			maximumNormSquared = norm
		}
	}
	centroids := make([]float32, int(coarse.Lists)*navigationDimensions)
	samples := compactTrainingSampleIndexes(coarse, ids)
	transformed := make([]float64, navigationDimensions)
	for list := 0; list < int(coarse.Lists); list++ {
		index := samples[list*len(samples)/int(coarse.Lists)]
		compactTransform(vectors[index], maximumNormSquared, transformed)
		writeCompactCentroid(centroids, navigationDimensions, list, transformed)
	}
	sums := make([]float64, len(centroids))
	counts := make([]uint64, int(coarse.Lists))
	residentEstimate, _ := estimatePQResidentBytes(population, coarse, pq)
	for iteration := 0; iteration < int(coarse.TrainingIterations); iteration++ {
		clear(sums)
		clear(counts)
		for ordinal, index := range samples {
			if ordinal%256 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			compactTransform(vectors[index], maximumNormSquared, transformed)
			list := nearestCompactCentroid(transformed, centroids, navigationDimensions, int(coarse.Lists))
			counts[list]++
			base := list * navigationDimensions
			for component, value := range transformed {
				sums[base+component] += value
			}
			if options.Progress != nil && (ordinal+1)%10_000 == 0 {
				options.Progress(buildProgress{Stage: "COMPACT_COARSE_TRAIN", Iteration: iteration + 1, Processed: ordinal + 1, ResidentBytes: residentEstimate})
			}
		}
		for list := 0; list < int(coarse.Lists); list++ {
			if counts[list] == 0 {
				index := samples[(iteration*int(coarse.Lists)+list)%len(samples)]
				compactTransform(vectors[index], maximumNormSquared, transformed)
				writeCompactCentroid(centroids, navigationDimensions, list, transformed)
				continue
			}
			base := list * navigationDimensions
			inverse := 1 / float64(counts[list])
			for component := range transformed {
				transformed[component] = sums[base+component] * inverse
			}
			writeCompactCentroid(centroids, navigationDimensions, list, transformed)
		}
		if options.Progress != nil {
			options.Progress(buildProgress{Stage: "COMPACT_COARSE_TRAIN", Iteration: iteration + 1, Processed: len(samples), ResidentBytes: residentEstimate})
		}
	}

	assignments := make([]uint16, population)
	listCounts := make([]uint32, int(coarse.Lists))
	for index, vector := range vectors {
		if index%256 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		compactTransform(vector, maximumNormSquared, transformed)
		list := nearestCompactCentroid(transformed, centroids, navigationDimensions, int(coarse.Lists))
		assignments[index] = uint16(list)
		listCounts[list]++
		if options.Progress != nil && ((index+1)%10_000 == 0 || index+1 == population) {
			options.Progress(buildProgress{Stage: "COMPACT_COARSE_ASSIGN", Processed: index + 1, ResidentBytes: residentEstimate})
		}
	}
	offsets := make([]uint32, int(coarse.Lists)+1)
	for list, count := range listCounts {
		offsets[list+1] = offsets[list] + count
	}
	positions := append([]uint32(nil), offsets[:len(offsets)-1]...)
	desiredSource := make([]uint32, population)
	for source, list := range assignments {
		destination := positions[list]
		desiredSource[destination] = uint32(source)
		positions[list]++
	}

	subquantizers := int(pq.Subquantizers)
	subvectorSize := dimensions / subquantizers
	trainingDestinations := deterministicTrainingEntries(population, int(pq.TrainingSamples))
	codebooks := make([]float32, subquantizers*pqCodewords*subvectorSize)
	for subquantizer := 0; subquantizer < subquantizers; subquantizer++ {
		if err := trainCompactPQSubquantizer(ctx, vectors, assignments, desiredSource, centroids, navigationDimensions, trainingDestinations, subquantizer, subvectorSize, pq, codebooks); err != nil {
			return nil, err
		}
		if options.Progress != nil {
			options.Progress(buildProgress{Stage: "COMPACT_PQ_TRAIN", Iteration: subquantizer + 1, Processed: subquantizer + 1, ResidentBytes: residentEstimate})
		}
	}

	packedIDs := make([]uuid.UUID, population)
	codes := make([]byte, population*subquantizers)
	for destination, rawSource := range desiredSource {
		if destination%256 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		source := int(rawSource)
		packedIDs[destination] = ids[source]
		for subquantizer := 0; subquantizer < subquantizers; subquantizer++ {
			codes[destination*subquantizers+subquantizer] = byte(nearestCompactPQCode(vectors[source], int(assignments[source]), centroids, navigationDimensions, subquantizer, subvectorSize, codebooks))
		}
		if options.Progress != nil && ((destination+1)%10_000 == 0 || destination+1 == population) {
			options.Progress(buildProgress{Stage: "COMPACT_PQ_ENCODE", Processed: destination + 1, ResidentBytes: residentEstimate})
		}
	}

	result := &pqGraph{
		configuration: pq, coarse: coarse, dimensions: dimensions, navigationDimensions: navigationDimensions, subvectorSize: subvectorSize,
		ids: packedIDs, offsets: offsets, centroids: centroids, codebooks: codebooks, codes: codes,
	}
	result.searchScratchPool.New = func() any {
		return newPQSearchScratch(result.navigationDimensions, int(result.coarse.Lists), len(result.ids), int(result.configuration.Subquantizers))
	}
	if err := validatePQGraph(result); err != nil {
		return nil, err
	}
	return result, nil
}

func estimateCompactPQBuildReservedBytes(population int, coarse configuration, pq pqConfiguration) (uint64, error) {
	if err := coarse.validate(population); err != nil {
		return 0, err
	}
	if err := pq.validateShape(coarse.Dimensions, coarse.Metric, population); err != nil {
		return 0, err
	}
	resident, err := estimatePQResidentBytes(population, coarse, pq)
	if err != nil {
		return 0, err
	}
	navigationDimensions := uint64(coarse.Dimensions + 1)
	construction := uint64(population)*14 + uint64(coarse.TrainingSamples)*4 + uint64(coarse.Lists)*navigationDimensions*8 + uint64(coarse.Lists)*8
	construction += pqCodewords*uint64(coarse.Dimensions/pq.Subquantizers)*8 + pqCodewords*4 + uint64(coarse.Dimensions/pq.Subquantizers)*4
	if resident > math.MaxUint64-construction-feasibilityWorkspaceBytes {
		return 0, errInvalidConfiguration
	}
	return resident + construction + feasibilityWorkspaceBytes, nil
}

func compactTrainingSampleIndexes(configuration configuration, ids []uuid.UUID) []int {
	order := make([]int, len(ids))
	for index := range order {
		order[index] = index
	}
	hasher := sha256.New()
	_, _ = hasher.Write([]byte("mycel/ivf/training-sample/v1"))
	var raw [8]byte
	binary.LittleEndian.PutUint32(raw[:4], configuration.Dimensions)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], configuration.Lists)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], configuration.TrainingSamples)
	_, _ = hasher.Write(raw[:4])
	_, _ = hasher.Write(ids[0][:])
	_, _ = hasher.Write(ids[len(ids)-1][:])
	state := binary.LittleEndian.Uint64(hasher.Sum(nil)[:8])
	for index := len(order) - 1; index > 0; index-- {
		state = splitmix64(state)
		other := int(state % uint64(index+1))
		order[index], order[other] = order[other], order[index]
	}
	return order[:int(configuration.TrainingSamples)]
}

func compactTransform(vector []float32, maximumNormSquared float64, destination []float64) {
	for index, value := range vector {
		destination[index] = float64(value)
	}
	delta := maximumNormSquared - squaredNorm(vector)
	if delta < 0 && delta > -1e-9*math.Max(1, maximumNormSquared) {
		delta = 0
	}
	destination[len(vector)] = math.Sqrt(math.Max(0, delta))
}

func writeCompactCentroid(centroids []float32, navigationDimensions, list int, value []float64) {
	base := list * navigationDimensions
	for component, item := range value {
		centroids[base+component] = float32(item)
	}
}

func nearestCompactCentroid(vector []float64, centroids []float32, navigationDimensions, lists int) int {
	best := 0
	bestScore := routingScore(indexmodel.MetricInnerProduct, vector, centroids[:navigationDimensions])
	for list := 1; list < lists; list++ {
		base := list * navigationDimensions
		score := routingScore(indexmodel.MetricInnerProduct, vector, centroids[base:base+navigationDimensions])
		if score > bestScore || score == bestScore && list < best {
			best, bestScore = list, score
		}
	}
	return best
}

func trainCompactPQSubquantizer(ctx context.Context, vectors [][]float32, assignments []uint16, desiredSource []uint32, centroids []float32, navigationDimensions int, trainingDestinations []int, subquantizer, subvectorSize int, configuration pqConfiguration, codebooks []float32) error {
	base := subquantizer * pqCodewords * subvectorSize
	for code := 0; code < pqCodewords; code++ {
		destination := trainingDestinations[(code*len(trainingDestinations)/pqCodewords+subquantizer*131)%len(trainingDestinations)]
		source := int(desiredSource[destination])
		copyCompactPQResidual(vectors[source], int(assignments[source]), centroids, navigationDimensions, subquantizer, subvectorSize, codebooks[base+code*subvectorSize:base+(code+1)*subvectorSize])
	}
	counts := make([]uint32, pqCodewords)
	sums := make([]float64, pqCodewords*subvectorSize)
	residual := make([]float32, subvectorSize)
	for iteration := 0; iteration < int(configuration.TrainingIterations); iteration++ {
		clear(counts)
		clear(sums)
		for sample, destination := range trainingDestinations {
			if sample%256 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			source := int(desiredSource[destination])
			copyCompactPQResidual(vectors[source], int(assignments[source]), centroids, navigationDimensions, subquantizer, subvectorSize, residual)
			code := nearestCodeword(residual, codebooks[base:base+pqCodewords*subvectorSize], subvectorSize)
			counts[code]++
			for component, value := range residual {
				sums[code*subvectorSize+component] += float64(value)
			}
		}
		for code := 0; code < pqCodewords; code++ {
			codeBase := base + code*subvectorSize
			if counts[code] == 0 {
				destination := trainingDestinations[(code*104729+iteration*8191+subquantizer*131)%len(trainingDestinations)]
				source := int(desiredSource[destination])
				copyCompactPQResidual(vectors[source], int(assignments[source]), centroids, navigationDimensions, subquantizer, subvectorSize, codebooks[codeBase:codeBase+subvectorSize])
				continue
			}
			inverse := 1 / float64(counts[code])
			for component := 0; component < subvectorSize; component++ {
				codebooks[codeBase+component] = float32(sums[code*subvectorSize+component] * inverse)
			}
		}
	}
	return nil
}

func copyCompactPQResidual(vector []float32, list int, centroids []float32, navigationDimensions, subquantizer, subvectorSize int, destination []float32) {
	vectorBase := subquantizer * subvectorSize
	centroidBase := list*navigationDimensions + vectorBase
	for component := 0; component < subvectorSize; component++ {
		destination[component] = vector[vectorBase+component] - centroids[centroidBase+component]
	}
}

func nearestCompactPQCode(vector []float32, list int, centroids []float32, navigationDimensions, subquantizer, subvectorSize int, codebooks []float32) int {
	vectorBase := subquantizer * subvectorSize
	centroidBase := list*navigationDimensions + vectorBase
	codebookBase := subquantizer * pqCodewords * subvectorSize
	bestCode := 0
	bestDistance := math.Inf(1)
	for code := 0; code < pqCodewords; code++ {
		distance := 0.0
		base := codebookBase + code*subvectorSize
		for component := 0; component < subvectorSize; component++ {
			residual := float64(vector[vectorBase+component] - centroids[centroidBase+component])
			delta := residual - float64(codebooks[base+component])
			distance += delta * delta
		}
		if distance < bestDistance {
			bestDistance = distance
			bestCode = code
		}
	}
	return bestCode
}
