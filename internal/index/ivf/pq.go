package ivf

import (
	"container/heap"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

type pqRoutingMode string

const (
	pqRoutingMIPSAugmented pqRoutingMode = "MIPS_AUGMENTED_L2"
	pqRoutingSphericalIP   pqRoutingMode = "SPHERICAL_INNER_PRODUCT"

	pqCodewords             = 256
	pqMinimumSubquantizers  = 8
	pqMaximumSubquantizers  = 256
	pqMaximumTrainingSample = 65_536
)

type pqConfiguration struct {
	Subquantizers      uint32
	TrainingSamples    uint32
	TrainingIterations uint32
}

func defaultPQConfiguration(dimensions uint32) pqConfiguration {
	subquantizers := uint32(96)
	if dimensions%subquantizers != 0 {
		subquantizers = dimensions
		if subquantizers > pqMaximumSubquantizers {
			subquantizers = pqMaximumSubquantizers
			for subquantizers > pqMinimumSubquantizers && dimensions%subquantizers != 0 {
				subquantizers--
			}
		}
	}
	return pqConfiguration{Subquantizers: subquantizers, TrainingSamples: 4096, TrainingIterations: 4}
}

func (configuration pqConfiguration) validate(source *graph) error {
	if source == nil {
		return errors.New("index build: IVF-PQ source is required")
	}
	return configuration.validateShape(source.configuration.Dimensions, source.configuration.Metric, len(source.ids))
}

func (configuration pqConfiguration) validateShape(dimensions uint32, metric indexmodel.Metric, population int) error {
	if metric != indexmodel.MetricInnerProduct {
		return errors.New("index build: IVF-PQ qualification currently requires INNER_PRODUCT")
	}
	if configuration.Subquantizers < pqMinimumSubquantizers || configuration.Subquantizers > pqMaximumSubquantizers {
		return fmt.Errorf("index build: IVF-PQ subquantizers must be between %d and %d", pqMinimumSubquantizers, pqMaximumSubquantizers)
	}
	if dimensions%configuration.Subquantizers != 0 {
		return errors.New("index build: IVF-PQ dimensions must be divisible by subquantizers")
	}
	if configuration.TrainingSamples < pqCodewords || configuration.TrainingSamples > pqMaximumTrainingSample {
		return fmt.Errorf("index build: IVF-PQ training samples must be between %d and %d", pqCodewords, pqMaximumTrainingSample)
	}
	if int(configuration.TrainingSamples) > population {
		return errors.New("index build: IVF-PQ training samples exceed population")
	}
	if configuration.TrainingIterations == 0 || configuration.TrainingIterations > maximumTrainingIterations {
		return fmt.Errorf("index build: IVF-PQ training iterations must be between 1 and %d", maximumTrainingIterations)
	}
	return nil
}

type pqBuildOptions struct {
	Progress func(buildProgress)
}

type pqGraph struct {
	configuration        pqConfiguration
	coarse               configuration
	routingMode          pqRoutingMode
	dimensions           int
	navigationDimensions int
	subvectorSize        int
	ids                  []uuid.UUID
	offsets              []uint32
	centroids            []float32
	codebooks            []float32
	codes                []byte
	searchScratchPool    sync.Pool
}

func buildPQ(ctx context.Context, source *graph, configuration pqConfiguration, options pqBuildOptions) (*pqGraph, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := configuration.validate(source); err != nil {
		return nil, err
	}
	reserved, err := estimatePQBuildReservedBytes(source, configuration)
	if err != nil {
		return nil, err
	}
	if reserved > maximumFeasibilityBytes {
		return nil, errors.New("index build: IVF-PQ working memory ceiling exceeded")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	population := len(source.ids)
	dimensions := int(source.configuration.Dimensions)
	subquantizers := int(configuration.Subquantizers)
	subvectorSize := dimensions / subquantizers
	listByEntry := make([]uint32, population)
	for list := 0; list < int(source.configuration.Lists); list++ {
		for entry := source.offsets[list]; entry < source.offsets[list+1]; entry++ {
			listByEntry[entry] = uint32(list)
		}
	}
	trainingEntries := deterministicTrainingEntries(population, int(configuration.TrainingSamples))
	codebooks := make([]float32, subquantizers*pqCodewords*subvectorSize)

	for subquantizer := 0; subquantizer < subquantizers; subquantizer++ {
		if err := trainPQSubquantizer(ctx, source, listByEntry, trainingEntries, subquantizer, subvectorSize, configuration, codebooks); err != nil {
			return nil, err
		}
		if options.Progress != nil {
			options.Progress(buildProgress{Stage: "PQ_TRAIN", Iteration: subquantizer + 1, Processed: subquantizer + 1, ResidentBytes: uint64(len(codebooks)) * 4})
		}
	}

	codes := make([]byte, population*subquantizers)
	for entry := 0; entry < population; entry++ {
		if entry%256 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		for subquantizer := 0; subquantizer < subquantizers; subquantizer++ {
			codes[entry*subquantizers+subquantizer] = byte(nearestPQCode(source, listByEntry, entry, subquantizer, subvectorSize, codebooks))
		}
		if options.Progress != nil && ((entry+1)%10_000 == 0 || entry+1 == population) {
			options.Progress(buildProgress{Stage: "PQ_ENCODE", Processed: entry + 1, ResidentBytes: uint64(len(codebooks))*4 + uint64(len(codes))})
		}
	}

	centroids := append([]float32(nil), source.centroids...)
	result := &pqGraph{
		configuration:        configuration,
		coarse:               source.configuration,
		routingMode:          pqRoutingMIPSAugmented,
		dimensions:           dimensions,
		navigationDimensions: source.navigationDimensions,
		subvectorSize:        subvectorSize,
		ids:                  append([]uuid.UUID(nil), source.ids...),
		offsets:              append([]uint32(nil), source.offsets...),
		centroids:            centroids,
		codebooks:            codebooks,
		codes:                codes,
	}
	result.searchScratchPool.New = func() any {
		return newPQSearchScratch(result.navigationDimensions, int(result.coarse.Lists), len(result.ids), int(result.configuration.Subquantizers))
	}
	if result.estimatedResidentBytes()+feasibilityWorkspaceBytes > maximumFeasibilityBytes {
		return nil, errors.New("index build: IVF-PQ working memory ceiling exceeded")
	}
	return result, nil
}

func deterministicTrainingEntries(population, samples int) []int {
	entries := make([]int, samples)
	for sample := 0; sample < samples; sample++ {
		entries[sample] = sample * population / samples
	}
	return entries
}

func trainPQSubquantizer(ctx context.Context, source *graph, listByEntry []uint32, trainingEntries []int, subquantizer, subvectorSize int, configuration pqConfiguration, codebooks []float32) error {
	base := subquantizer * pqCodewords * subvectorSize
	for code := 0; code < pqCodewords; code++ {
		entry := trainingEntries[(code*len(trainingEntries)/pqCodewords+subquantizer*131)%len(trainingEntries)]
		copyPQResidual(source, listByEntry, entry, subquantizer, subvectorSize, codebooks[base+code*subvectorSize:base+(code+1)*subvectorSize])
	}
	counts := make([]uint32, pqCodewords)
	sums := make([]float64, pqCodewords*subvectorSize)
	residual := make([]float32, subvectorSize)
	for iteration := 0; iteration < int(configuration.TrainingIterations); iteration++ {
		clear(counts)
		clear(sums)
		for sample, entry := range trainingEntries {
			if sample%256 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			copyPQResidual(source, listByEntry, entry, subquantizer, subvectorSize, residual)
			code := nearestCodeword(residual, codebooks[base:base+pqCodewords*subvectorSize], subvectorSize)
			counts[code]++
			sumBase := code * subvectorSize
			for component, value := range residual {
				sums[sumBase+component] += float64(value)
			}
		}
		for code := 0; code < pqCodewords; code++ {
			codeBase := base + code*subvectorSize
			if counts[code] == 0 {
				entry := trainingEntries[(code*104729+iteration*8191+subquantizer*131)%len(trainingEntries)]
				copyPQResidual(source, listByEntry, entry, subquantizer, subvectorSize, codebooks[codeBase:codeBase+subvectorSize])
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

func copyPQResidual(source *graph, listByEntry []uint32, entry, subquantizer, subvectorSize int, destination []float32) {
	list := int(listByEntry[entry])
	vectorBase := entry*int(source.configuration.Dimensions) + subquantizer*subvectorSize
	centroidBase := list*source.navigationDimensions + subquantizer*subvectorSize
	for component := 0; component < subvectorSize; component++ {
		destination[component] = source.vectors[vectorBase+component] - source.centroids[centroidBase+component]
	}
}

func nearestPQCode(source *graph, listByEntry []uint32, entry, subquantizer, subvectorSize int, codebooks []float32) int {
	list := int(listByEntry[entry])
	vectorBase := entry*int(source.configuration.Dimensions) + subquantizer*subvectorSize
	centroidBase := list*source.navigationDimensions + subquantizer*subvectorSize
	codebookBase := subquantizer * pqCodewords * subvectorSize
	bestCode := 0
	bestDistance := math.Inf(1)
	for code := 0; code < pqCodewords; code++ {
		distance := 0.0
		base := codebookBase + code*subvectorSize
		for component := 0; component < subvectorSize; component++ {
			residual := float64(source.vectors[vectorBase+component] - source.centroids[centroidBase+component])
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

func nearestCodeword(value, codebooks []float32, subvectorSize int) int {
	bestCode := 0
	bestDistance := math.Inf(1)
	for code := 0; code < pqCodewords; code++ {
		distance := 0.0
		base := code * subvectorSize
		for component := 0; component < subvectorSize; component++ {
			delta := float64(value[component]) - float64(codebooks[base+component])
			distance += delta * delta
		}
		if distance < bestDistance {
			bestDistance = distance
			bestCode = code
		}
	}
	return bestCode
}

type pqSearchOptions struct {
	Limit             int
	CandidateLimit    int
	NProbe            int
	MaximumCandidates uint64
	Authorize         func(string) bool
	Eligible          func(string) bool
	EligibleIndex     func(uint32) bool
}

func (options pqSearchOptions) validate(lists int) error {
	if options.Limit <= 0 || options.CandidateLimit < options.Limit || options.CandidateLimit > 4096 {
		return fmt.Errorf("%w: candidate limit must be between result limit and 4096", errInvalidConfiguration)
	}
	if options.NProbe <= 0 || options.NProbe > lists {
		return fmt.Errorf("%w: nprobe must be between 1 and lists", errInvalidConfiguration)
	}
	return nil
}

type pqSearchScratch struct {
	transformed []float64
	routes      []routeScore
	results     minHeap
	ordered     []scoredItem
	tables      []float64
}

func newPQSearchScratch(navigationDimensions, lists, candidates, subquantizers int) *pqSearchScratch {
	return &pqSearchScratch{transformed: make([]float64, navigationDimensions), routes: make([]routeScore, 0, lists), results: make(minHeap, 0, candidates), ordered: make([]scoredItem, 0, candidates), tables: make([]float64, subquantizers*pqCodewords)}
}

func (scratch *pqSearchScratch) reset() {
	scratch.routes = scratch.routes[:0]
	scratch.results = scratch.results[:0]
	scratch.ordered = scratch.ordered[:0]
	clear(scratch.transformed)
	clear(scratch.tables)
	heap.Init(&scratch.results)
}

func (graph *pqGraph) search(query []float32, options pqSearchOptions) (searchResult, error) {
	return graph.searchContext(context.Background(), query, options)
}

func (graph *pqGraph) searchContext(ctx context.Context, query []float32, options pqSearchOptions) (searchResult, error) {
	if graph == nil {
		return searchResult{}, errors.New("index search: IVF-PQ graph is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if len(query) != graph.dimensions {
		return searchResult{}, errors.New("index search: IVF-PQ query dimensions do not match graph")
	}
	if err := options.validate(int(graph.coarse.Lists)); err != nil {
		return searchResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return searchResult{}, err
	}
	if options.MaximumCandidates == 0 {
		options.MaximumCandidates = 500_000
	}
	scratch := graph.searchScratchPool.Get().(*pqSearchScratch)
	scratch.reset()
	defer graph.searchScratchPool.Put(scratch)

	for index, component := range query {
		scratch.transformed[index] = float64(component)
	}
	for list := 0; list < int(graph.coarse.Lists); list++ {
		centroid := graph.centroids[list*graph.navigationDimensions : (list+1)*graph.navigationDimensions]
		score := 0.0
		switch graph.routingMode {
		case pqRoutingMIPSAugmented:
			score = routingScore(graph.coarse.Metric, scratch.transformed, centroid)
		case pqRoutingSphericalIP:
			score = sphericalRoutingScore(query, centroid)
		default:
			return searchResult{}, errors.New("index search: unsupported IVF-PQ routing mode")
		}
		scratch.routes = append(scratch.routes, routeScore{list: uint32(list), score: score})
	}
	sort.Slice(scratch.routes, func(left, right int) bool {
		return scratch.routes[left].score > scratch.routes[right].score || scratch.routes[left].score == scratch.routes[right].score && scratch.routes[left].list < scratch.routes[right].list
	})
	graph.populatePQTables(query, scratch.tables)
	budget := searchBudget{maximum: options.MaximumCandidates}
	truncated := false
	for selected := 0; selected < options.NProbe; selected++ {
		list := int(scratch.routes[selected].list)
		centroid := graph.centroids[list*graph.navigationDimensions : list*graph.navigationDimensions+graph.dimensions]
		coarseScore := dot(query, centroid)
		start := int(graph.offsets[list])
		end := int(graph.offsets[list+1])
		for entry := start; entry < end; entry++ {
			if entry%256 == 0 {
				if err := ctx.Err(); err != nil {
					return searchResult{}, err
				}
			}
			id := graph.ids[entry]
			if options.Authorize != nil && !options.Authorize(id.String()) {
				continue
			}
			if err := budget.charge(); errors.Is(err, errCandidateLimit) {
				truncated = true
				break
			} else if err != nil {
				return searchResult{}, err
			}
			if options.EligibleIndex != nil && !options.EligibleIndex(uint32(entry)) {
				continue
			}
			score := coarseScore
			codeBase := entry * int(graph.configuration.Subquantizers)
			for subquantizer := 0; subquantizer < int(graph.configuration.Subquantizers); subquantizer++ {
				score += scratch.tables[subquantizer*pqCodewords+int(graph.codes[codeBase+subquantizer])]
			}
			item := scoredItem{index: uint32(entry), score: score, id: id}
			if scratch.results.Len() < options.CandidateLimit || betterItem(item, scratch.results[0]) {
				heap.Push(&scratch.results, item)
				if scratch.results.Len() > options.CandidateLimit {
					heap.Pop(&scratch.results)
				}
			}
		}
		if truncated {
			break
		}
	}
	scratch.ordered = append(scratch.ordered, scratch.results...)
	sort.Slice(scratch.ordered, func(left, right int) bool { return betterItem(scratch.ordered[left], scratch.ordered[right]) })
	candidates := make([]candidate, 0, min(options.Limit, len(scratch.ordered)))
	for _, item := range scratch.ordered {
		id := item.id.String()
		if options.EligibleIndex == nil && options.Eligible != nil && !options.Eligible(id) {
			continue
		}
		candidates = append(candidates, candidate{ID: id, Score: item.score})
		if len(candidates) == options.Limit {
			break
		}
	}
	return searchResult{Candidates: candidates, Examined: budget.examined, UniqueNodes: budget.examined, Truncated: truncated}, nil
}

func sphericalRoutingScore(query, centroid []float32) float64 {
	dotProduct := 0.0
	centroidNorm := 0.0
	for index, component := range query {
		centroidComponent := float64(centroid[index])
		dotProduct = math.FMA(float64(component), centroidComponent, dotProduct)
		centroidNorm = math.FMA(centroidComponent, centroidComponent, centroidNorm)
	}
	if centroidNorm == 0 {
		return math.Inf(-1)
	}
	return dotProduct / math.Sqrt(centroidNorm)
}

func (graph *pqGraph) populatePQTables(query []float32, destination []float64) {
	for subquantizer := 0; subquantizer < int(graph.configuration.Subquantizers); subquantizer++ {
		queryBase := subquantizer * graph.subvectorSize
		codebookBase := subquantizer * pqCodewords * graph.subvectorSize
		for code := 0; code < pqCodewords; code++ {
			score := 0.0
			base := codebookBase + code*graph.subvectorSize
			for component := 0; component < graph.subvectorSize; component++ {
				score = math.FMA(float64(query[queryBase+component]), float64(graph.codebooks[base+component]), score)
			}
			destination[subquantizer*pqCodewords+code] = score
		}
	}
}

func (graph *pqGraph) estimatedResidentBytes() uint64 {
	if graph == nil {
		return 0
	}
	return uint64(len(graph.ids))*16 + uint64(len(graph.offsets))*4 + uint64(len(graph.centroids))*4 + uint64(len(graph.codebooks))*4 + uint64(len(graph.codes))
}

func estimatePQResidentBytes(population int, coarse configuration, configuration pqConfiguration) (uint64, error) {
	return estimatePQResidentBytesForRouting(population, coarse, configuration, pqRoutingMIPSAugmented)
}

func estimatePQResidentBytesForRouting(population int, coarse configuration, configuration pqConfiguration, routingMode pqRoutingMode) (uint64, error) {
	if population <= 0 {
		return 0, errors.New("index build: IVF-PQ population must be positive")
	}
	if coarse.Dimensions == 0 || coarse.Lists == 0 || configuration.Subquantizers == 0 || coarse.Dimensions%configuration.Subquantizers != 0 {
		return 0, errors.New("index build: IVF-PQ configuration is invalid")
	}
	result := uint64(population)*16 + uint64(coarse.Lists+1)*4
	navigationDimensions := uint64(coarse.Dimensions)
	if routingMode == pqRoutingMIPSAugmented {
		navigationDimensions++
	} else if routingMode != pqRoutingSphericalIP {
		return 0, errors.New("index build: IVF-PQ routing mode is invalid")
	}
	result += uint64(coarse.Lists) * navigationDimensions * 4
	result += uint64(configuration.Subquantizers) * pqCodewords * uint64(coarse.Dimensions/configuration.Subquantizers) * 4
	result += uint64(population) * uint64(configuration.Subquantizers)
	return result, nil
}

func estimatePQBuildReservedBytes(source *graph, configuration pqConfiguration) (uint64, error) {
	if err := configuration.validate(source); err != nil {
		return 0, err
	}
	resident, err := estimatePQResidentBytes(len(source.ids), source.configuration, configuration)
	if err != nil {
		return 0, err
	}
	subvectorSize := uint64(source.configuration.Dimensions / configuration.Subquantizers)
	training := pqCodewords*4 + pqCodewords*subvectorSize*8 + subvectorSize*4
	listAssignments := uint64(len(source.ids)) * 4
	return source.estimatedResidentBytes() + resident + training + listAssignments + feasibilityWorkspaceBytes, nil
}

func (graph *pqGraph) digest() string {
	hasher := sha256.New()
	var raw [8]byte
	binary.LittleEndian.PutUint32(raw[:4], graph.coarse.Dimensions)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.coarse.Lists)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.Subquantizers)
	_, _ = hasher.Write(raw[:4])
	_, _ = hasher.Write([]byte(graph.routingMode))
	for _, offset := range graph.offsets {
		binary.LittleEndian.PutUint32(raw[:4], offset)
		_, _ = hasher.Write(raw[:4])
	}
	for _, id := range graph.ids {
		_, _ = hasher.Write(id[:])
	}
	for _, value := range graph.centroids {
		binary.LittleEndian.PutUint32(raw[:4], math.Float32bits(value))
		_, _ = hasher.Write(raw[:4])
	}
	for _, value := range graph.codebooks {
		binary.LittleEndian.PutUint32(raw[:4], math.Float32bits(value))
		_, _ = hasher.Write(raw[:4])
	}
	_, _ = hasher.Write(graph.codes)
	return fmt.Sprintf("%x", hasher.Sum(nil))
}
