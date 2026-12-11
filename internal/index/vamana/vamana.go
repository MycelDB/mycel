// Package vamana contains Phase 6H.8B qualification-only Vamana construction
// and search. It is intentionally disconnected from serving storage, read
// views, retrieval policy, and daemon composition.
package vamana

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

const (
	minimumDegree                   = 4
	maximumDegree                   = 128
	maximumConstructionListSize     = 4096
	maximumDimensions               = 8192
	maximumEntries                  = 1_000_000
	maximumFeasibilityBytes         = uint64(512 << 20)
	feasibilityWorkspaceBytes       = uint64(32 << 20)
	maximumReverseCandidatesPerNode = 512
)

var (
	errInvalidConfiguration = errors.New("vamana: invalid configuration")
	errInvalidEntry         = errors.New("vamana: invalid entry")
	errCandidateLimit       = errors.New("vamana: candidate limit exceeded")
)

type configuration struct {
	Dimensions           uint32
	Metric               indexmodel.Metric
	Degree               uint32
	ConstructionListSize uint32
	Alpha                float64
	Passes               uint32
}

func defaultConfiguration(dimensions uint32, metric indexmodel.Metric) configuration {
	return configuration{
		Dimensions: dimensions, Metric: metric, Degree: 32,
		ConstructionListSize: 100, Alpha: 1.2, Passes: 2,
	}
}

func (value configuration) validate() error {
	if value.Dimensions == 0 || value.Dimensions > maximumDimensions {
		return fmt.Errorf("%w: dimensions must be between 1 and %d", errInvalidConfiguration, maximumDimensions)
	}
	switch value.Metric {
	case indexmodel.MetricInnerProduct, indexmodel.MetricCosine, indexmodel.MetricSquaredL2:
	default:
		return fmt.Errorf("%w: unsupported metric %q", errInvalidConfiguration, value.Metric)
	}
	if value.Degree < minimumDegree || value.Degree > maximumDegree {
		return fmt.Errorf("%w: degree must be between %d and %d", errInvalidConfiguration, minimumDegree, maximumDegree)
	}
	if value.ConstructionListSize < value.Degree || value.ConstructionListSize > maximumConstructionListSize {
		return fmt.Errorf("%w: construction list size must be between degree and %d", errInvalidConfiguration, maximumConstructionListSize)
	}
	if math.IsNaN(value.Alpha) || math.IsInf(value.Alpha, 0) || value.Alpha < 1 || value.Alpha > 2 {
		return fmt.Errorf("%w: alpha must be between 1 and 2", errInvalidConfiguration)
	}
	if value.Passes == 0 || value.Passes > 2 {
		return fmt.Errorf("%w: passes must be 1 or 2", errInvalidConfiguration)
	}
	return nil
}

type buildProgress struct {
	Pass             int
	ProcessedEntries int
	ResidentBytes    uint64
}

type buildOptions struct {
	ExpectedEntries int
	Progress        func(buildProgress)
}

type builder struct {
	configuration configuration
	expected      int
	progress      func(buildProgress)
	ids           []uuid.UUID
	vectors       []float32
	lastID        uuid.UUID
	hasLast       bool
	finished      bool
	failed        error
}

type graph struct {
	configuration configuration
	ids           []uuid.UUID
	vectors       []float32
	norms         []float64
	adjacency     []uint32
	degrees       []uint16
	mandatory     []uint32
	entryPoint    uint32
	searchPool    sync.Pool
}

type candidate struct {
	ID    string
	Score float64
}

type searchOptions struct {
	Limit             int
	Effort            int
	MaximumCandidates uint64
	Authorize         func(string) bool
	Eligible          func(string) bool
}

type searchResult struct {
	Candidates  []candidate
	Examined    uint64
	UniqueNodes uint64
	Truncated   bool
}

func newBuilder(configuration configuration, options buildOptions) (*builder, error) {
	if err := configuration.validate(); err != nil {
		return nil, err
	}
	if options.ExpectedEntries <= 0 || options.ExpectedEntries > maximumEntries {
		return nil, fmt.Errorf("%w: expected entries must be between 1 and %d", errInvalidConfiguration, maximumEntries)
	}
	reserved, err := estimateReservedBytes(options.ExpectedEntries, configuration)
	if err != nil {
		return nil, err
	}
	if reserved > maximumFeasibilityBytes-feasibilityWorkspaceBytes {
		return nil, fmt.Errorf("%w: reservation %d plus workspace exceeds %d bytes", errInvalidConfiguration, reserved, maximumFeasibilityBytes)
	}
	return &builder{
		configuration: configuration,
		expected:      options.ExpectedEntries,
		progress:      options.Progress,
		ids:           make([]uuid.UUID, 0, options.ExpectedEntries),
		vectors:       make([]float32, 0, options.ExpectedEntries*int(configuration.Dimensions)),
	}, nil
}

func estimateReservedBytes(entries int, configuration configuration) (uint64, error) {
	if entries <= 0 {
		return 0, nil
	}
	if err := configuration.validate(); err != nil {
		return 0, err
	}
	count := uint64(entries)
	dimensions := uint64(configuration.Dimensions)
	degree := uint64(configuration.Degree)
	vectorValues, ok := multiply(count, dimensions)
	if !ok || vectorValues > ^uint64(0)/4 {
		return 0, fmt.Errorf("%w: vector reservation overflows", errInvalidConfiguration)
	}
	adjacencyValues, ok := multiply(count, degree)
	if !ok || adjacencyValues > ^uint64(0)/4 {
		return 0, fmt.Errorf("%w: adjacency reservation overflows", errInvalidConfiguration)
	}
	// UUIDs, Float32 vectors, Float64 norms, UInt32 adjacency, UInt16 degrees,
	// UInt32 mandatory successors, construction order, visited epochs, and a
	// complete bounded reverse-edge staging set.
	fixed := count*16 + vectorValues*4 + count*8 + adjacencyValues*4 + count*2 + count*4 + count*4 + count*4
	reverse := adjacencyValues * 4
	if fixed > ^uint64(0)-reverse {
		return 0, fmt.Errorf("%w: total reservation overflows", errInvalidConfiguration)
	}
	return fixed + reverse, nil
}

func multiply(left, right uint64) (uint64, bool) {
	if left == 0 || right == 0 {
		return 0, true
	}
	if left > ^uint64(0)/right {
		return 0, false
	}
	return left * right, true
}

func (value *builder) add(ctx context.Context, rawID string, vector []float32) error {
	if value == nil {
		return errors.New("vamana: builder is nil")
	}
	if value.finished {
		return errors.New("vamana: builder is finished")
	}
	if value.failed != nil {
		return fmt.Errorf("vamana: builder previously failed: %w", value.failed)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	id, err := uuid.Parse(rawID)
	if err != nil || id == uuid.Nil {
		return fmt.Errorf("%w: identity must be a non-nil UUID", errInvalidEntry)
	}
	if value.hasLast && compareUUID(id, value.lastID) <= 0 {
		return fmt.Errorf("%w: identities must be unique and strictly increasing", errInvalidEntry)
	}
	if len(value.ids) >= value.expected {
		return fmt.Errorf("%w: graph exceeds admitted population %d", errInvalidEntry, value.expected)
	}
	if err := validateVector(vector, value.configuration); err != nil {
		return err
	}
	value.ids = append(value.ids, id)
	value.vectors = append(value.vectors, vector...)
	value.lastID = id
	value.hasLast = true
	return nil
}

func (value *builder) finish(ctx context.Context) (*graph, error) {
	if value == nil {
		return nil, errors.New("vamana: builder is nil")
	}
	if value.finished {
		return nil, errors.New("vamana: builder is finished")
	}
	value.finished = true
	if value.failed != nil {
		return nil, value.failed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(value.ids) != value.expected {
		return nil, fmt.Errorf("%w: graph contains %d entries, want %d", errInvalidEntry, len(value.ids), value.expected)
	}
	result := &graph{
		configuration: value.configuration,
		ids:           value.ids,
		vectors:       value.vectors,
		norms:         make([]float64, value.expected),
		adjacency:     make([]uint32, value.expected*int(value.configuration.Degree)),
		degrees:       make([]uint16, value.expected),
		mandatory:     make([]uint32, value.expected),
	}
	result.searchPool.New = func() any {
		return newTraversalScratch(len(result.ids), maximumConstructionListSize*2)
	}
	if err := result.build(ctx, value.progress); err != nil {
		value.failed = err
		return nil, err
	}
	if err := result.validate(); err != nil {
		value.failed = err
		return nil, err
	}
	return result, nil
}

func validateVector(vector []float32, configuration configuration) error {
	if len(vector) != int(configuration.Dimensions) {
		return fmt.Errorf("%w: vector dimensions are %d, want %d", errInvalidEntry, len(vector), configuration.Dimensions)
	}
	var norm float64
	for index, component := range vector {
		if math.IsNaN(float64(component)) || math.IsInf(float64(component), 0) {
			return fmt.Errorf("%w: vector component %d is not finite", errInvalidEntry, index)
		}
		norm = math.FMA(float64(component), float64(component), norm)
	}
	if configuration.Metric == indexmodel.MetricCosine && norm == 0 {
		return fmt.Errorf("%w: cosine vector has zero norm", errInvalidEntry)
	}
	return nil
}

func (value *graph) build(ctx context.Context, progress func(buildProgress)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for index := range value.ids {
		value.norms[index] = vectorNorm(value.vector(uint32(index)))
	}
	value.entryPoint = value.medoid()
	order := value.constructionOrder()
	for position, index := range order {
		value.mandatory[index] = order[(position+1)%len(order)]
	}
	value.initialize(order)

	searchScratch := newTraversalScratch(len(value.ids), int(value.configuration.ConstructionListSize)*2)
	pruneScratch := newPruneScratch(len(value.ids), int(value.configuration.ConstructionListSize)+int(value.configuration.Degree)*2)
	for pass := 0; pass < int(value.configuration.Passes); pass++ {
		alpha := value.configuration.Alpha
		if value.configuration.Passes > 1 && pass == 0 {
			alpha = 1
		}
		for ordinal, index := range order {
			if err := ctx.Err(); err != nil {
				return err
			}
			pool, _, err := value.traverse(ctx, value.vector(index), int(value.configuration.ConstructionListSize), nil, nil, searchScratch)
			if err != nil {
				return err
			}
			indexes := pruneScratch.indexes[:0]
			for _, item := range pool {
				indexes = append(indexes, item.index)
			}
			indexes = append(indexes, value.neighbors(index)...)
			selected := value.robustPrune(index, indexes, alpha, pruneScratch)
			value.setNeighbors(index, selected)
			if progress != nil && ((ordinal+1)%10_000 == 0 || ordinal+1 == len(order)) {
				progress(buildProgress{Pass: pass + 1, ProcessedEntries: ordinal + 1, ResidentBytes: value.estimatedResidentBytes()})
			}
		}
		if err := value.addReverseEdges(ctx, alpha, pruneScratch); err != nil {
			return err
		}
	}
	return nil
}

func (value *graph) initialize(order []uint32) {
	count := len(value.ids)
	degree := int(value.configuration.Degree)
	for _, index := range order {
		neighbors := make([]uint32, 0, min(degree, count-1))
		neighbors = append(neighbors, value.mandatory[index])
		state := splitmix64(uint64(index) ^ uint64(count)<<32 ^ uint64(degree))
		for len(neighbors) < degree && len(neighbors) < count-1 {
			state = splitmix64(state)
			candidate := uint32(state % uint64(count))
			if candidate == index || containsIndex(neighbors, candidate) {
				continue
			}
			neighbors = append(neighbors, candidate)
		}
		value.setNeighbors(index, neighbors)
	}
}

func (value *graph) addReverseEdges(ctx context.Context, alpha float64, scratch *pruneScratch) error {
	incoming := make([][]uint32, len(value.ids))
	for source := range value.ids {
		for _, target := range value.neighbors(uint32(source)) {
			incoming[target] = append(incoming[target], uint32(source))
		}
	}
	limit := int(value.configuration.Degree) * 4
	if limit > maximumReverseCandidatesPerNode {
		limit = maximumReverseCandidatesPerNode
	}
	for target := range value.ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		candidates := incoming[target]
		if len(candidates) > limit {
			candidates = value.bestIndexes(uint32(target), candidates, limit, scratch)
		}
		indexes := scratch.indexes[:0]
		indexes = append(indexes, value.neighbors(uint32(target))...)
		indexes = append(indexes, candidates...)
		selected := value.robustPrune(uint32(target), indexes, alpha, scratch)
		value.setNeighbors(uint32(target), selected)
	}
	return nil
}

func (value *graph) bestIndexes(node uint32, indexes []uint32, limit int, scratch *pruneScratch) []uint32 {
	items := scratch.candidates[:0]
	for _, index := range indexes {
		if index == node {
			continue
		}
		items = append(items, scoredNode{index: index, score: value.nodeScore(node, index)})
	}
	sortScored(items)
	if len(items) > limit {
		items = items[:limit]
	}
	out := scratch.best[:0]
	for _, item := range items {
		out = append(out, item.index)
	}
	scratch.candidates = items[:0]
	scratch.best = out
	return out
}

func (value *graph) robustPrune(node uint32, indexes []uint32, alpha float64, scratch *pruneScratch) []uint32 {
	scratch.nextEpoch()
	items := scratch.candidates[:0]
	for _, index := range indexes {
		if index == node || int(index) >= len(value.ids) || scratch.marked(index) {
			continue
		}
		scratch.mark(index)
		items = append(items, scoredNode{index: index, score: value.nodeScore(node, index)})
	}
	mandatory := value.mandatory[node]
	if mandatory != node && !scratch.marked(mandatory) {
		scratch.mark(mandatory)
		items = append(items, scoredNode{index: mandatory, score: value.nodeScore(node, mandatory)})
	}
	sortScored(items)
	workingStorage := append(scratch.working[:0], items...)
	working := workingStorage
	selected := scratch.selected[:0]
	degree := int(value.configuration.Degree)
	for len(working) != 0 && len(selected) < degree {
		chosen := working[0]
		working = working[1:]
		selected = append(selected, chosen.index)
		write := 0
		for _, candidate := range working {
			if candidate.index == mandatory {
				working[write] = candidate
				write++
				continue
			}
			candidateToNode := value.diversificationDistance(node, candidate.index)
			chosenToCandidate := value.diversificationDistance(chosen.index, candidate.index)
			if alpha*chosenToCandidate <= candidateToNode {
				continue
			}
			working[write] = candidate
			write++
		}
		working = working[:write]
	}
	if mandatory != node && !containsIndex(selected, mandatory) {
		if len(selected) < degree {
			selected = append(selected, mandatory)
		} else if len(selected) != 0 {
			selected[len(selected)-1] = mandatory
		}
	}
	sort.Slice(selected, func(left, right int) bool { return selected[left] < selected[right] })
	scratch.candidates = items[:0]
	scratch.working = workingStorage[:0]
	scratch.selected = selected
	return selected
}

func (value *graph) constructionOrder() []uint32 {
	order := make([]uint32, len(value.ids))
	for index := range order {
		order[index] = uint32(index)
	}
	hasher := sha256.New()
	_, _ = hasher.Write([]byte("mycel/vamana/construction-order/v1"))
	var raw [8]byte
	binary.LittleEndian.PutUint32(raw[:4], value.configuration.Dimensions)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], value.configuration.Degree)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], value.configuration.ConstructionListSize)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint64(raw[:], math.Float64bits(value.configuration.Alpha))
	_, _ = hasher.Write(raw[:])
	_, _ = hasher.Write(value.ids[0][:])
	_, _ = hasher.Write(value.ids[len(value.ids)-1][:])
	digest := hasher.Sum(nil)
	state := binary.LittleEndian.Uint64(digest[:8])
	for index := len(order) - 1; index > 0; index-- {
		state = splitmix64(state)
		other := int(state % uint64(index+1))
		order[index], order[other] = order[other], order[index]
	}
	return order
}

func (value *graph) medoid() uint32 {
	dimensions := int(value.configuration.Dimensions)
	centroid := make([]float64, dimensions)
	for index := range value.ids {
		vector := value.vector(uint32(index))
		for dimension, component := range vector {
			centroid[dimension] += float64(component)
		}
	}
	scale := 1 / float64(len(value.ids))
	for dimension := range centroid {
		centroid[dimension] *= scale
	}
	best := uint32(0)
	bestDistance := math.Inf(1)
	for index := range value.ids {
		vector := value.vector(uint32(index))
		distance := 0.0
		for dimension, component := range vector {
			difference := float64(component) - centroid[dimension]
			distance = math.FMA(difference, difference, distance)
		}
		if distance < bestDistance || distance == bestDistance && uint32(index) < best {
			best, bestDistance = uint32(index), distance
		}
	}
	return best
}

func (value *graph) search(query []float32, options searchOptions) (searchResult, error) {
	return value.searchContext(context.Background(), query, options)
}

func (value *graph) searchContext(ctx context.Context, query []float32, options searchOptions) (searchResult, error) {
	if value == nil {
		return searchResult{}, errors.New("vamana: graph is nil")
	}
	if err := validateVector(query, value.configuration); err != nil {
		return searchResult{}, err
	}
	if options.Limit <= 0 {
		return searchResult{}, fmt.Errorf("%w: search limit must be positive", errInvalidConfiguration)
	}
	if options.Effort < options.Limit {
		options.Effort = options.Limit
	}
	if options.Effort <= 0 || options.Effort > maximumConstructionListSize {
		return searchResult{}, fmt.Errorf("%w: search effort must be between 1 and %d", errInvalidConfiguration, maximumConstructionListSize)
	}
	if options.MaximumCandidates == 0 {
		options.MaximumCandidates = uint64(options.Effort) * uint64(value.configuration.Degree+1)
	}
	budget := &searchBudget{maximum: options.MaximumCandidates}
	scratch := value.searchPool.Get().(*traversalScratch)
	defer value.searchPool.Put(scratch)
	pool, truncated, err := value.traverse(ctx, query, options.Effort, options.Authorize, budget, scratch)
	if err != nil {
		return searchResult{}, err
	}
	out := make([]candidate, 0, min(options.Limit, len(pool)))
	for _, item := range pool {
		id := value.ids[item.index].String()
		if options.Eligible != nil && !options.Eligible(id) {
			continue
		}
		out = append(out, candidate{ID: id, Score: item.score})
		if len(out) == options.Limit {
			break
		}
	}
	return searchResult{Candidates: out, Examined: budget.examined, UniqueNodes: budget.unique, Truncated: truncated}, nil
}

func (value *graph) traverse(ctx context.Context, query []float32, effort int, authorize func(string) bool, budget *searchBudget, scratch *traversalScratch) ([]scoredNode, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	entry, ok, err := value.authorizedEntry(ctx, authorize)
	if err != nil || !ok {
		return nil, false, err
	}
	scratch.reset()
	score, err := value.queryScore(query, entry, budget)
	if errors.Is(err, errCandidateLimit) {
		return nil, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	start := scoredNode{index: entry, score: score}
	scratch.visit(entry)
	heap.Push(&scratch.frontier, start)
	heap.Push(&scratch.results, start)
	truncated := false
	for scratch.frontier.Len() != 0 {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		current := heap.Pop(&scratch.frontier).(scoredNode)
		if scratch.results.Len() >= effort {
			worst := scratch.results[0]
			if better(worst, current) {
				break
			}
		}
		for _, neighbor := range value.neighbors(current.index) {
			if scratch.visited(neighbor) {
				continue
			}
			scratch.visit(neighbor)
			if authorize != nil && !authorize(value.ids[neighbor].String()) {
				continue
			}
			score, scoreErr := value.queryScore(query, neighbor, budget)
			if errors.Is(scoreErr, errCandidateLimit) {
				truncated = true
				break
			}
			if scoreErr != nil {
				return nil, false, scoreErr
			}
			item := scoredNode{index: neighbor, score: score}
			if scratch.results.Len() < effort || better(item, scratch.results[0]) {
				heap.Push(&scratch.frontier, item)
				heap.Push(&scratch.results, item)
				if scratch.results.Len() > effort {
					heap.Pop(&scratch.results)
				}
			}
		}
		if truncated {
			break
		}
	}
	scratch.output = append(scratch.output[:0], scratch.results...)
	sortScored(scratch.output)
	return scratch.output, truncated, nil
}

func (value *graph) authorizedEntry(ctx context.Context, authorize func(string) bool) (uint32, bool, error) {
	if authorize == nil || authorize(value.ids[value.entryPoint].String()) {
		return value.entryPoint, true, nil
	}
	for index := range value.ids {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		if authorize(value.ids[index].String()) {
			return uint32(index), true, nil
		}
	}
	return 0, false, nil
}

func (value *graph) validate() error {
	if value == nil {
		return errors.New("vamana: graph is nil")
	}
	count := len(value.ids)
	dimensions := int(value.configuration.Dimensions)
	degree := int(value.configuration.Degree)
	if count == 0 || len(value.vectors) != count*dimensions || len(value.norms) != count || len(value.adjacency) != count*degree || len(value.degrees) != count || len(value.mandatory) != count || int(value.entryPoint) >= count {
		return fmt.Errorf("%w: graph shape is invalid", errInvalidEntry)
	}
	for index := 0; index < count; index++ {
		if index > 0 && compareUUID(value.ids[index-1], value.ids[index]) >= 0 {
			return fmt.Errorf("%w: identities are not strictly increasing", errInvalidEntry)
		}
		neighbors := value.neighbors(uint32(index))
		if len(neighbors) > degree || !containsIndex(neighbors, value.mandatory[index]) {
			return fmt.Errorf("%w: degree or mandatory connectivity is invalid", errInvalidEntry)
		}
		for neighborIndex, neighbor := range neighbors {
			if int(neighbor) >= count || neighbor == uint32(index) || neighborIndex > 0 && neighbors[neighborIndex-1] >= neighbor {
				return fmt.Errorf("%w: adjacency is invalid", errInvalidEntry)
			}
		}
	}
	if len(value.reachable()) != count {
		return fmt.Errorf("%w: graph is not reachable from the entry point", errInvalidEntry)
	}
	return nil
}

func (value *graph) reachable() map[uint32]struct{} {
	out := make(map[uint32]struct{}, len(value.ids))
	queue := []uint32{value.entryPoint}
	out[value.entryPoint] = struct{}{}
	for len(queue) != 0 {
		current := queue[0]
		queue = queue[1:]
		for _, neighbor := range value.neighbors(current) {
			if _, ok := out[neighbor]; ok {
				continue
			}
			out[neighbor] = struct{}{}
			queue = append(queue, neighbor)
		}
	}
	return out
}

func (value *graph) count() int { return len(value.ids) }

func (value *graph) adjacencySlots() uint64 { return uint64(len(value.adjacency)) }

func (value *graph) estimatedResidentBytes() uint64 {
	if value == nil {
		return 0
	}
	return uint64(cap(value.ids))*16 + uint64(cap(value.vectors))*4 + uint64(cap(value.norms))*8 + uint64(cap(value.adjacency))*4 + uint64(cap(value.degrees))*2 + uint64(cap(value.mandatory))*4
}

func (value *graph) vector(index uint32) []float32 {
	dimensions := int(value.configuration.Dimensions)
	start := int(index) * dimensions
	return value.vectors[start : start+dimensions]
}

func (value *graph) neighbors(index uint32) []uint32 {
	degree := int(value.configuration.Degree)
	start := int(index) * degree
	return value.adjacency[start : start+int(value.degrees[index])]
}

func (value *graph) setNeighbors(index uint32, neighbors []uint32) {
	degree := int(value.configuration.Degree)
	if len(neighbors) > degree {
		neighbors = neighbors[:degree]
	}
	neighbors = append([]uint32(nil), neighbors...)
	sort.Slice(neighbors, func(left, right int) bool { return neighbors[left] < neighbors[right] })
	write := 0
	for _, neighbor := range neighbors {
		if neighbor == index || int(neighbor) >= len(value.ids) || write > 0 && neighbors[write-1] == neighbor {
			continue
		}
		neighbors[write] = neighbor
		write++
	}
	neighbors = neighbors[:write]
	start := int(index) * degree
	copy(value.adjacency[start:start+degree], neighbors)
	value.degrees[index] = uint16(len(neighbors))
}

func (value *graph) queryScore(query []float32, index uint32, budget *searchBudget) (float64, error) {
	if err := budget.charge(index); err != nil {
		return 0, err
	}
	return score(value.configuration.Metric, query, value.vector(index)), nil
}

func (value *graph) nodeScore(left, right uint32) float64 {
	return score(value.configuration.Metric, value.vector(left), value.vector(right))
}

func (value *graph) diversificationDistance(left, right uint32) float64 {
	leftVector, rightVector := value.vector(left), value.vector(right)
	switch value.configuration.Metric {
	case indexmodel.MetricSquaredL2:
		return -score(indexmodel.MetricSquaredL2, leftVector, rightVector)
	case indexmodel.MetricCosine, indexmodel.MetricInnerProduct:
		denominator := value.norms[left] * value.norms[right]
		if denominator == 0 {
			return 2
		}
		cosine := dot(leftVector, rightVector) / denominator
		if cosine > 1 {
			cosine = 1
		} else if cosine < -1 {
			cosine = -1
		}
		return 1 - cosine
	default:
		panic("vamana: unsupported metric")
	}
}

func score(metric indexmodel.Metric, left, right []float32) float64 {
	switch metric {
	case indexmodel.MetricInnerProduct:
		return dot(left, right)
	case indexmodel.MetricCosine:
		leftNorm, rightNorm := vectorNorm(left), vectorNorm(right)
		if leftNorm == 0 || rightNorm == 0 {
			return 0
		}
		return dot(left, right) / (leftNorm * rightNorm)
	case indexmodel.MetricSquaredL2:
		total := 0.0
		for index := range left {
			difference := float64(left[index]) - float64(right[index])
			total = math.FMA(difference, difference, total)
		}
		return -total
	default:
		panic("vamana: unsupported metric")
	}
}

func dot(left, right []float32) float64 {
	total := 0.0
	for index := range left {
		total = math.FMA(float64(left[index]), float64(right[index]), total)
	}
	return total
}

func vectorNorm(vector []float32) float64 {
	total := 0.0
	for _, component := range vector {
		total = math.FMA(float64(component), float64(component), total)
	}
	return math.Sqrt(total)
}

type scoredNode struct {
	index uint32
	score float64
}

func better(left, right scoredNode) bool {
	return left.score > right.score || left.score == right.score && left.index < right.index
}

func sortScored(values []scoredNode) {
	sort.Slice(values, func(left, right int) bool { return better(values[left], values[right]) })
}

type maxHeap []scoredNode

func (value maxHeap) Len() int           { return len(value) }
func (value maxHeap) Less(i, j int) bool { return better(value[i], value[j]) }
func (value maxHeap) Swap(i, j int)      { value[i], value[j] = value[j], value[i] }
func (value *maxHeap) Push(item any)     { *value = append(*value, item.(scoredNode)) }
func (value *maxHeap) Pop() any {
	old := *value
	item := old[len(old)-1]
	*value = old[:len(old)-1]
	return item
}

type minHeap []scoredNode

func (value minHeap) Len() int { return len(value) }
func (value minHeap) Less(i, j int) bool {
	return better(value[j], value[i])
}
func (value minHeap) Swap(i, j int)  { value[i], value[j] = value[j], value[i] }
func (value *minHeap) Push(item any) { *value = append(*value, item.(scoredNode)) }
func (value *minHeap) Pop() any {
	old := *value
	item := old[len(old)-1]
	*value = old[:len(old)-1]
	return item
}

type traversalScratch struct {
	marks    []uint32
	epoch    uint32
	frontier maxHeap
	results  minHeap
	output   []scoredNode
}

func newTraversalScratch(entries, capacity int) *traversalScratch {
	return &traversalScratch{marks: make([]uint32, entries), frontier: make(maxHeap, 0, capacity), results: make(minHeap, 0, capacity), output: make([]scoredNode, 0, capacity)}
}

func (value *traversalScratch) reset() {
	value.epoch++
	if value.epoch == 0 {
		clear(value.marks)
		value.epoch = 1
	}
	value.frontier = value.frontier[:0]
	value.results = value.results[:0]
	heap.Init(&value.frontier)
	heap.Init(&value.results)
}

func (value *traversalScratch) visited(index uint32) bool { return value.marks[index] == value.epoch }
func (value *traversalScratch) visit(index uint32)        { value.marks[index] = value.epoch }

type pruneScratch struct {
	marks      []uint32
	epoch      uint32
	indexes    []uint32
	best       []uint32
	candidates []scoredNode
	working    []scoredNode
	selected   []uint32
}

func newPruneScratch(entries, capacity int) *pruneScratch {
	return &pruneScratch{
		marks: make([]uint32, entries), indexes: make([]uint32, 0, capacity), best: make([]uint32, 0, capacity),
		candidates: make([]scoredNode, 0, capacity), working: make([]scoredNode, 0, capacity), selected: make([]uint32, 0, capacity),
	}
}

func (value *pruneScratch) nextEpoch() {
	value.epoch++
	if value.epoch == 0 {
		clear(value.marks)
		value.epoch = 1
	}
}
func (value *pruneScratch) marked(index uint32) bool { return value.marks[index] == value.epoch }
func (value *pruneScratch) mark(index uint32)        { value.marks[index] = value.epoch }

type searchBudget struct {
	maximum  uint64
	examined uint64
	unique   uint64
}

func (value *searchBudget) charge(_ uint32) error {
	if value == nil {
		return nil
	}
	if value.examined >= value.maximum {
		return errCandidateLimit
	}
	value.examined++
	// Traversal marks every node before scoring it, so each charged operation is
	// unique. If a future search variant permits repeat scoring, it must restore
	// explicit per-node accounting rather than weakening the examined ledger.
	value.unique++
	return nil
}

func compareUUID(left, right uuid.UUID) int {
	for index := range left {
		if left[index] < right[index] {
			return -1
		}
		if left[index] > right[index] {
			return 1
		}
	}
	return 0
}

func containsIndex(values []uint32, target uint32) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func splitmix64(value uint64) uint64 {
	value += 0x9e3779b97f4a7c15
	value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
	value = (value ^ (value >> 27)) * 0x94d049bb133111eb
	return value ^ (value >> 31)
}
