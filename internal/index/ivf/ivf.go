// Package ivf contains Phase 6H.8B qualification-only inverted-file routing.
// The first diagnostic retains full-dimensional Float32 vectors inside lists so
// it is a routing-quality upper bound for later PQ work, not a serving format.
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

const (
	minimumLists              = 16
	maximumLists              = 4096
	maximumTrainingSamples    = 65_536
	maximumTrainingIterations = 32
	maximumDimensions         = 8192
	maximumEntries            = 1_000_000
	maximumFeasibilityBytes   = uint64(512 << 20)
	feasibilityWorkspaceBytes = uint64(32 << 20)
)

var (
	errInvalidConfiguration = errors.New("ivf: invalid configuration")
	errInvalidEntry         = errors.New("ivf: invalid entry")
	errCandidateLimit       = errors.New("ivf: candidate limit exceeded")
)

type configuration struct {
	Dimensions         uint32
	Metric             indexmodel.Metric
	Lists              uint32
	TrainingSamples    uint32
	TrainingIterations uint32
}

func defaultConfiguration(dimensions uint32, metric indexmodel.Metric) configuration {
	return configuration{Dimensions: dimensions, Metric: metric, Lists: 256, TrainingSamples: 16_384, TrainingIterations: 8}
}

func (value configuration) validate(expectedEntries int) error {
	if value.Dimensions == 0 || value.Dimensions > maximumDimensions {
		return fmt.Errorf("%w: dimensions must be between 1 and %d", errInvalidConfiguration, maximumDimensions)
	}
	switch value.Metric {
	case indexmodel.MetricInnerProduct, indexmodel.MetricCosine, indexmodel.MetricSquaredL2:
	default:
		return fmt.Errorf("%w: unsupported metric %q", errInvalidConfiguration, value.Metric)
	}
	if value.Lists < minimumLists || value.Lists > maximumLists || expectedEntries > 0 && int(value.Lists) > expectedEntries {
		return fmt.Errorf("%w: lists must be between %d and %d and not exceed population", errInvalidConfiguration, minimumLists, maximumLists)
	}
	if value.TrainingSamples < value.Lists || value.TrainingSamples > maximumTrainingSamples || expectedEntries > 0 && int(value.TrainingSamples) > expectedEntries {
		return fmt.Errorf("%w: training samples must be between lists and %d and not exceed population", errInvalidConfiguration, maximumTrainingSamples)
	}
	if value.TrainingIterations == 0 || value.TrainingIterations > maximumTrainingIterations {
		return fmt.Errorf("%w: training iterations must be between 1 and %d", errInvalidConfiguration, maximumTrainingIterations)
	}
	return nil
}

type buildProgress struct {
	Stage         string
	Iteration     int
	Processed     int
	ResidentBytes uint64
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
	configuration        configuration
	navigationDimensions int
	ids                  []uuid.UUID
	vectors              []float32
	centroids            []float32
	offsets              []uint32
	maximumNormSquared   float64
	searchPool           sync.Pool
}

type candidate struct {
	ID    string
	Score float64
}

type searchOptions struct {
	Limit             int
	CandidateLimit    int
	NProbe            int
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
	if options.ExpectedEntries <= 0 || options.ExpectedEntries > maximumEntries {
		return nil, fmt.Errorf("%w: expected entries must be between 1 and %d", errInvalidConfiguration, maximumEntries)
	}
	if err := configuration.validate(options.ExpectedEntries); err != nil {
		return nil, err
	}
	reserved, err := estimateReservedBytes(options.ExpectedEntries, configuration)
	if err != nil {
		return nil, err
	}
	if reserved > maximumFeasibilityBytes-feasibilityWorkspaceBytes {
		return nil, fmt.Errorf("%w: reservation %d plus workspace exceeds %d bytes", errInvalidConfiguration, reserved, maximumFeasibilityBytes)
	}
	return &builder{
		configuration: configuration, expected: options.ExpectedEntries, progress: options.Progress,
		ids:     make([]uuid.UUID, 0, options.ExpectedEntries),
		vectors: make([]float32, 0, options.ExpectedEntries*int(configuration.Dimensions)),
	}, nil
}

func estimateReservedBytes(entries int, configuration configuration) (uint64, error) {
	if entries <= 0 {
		return 0, nil
	}
	if err := configuration.validate(entries); err != nil {
		return 0, err
	}
	count := uint64(entries)
	dimensions := uint64(configuration.Dimensions)
	navigationDimensions := dimensions
	if configuration.Metric == indexmodel.MetricInnerProduct {
		navigationDimensions++
	}
	values, ok := multiply(count, dimensions)
	if !ok || values > ^uint64(0)/4 {
		return 0, fmt.Errorf("%w: vector reservation overflows", errInvalidConfiguration)
	}
	centroidValues, ok := multiply(uint64(configuration.Lists), navigationDimensions)
	if !ok || centroidValues > ^uint64(0)/4 {
		return 0, fmt.Errorf("%w: centroid reservation overflows", errInvalidConfiguration)
	}
	// Final IDs/vectors/centroids/list offsets plus construction assignment,
	// destination permutation, training sample indexes, Float64 centroid sums,
	// counts, and one transformed-vector scratch allocation.
	fixed := count*16 + values*4 + centroidValues*4 + uint64(configuration.Lists+1)*4
	construction := count*2 + count*4 + uint64(configuration.TrainingSamples)*4 + centroidValues*8 + uint64(configuration.Lists)*8 + navigationDimensions*8
	if fixed > ^uint64(0)-construction {
		return 0, fmt.Errorf("%w: total reservation overflows", errInvalidConfiguration)
	}
	return fixed + construction, nil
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
		return errors.New("ivf: builder is nil")
	}
	if value.finished {
		return errors.New("ivf: builder is finished")
	}
	if value.failed != nil {
		return fmt.Errorf("ivf: builder previously failed: %w", value.failed)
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
		return fmt.Errorf("%w: population exceeds admitted entries %d", errInvalidEntry, value.expected)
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
		return nil, errors.New("ivf: builder is nil")
	}
	if value.finished {
		return nil, errors.New("ivf: builder is finished")
	}
	value.finished = true
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(value.ids) != value.expected {
		return nil, fmt.Errorf("%w: population contains %d entries, want %d", errInvalidEntry, len(value.ids), value.expected)
	}
	navigationDimensions := int(value.configuration.Dimensions)
	if value.configuration.Metric == indexmodel.MetricInnerProduct {
		navigationDimensions++
	}
	result := &graph{
		configuration: value.configuration, navigationDimensions: navigationDimensions,
		ids: value.ids, vectors: value.vectors,
		centroids: make([]float32, int(value.configuration.Lists)*navigationDimensions),
		offsets:   make([]uint32, int(value.configuration.Lists)+1),
	}
	result.searchPool.New = func() any {
		return newSearchScratch(result.navigationDimensions, int(result.configuration.Lists), 4096)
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
			return fmt.Errorf("%w: component %d is not finite", errInvalidEntry, index)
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
	if value.configuration.Metric == indexmodel.MetricInnerProduct {
		for index := range value.ids {
			norm := squaredNorm(value.vector(uint32(index)))
			if norm > value.maximumNormSquared {
				value.maximumNormSquared = norm
			}
		}
	}
	samples := value.trainingSampleIndexes()
	transformed := make([]float64, value.navigationDimensions)
	for centroid := 0; centroid < int(value.configuration.Lists); centroid++ {
		index := samples[centroid*len(samples)/int(value.configuration.Lists)]
		value.transform(value.vector(index), transformed)
		value.writeCentroid(centroid, transformed)
	}
	sums := make([]float64, len(value.centroids))
	counts := make([]uint64, int(value.configuration.Lists))
	for iteration := 0; iteration < int(value.configuration.TrainingIterations); iteration++ {
		clear(sums)
		clear(counts)
		for ordinal, index := range samples {
			if err := ctx.Err(); err != nil {
				return err
			}
			value.transform(value.vector(index), transformed)
			list := value.nearestCentroid(transformed)
			counts[list]++
			start := list * value.navigationDimensions
			for dimension, component := range transformed {
				sums[start+dimension] += component
			}
			if progress != nil && (ordinal+1)%10_000 == 0 {
				progress(buildProgress{Stage: "TRAIN", Iteration: iteration + 1, Processed: ordinal + 1, ResidentBytes: value.estimatedResidentBytes()})
			}
		}
		for list := 0; list < int(value.configuration.Lists); list++ {
			if counts[list] == 0 {
				index := samples[(iteration*int(value.configuration.Lists)+list)%len(samples)]
				value.transform(value.vector(index), transformed)
				value.writeCentroid(list, transformed)
				continue
			}
			start := list * value.navigationDimensions
			inverse := 1 / float64(counts[list])
			for dimension := range transformed {
				transformed[dimension] = sums[start+dimension] * inverse
			}
			if value.configuration.Metric == indexmodel.MetricCosine {
				normalizeFloat64(transformed)
			}
			value.writeCentroid(list, transformed)
		}
		if progress != nil {
			progress(buildProgress{Stage: "TRAIN", Iteration: iteration + 1, Processed: len(samples), ResidentBytes: value.estimatedResidentBytes()})
		}
	}

	assignments := make([]uint16, len(value.ids))
	listCounts := make([]uint32, int(value.configuration.Lists))
	for index := range value.ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		value.transform(value.vector(uint32(index)), transformed)
		list := value.nearestCentroid(transformed)
		assignments[index] = uint16(list)
		listCounts[list]++
		if progress != nil && ((index+1)%10_000 == 0 || index+1 == len(value.ids)) {
			progress(buildProgress{Stage: "ASSIGN", Processed: index + 1, ResidentBytes: value.estimatedResidentBytes()})
		}
	}
	for list, count := range listCounts {
		value.offsets[list+1] = value.offsets[list] + count
	}
	positions := append([]uint32(nil), value.offsets[:len(value.offsets)-1]...)
	desiredSource := make([]uint32, len(value.ids))
	for source, list := range assignments {
		destination := positions[list]
		desiredSource[destination] = uint32(source)
		positions[list]++
	}
	value.reorderInPlace(desiredSource)
	return nil
}

func (value *graph) trainingSampleIndexes() []uint32 {
	order := make([]uint32, len(value.ids))
	for index := range order {
		order[index] = uint32(index)
	}
	hasher := sha256.New()
	_, _ = hasher.Write([]byte("mycel/ivf/training-sample/v1"))
	var raw [8]byte
	binary.LittleEndian.PutUint32(raw[:4], value.configuration.Dimensions)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], value.configuration.Lists)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], value.configuration.TrainingSamples)
	_, _ = hasher.Write(raw[:4])
	_, _ = hasher.Write(value.ids[0][:])
	_, _ = hasher.Write(value.ids[len(value.ids)-1][:])
	state := binary.LittleEndian.Uint64(hasher.Sum(nil)[:8])
	for index := len(order) - 1; index > 0; index-- {
		state = splitmix64(state)
		other := int(state % uint64(index+1))
		order[index], order[other] = order[other], order[index]
	}
	return order[:int(value.configuration.TrainingSamples)]
}

func (value *graph) transform(vector []float32, out []float64) {
	for index, component := range vector {
		out[index] = float64(component)
	}
	switch value.configuration.Metric {
	case indexmodel.MetricInnerProduct:
		delta := value.maximumNormSquared - squaredNorm(vector)
		if delta < 0 && delta > -1e-9*math.Max(1, value.maximumNormSquared) {
			delta = 0
		}
		out[len(vector)] = math.Sqrt(math.Max(0, delta))
	case indexmodel.MetricCosine:
		normalizeFloat64(out[:len(vector)])
	}
}

func (value *graph) nearestCentroid(vector []float64) int {
	best := 0
	bestScore := routingScore(value.configuration.Metric, vector, value.centroid(0))
	for list := 1; list < int(value.configuration.Lists); list++ {
		score := routingScore(value.configuration.Metric, vector, value.centroid(list))
		if score > bestScore || score == bestScore && list < best {
			best, bestScore = list, score
		}
	}
	return best
}

func routingScore(metric indexmodel.Metric, vector []float64, centroid []float32) float64 {
	if metric == indexmodel.MetricCosine {
		total := 0.0
		for index, component := range vector {
			total = math.FMA(component, float64(centroid[index]), total)
		}
		return total
	}
	distance := 0.0
	for index, component := range vector {
		difference := component - float64(centroid[index])
		distance = math.FMA(difference, difference, distance)
	}
	return -distance
}

func (value *graph) writeCentroid(list int, vector []float64) {
	start := list * value.navigationDimensions
	for index, component := range vector {
		value.centroids[start+index] = float32(component)
	}
}

func (value *graph) centroid(list int) []float32 {
	start := list * value.navigationDimensions
	return value.centroids[start : start+value.navigationDimensions]
}

func (value *graph) reorderInPlace(desiredSource []uint32) {
	dimensions := int(value.configuration.Dimensions)
	visited := make([]bool, len(desiredSource))
	temporaryVector := make([]float32, dimensions)
	for start := range desiredSource {
		if visited[start] || desiredSource[start] == uint32(start) {
			visited[start] = true
			continue
		}
		temporaryID := value.ids[start]
		copy(temporaryVector, value.vectors[start*dimensions:(start+1)*dimensions])
		current := start
		for {
			visited[current] = true
			source := int(desiredSource[current])
			if source == start {
				value.ids[current] = temporaryID
				copy(value.vectors[current*dimensions:(current+1)*dimensions], temporaryVector)
				break
			}
			value.ids[current] = value.ids[source]
			copy(value.vectors[current*dimensions:(current+1)*dimensions], value.vectors[source*dimensions:(source+1)*dimensions])
			current = source
		}
	}
}

func (value *graph) search(query []float32, options searchOptions) (searchResult, error) {
	return value.searchContext(context.Background(), query, options)
}

func (value *graph) searchContext(ctx context.Context, query []float32, options searchOptions) (searchResult, error) {
	if value == nil {
		return searchResult{}, errors.New("ivf: graph is nil")
	}
	if err := validateVector(query, value.configuration); err != nil {
		return searchResult{}, err
	}
	if options.Limit <= 0 || options.CandidateLimit < options.Limit || options.CandidateLimit > 4096 {
		return searchResult{}, fmt.Errorf("%w: candidate limit must be between result limit and 4096", errInvalidConfiguration)
	}
	if options.NProbe <= 0 || options.NProbe > int(value.configuration.Lists) {
		return searchResult{}, fmt.Errorf("%w: nprobe must be between 1 and lists", errInvalidConfiguration)
	}
	if options.MaximumCandidates == 0 {
		options.MaximumCandidates = 500_000
	}
	scratch := value.searchPool.Get().(*searchScratch)
	defer value.searchPool.Put(scratch)
	scratch.reset()
	value.transformQuery(query, scratch.transformed)
	for list := 0; list < int(value.configuration.Lists); list++ {
		scratch.routes = append(scratch.routes, routeScore{list: uint32(list), score: routingScore(value.configuration.Metric, scratch.transformed, value.centroid(list))})
	}
	sort.Slice(scratch.routes, func(left, right int) bool {
		return scratch.routes[left].score > scratch.routes[right].score || scratch.routes[left].score == scratch.routes[right].score && scratch.routes[left].list < scratch.routes[right].list
	})
	budget := searchBudget{maximum: options.MaximumCandidates}
	truncated := false
	for _, route := range scratch.routes[:options.NProbe] {
		start, end := value.offsets[route.list], value.offsets[route.list+1]
		for index := start; index < end; index++ {
			if err := ctx.Err(); err != nil {
				return searchResult{}, err
			}
			id := value.ids[index]
			if options.Authorize != nil && !options.Authorize(id.String()) {
				continue
			}
			if err := budget.charge(); errors.Is(err, errCandidateLimit) {
				truncated = true
				break
			} else if err != nil {
				return searchResult{}, err
			}
			item := scoredItem{index: index, score: vectorScore(value.configuration.Metric, query, value.vector(index)), id: id}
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
	scratch.ordered = append(scratch.ordered[:0], scratch.results...)
	sort.Slice(scratch.ordered, func(left, right int) bool { return betterItem(scratch.ordered[left], scratch.ordered[right]) })
	out := make([]candidate, 0, min(options.Limit, len(scratch.ordered)))
	for _, item := range scratch.ordered {
		id := item.id.String()
		if options.Eligible != nil && !options.Eligible(id) {
			continue
		}
		out = append(out, candidate{ID: id, Score: item.score})
		if len(out) == options.Limit {
			break
		}
	}
	return searchResult{Candidates: out, Examined: budget.examined, UniqueNodes: budget.examined, Truncated: truncated}, nil
}

func (value *graph) transformQuery(query []float32, out []float64) {
	for index, component := range query {
		out[index] = float64(component)
	}
	if value.configuration.Metric == indexmodel.MetricInnerProduct {
		out[len(query)] = 0
	} else if value.configuration.Metric == indexmodel.MetricCosine {
		normalizeFloat64(out[:len(query)])
	}
}

func (value *graph) validate() error {
	if value == nil {
		return errors.New("ivf: graph is nil")
	}
	count := len(value.ids)
	if count == 0 || len(value.vectors) != count*int(value.configuration.Dimensions) || len(value.centroids) != int(value.configuration.Lists)*value.navigationDimensions || len(value.offsets) != int(value.configuration.Lists)+1 || value.offsets[0] != 0 || int(value.offsets[len(value.offsets)-1]) != count {
		return fmt.Errorf("%w: graph shape is invalid", errInvalidEntry)
	}
	seen := make(map[uuid.UUID]struct{}, count)
	for _, id := range value.ids {
		if id == uuid.Nil {
			return fmt.Errorf("%w: nil identity", errInvalidEntry)
		}
		if _, ok := seen[id]; ok {
			return fmt.Errorf("%w: duplicate identity", errInvalidEntry)
		}
		seen[id] = struct{}{}
	}
	for index := 1; index < len(value.offsets); index++ {
		if value.offsets[index] < value.offsets[index-1] {
			return fmt.Errorf("%w: list offsets are not monotonic", errInvalidEntry)
		}
	}
	for _, component := range value.centroids {
		if math.IsNaN(float64(component)) || math.IsInf(float64(component), 0) {
			return fmt.Errorf("%w: centroid is not finite", errInvalidEntry)
		}
	}
	return nil
}

func (value *graph) estimatedResidentBytes() uint64 {
	if value == nil {
		return 0
	}
	return uint64(cap(value.ids))*16 + uint64(cap(value.vectors))*4 + uint64(cap(value.centroids))*4 + uint64(cap(value.offsets))*4
}

func (value *graph) vector(index uint32) []float32 {
	dimensions := int(value.configuration.Dimensions)
	start := int(index) * dimensions
	return value.vectors[start : start+dimensions]
}

func (value *graph) listPopulation(list int) int {
	return int(value.offsets[list+1] - value.offsets[list])
}

func squaredNorm(vector []float32) float64 {
	total := 0.0
	for _, component := range vector {
		total = math.FMA(float64(component), float64(component), total)
	}
	return total
}

func normalizeFloat64(vector []float64) {
	norm := 0.0
	for _, component := range vector {
		norm = math.FMA(component, component, norm)
	}
	if norm == 0 {
		return
	}
	scale := 1 / math.Sqrt(norm)
	for index := range vector {
		vector[index] *= scale
	}
}

func vectorScore(metric indexmodel.Metric, left, right []float32) float64 {
	switch metric {
	case indexmodel.MetricInnerProduct:
		return dot(left, right)
	case indexmodel.MetricCosine:
		leftNorm, rightNorm := math.Sqrt(squaredNorm(left)), math.Sqrt(squaredNorm(right))
		return dot(left, right) / (leftNorm * rightNorm)
	case indexmodel.MetricSquaredL2:
		total := 0.0
		for index := range left {
			difference := float64(left[index]) - float64(right[index])
			total = math.FMA(difference, difference, total)
		}
		return -total
	default:
		panic("ivf: unsupported metric")
	}
}

func dot(left, right []float32) float64 {
	total := 0.0
	for index := range left {
		total = math.FMA(float64(left[index]), float64(right[index]), total)
	}
	return total
}

type routeScore struct {
	list  uint32
	score float64
}

type scoredItem struct {
	index uint32
	score float64
	id    uuid.UUID
}

func betterItem(left, right scoredItem) bool {
	return left.score > right.score || left.score == right.score && compareUUID(left.id, right.id) < 0
}

type minHeap []scoredItem

func (value minHeap) Len() int { return len(value) }
func (value minHeap) Less(left, right int) bool {
	return betterItem(value[right], value[left])
}
func (value minHeap) Swap(left, right int) { value[left], value[right] = value[right], value[left] }
func (value *minHeap) Push(item any)       { *value = append(*value, item.(scoredItem)) }
func (value *minHeap) Pop() any {
	old := *value
	item := old[len(old)-1]
	*value = old[:len(old)-1]
	return item
}

type searchScratch struct {
	transformed []float64
	routes      []routeScore
	results     minHeap
	ordered     []scoredItem
}

func newSearchScratch(navigationDimensions, lists, candidates int) *searchScratch {
	return &searchScratch{
		transformed: make([]float64, navigationDimensions),
		routes:      make([]routeScore, 0, lists), results: make(minHeap, 0, candidates), ordered: make([]scoredItem, 0, candidates),
	}
}

func (value *searchScratch) reset() {
	value.routes = value.routes[:0]
	value.results = value.results[:0]
	value.ordered = value.ordered[:0]
	clear(value.transformed)
	heap.Init(&value.results)
}

type searchBudget struct {
	maximum  uint64
	examined uint64
}

func (value *searchBudget) charge() error {
	if value.examined >= value.maximum {
		return errCandidateLimit
	}
	value.examined++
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

func splitmix64(value uint64) uint64 {
	value += 0x9e3779b97f4a7c15
	value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
	value = (value ^ (value >> 27)) * 0x94d049bb133111eb
	return value ^ (value >> 31)
}
