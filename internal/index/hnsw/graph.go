package hnsw

import (
	"bytes"
	"container/heap"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

const (
	MinimumMaximumConnections = indexmodel.HNSWMinimumMaximumConnections
	MaximumMaximumConnections = indexmodel.HNSWMaximumMaximumConnections
	DefaultMaximumConnections = indexmodel.HNSWDefaultMaximumConnections
	MinimumConstructionEffort = indexmodel.HNSWMinimumConstructionEffort
	MaximumConstructionEffort = indexmodel.HNSWMaximumConstructionEffort
	DefaultConstructionEffort = indexmodel.HNSWDefaultConstructionEffort
	MaximumDimensions         = uint32(8192)
	maximumLevel              = uint8(31)
)

var (
	ErrInvalidConfiguration = errors.New("hnsw: invalid configuration")
	ErrInvalidEntry         = errors.New("hnsw: invalid entry")
	ErrDuplicateEntry       = errors.New("hnsw: duplicate entry")
	ErrCandidateLimit       = errors.New("hnsw: candidate limit exceeded")
)

type Configuration struct {
	Dimensions         uint32
	Metric             indexmodel.Metric
	MaximumConnections uint32
	ConstructionEffort uint32
}

type Entry struct {
	ID     string
	Vector []float32
}

type Candidate struct {
	ID    string
	Score float64
}

type SearchOptions struct {
	Limit             int
	Effort            int
	MaximumCandidates uint64
	Authorize         func(string) bool
	Eligible          func(string) bool
}

type SearchResult struct {
	Candidates []Candidate
	Examined   uint64
	Truncated  bool
}

type Graph struct {
	configuration Configuration
	nodes         []node
	entryPoint    uint32
	maximumLevel  uint8
}

type node struct {
	id        uuid.UUID
	vector    []float32
	level     uint8
	neighbors [][]uint32
}

func DefaultConfiguration(dimensions uint32, metric indexmodel.Metric) Configuration {
	return Configuration{
		Dimensions:         dimensions,
		Metric:             metric,
		MaximumConnections: DefaultMaximumConnections,
		ConstructionEffort: DefaultConstructionEffort,
	}
}

func (configuration Configuration) Normalized() Configuration {
	if configuration.MaximumConnections == 0 {
		configuration.MaximumConnections = DefaultMaximumConnections
	}
	if configuration.ConstructionEffort == 0 {
		configuration.ConstructionEffort = DefaultConstructionEffort
	}
	return configuration
}

func (configuration Configuration) MaximumBaseConnections() uint32 {
	configuration = configuration.Normalized()
	return configuration.MaximumConnections * 2
}

func (configuration Configuration) Validate() error {
	configuration = configuration.Normalized()
	if configuration.Dimensions == 0 || configuration.Dimensions > MaximumDimensions {
		return fmt.Errorf("%w: dimensions must be between 1 and %d", ErrInvalidConfiguration, MaximumDimensions)
	}
	switch configuration.Metric {
	case indexmodel.MetricCosine, indexmodel.MetricInnerProduct, indexmodel.MetricSquaredL2:
	default:
		return fmt.Errorf("%w: unsupported metric %q", ErrInvalidConfiguration, configuration.Metric)
	}
	if configuration.MaximumConnections < MinimumMaximumConnections || configuration.MaximumConnections > MaximumMaximumConnections {
		return fmt.Errorf("%w: maximum connections must be between %d and %d", ErrInvalidConfiguration, MinimumMaximumConnections, MaximumMaximumConnections)
	}
	if configuration.ConstructionEffort < MinimumConstructionEffort || configuration.ConstructionEffort > MaximumConstructionEffort || configuration.ConstructionEffort < configuration.MaximumConnections {
		return fmt.Errorf("%w: construction effort must be between %d and %d and at least maximum connections", ErrInvalidConfiguration, MinimumConstructionEffort, MaximumConstructionEffort)
	}
	return nil
}

func Build(entries []Entry, configuration Configuration) (*Graph, error) {
	configuration = configuration.Normalized()
	if err := configuration.Validate(); err != nil {
		return nil, err
	}
	canonical, err := canonicalEntries(entries, configuration)
	if err != nil {
		return nil, err
	}
	graph := &Graph{configuration: configuration}
	if len(canonical) == 0 {
		return graph, nil
	}
	graph.nodes = make([]node, 0, len(canonical))
	for _, entry := range canonical {
		if err := graph.insert(entry); err != nil {
			return nil, err
		}
	}
	graph.ensureLevelZeroReachability()
	return graph, nil
}

func (g *Graph) Configuration() Configuration {
	if g == nil {
		return Configuration{}
	}
	return g.configuration
}

func (g *Graph) Count() uint64 {
	if g == nil {
		return 0
	}
	return uint64(len(g.nodes))
}

func (g *Graph) EntryPoint() uint32 {
	if g == nil {
		return 0
	}
	return g.entryPoint
}

func (g *Graph) MaximumLevel() uint8 {
	if g == nil {
		return 0
	}
	return g.maximumLevel
}

func (g *Graph) Search(query []float32, options SearchOptions) (SearchResult, error) {
	if g == nil {
		return SearchResult{}, errors.New("hnsw: graph is nil")
	}
	return search(g, query, options)
}

func (g *Graph) insert(entry canonicalEntry) error {
	level := deterministicLevel(entry.id, g.configuration)
	newIndex := uint32(len(g.nodes))
	// canonicalEntries already copied and validated the vector. Transfer that
	// private copy into the node instead of retaining a second full-dimensional
	// copy during large generation builds.
	newNode := node{id: entry.id, vector: entry.vector, level: level, neighbors: make([][]uint32, int(level)+1)}
	if len(g.nodes) == 0 {
		g.nodes = append(g.nodes, newNode)
		g.entryPoint = 0
		g.maximumLevel = level
		return nil
	}

	query := newNode.vector
	current := g.entryPoint
	currentScore := vectorScore(g.configuration.Metric, query, g.nodes[current].vector)
	for layer := int(g.maximumLevel); layer > int(level); layer-- {
		var err error
		current, currentScore, err = greedyAtLevel(g, query, current, currentScore, layer, nil, nil)
		if err != nil {
			return err
		}
	}
	g.nodes = append(g.nodes, newNode)
	upper := minInt(int(level), int(g.maximumLevel))
	for layer := upper; layer >= 0; layer-- {
		candidates, _, err := searchLayer(g, query, []scoredNode{{index: current, score: currentScore}}, int(g.configuration.ConstructionEffort), layer, nil, nil)
		if err != nil {
			return err
		}
		selected := candidates
		if len(selected) > int(g.configuration.MaximumConnections) {
			selected = selected[:g.configuration.MaximumConnections]
		}
		for _, candidate := range selected {
			if candidate.index == newIndex {
				continue
			}
			g.nodes[newIndex].neighbors[layer] = append(g.nodes[newIndex].neighbors[layer], candidate.index)
			g.connectAndPrune(candidate.index, newIndex, layer)
		}
		sort.Slice(g.nodes[newIndex].neighbors[layer], func(left, right int) bool {
			return g.nodes[newIndex].neighbors[layer][left] < g.nodes[newIndex].neighbors[layer][right]
		})
		if len(candidates) != 0 {
			current = candidates[0].index
			currentScore = candidates[0].score
		}
	}
	if level > g.maximumLevel {
		g.entryPoint = newIndex
		g.maximumLevel = level
	}
	return nil
}

func (g *Graph) ensureLevelZeroReachability() {
	if len(g.nodes) < 2 {
		return
	}
	order := make([]uint32, 0, len(g.nodes))
	order = append(order, g.entryPoint)
	for index := range g.nodes {
		candidate := uint32(index)
		if candidate != g.entryPoint {
			order = append(order, candidate)
		}
	}
	for index := 0; index+1 < len(order); index++ {
		g.connectRequired(order[index], order[index+1], 0)
	}
}

func (g *Graph) connectRequired(nodeIndex, requiredNeighbor uint32, level int) {
	neighbors := g.nodes[nodeIndex].neighbors[level]
	for _, candidate := range neighbors {
		if candidate == requiredNeighbor {
			return
		}
	}
	scores := make([]scoredNode, 0, len(neighbors))
	for _, candidate := range neighbors {
		if candidate == nodeIndex || candidate == requiredNeighbor {
			continue
		}
		scores = append(scores, scoredNode{index: candidate, score: vectorScore(g.configuration.Metric, g.nodes[nodeIndex].vector, g.nodes[candidate].vector)})
	}
	sortScoredNodes(scores)
	keep := int(g.configuration.MaximumConnections) - 1
	if len(scores) > keep {
		scores = scores[:keep]
	}
	g.nodes[nodeIndex].neighbors[level] = g.nodes[nodeIndex].neighbors[level][:0]
	for _, candidate := range scores {
		g.nodes[nodeIndex].neighbors[level] = append(g.nodes[nodeIndex].neighbors[level], candidate.index)
	}
	g.nodes[nodeIndex].neighbors[level] = append(g.nodes[nodeIndex].neighbors[level], requiredNeighbor)
	sort.Slice(g.nodes[nodeIndex].neighbors[level], func(left, right int) bool {
		return g.nodes[nodeIndex].neighbors[level][left] < g.nodes[nodeIndex].neighbors[level][right]
	})
}

func (g *Graph) connectAndPrune(nodeIndex, neighborIndex uint32, level int) {
	neighbors := append(g.nodes[nodeIndex].neighbors[level], neighborIndex)
	seen := make(map[uint32]struct{}, len(neighbors))
	scores := make([]scoredNode, 0, len(neighbors))
	for _, candidate := range neighbors {
		if candidate == nodeIndex {
			continue
		}
		if _, ok := seen[candidate]; ok {
			continue
		}
		seen[candidate] = struct{}{}
		scores = append(scores, scoredNode{index: candidate, score: vectorScore(g.configuration.Metric, g.nodes[nodeIndex].vector, g.nodes[candidate].vector)})
	}
	sortScoredNodes(scores)
	if len(scores) > int(g.configuration.MaximumConnections) {
		scores = scores[:g.configuration.MaximumConnections]
	}
	g.nodes[nodeIndex].neighbors[level] = g.nodes[nodeIndex].neighbors[level][:0]
	for _, candidate := range scores {
		g.nodes[nodeIndex].neighbors[level] = append(g.nodes[nodeIndex].neighbors[level], candidate.index)
	}
	sort.Slice(g.nodes[nodeIndex].neighbors[level], func(left, right int) bool {
		return g.nodes[nodeIndex].neighbors[level][left] < g.nodes[nodeIndex].neighbors[level][right]
	})
}

type searchSource interface {
	searchConfiguration() Configuration
	searchCount() int
	searchEntryPoint() uint32
	searchMaximumLevel() uint8
	searchID(uint32) string
	searchLevel(uint32) uint8
	searchNeighbors(uint32, int) []uint32
	searchScore([]float32, uint32, *searchBudget) (float64, error)
}

func search(source searchSource, query []float32, options SearchOptions) (SearchResult, error) {
	configuration := source.searchConfiguration()
	if err := validateVector(query, configuration); err != nil {
		return SearchResult{}, err
	}
	if options.Limit <= 0 {
		return SearchResult{}, fmt.Errorf("%w: search limit must be positive", ErrInvalidConfiguration)
	}
	if options.Effort < options.Limit {
		options.Effort = options.Limit
	}
	if options.Effort <= 0 || options.Effort > int(MaximumConstructionEffort) {
		return SearchResult{}, fmt.Errorf("%w: search effort must be between 1 and %d", ErrInvalidConfiguration, MaximumConstructionEffort)
	}
	if options.MaximumCandidates == 0 {
		options.MaximumCandidates = uint64(options.Effort) * uint64(configuration.MaximumConnections+1)
	}
	if source.searchCount() == 0 {
		return SearchResult{Candidates: []Candidate{}}, nil
	}
	entryPoint, ok := authorizedEntryPoint(source, options.Authorize)
	if !ok {
		return SearchResult{Candidates: []Candidate{}}, nil
	}
	budget := searchBudget{maximum: options.MaximumCandidates}
	current := entryPoint
	currentScore, err := source.searchScore(query, current, &budget)
	if err != nil {
		return SearchResult{}, err
	}
	for level := int(source.searchMaximumLevel()); level > 0; level-- {
		current, currentScore, err = greedyAtLevel(source, query, current, currentScore, level, options.Authorize, &budget)
		if err != nil {
			if errors.Is(err, ErrCandidateLimit) {
				return SearchResult{Candidates: []Candidate{}, Examined: budget.examined, Truncated: true}, nil
			}
			return SearchResult{}, err
		}
	}
	reservoir, truncated, err := searchLayer(source, query, []scoredNode{{index: current, score: currentScore}}, options.Effort, 0, options.Authorize, &budget)
	if err != nil {
		return SearchResult{}, err
	}
	candidates := make([]Candidate, 0, minInt(options.Limit, len(reservoir)))
	for _, item := range reservoir {
		id := source.searchID(item.index)
		if options.Eligible != nil && !options.Eligible(id) {
			continue
		}
		candidates = append(candidates, Candidate{ID: id, Score: item.score})
		if len(candidates) == options.Limit {
			break
		}
	}
	return SearchResult{Candidates: candidates, Examined: budget.examined, Truncated: truncated}, nil
}

func greedyAtLevel(source searchSource, query []float32, current uint32, currentScore float64, level int, authorize func(string) bool, budget *searchBudget) (uint32, float64, error) {
	changed := true
	for changed {
		changed = false
		if level > int(source.searchLevel(current)) {
			break
		}
		for _, candidate := range source.searchNeighbors(current, level) {
			if authorize != nil && !authorize(source.searchID(candidate)) {
				continue
			}
			score, err := source.searchScore(query, candidate, budget)
			if err != nil {
				return current, currentScore, err
			}
			if betterNode(score, candidate, currentScore, current) {
				current, currentScore, changed = candidate, score, true
			}
		}
	}
	return current, currentScore, nil
}

func searchLayer(source searchSource, query []float32, starts []scoredNode, effort, level int, authorize func(string) bool, budget *searchBudget) ([]scoredNode, bool, error) {
	frontier := &maxNodeHeap{}
	results := &minNodeHeap{}
	heap.Init(frontier)
	heap.Init(results)
	visited := make(map[uint32]struct{}, effort*2)
	for _, start := range starts {
		if authorize != nil && !authorize(source.searchID(start.index)) {
			continue
		}
		visited[start.index] = struct{}{}
		heap.Push(frontier, start)
		heap.Push(results, start)
	}
	truncated := false
	for frontier.Len() != 0 {
		candidate := heap.Pop(frontier).(scoredNode)
		if results.Len() >= effort {
			worst := (*results)[0]
			if betterNode(worst.score, worst.index, candidate.score, candidate.index) {
				break
			}
		}
		if level > int(source.searchLevel(candidate.index)) {
			continue
		}
		for _, neighbor := range source.searchNeighbors(candidate.index, level) {
			if _, ok := visited[neighbor]; ok {
				continue
			}
			visited[neighbor] = struct{}{}
			if authorize != nil && !authorize(source.searchID(neighbor)) {
				continue
			}
			score, err := source.searchScore(query, neighbor, budget)
			if errors.Is(err, ErrCandidateLimit) {
				truncated = true
				break
			}
			if err != nil {
				return nil, false, err
			}
			item := scoredNode{index: neighbor, score: score}
			if results.Len() < effort || betterNode(score, neighbor, (*results)[0].score, (*results)[0].index) {
				heap.Push(frontier, item)
				heap.Push(results, item)
				if results.Len() > effort {
					heap.Pop(results)
				}
			}
		}
		if truncated {
			break
		}
	}
	out := make([]scoredNode, results.Len())
	copy(out, *results)
	sortScoredNodes(out)
	return out, truncated, nil
}

func authorizedEntryPoint(source searchSource, authorize func(string) bool) (uint32, bool) {
	entryPoint := source.searchEntryPoint()
	if authorize == nil || authorize(source.searchID(entryPoint)) {
		return entryPoint, true
	}
	best := uint32(0)
	found := false
	for index := 0; index < source.searchCount(); index++ {
		candidate := uint32(index)
		if !authorize(source.searchID(candidate)) {
			continue
		}
		if !found || source.searchLevel(candidate) > source.searchLevel(best) || source.searchLevel(candidate) == source.searchLevel(best) && candidate < best {
			best, found = candidate, true
		}
	}
	return best, found
}

func (g *Graph) searchConfiguration() Configuration { return g.configuration }
func (g *Graph) searchCount() int                   { return len(g.nodes) }
func (g *Graph) searchEntryPoint() uint32           { return g.entryPoint }
func (g *Graph) searchMaximumLevel() uint8          { return g.maximumLevel }
func (g *Graph) searchID(index uint32) string       { return g.nodes[index].id.String() }
func (g *Graph) searchLevel(index uint32) uint8     { return g.nodes[index].level }
func (g *Graph) searchNeighbors(index uint32, level int) []uint32 {
	return g.nodes[index].neighbors[level]
}
func (g *Graph) searchScore(query []float32, index uint32, budget *searchBudget) (float64, error) {
	if budget != nil {
		if budget.examined >= budget.maximum {
			return 0, ErrCandidateLimit
		}
		budget.examined++
	}
	return vectorScore(g.configuration.Metric, query, g.nodes[index].vector), nil
}

type searchBudget struct {
	maximum  uint64
	examined uint64
}

type canonicalEntry struct {
	id     uuid.UUID
	vector []float32
}

func canonicalEntries(entries []Entry, configuration Configuration) ([]canonicalEntry, error) {
	out := make([]canonicalEntry, 0, len(entries))
	for _, entry := range entries {
		id, err := uuid.Parse(strings.TrimSpace(entry.ID))
		if err != nil || id == uuid.Nil {
			return nil, fmt.Errorf("%w: identity must be a non-nil UUID", ErrInvalidEntry)
		}
		if err := validateVector(entry.Vector, configuration); err != nil {
			return nil, fmt.Errorf("%w: %s: %v", ErrInvalidEntry, id, err)
		}
		out = append(out, canonicalEntry{id: id, vector: append([]float32(nil), entry.Vector...)})
	}
	sort.Slice(out, func(left, right int) bool { return bytes.Compare(out[left].id[:], out[right].id[:]) < 0 })
	for index := 1; index < len(out); index++ {
		if out[index-1].id == out[index].id {
			return nil, fmt.Errorf("%w: %s", ErrDuplicateEntry, out[index].id)
		}
	}
	return out, nil
}

func validateVector(vector []float32, configuration Configuration) error {
	if len(vector) != int(configuration.Dimensions) {
		return fmt.Errorf("%w: vector dimensions %d want %d", ErrInvalidEntry, len(vector), configuration.Dimensions)
	}
	norm := 0.0
	for _, component := range vector {
		if math.IsNaN(float64(component)) || math.IsInf(float64(component), 0) {
			return fmt.Errorf("%w: vector contains a non-finite component", ErrInvalidEntry)
		}
		norm = math.FMA(float64(component), float64(component), norm)
	}
	if configuration.Metric == indexmodel.MetricCosine && norm == 0 {
		return fmt.Errorf("%w: cosine vector has zero norm", ErrInvalidEntry)
	}
	return nil
}

func vectorScore(metric indexmodel.Metric, left, right []float32) float64 {
	switch metric {
	case indexmodel.MetricInnerProduct:
		total := 0.0
		for index := range left {
			total = math.FMA(float64(left[index]), float64(right[index]), total)
		}
		return total
	case indexmodel.MetricSquaredL2:
		total := 0.0
		for index := range left {
			difference := float64(left[index]) - float64(right[index])
			total = math.FMA(difference, difference, total)
		}
		return -total
	case indexmodel.MetricCosine:
		dot, leftNorm, rightNorm := 0.0, 0.0, 0.0
		for index := range left {
			leftValue, rightValue := float64(left[index]), float64(right[index])
			dot = math.FMA(leftValue, rightValue, dot)
			leftNorm = math.FMA(leftValue, leftValue, leftNorm)
			rightNorm = math.FMA(rightValue, rightValue, rightNorm)
		}
		return dot / math.Sqrt(leftNorm*rightNorm)
	default:
		panic("hnsw: unsupported metric")
	}
}

func deterministicLevel(id uuid.UUID, configuration Configuration) uint8 {
	var raw [24]byte
	copy(raw[:16], id[:])
	binary.LittleEndian.PutUint32(raw[16:20], configuration.MaximumConnections)
	binary.LittleEndian.PutUint32(raw[20:24], configuration.ConstructionEffort)
	digest := sha256.Sum256(raw[:])
	// HNSW's hierarchy uses an exponentially decreasing population. Bind the
	// promotion probability to M so the expected population at level L is
	// N/M^L. The previous fixed one-in-four promotion overpopulated upper layers
	// for the default M=16 and collapsed large, high-dimensional recall.
	value := binary.LittleEndian.Uint64(digest[:8])
	divisor := uint64(configuration.MaximumConnections)
	level := uint8(0)
	for level < maximumLevel && value%divisor == 0 {
		level++
		value /= divisor
	}
	return level
}

type scoredNode struct {
	index uint32
	score float64
}

func betterNode(leftScore float64, leftIndex uint32, rightScore float64, rightIndex uint32) bool {
	return leftScore > rightScore || leftScore == rightScore && leftIndex < rightIndex
}

func sortScoredNodes(values []scoredNode) {
	sort.Slice(values, func(left, right int) bool {
		return betterNode(values[left].score, values[left].index, values[right].score, values[right].index)
	})
}

type maxNodeHeap []scoredNode

func (h maxNodeHeap) Len() int { return len(h) }
func (h maxNodeHeap) Less(left, right int) bool {
	return betterNode(h[left].score, h[left].index, h[right].score, h[right].index)
}
func (h maxNodeHeap) Swap(left, right int) { h[left], h[right] = h[right], h[left] }
func (h *maxNodeHeap) Push(value any)      { *h = append(*h, value.(scoredNode)) }
func (h *maxNodeHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}

type minNodeHeap []scoredNode

func (h minNodeHeap) Len() int { return len(h) }
func (h minNodeHeap) Less(left, right int) bool {
	return betterNode(h[right].score, h[right].index, h[left].score, h[left].index)
}
func (h minNodeHeap) Swap(left, right int) { h[left], h[right] = h[right], h[left] }
func (h *minNodeHeap) Push(value any)      { *h = append(*h, value.(scoredNode)) }
func (h *minNodeHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}

func minInt(left, right int) int {
	if left < right {
		return left
	}
	return right
}
