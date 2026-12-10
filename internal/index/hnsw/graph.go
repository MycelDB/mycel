package hnsw

import (
	"bytes"
	"container/heap"
	"context"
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

type NeighborSelectionMode string

const (
	NeighborSelectionNearest     NeighborSelectionMode = "NEAREST"
	NeighborSelectionDiversified NeighborSelectionMode = "DIVERSIFIED"
)

type Configuration struct {
	Dimensions             uint32
	Metric                 indexmodel.Metric
	MaximumConnections     uint32
	maximumBaseConnections uint32
	ConstructionEffort     uint32
	NeighborSelectionMode  NeighborSelectionMode
	CandidateExtension     bool
	NavigationMode         NavigationMode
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
	Candidates  []Candidate
	Examined    uint64
	UniqueNodes uint64
	Truncated   bool
}

type Graph struct {
	configuration           Configuration
	navigationNormalization float64
	nodes                   []node
	entryPoint              uint32
	maximumLevel            uint8
}

type node struct {
	id            uuid.UUID
	vector        []float32
	navigationAux float64
	level         uint8
	neighbors     [][]uint32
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
	if configuration.NeighborSelectionMode == "" {
		configuration.NeighborSelectionMode = NeighborSelectionDiversified
	}
	if configuration.NavigationMode == "" {
		configuration.NavigationMode = NavigationModeDirectMetric
	}
	return configuration
}

func (configuration Configuration) MaximumBaseConnections() uint32 {
	configuration = configuration.Normalized()
	if configuration.maximumBaseConnections != 0 {
		return configuration.maximumBaseConnections
	}
	return configuration.MaximumConnections * 2
}

// WithMaximumBaseConnections exists for controlled physical-parameter tuning.
// Production construction continues to use the derived default M0 = 2 × M.
func (configuration Configuration) WithMaximumBaseConnections(value uint32) Configuration {
	configuration.maximumBaseConnections = value
	return configuration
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
	maximumBaseConnections := configuration.MaximumBaseConnections()
	if maximumBaseConnections < configuration.MaximumConnections || maximumBaseConnections > configuration.MaximumConnections*2 {
		return fmt.Errorf("%w: maximum base connections must be between M and 2M", ErrInvalidConfiguration)
	}
	switch configuration.NeighborSelectionMode {
	case NeighborSelectionNearest, NeighborSelectionDiversified:
	default:
		return fmt.Errorf("%w: unsupported neighbor selection mode %q", ErrInvalidConfiguration, configuration.NeighborSelectionMode)
	}
	if configuration.CandidateExtension && configuration.NeighborSelectionMode != NeighborSelectionDiversified {
		return fmt.Errorf("%w: candidate extension requires diversified neighbor selection", ErrInvalidConfiguration)
	}
	switch configuration.NavigationMode {
	case NavigationModeDirectMetric:
	case NavigationModeNormalizedCosine:
		if configuration.Metric != indexmodel.MetricCosine {
			return fmt.Errorf("%w: normalized-cosine navigation requires cosine metric", ErrInvalidConfiguration)
		}
	case NavigationModeMIPSAugmentedL2:
		if configuration.Metric != indexmodel.MetricInnerProduct {
			return fmt.Errorf("%w: MIPS navigation requires inner-product metric", ErrInvalidConfiguration)
		}
	default:
		return fmt.Errorf("%w: unsupported navigation mode %q", ErrInvalidConfiguration, configuration.NavigationMode)
	}
	return nil
}

func Build(entries []Entry, configuration Configuration) (*Graph, error) {
	return BuildContext(context.Background(), entries, configuration)
}

func BuildContext(ctx context.Context, entries []Entry, configuration Configuration) (*Graph, error) {
	return buildContext(ctx, entries, configuration, true)
}

// BuildOwnedContext consumes the vector slices in entries. Callers must not
// read or reuse entries after the call. Segment builders use this path to avoid
// retaining a duplicate full-dimensional vector population during construction.
func BuildOwnedContext(ctx context.Context, entries []Entry, configuration Configuration) (*Graph, error) {
	return buildContext(ctx, entries, configuration, false)
}

func buildContext(ctx context.Context, entries []Entry, configuration Configuration, copyVectors bool) (*Graph, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	configuration = configuration.Normalized()
	if err := configuration.Validate(); err != nil {
		return nil, err
	}
	canonical, err := canonicalEntries(ctx, entries, configuration, copyVectors)
	if err != nil {
		return nil, err
	}
	graph := &Graph{configuration: configuration}
	if len(canonical) == 0 {
		return graph, nil
	}
	graph.navigationNormalization = navigationNormalization(canonical, configuration)
	graph.nodes = make([]node, 0, len(canonical))
	for _, entry := range canonical {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := graph.insert(ctx, entry); err != nil {
			return nil, err
		}
	}
	if err := graph.repairLevelZeroReachability(ctx); err != nil {
		return nil, err
	}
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

func (g *Graph) NavigationNormalization() float64 {
	if g == nil {
		return 0
	}
	return g.navigationNormalization
}

func (g *Graph) Search(query []float32, options SearchOptions) (SearchResult, error) {
	return g.SearchContext(context.Background(), query, options)
}

func (g *Graph) SearchContext(ctx context.Context, query []float32, options SearchOptions) (SearchResult, error) {
	if g == nil {
		return SearchResult{}, errors.New("hnsw: graph is nil")
	}
	return search(ctx, g, query, options)
}

func (g *Graph) insert(ctx context.Context, entry canonicalEntry) error {
	level := deterministicLevel(entry.id, g.configuration)
	newIndex := uint32(len(g.nodes))
	// canonicalEntries already copied and validated the vector. Transfer that
	// private copy into the node instead of retaining a second full-dimensional
	// copy during large generation builds.
	newNode := node{id: entry.id, vector: entry.vector, navigationAux: g.navigationAux(entry.vector), level: level, neighbors: make([][]uint32, int(level)+1)}
	if len(g.nodes) == 0 {
		g.nodes = append(g.nodes, newNode)
		g.entryPoint = 0
		g.maximumLevel = level
		return nil
	}

	query := newNode.vector
	source := constructionSearchSource{graph: g, queryAux: newNode.navigationAux}
	current := g.entryPoint
	currentScore := source.score(query, current)
	for layer := int(g.maximumLevel); layer > int(level); layer-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		var err error
		current, currentScore, err = greedyAtLevel(ctx, source, query, current, currentScore, layer, nil, nil)
		if err != nil {
			return err
		}
	}
	g.nodes = append(g.nodes, newNode)
	upper := minInt(int(level), int(g.maximumLevel))
	for layer := upper; layer >= 0; layer-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		candidates, _, err := searchLayer(ctx, source, query, []scoredNode{{index: current, score: currentScore}}, int(g.configuration.ConstructionEffort), layer, nil, nil)
		if err != nil {
			return err
		}
		if g.configuration.NeighborSelectionMode == NeighborSelectionDiversified && g.configuration.CandidateExtension {
			candidates = g.extendCandidates(query, newNode.navigationAux, candidates, layer, int(g.configuration.ConstructionEffort), newIndex)
		}
		selected := g.selectNeighbors(query, newNode.navigationAux, candidates, layer, g.connectionLimit(layer), newIndex)
		for _, candidate := range selected {
			if err := ctx.Err(); err != nil {
				return err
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

func (g *Graph) connectionLimit(level int) int {
	if level == 0 {
		return int(g.configuration.MaximumBaseConnections())
	}
	return int(g.configuration.MaximumConnections)
}

func (g *Graph) extendCandidates(query []float32, queryAux float64, candidates []scoredNode, level, maximum int, excluded uint32) []scoredNode {
	seen := make(map[uint32]struct{}, maximum)
	extended := make([]scoredNode, 0, maximum)
	add := func(candidate uint32, score float64) {
		if len(extended) >= maximum*2 || candidate == excluded || int(candidate) >= len(g.nodes) {
			return
		}
		if _, ok := seen[candidate]; ok {
			return
		}
		seen[candidate] = struct{}{}
		extended = append(extended, scoredNode{index: candidate, score: score})
	}
	for _, candidate := range candidates {
		add(candidate.index, candidate.score)
	}
	for _, candidate := range candidates {
		if level > int(g.nodes[candidate.index].level) {
			continue
		}
		for _, neighbor := range g.nodes[candidate.index].neighbors[level] {
			add(neighbor, g.navigationQueryScore(query, queryAux, g.nodes[neighbor]))
		}
	}
	sortScoredNodes(extended)
	if len(extended) > maximum {
		extended = extended[:maximum]
	}
	return extended
}

func (g *Graph) selectNeighbors(query []float32, queryAux float64, candidates []scoredNode, level, limit int, excluded uint32) []scoredNode {
	seen := make(map[uint32]struct{}, len(candidates))
	ordered := make([]scoredNode, 0, len(candidates))
	for _, candidate := range candidates {
		if candidate.index == excluded || int(candidate.index) >= len(g.nodes) || int(g.nodes[candidate.index].level) < level {
			continue
		}
		if _, ok := seen[candidate.index]; ok {
			continue
		}
		seen[candidate.index] = struct{}{}
		ordered = append(ordered, candidate)
	}
	sortScoredNodes(ordered)
	if g.configuration.NeighborSelectionMode == NeighborSelectionNearest {
		if len(ordered) > limit {
			ordered = ordered[:limit]
		}
		return ordered
	}
	selected := make([]scoredNode, 0, minInt(limit, len(ordered)))
	pruned := make([]scoredNode, 0, len(ordered))
	for _, candidate := range ordered {
		candidateToQuery := g.diversificationScore(query, queryAux, g.nodes[candidate.index])
		occluded := false
		for _, existing := range selected {
			if g.diversificationNodeScore(g.nodes[candidate.index], g.nodes[existing.index]) > candidateToQuery {
				occluded = true
				break
			}
		}
		if occluded {
			pruned = append(pruned, candidate)
			continue
		}
		selected = append(selected, candidate)
		if len(selected) == limit {
			return selected
		}
	}
	// Retain deterministically ordered pruned candidates when diversification
	// alone does not fill the bounded adjacency. This preserves capacity without
	// allowing a dense direction to displace every diverse candidate.
	for _, candidate := range pruned {
		selected = append(selected, candidate)
		if len(selected) == limit {
			break
		}
	}
	return selected
}

func (g *Graph) connectAndPrune(nodeIndex, neighborIndex uint32, level int) {
	neighbors := g.nodes[nodeIndex].neighbors[level]
	position := sort.Search(len(neighbors), func(index int) bool { return neighbors[index] >= neighborIndex })
	if position < len(neighbors) && neighbors[position] == neighborIndex {
		return
	}
	limit := g.connectionLimit(level)
	if len(neighbors) < limit {
		neighbors = append(neighbors, 0)
		copy(neighbors[position+1:], neighbors[position:])
		neighbors[position] = neighborIndex
		g.nodes[nodeIndex].neighbors[level] = neighbors
		return
	}
	candidates := make([]scoredNode, 0, len(neighbors)+1)
	for _, candidate := range neighbors {
		candidates = append(candidates, scoredNode{index: candidate, score: g.navigationNodeScore(g.nodes[nodeIndex], g.nodes[candidate])})
	}
	candidates = append(candidates, scoredNode{index: neighborIndex, score: g.navigationNodeScore(g.nodes[nodeIndex], g.nodes[neighborIndex])})
	sortScoredNodes(candidates)
	selected := g.selectUniqueNeighbors(g.nodes[nodeIndex].vector, g.nodes[nodeIndex].navigationAux, candidates, limit)
	neighbors = neighbors[:0]
	for _, candidate := range selected {
		neighbors = append(neighbors, candidate.index)
	}
	sort.Slice(neighbors, func(left, right int) bool { return neighbors[left] < neighbors[right] })
	g.nodes[nodeIndex].neighbors[level] = neighbors
}

func (g *Graph) selectUniqueNeighbors(query []float32, queryAux float64, ordered []scoredNode, limit int) []scoredNode {
	if g.configuration.NeighborSelectionMode == NeighborSelectionNearest {
		if len(ordered) > limit {
			return ordered[:limit]
		}
		return ordered
	}
	selected := make([]scoredNode, 0, minInt(limit, len(ordered)))
	pruned := make([]scoredNode, 0, len(ordered))
	for _, candidate := range ordered {
		candidateToQuery := g.diversificationScore(query, queryAux, g.nodes[candidate.index])
		occluded := false
		for _, existing := range selected {
			if g.diversificationNodeScore(g.nodes[candidate.index], g.nodes[existing.index]) > candidateToQuery {
				occluded = true
				break
			}
		}
		if occluded {
			pruned = append(pruned, candidate)
		} else {
			selected = append(selected, candidate)
			if len(selected) == limit {
				return selected
			}
		}
	}
	for _, candidate := range pruned {
		selected = append(selected, candidate)
		if len(selected) == limit {
			break
		}
	}
	return selected
}

func (g *Graph) repairLevelZeroReachability(ctx context.Context) error {
	if len(g.nodes) < 2 {
		return nil
	}
	protected := make([]map[uint32]struct{}, len(g.nodes))
	for repairs := 0; repairs < len(g.nodes); repairs++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		reachable := g.levelZeroReachable()
		if len(reachable) == len(g.nodes) {
			return nil
		}
		target := firstUnreachable(reachable, len(g.nodes))
		var source uint32
		var forwardReachable map[uint32]struct{}
		connected := false
		for _, candidate := range g.repairSources(target, reachable, protected) {
			previousNeighbors := append([]uint32(nil), g.nodes[candidate].neighbors[0]...)
			if protected[candidate] == nil {
				protected[candidate] = make(map[uint32]struct{})
			}
			protected[candidate][target] = struct{}{}
			if err := g.connectRequired(candidate, target, protected[candidate]); err != nil {
				return err
			}
			candidateReachable := g.levelZeroReachable()
			if len(candidateReachable) > len(reachable) {
				source, forwardReachable, connected = candidate, candidateReachable, true
				break
			}
			g.nodes[candidate].neighbors[0] = previousNeighbors
			delete(protected[candidate], target)
		}
		if !connected {
			return fmt.Errorf("%w: connectivity repair made no progress", ErrInvalidEntry)
		}

		// Reciprocal repair must not prune the only outgoing connector of the
		// newly reached component. Ordinary HNSW reciprocal insertion is already
		// best-effort after bounded pruning, so retain it only when reachability
		// does not regress.
		previousTargetNeighbors := append([]uint32(nil), g.nodes[target].neighbors[0]...)
		if len(previousTargetNeighbors) < g.connectionLimit(0) {
			if protected[target] == nil {
				protected[target] = make(map[uint32]struct{})
			}
			protected[target][source] = struct{}{}
			if err := g.connectRequired(target, source, protected[target]); err != nil {
				return err
			}
		} else {
			g.connectAndPrune(target, source, 0)
		}
		if len(g.levelZeroReachable()) < len(forwardReachable) {
			g.nodes[target].neighbors[0] = previousTargetNeighbors
			if protected[target] != nil {
				delete(protected[target], source)
			}
		}
	}
	return fmt.Errorf("%w: connectivity repair exceeded graph size", ErrInvalidEntry)
}

func (g *Graph) levelZeroReachable() map[uint32]struct{} {
	reachable := make(map[uint32]struct{}, len(g.nodes))
	queue := []uint32{g.entryPoint}
	reachable[g.entryPoint] = struct{}{}
	for len(queue) != 0 {
		current := queue[0]
		queue = queue[1:]
		for _, neighbor := range g.nodes[current].neighbors[0] {
			if _, ok := reachable[neighbor]; ok {
				continue
			}
			reachable[neighbor] = struct{}{}
			queue = append(queue, neighbor)
		}
	}
	return reachable
}

func firstUnreachable(reachable map[uint32]struct{}, count int) uint32 {
	for index := 0; index < count; index++ {
		candidate := uint32(index)
		if _, ok := reachable[candidate]; !ok {
			return candidate
		}
	}
	return 0
}

func (g *Graph) repairSources(target uint32, reachable map[uint32]struct{}, protected []map[uint32]struct{}) []uint32 {
	type repairCandidate struct {
		index       uint32
		score       float64
		hasCapacity bool
	}
	limit := g.connectionLimit(0)
	candidates := make([]repairCandidate, 0, len(reachable))
	for candidate := range reachable {
		if len(protected[candidate]) >= limit {
			continue
		}
		candidates = append(candidates, repairCandidate{
			index: candidate, score: g.navigationNodeScore(g.nodes[target], g.nodes[candidate]),
			hasCapacity: len(g.nodes[candidate].neighbors[0]) < limit,
		})
	}
	sort.Slice(candidates, func(left, right int) bool {
		if candidates[left].hasCapacity != candidates[right].hasCapacity {
			return candidates[left].hasCapacity
		}
		return betterNode(candidates[left].score, candidates[left].index, candidates[right].score, candidates[right].index)
	})
	out := make([]uint32, len(candidates))
	for index := range candidates {
		out[index] = candidates[index].index
	}
	return out
}

func (g *Graph) connectRequired(nodeIndex, requiredNeighbor uint32, protected map[uint32]struct{}) error {
	limit := g.connectionLimit(0)
	if len(protected) > limit {
		return fmt.Errorf("%w: protected connectivity exceeds level-zero degree", ErrInvalidEntry)
	}
	seen := make(map[uint32]struct{}, len(g.nodes[nodeIndex].neighbors[0])+1)
	candidates := make([]scoredNode, 0, len(g.nodes[nodeIndex].neighbors[0]))
	for _, candidate := range g.nodes[nodeIndex].neighbors[0] {
		if candidate == nodeIndex || candidate == requiredNeighbor {
			continue
		}
		if _, ok := protected[candidate]; ok {
			continue
		}
		if _, ok := seen[candidate]; ok {
			continue
		}
		seen[candidate] = struct{}{}
		candidates = append(candidates, scoredNode{index: candidate, score: g.navigationNodeScore(g.nodes[nodeIndex], g.nodes[candidate])})
	}
	selected := g.selectNeighbors(g.nodes[nodeIndex].vector, g.nodes[nodeIndex].navigationAux, candidates, 0, limit-len(protected), nodeIndex)
	neighbors := make([]uint32, 0, len(selected)+len(protected))
	for _, candidate := range selected {
		neighbors = append(neighbors, candidate.index)
	}
	for candidate := range protected {
		neighbors = append(neighbors, candidate)
	}
	sort.Slice(neighbors, func(left, right int) bool { return neighbors[left] < neighbors[right] })
	g.nodes[nodeIndex].neighbors[0] = neighbors
	return nil
}

type constructionSearchSource struct {
	graph    *Graph
	queryAux float64
}

func (source constructionSearchSource) score(query []float32, index uint32) float64 {
	return source.graph.navigationQueryScore(query, source.queryAux, source.graph.nodes[index])
}

func (source constructionSearchSource) searchConfiguration() Configuration {
	return source.graph.searchConfiguration()
}
func (source constructionSearchSource) searchCount() int { return source.graph.searchCount() }
func (source constructionSearchSource) searchEntryPoint() uint32 {
	return source.graph.searchEntryPoint()
}
func (source constructionSearchSource) searchMaximumLevel() uint8 {
	return source.graph.searchMaximumLevel()
}
func (source constructionSearchSource) searchID(index uint32) string {
	return source.graph.searchID(index)
}
func (source constructionSearchSource) searchLevel(index uint32) uint8 {
	return source.graph.searchLevel(index)
}
func (source constructionSearchSource) searchNeighbors(index uint32, level int) []uint32 {
	return source.graph.searchNeighbors(index, level)
}
func (source constructionSearchSource) searchScore(query []float32, index uint32, budget *searchBudget) (float64, error) {
	if err := budget.charge(index); err != nil {
		return 0, err
	}
	return source.score(query, index), nil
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

func search(ctx context.Context, source searchSource, query []float32, options SearchOptions) (SearchResult, error) {
	if err := ctx.Err(); err != nil {
		return SearchResult{}, err
	}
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
		options.MaximumCandidates = uint64(options.Effort) * uint64(configuration.MaximumBaseConnections()+1)
	}
	if source.searchCount() == 0 {
		return SearchResult{Candidates: []Candidate{}}, nil
	}
	entryPoint, ok, err := authorizedEntryPoint(ctx, source, options.Authorize)
	if err != nil {
		return SearchResult{}, err
	}
	if !ok {
		return SearchResult{Candidates: []Candidate{}}, nil
	}
	if err := ctx.Err(); err != nil {
		return SearchResult{}, err
	}
	budget := searchBudget{maximum: options.MaximumCandidates, seen: make(map[uint32]struct{}, options.Effort*2)}
	current := entryPoint
	currentScore, err := source.searchScore(query, current, &budget)
	if err != nil {
		return SearchResult{}, err
	}
	for level := int(source.searchMaximumLevel()); level > 0; level-- {
		current, currentScore, err = greedyAtLevel(ctx, source, query, current, currentScore, level, options.Authorize, &budget)
		if err != nil {
			if errors.Is(err, ErrCandidateLimit) {
				return SearchResult{Candidates: []Candidate{}, Examined: budget.examined, UniqueNodes: budget.unique, Truncated: true}, nil
			}
			return SearchResult{}, err
		}
	}
	reservoir, truncated, err := searchLayer(ctx, source, query, []scoredNode{{index: current, score: currentScore}}, options.Effort, 0, options.Authorize, &budget)
	if err != nil {
		return SearchResult{}, err
	}
	candidates := make([]Candidate, 0, minInt(options.Limit, len(reservoir)))
	for _, item := range reservoir {
		if err := ctx.Err(); err != nil {
			return SearchResult{}, err
		}
		id := source.searchID(item.index)
		if options.Eligible != nil && !options.Eligible(id) {
			continue
		}
		candidates = append(candidates, Candidate{ID: id, Score: item.score})
		if len(candidates) == options.Limit {
			break
		}
	}
	return SearchResult{Candidates: candidates, Examined: budget.examined, UniqueNodes: budget.unique, Truncated: truncated}, nil
}

func greedyAtLevel(ctx context.Context, source searchSource, query []float32, current uint32, currentScore float64, level int, authorize func(string) bool, budget *searchBudget) (uint32, float64, error) {
	changed := true
	for changed {
		if err := ctx.Err(); err != nil {
			return current, currentScore, err
		}
		changed = false
		if level > int(source.searchLevel(current)) {
			break
		}
		for _, candidate := range source.searchNeighbors(current, level) {
			if err := ctx.Err(); err != nil {
				return current, currentScore, err
			}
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

func searchLayer(ctx context.Context, source searchSource, query []float32, starts []scoredNode, effort, level int, authorize func(string) bool, budget *searchBudget) ([]scoredNode, bool, error) {
	frontier := &maxNodeHeap{}
	results := &minNodeHeap{}
	heap.Init(frontier)
	heap.Init(results)
	visited := make(map[uint32]struct{}, effort*2)
	for _, start := range starts {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if authorize != nil && !authorize(source.searchID(start.index)) {
			continue
		}
		visited[start.index] = struct{}{}
		heap.Push(frontier, start)
		heap.Push(results, start)
	}
	truncated := false
	for frontier.Len() != 0 {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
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
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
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

func authorizedEntryPoint(ctx context.Context, source searchSource, authorize func(string) bool) (uint32, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	entryPoint := source.searchEntryPoint()
	if authorize == nil || authorize(source.searchID(entryPoint)) {
		return entryPoint, true, nil
	}
	best := uint32(0)
	found := false
	for index := 0; index < source.searchCount(); index++ {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		candidate := uint32(index)
		if !authorize(source.searchID(candidate)) {
			continue
		}
		if !found || source.searchLevel(candidate) > source.searchLevel(best) || source.searchLevel(candidate) == source.searchLevel(best) && candidate < best {
			best, found = candidate, true
		}
	}
	return best, found, nil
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
	if err := budget.charge(index); err != nil {
		return 0, err
	}
	return vectorScore(g.configuration.Metric, query, g.nodes[index].vector), nil
}

type searchBudget struct {
	maximum  uint64
	examined uint64
	unique   uint64
	seen     map[uint32]struct{}
}

func (budget *searchBudget) charge(index uint32) error {
	if budget == nil {
		return nil
	}
	if budget.examined >= budget.maximum {
		return ErrCandidateLimit
	}
	budget.examined++
	if _, ok := budget.seen[index]; !ok {
		budget.seen[index] = struct{}{}
		budget.unique++
	}
	return nil
}

type canonicalEntry struct {
	id     uuid.UUID
	vector []float32
}

func canonicalEntries(ctx context.Context, entries []Entry, configuration Configuration, copyVectors bool) ([]canonicalEntry, error) {
	out := make([]canonicalEntry, 0, len(entries))
	for index := range entries {
		entry := entries[index]
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		id, err := uuid.Parse(strings.TrimSpace(entry.ID))
		if err != nil || id == uuid.Nil {
			return nil, fmt.Errorf("%w: identity must be a non-nil UUID", ErrInvalidEntry)
		}
		if err := validateVector(entry.Vector, configuration); err != nil {
			return nil, fmt.Errorf("%w: %s: %v", ErrInvalidEntry, id, err)
		}
		vector := entry.Vector
		if copyVectors {
			vector = append([]float32(nil), entry.Vector...)
		} else {
			entries[index].Vector = nil
		}
		out = append(out, canonicalEntry{id: id, vector: vector})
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

func navigationNormalization(entries []canonicalEntry, configuration Configuration) float64 {
	if configuration.NavigationMode != NavigationModeMIPSAugmentedL2 {
		return 0
	}
	maximumSquaredNorm := 0.0
	for _, entry := range entries {
		if squaredNorm := vectorSquaredNorm(entry.vector); squaredNorm > maximumSquaredNorm {
			maximumSquaredNorm = squaredNorm
		}
	}
	if maximumSquaredNorm == 0 {
		return 1
	}
	return math.Sqrt(maximumSquaredNorm)
}

func (g *Graph) navigationAux(vector []float32) float64 {
	if g.configuration.NavigationMode == NavigationModeNormalizedCosine {
		norm := vectorSquaredNorm(vector)
		if norm == 0 {
			return 0
		}
		return 1 / math.Sqrt(norm)
	}
	if g.configuration.NavigationMode != NavigationModeMIPSAugmentedL2 {
		return 0
	}
	normalizationSquared := g.navigationNormalization * g.navigationNormalization
	if normalizationSquared == 0 {
		return 0
	}
	remaining := 1 - vectorSquaredNorm(vector)/normalizationSquared
	if remaining < 0 && remaining > -1e-12 {
		remaining = 0
	}
	if remaining <= 0 {
		return 0
	}
	return math.Sqrt(remaining)
}

func (g *Graph) navigationQueryScore(query []float32, queryAux float64, candidate node) float64 {
	switch g.configuration.NavigationMode {
	case NavigationModeMIPSAugmentedL2:
		return mipsDataScore(query, queryAux, candidate.vector, candidate.navigationAux, g.navigationNormalization)
	case NavigationModeNormalizedCosine:
		return dotProduct(query, candidate.vector) * queryAux * candidate.navigationAux
	default:
		return vectorScore(g.configuration.Metric, query, candidate.vector)
	}
}

func (g *Graph) navigationNodeScore(left, right node) float64 {
	return g.navigationQueryScore(left.vector, left.navigationAux, right)
}

func (g *Graph) diversificationScore(query []float32, queryAux float64, candidate node) float64 {
	if g.configuration.NavigationMode == NavigationModeDirectMetric && g.configuration.Metric == indexmodel.MetricInnerProduct {
		return cosineScore(query, candidate.vector)
	}
	return g.navigationQueryScore(query, queryAux, candidate)
}

func (g *Graph) diversificationNodeScore(left, right node) float64 {
	if g.configuration.NavigationMode == NavigationModeDirectMetric && g.configuration.Metric == indexmodel.MetricInnerProduct {
		return cosineScore(left.vector, right.vector)
	}
	return g.navigationNodeScore(left, right)
}

func mipsDataScore(left []float32, leftAux float64, right []float32, rightAux, normalization float64) float64 {
	if normalization <= 0 {
		return vectorScore(indexmodel.MetricInnerProduct, left, right)
	}
	inverse := 1 / normalization
	distance := 0.0
	for index := range left {
		difference := (float64(left[index]) - float64(right[index])) * inverse
		distance = math.FMA(difference, difference, distance)
	}
	auxiliaryDifference := leftAux - rightAux
	return -math.FMA(auxiliaryDifference, auxiliaryDifference, distance)
}

func dotProduct(left, right []float32) float64 {
	dot := 0.0
	for index := range left {
		dot = math.FMA(float64(left[index]), float64(right[index]), dot)
	}
	return dot
}

func cosineScore(left, right []float32) float64 {
	dot, leftNorm, rightNorm := 0.0, 0.0, 0.0
	for index := range left {
		leftValue, rightValue := float64(left[index]), float64(right[index])
		dot = math.FMA(leftValue, rightValue, dot)
		leftNorm = math.FMA(leftValue, leftValue, leftNorm)
		rightNorm = math.FMA(rightValue, rightValue, rightNorm)
	}
	if leftNorm == 0 || rightNorm == 0 {
		return 0
	}
	return dot / math.Sqrt(leftNorm*rightNorm)
}

func vectorSquaredNorm(vector []float32) float64 {
	norm := 0.0
	for _, component := range vector {
		norm = math.FMA(float64(component), float64(component), norm)
	}
	return norm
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
		return cosineScore(left, right)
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
