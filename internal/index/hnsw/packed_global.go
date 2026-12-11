package hnsw

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

const (
	packedNeighborEmpty                   = ^uint32(0)
	maximumPackedGlobalFeasibilityBytes   = uint64(512 << 20)
	packedGlobalFeasibilityWorkspaceBytes = uint64(32 << 20)
)

type packedNavigationEncoding string

const (
	packedNavigationFloat32    packedNavigationEncoding = "FLOAT32"
	packedNavigationSignedInt8 packedNavigationEncoding = "SIGNED_INT8"
)

type packedGlobalBuildOptions struct {
	Encoding        packedNavigationEncoding
	ExpectedEntries int
}

// packedGlobalBuilder is a Phase 6H.8A qualification-only streaming builder.
// It is intentionally disconnected from serving storage and retrieval policy.
type packedGlobalBuilder struct {
	graph           *packedGlobalGraph
	expectedEntries int
	lastID          uuid.UUID
	hasLast         bool
	finished        bool
	failed          error
}

// packedGlobalGraph stores one logical topology in contiguous arrays. Physical
// vector-capture ranges do not create separate search graphs.
type packedGlobalGraph struct {
	configuration Configuration
	encoding      packedNavigationEncoding

	ids       []uuid.UUID
	levels    []uint8
	offsets   []uint32
	adjacency []uint32

	floatVectors []float32
	int8Vectors  []int8
	int8Scales   []float32

	entryPoint   uint32
	maximumLevel uint8
}

func newPackedGlobalBuilder(configuration Configuration, options packedGlobalBuildOptions) (*packedGlobalBuilder, error) {
	configuration = configuration.Normalized()
	if err := configuration.Validate(); err != nil {
		return nil, err
	}
	if configuration.NavigationMode != NavigationModeDirectMetric {
		return nil, fmt.Errorf("%w: packed global feasibility supports direct-metric navigation only", ErrInvalidConfiguration)
	}
	if configuration.CandidateExtension {
		return nil, fmt.Errorf("%w: packed global feasibility does not yet support candidate extension", ErrInvalidConfiguration)
	}
	if options.Encoding == "" {
		options.Encoding = packedNavigationFloat32
	}
	switch options.Encoding {
	case packedNavigationFloat32, packedNavigationSignedInt8:
	default:
		return nil, fmt.Errorf("%w: unsupported packed navigation encoding %q", ErrInvalidConfiguration, options.Encoding)
	}
	if options.ExpectedEntries <= 0 || options.ExpectedEntries > MaximumEntries {
		return nil, fmt.Errorf("%w: packed expected entries must be between 1 and %d", ErrInvalidConfiguration, MaximumEntries)
	}
	graph := &packedGlobalGraph{configuration: configuration, encoding: options.Encoding}
	reservedBytes, err := estimatePackedGlobalReservedBytes(options.ExpectedEntries, configuration, options.Encoding)
	if err != nil {
		return nil, err
	}
	if reservedBytes > maximumPackedGlobalFeasibilityBytes-packedGlobalFeasibilityWorkspaceBytes {
		return nil, fmt.Errorf("%w: packed global reservation %d plus workspace exceeds %d bytes", ErrInvalidConfiguration, reservedBytes, maximumPackedGlobalFeasibilityBytes)
	}
	graph.reserve(options.ExpectedEntries)
	return &packedGlobalBuilder{graph: graph, expectedEntries: options.ExpectedEntries}, nil
}

func (builder *packedGlobalBuilder) Add(ctx context.Context, id string, navigation []float32) error {
	if builder == nil || builder.graph == nil {
		return errors.New("hnsw: packed global builder is nil")
	}
	if builder.finished {
		return errors.New("hnsw: packed global builder is finished")
	}
	if builder.failed != nil {
		return fmt.Errorf("hnsw: packed global builder previously failed: %w", builder.failed)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	parsed, err := uuid.Parse(id)
	if err != nil || parsed == uuid.Nil {
		return fmt.Errorf("%w: identity must be a non-nil UUID", ErrInvalidEntry)
	}
	if builder.hasLast && compareUUID(parsed, builder.lastID) <= 0 {
		return fmt.Errorf("%w: packed global identities must be unique and strictly increasing", ErrInvalidEntry)
	}
	if err := validateVector(navigation, builder.graph.configuration); err != nil {
		return fmt.Errorf("%w: %s: %v", ErrInvalidEntry, parsed, err)
	}
	if len(builder.graph.ids) >= builder.expectedEntries {
		return fmt.Errorf("%w: packed global graph exceeds admitted population %d", ErrInvalidEntry, builder.expectedEntries)
	}
	if err := builder.graph.insert(ctx, parsed, navigation); err != nil {
		builder.failed = err
		return err
	}
	if resident := builder.graph.EstimatedResidentBytes(); resident > maximumPackedGlobalFeasibilityBytes-packedGlobalFeasibilityWorkspaceBytes {
		builder.failed = fmt.Errorf("%w: packed global resident bytes %d plus workspace exceed %d", ErrInvalidConfiguration, resident, maximumPackedGlobalFeasibilityBytes)
		return builder.failed
	}
	builder.lastID = parsed
	builder.hasLast = true
	return nil
}

func (builder *packedGlobalBuilder) Finish(ctx context.Context) (*packedGlobalGraph, error) {
	if builder == nil || builder.graph == nil {
		return nil, errors.New("hnsw: packed global builder is nil")
	}
	if builder.finished {
		return nil, errors.New("hnsw: packed global builder is finished")
	}
	if builder.failed != nil {
		return nil, fmt.Errorf("hnsw: packed global builder failed: %w", builder.failed)
	}
	builder.finished = true
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(builder.graph.ids) != builder.expectedEntries {
		return nil, fmt.Errorf("%w: packed global graph contains %d entries, want admitted population %d", ErrInvalidEntry, len(builder.graph.ids), builder.expectedEntries)
	}
	if err := builder.graph.repairLevelZeroReachability(ctx); err != nil {
		return nil, err
	}
	if err := builder.graph.Validate(); err != nil {
		return nil, err
	}
	return builder.graph, nil
}

func (graph *packedGlobalGraph) Search(query []float32, options SearchOptions) (SearchResult, error) {
	return graph.SearchContext(context.Background(), query, options)
}

func (graph *packedGlobalGraph) SearchContext(ctx context.Context, query []float32, options SearchOptions) (SearchResult, error) {
	if graph == nil {
		return SearchResult{}, errors.New("hnsw: packed global graph is nil")
	}
	source, err := graph.newSearchSource(query)
	if err != nil {
		return SearchResult{}, err
	}
	return search(ctx, source, query, options)
}

// searchContextWithUpperBeam is a Phase 6H.8A qualification-only search
// variant. It retains one entry point and one execution-wide budget while
// carrying a bounded candidate beam through upper layers instead of collapsing
// every layer to one greedy node.
func (graph *packedGlobalGraph) searchContextWithUpperBeam(ctx context.Context, query []float32, options SearchOptions, upperBeam int) (SearchResult, error) {
	if upperBeam <= 1 {
		return graph.SearchContext(ctx, query, options)
	}
	if graph == nil {
		return SearchResult{}, errors.New("hnsw: packed global graph is nil")
	}
	source, err := graph.newSearchSource(query)
	if err != nil {
		return SearchResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return SearchResult{}, err
	}
	configuration := source.searchConfiguration()
	if options.Limit <= 0 {
		return SearchResult{}, fmt.Errorf("%w: search limit must be positive", ErrInvalidConfiguration)
	}
	if options.Effort < options.Limit {
		options.Effort = options.Limit
	}
	if options.Effort <= 0 || options.Effort > int(MaximumConstructionEffort) {
		return SearchResult{}, fmt.Errorf("%w: search effort must be between 1 and %d", ErrInvalidConfiguration, MaximumConstructionEffort)
	}
	if upperBeam > int(MaximumConstructionEffort) {
		return SearchResult{}, fmt.Errorf("%w: upper-layer beam must not exceed %d", ErrInvalidConfiguration, MaximumConstructionEffort)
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
	budget := searchBudget{maximum: options.MaximumCandidates, seen: make(map[uint32]struct{}, options.Effort*2)}
	entryScore, err := source.searchScore(query, entryPoint, &budget)
	if err != nil {
		return SearchResult{}, err
	}
	starts := []scoredNode{{index: entryPoint, score: entryScore}}
	for level := int(source.searchMaximumLevel()); level > 0; level-- {
		next, truncated, searchErr := searchLayer(ctx, source, query, starts, upperBeam, level, options.Authorize, &budget)
		if searchErr != nil {
			return SearchResult{}, searchErr
		}
		if truncated {
			return SearchResult{Candidates: []Candidate{}, Examined: budget.examined, UniqueNodes: budget.unique, Truncated: true}, nil
		}
		starts = next
		if len(starts) == 0 {
			return SearchResult{Candidates: []Candidate{}, Examined: budget.examined, UniqueNodes: budget.unique}, nil
		}
	}
	reservoir, truncated, err := searchLayer(ctx, source, query, starts, options.Effort, 0, options.Authorize, &budget)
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

func (graph *packedGlobalGraph) Count() uint64 {
	if graph == nil {
		return 0
	}
	return uint64(len(graph.ids))
}

func (graph *packedGlobalGraph) AdjacencySlots() uint64 {
	if graph == nil {
		return 0
	}
	return uint64(len(graph.adjacency))
}

func (graph *packedGlobalGraph) EstimatedResidentBytes() uint64 {
	if graph == nil {
		return 0
	}
	return uint64(cap(graph.ids))*16 + uint64(cap(graph.levels)) + uint64(cap(graph.offsets))*4 + uint64(cap(graph.adjacency))*4 + uint64(cap(graph.floatVectors))*4 + uint64(cap(graph.int8Vectors)) + uint64(cap(graph.int8Scales))*4
}

func estimatePackedGlobalReservedBytes(entries int, configuration Configuration, encoding packedNavigationEncoding) (uint64, error) {
	if entries <= 0 {
		return 0, nil
	}
	count := uint64(entries)
	dimensions := uint64(configuration.Dimensions)
	maximumConnections := uint64(configuration.MaximumConnections)
	baseConnections := uint64(configuration.MaximumBaseConnections())
	upperMemberships := uint64(0)
	if maximumConnections > 1 {
		upperMemberships = (count + maximumConnections - 2) / (maximumConnections - 1)
	}
	adjacencySlots, ok := multiplyUint64(count, baseConnections)
	if !ok {
		return 0, fmt.Errorf("%w: packed global base adjacency overflows", ErrInvalidConfiguration)
	}
	upperSlots, ok := multiplyUint64(upperMemberships, maximumConnections)
	if !ok || adjacencySlots > ^uint64(0)-upperSlots {
		return 0, fmt.Errorf("%w: packed global upper adjacency overflows", ErrInvalidConfiguration)
	}
	adjacencySlots += upperSlots
	vectorValues, ok := multiplyUint64(count, dimensions)
	if !ok {
		return 0, fmt.Errorf("%w: packed global navigation values overflow", ErrInvalidConfiguration)
	}
	bytes := count*16 + count + count*4 + adjacencySlots*4
	switch encoding {
	case packedNavigationFloat32:
		if vectorValues > (^uint64(0)-bytes)/4 {
			return 0, fmt.Errorf("%w: packed global Float32 navigation bytes overflow", ErrInvalidConfiguration)
		}
		bytes += vectorValues * 4
	case packedNavigationSignedInt8:
		if vectorValues > ^uint64(0)-bytes-count*4 {
			return 0, fmt.Errorf("%w: packed global signed-int8 navigation bytes overflow", ErrInvalidConfiguration)
		}
		bytes += vectorValues + count*4
	default:
		return 0, fmt.Errorf("%w: packed navigation encoding is invalid", ErrInvalidConfiguration)
	}
	return bytes, nil
}

func (graph *packedGlobalGraph) reserve(entries int) {
	if graph == nil || entries <= 0 {
		return
	}
	graph.ids = make([]uuid.UUID, 0, entries)
	graph.levels = make([]uint8, 0, entries)
	graph.offsets = make([]uint32, 0, entries)
	dimensions := int(graph.configuration.Dimensions)
	if graph.encoding == packedNavigationFloat32 {
		graph.floatVectors = make([]float32, 0, entries*dimensions)
	} else {
		graph.int8Vectors = make([]int8, 0, entries*dimensions)
		graph.int8Scales = make([]float32, 0, entries)
	}
	baseSlots := entries * graph.connectionLimit(0)
	upperSlots := 0
	if maximumConnections := int(graph.configuration.MaximumConnections); maximumConnections > 1 {
		upperSlots = ((entries + maximumConnections - 2) / (maximumConnections - 1)) * maximumConnections
	}
	graph.adjacency = make([]uint32, 0, baseSlots+upperSlots)
}

func (graph *packedGlobalGraph) Validate() error {
	if graph == nil {
		return errors.New("hnsw: packed global graph is nil")
	}
	count := len(graph.ids)
	if count == 0 || len(graph.levels) != count || len(graph.offsets) != count || int(graph.entryPoint) >= count {
		return fmt.Errorf("%w: packed global graph shape is invalid", ErrInvalidEntry)
	}
	dimensions := int(graph.configuration.Dimensions)
	switch graph.encoding {
	case packedNavigationFloat32:
		if len(graph.floatVectors) != count*dimensions || len(graph.int8Vectors) != 0 || len(graph.int8Scales) != 0 {
			return fmt.Errorf("%w: packed Float32 navigation shape is invalid", ErrInvalidEntry)
		}
	case packedNavigationSignedInt8:
		if len(graph.int8Vectors) != count*dimensions || len(graph.int8Scales) != count || len(graph.floatVectors) != 0 {
			return fmt.Errorf("%w: packed signed-int8 navigation shape is invalid", ErrInvalidEntry)
		}
	default:
		return fmt.Errorf("%w: packed navigation encoding is invalid", ErrInvalidEntry)
	}
	maximumLevel := uint8(0)
	for index := 0; index < count; index++ {
		if index > 0 && compareUUID(graph.ids[index-1], graph.ids[index]) >= 0 {
			return fmt.Errorf("%w: packed identities are not strictly increasing", ErrInvalidEntry)
		}
		level := graph.levels[index]
		if level > maximumLevel {
			maximumLevel = level
		}
		for layer := 0; layer <= int(level); layer++ {
			neighbors := graph.neighbors(uint32(index), layer)
			if len(neighbors) > graph.connectionLimit(layer) {
				return fmt.Errorf("%w: packed degree exceeds level bound", ErrInvalidEntry)
			}
			for neighborIndex, neighbor := range neighbors {
				if int(neighbor) >= count || neighbor == uint32(index) || neighborIndex > 0 && neighbors[neighborIndex-1] >= neighbor {
					return fmt.Errorf("%w: packed adjacency is invalid", ErrInvalidEntry)
				}
				if int(graph.levels[neighbor]) < layer {
					return fmt.Errorf("%w: packed adjacency targets a node below the level", ErrInvalidEntry)
				}
			}
		}
	}
	if graph.maximumLevel != maximumLevel || graph.levels[graph.entryPoint] != maximumLevel {
		return fmt.Errorf("%w: packed entry point or maximum level is invalid", ErrInvalidEntry)
	}
	if len(graph.levelZeroReachable()) != count {
		return fmt.Errorf("%w: packed level zero is not reachable from the entry point", ErrInvalidEntry)
	}
	return nil
}

func (graph *packedGlobalGraph) insert(ctx context.Context, id uuid.UUID, navigation []float32) error {
	level := deterministicLevel(id, graph.configuration)
	newIndex := uint32(len(graph.ids))
	if len(graph.ids) == 0 {
		if err := graph.appendNode(id, level, navigation); err != nil {
			return err
		}
		graph.entryPoint = 0
		graph.maximumLevel = level
		return nil
	}

	source, err := graph.newSearchSource(navigation)
	if err != nil {
		return err
	}
	current := graph.entryPoint
	currentScore, err := source.searchScore(navigation, current, nil)
	if err != nil {
		return err
	}
	for layer := int(graph.maximumLevel); layer > int(level); layer-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		current, currentScore, err = greedyAtLevel(ctx, source, navigation, current, currentScore, layer, nil, nil)
		if err != nil {
			return err
		}
	}
	if err := graph.appendNode(id, level, navigation); err != nil {
		return err
	}
	upper := minInt(int(level), int(graph.maximumLevel))
	for layer := upper; layer >= 0; layer-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		candidates, _, err := searchLayer(ctx, source, navigation, []scoredNode{{index: current, score: currentScore}}, int(graph.configuration.ConstructionEffort), layer, nil, nil)
		if err != nil {
			return err
		}
		selected := graph.selectNeighbors(source, candidates, layer, graph.connectionLimit(layer), newIndex)
		indices := make([]uint32, len(selected))
		for index, candidate := range selected {
			indices[index] = candidate.index
			graph.connectAndPrune(candidate.index, newIndex, layer)
		}
		graph.setNeighbors(newIndex, layer, indices)
		if len(candidates) != 0 {
			current = candidates[0].index
			currentScore = candidates[0].score
		}
	}
	if level > graph.maximumLevel {
		graph.entryPoint = newIndex
		graph.maximumLevel = level
	}
	return nil
}

func (graph *packedGlobalGraph) appendNode(id uuid.UUID, level uint8, navigation []float32) error {
	capacity := graph.connectionLimit(0) + int(level)*graph.connectionLimit(1)
	if uint64(len(graph.adjacency))+uint64(capacity) > uint64(packedNeighborEmpty) {
		return fmt.Errorf("%w: packed adjacency exceeds UInt32 addressing", ErrInvalidEntry)
	}
	graph.ids = append(graph.ids, id)
	graph.levels = append(graph.levels, level)
	graph.offsets = append(graph.offsets, uint32(len(graph.adjacency)))
	for index := 0; index < capacity; index++ {
		graph.adjacency = append(graph.adjacency, packedNeighborEmpty)
	}
	switch graph.encoding {
	case packedNavigationFloat32:
		graph.floatVectors = append(graph.floatVectors, navigation...)
	case packedNavigationSignedInt8:
		encoded, err := quantizeSignedInt8Navigation(navigation)
		if err != nil {
			return err
		}
		graph.int8Vectors = append(graph.int8Vectors, encoded.values...)
		graph.int8Scales = append(graph.int8Scales, encoded.scale)
	default:
		return fmt.Errorf("%w: packed navigation encoding is invalid", ErrInvalidConfiguration)
	}
	return nil
}

func (graph *packedGlobalGraph) connectionLimit(level int) int {
	if level == 0 {
		return int(graph.configuration.MaximumBaseConnections())
	}
	return int(graph.configuration.MaximumConnections)
}

func (graph *packedGlobalGraph) neighborSlots(index uint32, level int) []uint32 {
	if int(index) >= len(graph.ids) || level < 0 || level > int(graph.levels[index]) {
		return nil
	}
	start := int(graph.offsets[index])
	if level == 0 {
		return graph.adjacency[start : start+graph.connectionLimit(0)]
	}
	start += graph.connectionLimit(0) + (level-1)*graph.connectionLimit(1)
	return graph.adjacency[start : start+graph.connectionLimit(1)]
}

func (graph *packedGlobalGraph) neighbors(index uint32, level int) []uint32 {
	slots := graph.neighborSlots(index, level)
	end := sort.Search(len(slots), func(position int) bool { return slots[position] == packedNeighborEmpty })
	return slots[:end]
}

func (graph *packedGlobalGraph) setNeighbors(index uint32, level int, neighbors []uint32) {
	slots := graph.neighborSlots(index, level)
	for position := range slots {
		slots[position] = packedNeighborEmpty
	}
	unique := neighbors[:0]
	for _, neighbor := range neighbors {
		if neighbor == index || int(neighbor) >= len(graph.ids) {
			continue
		}
		unique = append(unique, neighbor)
	}
	sort.Slice(unique, func(left, right int) bool { return unique[left] < unique[right] })
	write := 0
	for _, neighbor := range unique {
		if write > 0 && unique[write-1] == neighbor {
			continue
		}
		unique[write] = neighbor
		write++
	}
	unique = unique[:write]
	if len(unique) > len(slots) {
		unique = unique[:len(slots)]
	}
	copy(slots, unique)
}

func (graph *packedGlobalGraph) selectNeighbors(source *packedGlobalSearchSource, candidates []scoredNode, level, limit int, excluded uint32) []scoredNode {
	seen := make(map[uint32]struct{}, len(candidates))
	ordered := make([]scoredNode, 0, len(candidates))
	for _, candidate := range candidates {
		if candidate.index == excluded || int(candidate.index) >= len(graph.ids) || int(graph.levels[candidate.index]) < level {
			continue
		}
		if _, ok := seen[candidate.index]; ok {
			continue
		}
		seen[candidate.index] = struct{}{}
		ordered = append(ordered, candidate)
	}
	sortScoredNodes(ordered)
	if graph.configuration.NeighborSelectionMode == NeighborSelectionNearest {
		if len(ordered) > limit {
			ordered = ordered[:limit]
		}
		return ordered
	}
	selected := make([]scoredNode, 0, minInt(limit, len(ordered)))
	pruned := make([]scoredNode, 0, len(ordered))
	for _, candidate := range ordered {
		candidateToQuery, err := graph.diversificationQueryScore(source, candidate.index)
		if err != nil {
			continue
		}
		occluded := false
		for _, existing := range selected {
			if graph.diversificationNodeScore(candidate.index, existing.index) > candidateToQuery {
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
	for _, candidate := range pruned {
		selected = append(selected, candidate)
		if len(selected) == limit {
			break
		}
	}
	return selected
}

func (graph *packedGlobalGraph) selectNodeNeighbors(nodeIndex uint32, candidates []scoredNode, limit int) []scoredNode {
	sortScoredNodes(candidates)
	if graph.configuration.NeighborSelectionMode == NeighborSelectionNearest {
		if len(candidates) > limit {
			candidates = candidates[:limit]
		}
		return candidates
	}
	selected := make([]scoredNode, 0, minInt(limit, len(candidates)))
	pruned := make([]scoredNode, 0, len(candidates))
	for _, candidate := range candidates {
		candidateToNode := graph.diversificationNodeScore(nodeIndex, candidate.index)
		occluded := false
		for _, existing := range selected {
			if graph.diversificationNodeScore(candidate.index, existing.index) > candidateToNode {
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

func (graph *packedGlobalGraph) connectAndPrune(nodeIndex, neighborIndex uint32, level int) {
	current := graph.neighbors(nodeIndex, level)
	position := sort.Search(len(current), func(index int) bool { return current[index] >= neighborIndex })
	if position < len(current) && current[position] == neighborIndex {
		return
	}
	limit := graph.connectionLimit(level)
	if len(current) < limit {
		updated := make([]uint32, 0, len(current)+1)
		updated = append(updated, current[:position]...)
		updated = append(updated, neighborIndex)
		updated = append(updated, current[position:]...)
		graph.setNeighbors(nodeIndex, level, updated)
		return
	}
	candidates := make([]scoredNode, 0, len(current)+1)
	for _, candidate := range current {
		candidates = append(candidates, scoredNode{index: candidate, score: graph.nodeScore(nodeIndex, candidate)})
	}
	candidates = append(candidates, scoredNode{index: neighborIndex, score: graph.nodeScore(nodeIndex, neighborIndex)})
	selected := graph.selectNodeNeighbors(nodeIndex, candidates, limit)
	updated := make([]uint32, len(selected))
	for index, candidate := range selected {
		updated[index] = candidate.index
	}
	graph.setNeighbors(nodeIndex, level, updated)
}

func (graph *packedGlobalGraph) repairLevelZeroReachability(ctx context.Context) error {
	if len(graph.ids) < 2 {
		return nil
	}
	protected := make([]map[uint32]struct{}, len(graph.ids))
	for repairs := 0; repairs < len(graph.ids); repairs++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		reachable := graph.levelZeroReachable()
		if len(reachable) == len(graph.ids) {
			return nil
		}
		target := firstUnreachable(reachable, len(graph.ids))
		var source uint32
		var forwardReachable map[uint32]struct{}
		connected := false
		for _, candidate := range graph.repairSources(target, reachable, protected) {
			previous := append([]uint32(nil), graph.neighbors(candidate, 0)...)
			if protected[candidate] == nil {
				protected[candidate] = make(map[uint32]struct{})
			}
			protected[candidate][target] = struct{}{}
			if err := graph.connectRequired(candidate, target, protected[candidate]); err != nil {
				return err
			}
			candidateReachable := graph.levelZeroReachable()
			if len(candidateReachable) > len(reachable) {
				source, forwardReachable, connected = candidate, candidateReachable, true
				break
			}
			graph.setNeighbors(candidate, 0, previous)
			delete(protected[candidate], target)
		}
		if !connected {
			return fmt.Errorf("%w: packed connectivity repair made no progress", ErrInvalidEntry)
		}
		previousTarget := append([]uint32(nil), graph.neighbors(target, 0)...)
		if len(previousTarget) < graph.connectionLimit(0) {
			if protected[target] == nil {
				protected[target] = make(map[uint32]struct{})
			}
			protected[target][source] = struct{}{}
			if err := graph.connectRequired(target, source, protected[target]); err != nil {
				return err
			}
		} else {
			graph.connectAndPrune(target, source, 0)
		}
		if len(graph.levelZeroReachable()) < len(forwardReachable) {
			graph.setNeighbors(target, 0, previousTarget)
			delete(protected[target], source)
		}
	}
	return fmt.Errorf("%w: packed connectivity repair exceeded graph size", ErrInvalidEntry)
}

func (graph *packedGlobalGraph) levelZeroReachable() map[uint32]struct{} {
	reachable := make(map[uint32]struct{}, len(graph.ids))
	if len(graph.ids) == 0 {
		return reachable
	}
	queue := []uint32{graph.entryPoint}
	reachable[graph.entryPoint] = struct{}{}
	for len(queue) != 0 {
		current := queue[0]
		queue = queue[1:]
		for _, neighbor := range graph.neighbors(current, 0) {
			if _, ok := reachable[neighbor]; ok {
				continue
			}
			reachable[neighbor] = struct{}{}
			queue = append(queue, neighbor)
		}
	}
	return reachable
}

func (graph *packedGlobalGraph) repairSources(target uint32, reachable map[uint32]struct{}, protected []map[uint32]struct{}) []uint32 {
	type candidate struct {
		index       uint32
		score       float64
		hasCapacity bool
	}
	limit := graph.connectionLimit(0)
	values := make([]candidate, 0, len(reachable))
	for index := range reachable {
		if len(protected[index]) >= limit {
			continue
		}
		values = append(values, candidate{index: index, score: graph.nodeScore(target, index), hasCapacity: len(graph.neighbors(index, 0)) < limit})
	}
	sort.Slice(values, func(left, right int) bool {
		if values[left].hasCapacity != values[right].hasCapacity {
			return values[left].hasCapacity
		}
		return betterNode(values[left].score, values[left].index, values[right].score, values[right].index)
	})
	out := make([]uint32, len(values))
	for index := range values {
		out[index] = values[index].index
	}
	return out
}

func (graph *packedGlobalGraph) connectRequired(nodeIndex, required uint32, protected map[uint32]struct{}) error {
	limit := graph.connectionLimit(0)
	if len(protected) > limit {
		return fmt.Errorf("%w: packed protected connectivity exceeds level-zero degree", ErrInvalidEntry)
	}
	seen := make(map[uint32]struct{}, len(graph.neighbors(nodeIndex, 0))+1)
	candidates := make([]scoredNode, 0, len(graph.neighbors(nodeIndex, 0)))
	for _, candidate := range graph.neighbors(nodeIndex, 0) {
		if candidate == nodeIndex || candidate == required {
			continue
		}
		if _, ok := protected[candidate]; ok {
			continue
		}
		if _, ok := seen[candidate]; ok {
			continue
		}
		seen[candidate] = struct{}{}
		candidates = append(candidates, scoredNode{index: candidate, score: graph.nodeScore(nodeIndex, candidate)})
	}
	selected := graph.selectNodeNeighbors(nodeIndex, candidates, limit-len(protected))
	neighbors := make([]uint32, 0, len(selected)+len(protected))
	for _, candidate := range selected {
		neighbors = append(neighbors, candidate.index)
	}
	for candidate := range protected {
		neighbors = append(neighbors, candidate)
	}
	graph.setNeighbors(nodeIndex, 0, neighbors)
	return nil
}

func (graph *packedGlobalGraph) newSearchSource(query []float32) (*packedGlobalSearchSource, error) {
	if err := validateVector(query, graph.configuration); err != nil {
		return nil, err
	}
	source := &packedGlobalSearchSource{graph: graph, query: query}
	if graph.encoding == packedNavigationSignedInt8 {
		encoded, err := quantizeSignedInt8Navigation(query)
		if err != nil {
			return nil, err
		}
		source.encodedQuery = encoded
	}
	return source, nil
}

func (graph *packedGlobalGraph) floatVector(index uint32) []float32 {
	dimensions := int(graph.configuration.Dimensions)
	start := int(index) * dimensions
	return graph.floatVectors[start : start+dimensions]
}

func (graph *packedGlobalGraph) int8Vector(index uint32) signedInt8NavigationVector {
	dimensions := int(graph.configuration.Dimensions)
	start := int(index) * dimensions
	return signedInt8NavigationVector{values: graph.int8Vectors[start : start+dimensions], scale: graph.int8Scales[index]}
}

func (graph *packedGlobalGraph) nodeScore(left, right uint32) float64 {
	if graph.encoding == packedNavigationFloat32 {
		return vectorScore(graph.configuration.Metric, graph.floatVector(left), graph.floatVector(right))
	}
	return graph.encodedScore(graph.int8Vector(left), graph.int8Vector(right))
}

func (graph *packedGlobalGraph) diversificationNodeScore(left, right uint32) float64 {
	if graph.configuration.Metric != indexmodel.MetricInnerProduct {
		return graph.nodeScore(left, right)
	}
	if graph.encoding == packedNavigationFloat32 {
		return cosineScore(graph.floatVector(left), graph.floatVector(right))
	}
	return encodedCosineScore(graph.int8Vector(left), graph.int8Vector(right))
}

func (graph *packedGlobalGraph) diversificationQueryScore(source *packedGlobalSearchSource, candidate uint32) (float64, error) {
	if graph.configuration.Metric != indexmodel.MetricInnerProduct {
		return source.score(candidate)
	}
	if graph.encoding == packedNavigationFloat32 {
		return cosineScore(source.query, graph.floatVector(candidate)), nil
	}
	return encodedCosineScore(source.encodedQuery, graph.int8Vector(candidate)), nil
}

func (graph *packedGlobalGraph) encodedScore(left, right signedInt8NavigationVector) float64 {
	switch graph.configuration.Metric {
	case indexmodel.MetricInnerProduct:
		score, _ := signedInt8NavigationScore(left, right)
		return score
	case indexmodel.MetricCosine:
		return encodedCosineScore(left, right)
	case indexmodel.MetricSquaredL2:
		total := 0.0
		for index := range left.values {
			leftValue := float64(left.values[index]) * float64(left.scale)
			rightValue := float64(right.values[index]) * float64(right.scale)
			difference := leftValue - rightValue
			total = math.FMA(difference, difference, total)
		}
		return -total
	default:
		panic("hnsw: unsupported packed metric")
	}
}

func encodedCosineScore(left, right signedInt8NavigationVector) float64 {
	var dot, leftNorm, rightNorm int64
	for index := range left.values {
		leftValue, rightValue := int64(left.values[index]), int64(right.values[index])
		dot += leftValue * rightValue
		leftNorm += leftValue * leftValue
		rightNorm += rightValue * rightValue
	}
	if leftNorm == 0 || rightNorm == 0 {
		return 0
	}
	return float64(dot) / math.Sqrt(float64(leftNorm)*float64(rightNorm))
}

type packedGlobalSearchSource struct {
	graph        *packedGlobalGraph
	query        []float32
	encodedQuery signedInt8NavigationVector
}

func (source *packedGlobalSearchSource) searchConfiguration() Configuration {
	return source.graph.configuration
}
func (source *packedGlobalSearchSource) searchCount() int          { return len(source.graph.ids) }
func (source *packedGlobalSearchSource) searchEntryPoint() uint32  { return source.graph.entryPoint }
func (source *packedGlobalSearchSource) searchMaximumLevel() uint8 { return source.graph.maximumLevel }
func (source *packedGlobalSearchSource) searchID(index uint32) string {
	return source.graph.ids[index].String()
}
func (source *packedGlobalSearchSource) searchLevel(index uint32) uint8 {
	return source.graph.levels[index]
}
func (source *packedGlobalSearchSource) searchNeighbors(index uint32, level int) []uint32 {
	return source.graph.neighbors(index, level)
}

func (source *packedGlobalSearchSource) searchScore(query []float32, index uint32, budget *searchBudget) (float64, error) {
	if err := budget.charge(index); err != nil {
		return 0, err
	}
	if source.query == nil {
		source.query = query
	}
	return source.score(index)
}

func (source *packedGlobalSearchSource) score(index uint32) (float64, error) {
	if source.graph.encoding == packedNavigationFloat32 {
		return vectorScore(source.graph.configuration.Metric, source.query, source.graph.floatVector(index)), nil
	}
	if len(source.encodedQuery.values) == 0 {
		return 0, errors.New("hnsw: packed signed-int8 query is unavailable")
	}
	return source.graph.encodedScore(source.encodedQuery, source.graph.int8Vector(index)), nil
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
