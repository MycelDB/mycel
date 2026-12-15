package execution

import (
	"context"
	"fmt"
	"math"
	"sync"

	querylogical "github.com/myceldb/mycel/internal/query/logical"
)

const (
	defaultMaxRetrievalPaths           int64 = 8
	defaultMaxTermExpansions           int64 = 1_000
	defaultMaxCandidates               int64 = 50_000
	defaultMaxIndexEntries             int64 = 1_000_000
	defaultMaxStartNodes               int64 = 1_000
	defaultMaxNodesLoaded              int64 = 50_000
	defaultMaxEdgesLoaded              int64 = 50_000
	defaultMaxAdjacencyCalls           int64 = 10_000
	defaultMaxIntermediateRows         int64 = 50_000
	defaultMaxOutputRows               int64 = 10_000
	defaultMaxSemanticCandidates       int64 = 1_000
	defaultMaxVectorsScored            int64 = 100_000
	defaultMaxAuthoritativeVectorBytes int64 = 512 << 20
	defaultMaxMemoryBytes              int64 = 128 << 20
	defaultMaxTraversalDepth                 = 8
	defaultMaxParallelWorkers                = 8
	defaultMaxExecutionMillis          int64 = 30_000
)

// Budget is resolved before execution. Zero input fields are replaced with
// finite defaults; no operator interprets zero as an unbounded allowance.
type Budget struct {
	MaxRetrievalPaths           int64
	MaxTermExpansions           int64
	MaxCandidates               int64
	MaxIndexEntries             int64
	MaxStartNodes               int64
	MaxNodesLoaded              int64
	MaxEdgesLoaded              int64
	MaxAdjacencyCalls           int64
	MaxIntermediateRows         int64
	MaxOutputRows               int64
	MaxSemanticCandidates       int64
	MaxVectorsScored            int64
	MaxAuthoritativeVectorBytes int64
	MaxMemoryBytes              int64
	MaxTraversalDepth           int
	MaxParallelWorkers          int
	MaxExecutionMillis          int64
	BatchSize                   int
}

// ResolveBudget applies finite defaults and optionally tightens caller bounds
// with static physical-plan limits. Negative limits are rejected by NewTracker.
func ResolveBudget(requested Budget, static Budget) Budget {
	resolved := Budget{
		MaxRetrievalPaths:           resolveLimit(requested.MaxRetrievalPaths, defaultMaxRetrievalPaths),
		MaxTermExpansions:           resolveLimit(requested.MaxTermExpansions, defaultMaxTermExpansions),
		MaxCandidates:               resolveLimit(requested.MaxCandidates, defaultMaxCandidates),
		MaxIndexEntries:             resolveLimit(requested.MaxIndexEntries, defaultMaxIndexEntries),
		MaxStartNodes:               resolveLimit(requested.MaxStartNodes, defaultMaxStartNodes),
		MaxNodesLoaded:              resolveLimit(requested.MaxNodesLoaded, defaultMaxNodesLoaded),
		MaxEdgesLoaded:              resolveLimit(requested.MaxEdgesLoaded, defaultMaxEdgesLoaded),
		MaxAdjacencyCalls:           resolveLimit(requested.MaxAdjacencyCalls, defaultMaxAdjacencyCalls),
		MaxIntermediateRows:         resolveLimit(requested.MaxIntermediateRows, defaultMaxIntermediateRows),
		MaxOutputRows:               resolveLimit(requested.MaxOutputRows, defaultMaxOutputRows),
		MaxSemanticCandidates:       resolveLimit(requested.MaxSemanticCandidates, defaultMaxSemanticCandidates),
		MaxVectorsScored:            resolveLimit(requested.MaxVectorsScored, defaultMaxVectorsScored),
		MaxAuthoritativeVectorBytes: resolveLimit(requested.MaxAuthoritativeVectorBytes, defaultMaxAuthoritativeVectorBytes),
		MaxMemoryBytes:              resolveLimit(requested.MaxMemoryBytes, defaultMaxMemoryBytes),
		MaxTraversalDepth:           resolveIntLimit(requested.MaxTraversalDepth, defaultMaxTraversalDepth),
		MaxParallelWorkers:          resolveIntLimit(requested.MaxParallelWorkers, defaultMaxParallelWorkers),
		MaxExecutionMillis:          resolveLimit(requested.MaxExecutionMillis, defaultMaxExecutionMillis),
		BatchSize:                   resolveIntLimit(requested.BatchSize, DefaultBatchSize),
	}
	resolved.MaxRetrievalPaths = tighten(resolved.MaxRetrievalPaths, static.MaxRetrievalPaths)
	resolved.MaxTermExpansions = tighten(resolved.MaxTermExpansions, static.MaxTermExpansions)
	resolved.MaxCandidates = tighten(resolved.MaxCandidates, static.MaxCandidates)
	resolved.MaxIndexEntries = tighten(resolved.MaxIndexEntries, static.MaxIndexEntries)
	resolved.MaxStartNodes = tighten(resolved.MaxStartNodes, static.MaxStartNodes)
	resolved.MaxNodesLoaded = tighten(resolved.MaxNodesLoaded, static.MaxNodesLoaded)
	resolved.MaxEdgesLoaded = tighten(resolved.MaxEdgesLoaded, static.MaxEdgesLoaded)
	resolved.MaxAdjacencyCalls = tighten(resolved.MaxAdjacencyCalls, static.MaxAdjacencyCalls)
	resolved.MaxIntermediateRows = tighten(resolved.MaxIntermediateRows, static.MaxIntermediateRows)
	resolved.MaxOutputRows = tighten(resolved.MaxOutputRows, static.MaxOutputRows)
	resolved.MaxSemanticCandidates = tighten(resolved.MaxSemanticCandidates, static.MaxSemanticCandidates)
	resolved.MaxVectorsScored = tighten(resolved.MaxVectorsScored, static.MaxVectorsScored)
	resolved.MaxAuthoritativeVectorBytes = tighten(resolved.MaxAuthoritativeVectorBytes, static.MaxAuthoritativeVectorBytes)
	resolved.MaxMemoryBytes = tighten(resolved.MaxMemoryBytes, static.MaxMemoryBytes)
	resolved.MaxTraversalDepth = tightenInt(resolved.MaxTraversalDepth, static.MaxTraversalDepth)
	resolved.MaxParallelWorkers = tightenInt(resolved.MaxParallelWorkers, static.MaxParallelWorkers)
	resolved.MaxExecutionMillis = tighten(resolved.MaxExecutionMillis, static.MaxExecutionMillis)
	resolved.BatchSize = tightenInt(resolved.BatchSize, static.BatchSize)
	return resolved
}

func resolveLimit(value int64, fallback int64) int64 {
	if value == 0 {
		return fallback
	}
	return value
}

func resolveIntLimit(value int, fallback int) int {
	if value == 0 {
		return fallback
	}
	return value
}

func tighten(value int64, cap int64) int64 {
	if cap > 0 && cap < value {
		return cap
	}
	return value
}

func tightenInt(value int, cap int) int {
	if cap > 0 && cap < value {
		return cap
	}
	return value
}

// Usage is a deterministic snapshot of work consumed by one execution.
type Usage struct {
	RetrievalPaths           int64
	TermExpansions           int64
	CandidatesExamined       int64
	IndexEntries             int64
	StartNodes               int64
	NodesLoaded              int64
	EdgesLoaded              int64
	AdjacencyCalls           int64
	NodeReadCalls            int64
	IntermediateRows         int64
	OutputRows               int64
	SemanticCandidates       int64
	VectorsScored            int64
	AuthoritativeVectorBytes int64
	RetainedMemory           int64
	PeakRetainedMemory       int64
	TraversalDepth           int
	ParallelWorkers          int
	Truncated                bool
	TruncationReason         string
}

// Tracker is shared by all operators in one execution.
type Tracker struct {
	mu     sync.Mutex
	limits Budget
	usage  Usage
}

func NewTracker(limits Budget) (*Tracker, error) {
	if err := validateBudget(limits); err != nil {
		return nil, err
	}
	return &Tracker{limits: limits}, nil
}

func validateBudget(b Budget) error {
	checks := []struct {
		name  string
		value int64
	}{
		{"max retrieval paths", b.MaxRetrievalPaths},
		{"max term expansions", b.MaxTermExpansions},
		{"max candidates", b.MaxCandidates},
		{"max index entries", b.MaxIndexEntries},
		{"max start nodes", b.MaxStartNodes},
		{"max nodes loaded", b.MaxNodesLoaded},
		{"max edges loaded", b.MaxEdgesLoaded},
		{"max adjacency calls", b.MaxAdjacencyCalls},
		{"max intermediate rows", b.MaxIntermediateRows},
		{"max output rows", b.MaxOutputRows},
		{"max semantic candidates", b.MaxSemanticCandidates},
		{"max vectors scored", b.MaxVectorsScored},
		{"max authoritative vector bytes", b.MaxAuthoritativeVectorBytes},
		{"max memory bytes", b.MaxMemoryBytes},
		{"max traversal depth", int64(b.MaxTraversalDepth)},
		{"max parallel workers", int64(b.MaxParallelWorkers)},
		{"max execution milliseconds", b.MaxExecutionMillis},
		{"batch size", int64(b.BatchSize)},
	}
	for _, check := range checks {
		if check.value <= 0 {
			return querylogical.NewError(querylogical.ErrorInvalidQuery, "configure query budget", fmt.Sprintf("%s must be positive", check.name), nil)
		}
	}
	return nil
}

func (t *Tracker) Limits() Budget {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.limits
}

func (t *Tracker) Snapshot() Usage {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.usage
}

// RemainingStartNodes reports how many additional traversal roots can be read.
func (t *Tracker) RemainingStartNodes() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return max(0, t.limits.MaxStartNodes-t.usage.StartNodes)
}

// RemainingNodesLoaded reports how many additional node payloads can be read.
func (t *Tracker) RemainingNodesLoaded() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return max(0, t.limits.MaxNodesLoaded-t.usage.NodesLoaded)
}

// RemainingEdgesLoaded reports how many additional edge payloads can be read.
func (t *Tracker) RemainingEdgesLoaded() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return max(0, t.limits.MaxEdgesLoaded-t.usage.EdgesLoaded)
}

// RemainingIndexEntries reports how many additional index entries can be examined.
func (t *Tracker) RemainingIndexEntries() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return max(0, t.limits.MaxIndexEntries-t.usage.IndexEntries)
}

// RemainingCandidates reports how many additional candidates can be examined.
func (t *Tracker) RemainingCandidates() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return max(0, t.limits.MaxCandidates-t.usage.CandidatesExamined)
}

func (t *Tracker) UseRetrievalPaths(delta int64) error {
	return t.add("retrieval path", delta, &t.usage.RetrievalPaths, t.limits.MaxRetrievalPaths)
}

func (t *Tracker) ExpandTerms(delta int64) error {
	return t.add("term expansion", delta, &t.usage.TermExpansions, t.limits.MaxTermExpansions)
}

func (t *Tracker) ExamineCandidates(delta int64) error {
	return t.add("candidate", delta, &t.usage.CandidatesExamined, t.limits.MaxCandidates)
}

func (t *Tracker) ScanIndexEntries(delta int64) error {
	return t.add("index entry", delta, &t.usage.IndexEntries, t.limits.MaxIndexEntries)
}

func (t *Tracker) UseStartNodes(delta int64) error {
	return t.add("start node", delta, &t.usage.StartNodes, t.limits.MaxStartNodes)
}

func (t *Tracker) LoadNodes(delta int64) error {
	return t.add("node load", delta, &t.usage.NodesLoaded, t.limits.MaxNodesLoaded)
}

func (t *Tracker) LoadEdges(delta int64) error {
	return t.add("edge load", delta, &t.usage.EdgesLoaded, t.limits.MaxEdgesLoaded)
}

func (t *Tracker) UseAdjacency(delta int64) error {
	return t.add("adjacency call", delta, &t.usage.AdjacencyCalls, t.limits.MaxAdjacencyCalls)
}

func (t *Tracker) RecordNodeReads(delta int64) error {
	if delta < 0 {
		return invalidState("track query resources", "node read delta must be non-negative")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.usage.NodeReadCalls += delta
	return nil
}

func (t *Tracker) ProduceIntermediate(delta int64) error {
	return t.add("intermediate row", delta, &t.usage.IntermediateRows, t.limits.MaxIntermediateRows)
}

func (t *Tracker) ProduceOutput(delta int64) error {
	return t.add("output row", delta, &t.usage.OutputRows, t.limits.MaxOutputRows)
}

func (t *Tracker) UseSemanticCandidates(delta int64) error {
	return t.add("semantic candidate", delta, &t.usage.SemanticCandidates, t.limits.MaxSemanticCandidates)
}

func (t *Tracker) ScoreVectors(delta int64) error {
	return t.add("vector score", delta, &t.usage.VectorsScored, t.limits.MaxVectorsScored)
}

func (t *Tracker) ReadAuthoritativeVectorBytes(delta int64) error {
	return t.add("authoritative vector byte", delta, &t.usage.AuthoritativeVectorBytes, t.limits.MaxAuthoritativeVectorBytes)
}

func (t *Tracker) ObserveTraversalDepth(depth int) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if depth > t.limits.MaxTraversalDepth {
		return exhausted("traversal depth", int64(depth), int64(t.limits.MaxTraversalDepth))
	}
	if depth > t.usage.TraversalDepth {
		t.usage.TraversalDepth = depth
	}
	return nil
}

func (t *Tracker) MarkTruncated(reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.usage.Truncated = true
	if t.usage.TruncationReason == "" {
		t.usage.TruncationReason = reason
	}
}

func (t *Tracker) ReserveMemory(bytes int64) error {
	if bytes < 0 {
		return invalidState("reserve query memory", "byte count must be non-negative")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if bytes > t.limits.MaxMemoryBytes-t.usage.RetainedMemory {
		return exhausted("retained memory bytes", exceededUsage(t.limits.MaxMemoryBytes), t.limits.MaxMemoryBytes)
	}
	next := t.usage.RetainedMemory + bytes
	t.usage.RetainedMemory = next
	if next > t.usage.PeakRetainedMemory {
		t.usage.PeakRetainedMemory = next
	}
	return nil
}

func (t *Tracker) ReleaseMemory(bytes int64) {
	if bytes <= 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.usage.RetainedMemory -= bytes
	if t.usage.RetainedMemory < 0 {
		t.usage.RetainedMemory = 0
	}
}

func (t *Tracker) add(resource string, delta int64, current *int64, limit int64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if delta < 0 {
		return invalidState("track query resources", resource+" delta must be non-negative")
	}
	if delta > limit-*current {
		return exhausted(resource, exceededUsage(limit), limit)
	}
	next := *current + delta
	*current = next
	return nil
}

func exceededUsage(limit int64) int64 {
	if limit == math.MaxInt64 {
		return limit
	}
	return limit + 1
}

func exhausted(resource string, used int64, limit int64) error {
	reason := map[string]string{
		"retrieval path":            "RETRIEVAL_PATH_LIMIT_EXCEEDED",
		"term expansion":            "TERM_EXPANSION_LIMIT_EXCEEDED",
		"index entry":               "POSTINGS_OR_INDEX_ENTRY_LIMIT_EXCEEDED",
		"candidate":                 "CANDIDATE_LIMIT_EXCEEDED",
		"vector score":              "VECTOR_LIMIT_EXCEEDED",
		"start node":                "GRAPH_START_LIMIT_EXCEEDED",
		"node load":                 "NODE_LIMIT_EXCEEDED",
		"edge load":                 "EDGE_LIMIT_EXCEEDED",
		"adjacency call":            "ADJACENCY_CALL_LIMIT_EXCEEDED",
		"intermediate row":          "INTERMEDIATE_ROW_LIMIT_EXCEEDED",
		"output row":                "OUTPUT_ROW_LIMIT_EXCEEDED",
		"retained memory bytes":     "RETAINED_MEMORY_LIMIT_EXCEEDED",
		"traversal depth":           "TRAVERSAL_DEPTH_LIMIT_EXCEEDED",
		"authoritative vector byte": "VECTOR_LIMIT_EXCEEDED",
	}[resource]
	if reason == "" {
		reason = "QUERY_RESOURCE_LIMIT_EXCEEDED"
	}
	return querylogical.NewError(querylogical.ErrorResourceExhausted, "execute query", fmt.Sprintf("%s budget exceeded: used %d, limit %d", resource, used, limit), nil).
		WithResourceExhaustion(resource, reason, uint64(max(used, 0)), uint64(max(limit, 0)))
}

func invalidState(operation string, message string) error {
	return querylogical.NewError(querylogical.ErrorInternal, operation, message, nil)
}

func canceled(ctx context.Context, operation string) error {
	if err := ctx.Err(); err != nil {
		return querylogical.NewError(querylogical.ErrorCanceled, operation, "query context canceled", err)
	}
	return nil
}
