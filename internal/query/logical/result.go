package logical

import "time"

// Result is the transport-neutral output of query execution.
type Result struct {
	Rows         []Row        `json:"rows,omitempty"`
	Graph        ResultGraph  `json:"graph,omitempty"`
	Counters     Counters     `json:"counters,omitempty"`
	NextCursor   string       `json:"next_cursor,omitempty"`
	ReadMetadata ReadMetadata `json:"read_metadata,omitempty"`
	Diagnostics  Diagnostics  `json:"diagnostics,omitempty"`
}

// Row is one projected result record.
type Row struct {
	Fields map[string]Cell `json:"fields,omitempty"`
}

type CellKind string

const (
	CellNull     CellKind = "null"
	CellScalar   CellKind = "scalar"
	CellNode     CellKind = "node"
	CellEdge     CellKind = "edge"
	CellPath     CellKind = "path"
	CellTree     CellKind = "tree"
	CellScore    CellKind = "score"
	CellRank     CellKind = "rank"
	CellEvidence CellKind = "evidence"
)

// Cell is a tagged union for every currently supported query projection.
type Cell struct {
	Kind     CellKind           `json:"kind"`
	Scalar   *Value             `json:"scalar,omitempty"`
	Node     *Node              `json:"node,omitempty"`
	Edge     *Edge              `json:"edge,omitempty"`
	Path     *Path              `json:"path,omitempty"`
	Tree     *Tree              `json:"tree,omitempty"`
	Score    *float64           `json:"score,omitempty"`
	Rank     *uint32            `json:"rank,omitempty"`
	Evidence *RetrievalEvidence `json:"evidence,omitempty"`
}

// RetrievalEvidence is safe to expose to the current caller. It deliberately
// omits query values, unrestricted corpus statistics and unauthorized entity
// identifiers.
type RetrievalEvidence struct {
	PathID           string                      `json:"path_id"`
	Kind             string                      `json:"kind"`
	Vector           *VectorRetrievalEvidence    `json:"vector,omitempty"`
	Lexical          *LexicalRetrievalEvidence   `json:"lexical,omitempty"`
	ProfileID        string                      `json:"profile_id,omitempty"`
	ProfileVersionID string                      `json:"profile_version_id,omitempty"`
	Paths            []ProfileResultPathEvidence `json:"paths,omitempty"`
	Fusion           *ProfileFusionEvidence      `json:"fusion,omitempty"`
}

type ProfileResultPathEvidence struct {
	PathID                     string                    `json:"path_id"`
	OriginalRank               uint32                    `json:"original_rank,omitempty"`
	RawScore                   float64                   `json:"raw_score,omitempty"`
	ReciprocalRankContribution float64                   `json:"reciprocal_rank_contribution,omitempty"`
	SourceEntityKind           string                    `json:"source_entity_kind,omitempty"`
	SourceEntityID             string                    `json:"source_entity_id,omitempty"`
	Vector                     *VectorRetrievalEvidence  `json:"vector,omitempty"`
	Lexical                    *LexicalRetrievalEvidence `json:"lexical,omitempty"`
	Graph                      []ProfileGraphEvidence    `json:"graph,omitempty"`
	Degraded                   bool                      `json:"degraded,omitempty"`
}

type ProfileGraphEvidence struct {
	TraversalID string `json:"traversal_id"`
	Role        string `json:"role"`
	EdgeTypeID  string `json:"edge_type_id"`
	Depth       uint32 `json:"depth"`
}
type ProfileFusionEvidence struct {
	Algorithm              string   `json:"algorithm"`
	ReciprocalRankConstant uint32   `json:"reciprocal_rank_constant"`
	ContributingPathIDs    []string `json:"contributing_path_ids,omitempty"`
}

type VectorRetrievalEvidence struct {
	EmbeddingID                  string  `json:"embedding_id,omitempty"`
	EmbeddingSetID               string  `json:"embedding_set_id,omitempty"`
	EmbeddingDefinitionVersionID string  `json:"embedding_definition_version_id,omitempty"`
	IndexID                      string  `json:"index_id,omitempty"`
	IndexVersionID               string  `json:"index_version_id,omitempty"`
	IndexGenerationID            string  `json:"index_generation_id,omitempty"`
	Metric                       string  `json:"metric,omitempty"`
	RawMetricValue               float64 `json:"raw_metric_value,omitempty"`
	RawMetricOrientation         string  `json:"raw_metric_orientation,omitempty"`
}

type LexicalRetrievalEvidence struct {
	DocumentID             string   `json:"document_id,omitempty"`
	ProjectionID           string   `json:"projection_id,omitempty"`
	IndexID                string   `json:"index_id,omitempty"`
	IndexVersionID         string   `json:"index_version_id,omitempty"`
	IndexGenerationID      string   `json:"index_generation_id,omitempty"`
	RankingAlgorithm       string   `json:"ranking_algorithm,omitempty"`
	MatchedLexicalFieldIDs []string `json:"matched_lexical_field_ids,omitempty"`
}

// Node is the neutral client-visible node shape.
type Node struct {
	ID         string           `json:"id"`
	DomainID   string           `json:"domain_id"`
	Labels     []string         `json:"labels,omitempty"`
	Properties map[string]Value `json:"properties,omitempty"`
	Payload    map[string]Value `json:"payload,omitempty"`
	Meta       map[string]Value `json:"meta,omitempty"`
	CreatedAt  time.Time        `json:"created_at,omitempty"`
	UpdatedAt  time.Time        `json:"updated_at,omitempty"`
}

// Edge is the neutral client-visible edge shape.
type Edge struct {
	ID         string           `json:"id"`
	DomainID   string           `json:"domain_id"`
	FromNodeID string           `json:"from_node_id"`
	ToNodeID   string           `json:"to_node_id"`
	Labels     []string         `json:"labels,omitempty"`
	Properties map[string]Value `json:"properties,omitempty"`
	Payload    map[string]Value `json:"payload,omitempty"`
	Meta       map[string]Value `json:"meta,omitempty"`
	CreatedAt  time.Time        `json:"created_at,omitempty"`
	UpdatedAt  time.Time        `json:"updated_at,omitempty"`
}

type Path struct {
	Nodes []Node `json:"nodes,omitempty"`
	Edges []Edge `json:"edges,omitempty"`
}

type Tree struct {
	Roots []TreeNode `json:"roots,omitempty"`
}

type TreeNode struct {
	Node     Node       `json:"node"`
	Children []TreeNode `json:"children,omitempty"`
}

type ResultGraph struct {
	Nodes []Node `json:"nodes,omitempty"`
	Edges []Edge `json:"edges,omitempty"`
}

// Counters contains read and mutation counters used by query/script results.
type Counters struct {
	RowsReturned  int64 `json:"rows_returned,omitempty"`
	NodesInserted int64 `json:"nodes_inserted,omitempty"`
	NodesUpdated  int64 `json:"nodes_updated,omitempty"`
	NodesDeleted  int64 `json:"nodes_deleted,omitempty"`
	EdgesInserted int64 `json:"edges_inserted,omitempty"`
	EdgesUpdated  int64 `json:"edges_updated,omitempty"`
	EdgesDeleted  int64 `json:"edges_deleted,omitempty"`
}

// ReadMetadata carries transaction/raft visibility evidence without importing
// graph service or protobuf types.
type ReadMetadata struct {
	Consistency      string `json:"consistency,omitempty"`
	RaftGroupID      string `json:"raft_group_id,omitempty"`
	LeaderNodeID     uint64 `json:"leader_node_id,omitempty"`
	ReadIndex        uint64 `json:"read_index,omitempty"`
	AppliedIndex     uint64 `json:"applied_index,omitempty"`
	ObservedRevision int64  `json:"observed_revision,omitempty"`
	Stale            bool   `json:"stale,omitempty"`
	StaleReason      string `json:"stale_reason,omitempty"`
}

// DiagnosticResourceLimits are static plan bounds. Runtime work counters stay
// in Diagnostics and are never synthesized by Explain.
type DiagnosticResourceLimits struct {
	MaxRetrievalPaths           int64 `json:"max_retrieval_paths,omitempty"`
	MaxTermExpansions           int64 `json:"max_term_expansions,omitempty"`
	MaxCandidates               int64 `json:"max_candidates,omitempty"`
	MaxIndexEntries             int64 `json:"max_index_entries,omitempty"`
	MaxStartNodes               int64 `json:"max_start_nodes,omitempty"`
	MaxNodesLoaded              int64 `json:"max_nodes_loaded,omitempty"`
	MaxEdgesLoaded              int64 `json:"max_edges_loaded,omitempty"`
	MaxAdjacencyCalls           int64 `json:"max_adjacency_calls,omitempty"`
	MaxIntermediateRows         int64 `json:"max_intermediate_rows,omitempty"`
	MaxOutputRows               int64 `json:"max_output_rows,omitempty"`
	MaxMemoryBytes              int64 `json:"max_memory_bytes,omitempty"`
	MaxSemanticCandidates       int64 `json:"max_semantic_candidates,omitempty"`
	MaxVectorsScored            int64 `json:"max_vectors_scored,omitempty"`
	MaxAuthoritativeVectorBytes int64 `json:"max_authoritative_vector_bytes,omitempty"`
	MaxTraversalDepth           int   `json:"max_traversal_depth,omitempty"`
	MaxParallelWorkers          int   `json:"max_parallel_workers,omitempty"`
	MaxExecutionMillis          int64 `json:"max_execution_millis,omitempty"`
}

// Diagnostics is the stable neutral vocabulary for planning and execution
// observations. Timing values are milliseconds.
type ResourceLimitEvidence struct {
	Resource         string `json:"resource"`
	CallerLimit      uint64 `json:"caller_limit,omitempty"`
	HasCallerLimit   bool   `json:"has_caller_limit,omitempty"`
	EffectiveLimit   uint64 `json:"effective_limit"`
	Used             uint64 `json:"used,omitempty"`
	Exhausted        bool   `json:"exhausted,omitempty"`
	ExhaustionReason string `json:"exhaustion_reason,omitempty"`
}

type PlanCacheStatistics struct {
	Hits          uint64 `json:"hits,omitempty"`
	Misses        uint64 `json:"misses,omitempty"`
	Evictions     uint64 `json:"evictions,omitempty"`
	Entries       uint64 `json:"entries,omitempty"`
	RetainedBytes uint64 `json:"retained_bytes,omitempty"`
}

type ExecutionPrecondition struct {
	Code        string `json:"code"`
	Description string `json:"description"`
	Satisfied   bool   `json:"satisfied"`
}

type Diagnostics struct {
	Plan                             string                   `json:"plan,omitempty"`
	PlanKind                         string                   `json:"plan_kind,omitempty"`
	Planner                          string                   `json:"planner,omitempty"`
	PlannerVersion                   string                   `json:"planner_version,omitempty"`
	GQLRetrievalExtensionVersion     string                   `json:"gql_retrieval_extension_version,omitempty"`
	PlannerResourcePolicyVersion     string                   `json:"planner_resource_policy_version,omitempty"`
	Indexes                          []string                 `json:"indexes,omitempty"`
	Operators                        []string                 `json:"operators,omitempty"`
	Ordering                         []string                 `json:"ordering,omitempty"`
	AccessPath                       string                   `json:"access_path,omitempty"`
	SchemaVersion                    string                   `json:"schema_version,omitempty"`
	FullScan                         bool                     `json:"full_scan,omitempty"`
	IndexEntriesScanned              int64                    `json:"index_entries_scanned,omitempty"`
	RetrievalPaths                   int64                    `json:"retrieval_paths,omitempty"`
	TermExpansions                   int64                    `json:"term_expansions,omitempty"`
	VectorsScored                    int64                    `json:"vectors_scored,omitempty"`
	AuthoritativeVectorBytes         int64                    `json:"authoritative_vector_bytes,omitempty"`
	NodesLoaded                      int64                    `json:"nodes_loaded,omitempty"`
	EdgesLoaded                      int64                    `json:"edges_loaded,omitempty"`
	RowsScanned                      int64                    `json:"rows_scanned,omitempty"`
	RowsProduced                     int64                    `json:"rows_produced,omitempty"`
	RowsReturned                     int64                    `json:"rows_returned,omitempty"`
	CandidateCount                   int64                    `json:"candidate_count,omitempty"`
	IntermediateRows                 int64                    `json:"intermediate_rows,omitempty"`
	PeakMemoryBytes                  int64                    `json:"peak_memory_bytes,omitempty"`
	RetainedMemoryBytes              int64                    `json:"retained_memory_bytes,omitempty"`
	TraversalDepth                   int                      `json:"traversal_depth,omitempty"`
	AdjacencyScanCalls               int64                    `json:"adjacency_scan_calls,omitempty"`
	NodeReadCalls                    int64                    `json:"node_read_calls,omitempty"`
	RootCount                        int64                    `json:"root_count,omitempty"`
	PushedPredicates                 []string                 `json:"pushed_predicates,omitempty"`
	ResidualPredicates               []string                 `json:"residual_predicates,omitempty"`
	NextCursorKind                   string                   `json:"next_cursor_kind,omitempty"`
	ExplainOnly                      bool                     `json:"explain_only,omitempty"`
	Truncated                        bool                     `json:"truncated,omitempty"`
	TruncationReason                 string                   `json:"truncation_reason,omitempty"`
	RejectedReason                   string                   `json:"rejected_reason,omitempty"`
	RequiredIndex                    string                   `json:"required_index,omitempty"`
	FallbackMode                     string                   `json:"fallback_mode,omitempty"`
	CursorPlanBound                  bool                     `json:"cursor_plan_bound,omitempty"`
	CursorSnapshotBound              bool                     `json:"cursor_snapshot_bound,omitempty"`
	CursorSchemaBound                bool                     `json:"cursor_schema_bound,omitempty"`
	CursorLegacyForm                 bool                     `json:"cursor_legacy_form,omitempty"`
	ResourceLimits                   DiagnosticResourceLimits `json:"resource_limits,omitempty"`
	ResourceLimitEvidence            []ResourceLimitEvidence  `json:"resource_limit_evidence,omitempty"`
	ExecutionPreconditions           []ExecutionPrecondition  `json:"execution_preconditions,omitempty"`
	ResolvedSearchProfileID          string                   `json:"resolved_search_profile_id,omitempty"`
	ResolvedSearchProfileVersionID   string                   `json:"resolved_search_profile_version_id,omitempty"`
	ResolvedSearchProfileFingerprint string                   `json:"resolved_search_profile_fingerprint,omitempty"`
	ExecutableInSelectedTransaction  bool                     `json:"executable_in_selected_transaction,omitempty"`
	PlanCacheStatistics              PlanCacheStatistics      `json:"plan_cache_statistics,omitempty"`
	PlanningMillis                   int64                    `json:"planning_millis,omitempty"`
	ExecutionMillis                  int64                    `json:"execution_millis,omitempty"`
	ShapingMillis                    int64                    `json:"shaping_millis,omitempty"`
	RootScanMillis                   int64                    `json:"root_scan_millis,omitempty"`
	ExpansionMillis                  int64                    `json:"expansion_millis,omitempty"`
}
