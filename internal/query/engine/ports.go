// Package engine owns the transport-neutral query preparation, explanation,
// and execution boundary.
package engine

import (
	"context"

	graph "github.com/myceldb/mycel/internal/graph/model"
	graphquery "github.com/myceldb/mycel/internal/graph/query"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
	schema "github.com/myceldb/mycel/internal/schema/model"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

// EntityReader provides bounded entity reads. Every call carries the complete
// graph transaction so snapshot and read-write overlay semantics remain owned
// by the graph subsystem.
type EntityReader interface {
	// ReadViewIdentity changes whenever the mutable read-write overlay changes.
	// It lets continuation cursors reject replay against a different view.
	ReadViewIdentity(ctx context.Context, tx sessionmodel.GraphTransaction) (string, error)
	GetNode(ctx context.Context, tx sessionmodel.GraphTransaction, nodeID string) (graph.Node, error)
	GetEdge(ctx context.Context, tx sessionmodel.GraphTransaction, edgeID string) (graph.Edge, error)
	ScanNodes(ctx context.Context, tx sessionmodel.GraphTransaction, scan graphquery.NodeScan) ([]graph.Node, string, graphquery.IndexedReadStats, error)
	ListEdges(ctx context.Context, tx sessionmodel.GraphTransaction, pageSize int, pageToken string) ([]graph.Edge, string, error)
}

// BoundedNodeLookup reads one ID inside the supplied pinned, authorized read
// view. Absent or invisible nodes produce found=false; operational failures
// (including authorization or snapshot failures) must be returned as errors.
// Implementations must not scan or fall back to a newer read view.
type BoundedNodeLookup interface {
	LookupNode(ctx context.Context, tx sessionmodel.GraphTransaction, nodeID string) (node graph.Node, found bool, err error)
}

// TraversalReader provides finite indexed adjacency pages used by traversal operators.
type TraversalReader interface {
	ScanAdjacency(ctx context.Context, tx sessionmodel.GraphTransaction, scan graphquery.AdjacencyScan) ([]graph.Edge, string, graphquery.IndexedReadStats, error)
}

// IndexReader provides bounded graph index access.
type IndexReader interface {
	ConfigureIndexes(ctx context.Context, tx sessionmodel.GraphTransaction, schemaHash string, indexes []schema.IndexDefinition) error
	ScanLabel(ctx context.Context, tx sessionmodel.GraphTransaction, scan graphquery.LabelScan) ([]graph.Node, string, graphquery.IndexedReadStats, error)
	ScanTag(ctx context.Context, tx sessionmodel.GraphTransaction, scan graphquery.TagScan) ([]graph.Node, string, graphquery.IndexedReadStats, error)
	ScanNodePropertyOrdered(ctx context.Context, tx sessionmodel.GraphTransaction, scan graphquery.OrderedNodePropertyScan) ([]graph.Node, string, graphquery.IndexedReadStats, error)
}

// CatalogReader supplies schema and index definitions used during planning.
type CatalogReader interface {
	GetDomainSchema(ctx context.Context, domainID graph.DomainID) (schema.DomainSchema, error)
}

// SemanticCandidateReader supplies ranked entity candidates without exposing
// semantic service implementation types to the query engine.
type SemanticCandidateReader interface {
	SearchCandidates(ctx context.Context, request SemanticCandidateRequest) (SemanticCandidateBatch, error)
}

// RetrievalReader executes one snapshot/security-bound direct lexical or
// vector retrieval path. Implementations own concrete catalog, authorization,
// inference and index-runtime integration; the query engine sees only neutral
// candidates, public evidence and bounded work statistics.
type RetrievalReader interface {
	ExecuteRetrieval(ctx context.Context, request RetrievalRequest) (RetrievalBatch, error)
}

// ProfileRetrievalReader is an optional extension implemented by retrieval
// adapters that can execute one immutable Search Profile through the same
// snapshot/security-bound runtime as the public profile RPC.
type ProfileRetrievalReader interface {
	ExecuteProfile(ctx context.Context, request ProfileRetrievalRequest) (RetrievalBatch, error)
}

// MutationWriter provides statement-atomic graph mutations for read-write
// query plans. BeginMutationStatement returns a scoped context that serializes
// transaction writes and a graph-owned bounded undo journal. Finish commits the
// staged statement or restores that journal before releasing the scope.
type MutationWriter interface {
	BeginMutationStatement(ctx context.Context, tx sessionmodel.GraphTransaction) (context.Context, any, error)
	FinishMutationStatement(ctx context.Context, tx sessionmodel.GraphTransaction, scope any, commit bool) error
	CreateNode(ctx context.Context, tx sessionmodel.GraphTransaction, input graph.NodeInput) (graph.Node, error)
	UpdateNode(ctx context.Context, tx sessionmodel.GraphTransaction, input graph.UpdateNodeInput) (graph.Node, error)
	UpsertNode(ctx context.Context, tx sessionmodel.GraphTransaction, input graph.NodeInput) (graph.Node, error)
	DeleteNode(ctx context.Context, tx sessionmodel.GraphTransaction, nodeID string, recursive bool) ([]string, []string, error)
	CreateEdge(ctx context.Context, tx sessionmodel.GraphTransaction, input graph.EdgeInput) (graph.Edge, error)
	UpdateEdge(ctx context.Context, tx sessionmodel.GraphTransaction, input graph.UpdateEdgeInput) (graph.Edge, error)
	DeleteEdge(ctx context.Context, tx sessionmodel.GraphTransaction, edgeID string) (string, error)
}

// Ports are the consumer-owned capabilities available to physical planning and
// execution. A capability may be nil when a deployment does not provide it;
// planners must reject plans that require unavailable access paths.
type Ports struct {
	NegationNodes      BoundedNodeLookup
	Entities           EntityReader
	Traversals         TraversalReader
	Indexes            IndexReader
	Catalog            CatalogReader
	SemanticCandidates SemanticCandidateReader
	Retrievals         RetrievalReader
	Mutations          MutationWriter
}

// CapabilitySet reports which optional access capabilities are installed.
type CapabilitySet struct {
	BoundedNegation    bool
	EntityReads        bool
	Traversals         bool
	Indexes            bool
	Catalog            bool
	SemanticCandidates bool
	Retrievals         bool
	Mutations          bool
}

// SemanticCandidateRequest describes one bounded semantic candidate lookup.
type SemanticCandidateRequest struct {
	SpaceID             string
	DomainID            string
	ActorPrincipalID    string
	SemanticRuleIDs     []string
	EmbeddingBindingKey string
	Text                string
	Limit               int
	MinScore            float64
}

// SemanticCandidate is the query-relevant subset of a semantic search hit.
type SemanticCandidate struct {
	NodeID              string
	TargetNodeID        string
	SemanticRuleID      string
	EmbeddingBindingKey string
	Score               float64
}

// SemanticWarning reports a non-fatal candidate-source warning.
type SemanticWarning struct {
	Code                string
	Message             string
	SemanticRuleID      string
	EmbeddingBindingKey string
	Retryable           bool
}

// SemanticCandidateBatch is a ranked candidate response.
type SemanticCandidateBatch struct {
	Candidates []SemanticCandidate
	Warnings   []SemanticWarning
}

// RetrievalKind identifies the one direct access path selected by SEARCH.
type RetrievalKind string

const (
	RetrievalKindLexical RetrievalKind = "LEXICAL"
	RetrievalKindVector  RetrievalKind = "VECTOR"
)

// RetrievalInputKind keeps natural-language and canonical typed-vector inputs
// distinct through the consumer-owned port.
type RetrievalInputKind string

const (
	RetrievalInputText   RetrievalInputKind = "TEXT"
	RetrievalInputVector RetrievalInputKind = "VECTOR"
)

// RetrievalRequest is one fully resolved direct retrieval execution request.
// QueryText and VectorFloat32LE are execution-only values and must never be
// retained in diagnostics, tokens, cache keys or logs.
type ProfileRetrievalRequest struct {
	Transaction             sessionmodel.GraphTransaction
	ProfileID               string
	ProfileVersionID        string
	Parameters              map[string]querylogical.Value
	PageSize                uint32
	MaximumRetrievalPaths   uint64
	MaximumTermExpansions   uint64
	MaximumCandidates       uint64
	MaximumIndexEntries     uint64
	MaximumVectorsScored    uint64
	MaximumGraphStartNodes  uint64
	MaximumNodesLoaded      uint64
	MaximumEdgesLoaded      uint64
	MaximumAdjacencyCalls   uint64
	MaximumIntermediateRows uint64
	MaximumOutputRows       uint64
	MaximumRetainedMemory   uint64
	MaximumTraversalDepth   uint32
}

type RetrievalRequest struct {
	Transaction           sessionmodel.GraphTransaction
	Kind                  RetrievalKind
	InputKind             RetrievalInputKind
	IndexID               string
	IndexVersionID        string
	QueryText             string
	VectorFloat32LE       []byte
	EmbeddingTypeID       string
	Limit                 uint32
	MaximumTermExpansions uint64
	MaximumCandidates     uint64
	MaximumIndexEntries   uint64
	MaximumVectorsScored  uint64
	MaximumVectorBytes    uint64
	MaximumRetainedMemory uint64
}

// RetrievalEvidence is the authorization-safe public evidence attached to one
// direct retrieval hit.
type RetrievalEvidence struct {
	PathID           string
	Kind             RetrievalKind
	Vector           *VectorRetrievalEvidence
	Lexical          *LexicalRetrievalEvidence
	ProfileID        string
	ProfileVersionID string
	Paths            []ProfileResultPathEvidence
	Fusion           *ProfileFusionEvidence
}

type ProfileResultPathEvidence struct {
	PathID                     string
	OriginalRank               uint32
	RawScore                   float64
	ReciprocalRankContribution float64
	SourceEntityKind           string
	SourceEntityID             string
	Vector                     *VectorRetrievalEvidence
	Lexical                    *LexicalRetrievalEvidence
	Graph                      []ProfileGraphEvidence
	Degraded                   bool
}

type ProfileGraphEvidence struct {
	TraversalID string
	Role        string
	EdgeTypeID  string
	Depth       uint32
}
type ProfileFusionEvidence struct {
	Algorithm              string
	ReciprocalRankConstant uint32
	ContributingPathIDs    []string
}

type VectorRetrievalEvidence struct {
	EmbeddingID                  string
	EmbeddingSetID               string
	EmbeddingDefinitionVersionID string
	IndexID                      string
	IndexVersionID               string
	IndexGenerationID            string
	Metric                       string
	RawMetricValue               float64
	RawMetricOrientation         string
}

type LexicalRetrievalEvidence struct {
	DocumentID             string
	ProjectionID           string
	IndexID                string
	IndexVersionID         string
	IndexGenerationID      string
	RankingAlgorithm       string
	MatchedLexicalFieldIDs []string
}

type RetrievalCandidate struct {
	EntityKind string
	EntityID   string
	Score      float64
	Rank       uint32
	Evidence   RetrievalEvidence
}

type RetrievalWork struct {
	RetrievalPaths           uint64
	TermExpansions           uint64
	CandidatesExamined       uint64
	IndexEntriesExamined     uint64
	VectorsScored            uint64
	AuthoritativeVectorBytes uint64
	RetainedMemoryBytes      uint64
	GraphEntitiesExamined    uint64
	GraphEdgesExamined       uint64
	ProjectedCandidates      uint64
	FusedCandidates          uint64
}

type RetrievalBatch struct {
	Candidates []RetrievalCandidate
	Work       RetrievalWork
	Recheck    func(context.Context) error
}
