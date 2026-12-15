package graphstorage

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	derived "github.com/myceldb/mycel/internal/derived/model"
	"github.com/myceldb/mycel/internal/graph/model"
	schema "github.com/myceldb/mycel/internal/schema/model"
)

var (
	ErrNotFound                     = errors.New("graph storage: not found")
	ErrClosed                       = errors.New("graph storage: closed")
	ErrInvalidRecord                = errors.New("graph storage: invalid record")
	ErrUnsupported                  = errors.New("graph storage: unsupported value")
	ErrTxnClosed                    = errors.New("graph storage: transaction closed")
	ErrConflict                     = errors.New("graph storage: revision conflict")
	ErrRevisionFenceConflict        = errors.New("graph storage: revision fence conflict")
	ErrIdempotencyConflict          = errors.New("graph storage: idempotency key conflict")
	ErrIdempotencyCapacity          = errors.New("graph storage: idempotency capacity exhausted")
	ErrEmbeddingBatchConflict       = errors.New("graph storage: embedding batch identity conflict")
	ErrEmbeddingEntityConflict      = errors.New("graph storage: embedding identity conflict")
	ErrEmbeddingPublicationConflict = errors.New("graph storage: embedding publication conflict")
	ErrEmbeddingQuota               = errors.New("graph storage: embedding ingestion quota exceeded")
	ErrSnapshotExpired              = errors.New("graph storage: snapshot revision expired")
)

type StoreState string

const (
	StoreStateClosed          StoreState = "closed"
	StoreStateOpening         StoreState = "opening"
	StoreStateRebuildingIndex StoreState = "rebuilding_index"
	StoreStateReady           StoreState = "ready"
	StoreStateError           StoreState = "error"
)

type RecordKind uint8

const (
	RecordKindTxnBegin                RecordKind = 1
	RecordKindTxnCommit               RecordKind = 2
	RecordKindIdempotencyRestore      RecordKind = 3
	RecordKindIdempotencyDelivered    RecordKind = 4
	RecordKindIdempotencyAcknowledged RecordKind = 5
	RecordKindIdempotencyRetained     RecordKind = 6
	RecordKindNodePut                 RecordKind = 10
	RecordKindNodeTombstone           RecordKind = 11
	RecordKindEdgePut                 RecordKind = 20
	RecordKindEdgeTombstone           RecordKind = 21
	RecordKindJournalChangeBatch      RecordKind = 30
	RecordKindDomainSchemaPut         RecordKind = 40
	RecordKindDomainSchemaTombstone   RecordKind = 41
	RecordKindEmbeddingSetPut         RecordKind = 50
	RecordKindEmbeddingBatchPut       RecordKind = 51
	RecordKindEmbeddingInstancePut    RecordKind = 52
	RecordKindEmbeddingLocationPut    RecordKind = 53
	RecordKindEmbeddingVectorPut      RecordKind = 54
)

type SegmentKind uint8

const (
	SegmentKindTxn       SegmentKind = 1
	SegmentKindNode      SegmentKind = 2
	SegmentKindEdge      SegmentKind = 3
	SegmentKindJournal   SegmentKind = 4
	SegmentKindSchema    SegmentKind = 5
	SegmentKindEmbedding SegmentKind = 6
)

type RecordLocation struct {
	Segment string
	Offset  int64
	Length  uint32
}

type NodeMeta struct {
	ID       graph.NodeID
	DomainID graph.DomainID
	Deleted  bool
	Location RecordLocation
}

type EdgeMeta struct {
	ID       graph.EdgeID
	DomainID graph.DomainID
	FromID   graph.NodeID
	ToID     graph.NodeID
	Labels   []string
	Deleted  bool
	Location RecordLocation
}

type ContainsChild struct {
	EdgeID  graph.EdgeID
	ChildID graph.NodeID
	Order   int
}

// DomainNodeScan describes one finite ID-ordered domain scan. Snapshot selects
// the historical node version visible at Revision; otherwise the current
// committed node is returned.
type DomainNodeScan struct {
	DomainID     graph.DomainID
	Limit        int
	Cursor       string
	Snapshot     bool
	Revision     uint64
	ExamineLimit int
}

type Store interface {
	State() StoreState
	Revision() uint64
	Close() error
	Begin(ctx context.Context) (Txn, error)
	GetNode(ctx context.Context, id graph.NodeID) (graph.Node, error)
	ListNodes(ctx context.Context) ([]graph.Node, error)
	ListNodesByDomain(ctx context.Context, domainID graph.DomainID) ([]graph.Node, error)
	ScanNodesByDomain(ctx context.Context, scan DomainNodeScan) ([]graph.Node, string, int, error)
	GetEdge(ctx context.Context, id graph.EdgeID) (graph.Edge, error)
	ListEdges(ctx context.Context) ([]graph.Edge, error)
	Children(ctx context.Context, parentID graph.NodeID) ([]graph.Edge, error)
	Parent(ctx context.Context, childID graph.NodeID) (*graph.Edge, error)
	NodesByDomain(ctx context.Context, domainID graph.DomainID) ([]graph.NodeID, error)
	JournalNodesByDayRange(ctx context.Context, from, to int) ([]graph.NodeID, error)
	ConfigureIndexes(ctx context.Context, domainID graph.DomainID, schemaHash string, indexes []schema.IndexDefinition) error
	ScanLabel(ctx context.Context, scan LabelScan) ([]graph.NodeID, string, error)
	ScanTag(ctx context.Context, scan TagScan) ([]graph.NodeID, string, error)
	ScanNodePropertyOrdered(ctx context.Context, scan OrderedNodePropertyScan) ([]NodeIndexEntry, string, error)
	ScanNodePropertyOrderedBounded(ctx context.Context, scan OrderedNodePropertyScan) ([]NodeIndexEntry, string, int, error)
	ScanNodePropertyOrderedAt(ctx context.Context, scan OrderedNodePropertyScan, revision uint64) ([]NodeIndexEntry, string, int, error)
	ScanEdgePropertyOrdered(ctx context.Context, scan OrderedEdgePropertyScan) ([]EdgeIndexEntry, string, error)
	ScanAdjacency(ctx context.Context, scan AdjacencyScan) ([]graph.EdgeID, string, error)
	IndexStatuses(ctx context.Context) ([]IndexMetadata, error)
	BlobRefCount(ctx context.Context, id graph.BlobID) (int, error)
	GetDomainSchema(ctx context.Context) (schema.DomainSchema, uint64, error)
}

// IdempotencyRecord is transaction metadata persisted atomically with a graph
// commit marker. Scope is owned by the caller; graph service uses the
// authenticated principal while each LocalStore already scopes space/domain.
type IdempotencyRecord struct {
	Scope                   string          `json:"scope"`
	Key                     string          `json:"key"`
	Digest                  string          `json:"digest"`
	Metadata                json.RawMessage `json:"metadata,omitempty"`
	StorageTxnID            uuid.UUID       `json:"storage_txn_id"`
	CommittedRevision       uint64          `json:"committed_revision"`
	CommittedAt             time.Time       `json:"committed_at"`
	ExpiresAt               time.Time       `json:"expires_at"`
	Delivered               bool            `json:"delivered,omitempty"`
	RetainUntilAcknowledged bool            `json:"retain_until_acknowledged,omitempty"`
	PublicationAcknowledged bool            `json:"publication_acknowledged,omitempty"`
}

// RevisionFence identifies one durable graph or query revision that must remain
// unchanged until the transaction commits. Kind is "node", "edge", or
// "domain". A domain fence protects the domain's committed graph revision.
type RevisionFence struct {
	Kind     string    `json:"kind"`
	ID       uuid.UUID `json:"id"`
	Revision uint64    `json:"revision"`
}

type CommitInfo struct {
	TxnID            uuid.UUID
	ChangedDataRefs  []derived.DataRef
	CommandID        string
	NextRevision     uint64
	Timing           CommitTiming
	Idempotency      *IdempotencyRecord
	IdempotentReplay bool
}

// CommitTiming captures internal local graph storage transaction timings. All
// durations are optional and zero when a code path did not run.
type CommitTiming struct {
	Total            time.Duration
	WaitLock         time.Duration
	EnsureReady      time.Duration
	ConflictCheck    time.Duration
	IndexValidation  time.Duration
	TxnBeginAppend   time.Duration
	NodeAppend       time.Duration
	EdgeAppend       time.Duration
	SchemaAppend     time.Duration
	EmbeddingAppend  time.Duration
	JournalAppend    time.Duration
	TxnCommitAppend  time.Duration
	NodeSync         time.Duration
	EdgeSync         time.Duration
	JournalSync      time.Duration
	SchemaSync       time.Duration
	EmbeddingSync    time.Duration
	VectorSync       time.Duration
	TxnSync          time.Duration
	InMemoryApply    time.Duration
	NodePuts         int
	NodeDeletes      int
	EdgePuts         int
	EdgeDeletes      int
	SchemaPuts       int
	SchemaDeletes    int
	EmbeddingSetPuts int
	EmbeddingBatches int
	EmbeddingVectors int
	TouchedDomains   int
}

type CommitHook func(CommitInfo) error

type Txn interface {
	ExpectRevision(revision uint64)
	ExpectRevisionFence(fence RevisionFence)
	ExpectDataRevision(fence DataRevisionFence)
	ExpectDomainSchemaCatalogRevision(revision uint64)
	SetIdentity(commandID string, transactionID uuid.UUID) error
	SetChangeBatch(input ChangeBatchInput) error
	SetCommitHook(hook CommitHook)
	SetIdempotency(record IdempotencyRecord)
	PutNode(node graph.Node) error
	PutNodePatch(node graph.Node, patches []DataPatch) error
	DeleteNode(id graph.NodeID) error
	PutEdge(edge graph.Edge) error
	DeleteEdge(id graph.EdgeID) error
	PutDomainSchema(value schema.DomainSchema) error
	DeleteDomainSchema(domainID graph.DomainID) error
	PutEmbeddingSet(value EmbeddingSetMutation) error
	PutEmbeddingBatch(value EmbeddingBatchMutation) error
	Commit() error
	CommitWithInfo() (CommitInfo, error)
	Rollback() error
}

func NewUUIDv7() (uuid.UUID, error) { return uuid.NewV7() }
