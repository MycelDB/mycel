package graphstorage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"

	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
	"github.com/myceldb/mycel/internal/encryption"
	"github.com/myceldb/mycel/internal/fsperm"

	"github.com/google/uuid"

	"github.com/myceldb/mycel/internal/graph/adjacency"
	graph "github.com/myceldb/mycel/internal/graph/model"
	"github.com/myceldb/mycel/internal/runtime/faultinject"
	schema "github.com/myceldb/mycel/internal/schema/model"
)

const storeManifestVersion = 4

type manifest struct {
	FormatVersion          int      `json:"format_version"`
	NodeSegments           []string `json:"node_segments"`
	EdgeSegments           []string `json:"edge_segments"`
	TxnSegments            []string `json:"txn_segments"`
	JournalSegments        []string `json:"journal_segments,omitempty"`
	SchemaSegments         []string `json:"schema_segments,omitempty"`
	EmbeddingSegments      []string `json:"embedding_segments,omitempty"`
	ActiveNodeSegment      string   `json:"active_node_segment"`
	ActiveEdgeSegment      string   `json:"active_edge_segment"`
	ActiveTxnSegment       string   `json:"active_txn_segment"`
	ActiveJournalSegment   string   `json:"active_journal_segment,omitempty"`
	ActiveSchemaSegment    string   `json:"active_schema_segment,omitempty"`
	ActiveEmbeddingSegment string   `json:"active_embedding_segment,omitempty"`
}

type Options struct {
	Encryption *encryption.Service
	Faults     *faultinject.Controller
}

type LocalStore struct {
	mu                  sync.RWMutex
	vectorMaintenanceMu sync.Mutex
	vectorCompactionMu  sync.Mutex
	path                string
	encryption          *encryption.Service
	faults              *faultinject.Controller
	state               StoreState
	manifest            manifest
	nodes               *segment
	edges               *segment
	txns                *segment
	journal             *segment
	schemas             *segment
	embeddings          *segment
	vectors             *embeddingstorage.Store
	nodeRecords         map[graph.NodeID]graph.Node
	edgeRecords         map[graph.EdgeID]graph.Edge
	nodeMeta            map[graph.NodeID]NodeMeta
	edgeMeta            map[graph.EdgeID]EdgeMeta
	nodesByDomain       map[graph.DomainID]map[graph.NodeID]struct{}
	// Current and retained-history node orders are derived cursor indexes. The
	// current tree excludes tombstones; the history tree retains IDs so
	// revision-pinned scans can resolve the visible version pagewise.
	currentNodeOrder          map[graph.DomainID]*orderedTree[graph.NodeID, struct{}]
	historyNodeOrder          map[graph.DomainID]*orderedTree[graph.NodeID, struct{}]
	labelIndex                map[graph.DomainID]map[string]map[graph.NodeID]struct{}
	tagIndex                  map[graph.DomainID]map[string]map[graph.NodeID]struct{}
	configuredIndexes         map[graph.DomainID][]schema.IndexDefinition
	indexMetadata             map[string]IndexMetadata
	nodePropertyIndex         map[string]map[string]nodePropertyIndexEntry
	nodePropertyOrder         map[string]*orderedTree[string, nodePropertyIndexEntry]
	historyNodePropertyOrder  map[string]*orderedTree[string, graph.NodeID]
	edgePropertyIndex         map[string]map[string]edgePropertyIndexEntry
	edgeAdjacencyOut          map[graph.DomainID]map[graph.NodeID]map[string]map[string]graph.EdgeID
	edgeAdjacencyIn           map[graph.DomainID]map[graph.NodeID]map[string]map[string]graph.EdgeID
	currentAdjacencyOrder     map[adjacencyOrderIdentity]*orderedTree[string, graph.EdgeID]
	historyAdjacencyOrder     map[adjacencyOrderIdentity]*orderedTree[string, graph.EdgeID]
	containsChildren          map[graph.NodeID][]graph.EdgeID
	containsParent            map[graph.NodeID]graph.EdgeID
	edgeIndex                 adjacency.EdgeIndex
	persistentIndexLoadStatus PersistentIndexStatus
	journalDay                map[int]map[graph.NodeID]struct{}
	blobRefs                  map[graph.BlobID]map[graph.NodeID]struct{}
	nodeHistory               map[graph.NodeID][]nodeVersion
	edgeHistory               map[graph.EdgeID][]edgeVersion
	domainSchema              *schema.DomainSchema
	domainSchemaHistory       []domainSchemaVersion
	domainSchemaModRev        uint64
	embeddingSets             map[embeddingmodel.SetID]embeddingmodel.Set
	embeddingSetHistory       map[embeddingmodel.SetID][]embeddingSetVersion
	embeddingSetModRev        map[embeddingmodel.SetID]uint64
	embeddingSetIdentity      map[string]embeddingmodel.SetID
	embeddingSetDescriptors   map[embeddingmodel.SetID]embeddingstorage.TypeDescriptor
	embeddingBatches          map[embeddingmodel.SetID]map[embeddingmodel.BatchID]embeddingmodel.Batch
	embeddingBatchProgress    map[embeddingmodel.SetID]map[embeddingmodel.BatchID]embeddingmodel.BatchProgress
	embeddingInstances        map[embeddingmodel.EmbeddingID]embeddingInstanceRecord
	embeddingInstanceKeys     map[embeddingmodel.SetID]map[string]embeddingmodel.EmbeddingID
	embeddingMappings         map[embeddingmodel.EmbeddingID]embeddingstorage.Location
	embeddingMappingSHA256    map[embeddingmodel.EmbeddingID]string
	vectorMappingTable        *embeddingstorage.MappingTable
	vectorMappingOverrides    map[embeddingmodel.EmbeddingID]embeddingstorage.MappingEntry
	revision                  uint64
	retentionWatermark        uint64
	// nodeModRev/edgeModRev record the store revision at which each entity was
	// last written, enabling write-set (fine-grained) conflict detection so that
	// concurrent transactions touching disjoint entities do not conflict.
	nodeModRev               map[graph.NodeID]uint64
	edgeModRev               map[graph.EdgeID]uint64
	dataModRev               map[string]uint64
	idempotencyRecords       map[string]IdempotencyRecord
	idempotencyEvictions     uint64
	transactionCommits       []TransactionCommitRecord
	commandCommits           map[string]TransactionCommitRecord
	transactionByID          map[uuid.UUID]TransactionCommitRecord
	changeBatches            map[uint64]CommittedChangeBatch
	securityInvalidations    map[string]bool
	securityErasures         map[string]bool
	securityRevision         uint64
	lastCommitLocation       RecordLocation
	loadedCheckpointRevision uint64
}

type entityVersion[T any] struct {
	Revision uint64
	Entity   T
	Deleted  bool
}

type nodeVersion = entityVersion[graph.Node]
type edgeVersion = entityVersion[graph.Edge]

type domainSchemaVersion struct {
	Revision uint64
	Schema   schema.DomainSchema
	Deleted  bool
}

type embeddingSetVersion struct {
	Revision uint64
	Set      embeddingmodel.Set
	Deleted  bool
}

type embeddingInstanceRecord struct {
	Instance embeddingmodel.Instance
	BatchID  embeddingmodel.BatchID
	Revision uint64
}

func Open(ctx context.Context, spacePath string) (*LocalStore, error) {
	return OpenWithOptions(ctx, spacePath, Options{})
}

func OpenWithOptions(ctx context.Context, spacePath string, opts Options) (*LocalStore, error) {
	s := &LocalStore{path: spacePath, encryption: opts.Encryption, faults: opts.Faults, state: StoreStateOpening}
	if err := s.open(ctx); err != nil {
		s.state = StoreStateError
		return nil, err
	}
	return s, nil
}
func (s *LocalStore) State() StoreState { s.mu.RLock(); defer s.mu.RUnlock(); return s.state }

// Revision returns the current in-memory committed graph revision. It advances
// once per committed storage transaction and is used for optimistic transaction
// conflict detection.
// RetentionWatermark is the oldest committed revision available for exact
// historical reads. Revision zero means that no committed snapshot exists.
func (s *LocalStore) RetentionWatermark() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.revision == 0 {
		return 0
	}
	if s.retentionWatermark == 0 {
		return 1
	}
	return s.retentionWatermark
}

func (s *LocalStore) Revision() uint64 { s.mu.RLock(); defer s.mu.RUnlock(); return s.revision }

// NodeRevision returns the last committed graph revision that changed id. A
// missing or never-written node returns zero.
func (s *LocalStore) NodeRevision(id graph.NodeID) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nodeModRev[id]
}

// EdgeRevision returns the last committed graph revision that changed id. A
// missing or never-written edge returns zero.
func (s *LocalStore) EdgeRevision(id graph.EdgeID) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.edgeModRev[id]
}

func (s *LocalStore) open(ctx context.Context) error {
	if err := os.MkdirAll(filepath.Join(s.path, "segments"), fsperm.PrivateDir); err != nil {
		return err
	}
	m, err := s.loadManifest()
	if err != nil {
		return err
	}
	s.manifest = m
	s.txns, err = openSegment(filepath.Join(s.path, m.ActiveTxnSegment), SegmentKindTxn, s.encryption)
	if err != nil {
		return err
	}
	s.nodes, err = openSegment(filepath.Join(s.path, m.ActiveNodeSegment), SegmentKindNode, s.encryption)
	if err != nil {
		return err
	}
	s.edges, err = openSegment(filepath.Join(s.path, m.ActiveEdgeSegment), SegmentKindEdge, s.encryption)
	if err != nil {
		return err
	}
	s.journal, err = openSegment(filepath.Join(s.path, m.ActiveJournalSegment), SegmentKindJournal, s.encryption)
	if err != nil {
		return err
	}
	s.schemas, err = openSegment(filepath.Join(s.path, m.ActiveSchemaSegment), SegmentKindSchema, s.encryption)
	if err != nil {
		return err
	}
	s.embeddings, err = openSegment(filepath.Join(s.path, m.ActiveEmbeddingSegment), SegmentKindEmbedding, s.encryption)
	if err != nil {
		return err
	}
	s.vectors, err = embeddingstorage.Open(embeddingstorage.Config{Directory: filepath.Join(s.path, "vectors")})
	if err != nil {
		return err
	}
	if table, present, err := s.vectors.LoadMappingTable(); err != nil {
		return err
	} else if present {
		s.vectorMappingTable = &table
		s.vectorMappingOverrides = make(map[embeddingmodel.EmbeddingID]embeddingstorage.MappingEntry, len(table.Entries))
		for _, entry := range table.Entries {
			s.vectorMappingOverrides[entry.EmbeddingID] = entry
		}
	}
	s.state = StoreStateRebuildingIndex
	loaded, err := s.loadCheckpoint(ctx)
	if err != nil {
		return err
	}
	if !loaded {
		if err := s.rebuildIndexes(ctx); err != nil {
			return err
		}
	}
	if err := s.loadIdempotencyRecords(ctx); err != nil {
		return err
	}
	if err := s.loadAuthoritativeTransactions(ctx); err != nil {
		return err
	}
	_, _ = s.vectors.RetireSegmentsNotReferenced(s.embeddingMappings)
	s.rebuildNodePropertyOrdersLocked()
	s.state = StoreStateReady
	return nil
}

func (s *LocalStore) loadManifest() (manifest, error) {
	path := filepath.Join(s.path, "manifest.mycel")
	raw, err := os.ReadFile(path)
	if err == nil {
		var m manifest
		if err := json.Unmarshal(raw, &m); err != nil {
			return manifest{}, err
		}
		if m.FormatVersion < 1 || m.FormatVersion > storeManifestVersion {
			return manifest{}, fmt.Errorf("%w: graph store manifest version %d", ErrUnsupported, m.FormatVersion)
		}
		migrated := false
		if m.FormatVersion == 1 {
			m.JournalSegments = []string{"segments/journal-000001.kseg"}
			m.ActiveJournalSegment = m.JournalSegments[0]
			migrated = true
		}
		if m.FormatVersion < 3 {
			m.SchemaSegments = []string{"segments/schema-000001.kseg"}
			m.ActiveSchemaSegment = m.SchemaSegments[0]
			migrated = true
		}
		if m.FormatVersion < 4 {
			m.EmbeddingSegments = []string{"segments/embedding-000001.kseg"}
			m.ActiveEmbeddingSegment = m.EmbeddingSegments[0]
			migrated = true
		}
		if migrated {
			m.FormatVersion = storeManifestVersion
			if err := writeStoreManifest(path, m); err != nil {
				return manifest{}, err
			}
		}
		if len(m.JournalSegments) == 0 || m.ActiveJournalSegment == "" {
			return manifest{}, fmt.Errorf("%w: graph store manifest is missing journal family", ErrInvalidRecord)
		}
		if len(m.SchemaSegments) == 0 || m.ActiveSchemaSegment == "" {
			return manifest{}, fmt.Errorf("%w: graph store manifest is missing schema family", ErrInvalidRecord)
		}
		if len(m.EmbeddingSegments) == 0 || m.ActiveEmbeddingSegment == "" {
			return manifest{}, fmt.Errorf("%w: graph store manifest is missing embedding family", ErrInvalidRecord)
		}
		return m, nil
	}
	if !os.IsNotExist(err) {
		return manifest{}, err
	}
	m := manifest{FormatVersion: storeManifestVersion, NodeSegments: []string{"segments/nodes-000001.kseg"}, EdgeSegments: []string{"segments/edges-000001.kseg"}, TxnSegments: []string{"segments/txns-000001.kseg"}, JournalSegments: []string{"segments/journal-000001.kseg"}, SchemaSegments: []string{"segments/schema-000001.kseg"}, EmbeddingSegments: []string{"segments/embedding-000001.kseg"}, ActiveNodeSegment: "segments/nodes-000001.kseg", ActiveEdgeSegment: "segments/edges-000001.kseg", ActiveTxnSegment: "segments/txns-000001.kseg", ActiveJournalSegment: "segments/journal-000001.kseg", ActiveSchemaSegment: "segments/schema-000001.kseg", ActiveEmbeddingSegment: "segments/embedding-000001.kseg"}
	return m, writeStoreManifest(path, m)
}

func writeStoreManifest(path string, m manifest) error {
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	return os.WriteFile(path, b, fsperm.PrivateFile)
}

func (s *LocalStore) rebuildIndexes(ctx context.Context) error {
	s.resetIndexes()
	if err := s.loadIndexManifestLocked(); err != nil {
		return err
	}
	committed := map[uuid.UUID]struct{}{}
	commitRevision := map[uuid.UUID]uint64{}
	s.revision = 0
	for _, seg := range s.manifest.TxnSegments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := scanSegment(filepath.Join(s.path, seg), SegmentKindTxn, s.encryption, func(r scannedRecord) error {
			if r.header.kind == RecordKindTxnCommit {
				if _, exists := committed[r.header.txnID]; !exists {
					s.revision++
					commitRevision[r.header.txnID] = s.revision
				}
				committed[r.header.txnID] = struct{}{}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	for _, seg := range s.manifest.NodeSegments {
		if err := s.replayNodeSegmentFrom(filepath.Join(s.path, seg), segmentHeaderLen, commitRevision); err != nil {
			return err
		}
	}
	for _, seg := range s.manifest.EdgeSegments {
		if err := s.replayEdgeSegmentFrom(filepath.Join(s.path, seg), segmentHeaderLen, commitRevision); err != nil {
			return err
		}
	}
	for _, seg := range s.manifest.SchemaSegments {
		if err := s.replaySchemaSegmentFrom(filepath.Join(s.path, seg), segmentHeaderLen, commitRevision); err != nil {
			return err
		}
	}
	for _, seg := range s.manifest.EmbeddingSegments {
		if err := s.replayEmbeddingSegmentFrom(filepath.Join(s.path, seg), segmentHeaderLen, commitRevision); err != nil {
			return err
		}
	}
	for key, meta := range s.indexMetadata {
		if meta.BuildState == IndexBuildStateReady {
			meta.LastIndexedGraphRevision = s.revision
			s.indexMetadata[key] = meta
		}
	}
	return nil
}

func (s *LocalStore) resetIndexes() {
	s.nodeRecords = map[graph.NodeID]graph.Node{}
	s.edgeRecords = map[graph.EdgeID]graph.Edge{}
	s.nodeMeta = map[graph.NodeID]NodeMeta{}
	s.edgeMeta = map[graph.EdgeID]EdgeMeta{}
	s.nodesByDomain = map[graph.DomainID]map[graph.NodeID]struct{}{}
	s.currentNodeOrder = map[graph.DomainID]*orderedTree[graph.NodeID, struct{}]{}
	s.historyNodeOrder = map[graph.DomainID]*orderedTree[graph.NodeID, struct{}]{}
	s.labelIndex = map[graph.DomainID]map[string]map[graph.NodeID]struct{}{}
	s.tagIndex = map[graph.DomainID]map[string]map[graph.NodeID]struct{}{}
	s.configuredIndexes = map[graph.DomainID][]schema.IndexDefinition{}
	s.indexMetadata = map[string]IndexMetadata{}
	s.nodePropertyIndex = map[string]map[string]nodePropertyIndexEntry{}
	s.nodePropertyOrder = map[string]*orderedTree[string, nodePropertyIndexEntry]{}
	s.historyNodePropertyOrder = map[string]*orderedTree[string, graph.NodeID]{}
	s.edgePropertyIndex = map[string]map[string]edgePropertyIndexEntry{}
	s.edgeAdjacencyOut = map[graph.DomainID]map[graph.NodeID]map[string]map[string]graph.EdgeID{}
	s.edgeAdjacencyIn = map[graph.DomainID]map[graph.NodeID]map[string]map[string]graph.EdgeID{}
	s.currentAdjacencyOrder = map[adjacencyOrderIdentity]*orderedTree[string, graph.EdgeID]{}
	s.historyAdjacencyOrder = map[adjacencyOrderIdentity]*orderedTree[string, graph.EdgeID]{}
	s.containsChildren = map[graph.NodeID][]graph.EdgeID{}
	s.containsParent = map[graph.NodeID]graph.EdgeID{}
	s.edgeIndex = adjacency.NewMemoryEdgeIndex()
	s.journalDay = map[int]map[graph.NodeID]struct{}{}
	s.blobRefs = map[graph.BlobID]map[graph.NodeID]struct{}{}
	s.nodeHistory = map[graph.NodeID][]nodeVersion{}
	s.edgeHistory = map[graph.EdgeID][]edgeVersion{}
	s.domainSchema = nil
	s.domainSchemaHistory = nil
	s.domainSchemaModRev = 0
	s.embeddingSets = map[embeddingmodel.SetID]embeddingmodel.Set{}
	s.embeddingSetHistory = map[embeddingmodel.SetID][]embeddingSetVersion{}
	s.embeddingSetModRev = map[embeddingmodel.SetID]uint64{}
	s.embeddingSetIdentity = map[string]embeddingmodel.SetID{}
	s.embeddingSetDescriptors = map[embeddingmodel.SetID]embeddingstorage.TypeDescriptor{}
	s.embeddingBatches = map[embeddingmodel.SetID]map[embeddingmodel.BatchID]embeddingmodel.Batch{}
	s.embeddingBatchProgress = map[embeddingmodel.SetID]map[embeddingmodel.BatchID]embeddingmodel.BatchProgress{}
	s.embeddingInstances = map[embeddingmodel.EmbeddingID]embeddingInstanceRecord{}
	s.embeddingInstanceKeys = map[embeddingmodel.SetID]map[string]embeddingmodel.EmbeddingID{}
	s.embeddingMappings = map[embeddingmodel.EmbeddingID]embeddingstorage.Location{}
	s.embeddingMappingSHA256 = map[embeddingmodel.EmbeddingID]string{}
	s.nodeModRev = map[graph.NodeID]uint64{}
	s.edgeModRev = map[graph.EdgeID]uint64{}
	s.dataModRev = map[string]uint64{}
	s.idempotencyRecords = map[string]IdempotencyRecord{}
	s.transactionCommits = nil
	s.commandCommits = map[string]TransactionCommitRecord{}
	s.transactionByID = map[uuid.UUID]TransactionCommitRecord{}
	s.changeBatches = map[uint64]CommittedChangeBatch{}
	s.securityInvalidations = map[string]bool{}
	s.securityErasures = map[string]bool{}
	s.securityRevision = 0
	s.lastCommitLocation = RecordLocation{}
	s.loadedCheckpointRevision = 0
	s.retentionWatermark = 0
}
func (s *LocalStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state = StoreStateClosed
	var err error
	if s.nodes != nil {
		err = s.nodes.close()
	}
	if s.edges != nil {
		if e := s.edges.close(); err == nil {
			err = e
		}
	}
	if s.txns != nil {
		if e := s.txns.close(); err == nil {
			err = e
		}
	}
	if s.journal != nil {
		if e := s.journal.close(); err == nil {
			err = e
		}
	}
	if s.schemas != nil {
		if e := s.schemas.close(); err == nil {
			err = e
		}
	}
	if s.embeddings != nil {
		if e := s.embeddings.close(); err == nil {
			err = e
		}
	}
	if s.vectors != nil {
		if e := s.vectors.Close(); err == nil {
			err = e
		}
	}
	return err
}
func (s *LocalStore) ensureReady() error {
	if s.state == StoreStateClosed {
		return ErrClosed
	}
	if s.state != StoreStateReady {
		return fmt.Errorf("graph storage not ready: %s", s.state)
	}
	return nil
}

func (s *LocalStore) Begin(ctx context.Context) (Txn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return nil, err
	}
	return &localTxn{store: s, id: id}, nil
}
func (s *LocalStore) GetNode(ctx context.Context, id graph.NodeID) (graph.Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n, ok := s.nodeRecords[id]
	if !ok || s.nodeSecurityDeniedLocked(id) {
		return graph.Node{}, ErrNotFound
	}
	return cloneNode(n), ctx.Err()
}

func (s *LocalStore) GetNodeAt(ctx context.Context, id graph.NodeID, revision uint64) (graph.Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return graph.Node{}, err
	}
	if err := s.snapshotRevisionErrorLocked(revision); err != nil {
		return graph.Node{}, err
	}
	n, ok := nodeAtRevision(s.nodeHistory[id], revision)
	if !ok || s.nodeSecurityDeniedLocked(id) {
		return graph.Node{}, ErrNotFound
	}
	return cloneNode(n), ctx.Err()
}

func (s *LocalStore) ListNodesIncludingSecurityDenied(ctx context.Context) ([]graph.Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]graph.Node, 0, len(s.nodeRecords))
	for _, node := range s.nodeRecords {
		out = append(out, cloneNode(node))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.String() < out[j].ID.String() })
	return out, ctx.Err()
}

func (s *LocalStore) ListNodes(ctx context.Context) ([]graph.Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]graph.Node, 0, len(s.nodeRecords))
	for _, n := range s.nodeRecords {
		if !s.nodeSecurityDeniedLocked(n.ID) {
			out = append(out, cloneNode(n))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.String() < out[j].ID.String() })
	return out, ctx.Err()
}
func (s *LocalStore) ListNodesByDomain(ctx context.Context, domainID graph.DomainID) ([]graph.Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	set := s.nodesByDomain[domainID]
	out := make([]graph.Node, 0, len(set))
	for id := range set {
		if n, ok := s.nodeRecords[id]; ok && !s.nodeSecurityDeniedLocked(id) {
			out = append(out, cloneNode(n))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.String() < out[j].ID.String() })
	return out, ctx.Err()
}

func (s *LocalStore) ListNodesByDomainAt(ctx context.Context, domainID graph.DomainID, revision uint64) ([]graph.Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, err
	}
	if err := s.snapshotRevisionErrorLocked(revision); err != nil {
		return nil, err
	}
	out := make([]graph.Node, 0, len(s.nodeHistory))
	for _, versions := range s.nodeHistory {
		n, ok := nodeAtRevision(versions, revision)
		if ok && n.DomainID == domainID && !s.nodeSecurityDeniedLocked(n.ID) {
			out = append(out, cloneNode(n))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.String() < out[j].ID.String() })
	return out, ctx.Err()
}

// ScanNodesByDomain returns at most Limit visible nodes after Cursor and
// examines at most ExamineLimit ordered IDs. Current scans use the live tree,
// while revision-pinned scans make bounded progress through retained IDs.
func (s *LocalStore) ScanNodesByDomain(ctx context.Context, scan DomainNodeScan) ([]graph.Node, string, int, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", 0, err
	}
	if scan.Limit <= 0 {
		return nil, "", 0, fmt.Errorf("%w: node scan limit must be positive", ErrInvalidRecord)
	}
	if scan.Limit > 500 {
		scan.Limit = 500
	}
	if scan.ExamineLimit <= 0 {
		scan.ExamineLimit = scan.Limit
	}
	var cursor graph.NodeID
	hasCursor := scan.Cursor != ""
	if hasCursor {
		parsed, err := uuid.Parse(scan.Cursor)
		if err != nil {
			return nil, "", 0, fmt.Errorf("%w: invalid node scan cursor", ErrInvalidRecord)
		}
		cursor = parsed
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, "", 0, err
	}
	if scan.Snapshot {
		if err := s.snapshotRevisionErrorLocked(scan.Revision); err != nil {
			return nil, "", 0, err
		}
	}
	order := s.currentNodeOrder[scan.DomainID]
	if scan.Snapshot {
		order = s.historyNodeOrder[scan.DomainID]
	}
	if order == nil {
		return []graph.Node{}, "", 0, nil
	}
	iterator := order.IteratorAfter(cursor, hasCursor)
	out := make([]graph.Node, 0, scan.Limit)
	examined := 0
	lastExamined := ""
	for iterator.HasNext() && examined < scan.ExamineLimit && len(out) < scan.Limit {
		if err := ctx.Err(); err != nil {
			return nil, "", examined, err
		}
		id, _, _ := iterator.Next()
		examined++
		lastExamined = id.String()
		node, ok := s.scanNodeVersion(id, scan)
		if ok {
			out = append(out, cloneNode(node))
		}
	}
	if iterator.HasNext() {
		return out, lastExamined, examined, nil
	}
	return out, "", examined, nil
}

func (s *LocalStore) scanNodeVersion(id graph.NodeID, scan DomainNodeScan) (graph.Node, bool) {
	if s.nodeSecurityDeniedLocked(id) {
		return graph.Node{}, false
	}
	if scan.Snapshot {
		node, ok := entityAtRevision(s.nodeHistory[id], scan.Revision, func(node graph.Node) graph.Node { return node })
		return node, ok && node.DomainID == scan.DomainID
	}
	node, ok := s.nodeRecords[id]
	return node, ok && node.DomainID == scan.DomainID
}

func (s *LocalStore) GetEdge(ctx context.Context, id graph.EdgeID) (graph.Edge, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.edgeRecords[id]
	if !ok || s.edgeSecurityDeniedLocked(e) {
		return graph.Edge{}, ErrNotFound
	}
	return cloneEdge(e), ctx.Err()
}

func (s *LocalStore) GetEdgeAt(ctx context.Context, id graph.EdgeID, revision uint64) (graph.Edge, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return graph.Edge{}, err
	}
	if err := s.snapshotRevisionErrorLocked(revision); err != nil {
		return graph.Edge{}, err
	}
	e, ok := edgeAtRevision(s.edgeHistory[id], revision)
	if !ok || s.edgeSecurityDeniedLocked(e) {
		return graph.Edge{}, ErrNotFound
	}
	return cloneEdge(e), ctx.Err()
}

func (s *LocalStore) ListEdgesIncludingSecurityDenied(ctx context.Context) ([]graph.Edge, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]graph.Edge, 0, len(s.edgeRecords))
	for _, edge := range s.edgeRecords {
		out = append(out, cloneEdge(edge))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.String() < out[j].ID.String() })
	return out, ctx.Err()
}

func (s *LocalStore) ListEdges(ctx context.Context) ([]graph.Edge, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]graph.Edge, 0, len(s.edgeRecords))
	for _, e := range s.edgeRecords {
		if !s.edgeSecurityDeniedLocked(e) {
			out = append(out, cloneEdge(e))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.String() < out[j].ID.String() })
	return out, ctx.Err()
}

func (s *LocalStore) ListEdgesAt(ctx context.Context, revision uint64) ([]graph.Edge, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, err
	}
	if err := s.snapshotRevisionErrorLocked(revision); err != nil {
		return nil, err
	}
	out := make([]graph.Edge, 0, len(s.edgeHistory))
	for _, versions := range s.edgeHistory {
		e, ok := edgeAtRevision(versions, revision)
		if ok && !s.edgeSecurityDeniedLocked(e) {
			out = append(out, cloneEdge(e))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.String() < out[j].ID.String() })
	return out, ctx.Err()
}

func (s *LocalStore) IncomingEdges(ctx context.Context, nodeID graph.NodeID) ([]graph.Edge, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, err
	}
	ids, err := s.edgeIndex.Incoming(ctx, nodeID)
	if err != nil {
		return nil, err
	}
	out := make([]graph.Edge, 0, len(ids))
	for _, id := range ids {
		if e, ok := s.edgeRecords[id]; ok && !s.edgeSecurityDeniedLocked(e) {
			out = append(out, cloneEdge(e))
		}
	}
	return out, ctx.Err()
}
func (s *LocalStore) OutgoingEdges(ctx context.Context, nodeID graph.NodeID) ([]graph.Edge, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, err
	}
	ids, err := s.edgeIndex.Outgoing(ctx, nodeID)
	if err != nil {
		return nil, err
	}
	out := make([]graph.Edge, 0, len(ids))
	for _, id := range ids {
		if e, ok := s.edgeRecords[id]; ok && !s.edgeSecurityDeniedLocked(e) {
			out = append(out, cloneEdge(e))
		}
	}
	return out, ctx.Err()
}

func (s *LocalStore) IncomingEdgesAt(ctx context.Context, nodeID graph.NodeID, revision uint64) ([]graph.Edge, error) {
	return s.endpointEdgesAt(ctx, revision, func(edge graph.Edge) bool { return edge.ToID == nodeID })
}

func (s *LocalStore) OutgoingEdgesAt(ctx context.Context, nodeID graph.NodeID, revision uint64) ([]graph.Edge, error) {
	return s.endpointEdgesAt(ctx, revision, func(edge graph.Edge) bool { return edge.FromID == nodeID })
}

func (s *LocalStore) endpointEdgesAt(ctx context.Context, revision uint64, include func(graph.Edge) bool) ([]graph.Edge, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, err
	}
	if err := s.snapshotRevisionErrorLocked(revision); err != nil {
		return nil, err
	}
	out := make([]graph.Edge, 0, len(s.edgeHistory))
	for _, versions := range s.edgeHistory {
		edge, ok := edgeAtRevision(versions, revision)
		if ok && include(edge) && !s.edgeSecurityDeniedLocked(edge) {
			out = append(out, cloneEdge(edge))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.String() < out[j].ID.String() })
	return out, ctx.Err()
}

func (s *LocalStore) Children(ctx context.Context, parentID graph.NodeID) ([]graph.Edge, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := s.containsChildren[parentID]
	out := make([]graph.Edge, 0, len(ids))
	for _, id := range ids {
		if e, ok := s.edgeRecords[id]; ok && !s.edgeSecurityDeniedLocked(e) {
			out = append(out, cloneEdge(e))
		}
	}
	return out, ctx.Err()
}
func (s *LocalStore) Parent(ctx context.Context, childID graph.NodeID) (*graph.Edge, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	id, ok := s.containsParent[childID]
	if !ok {
		return nil, ctx.Err()
	}
	e := cloneEdge(s.edgeRecords[id])
	if s.edgeSecurityDeniedLocked(e) {
		return nil, ctx.Err()
	}
	return &e, ctx.Err()
}
func (s *LocalStore) NodesByDomain(ctx context.Context, domainID graph.DomainID) ([]graph.NodeID, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	set := s.nodesByDomain[domainID]
	out := make([]graph.NodeID, 0, len(set))
	for id := range set {
		if !s.nodeSecurityDeniedLocked(id) {
			out = append(out, id)
		}
	}
	return out, ctx.Err()
}

// BlobRefCount returns the number of live nodes referencing a blob.
func (s *LocalStore) BlobRefCount(ctx context.Context, id graph.BlobID) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.blobRefs[id]), ctx.Err()
}

func (s *LocalStore) JournalNodesByDayRange(ctx context.Context, from, to int) ([]graph.NodeID, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []graph.NodeID{}
	for day, set := range s.journalDay {
		if day >= from && day <= to {
			for id := range set {
				out = append(out, id)
			}
		}
	}
	return out, ctx.Err()
}

func (s *LocalStore) replayNodeSegmentFrom(path string, offset int64, commitRevision map[uuid.UUID]uint64) error {
	return scanSegmentFromFilter(path, SegmentKindNode, s.encryption, offset, func(header recordHeader) bool {
		_, ok := commitRevision[header.txnID]
		return ok
	}, func(r scannedRecord) error {
		rev := commitRevision[r.header.txnID]
		payload := r.payload
		if envelope, wrapped, err := decodePreparedRecord(r.payload); err != nil {
			return err
		} else if wrapped {
			payload = envelope.Payload
		}
		switch r.header.kind {
		case RecordKindNodePut:
			n, err := decodeNode(payload)
			if err != nil {
				return err
			}
			previous, hasPrevious := s.nodeRecords[n.ID]
			if n.EntityRevision == 0 {
				var previousPtr *graph.Node
				if hasPrevious {
					previousPtr = &previous
				}
				n, _ = prepareNodeDataRevisions(previousPtr, n, rev)
			}
			s.applyNodePut(n, r.location)
			s.appendNodeVersion(n, false, rev)
			s.nodeModRev[n.ID] = rev
			updateDataRevisionIndex(s.dataModRev, n.DataRevisions, derivedNodeEntityRef(n.ID), n.EntityRevision)
		case RecordKindNodeTombstone:
			id := graph.NodeID(r.header.entityID)
			if previous, ok := s.nodeRecords[id]; ok {
				for key := range canonicalNodeFields(previous) {
					s.dataModRev[key] = rev
				}
			}
			s.applyNodeDelete(id, r.location)
			s.appendNodeTombstone(id, rev)
			s.dataModRev[derivedNodeEntityRef(id).Key()] = rev
			s.nodeModRev[id] = rev
		}
		return nil
	})
}

func (s *LocalStore) replayEdgeSegmentFrom(path string, offset int64, commitRevision map[uuid.UUID]uint64) error {
	return scanSegmentFromFilter(path, SegmentKindEdge, s.encryption, offset, func(header recordHeader) bool {
		_, ok := commitRevision[header.txnID]
		return ok
	}, func(r scannedRecord) error {
		rev := commitRevision[r.header.txnID]
		payload := r.payload
		if envelope, wrapped, err := decodePreparedRecord(r.payload); err != nil {
			return err
		} else if wrapped {
			payload = envelope.Payload
		}
		switch r.header.kind {
		case RecordKindEdgePut:
			e, err := decodeEdge(payload)
			if err != nil {
				return err
			}
			previous, hasPrevious := s.edgeRecords[e.ID]
			if e.EntityRevision == 0 {
				var previousPtr *graph.Edge
				if hasPrevious {
					previousPtr = &previous
				}
				e, _ = prepareEdgeDataRevisions(previousPtr, e, rev)
			}
			s.applyEdgePut(e, r.location)
			s.appendEdgeVersion(e, false, rev)
			s.edgeModRev[e.ID] = rev
			updateDataRevisionIndex(s.dataModRev, e.DataRevisions, derivedEdgeEntityRef(e.ID), e.EntityRevision)
		case RecordKindEdgeTombstone:
			id := graph.EdgeID(r.header.entityID)
			if previous, ok := s.edgeRecords[id]; ok {
				for key := range canonicalEdgeFields(previous) {
					s.dataModRev[key] = rev
				}
			}
			s.applyEdgeDelete(id, r.location)
			s.appendEdgeTombstone(id, rev)
			s.dataModRev[derivedEdgeEntityRef(id).Key()] = rev
			s.edgeModRev[id] = rev
		}
		return nil
	})
}

func (s *LocalStore) appendNodeVersion(n graph.Node, deleted bool, revision uint64) {
	appendEntityVersion(s.nodeHistory, n.ID, n, deleted, revision, cloneNode)
}

func (s *LocalStore) appendNodeTombstone(id graph.NodeID, revision uint64) {
	appendEntityTombstone(s.nodeHistory, id, revision)
}

func nodeAtRevision(versions []nodeVersion, revision uint64) (graph.Node, bool) {
	return entityAtRevision(versions, revision, cloneNode)
}

func (s *LocalStore) appendEdgeVersion(e graph.Edge, deleted bool, revision uint64) {
	appendEntityVersion(s.edgeHistory, e.ID, e, deleted, revision, cloneEdge)
}

func (s *LocalStore) appendEdgeTombstone(id graph.EdgeID, revision uint64) {
	appendEntityTombstone(s.edgeHistory, id, revision)
}

func edgeAtRevision(versions []edgeVersion, revision uint64) (graph.Edge, bool) {
	return entityAtRevision(versions, revision, cloneEdge)
}

func appendEntityVersion[K comparable, T any](history map[K][]entityVersion[T], id K, entity T, deleted bool, revision uint64, clone func(T) T) {
	if revision == 0 {
		return
	}
	history[id] = append(history[id], entityVersion[T]{Revision: revision, Entity: clone(entity), Deleted: deleted})
}

func appendEntityTombstone[K comparable, T any](history map[K][]entityVersion[T], id K, revision uint64) {
	if revision == 0 {
		return
	}
	history[id] = append(history[id], entityVersion[T]{Revision: revision, Deleted: true})
}

func entityAtRevision[T any](versions []entityVersion[T], revision uint64, clone func(T) T) (T, bool) {
	idx := sort.Search(len(versions), func(i int) bool { return versions[i].Revision > revision }) - 1
	if idx < 0 || versions[idx].Deleted {
		var zero T
		return zero, false
	}
	return clone(versions[idx].Entity), true
}

func (s *LocalStore) applyNodePut(n graph.Node, loc RecordLocation) {
	s.applyNodePutWithIndexes(n, loc, true, true)
}

func (s *LocalStore) applyNodePutWithIndexes(n graph.Node, loc RecordLocation, labelTagIndexes bool, queryIndexes bool) {
	if old, ok := s.nodeRecords[n.ID]; ok {
		s.removeNodeIndexes(old)
	}
	s.nodeRecords[n.ID] = cloneNode(n)
	s.nodeMeta[n.ID] = NodeMeta{ID: n.ID, DomainID: n.DomainID, Location: loc}
	if n.DomainID != uuid.Nil {
		ensureNodeSet(s.nodesByDomain, n.DomainID)[n.ID] = struct{}{}
		s.ensureCurrentNodeOrder(n.DomainID).Put(n.ID, struct{}{})
		s.ensureHistoryNodeOrder(n.DomainID).Put(n.ID, struct{}{})
		if labelTagIndexes {
			s.addNodeLabelIndexes(n)
			s.addNodeTagIndexes(n)
		}
		if queryIndexes {
			for _, idx := range s.configuredIndexes[n.DomainID] {
				_ = s.addNodePropertyIndexEntry(n, idx)
			}
		}
	}
	propsForIndex := n.Properties
	if len(propsForIndex) == 0 {
		propsForIndex = n.Props
	}
	if day, ok := numberPropInt(propsForIndex["journal_day"]); ok {
		ensureNodeSet(s.journalDay, day)[n.ID] = struct{}{}
	}
	if n.BlobRef != nil {
		ensureNodeSet(s.blobRefs, *n.BlobRef)[n.ID] = struct{}{}
	}
}
func newNodeOrder() *orderedTree[graph.NodeID, struct{}] {
	return newOrderedTree[graph.NodeID, struct{}](
		func(left, right graph.NodeID) bool { return bytes.Compare(left[:], right[:]) < 0 },
		func(id graph.NodeID) uint64 { return hashOrderedBytes(id[:]) },
	)
}

func (s *LocalStore) ensureCurrentNodeOrder(domainID graph.DomainID) *orderedTree[graph.NodeID, struct{}] {
	order := s.currentNodeOrder[domainID]
	if order == nil {
		order = newNodeOrder()
		s.currentNodeOrder[domainID] = order
	}
	return order
}

func (s *LocalStore) ensureHistoryNodeOrder(domainID graph.DomainID) *orderedTree[graph.NodeID, struct{}] {
	order := s.historyNodeOrder[domainID]
	if order == nil {
		order = newNodeOrder()
		s.historyNodeOrder[domainID] = order
	}
	return order
}

func (s *LocalStore) applyNodeDelete(id graph.NodeID, loc RecordLocation) {
	if old, ok := s.nodeRecords[id]; ok {
		s.removeNodeIndexes(old)
	}
	delete(s.nodeRecords, id)
	s.nodeMeta[id] = NodeMeta{ID: id, Deleted: true, Location: loc}
}
func (s *LocalStore) removeNodeIndexes(n graph.Node) {
	if n.DomainID != uuid.Nil {
		delete(s.nodesByDomain[n.DomainID], n.ID)
		if order := s.currentNodeOrder[n.DomainID]; order != nil {
			order.Delete(n.ID)
		}
		if len(s.nodesByDomain[n.DomainID]) == 0 {
			delete(s.nodesByDomain, n.DomainID)
		}
		s.removeNodeLabelIndexes(n)
		s.removeNodeTagIndexes(n)
		for _, idx := range s.configuredIndexes[n.DomainID] {
			s.removeNodePropertyIndexEntry(n, idx)
		}
	}
	propsForIndex := n.Properties
	if len(propsForIndex) == 0 {
		propsForIndex = n.Props
	}
	if day, ok := numberPropInt(propsForIndex["journal_day"]); ok {
		delete(s.journalDay[day], n.ID)
	}
	if n.BlobRef != nil {
		delete(s.blobRefs[*n.BlobRef], n.ID)
		if len(s.blobRefs[*n.BlobRef]) == 0 {
			delete(s.blobRefs, *n.BlobRef)
		}
	}
}
func (s *LocalStore) applyEdgePut(e graph.Edge, loc RecordLocation) {
	if old, ok := s.edgeRecords[e.ID]; ok {
		s.removeEdgeIndexes(old)
	}
	stored := cloneEdge(e)
	s.edgeRecords[e.ID] = stored
	s.edgeMeta[e.ID] = EdgeMeta{ID: e.ID, DomainID: e.DomainID, FromID: e.FromID, ToID: e.ToID, Labels: append([]string(nil), e.Labels...), Location: loc}
	_ = s.edgeIndex.Put(context.Background(), stored)
	s.addEdgeAdjacencyIndexes(stored)
	for _, idx := range s.configuredIndexes[e.DomainID] {
		_ = s.addEdgePropertyIndexEntry(stored, idx)
	}
	if graph.EdgeHasLabels(e, []string{"contains"}) {
		s.containsChildren[e.FromID] = append(s.containsChildren[e.FromID], e.ID)
		s.containsParent[e.ToID] = e.ID
		s.sortChildren(e.FromID)
	}
}
func (s *LocalStore) applyEdgeDelete(id graph.EdgeID, loc RecordLocation) {
	if old, ok := s.edgeRecords[id]; ok {
		s.removeEdgeIndexes(old)
	}
	delete(s.edgeRecords, id)
	s.edgeMeta[id] = EdgeMeta{ID: id, Deleted: true, Location: loc}
}
func (s *LocalStore) removeEdgeIndexes(e graph.Edge) {
	_ = s.edgeIndex.Delete(context.Background(), e)
	s.removeEdgeAdjacencyIndexes(e)
	for _, idx := range s.configuredIndexes[e.DomainID] {
		s.removeEdgePropertyIndexEntry(e, idx)
	}
	if graph.EdgeHasLabels(e, []string{"contains"}) {
		ids := s.containsChildren[e.FromID]
		out := ids[:0]
		for _, id := range ids {
			if id != e.ID {
				out = append(out, id)
			}
		}
		if len(out) == 0 {
			delete(s.containsChildren, e.FromID)
		} else {
			s.containsChildren[e.FromID] = out
		}
		if s.containsParent[e.ToID] == e.ID {
			delete(s.containsParent, e.ToID)
		}
	}
}
func (s *LocalStore) sortChildren(parent graph.NodeID) {
	sort.SliceStable(s.containsChildren[parent], func(i, j int) bool {
		ei := s.edgeRecords[s.containsChildren[parent][i]]
		ej := s.edgeRecords[s.containsChildren[parent][j]]
		oi, iok := numberPropInt(ei.Properties["order"])
		oj, jok := numberPropInt(ej.Properties["order"])
		if iok && jok && oi != oj {
			return oi < oj
		}
		if iok != jok {
			return iok
		}
		return ei.ID.String() < ej.ID.String()
	})
}

func ensureNodeSet[K comparable](m map[K]map[graph.NodeID]struct{}, key K) map[graph.NodeID]struct{} {
	set := m[key]
	if set == nil {
		set = map[graph.NodeID]struct{}{}
		m[key] = set
	}
	return set
}
func numberPropInt(v any) (int, bool) {
	switch x := v.(type) {
	case int:
		return x, true
	case int8:
		return int(x), true
	case int16:
		return int(x), true
	case int32:
		return int(x), true
	case int64:
		return int(x), true
	case uint:
		return int(x), true
	case uint8:
		return int(x), true
	case uint16:
		return int(x), true
	case uint32:
		return int(x), true
	case uint64:
		return int(x), true
	case float32:
		return int(x), true
	case float64:
		return int(x), true
	default:
		return 0, false
	}
}
func cloneNode(n graph.Node) graph.Node {
	n.Labels = append([]string(nil), n.Labels...)
	n.Properties = cloneProps(n.Properties)
	n.Payload = cloneProps(n.Payload)
	n.Meta = cloneProps(n.Meta)
	n.Props = cloneProps(n.Props)
	n.CanonicalFields = cloneProps(n.CanonicalFields)
	n.DataRevisions = cloneRevisions(n.DataRevisions)
	return n
}
func cloneEdge(e graph.Edge) graph.Edge {
	e.Labels = append([]string(nil), e.Labels...)
	e.Properties = cloneProps(e.Properties)
	e.Payload = cloneProps(e.Payload)
	e.Meta = cloneProps(e.Meta)
	e.CanonicalFields = cloneProps(e.CanonicalFields)
	e.DataRevisions = cloneRevisions(e.DataRevisions)
	return e
}
func cloneRevisions(in map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64, len(in))
	for key, revision := range in {
		out[key] = revision
	}
	return out
}

func cloneProps(in map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range in {
		out[k] = v
	}
	return out
}
