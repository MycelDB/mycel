package service

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/partitioning"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graphjournal "github.com/myceldb/mycel/internal/graph/journal"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	"github.com/myceldb/mycel/internal/runtime/faultinject"
	domainspace "github.com/myceldb/mycel/internal/space/model"
)

const graphRaftSnapshotVersion = 9

type graphRaftSnapshot struct {
	Version         int                              `json:"version"`
	PartitionID     uint32                           `json:"partition_id"`
	PartitionCount  uint32                           `json:"partition_count"`
	Spaces          []graphRaftSpaceState            `json:"spaces"`
	AppliedCommands []string                         `json:"applied_commands,omitempty"`
	ChangeJournal   []graphjournal.Entry             `json:"change_journal,omitempty"`
	JournalCursors  []graphChangeJournalCursorRecord `json:"journal_cursors,omitempty"`
}

type graphRaftSpaceState struct {
	SpaceID                string                                     `json:"space_id"`
	DomainID               string                                     `json:"domain_id"`
	Revision               uint64                                     `json:"revision"`
	VisibleWatermark       uint64                                     `json:"visible_watermark,omitempty"`
	RetentionWatermark     uint64                                     `json:"retention_watermark,omitempty"`
	Nodes                  []graphmodel.Node                          `json:"nodes"`
	Edges                  []graphmodel.Edge                          `json:"edges"`
	NodeVersions           []graphstorage.NodeVersionSnapshot         `json:"node_versions,omitempty"`
	EdgeVersions           []graphstorage.EdgeVersionSnapshot         `json:"edge_versions,omitempty"`
	DomainSchemaVersions   []graphstorage.DomainSchemaVersionSnapshot `json:"domain_schema_versions,omitempty"`
	IdempotencyRecords     []graphstorage.IdempotencyRecord           `json:"idempotency_records,omitempty"`
	Transactions           []graphstorage.TransactionSnapshot         `json:"transactions,omitempty"`
	TransactionLogBoundary graphstorage.RecordLocation                `json:"transaction_log_boundary,omitempty"`
	JournalEntries         []graphjournal.Entry                       `json:"journal_entries,omitempty"`
	Embedding              *graphstorage.EmbeddingSnapshot            `json:"embedding,omitempty"`
}

func (s RaftStateMachine) Snapshot() ([]byte, error) {
	if s.Module == nil {
		return nil, fmt.Errorf("graph raft state machine module is required")
	}
	return s.Module.snapshotRaftPartition(context.Background(), s.PartitionID, s.PartitionCount)
}

func (s RaftStateMachine) RestoreSnapshot(data []byte) error {
	if s.Module == nil {
		return fmt.Errorf("graph raft state machine module is required")
	}
	return s.Module.restoreRaftPartition(context.Background(), data, s.PartitionID, s.PartitionCount)
}

func (m *Module) snapshotRaftPartition(ctx context.Context, partitionID, partitionCount uint32) ([]byte, error) {
	if partitionCount == 0 {
		return nil, fmt.Errorf("graph raft snapshot partition_count is required")
	}
	snap := graphRaftSnapshot{Version: graphRaftSnapshotVersion, PartitionID: partitionID, PartitionCount: partitionCount}
	legacyJournal, err := m.graphChangeJournal(ctx, partitionID)
	if err != nil {
		return nil, err
	}
	snap.ChangeJournal = legacyJournal.Entries()
	authoritativeJournalEntries, err := m.authoritativeGraphChangeEntries(ctx, partitionID, partitionCount)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	for _, cursor := range m.graphJournalCursors {
		spaceID, parseErr := uuid.Parse(cursor.SpaceID)
		if parseErr != nil {
			continue
		}
		cursorPartition, partitionErr := partitioning.PartitionForSpaceID(domainspace.SpaceID(spaceID), partitionCount)
		if partitionErr == nil && uint32(cursorPartition) == partitionID {
			snap.JournalCursors = append(snap.JournalCursors, cursor)
		}
	}
	m.mu.Unlock()
	keys, err := m.partitionDomainStoreKeys(ctx, partitionID, partitionCount)
	if err != nil {
		return nil, err
	}
	for _, key := range keys {
		store, err := m.existingStoreForConsistencyStats(ctx, key.SpaceID, key.DomainID)
		if err != nil {
			return nil, err
		}
		hasEmbeddings, err := store.HasAuthoritativeEmbeddingData(ctx)
		if err != nil {
			return nil, err
		}
		nodes, err := store.ListNodesIncludingSecurityDenied(ctx)
		if err != nil {
			return nil, err
		}
		edges, err := store.ListEdgesIncludingSecurityDenied(ctx)
		if err != nil {
			return nil, err
		}
		nodeVersions, edgeVersions, err := store.VersionSnapshots(ctx)
		if err != nil {
			return nil, err
		}
		domainSchemaVersions, err := store.DomainSchemaVersionSnapshots(ctx)
		if err != nil {
			return nil, err
		}
		idempotencyRecords, err := store.ListIdempotencyRecords(ctx)
		if err != nil {
			return nil, err
		}
		transactions, err := store.TransactionSnapshots(ctx)
		if err != nil {
			return nil, err
		}
		boundary, watermark, err := store.TransactionLogBoundary(ctx)
		if err != nil {
			return nil, err
		}
		if watermark != store.Revision() {
			return nil, fmt.Errorf("graph snapshot transaction watermark mismatch for %s/%s", key.SpaceID, key.DomainID)
		}
		state := graphRaftSpaceState{SpaceID: key.SpaceID, DomainID: key.DomainID, Revision: watermark, VisibleWatermark: watermark, RetentionWatermark: store.RetentionWatermark(), Nodes: nodes, Edges: edges, NodeVersions: nodeVersions, EdgeVersions: edgeVersions, DomainSchemaVersions: domainSchemaVersions, IdempotencyRecords: idempotencyRecords, Transactions: transactions, TransactionLogBoundary: boundary}
		if hasEmbeddings {
			embeddingSnapshot, err := store.EmbeddingSnapshot(ctx, embeddingstorage.DefaultSnapshotChunkSize)
			if err != nil {
				return nil, err
			}
			if embeddingSnapshot.Revision != watermark {
				return nil, fmt.Errorf("graph snapshot embedding watermark mismatch for %s/%s", key.SpaceID, key.DomainID)
			}
			state.Embedding = &embeddingSnapshot
		}
		for _, entry := range authoritativeJournalEntries {
			if entry.SpaceID == key.SpaceID && entry.DomainID == key.DomainID && entry.Revision <= watermark {
				state.JournalEntries = append(state.JournalEntries, entry)
			}
		}
		snap.Spaces = append(snap.Spaces, state)
	}
	m.mu.Lock()
	for id := range m.raftAppliedCommands {
		snap.AppliedCommands = append(snap.AppliedCommands, id)
	}
	m.mu.Unlock()
	sort.Slice(snap.Spaces, func(i, j int) bool {
		if snap.Spaces[i].SpaceID == snap.Spaces[j].SpaceID {
			return snap.Spaces[i].DomainID < snap.Spaces[j].DomainID
		}
		return snap.Spaces[i].SpaceID < snap.Spaces[j].SpaceID
	})
	for i := range snap.Spaces {
		sort.Slice(snap.Spaces[i].Nodes, func(a, b int) bool { return snap.Spaces[i].Nodes[a].ID.String() < snap.Spaces[i].Nodes[b].ID.String() })
		sort.Slice(snap.Spaces[i].Edges, func(a, b int) bool { return snap.Spaces[i].Edges[a].ID.String() < snap.Spaces[i].Edges[b].ID.String() })
	}
	sort.Strings(snap.AppliedCommands)
	if err := m.faults.Hit(faultinject.SnapshotChunkPersist); err != nil {
		return nil, err
	}
	sort.Slice(snap.JournalCursors, func(i, j int) bool {
		if snap.JournalCursors[i].SpaceID == snap.JournalCursors[j].SpaceID {
			if snap.JournalCursors[i].DomainID == snap.JournalCursors[j].DomainID {
				return snap.JournalCursors[i].Consumer < snap.JournalCursors[j].Consumer
			}
			return snap.JournalCursors[i].DomainID < snap.JournalCursors[j].DomainID
		}
		return snap.JournalCursors[i].SpaceID < snap.JournalCursors[j].SpaceID
	})
	return json.Marshal(snap)
}

func (m *Module) restoreRaftPartition(ctx context.Context, data []byte, partitionID, partitionCount uint32) error {
	m.usageReconciliationMu.RLock()
	defer m.usageReconciliationMu.RUnlock()
	if partitionCount == 0 {
		return fmt.Errorf("graph raft restore partition_count is required")
	}
	var snap graphRaftSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return err
	}
	if snap.Version != 1 && snap.Version != 2 && snap.Version != 3 && snap.Version != 4 && snap.Version != 5 && snap.Version != 6 && snap.Version != 7 && snap.Version != 8 && snap.Version != graphRaftSnapshotVersion {
		return fmt.Errorf("unsupported graph raft snapshot version %d", snap.Version)
	}
	if snap.PartitionID != partitionID || snap.PartitionCount != partitionCount {
		return fmt.Errorf("graph raft snapshot partition mismatch: snapshot=%d/%d local=%d/%d", snap.PartitionID, snap.PartitionCount, partitionID, partitionCount)
	}
	if err := m.faults.Hit(faultinject.SnapshotChunkVerify); err != nil {
		return err
	}
	if err := validateGraphRaftSnapshot(snap, partitionID, partitionCount); err != nil {
		return err
	}
	existing, err := m.partitionDomainStoreKeys(ctx, partitionID, partitionCount)
	if err != nil {
		return err
	}
	restoreIDs := map[domainStoreKey]struct{}{}
	for _, space := range snap.Spaces {
		key, _ := newDomainStoreKey(space.SpaceID, space.DomainID)
		restoreIDs[key] = struct{}{}
	}
	for _, space := range snap.Spaces {
		if len(space.JournalEntries) == 0 {
			for _, entry := range snap.ChangeJournal {
				if entry.SpaceID == space.SpaceID && entry.DomainID == space.DomainID && entry.Revision <= space.Revision {
					space.JournalEntries = append(space.JournalEntries, entry)
				}
			}
		}
		if err := m.restoreGraphSpace(ctx, space); err != nil {
			return err
		}
	}
	m.mu.Lock()
	for _, key := range existing {
		if _, keep := restoreIDs[key]; keep {
			continue
		}
		if store := m.stores[key]; store != nil {
			_ = store.Close()
			delete(m.stores, key)
		}
		_ = os.RemoveAll(m.domainStorePath(key))
	}
	m.mu.Unlock()
	if err := m.restoreGraphChangeJournal(ctx, partitionID, snap.ChangeJournal); err != nil {
		return err
	}
	m.mu.Lock()
	if m.graphJournalCursors == nil {
		m.graphJournalCursors = map[string]graphChangeJournalCursorRecord{}
	}
	for key, cursor := range m.graphJournalCursors {
		spaceID, parseErr := uuid.Parse(cursor.SpaceID)
		if parseErr != nil {
			continue
		}
		cursorPartition, partitionErr := partitioning.PartitionForSpaceID(domainspace.SpaceID(spaceID), partitionCount)
		if partitionErr == nil && uint32(cursorPartition) == partitionID {
			delete(m.graphJournalCursors, key)
		}
	}
	for _, cursor := range snap.JournalCursors {
		if strings.TrimSpace(cursor.Consumer) == "" || strings.TrimSpace(cursor.SpaceID) == "" || strings.TrimSpace(cursor.DomainID) == "" || cursor.Revision == 0 {
			m.mu.Unlock()
			return fmt.Errorf("invalid graph journal cursor in snapshot")
		}
		spaceID, parseErr := uuid.Parse(cursor.SpaceID)
		if parseErr != nil {
			m.mu.Unlock()
			return fmt.Errorf("invalid graph journal cursor space_id")
		}
		cursorPartition, partitionErr := partitioning.PartitionForSpaceID(domainspace.SpaceID(spaceID), partitionCount)
		if partitionErr != nil || uint32(cursorPartition) != partitionID {
			m.mu.Unlock()
			return fmt.Errorf("graph journal cursor partition mismatch")
		}
		key := cursor.Consumer + "\x00" + cursor.SpaceID + "\x00" + cursor.DomainID
		m.graphJournalCursors[key] = cursor
	}
	if m.raftAppliedCommands == nil {
		m.raftAppliedCommands = map[string]struct{}{}
	}
	for _, id := range snap.AppliedCommands {
		if strings.TrimSpace(id) != "" {
			m.raftAppliedCommands[id] = struct{}{}
		}
	}
	m.mu.Unlock()
	if m.dataDir != "" {
		return m.persistRaftAppliedCommands(ctx)
	}
	return nil
}

func validateGraphRaftSnapshot(snap graphRaftSnapshot, partitionID, partitionCount uint32) error {
	seenSpaces := make(map[domainStoreKey]struct{}, len(snap.Spaces))
	for _, state := range snap.Spaces {
		key, err := newDomainStoreKey(state.SpaceID, state.DomainID)
		if err != nil {
			return err
		}
		if _, exists := seenSpaces[key]; exists {
			return fmt.Errorf("graph snapshot contains duplicate space/domain %s/%s", state.SpaceID, state.DomainID)
		}
		seenSpaces[key] = struct{}{}
		pid, err := graphSpacePartition(state.SpaceID, partitionCount)
		if err != nil {
			return err
		}
		if pid != partitionID {
			return fmt.Errorf("graph space %s belongs to partition %d, not snapshot partition %d", state.SpaceID, pid, partitionID)
		}
		if state.Revision == 0 && (len(state.Nodes) > 0 || len(state.Edges) > 0 || len(state.DomainSchemaVersions) > 0 || state.Embedding != nil) {
			return fmt.Errorf("graph snapshot for space %s has authoritative state at revision 0", state.SpaceID)
		}
		if snap.Version >= 5 {
			if state.VisibleWatermark != state.Revision {
				return fmt.Errorf("graph snapshot for space %s has mismatched visible watermark %d and revision %d", state.SpaceID, state.VisibleWatermark, state.Revision)
			}
			if uint64(len(state.Transactions)) != state.Revision || (snap.Version < 9 && uint64(len(state.JournalEntries)) != state.Revision) {
				return fmt.Errorf("graph snapshot for space %s does not cover every committed revision", state.SpaceID)
			}
			if state.Revision > 0 && (state.TransactionLogBoundary.Segment == "" || state.TransactionLogBoundary.Length == 0) {
				return fmt.Errorf("graph snapshot for space %s is missing its transaction-log boundary", state.SpaceID)
			}
		}
		if snap.Version >= 6 {
			if err := validateVersionSnapshots(state); err != nil {
				return fmt.Errorf("graph snapshot for space %s has invalid MVCC history: %w", state.SpaceID, err)
			}
		}
		if snap.Version >= 8 {
			if err := validateDomainSchemaVersionSnapshots(state); err != nil {
				return fmt.Errorf("graph snapshot for space %s has invalid schema history: %w", state.SpaceID, err)
			}
		}
		if snap.Version >= 9 {
			hasEmbeddingRecords := false
			for _, transaction := range state.Transactions {
				for _, record := range transaction.Commit.Records {
					if record.Family == graphstorage.FamilyEmbeddingSet || record.Family == graphstorage.FamilyEmbeddingBatch || record.Family == graphstorage.FamilyEmbeddingInstance || record.Family == graphstorage.FamilyEmbeddingLocation || record.Family == graphstorage.FamilyEmbeddingVector {
						hasEmbeddingRecords = true
					}
				}
			}
			if hasEmbeddingRecords != (state.Embedding != nil) {
				return fmt.Errorf("graph snapshot for space %s has mismatched embedding transaction and vector families", state.SpaceID)
			}
			if state.Embedding != nil {
				if err := graphstorage.ValidateEmbeddingSnapshot(*state.Embedding, state.Revision); err != nil {
					return fmt.Errorf("graph snapshot for space %s has invalid embedding state: %w", state.SpaceID, err)
				}
			}
		}
		transactions := make(map[uint64]struct{}, len(state.Transactions))
		for _, transaction := range state.Transactions {
			if err := graphstorage.ValidateTransactionSnapshot(transaction); err != nil {
				return fmt.Errorf("graph snapshot for space %s has invalid transaction: %w", state.SpaceID, err)
			}
			revision := transaction.Commit.Revision
			if revision > state.Revision {
				return fmt.Errorf("graph snapshot for space %s has transaction beyond its watermark", state.SpaceID)
			}
			if _, exists := transactions[revision]; exists {
				return fmt.Errorf("graph snapshot for space %s has duplicate transaction revision %d", state.SpaceID, revision)
			}
			transactions[revision] = struct{}{}
		}
		journals := make(map[uint64]struct{}, len(state.JournalEntries))
		for _, entry := range state.JournalEntries {
			if entry.SpaceID != state.SpaceID || entry.DomainID != state.DomainID || entry.Revision == 0 || entry.Revision > state.Revision {
				return fmt.Errorf("graph snapshot for space %s has an invalid journal entry", state.SpaceID)
			}
			if _, exists := journals[entry.Revision]; exists {
				return fmt.Errorf("graph snapshot for space %s has duplicate journal revision %d", state.SpaceID, entry.Revision)
			}
			if _, err := entry.Event(); err != nil {
				return fmt.Errorf("graph snapshot for space %s has corrupt journal entry: %w", state.SpaceID, err)
			}
			journals[entry.Revision] = struct{}{}
		}
		if err := graphstorage.ValidateIdempotencyRecords(state.IdempotencyRecords, state.Revision); err != nil {
			return fmt.Errorf("graph snapshot for space %s has invalid idempotency records: %w", state.SpaceID, err)
		}
	}
	for _, entry := range snap.ChangeJournal {
		spaceID, err := uuid.Parse(entry.SpaceID)
		if err != nil || spaceID == uuid.Nil {
			return fmt.Errorf("graph snapshot has invalid legacy journal space_id")
		}
		pid, err := partitioning.PartitionForSpaceID(domainspace.SpaceID(spaceID), partitionCount)
		if err != nil || uint32(pid) != partitionID {
			return fmt.Errorf("graph snapshot legacy journal partition mismatch")
		}
		if _, err := entry.Event(); err != nil {
			return fmt.Errorf("graph snapshot has corrupt legacy journal entry: %w", err)
		}
	}
	for _, cursor := range snap.JournalCursors {
		if strings.TrimSpace(cursor.Consumer) == "" || strings.TrimSpace(cursor.SpaceID) == "" || strings.TrimSpace(cursor.DomainID) == "" || cursor.Revision == 0 {
			return fmt.Errorf("invalid graph journal cursor in snapshot")
		}
		spaceID, err := uuid.Parse(cursor.SpaceID)
		if err != nil || spaceID == uuid.Nil {
			return fmt.Errorf("invalid graph journal cursor space_id")
		}
		pid, err := partitioning.PartitionForSpaceID(domainspace.SpaceID(spaceID), partitionCount)
		if err != nil || uint32(pid) != partitionID {
			return fmt.Errorf("graph journal cursor partition mismatch")
		}
	}
	return nil
}

func validateVersionSnapshots(state graphRaftSpaceState) error {
	lastNodeRevision := map[graphmodel.NodeID]uint64{}
	liveNodes := map[graphmodel.NodeID]graphmodel.Node{}
	for _, version := range state.NodeVersions {
		if version.Revision == 0 || version.Revision > state.Revision || version.Node.ID == uuid.Nil || version.Revision <= lastNodeRevision[version.Node.ID] {
			return fmt.Errorf("invalid node version boundary")
		}
		lastNodeRevision[version.Node.ID] = version.Revision
		if version.Deleted {
			delete(liveNodes, version.Node.ID)
			continue
		}
		if version.Node.DomainID.String() != state.DomainID {
			return fmt.Errorf("node version domain mismatch")
		}
		liveNodes[version.Node.ID] = version.Node
	}
	if len(liveNodes) != len(state.Nodes) {
		return fmt.Errorf("node history final-state count mismatch")
	}
	for _, node := range state.Nodes {
		if historical, ok := liveNodes[node.ID]; !ok || !reflect.DeepEqual(historical, node) {
			return fmt.Errorf("node history final state mismatch for %s", node.ID)
		}
	}
	lastEdgeRevision := map[graphmodel.EdgeID]uint64{}
	liveEdges := map[graphmodel.EdgeID]graphmodel.Edge{}
	for _, version := range state.EdgeVersions {
		if version.Revision == 0 || version.Revision > state.Revision || version.Edge.ID == uuid.Nil || version.Revision <= lastEdgeRevision[version.Edge.ID] {
			return fmt.Errorf("invalid edge version boundary")
		}
		lastEdgeRevision[version.Edge.ID] = version.Revision
		if version.Deleted {
			delete(liveEdges, version.Edge.ID)
			continue
		}
		if version.Edge.DomainID.String() != state.DomainID {
			return fmt.Errorf("edge version domain mismatch")
		}
		liveEdges[version.Edge.ID] = version.Edge
	}
	if len(liveEdges) != len(state.Edges) {
		return fmt.Errorf("edge history final-state count mismatch")
	}
	for _, edge := range state.Edges {
		if historical, ok := liveEdges[edge.ID]; !ok || !reflect.DeepEqual(historical, edge) {
			return fmt.Errorf("edge history final state mismatch for %s", edge.ID)
		}
	}
	return nil
}

func validateDomainSchemaVersionSnapshots(state graphRaftSpaceState) error {
	lastRevision := uint64(0)
	for _, version := range state.DomainSchemaVersions {
		if version.Revision == 0 || version.Revision > state.Revision || version.Revision <= lastRevision {
			return fmt.Errorf("invalid domain schema version boundary")
		}
		if version.Schema.DomainID.String() != state.DomainID {
			return fmt.Errorf("domain schema version domain mismatch")
		}
		lastRevision = version.Revision
	}
	return nil
}

func (m *Module) restoreGraphSpace(ctx context.Context, state graphRaftSpaceState) error {
	key, err := newDomainStoreKey(state.SpaceID, state.DomainID)
	if err != nil {
		return err
	}
	storePath := m.domainStorePath(key)
	restorePath := storePath + ".snapshot-restore-" + uuid.NewString()
	if err := os.RemoveAll(restorePath); err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(restorePath) }()
	var vectorSource *embeddingstorage.Store
	vectorSourcePath := ""
	if state.Embedding != nil {
		vectorSourcePath = storePath + ".snapshot-vector-install-" + state.Embedding.Vectors.MappingTable.SHA256
		if err := embeddingstorage.InstallSnapshotWithOptions(ctx, vectorSourcePath, state.Embedding.Vectors, embeddingstorage.SnapshotInstallOptions{BytesPerSecond: embeddingstorage.DefaultSnapshotInstallBytesPerSecond}); err != nil {
			return fmt.Errorf("install graph snapshot vector family: %w", err)
		}
		vectorSource, err = embeddingstorage.Open(embeddingstorage.Config{Directory: vectorSourcePath})
		if err != nil {
			return err
		}
		defer vectorSource.Close()
	}
	store, err := graphstorage.OpenWithOptions(ctx, restorePath, graphstorage.Options{Encryption: m.encryption, Faults: m.faults})
	if err != nil {
		return err
	}
	closeWith := func(err error) error {
		_ = store.Close()
		return err
	}
	if state.VisibleWatermark != 0 && state.VisibleWatermark != state.Revision {
		return closeWith(fmt.Errorf("graph snapshot for space %s has mismatched visible watermark %d and revision %d", state.SpaceID, state.VisibleWatermark, state.Revision))
	}
	if state.RetentionWatermark > state.Revision {
		return closeWith(fmt.Errorf("graph snapshot for space %s has retention watermark %d beyond revision %d", state.SpaceID, state.RetentionWatermark, state.Revision))
	}
	if state.Revision == 0 && (len(state.Nodes) > 0 || len(state.Edges) > 0 || len(state.DomainSchemaVersions) > 0) {
		return closeWith(fmt.Errorf("graph snapshot for space %s has authoritative state at revision 0", state.SpaceID))
	}
	transactions := map[uint64]graphstorage.TransactionSnapshot{}
	for _, transaction := range state.Transactions {
		if transaction.Commit.Revision == 0 || transaction.Commit.Revision > state.Revision || transaction.ChangeBatch.Revision != transaction.Commit.Revision {
			return closeWith(fmt.Errorf("graph snapshot for space %s has an invalid transaction boundary", state.SpaceID))
		}
		if _, exists := transactions[transaction.Commit.Revision]; exists {
			return closeWith(fmt.Errorf("graph snapshot for space %s has duplicate transaction revision %d", state.SpaceID, transaction.Commit.Revision))
		}
		transactions[transaction.Commit.Revision] = transaction
	}
	journalEntries := map[uint64]graphjournal.Entry{}
	for _, entry := range state.JournalEntries {
		if entry.SpaceID != state.SpaceID || entry.DomainID != state.DomainID || entry.Revision == 0 || entry.Revision > state.Revision {
			return closeWith(fmt.Errorf("graph snapshot for space %s has an invalid journal entry", state.SpaceID))
		}
		journalEntries[entry.Revision] = entry
	}
	nodeVersions := make(map[uint64][]graphstorage.NodeVersionSnapshot)
	for _, version := range state.NodeVersions {
		nodeVersions[version.Revision] = append(nodeVersions[version.Revision], version)
	}
	edgeVersions := make(map[uint64][]graphstorage.EdgeVersionSnapshot)
	for _, version := range state.EdgeVersions {
		edgeVersions[version.Revision] = append(edgeVersions[version.Revision], version)
	}
	domainSchemaVersions := make(map[uint64][]graphstorage.DomainSchemaVersionSnapshot)
	for _, version := range state.DomainSchemaVersions {
		domainSchemaVersions[version.Revision] = append(domainSchemaVersions[version.Revision], version)
	}
	embeddingSetVersions := make(map[uint64][]graphstorage.EmbeddingSetVersionSnapshot)
	embeddingDescriptors := make(map[embeddingmodel.SetID]embeddingstorage.TypeDescriptor)
	embeddingBatches := make(map[uint64]graphstorage.EmbeddingBatchSnapshot)
	embeddingInstances := make(map[embeddingmodel.BatchID][]graphstorage.EmbeddingInstanceSnapshot)
	if state.Embedding != nil {
		for _, version := range state.Embedding.Sets {
			embeddingSetVersions[version.Revision] = append(embeddingSetVersions[version.Revision], version)
			embeddingDescriptors[version.Set.ID] = version.Descriptor
		}
		for _, batch := range state.Embedding.Batches {
			embeddingBatches[batch.Progress.Batch.CommittedRevision] = batch
		}
		for _, instance := range state.Embedding.Instances {
			embeddingInstances[instance.BatchID] = append(embeddingInstances[instance.BatchID], instance)
		}
	}
	restoredEmbeddingSets := make(map[embeddingmodel.SetID]bool)
	spaceID, _ := uuid.Parse(state.SpaceID)
	domainID, _ := uuid.Parse(state.DomainID)
	for revision := uint64(1); revision <= state.Revision; revision++ {
		tx, err := store.Begin(ctx)
		if err != nil {
			return closeWith(err)
		}
		commandID := fmt.Sprintf("snapshot-bootstrap:%s:%s:%d", state.SpaceID, state.DomainID, revision)
		transactionID := uuid.NewSHA1(uuid.NameSpaceURL, []byte("mycel:"+commandID))
		changeBatch := graphstorage.ChangeBatchInput{Kind: graphstorage.ChangeBatchKindGraph}
		if transaction, ok := transactions[revision]; ok {
			commandID = transaction.Commit.CommandID
			transactionID, err = uuid.Parse(transaction.Commit.TransactionID)
			if err != nil || transactionID == uuid.Nil || strings.TrimSpace(commandID) == "" {
				_ = tx.Rollback()
				return closeWith(fmt.Errorf("graph snapshot for space %s has invalid transaction identity", state.SpaceID))
			}
			changeBatch.Kind = transaction.ChangeBatch.Kind
			changeBatch.Payload = append([]byte(nil), transaction.ChangeBatch.Payload...)
		} else if entry, ok := journalEntries[revision]; ok {
			event, err := entry.Event()
			if err != nil {
				_ = tx.Rollback()
				return closeWith(err)
			}
			changeBatch.Payload, err = json.Marshal(event)
			if err != nil {
				_ = tx.Rollback()
				return closeWith(err)
			}
		} else {
			event := graphchange.CommittedEvent{ID: uuid.NewSHA1(transactionID, []byte("change")), TxnID: transactionID, TransactionID: transactionID, SpaceID: domainspace.SpaceID(spaceID), DomainID: graphmodel.DomainID(domainID), DomainIDs: []graphmodel.DomainID{graphmodel.DomainID(domainID)}, GraphRevision: revision, Revision: revision}
			changeBatch.Payload, err = json.Marshal(event)
			if err != nil {
				_ = tx.Rollback()
				return closeWith(err)
			}
		}
		if err := tx.SetIdentity(commandID, transactionID); err != nil {
			_ = tx.Rollback()
			return closeWith(err)
		}
		if err := tx.SetChangeBatch(changeBatch); err != nil {
			_ = tx.Rollback()
			return closeWith(err)
		}
		if len(state.NodeVersions) > 0 || len(state.EdgeVersions) > 0 {
			for _, version := range nodeVersions[revision] {
				var mutationErr error
				if version.Deleted {
					mutationErr = tx.DeleteNode(version.Node.ID)
				} else {
					mutationErr = tx.PutNode(version.Node)
				}
				if mutationErr != nil {
					_ = tx.Rollback()
					return closeWith(mutationErr)
				}
			}
			for _, version := range edgeVersions[revision] {
				var mutationErr error
				if version.Deleted {
					mutationErr = tx.DeleteEdge(version.Edge.ID)
				} else {
					mutationErr = tx.PutEdge(version.Edge)
				}
				if mutationErr != nil {
					_ = tx.Rollback()
					return closeWith(mutationErr)
				}
			}
		} else if revision == state.Revision {
			for _, node := range state.Nodes {
				if err := tx.PutNode(node); err != nil {
					_ = tx.Rollback()
					return closeWith(err)
				}
			}
			for _, edge := range state.Edges {
				if err := tx.PutEdge(edge); err != nil {
					_ = tx.Rollback()
					return closeWith(err)
				}
			}
		}
		for _, version := range domainSchemaVersions[revision] {
			var mutationErr error
			if version.Deleted {
				mutationErr = tx.DeleteDomainSchema(version.Schema.DomainID)
			} else {
				mutationErr = tx.PutDomainSchema(version.Schema)
			}
			if mutationErr != nil {
				_ = tx.Rollback()
				return closeWith(mutationErr)
			}
		}
		batchSnapshot, hasEmbeddingBatch := embeddingBatches[revision]
		atomicEmbeddingReplacement := hasEmbeddingBatch && !restoredEmbeddingSets[batchSnapshot.Progress.Batch.SetID]
		for _, version := range embeddingSetVersions[revision] {
			if hasEmbeddingBatch && !atomicEmbeddingReplacement && version.Set.ID == batchSnapshot.Progress.Batch.SetID {
				continue
			}
			if err := tx.PutEmbeddingSet(graphstorage.EmbeddingSetMutation{Set: version.Set, Descriptor: version.Descriptor}); err != nil {
				_ = tx.Rollback()
				return closeWith(err)
			}
		}
		if hasEmbeddingBatch {
			if vectorSource == nil {
				_ = tx.Rollback()
				return closeWith(fmt.Errorf("graph snapshot embedding batch is missing its vector family"))
			}
			batch := batchSnapshot.Progress.Batch
			descriptor, ok := embeddingDescriptors[batch.SetID]
			if !ok {
				_ = tx.Rollback()
				return closeWith(fmt.Errorf("graph snapshot embedding batch is missing its type descriptor"))
			}
			items := embeddingInstances[batch.ID]
			instances := make([]embeddingmodel.Instance, 0, len(items))
			for _, item := range items {
				vector, err := vectorSource.Read(item.Location)
				if err != nil {
					_ = tx.Rollback()
					return closeWith(err)
				}
				instance := item.Instance
				instance.VectorFloat32LE = vector
				instances = append(instances, instance)
			}
			if err := tx.PutEmbeddingBatch(graphstorage.EmbeddingBatchMutation{Batch: batch, Descriptor: descriptor, Instances: instances}); err != nil {
				_ = tx.Rollback()
				return closeWith(err)
			}
		}
		if err := tx.Commit(); err != nil {
			return closeWith(err)
		}
		for _, version := range embeddingSetVersions[revision] {
			restoredEmbeddingSets[version.Set.ID] = true
		}
		if hasEmbeddingBatch {
			restoredEmbeddingSets[batchSnapshot.Progress.Batch.SetID] = true
		}
	}
	if store.Revision() != state.Revision {
		return closeWith(fmt.Errorf("graph snapshot for space %s restored revision %d, want %d", state.SpaceID, store.Revision(), state.Revision))
	}
	if state.Embedding != nil {
		if err := store.ValidateEmbeddingRestore(ctx, *state.Embedding); err != nil {
			return closeWith(err)
		}
	}
	if err := store.RestoreIdempotencyRecords(ctx, state.IdempotencyRecords); err != nil {
		return closeWith(err)
	}
	if err := store.PruneHistoryBefore(ctx, state.RetentionWatermark); err != nil {
		return closeWith(err)
	}
	if err := store.Close(); err != nil {
		return err
	}

	backupPath := storePath + ".snapshot-backup-" + uuid.NewString()
	m.mu.Lock()
	if current := m.stores[key]; current != nil {
		_ = current.Close()
		delete(m.stores, key)
	}
	delete(m.dependencies, key)
	hadExisting := false
	if _, err := os.Stat(storePath); err == nil {
		hadExisting = true
		if err := os.Rename(storePath, backupPath); err != nil {
			if reopened, openErr := graphstorage.OpenWithOptions(context.Background(), storePath, graphstorage.Options{Encryption: m.encryption, Faults: m.faults}); openErr == nil {
				m.stores[key] = reopened
			}
			m.mu.Unlock()
			return err
		}
	} else if !os.IsNotExist(err) {
		m.mu.Unlock()
		return err
	}
	if err := os.Rename(restorePath, storePath); err != nil {
		if hadExisting {
			_ = os.Rename(backupPath, storePath)
		}
		if reopened, openErr := graphstorage.OpenWithOptions(context.Background(), storePath, graphstorage.Options{Encryption: m.encryption, Faults: m.faults}); openErr == nil {
			m.stores[key] = reopened
		}
		m.mu.Unlock()
		return err
	}
	restored, err := graphstorage.OpenWithOptions(ctx, storePath, graphstorage.Options{Encryption: m.encryption, Faults: m.faults})
	if err != nil {
		_ = os.RemoveAll(storePath)
		if hadExisting {
			_ = os.Rename(backupPath, storePath)
			if reopened, openErr := graphstorage.OpenWithOptions(context.Background(), storePath, graphstorage.Options{Encryption: m.encryption, Faults: m.faults}); openErr == nil {
				m.stores[key] = reopened
			}
		}
		m.mu.Unlock()
		return err
	}
	m.stores[key] = restored
	m.mu.Unlock()
	if hadExisting {
		_ = os.RemoveAll(backupPath)
	}
	if vectorSourcePath != "" {
		_ = vectorSource.Close()
		if paths, _ := filepath.Glob(storePath + ".snapshot-vector-install-*"); len(paths) > 0 {
			for _, path := range paths {
				_ = os.RemoveAll(path)
			}
		}
	}
	return nil
}

func (m *Module) partitionDomainStoreKeys(ctx context.Context, partitionID, partitionCount uint32) ([]domainStoreKey, error) {
	seen := map[domainStoreKey]struct{}{}
	m.mu.Lock()
	for key := range m.stores {
		seen[key] = struct{}{}
	}
	m.mu.Unlock()
	if m.dataDir != "" {
		spaceEntries, err := os.ReadDir(m.dataDir)
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		for _, spaceEntry := range spaceEntries {
			if !spaceEntry.IsDir() {
				continue
			}
			domainsDir := filepath.Join(m.dataDir, spaceEntry.Name(), "domains")
			domainEntries, err := os.ReadDir(domainsDir)
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				return nil, err
			}
			for _, domainEntry := range domainEntries {
				if !domainEntry.IsDir() {
					continue
				}
				key, err := newDomainStoreKey(spaceEntry.Name(), domainEntry.Name())
				if err != nil {
					continue
				}
				if _, err := os.Stat(filepath.Join(m.domainStorePath(key), "manifest.mycel")); err == nil {
					seen[key] = struct{}{}
				} else if !os.IsNotExist(err) {
					return nil, err
				}
			}
		}
	}
	out := make([]domainStoreKey, 0, len(seen))
	for key := range seen {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if partitionCount == 0 {
			out = append(out, key)
			continue
		}
		pid, err := graphSpacePartition(key.SpaceID, partitionCount)
		if err != nil {
			continue
		}
		if pid == partitionID {
			out = append(out, key)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].SpaceID == out[j].SpaceID {
			return out[i].DomainID < out[j].DomainID
		}
		return out[i].SpaceID < out[j].SpaceID
	})
	return out, nil
}

func graphSpacePartition(spaceID string, partitionCount uint32) (uint32, error) {
	parsed, err := uuid.Parse(strings.TrimSpace(spaceID))
	if err != nil || parsed == uuid.Nil {
		return 0, fmt.Errorf("space_id must be a UUID")
	}
	pid, err := partitioning.PartitionForSpaceID(domainspace.SpaceID(parsed), partitionCount)
	if err != nil {
		return 0, err
	}
	return pid.Uint32(), nil
}
