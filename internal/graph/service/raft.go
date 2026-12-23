package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/clustering/partitioning"
	derived "github.com/myceldb/mycel/internal/derived/model"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	domaingraph "github.com/myceldb/mycel/internal/graph/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	domainspace "github.com/myceldb/mycel/internal/space/model"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type RaftStateMachine struct {
	Module         *Module
	PartitionID    uint32
	PartitionCount uint32
}

func (s RaftStateMachine) RaftStateMachineName() string { return "graph" }

func (s RaftStateMachine) SupportsRaftCommandRecord(scope consensus.CommandScope, recordType wal.RecordType) bool {
	return scope == consensus.CommandScopeSpacePartition && (recordType == recordTypeGraphCommit || recordType == recordTypeGraphJournalCursor)
}

func (s RaftStateMachine) ApplyCommand(ctx context.Context, apply consensus.ApplyContext, cmd consensus.RaftCommand) error {
	if s.Module == nil {
		return nil
	}
	// State-machine application runs against each replica's committed local
	// state. It must not perform client-style leader forwarding while applying a
	// command, or a follower with no backend transport would fail the whole raft
	// apply despite having the replicated schema locally.
	ctx = withLocalRaftApply(ctx)
	err := s.Module.applyGraphRaftCommand(ctx, apply, cmd, s.PartitionCount)
	if err == nil || consensus.IsFatalApplyError(err) {
		return err
	}
	if isGraphCommandRejection(err) {
		return consensus.NewCommandRejection(err)
	}
	return consensus.NewFatalApplyError(err)
}

func isGraphCommandRejection(err error) bool {
	if err == nil {
		return false
	}
	code := status.Code(err)
	return errors.Is(err, ErrConflict) ||
		errors.Is(err, ErrRevisionFenceConflict) ||
		errors.Is(err, ErrIdempotencyConflict) ||
		errors.Is(err, ErrIdempotencyCapacity) ||
		errors.Is(err, ErrEmbeddingConflict) ||
		code == codes.FailedPrecondition || code == codes.Aborted || code == codes.ResourceExhausted || code == codes.InvalidArgument
}

func (m *Module) graphChangeEventFromRaftRecord(ctx context.Context, record graphCommitRecord, commandID string) (graphchange.CommittedEvent, []graphchange.Change, error) {
	if err := normalizeGraphCommitRecordDomain(&record); err != nil {
		return graphchange.CommittedEvent{}, nil, err
	}
	store, err := m.store(ctx, record.SpaceID, record.DomainID)
	if err != nil {
		return graphchange.CommittedEvent{}, nil, err
	}
	if record.Idempotency != nil && record.Idempotency.Metadata.Event != nil {
		event := *record.Idempotency.Metadata.Event
		if err := normalizeGraphEventCommandIdentity(&event, record, commandID); err != nil {
			return graphchange.CommittedEvent{}, nil, err
		}
		event.Normalize()
		return event, append([]graphchange.Change(nil), event.Changes...), nil
	}
	snapshot := &overlay{putNodes: map[domaingraph.NodeID]domaingraph.Node{}, deleteNodes: map[domaingraph.NodeID]struct{}{}, putEdges: map[domaingraph.EdgeID]domaingraph.Edge{}, deleteEdges: map[domaingraph.EdgeID]struct{}{}, opCount: record.OperationCount}
	for _, node := range record.PutNodes {
		snapshot.putNodes[node.ID] = node
	}
	for _, id := range record.DeleteNodeIDs {
		snapshot.deleteNodes[id] = struct{}{}
	}
	for _, edge := range record.PutEdges {
		snapshot.putEdges[edge.ID] = edge
	}
	for _, id := range record.DeleteEdgeIDs {
		snapshot.deleteEdges[id] = struct{}{}
	}
	domainID := record.DomainID
	if strings.TrimSpace(domainID) == "" {
		domainID = firstRecordDomainID(record)
	}
	tx := sessionmodel.GraphTransaction{ID: commandID, SpaceID: record.SpaceID, DomainID: domainID, Origin: record.Origin}
	event, err := m.graphChangeEvent(ctx, tx, store, snapshot)
	if err != nil {
		return graphchange.CommittedEvent{}, nil, err
	}
	if strings.TrimSpace(commandID) != "" {
		event.ID = uuid.NewSHA1(uuid.NameSpaceURL, []byte("mycel:graph-change:"+commandID))
	}
	if err := normalizeGraphEventCommandIdentity(&event, record, commandID); err != nil {
		return graphchange.CommittedEvent{}, nil, err
	}
	changes, err := m.overlayChanges(ctx, store, snapshot)
	if err != nil {
		return graphchange.CommittedEvent{}, nil, err
	}
	return event, changes, nil
}

func normalizeGraphEventCommandIdentity(event *graphchange.CommittedEvent, record graphCommitRecord, commandID string) error {
	if event == nil {
		return fmt.Errorf("graph change event is required")
	}
	transactionID, err := graphStorageTransactionID(record.TransactionID, commandID)
	if err != nil {
		return err
	}
	event.TxnID = transactionID
	event.TransactionID = transactionID
	if !record.CommittedAt.IsZero() {
		event.CommittedAt = record.CommittedAt.UTC()
	}
	return nil
}

func normalizeGraphCommitRecordDomain(record *graphCommitRecord) error {
	if record == nil {
		return fmt.Errorf("graph commit record is required")
	}
	if strings.TrimSpace(record.DomainID) == "" {
		record.DomainID = firstRecordDomainID(*record)
	}
	if _, err := newDomainStoreKey(record.SpaceID, record.DomainID); err != nil {
		return err
	}
	putNodeIDs := make(map[domaingraph.NodeID]bool, len(record.PutNodes))
	for _, node := range record.PutNodes {
		if node.DomainID.String() != record.DomainID {
			return fmt.Errorf("%w: node domain_id %s does not match transaction domain_id %s", ErrInvalidInput, node.DomainID, record.DomainID)
		}
		putNodeIDs[node.ID] = true
	}
	seenPatchNodes := map[domaingraph.NodeID]bool{}
	for _, patchRecord := range record.NodePatches {
		if !putNodeIDs[patchRecord.NodeID] || seenPatchNodes[patchRecord.NodeID] || len(patchRecord.Patches) == 0 {
			return fmt.Errorf("%w: invalid node patch record", ErrInvalidInput)
		}
		seenPatchNodes[patchRecord.NodeID] = true
		for _, patch := range patchRecord.Patches {
			if err := patch.Ref.Validate(); err != nil || patch.Ref.EntityKind != derived.EntityKindNode || patch.Ref.EntityID != patchRecord.NodeID.String() {
				return fmt.Errorf("%w: invalid node patch data reference", ErrInvalidInput)
			}
		}
	}
	for _, edge := range record.PutEdges {
		if edge.DomainID.String() != record.DomainID {
			return fmt.Errorf("%w: edge domain_id %s does not match transaction domain_id %s", ErrInvalidInput, edge.DomainID, record.DomainID)
		}
	}
	if record.DomainSchema != nil {
		if record.DeleteDomainSchema || record.DomainSchema.DomainID.String() != record.DomainID {
			return fmt.Errorf("%w: domain schema identity does not match transaction domain_id", ErrInvalidInput)
		}
	}
	if record.DeleteDomainSchema && strings.TrimSpace(record.DomainID) == "" {
		return fmt.Errorf("%w: deleted domain schema requires transaction domain_id", ErrInvalidInput)
	}
	return validateEmbeddingCommitRecordShape(*record)
}

func firstRecordDomainID(record graphCommitRecord) string {
	for _, node := range record.PutNodes {
		if node.DomainID != uuid.Nil {
			return node.DomainID.String()
		}
	}
	for _, edge := range record.PutEdges {
		if edge.DomainID != uuid.Nil {
			return edge.DomainID.String()
		}
	}
	if record.DomainSchema != nil && record.DomainSchema.DomainID != uuid.Nil {
		return record.DomainSchema.DomainID.String()
	}
	if record.EmbeddingSet != nil {
		return strings.TrimSpace(record.EmbeddingSet.DomainID)
	}
	if len(record.EmbeddingSets) != 0 {
		return strings.TrimSpace(record.EmbeddingSets[0].Set.DomainID)
	}
	return ""
}

func graphRaftCommandID(ctx context.Context, txID string) string {
	if key := graphIdempotencyKeyFromContext(ctx); key != "" {
		return "graph-commit-idempotency-" + key
	}
	return "graph-commit-" + txID
}

func graphRaftCommandIDForRecord(ctx context.Context, txID string, record graphCommitRecord) string {
	if record.Idempotency == nil {
		return graphRaftCommandID(ctx, txID)
	}
	sum := sha256.Sum256([]byte(record.Idempotency.Scope + "\x00" + record.Idempotency.Key + "\x00" + record.Idempotency.Digest + "\x00" + record.Idempotency.Metadata.CommitID))
	return "graph-commit-idempotency-v1-" + hex.EncodeToString(sum[:])
}

func graphIdempotencyKeyFromContext(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	for _, key := range []string{"idempotency-key", "x-idempotency-key"} {
		values := md.Get(key)
		if len(values) > 0 {
			return strings.TrimSpace(values[0])
		}
	}
	return ""
}

func (m *Module) EnableExperimentalRaft(groups *consensus.MultiGroup, partitionCount uint32) {
	m.raftGroups = groups
	m.raftPartitionCount = partitionCount
	m.mu.Lock()
	if m.raftAppliedCommands == nil {
		m.raftAppliedCommands = map[string]struct{}{}
	}
	m.mu.Unlock()
}

func (m *Module) EnableProjectionLifecycle(groups *consensus.MultiGroup, localNode consensus.NodeID, partitionCount uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.raftGroups = groups
	m.raftLocalNode = localNode
	m.raftPartitionCount = partitionCount
}

// AcknowledgeGraphChangeJournal advances a durable derived-consumer cursor in
// the source graph partition. It is intentionally separate from materializer
// metadata so journal compaction can fence every consumer at the source.
func (m *Module) AcknowledgeGraphChangeJournal(ctx context.Context, consumer string, scope graphchange.Scope, revision uint64) error {
	consumer = strings.TrimSpace(consumer)
	scope.SpaceID = strings.TrimSpace(scope.SpaceID)
	scope.DomainID = strings.TrimSpace(scope.DomainID)
	if consumer == "" || scope.SpaceID == "" || scope.DomainID == "" || revision == 0 {
		return fmt.Errorf("graph journal cursor requires consumer, scope, and revision")
	}
	spaceID, err := uuid.Parse(scope.SpaceID)
	if err != nil || spaceID == uuid.Nil {
		return fmt.Errorf("graph journal cursor space_id is invalid")
	}
	partitionID, err := partitioning.PartitionForSpaceID(domainspace.SpaceID(spaceID), m.raftPartitionCount)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(graphChangeJournalCursorRecord{Consumer: consumer, SpaceID: scope.SpaceID, DomainID: scope.DomainID, Revision: revision})
	if err != nil {
		return err
	}
	commandID := graphJournalCursorCommandID(consumer, scope, revision)
	cmd, err := consensus.NewSpaceCommand(domainspace.SpaceID(spaceID), m.raftPartitionCount, recordTypeGraphJournalCursor, payload, commandID)
	if err != nil {
		return err
	}
	cmd.PartitionID = uint32(partitionID)
	_, err = m.proposeGraphRaftCommand(ctx, cmd)
	return err
}

func graphJournalCursorCommandID(consumer string, scope graphchange.Scope, revision uint64) string {
	sum := sha256.Sum256([]byte(consumer + "\x00" + scope.SpaceID + "\x00" + scope.DomainID + fmt.Sprintf("\x00%d", revision)))
	return "graph-journal-cursor-v1-" + hex.EncodeToString(sum[:])
}

func (m *Module) proposeGraphRaftCommand(ctx context.Context, cmd consensus.RaftCommand) (consensus.ProposalResult, error) {
	if m.raftGroups == nil {
		return consensus.ProposalResult{}, fmt.Errorf("raft groups are not configured")
	}
	group, ok := m.raftGroups.Group(consensus.PartitionGroupID(cmd.PartitionID))
	if !ok || group == nil {
		return consensus.ProposalResult{}, raftGraphUnavailable("raft partition group %d is not available", cmd.PartitionID)
	}
	leader := group.Leader()
	if leader == 0 {
		return consensus.ProposalResult{}, raftGraphUnavailable("raft partition group %d has no leader", cmd.PartitionID)
	}
	local := m.raftLocalNode
	if local == 0 && m.raftGroups != nil {
		local = m.raftGroups.NodeID()
	}
	if local == 0 {
		return consensus.ProposalResult{}, raftGraphUnavailable("raft graph local node id is not configured")
	}
	result, err := group.Propose(ctx, cmd)
	if err != nil {
		return consensus.ProposalResult{}, mapGraphRaftProposalError(cmd.PartitionID, err)
	}
	return result, nil
}

func mapGraphRaftProposalError(partitionID uint32, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, ErrConflict) || errors.Is(err, ErrRevisionFenceConflict) || errors.Is(err, ErrIdempotencyConflict) || errors.Is(err, ErrIdempotencyCapacity) || errors.Is(err, ErrEmbeddingConflict) {
		return err
	}
	// Group.Propose returns deterministic state-machine status errors unchanged.
	// Preserve their category so callers do not retry committed Raft no-ops as
	// infrastructure failures. Unknown proposal failures remain unavailable.
	if status.Code(err) != codes.Unknown {
		return err
	}
	return raftGraphUnavailable("raft graph proposal for partition %d failed: %v", partitionID, err)
}

func (m *Module) buildGraphCommitRaftCommand(record graphCommitRecord, partitionCount uint32, commandID string) (consensus.RaftCommand, error) {
	commandID = strings.TrimSpace(commandID)
	if commandID == "" {
		return consensus.RaftCommand{}, fmt.Errorf("command_id is required")
	}
	spaceID, err := uuid.Parse(strings.TrimSpace(record.SpaceID))
	if err != nil || spaceID == uuid.Nil {
		return consensus.RaftCommand{}, fmt.Errorf("space_id must be a UUID")
	}
	record.Version = 2
	record.CommandID = commandID
	if err := validateEmbeddingHardLimits(record); err != nil {
		return consensus.RaftCommand{}, err
	}
	transactionID, err := graphStorageTransactionID(record.TransactionID, commandID)
	if err != nil {
		return consensus.RaftCommand{}, err
	}
	record.TransactionID = transactionID.String()
	if record.CommittedAt.IsZero() {
		record.CommittedAt = time.Now().UTC()
	}
	payload, err := json.Marshal(record)
	if err != nil {
		return consensus.RaftCommand{}, err
	}
	if recordHasEmbeddingMutation(record) && len(payload) > HardEmbeddingCommandBytes {
		return consensus.RaftCommand{}, embeddingResourceExhausted(EmbeddingReasonCommandBytes, HardEmbeddingCommandBytes, int64(len(payload)))
	}
	return consensus.NewVersionedSpaceCommand(domainspace.SpaceID(spaceID), partitionCount, recordTypeGraphCommit, 2, payload, commandID)
}

func (m *Module) applyGraphJournalCursorCommand(ctx context.Context, cmd consensus.RaftCommand) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	if _, ok := m.raftAppliedCommands[cmd.CommandID]; ok {
		m.mu.Unlock()
		return nil
	}
	m.mu.Unlock()
	var record graphChangeJournalCursorRecord
	if err := json.Unmarshal(cmd.Payload, &record); err != nil {
		return err
	}
	if strings.TrimSpace(record.SpaceID) != strings.TrimSpace(cmd.SpaceID) || strings.TrimSpace(record.Consumer) == "" || strings.TrimSpace(record.DomainID) == "" || record.Revision == 0 {
		return fmt.Errorf("invalid graph journal cursor record")
	}
	key := record.Consumer + "\x00" + record.SpaceID + "\x00" + record.DomainID
	m.mu.Lock()
	if m.graphJournalCursors == nil {
		m.graphJournalCursors = map[string]graphChangeJournalCursorRecord{}
	}
	current := m.graphJournalCursors[key]
	if record.Revision > current.Revision {
		m.graphJournalCursors[key] = record
	}
	m.mu.Unlock()
	journal, err := m.graphChangeJournal(ctx, cmd.PartitionID)
	if err != nil {
		return err
	}
	if err := m.compactGraphChangeJournalIfEligible(ctx, cmd.PartitionID, journal); err != nil {
		return err
	}
	return m.rememberRaftAppliedCommand(context.WithoutCancel(ctx), cmd.CommandID)
}

func (m *Module) applyGraphRaftCommand(ctx context.Context, apply consensus.ApplyContext, cmd consensus.RaftCommand, partitionCount uint32) error {
	if err := cmd.Validate(partitionCount); err != nil {
		return err
	}
	if cmd.RecordType == recordTypeGraphJournalCursor {
		if cmd.SchemaVersion != 1 {
			return fmt.Errorf("unsupported graph journal cursor schema version %d", cmd.SchemaVersion)
		}
		return m.applyGraphJournalCursorCommand(ctx, cmd)
	}
	if cmd.RecordType != recordTypeGraphCommit {
		return fmt.Errorf("unsupported graph raft record type %s", cmd.RecordType)
	}
	if cmd.SchemaVersion != 1 && cmd.SchemaVersion != 2 {
		return fmt.Errorf("unsupported graph commit schema version %d", cmd.SchemaVersion)
	}
	m.mu.Lock()
	if _, ok := m.raftAppliedCommands[cmd.CommandID]; ok {
		m.mu.Unlock()
		return nil
	}
	m.mu.Unlock()
	var record graphCommitRecord
	if err := json.Unmarshal(cmd.Payload, &record); err != nil {
		return err
	}
	if strings.TrimSpace(record.SpaceID) != strings.TrimSpace(cmd.SpaceID) {
		return fmt.Errorf("graph raft command space_id mismatch: command=%s payload=%s", cmd.SpaceID, record.SpaceID)
	}
	if err := validateEmbeddingHardLimits(record); err != nil {
		return err
	}
	if err := m.validateBlobReferences(ctx, record.SpaceID, record.PutNodes); err != nil {
		return err
	}
	if err := m.validateAutomationOutputFences(ctx, record); err != nil {
		if apply.Replay && isReplayConvergentAutomationFenceRejection(err) {
			return m.rememberRaftAppliedCommand(context.WithoutCancel(ctx), cmd.CommandID)
		}
		return err
	}
	if record.IdempotencyRetention != nil || record.IdempotencyAcknowledgment != nil {
		_, _, _, err := m.applyGraphCommitRecordCommand(ctx, record, cmd.CommandID)
		if err != nil && !(record.IdempotencyAcknowledgment != nil && errors.Is(err, ErrNotFound)) {
			return err
		}
		return m.rememberRaftAppliedCommand(context.WithoutCancel(ctx), cmd.CommandID)
	}
	var event graphchange.CommittedEvent
	if !recordHasEmbeddingMutation(record) {
		var changes []graphchange.Change
		var err error
		event, changes, err = m.graphChangeEventFromRaftRecord(ctx, record, cmd.CommandID)
		if err != nil {
			return err
		}
		event.Changes = changes
	}
	revision, appliedRecord, info, err := m.applyGraphCommitRecordCommand(ctx, record, cmd.CommandID)
	if err != nil {
		if record.Idempotency != nil && (errors.Is(err, ErrIdempotencyConflict) || errors.Is(err, ErrIdempotencyCapacity)) {
			// Expected idempotency rejections are committed Raft no-ops. Persist
			// the marker so replay cannot turn one into a later mutation.
			return m.rememberRaftAppliedCommand(context.WithoutCancel(ctx), cmd.CommandID)
		}
		if errors.Is(err, ErrRevisionFenceConflict) {
			// A live revision-fence rejection is retryable after the caller
			// refreshes its expected revision. Do not mark the command as
			// applied: no local transaction result was committed, and marking it
			// would make a deterministic retry appear successful while the
			// post-apply receipt lookup still fails.
			return err
		}
		if errors.Is(err, ErrConflict) {
			alreadyApplied, verifyErr := m.graphCommitRecordEffectsPresent(ctx, record)
			if verifyErr != nil {
				return verifyErr
			}
			if alreadyApplied {
				return m.rememberRaftAppliedCommand(context.WithoutCancel(ctx), cmd.CommandID)
			}
			if apply.Replay {
				superseded, verifyErr := m.graphCommitRecordEffectsSuperseded(ctx, record)
				if verifyErr != nil {
					return verifyErr
				}
				if superseded {
					return m.rememberRaftAppliedCommand(context.WithoutCancel(ctx), cmd.CommandID)
				}
			}
		}
		return err
	}
	event.CommittedAt = appliedRecord.CommittedAt
	event.GraphRevision = uint64(revision)
	event.Revision = uint64(revision)
	if err := m.rememberRaftAppliedCommand(context.WithoutCancel(ctx), cmd.CommandID); err != nil {
		return err
	}
	if info.Idempotency != nil {
		store, err := m.store(ctx, record.SpaceID, record.DomainID)
		if err != nil {
			return err
		}
		_ = m.deliverIdempotencyEvent(ctx, store, *info.Idempotency)
		return nil
	}
	if info.IdempotentReplay || recordHasEmbeddingMutation(record) {
		return nil
	}
	m.notifyRaftApplyChangeSink(ctx, info, event)
	return nil
}

func (m *Module) graphCommitRecordEffectsSuperseded(ctx context.Context, record graphCommitRecord) (bool, error) {
	return m.graphCommitRecordEffectsMatch(ctx, record, graphNodeEffectSupersedes, graphEdgeEffectSupersedes)
}

func (m *Module) graphCommitRecordEffectsPresent(ctx context.Context, record graphCommitRecord) (bool, error) {
	return m.graphCommitRecordEffectsMatch(ctx, record, graphNodeEffectEqual, graphEdgeEffectEqual)
}

func (m *Module) graphCommitRecordEffectsMatch(ctx context.Context, record graphCommitRecord, nodeMatches func(domaingraph.Node, domaingraph.Node) bool, edgeMatches func(domaingraph.Edge, domaingraph.Edge) bool) (bool, error) {
	if err := normalizeGraphCommitRecordDomain(&record); err != nil {
		return false, err
	}
	store, err := m.store(ctx, record.SpaceID, record.DomainID)
	if err != nil {
		return false, err
	}
	if len(record.PutNodes) == 0 && len(record.PutEdges) == 0 && len(record.DeleteNodeIDs) == 0 && len(record.DeleteEdgeIDs) == 0 {
		return false, nil
	}
	for _, node := range record.PutNodes {
		got, err := store.GetNode(ctx, node.ID)
		if err != nil {
			if errors.Is(err, graphstorage.ErrNotFound) {
				return false, nil
			}
			return false, mapStorageError(err)
		}
		if !nodeMatches(got, node) {
			return false, nil
		}
	}
	for _, edge := range record.PutEdges {
		got, err := store.GetEdge(ctx, edge.ID)
		if err != nil {
			if errors.Is(err, graphstorage.ErrNotFound) {
				return false, nil
			}
			return false, mapStorageError(err)
		}
		if !edgeMatches(got, edge) {
			return false, nil
		}
	}
	return m.graphCommitRecordDeletesAbsent(ctx, store, record)
}

func (m *Module) graphCommitRecordDeletesAbsent(ctx context.Context, store *graphstorage.LocalStore, record graphCommitRecord) (bool, error) {
	for _, id := range record.DeleteNodeIDs {
		if _, err := store.GetNode(ctx, id); err != nil {
			if errors.Is(err, graphstorage.ErrNotFound) {
				continue
			}
			return false, mapStorageError(err)
		}
		return false, nil
	}
	for _, id := range record.DeleteEdgeIDs {
		if _, err := store.GetEdge(ctx, id); err != nil {
			if errors.Is(err, graphstorage.ErrNotFound) {
				continue
			}
			return false, mapStorageError(err)
		}
		return false, nil
	}
	return true, nil
}

type graphEntityEffect struct {
	labels     []string
	properties map[string]any
	payload    map[string]any
	meta       map[string]any
	createdAt  time.Time
	updatedAt  time.Time
}

func graphNodeEffectEqual(got, want domaingraph.Node) bool {
	return got.ID == want.ID && got.DomainID == want.DomainID && blobRefsEqual(got.BlobRef, want.BlobRef) && got.Content == want.Content && mapsEqual(got.Props, want.Props) && graphEntityEffectEqual(nodeEffect(got), nodeEffect(want))
}

func graphEdgeEffectEqual(got, want domaingraph.Edge) bool {
	return got.ID == want.ID && got.DomainID == want.DomainID && got.FromID == want.FromID && got.ToID == want.ToID && graphEntityEffectEqual(edgeEffect(got), edgeEffect(want))
}

func graphNodeEffectSupersedes(got, stale domaingraph.Node) bool {
	if got.ID != stale.ID || got.DomainID != stale.DomainID {
		return false
	}
	return graphEntityEffectSupersedes(nodeEffect(got), nodeEffect(stale))
}

func graphEdgeEffectSupersedes(got, stale domaingraph.Edge) bool {
	if got.ID != stale.ID || got.DomainID != stale.DomainID || got.FromID != stale.FromID || got.ToID != stale.ToID {
		return false
	}
	return graphEntityEffectSupersedes(edgeEffect(got), edgeEffect(stale))
}

func nodeEffect(n domaingraph.Node) graphEntityEffect {
	return graphEntityEffect{labels: n.Labels, properties: n.Properties, payload: n.Payload, meta: n.Meta, createdAt: n.CreatedAt, updatedAt: n.UpdatedAt}
}

func edgeEffect(e domaingraph.Edge) graphEntityEffect {
	return graphEntityEffect{labels: e.Labels, properties: e.Properties, payload: e.Payload, meta: e.Meta, createdAt: e.CreatedAt, updatedAt: e.UpdatedAt}
}

func graphEntityEffectEqual(got, want graphEntityEffect) bool {
	if !want.createdAt.IsZero() && !got.createdAt.Equal(want.createdAt) {
		return false
	}
	if !want.updatedAt.IsZero() && !got.updatedAt.Equal(want.updatedAt) {
		return false
	}
	return stringSlicesEqual(got.labels, want.labels) && mapsEqual(got.properties, want.properties) && mapsEqual(got.payload, want.payload) && mapsEqual(got.meta, want.meta)
}

func graphEntityEffectSupersedes(got, stale graphEntityEffect) bool {
	if stale.updatedAt.IsZero() || got.updatedAt.IsZero() || got.updatedAt.Before(stale.updatedAt) {
		return false
	}
	if !stale.createdAt.IsZero() && !got.createdAt.IsZero() && got.createdAt.After(stale.createdAt) {
		return true
	}
	return got.updatedAt.After(stale.updatedAt)
}

func blobRefsEqual(a, b *domaingraph.BlobID) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func mapsEqual(a, b map[string]any) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return reflect.DeepEqual(a, b)
}
