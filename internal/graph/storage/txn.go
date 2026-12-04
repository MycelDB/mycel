package graphstorage

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	derived "github.com/myceldb/mycel/internal/derived/model"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
	"github.com/myceldb/mycel/internal/graph/model"
	"github.com/myceldb/mycel/internal/runtime/faultinject"
	schema "github.com/myceldb/mycel/internal/schema/model"
)

type localTxn struct {
	store                         *LocalStore
	id                            uuid.UUID
	nodePuts                      []graph.Node
	nodePatches                   map[graph.NodeID][]DataPatch
	nodeDeletes                   []graph.NodeID
	edgePuts                      []graph.Edge
	edgeDeletes                   []graph.EdgeID
	domainSchemaPut               *schema.DomainSchema
	domainSchemaDelete            graph.DomainID
	embeddingSetPuts              []EmbeddingSetMutation
	embeddingBatchPut             *EmbeddingBatchMutation
	embeddingBatchProgress        *embeddingmodel.BatchProgress
	preparedVectorSegments        []embeddingstorage.SegmentID
	expectedRevision              *uint64
	revisionFences                []RevisionFence
	dataRevisionFences            []DataRevisionFence
	expectedSchemaCatalogRevision *uint64
	commandID                     string
	changeBatch                   ChangeBatchInput
	commitHook                    CommitHook
	idempotency                   *IdempotencyRecord
	closed                        bool
}

func (t *localTxn) ExpectRevision(revision uint64) {
	if t.closed {
		return
	}
	t.expectedRevision = &revision
}

func (t *localTxn) ExpectRevisionFence(fence RevisionFence) {
	if t.closed || (fence.Kind != "node" && fence.Kind != "edge" && fence.Kind != "domain") || fence.ID == uuid.Nil {
		return
	}
	for i := range t.revisionFences {
		existing := &t.revisionFences[i]
		if existing.Kind == fence.Kind && existing.ID == fence.ID {
			if existing.Revision == fence.Revision {
				return
			}
			// Conflicting declarations are guaranteed to fail closed at commit.
			existing.Revision = ^uint64(0)
			return
		}
	}
	t.revisionFences = append(t.revisionFences, fence)
}

func (t *localTxn) ExpectDataRevision(fence DataRevisionFence) {
	if t.closed || fence.Ref.Validate() != nil {
		return
	}
	key := fence.Ref.Normalize().Key()
	for i := range t.dataRevisionFences {
		existing := &t.dataRevisionFences[i]
		if existing.Ref.Key() == key {
			if existing.Revision != fence.Revision {
				existing.Revision = ^uint64(0)
			}
			return
		}
	}
	t.dataRevisionFences = append(t.dataRevisionFences, DataRevisionFence{Ref: fence.Ref.Normalize(), Revision: fence.Revision})
}

func (t *localTxn) ExpectDomainSchemaCatalogRevision(revision uint64) {
	if t.closed {
		return
	}
	t.expectedSchemaCatalogRevision = &revision
}

func (t *localTxn) SetIdentity(commandID string, transactionID uuid.UUID) error {
	if t.closed {
		return ErrTxnClosed
	}
	commandID = strings.TrimSpace(commandID)
	if commandID == "" || len(commandID) > 512 || transactionID == uuid.Nil {
		return fmt.Errorf("%w: transaction command and transaction identity are required", ErrInvalidRecord)
	}
	t.commandID = commandID
	t.id = transactionID
	return nil
}

func (t *localTxn) SetChangeBatch(input ChangeBatchInput) error {
	if t.closed {
		return ErrTxnClosed
	}
	if len(input.Payload) > 16<<20 {
		return fmt.Errorf("%w: change batch exceeds 16 MiB", ErrUnsupported)
	}
	batch := ChangeBatchInput{Kind: strings.TrimSpace(input.Kind), Payload: append([]byte(nil), input.Payload...)}
	if err := validateSecurityOverlayBatch(batch); err != nil {
		return err
	}
	t.changeBatch = batch
	return nil
}

func (t *localTxn) SetCommitHook(hook CommitHook) {
	if t.closed {
		return
	}
	t.commitHook = hook
}

func (t *localTxn) SetIdempotency(record IdempotencyRecord) {
	if t.closed {
		return
	}
	cloned := cloneIdempotencyRecord(record)
	t.idempotency = &cloned
}

func (t *localTxn) PutNode(node graph.Node) error {
	if t.closed {
		return ErrTxnClosed
	}
	t.nodePuts = append(t.nodePuts, cloneNode(node))
	return nil
}
func (t *localTxn) PutNodePatch(node graph.Node, patches []DataPatch) error {
	if t.closed {
		return ErrTxnClosed
	}
	if len(patches) == 0 {
		return t.PutNode(node)
	}
	if t.nodePatches == nil {
		t.nodePatches = map[graph.NodeID][]DataPatch{}
	}
	seen := map[string]bool{}
	cloned := make([]DataPatch, 0, len(patches))
	for _, patch := range patches {
		patch.Ref = patch.Ref.Normalize()
		if err := patch.Ref.Validate(); err != nil || patch.Ref.EntityKind != derived.EntityKindNode || patch.Ref.EntityID != node.ID.String() {
			return fmt.Errorf("%w: invalid node data patch", ErrInvalidRecord)
		}
		if seen[patch.Ref.Key()] {
			return fmt.Errorf("%w: duplicate node data patch", ErrInvalidRecord)
		}
		seen[patch.Ref.Key()] = true
		cloned = append(cloned, patch)
		t.ExpectDataRevision(DataRevisionFence{Ref: patch.Ref, Revision: patch.ExpectedRevision})
	}
	t.nodePuts = append(t.nodePuts, cloneNode(node))
	t.nodePatches[node.ID] = cloned
	return nil
}

func (t *localTxn) DeleteNode(id graph.NodeID) error {
	if t.closed {
		return ErrTxnClosed
	}
	t.nodeDeletes = append(t.nodeDeletes, id)
	return nil
}
func (t *localTxn) PutEdge(edge graph.Edge) error {
	if t.closed {
		return ErrTxnClosed
	}
	t.edgePuts = append(t.edgePuts, cloneEdge(edge))
	return nil
}
func (t *localTxn) DeleteEdge(id graph.EdgeID) error {
	if t.closed {
		return ErrTxnClosed
	}
	t.edgeDeletes = append(t.edgeDeletes, id)
	return nil
}
func (t *localTxn) PutDomainSchema(value schema.DomainSchema) error {
	if t.closed {
		return ErrTxnClosed
	}
	if value.DomainID == uuid.Nil {
		return fmt.Errorf("%w: domain schema identity is required", ErrInvalidRecord)
	}
	if err := schema.Validate(value); err != nil {
		return fmt.Errorf("%w: invalid domain schema: %v", ErrInvalidRecord, err)
	}
	cloned := cloneDomainSchema(value)
	t.domainSchemaPut = &cloned
	t.domainSchemaDelete = uuid.Nil
	return nil
}
func (t *localTxn) DeleteDomainSchema(domainID graph.DomainID) error {
	if t.closed {
		return ErrTxnClosed
	}
	if domainID == uuid.Nil {
		return fmt.Errorf("%w: domain schema identity is required", ErrInvalidRecord)
	}
	t.domainSchemaPut = nil
	t.domainSchemaDelete = domainID
	return nil
}
func (t *localTxn) Rollback() error { t.closed = true; return nil }

func (t *localTxn) Commit() error {
	_, err := t.CommitWithInfo()
	return err
}

func (t *localTxn) touchedDomains() map[graph.DomainID]struct{} {
	out := map[graph.DomainID]struct{}{}
	for _, node := range t.nodePuts {
		if node.DomainID != uuid.Nil {
			out[node.DomainID] = struct{}{}
		}
	}
	for _, id := range t.nodeDeletes {
		if node, ok := t.store.nodeRecords[id]; ok && node.DomainID != uuid.Nil {
			out[node.DomainID] = struct{}{}
		}
	}
	for _, edge := range t.edgePuts {
		if edge.DomainID != uuid.Nil {
			out[edge.DomainID] = struct{}{}
		}
	}
	for _, id := range t.edgeDeletes {
		if edge, ok := t.store.edgeRecords[id]; ok && edge.DomainID != uuid.Nil {
			out[edge.DomainID] = struct{}{}
		}
	}
	if t.domainSchemaPut != nil {
		out[t.domainSchemaPut.DomainID] = struct{}{}
	}
	if t.domainSchemaDelete != uuid.Nil {
		out[t.domainSchemaDelete] = struct{}{}
	}
	return out
}

func (t *localTxn) syncDataSegments(timing *CommitTiming) error {
	if len(t.preparedVectorSegments) > 0 {
		if err := t.store.faults.Hit(faultinject.FamilyRecordSync); err != nil {
			return err
		}
		start := time.Now()
		if err := t.store.vectors.Checkpoint(t.preparedVectorSegments); err != nil {
			t.store.state = StoreStateError
			return err
		}
		timing.VectorSync = time.Since(start)
	}
	if len(t.nodePuts) > 0 || len(t.nodeDeletes) > 0 {
		if err := t.store.faults.Hit(faultinject.FamilyRecordSync); err != nil {
			return err
		}
		start := time.Now()
		if err := t.store.nodes.sync(); err != nil {
			t.store.state = StoreStateError
			return err
		}
		timing.NodeSync = time.Since(start)
	}
	if len(t.edgePuts) > 0 || len(t.edgeDeletes) > 0 {
		if err := t.store.faults.Hit(faultinject.FamilyRecordSync); err != nil {
			return err
		}
		start := time.Now()
		if err := t.store.edges.sync(); err != nil {
			t.store.state = StoreStateError
			return err
		}
		timing.EdgeSync = time.Since(start)
	}
	if t.domainSchemaPut != nil || t.domainSchemaDelete != uuid.Nil {
		if err := t.store.faults.Hit(faultinject.FamilyRecordSync); err != nil {
			return err
		}
		start := time.Now()
		if err := t.store.schemas.sync(); err != nil {
			t.store.state = StoreStateError
			return err
		}
		timing.SchemaSync = time.Since(start)
	}
	if len(t.embeddingSetPuts) != 0 || t.embeddingBatchPut != nil {
		if err := t.store.faults.Hit(faultinject.FamilyRecordSync); err != nil {
			return err
		}
		start := time.Now()
		if err := t.store.embeddings.sync(); err != nil {
			t.store.state = StoreStateError
			return err
		}
		timing.EmbeddingSync = time.Since(start)
	}
	if err := t.store.faults.Hit(faultinject.FamilyRecordSync); err != nil {
		return err
	}
	start := time.Now()
	if err := t.store.journal.sync(); err != nil {
		t.store.state = StoreStateError
		return err
	}
	timing.JournalSync = time.Since(start)
	return nil
}

func (t *localTxn) CommitWithInfo() (CommitInfo, error) {
	if t.closed {
		return CommitInfo{}, ErrTxnClosed
	}
	totalStart := time.Now()
	timing := CommitTiming{NodePuts: len(t.nodePuts), NodeDeletes: len(t.nodeDeletes), EdgePuts: len(t.edgePuts), EdgeDeletes: len(t.edgeDeletes)}
	if t.domainSchemaPut != nil {
		timing.SchemaPuts = 1
	}
	if t.domainSchemaDelete != uuid.Nil {
		timing.SchemaDeletes = 1
	}
	timing.EmbeddingSetPuts = len(t.embeddingSetPuts)
	if t.embeddingBatchPut != nil {
		timing.EmbeddingBatches = 1
		timing.EmbeddingVectors = len(t.embeddingBatchPut.Instances)
	}
	if len(t.embeddingSetPuts) > 0 || t.embeddingBatchPut != nil {
		t.store.vectorMaintenanceMu.Lock()
		defer t.store.vectorMaintenanceMu.Unlock()
	}
	lockStart := time.Now()
	t.store.mu.Lock()
	timing.WaitLock = time.Since(lockStart)
	defer t.store.mu.Unlock()

	stepStart := time.Now()
	if err := t.store.ensureReady(); err != nil {
		return CommitInfo{}, err
	}
	timing.EnsureReady = time.Since(stepStart)
	if strings.TrimSpace(t.commandID) == "" {
		t.commandID = "local:" + t.id.String()
	}
	if existing, ok := t.store.commandCommits[t.commandID]; ok {
		if existing.TransactionID != t.id.String() {
			return CommitInfo{}, fmt.Errorf("%w: command identity already belongs to transaction %s", ErrInvalidRecord, existing.TransactionID)
		}
		t.closed = true
		timing.Total = time.Since(totalStart)
		return CommitInfo{TxnID: t.id, CommandID: t.commandID, NextRevision: existing.Revision, Timing: timing, IdempotentReplay: true}, nil
	}
	if existing, ok := t.store.transactionByID[t.id]; ok {
		if existing.CommandID != t.commandID {
			return CommitInfo{}, fmt.Errorf("%w: transaction identity already belongs to command %s", ErrInvalidRecord, existing.CommandID)
		}
		t.closed = true
		timing.Total = time.Since(totalStart)
		return CommitInfo{TxnID: t.id, CommandID: t.commandID, NextRevision: existing.Revision, Timing: timing, IdempotentReplay: true}, nil
	}
	if info, replay, err := t.embeddingBatchReplayLocked(timing, totalStart); err != nil {
		return CommitInfo{}, err
	} else if replay {
		return info, nil
	}

	var idempotency *IdempotencyRecord
	if t.idempotency != nil {
		record := cloneIdempotencyRecord(*t.idempotency)
		if err := validateIdempotencyRecord(record); err != nil {
			return CommitInfo{}, err
		}
		t.store.purgeExpiredIdempotencyRecordsLocked(record.CommittedAt)
		identity := idempotencyRecordIdentity(record.Scope, record.Key)
		if existing, ok := t.store.idempotencyRecords[identity]; ok {
			if existing.Digest != record.Digest {
				return CommitInfo{}, ErrIdempotencyConflict
			}
			t.closed = true
			existing = cloneIdempotencyRecord(existing)
			timing.Total = time.Since(totalStart)
			commandID := t.commandID
			if commit, ok := t.store.transactionByID[existing.StorageTxnID]; ok {
				commandID = commit.CommandID
			}
			return CommitInfo{TxnID: existing.StorageTxnID, CommandID: commandID, NextRevision: existing.CommittedRevision, Timing: timing, Idempotency: &existing, IdempotentReplay: true}, nil
		}
		if len(t.store.idempotencyRecords) >= MaxIdempotencyRecordsPerStore {
			return CommitInfo{}, ErrIdempotencyCapacity
		}
		idempotency = &record
	}

	stepStart = time.Now()
	if t.expectedRevision != nil && *t.expectedRevision > t.store.revision {
		return CommitInfo{}, ErrConflict
	}
	if _, ok := t.writeSetConflict(); ok {
		return CommitInfo{}, ErrConflict
	}
	if t.expectedSchemaCatalogRevision != nil {
		current := uint64(0)
		if t.store.domainSchema != nil {
			current = t.store.domainSchema.Catalog.Revision
		}
		if current != *t.expectedSchemaCatalogRevision {
			return CommitInfo{}, ErrConflict
		}
	}
	if _, ok := t.revisionFenceConflict(); ok {
		return CommitInfo{}, ErrRevisionFenceConflict
	}
	if _, ok := t.dataRevisionFenceConflict(); ok {
		return CommitInfo{}, ErrConflict
	}
	if t.securityErasureConflict() || t.securityOverlayConflict() {
		return CommitInfo{}, ErrConflict
	}
	if _, ok := t.invariantConflict(); ok {
		return CommitInfo{}, ErrConflict
	}
	if err := t.resolveNodePatchesLocked(); err != nil {
		return CommitInfo{}, err
	}
	timing.ConflictCheck = time.Since(stepStart)
	stepStart = time.Now()
	for _, node := range t.nodePuts {
		if err := t.store.validateNodeIndexes(node); err != nil {
			return CommitInfo{}, err
		}
	}
	for _, edge := range t.edgePuts {
		if err := t.store.validateEdgeIndexes(edge); err != nil {
			return CommitInfo{}, err
		}
	}
	timing.IndexValidation = time.Since(stepStart)

	nextRevision := t.store.revision + 1
	if err := t.prepareEmbeddingMutationsLocked(nextRevision); err != nil {
		return CommitInfo{}, err
	}
	changedDataRefs := make([]derived.DataRef, 0)
	deletedNodeDataKeys := make(map[graph.NodeID][]string, len(t.nodeDeletes))
	for _, id := range t.nodeDeletes {
		if previous, ok := t.store.nodeRecords[id]; ok {
			changedDataRefs = append(changedDataRefs, nodeDeletionDataRefs(previous)...)
			for key := range canonicalNodeFields(previous) {
				deletedNodeDataKeys[id] = append(deletedNodeDataKeys[id], key)
			}
		}
	}
	deletedEdgeDataKeys := make(map[graph.EdgeID][]string, len(t.edgeDeletes))
	for _, id := range t.edgeDeletes {
		if previous, ok := t.store.edgeRecords[id]; ok {
			changedDataRefs = append(changedDataRefs, edgeDeletionDataRefs(previous)...)
			for key := range canonicalEdgeFields(previous) {
				deletedEdgeDataKeys[id] = append(deletedEdgeDataKeys[id], key)
			}
		}
	}
	for i := range t.nodePuts {
		previous, ok := t.store.nodeRecords[t.nodePuts[i].ID]
		var previousPtr *graph.Node
		if ok {
			previousPtr = &previous
		}
		prepared, refs := prepareNodeDataRevisions(previousPtr, t.nodePuts[i], nextRevision)
		changedDataRefs = append(changedDataRefs, refs...)
		t.nodePuts[i] = prepared
	}
	for i := range t.edgePuts {
		previous, ok := t.store.edgeRecords[t.edgePuts[i].ID]
		var previousPtr *graph.Edge
		if ok {
			previousPtr = &previous
		}
		prepared, refs := prepareEdgeDataRevisions(previousPtr, t.edgePuts[i], nextRevision)
		changedDataRefs = append(changedDataRefs, refs...)
		t.edgePuts[i] = prepared
	}
	if idempotency != nil {
		idempotency.StorageTxnID = t.id
		idempotency.CommittedRevision = nextRevision
	}
	zero := uuid.Nil
	beginPayload, err := json.Marshal(struct {
		Version       int    `json:"version"`
		TransactionID string `json:"transaction_id"`
		CommandID     string `json:"command_id"`
	}{Version: transactionCommitVersion, TransactionID: t.id.String(), CommandID: t.commandID})
	if err != nil {
		return CommitInfo{}, err
	}
	stepStart = time.Now()
	if _, err := t.store.txns.appendRecord(RecordKindTxnBegin, t.id, zero, beginPayload); err != nil {
		t.store.state = StoreStateError
		return CommitInfo{}, err
	}
	t.closed = true
	timing.TxnBeginAppend = time.Since(stepStart)

	nodeLocs := make([]RecordLocation, len(t.nodePuts))
	edgeLocs := make([]RecordLocation, len(t.edgePuts))
	nodeDelLocs := make([]RecordLocation, len(t.nodeDeletes))
	edgeDelLocs := make([]RecordLocation, len(t.edgeDeletes))
	embeddingRecordCapacity := 0
	embeddingRecordCapacity += len(t.embeddingSetPuts)
	if t.embeddingBatchPut != nil {
		embeddingRecordCapacity += 1 + len(t.embeddingBatchPut.Instances)*3
	}
	references := make([]PreparedRecordReference, 0, len(t.nodePuts)+len(t.nodeDeletes)+len(t.edgePuts)+len(t.edgeDeletes)+embeddingRecordCapacity+2)
	ordinal := uint32(1)
	stepStart = time.Now()
	for i, node := range t.nodePuts {
		payload, err := encodeNode(node)
		if err != nil {
			return CommitInfo{}, err
		}
		location, reference, err := t.appendPreparedRecord(t.store.nodes, FamilyGraphNode, RecordKindNodePut, node.ID, ordinal, payload)
		if err != nil {
			return CommitInfo{}, err
		}
		nodeLocs[i] = location
		references = append(references, reference)
		ordinal++
	}
	for i, id := range t.nodeDeletes {
		location, reference, err := t.appendPreparedRecord(t.store.nodes, FamilyGraphNode, RecordKindNodeTombstone, id, ordinal, nil)
		if err != nil {
			return CommitInfo{}, err
		}
		nodeDelLocs[i] = location
		references = append(references, reference)
		ordinal++
	}
	timing.NodeAppend = time.Since(stepStart)
	stepStart = time.Now()
	for i, edge := range t.edgePuts {
		payload, err := encodeEdge(edge)
		if err != nil {
			return CommitInfo{}, err
		}
		location, reference, err := t.appendPreparedRecord(t.store.edges, FamilyGraphEdge, RecordKindEdgePut, edge.ID, ordinal, payload)
		if err != nil {
			return CommitInfo{}, err
		}
		edgeLocs[i] = location
		references = append(references, reference)
		ordinal++
	}
	for i, id := range t.edgeDeletes {
		location, reference, err := t.appendPreparedRecord(t.store.edges, FamilyGraphEdge, RecordKindEdgeTombstone, id, ordinal, nil)
		if err != nil {
			return CommitInfo{}, err
		}
		edgeDelLocs[i] = location
		references = append(references, reference)
		ordinal++
	}
	timing.EdgeAppend = time.Since(stepStart)

	stepStart = time.Now()
	if t.domainSchemaPut != nil {
		payload, err := encodeDomainSchema(*t.domainSchemaPut)
		if err != nil {
			return CommitInfo{}, err
		}
		_, reference, err := t.appendPreparedRecord(t.store.schemas, FamilyDomainSchema, RecordKindDomainSchemaPut, t.domainSchemaPut.DomainID, ordinal, payload)
		if err != nil {
			return CommitInfo{}, err
		}
		references = append(references, reference)
		ordinal++
	} else if t.domainSchemaDelete != uuid.Nil {
		_, reference, err := t.appendPreparedRecord(t.store.schemas, FamilyDomainSchema, RecordKindDomainSchemaTombstone, t.domainSchemaDelete, ordinal, nil)
		if err != nil {
			return CommitInfo{}, err
		}
		references = append(references, reference)
		ordinal++
	}
	timing.SchemaAppend = time.Since(stepStart)

	stepStart = time.Now()
	embeddingLocations, err := t.appendEmbeddingRecords(&ordinal, &references)
	if err != nil {
		return CommitInfo{}, err
	}
	timing.EmbeddingAppend = time.Since(stepStart)

	stepStart = time.Now()
	changeBatchPayload, changeBatch, err := encodeChangeBatchRecord(nextRevision, t.id, t.commandID, t.changeBatch)
	if err != nil {
		return CommitInfo{}, err
	}
	batchID := uuid.NewSHA1(t.id, []byte("change-batch"))
	_, changeBatchReference, err := t.appendPreparedRecord(t.store.journal, FamilyJournal, RecordKindJournalChangeBatch, batchID, ordinal, changeBatchPayload)
	if err != nil {
		return CommitInfo{}, err
	}
	references = append(references, changeBatchReference)
	timing.JournalAppend = time.Since(stepStart)

	if err := t.syncDataSegments(&timing); err != nil {
		return CommitInfo{}, err
	}
	info := CommitInfo{TxnID: t.id, CommandID: t.commandID, NextRevision: nextRevision, ChangedDataRefs: uniqueDataRefs(changedDataRefs), Timing: timing}
	if t.commitHook != nil {
		if err := t.commitHook(info); err != nil {
			return CommitInfo{}, err
		}
	}
	idempotencySHA256 := ""
	if idempotency != nil {
		payload, err := json.Marshal(idempotency)
		if err != nil {
			return CommitInfo{}, err
		}
		idempotencySHA256 = sha256Hex(payload)
	}
	commitRecord, err := finalizeTransactionCommit(TransactionCommitRecord{
		Version:               transactionCommitVersion,
		TransactionID:         t.id.String(),
		CommandID:             t.commandID,
		Revision:              nextRevision,
		PreviousRevision:      t.store.revision,
		ParticipatingFamilies: participatingFamilyRanges(references),
		Records:               references,
		ChangeBatch:           changeBatchReference,
		IdempotencySHA256:     idempotencySHA256,
	})
	if err != nil {
		return CommitInfo{}, err
	}
	commitPayload, err := json.Marshal(txnCommitMetadata{Version: transactionCommitVersion, Commit: &commitRecord, Idempotency: idempotency})
	if err != nil {
		return CommitInfo{}, err
	}
	if err := t.store.faults.Hit(faultinject.CommitRecordAppend); err != nil {
		return CommitInfo{}, err
	}
	stepStart = time.Now()
	commitLocation, err := t.store.txns.appendRecord(RecordKindTxnCommit, t.id, zero, commitPayload)
	if err != nil {
		t.store.state = StoreStateError
		return CommitInfo{}, err
	}
	timing.TxnCommitAppend = time.Since(stepStart)
	if err := t.store.faults.Hit(faultinject.CommitRecordSync); err != nil {
		t.store.state = StoreStateError
		return CommitInfo{}, err
	}
	stepStart = time.Now()
	if err := t.store.txns.sync(); err != nil {
		t.store.state = StoreStateError
		return CommitInfo{}, err
	}
	timing.TxnSync = time.Since(stepStart)
	if err := t.store.faults.Hit(faultinject.VisibleWatermarkPublish); err != nil {
		t.store.state = StoreStateError
		return CommitInfo{}, err
	}

	stepStart = time.Now()
	for i, node := range t.nodePuts {
		t.store.applyNodePut(node, nodeLocs[i])
	}
	for i, id := range t.nodeDeletes {
		t.store.applyNodeDelete(id, nodeDelLocs[i])
	}
	for i, edge := range t.edgePuts {
		t.store.applyEdgePut(edge, edgeLocs[i])
	}
	for i, id := range t.edgeDeletes {
		t.store.applyEdgeDelete(id, edgeDelLocs[i])
	}
	if t.domainSchemaPut != nil {
		cloned := cloneDomainSchema(*t.domainSchemaPut)
		t.store.domainSchema = &cloned
		t.store.domainSchemaHistory = append(t.store.domainSchemaHistory, domainSchemaVersion{Revision: nextRevision, Schema: cloneDomainSchema(cloned)})
		t.store.domainSchemaModRev = nextRevision
	} else if t.domainSchemaDelete != uuid.Nil {
		t.store.domainSchema = nil
		t.store.domainSchemaHistory = append(t.store.domainSchemaHistory, domainSchemaVersion{Revision: nextRevision, Schema: schema.DomainSchema{DomainID: t.domainSchemaDelete}, Deleted: true})
		t.store.domainSchemaModRev = nextRevision
	}
	t.applyEmbeddingMutations(nextRevision, embeddingLocations)
	t.store.revision = nextRevision
	if idempotency != nil {
		stored := cloneIdempotencyRecord(*idempotency)
		t.store.idempotencyRecords[idempotencyRecordIdentity(stored.Scope, stored.Key)] = stored
		info.Idempotency = &stored
	}
	for _, node := range t.nodePuts {
		t.store.appendNodeVersion(node, false, nextRevision)
		t.store.nodeModRev[node.ID] = nextRevision
		updateDataRevisionIndex(t.store.dataModRev, node.DataRevisions, derivedNodeEntityRef(node.ID), node.EntityRevision)
	}
	for _, id := range t.nodeDeletes {
		for _, key := range deletedNodeDataKeys[id] {
			t.store.dataModRev[key] = nextRevision
		}
		t.store.appendNodeTombstone(id, nextRevision)
		t.store.nodeModRev[id] = nextRevision
		t.store.dataModRev[derivedNodeEntityRef(id).Key()] = nextRevision
	}
	for _, edge := range t.edgePuts {
		t.store.appendEdgeVersion(edge, false, nextRevision)
		t.store.edgeModRev[edge.ID] = nextRevision
		updateDataRevisionIndex(t.store.dataModRev, edge.DataRevisions, derivedEdgeEntityRef(edge.ID), edge.EntityRevision)
	}
	for _, id := range t.edgeDeletes {
		for _, key := range deletedEdgeDataKeys[id] {
			t.store.dataModRev[key] = nextRevision
		}
		t.store.appendEdgeTombstone(id, nextRevision)
		t.store.edgeModRev[id] = nextRevision
		t.store.dataModRev[derivedEdgeEntityRef(id).Key()] = nextRevision
	}
	t.store.transactionCommits = append(t.store.transactionCommits, commitRecord)
	t.store.commandCommits[t.commandID] = commitRecord
	t.store.transactionByID[t.id] = commitRecord
	t.store.changeBatches[nextRevision] = changeBatch
	if err := t.store.applySecurityOverlayBatchLocked(changeBatch); err != nil {
		return CommitInfo{}, err
	}
	t.store.lastCommitLocation = commitLocation
	domains := t.touchedDomains()
	t.store.markReadyIndexesIndexedThrough(nextRevision, domains)
	timing.TouchedDomains = len(domains)
	timing.InMemoryApply = time.Since(stepStart)
	timing.Total = time.Since(totalStart)
	info.Timing = timing
	return info, nil
}

func (t *localTxn) resolveNodePatchesLocked() error {
	for i := range t.nodePuts {
		patches := t.nodePatches[t.nodePuts[i].ID]
		if len(patches) == 0 {
			continue
		}
		current, ok := t.store.nodeRecords[t.nodePuts[i].ID]
		if !ok {
			return ErrConflict
		}
		merged, err := mergeNodePatch(current, t.nodePuts[i], patches)
		if err != nil {
			return err
		}
		t.nodePuts[i] = merged
	}
	return nil
}

func (t *localTxn) appendPreparedRecord(target *segment, family FamilyKind, kind RecordKind, entityID uuid.UUID, ordinal uint32, payload []byte) (RecordLocation, PreparedRecordReference, error) {
	encoded, reference, err := encodePreparedRecord(t.id, t.commandID, family, ordinal, payload)
	if err != nil {
		return RecordLocation{}, PreparedRecordReference{}, err
	}
	if err := t.store.faults.Hit(faultinject.FamilyRecordAppend); err != nil {
		return RecordLocation{}, PreparedRecordReference{}, err
	}
	location, err := target.appendRecord(kind, t.id, entityID, encoded)
	if err != nil {
		t.store.state = StoreStateError
		return RecordLocation{}, PreparedRecordReference{}, err
	}
	reference.RecordKind = kind
	reference.EntityID = entityID.String()
	reference.Location = location
	return location, reference, nil
}

func participatingFamilyRanges(references []PreparedRecordReference) []ParticipatingFamilyRange {
	out := make([]ParticipatingFamilyRange, 0, 3)
	for _, reference := range references {
		if len(out) == 0 || out[len(out)-1].Family != reference.Family {
			out = append(out, ParticipatingFamilyRange{Family: reference.Family, FirstOrdinal: reference.Ordinal, RecordCount: 1})
			continue
		}
		out[len(out)-1].RecordCount++
	}
	return out
}

func (t *localTxn) securityOverlayConflict() bool {
	mutations, err := securityOverlayMutations(t.changeBatch)
	if err != nil {
		return true
	}
	erased := make(map[string]bool, len(t.store.securityErasures))
	for key, value := range t.store.securityErasures {
		erased[key] = value
	}
	for _, mutation := range mutations {
		key := mutation.Ref.Normalize().Key()
		if erased[key] && mutation.Action != derived.SecurityOverlayErase {
			return true
		}
		if mutation.Action == derived.SecurityOverlayErase {
			erased[key] = true
		}
	}
	return false
}

func (t *localTxn) securityErasureConflict() bool {
	for _, node := range t.nodePuts {
		if t.store.entitySecurityErasedLocked(securityNodeRef(node.ID)) {
			return true
		}
	}
	for _, id := range t.nodeDeletes {
		if t.store.entitySecurityErasedLocked(securityNodeRef(id)) {
			return true
		}
	}
	for _, edge := range t.edgePuts {
		if t.store.entitySecurityErasedLocked(securityEdgeRef(edge.ID)) || t.store.nodeSecurityDeniedLocked(edge.FromID) || t.store.nodeSecurityDeniedLocked(edge.ToID) {
			return true
		}
	}
	for _, id := range t.edgeDeletes {
		if t.store.entitySecurityErasedLocked(securityEdgeRef(id)) {
			return true
		}
	}
	return false
}

// invariantConflict reports graph-shape conflicts that are not captured by
// entity ID write-set overlap, such as edge endpoints deleted by a concurrent
// commit or two different contains edges claiming the same child.
func (t *localTxn) invariantConflict() (string, bool) {
	nodePuts := make(map[graph.NodeID]struct{}, len(t.nodePuts))
	for _, node := range t.nodePuts {
		nodePuts[node.ID] = struct{}{}
	}
	nodeDeletes := make(map[graph.NodeID]struct{}, len(t.nodeDeletes))
	for _, id := range t.nodeDeletes {
		nodeDeletes[id] = struct{}{}
	}
	edgeDeletes := make(map[graph.EdgeID]struct{}, len(t.edgeDeletes))
	for _, id := range t.edgeDeletes {
		edgeDeletes[id] = struct{}{}
	}
	edgePuts := make(map[graph.EdgeID]graph.Edge, len(t.edgePuts))
	for _, edge := range t.edgePuts {
		edgePuts[edge.ID] = edge
	}
	containsChild := map[graph.NodeID]graph.EdgeID{}
	for _, edge := range t.edgePuts {
		if _, deleting := nodeDeletes[edge.FromID]; deleting {
			return edge.ID.String(), true
		}
		if _, deleting := nodeDeletes[edge.ToID]; deleting {
			return edge.ID.String(), true
		}
		if _, ok := t.store.nodeRecords[edge.FromID]; !ok {
			if _, created := nodePuts[edge.FromID]; !created {
				return edge.ID.String(), true
			}
		}
		if _, ok := t.store.nodeRecords[edge.ToID]; !ok {
			if _, created := nodePuts[edge.ToID]; !created {
				return edge.ID.String(), true
			}
		}
		if graph.EdgeHasLabels(edge, []string{"contains"}) {
			if existing, ok := containsChild[edge.ToID]; ok && existing != edge.ID {
				return edge.ToID.String(), true
			}
			containsChild[edge.ToID] = edge.ID
			if existing, ok := t.store.containsParent[edge.ToID]; ok && existing != edge.ID {
				if _, deleting := edgeDeletes[existing]; !deleting {
					return edge.ToID.String(), true
				}
			}
		}
	}
	for _, id := range t.nodeDeletes {
		for edgeID, edge := range t.store.edgeRecords {
			if edge.FromID != id && edge.ToID != id {
				continue
			}
			if replacement, replacing := edgePuts[edgeID]; replacing && replacement.FromID != id && replacement.ToID != id {
				continue
			}
			if _, deleting := edgeDeletes[edgeID]; !deleting {
				return id.String(), true
			}
		}
		for _, edge := range t.edgePuts {
			if edge.FromID == id || edge.ToID == id {
				return id.String(), true
			}
		}
	}
	return "", false
}

// writeSetConflict reports whether any entity this transaction writes or deletes
// was modified by another committed transaction after this transaction's base
// revision. Transactions whose write-sets are disjoint from concurrent commits
// do not conflict; new entities (never written before) never conflict.
func (t *localTxn) revisionFenceConflict() (RevisionFence, bool) {
	for _, fence := range t.revisionFences {
		var current uint64
		switch fence.Kind {
		case "node":
			current = t.store.nodeModRev[fence.ID]
		case "edge":
			current = t.store.edgeModRev[fence.ID]
		case "domain":
			current = t.store.revision
		default:
			return fence, true
		}
		if current != fence.Revision {
			return fence, true
		}
	}
	return RevisionFence{}, false
}

func (t *localTxn) dataRevisionFenceConflict() (DataRevisionFence, bool) {
	for _, fence := range t.dataRevisionFences {
		if t.store.dataModRev[fence.Ref.Key()] != fence.Revision {
			return fence, true
		}
	}
	return DataRevisionFence{}, false
}

func (t *localTxn) writeSetConflict() (string, bool) {
	if t.expectedRevision == nil {
		return "", false
	}
	base := *t.expectedRevision
	for _, n := range t.nodePuts {
		if len(t.nodePatches[n.ID]) > 0 {
			continue
		}
		if t.store.nodeModRev[n.ID] > base {
			return n.ID.String(), true
		}
	}
	for _, id := range t.nodeDeletes {
		if t.store.nodeModRev[id] > base {
			return id.String(), true
		}
	}
	for _, e := range t.edgePuts {
		if t.store.edgeModRev[e.ID] > base {
			return e.ID.String(), true
		}
	}
	for _, id := range t.edgeDeletes {
		if t.store.edgeModRev[id] > base {
			return id.String(), true
		}
	}
	return "", false
}
