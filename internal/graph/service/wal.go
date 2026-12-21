package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	derived "github.com/myceldb/mycel/internal/derived/model"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	domaingraph "github.com/myceldb/mycel/internal/graph/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	"github.com/myceldb/mycel/internal/wal"
)

const (
	recordTypeGraphCommit        wal.RecordType = "graph.commit.v1"
	recordTypeGraphJournalCursor wal.RecordType = "graph.change_journal_cursor.v1"
)

type graphChangeJournalCursorRecord struct {
	Consumer string `json:"consumer"`
	SpaceID  string `json:"space_id"`
	DomainID string `json:"domain_id"`
	Revision uint64 `json:"revision"`
}

type graphNodePatchRecord struct {
	NodeID  domaingraph.NodeID       `json:"node_id"`
	Patches []graphstorage.DataPatch `json:"patches"`
}

type graphCommitRecord struct {
	Version                   int                                 `json:"version,omitempty"`
	CommandID                 string                              `json:"command_id,omitempty"`
	TransactionID             string                              `json:"transaction_id,omitempty"`
	CommittedAt               time.Time                           `json:"committed_at,omitempty"`
	SpaceID                   string                              `json:"space_id"`
	DomainID                  string                              `json:"domain_id,omitempty"`
	Origin                    graphchange.OriginMetadata          `json:"origin,omitempty"`
	BaseRevision              int64                               `json:"base_revision"`
	RevisionFences            []graphstorage.RevisionFence        `json:"revision_fences,omitempty"`
	PutNodes                  []domaingraph.Node                  `json:"put_nodes,omitempty"`
	NodePatches               []graphNodePatchRecord              `json:"node_patches,omitempty"`
	DeleteNodeIDs             []domaingraph.NodeID                `json:"delete_node_ids,omitempty"`
	PutEdges                  []domaingraph.Edge                  `json:"put_edges,omitempty"`
	DeleteEdgeIDs             []domaingraph.EdgeID                `json:"delete_edge_ids,omitempty"`
	AutomationFenceNodeIDs    []domaingraph.NodeID                `json:"automation_fence_node_ids,omitempty"`
	AutomationFenceEdgeIDs    []domaingraph.EdgeID                `json:"automation_fence_edge_ids,omitempty"`
	DependencyPublications    []derived.DerivedState              `json:"dependency_publications,omitempty"`
	SecurityMutations         []derived.SecurityOverlayMutation   `json:"security_mutations,omitempty"`
	DomainSchema              *schemamodel.DomainSchema           `json:"domain_schema,omitempty"`
	DeleteDomainSchema        bool                                `json:"delete_domain_schema,omitempty"`
	ExpectedCatalogRevision   *uint64                             `json:"expected_catalog_revision,omitempty"`
	ChangeBatchKind           string                              `json:"change_batch_kind,omitempty"`
	ChangeBatchPayload        []byte                              `json:"change_batch_payload,omitempty"`
	EmbeddingSet              *embeddingmodel.Set                 `json:"embedding_set,omitempty"`
	EmbeddingSets             []graphstorage.EmbeddingSetMutation `json:"embedding_sets,omitempty"`
	EmbeddingBatch            *embeddingmodel.Batch               `json:"embedding_batch,omitempty"`
	EmbeddingTypeDescriptor   *embeddingstorage.TypeDescriptor    `json:"embedding_type_descriptor,omitempty"`
	EmbeddingInstances        []embeddingmodel.Instance           `json:"embedding_instances,omitempty"`
	OperationCount            int32                               `json:"operation_count"`
	Idempotency               *graphCommitIdempotency             `json:"idempotency,omitempty"`
	IdempotencyAcknowledgment *graphIdempotencyRecordReference    `json:"idempotency_acknowledgment,omitempty"`
	IdempotencyRetention      *graphIdempotencyRetention          `json:"idempotency_retention,omitempty"`
}

func graphCommitRecordFromSnapshot(tx sessionmodel.GraphTransaction, snapshot *overlay, fences []graphstorage.RevisionFence) graphCommitRecord {
	return graphCommitRecord{Version: 2, TransactionID: tx.ID, CommittedAt: time.Now().UTC(), SpaceID: tx.SpaceID, DomainID: tx.DomainID, Origin: tx.Origin, BaseRevision: tx.BaseRevision, RevisionFences: append([]graphstorage.RevisionFence(nil), fences...), PutNodes: sortedNodes(snapshot.putNodes), NodePatches: sortedNodePatches(snapshot.nodePatches), DeleteNodeIDs: sortedNodeIDs(snapshot.deleteNodes), PutEdges: sortedEdges(snapshot.putEdges), DeleteEdgeIDs: sortedEdgeIDs(snapshot.deleteEdges), AutomationFenceNodeIDs: sortedNodeIDs(snapshot.automationFenceNodes), AutomationFenceEdgeIDs: sortedEdgeIDs(snapshot.automationFenceEdges), DependencyPublications: sortedDerivedPublications(snapshot.derivedPublications), SecurityMutations: sortedSecurityMutations(snapshot.securityMutations), OperationCount: snapshot.opCount}
}

func sortedSecurityMutations(values map[string]derived.SecurityOverlayMutation) []derived.SecurityOverlayMutation {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]derived.SecurityOverlayMutation, 0, len(keys))
	for _, key := range keys {
		out = append(out, values[key])
	}
	return out
}

func sortedDerivedPublications(values map[string]derived.DerivedState) []derived.DerivedState {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]derived.DerivedState, 0, len(keys))
	for _, key := range keys {
		state := values[key]
		state.Provenance.Sources = append([]derived.SourceSnapshot(nil), state.Provenance.Sources...)
		out = append(out, state)
	}
	return out
}

func validateCustomChangeBatch(payload graphCommitRecord) error {
	kind := strings.TrimSpace(payload.ChangeBatchKind)
	if kind == "" {
		if len(payload.ChangeBatchPayload) != 0 {
			return fmt.Errorf("graph change batch payload requires a kind")
		}
		return nil
	}
	if kind != graphstorage.ChangeBatchKindIndexCatalog && kind != graphstorage.ChangeBatchKindSearchProfileCatalog {
		return fmt.Errorf("unsupported graph change batch kind %q", kind)
	}
	if payload.DomainSchema == nil || payload.DeleteDomainSchema || len(payload.PutNodes) != 0 || len(payload.NodePatches) != 0 || len(payload.DeleteNodeIDs) != 0 || len(payload.PutEdges) != 0 || len(payload.DeleteEdgeIDs) != 0 || recordHasEmbeddingMutation(payload) {
		label := "index catalog"
		if kind == graphstorage.ChangeBatchKindSearchProfileCatalog {
			label = "search profile catalog"
		}
		return fmt.Errorf("%s change batch requires one schema/catalog-only mutation", label)
	}
	if kind == graphstorage.ChangeBatchKindIndexCatalog {
		var batch graphstorage.IndexCatalogChangeBatch
		if len(payload.ChangeBatchPayload) == 0 || json.Unmarshal(payload.ChangeBatchPayload, &batch) != nil {
			return fmt.Errorf("index catalog change batch payload must be valid JSON")
		}
		if _, err := graphstorage.EncodeIndexCatalogChangeBatch(batch); err != nil {
			return err
		}
		return nil
	}
	var batch graphstorage.SearchProfileCatalogChangeBatch
	if len(payload.ChangeBatchPayload) == 0 || json.Unmarshal(payload.ChangeBatchPayload, &batch) != nil {
		return fmt.Errorf("search profile catalog change batch payload must be valid JSON")
	}
	if _, err := graphstorage.EncodeSearchProfileCatalogChangeBatch(batch); err != nil {
		return err
	}
	return nil
}

func (m *Module) applyGraphCommit(ctx context.Context, rec wal.Record) error {
	var payload graphCommitRecord
	if err := json.Unmarshal(rec.Payload, &payload); err != nil {
		return err
	}
	if strings.TrimSpace(payload.CommandID) == "" {
		payload.CommandID = fmt.Sprintf("legacy-wal:%d", rec.LSN)
	}
	if payload.CommittedAt.IsZero() {
		payload.CommittedAt = rec.Timestamp.UTC()
	}
	_, _, _, err := m.applyGraphCommitRecordCommand(ctx, payload, payload.CommandID)
	return err
}

func (m *Module) applyGraphCommitRecord(ctx context.Context, payload graphCommitRecord) (int64, graphCommitRecord, graphstorage.CommitInfo, error) {
	commandID := strings.TrimSpace(payload.CommandID)
	if commandID == "" {
		commandID = "local:" + uuid.NewString()
	}
	return m.applyGraphCommitRecordCommand(ctx, payload, commandID)
}

func (m *Module) applyGraphCommitRecordCommand(ctx context.Context, payload graphCommitRecord, commandID string) (int64, graphCommitRecord, graphstorage.CommitInfo, error) {
	totalStart := time.Now()
	timing := graphApplyTiming{}
	stepStart := time.Now()
	if err := normalizeGraphCommitRecordDomain(&payload); err != nil {
		return 0, payload, graphstorage.CommitInfo{}, err
	}
	if err := validateEmbeddingHardLimits(payload); err != nil {
		return 0, payload, graphstorage.CommitInfo{}, err
	}
	timing.Normalize = time.Since(stepStart)
	stepStart = time.Now()
	store, err := m.store(ctx, payload.SpaceID, payload.DomainID)
	if err != nil {
		return 0, payload, graphstorage.CommitInfo{}, err
	}
	timing.StoreOpen = time.Since(stepStart)
	if payload.IdempotencyRetention != nil {
		retain := payload.IdempotencyRetention
		if retain.Record.Scope != retain.Scope || retain.Record.Key != retain.Key || retain.Record.Digest != retain.Digest || !bytes.Equal(retain.Record.Metadata, retain.Metadata) || !retain.Record.RetainUntilAcknowledged {
			return 0, payload, graphstorage.CommitInfo{}, fmt.Errorf("invalid idempotency retention record")
		}
		err := store.RetainIdempotencyUntilAcknowledged(ctx, retain.Scope, retain.Key, retain.Digest, retain.Metadata)
		if errors.Is(err, graphstorage.ErrNotFound) {
			err = store.RestoreIdempotencyRecords(ctx, []graphstorage.IdempotencyRecord{retain.Record})
		}
		return int64(store.Revision()), payload, graphstorage.CommitInfo{}, mapStorageError(err)
	}
	if payload.IdempotencyAcknowledgment != nil {
		ack := payload.IdempotencyAcknowledgment
		err := store.MarkIdempotencyPublicationAcknowledged(ctx, ack.Scope, ack.Key, ack.Digest, ack.Metadata)
		return int64(store.Revision()), payload, graphstorage.CommitInfo{}, mapStorageError(err)
	}
	payload.Version = 2
	payload.CommandID = strings.TrimSpace(commandID)
	if payload.CommandID == "" {
		return 0, payload, graphstorage.CommitInfo{}, fmt.Errorf("graph command_id is required")
	}
	transactionID, err := graphStorageTransactionID(payload.TransactionID, payload.CommandID)
	if err != nil {
		return 0, payload, graphstorage.CommitInfo{}, err
	}
	payload.TransactionID = transactionID.String()
	if err := previewGraphNodePatches(ctx, store, &payload); err != nil {
		return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
	}
	if payload.CommittedAt.IsZero() {
		payload.CommittedAt = time.Unix(0, 0).UTC()
	}
	changedDataRefs, err := store.PreviewChangedDataRefs(ctx, payload.PutNodes, payload.DeleteNodeIDs, payload.PutEdges, payload.DeleteEdgeIDs)
	if err != nil {
		return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
	}
	key, err := newDomainStoreKey(payload.SpaceID, payload.DomainID)
	if err != nil {
		return 0, payload, graphstorage.CommitInfo{}, err
	}
	currentDependencies, err := m.dependencyGraph(ctx, key, store)
	if err != nil {
		return 0, payload, graphstorage.CommitInfo{}, err
	}
	candidateDependencies, invalidatedDataRefs, err := prepareDependencyCommit(ctx, currentDependencies, store, &payload, changedDataRefs)
	if err != nil {
		return 0, payload, graphstorage.CommitInfo{}, mapDependencyError(err)
	}
	if err := validateCustomChangeBatch(payload); err != nil {
		return 0, payload, graphstorage.CommitInfo{}, err
	}
	event, usageChanges, err := m.graphChangeEventFromRaftRecord(ctx, payload, payload.CommandID)
	if err != nil {
		return 0, payload, graphstorage.CommitInfo{}, err
	}
	event.CommittedAt = payload.CommittedAt
	event.ChangedDataRefs = append([]derived.DataRef(nil), changedDataRefs...)
	event.InvalidatedDataRefs = append([]derived.DataRef(nil), invalidatedDataRefs...)
	event.DependencyPublications = append([]derived.DerivedState(nil), payload.DependencyPublications...)
	event.SecurityMutations = append([]derived.SecurityOverlayMutation(nil), payload.SecurityMutations...)
	changeBatch := graphstorage.ChangeBatchInput{Kind: graphstorage.ChangeBatchKindGraph}
	if strings.TrimSpace(payload.ChangeBatchKind) != "" {
		changeBatch.Kind = strings.TrimSpace(payload.ChangeBatchKind)
		changeBatch.Payload = append([]byte(nil), payload.ChangeBatchPayload...)
	} else if recordHasEmbeddingMutation(payload) {
		changeBatch.Kind = graphstorage.ChangeBatchKindEmbedding
		changeBatch.Payload, err = embeddingChangeBatchPayload(payload)
	} else {
		batchEvent := event.NormalizedCopy()
		batchEvent.Changes = nil
		changeBatch.Payload, err = json.Marshal(batchEvent)
	}
	if err != nil {
		return 0, payload, graphstorage.CommitInfo{}, err
	}
	stepStart = time.Now()
	storageTx, err := store.Begin(ctx)
	if err != nil {
		return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
	}
	if err := storageTx.SetIdentity(payload.CommandID, transactionID); err != nil {
		_ = storageTx.Rollback()
		return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
	}
	if err := storageTx.SetChangeBatch(changeBatch); err != nil {
		_ = storageTx.Rollback()
		return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
	}
	if payload.Idempotency != nil {
		record, err := payload.Idempotency.storageRecord()
		if err != nil {
			_ = storageTx.Rollback()
			return 0, payload, graphstorage.CommitInfo{}, err
		}
		storageTx.SetIdempotency(record)
	}
	timing.StorageBegin = time.Since(stepStart)
	stepStart = time.Now()
	storageTx.ExpectRevision(uint64(payload.BaseRevision))
	for _, fence := range payload.RevisionFences {
		storageTx.ExpectRevisionFence(fence)
	}
	timing.ExpectRevision = time.Since(stepStart)
	stepStart = time.Now()
	nodePatches := make(map[domaingraph.NodeID][]graphstorage.DataPatch, len(payload.NodePatches))
	for _, patchRecord := range payload.NodePatches {
		nodePatches[patchRecord.NodeID] = append([]graphstorage.DataPatch(nil), patchRecord.Patches...)
	}
	for _, node := range payload.PutNodes {
		var putErr error
		if patches := nodePatches[node.ID]; len(patches) > 0 {
			putErr = storageTx.PutNodePatch(node, patches)
		} else {
			putErr = storageTx.PutNode(node)
		}
		if putErr != nil {
			_ = storageTx.Rollback()
			return 0, payload, graphstorage.CommitInfo{}, mapStorageError(putErr)
		}
	}
	timing.PutNodes = time.Since(stepStart)
	stepStart = time.Now()
	for _, edge := range payload.PutEdges {
		if err := storageTx.PutEdge(edge); err != nil {
			_ = storageTx.Rollback()
			return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
		}
	}
	timing.PutEdges = time.Since(stepStart)
	stepStart = time.Now()
	for _, id := range payload.DeleteNodeIDs {
		if err := storageTx.DeleteNode(id); err != nil {
			_ = storageTx.Rollback()
			return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
		}
	}
	timing.DeleteNodes = time.Since(stepStart)
	stepStart = time.Now()
	for _, id := range payload.DeleteEdgeIDs {
		if err := storageTx.DeleteEdge(id); err != nil {
			_ = storageTx.Rollback()
			return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
		}
	}
	timing.DeleteEdges = time.Since(stepStart)
	if payload.ExpectedCatalogRevision != nil {
		storageTx.ExpectDomainSchemaCatalogRevision(*payload.ExpectedCatalogRevision)
	}
	if payload.DomainSchema != nil {
		if err := storageTx.PutDomainSchema(*payload.DomainSchema); err != nil {
			_ = storageTx.Rollback()
			return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
		}
	} else if payload.DeleteDomainSchema {
		domainID, err := uuid.Parse(payload.DomainID)
		if err != nil {
			_ = storageTx.Rollback()
			return 0, payload, graphstorage.CommitInfo{}, err
		}
		if err := storageTx.DeleteDomainSchema(domaingraph.DomainID(domainID)); err != nil {
			_ = storageTx.Rollback()
			return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
		}
	}
	setMutations, err := embeddingSetMutations(payload)
	if err != nil {
		_ = storageTx.Rollback()
		return 0, payload, graphstorage.CommitInfo{}, err
	}
	for _, mutation := range setMutations {
		if err := storageTx.PutEmbeddingSet(mutation); err != nil {
			_ = storageTx.Rollback()
			return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
		}
	}
	if payload.EmbeddingBatch != nil {
		if payload.EmbeddingTypeDescriptor == nil {
			_ = storageTx.Rollback()
			return 0, payload, graphstorage.CommitInfo{}, fmt.Errorf("embedding batch type descriptor is required")
		}
		if err := storageTx.PutEmbeddingBatch(graphstorage.EmbeddingBatchMutation{Batch: *payload.EmbeddingBatch, Descriptor: *payload.EmbeddingTypeDescriptor, Instances: payload.EmbeddingInstances}); err != nil {
			_ = storageTx.Rollback()
			return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
		}
	}
	stepStart = time.Now()
	info, err := m.commitGraphStorageWithUsage(ctx, storageTx, payload, usageChanges)
	timing.StorageCommit = time.Since(stepStart)
	if err != nil {
		return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
	}
	m.publishDependencyGraph(key, candidateDependencies)
	if err := m.pruneStoreHistory(context.Background(), payload.SpaceID, payload.DomainID, store); err != nil && m.logger != nil {
		m.logger.Warn("graph MVCC retention prune failed", "space_id", payload.SpaceID, "domain_id", payload.DomainID, "error", err)
	}
	timing.CommitTiming = info.Timing
	timing.Total = time.Since(totalStart)
	m.logGraphApplyTiming(payload, info.NextRevision, timing)
	return int64(store.Revision()), payload, info, nil
}

func previewGraphNodePatches(ctx context.Context, store *graphstorage.LocalStore, payload *graphCommitRecord) error {
	if payload == nil || len(payload.NodePatches) == 0 {
		return nil
	}
	patches := make(map[domaingraph.NodeID][]graphstorage.DataPatch, len(payload.NodePatches))
	for _, patchRecord := range payload.NodePatches {
		patches[patchRecord.NodeID] = patchRecord.Patches
	}
	for i := range payload.PutNodes {
		if nodePatches := patches[payload.PutNodes[i].ID]; len(nodePatches) > 0 {
			merged, err := store.PreviewNodePatch(ctx, payload.PutNodes[i], nodePatches)
			if err != nil {
				return err
			}
			payload.PutNodes[i] = merged
		}
	}
	return nil
}

func graphStorageTransactionID(value string, commandID string) (uuid.UUID, error) {
	if strings.TrimSpace(value) != "" {
		trimmed := strings.TrimSpace(value)
		if parsed, err := uuid.Parse(trimmed); err == nil && parsed != uuid.Nil {
			return parsed, nil
		}
		return uuid.NewSHA1(uuid.NameSpaceURL, []byte("mycel:graph-session-transaction:"+trimmed)), nil
	}
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("mycel:graph-storage-transaction:"+strings.TrimSpace(commandID))), nil
}

func (m *Module) markWALApplied(ctx context.Context, lsn wal.LSN) error {
	if m.walProgress != nil {
		if err := m.walProgress.SetAppliedLSN(ctx, lsn); err != nil {
			return err
		}
	}
	if m.walWaiter != nil {
		m.walWaiter.SetApplied(lsn)
	}
	return nil
}
