package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	domaingraph "github.com/myceldb/mycel/internal/graph/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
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

type graphCommitRecord struct {
	Version                   int                              `json:"version,omitempty"`
	CommandID                 string                           `json:"command_id,omitempty"`
	TransactionID             string                           `json:"transaction_id,omitempty"`
	CommittedAt               time.Time                        `json:"committed_at,omitempty"`
	SpaceID                   string                           `json:"space_id"`
	DomainID                  string                           `json:"domain_id,omitempty"`
	Origin                    graphchange.OriginMetadata       `json:"origin,omitempty"`
	BaseRevision              int64                            `json:"base_revision"`
	RevisionFences            []graphstorage.RevisionFence     `json:"revision_fences,omitempty"`
	PutNodes                  []domaingraph.Node               `json:"put_nodes,omitempty"`
	DeleteNodeIDs             []domaingraph.NodeID             `json:"delete_node_ids,omitempty"`
	PutEdges                  []domaingraph.Edge               `json:"put_edges,omitempty"`
	DeleteEdgeIDs             []domaingraph.EdgeID             `json:"delete_edge_ids,omitempty"`
	AutomationFenceNodeIDs    []domaingraph.NodeID             `json:"automation_fence_node_ids,omitempty"`
	AutomationFenceEdgeIDs    []domaingraph.EdgeID             `json:"automation_fence_edge_ids,omitempty"`
	OperationCount            int32                            `json:"operation_count"`
	Idempotency               *graphCommitIdempotency          `json:"idempotency,omitempty"`
	IdempotencyAcknowledgment *graphIdempotencyRecordReference `json:"idempotency_acknowledgment,omitempty"`
	IdempotencyRetention      *graphIdempotencyRetention       `json:"idempotency_retention,omitempty"`
}

func graphCommitRecordFromSnapshot(tx sessionmodel.GraphTransaction, snapshot *overlay, fences []graphstorage.RevisionFence) graphCommitRecord {
	return graphCommitRecord{Version: 2, TransactionID: tx.ID, CommittedAt: time.Now().UTC(), SpaceID: tx.SpaceID, DomainID: tx.DomainID, Origin: tx.Origin, BaseRevision: tx.BaseRevision, RevisionFences: append([]graphstorage.RevisionFence(nil), fences...), PutNodes: sortedNodes(snapshot.putNodes), DeleteNodeIDs: sortedNodeIDs(snapshot.deleteNodes), PutEdges: sortedEdges(snapshot.putEdges), DeleteEdgeIDs: sortedEdgeIDs(snapshot.deleteEdges), AutomationFenceNodeIDs: sortedNodeIDs(snapshot.automationFenceNodes), AutomationFenceEdgeIDs: sortedEdgeIDs(snapshot.automationFenceEdges), OperationCount: snapshot.opCount}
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
	if payload.CommittedAt.IsZero() {
		payload.CommittedAt = time.Unix(0, 0).UTC()
	}
	event, usageChanges, err := m.graphChangeEventFromRaftRecord(ctx, payload, payload.CommandID)
	if err != nil {
		return 0, payload, graphstorage.CommitInfo{}, err
	}
	event.CommittedAt = payload.CommittedAt
	batchEvent := event.NormalizedCopy()
	batchEvent.Changes = nil
	eventPayload, err := json.Marshal(batchEvent)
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
	if err := storageTx.SetChangeBatch(graphstorage.ChangeBatchInput{Kind: graphstorage.ChangeBatchKindGraph, Payload: eventPayload}); err != nil {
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
	for _, node := range payload.PutNodes {
		if err := storageTx.PutNode(node); err != nil {
			_ = storageTx.Rollback()
			return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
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
	stepStart = time.Now()
	info, err := m.commitGraphStorageWithUsage(ctx, storageTx, payload, usageChanges)
	timing.StorageCommit = time.Since(stepStart)
	if err != nil {
		return 0, payload, graphstorage.CommitInfo{}, mapStorageError(err)
	}
	timing.CommitTiming = info.Timing
	timing.Total = time.Since(totalStart)
	m.logGraphApplyTiming(payload, info.NextRevision, timing)
	return int64(store.Revision()), payload, info, nil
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
