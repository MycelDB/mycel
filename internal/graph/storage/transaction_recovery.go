package graphstorage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sort"

	"github.com/google/uuid"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graph "github.com/myceldb/mycel/internal/graph/model"
	"github.com/myceldb/mycel/internal/runtime/faultinject"
	domainspace "github.com/myceldb/mycel/internal/space/model"
)

type committedTransactionOnDisk struct {
	record   TransactionCommitRecord
	location RecordLocation
}

type legacyTransactionOnDisk struct {
	transactionID uuid.UUID
	revision      uint64
}

func (s *LocalStore) loadAuthoritativeTransactions(ctx context.Context) error {
	s.transactionCommits = nil
	s.commandCommits = map[string]TransactionCommitRecord{}
	s.transactionByID = map[uuid.UUID]TransactionCommitRecord{}
	s.changeBatches = map[uint64]CommittedChangeBatch{}
	s.lastCommitLocation = RecordLocation{}

	expectedRevision := uint64(0)
	seenTransactions := map[uuid.UUID]struct{}{}
	committed := make([]committedTransactionOnDisk, 0)
	legacy := make([]legacyTransactionOnDisk, 0)
	for _, segmentID := range s.manifest.TxnSegments {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := scanSegment(filepath.Join(s.path, segmentID), SegmentKindTxn, s.encryption, func(scanned scannedRecord) error {
			if scanned.header.kind != RecordKindTxnCommit {
				return nil
			}
			if _, exists := seenTransactions[scanned.header.txnID]; exists {
				return nil
			}
			seenTransactions[scanned.header.txnID] = struct{}{}
			expectedRevision++
			s.lastCommitLocation = scanned.location
			if len(scanned.payload) == 0 {
				legacy = append(legacy, legacyTransactionOnDisk{transactionID: scanned.header.txnID, revision: expectedRevision})
				return nil
			}
			var metadata txnCommitMetadata
			if err := json.Unmarshal(scanned.payload, &metadata); err != nil {
				return fmt.Errorf("%w: decode transaction commit metadata: %v", ErrInvalidRecord, err)
			}
			if metadata.Commit == nil {
				legacy = append(legacy, legacyTransactionOnDisk{transactionID: scanned.header.txnID, revision: expectedRevision})
				return nil
			}
			record := cloneTransactionCommit(*metadata.Commit)
			if err := validateTransactionCommit(record); err != nil {
				return err
			}
			if (record.IdempotencySHA256 == "") != (metadata.Idempotency == nil) {
				return fmt.Errorf("%w: transaction idempotency metadata checksum mismatch", ErrInvalidRecord)
			}
			if metadata.Idempotency != nil {
				payload, err := json.Marshal(metadata.Idempotency)
				if err != nil || sha256Hex(payload) != record.IdempotencySHA256 {
					return fmt.Errorf("%w: transaction idempotency metadata checksum mismatch", ErrInvalidRecord)
				}
			}
			if record.TransactionID != scanned.header.txnID.String() || record.Revision != expectedRevision {
				return fmt.Errorf("%w: transaction commit identity or revision discontinuity", ErrInvalidRecord)
			}
			committed = append(committed, committedTransactionOnDisk{record: record, location: scanned.location})
			return nil
		})
		if err != nil {
			return err
		}
	}
	if expectedRevision != s.revision {
		return fmt.Errorf("%w: transaction log watermark %d does not match graph watermark %d", ErrInvalidRecord, expectedRevision, s.revision)
	}

	if err := s.loadLegacyChangeBatches(ctx, legacy); err != nil {
		return err
	}
	for _, transaction := range committed {
		transactionID := uuid.MustParse(transaction.record.TransactionID)
		var changeBatch CommittedChangeBatch
		vectorReferences := map[string]PreparedRecordReference{}
		mappingRecords := map[string]embeddingLocationRecord{}
		for _, reference := range transaction.record.Records {
			if reference.Family == FamilyEmbeddingVector {
				if _, err := s.validateCommittedVectorReference(reference); err != nil {
					return fmt.Errorf("%w: committed transaction %s cannot read embedding vector %s: %v", ErrInvalidRecord, transaction.record.TransactionID, reference.EntityID, err)
				}
				vectorReferences[reference.EntityID] = reference
				continue
			}
			if reference.Family != FamilyJournal && !isEmbeddingPreparedFamily(reference.Family) && transaction.record.Revision <= s.loadedCheckpointRevision {
				continue
			}
			scanned, err := s.readPreparedRecord(reference)
			if err != nil {
				return fmt.Errorf("%w: committed transaction %s cannot read %s record at %s:%d: %v", ErrInvalidRecord, transaction.record.TransactionID, reference.Family, reference.Location.Segment, reference.Location.Offset, err)
			}
			envelope, wrapped, err := decodePreparedRecord(scanned.payload)
			if err != nil {
				return err
			}
			if !wrapped || scanned.header.txnID != transactionID || scanned.header.kind != reference.RecordKind || scanned.header.entityID.String() != reference.EntityID || scanned.location != reference.Location {
				return fmt.Errorf("%w: committed prepared record identity mismatch", ErrInvalidRecord)
			}
			if envelope.TransactionID != transaction.record.TransactionID || envelope.CommandID != transaction.record.CommandID || envelope.Family != reference.Family || envelope.Ordinal != reference.Ordinal || envelope.PayloadLength != reference.PayloadLength || envelope.PayloadSHA256 != reference.PayloadSHA256 {
				return fmt.Errorf("%w: committed prepared record envelope mismatch", ErrInvalidRecord)
			}
			if reference.Family == FamilyEmbeddingLocation {
				mapping, err := decodeEmbeddingLocation(envelope.Payload)
				if err != nil {
					return err
				}
				mappingRecords[string(mapping.EmbeddingID)] = mapping
			}
			if samePreparedRecordReference(reference, transaction.record.ChangeBatch) {
				batch, err := decodeChangeBatchRecord(envelope.Payload)
				if err != nil {
					return err
				}
				if batch.Revision != transaction.record.Revision || batch.TransactionID != transactionID || batch.CommandID != transaction.record.CommandID {
					return fmt.Errorf("%w: committed change batch does not match transaction", ErrInvalidRecord)
				}
				changeBatch = batch
			}
		}
		if len(vectorReferences) > 0 || len(mappingRecords) > 0 {
			if err := s.validateEmbeddingTransactionMappings(vectorReferences, mappingRecords); err != nil {
				return err
			}
		}
		if changeBatch.Revision == 0 {
			return fmt.Errorf("%w: committed transaction is missing its change batch payload", ErrInvalidRecord)
		}
		if existing, ok := s.commandCommits[transaction.record.CommandID]; ok && existing.TransactionChecksum != transaction.record.TransactionChecksum {
			return fmt.Errorf("%w: command identity maps to multiple transactions", ErrInvalidRecord)
		}
		if existing, ok := s.transactionByID[transactionID]; ok && existing.TransactionChecksum != transaction.record.TransactionChecksum {
			return fmt.Errorf("%w: transaction identity maps to multiple commits", ErrInvalidRecord)
		}
		if err := s.faults.Hit(faultinject.RecoveryCommittedTransaction); err != nil {
			return err
		}
		s.transactionCommits = append(s.transactionCommits, cloneTransactionCommit(transaction.record))
		s.commandCommits[transaction.record.CommandID] = cloneTransactionCommit(transaction.record)
		s.transactionByID[transactionID] = cloneTransactionCommit(transaction.record)
		s.changeBatches[transaction.record.Revision] = cloneCommittedChangeBatch(changeBatch)
		s.lastCommitLocation = transaction.location
	}
	if s.vectorMappingTable != nil {
		if s.vectorMappingTable.Revision > s.revision || len(s.vectorMappingOverrides) > len(s.embeddingMappings) {
			return fmt.Errorf("%w: vector mapping table watermark or count is invalid", ErrInvalidRecord)
		}
		for id, override := range s.vectorMappingOverrides {
			if location, ok := s.embeddingMappings[id]; !ok || location != override.Location {
				return fmt.Errorf("%w: vector mapping table does not match committed embeddings", ErrInvalidRecord)
			}
		}
	}
	return s.rebuildSecurityOverlayLocked()
}

func (s *LocalStore) loadLegacyChangeBatches(ctx context.Context, transactions []legacyTransactionOnDisk) error {
	if len(transactions) == 0 {
		return nil
	}
	revisionByTransaction := make(map[uuid.UUID]uint64, len(transactions))
	events := make(map[uint64]*graphchange.CommittedEvent, len(transactions))
	spaceValue, domainValue := inferCheckpointStoreIDs(s.path)
	spaceID, _ := uuid.Parse(spaceValue)
	domainID, _ := uuid.Parse(domainValue)
	for _, transaction := range transactions {
		revisionByTransaction[transaction.transactionID] = transaction.revision
		events[transaction.revision] = &graphchange.CommittedEvent{
			ID:              uuid.NewSHA1(transaction.transactionID, []byte("legacy-change-batch")),
			TxnID:           transaction.transactionID,
			TransactionID:   transaction.transactionID,
			GraphRevision:   transaction.revision,
			Revision:        transaction.revision,
			SpaceID:         domainspace.SpaceID(spaceID),
			DomainID:        graph.DomainID(domainID),
			DomainIDs:       []graph.DomainID{graph.DomainID(domainID)},
			CreatedNodeIDs:  []graph.NodeID{},
			UpdatedNodeIDs:  []graph.NodeID{},
			DeletedNodeIDs:  []graph.NodeID{},
			ChangedEdges:    []graphchange.EdgeChange{},
			AffectedNodeIDs: []graph.NodeID{},
			AffectedEdgeIDs: []graph.EdgeID{},
		}
	}
	aliveNodes := map[graph.NodeID]bool{}
	for _, segmentID := range s.manifest.NodeSegments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := scanSegmentFromFilter(filepath.Join(s.path, segmentID), SegmentKindNode, s.encryption, segmentHeaderLen, func(header recordHeader) bool {
			_, ok := revisionByTransaction[header.txnID]
			return ok
		}, func(scanned scannedRecord) error {
			revision := revisionByTransaction[scanned.header.txnID]
			event := events[revision]
			switch scanned.header.kind {
			case RecordKindNodePut:
				node, err := decodeNode(scanned.payload)
				if err != nil {
					return err
				}
				if aliveNodes[node.ID] {
					event.UpdatedNodeIDs = append(event.UpdatedNodeIDs, node.ID)
				} else {
					event.CreatedNodeIDs = append(event.CreatedNodeIDs, node.ID)
				}
				aliveNodes[node.ID] = true
			case RecordKindNodeTombstone:
				id := graph.NodeID(scanned.header.entityID)
				event.DeletedNodeIDs = append(event.DeletedNodeIDs, id)
				aliveNodes[id] = false
			}
			return nil
		}); err != nil {
			return err
		}
	}
	aliveEdges := map[graph.EdgeID]graph.Edge{}
	for _, segmentID := range s.manifest.EdgeSegments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := scanSegmentFromFilter(filepath.Join(s.path, segmentID), SegmentKindEdge, s.encryption, segmentHeaderLen, func(header recordHeader) bool {
			_, ok := revisionByTransaction[header.txnID]
			return ok
		}, func(scanned scannedRecord) error {
			revision := revisionByTransaction[scanned.header.txnID]
			event := events[revision]
			switch scanned.header.kind {
			case RecordKindEdgePut:
				edge, err := decodeEdge(scanned.payload)
				if err != nil {
					return err
				}
				change := "added"
				if _, ok := aliveEdges[edge.ID]; ok {
					change = "updated"
				}
				event.ChangedEdges = append(event.ChangedEdges, graphchange.EdgeChange{EdgeID: edge.ID, Labels: append([]string(nil), edge.Labels...), Change: change, FromID: edge.FromID, ToID: edge.ToID})
				aliveEdges[edge.ID] = edge
			case RecordKindEdgeTombstone:
				id := graph.EdgeID(scanned.header.entityID)
				edge := aliveEdges[id]
				event.ChangedEdges = append(event.ChangedEdges, graphchange.EdgeChange{EdgeID: id, Labels: append([]string(nil), edge.Labels...), Change: "removed", FromID: edge.FromID, ToID: edge.ToID})
				delete(aliveEdges, id)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	for _, transaction := range transactions {
		event := events[transaction.revision]
		event.Normalize()
		payload, err := json.Marshal(event)
		if err != nil {
			return err
		}
		commandID := "legacy-storage:" + transaction.transactionID.String()
		s.changeBatches[transaction.revision] = CommittedChangeBatch{Version: changeBatchRecordVersion, Revision: transaction.revision, TransactionID: transaction.transactionID, CommandID: commandID, Kind: ChangeBatchKindGraph, Payload: payload, PayloadSHA256: sha256Hex(payload)}
	}
	return nil
}

var errPreparedRecordRead = errors.New("prepared record read complete")

func (s *LocalStore) readPreparedRecord(reference PreparedRecordReference) (scannedRecord, error) {
	segmentKind, segmentIDs, err := s.preparedFamilySegments(reference.Family)
	if err != nil {
		return scannedRecord{}, err
	}
	var segmentPath string
	for _, segmentID := range segmentIDs {
		if filepath.Base(segmentID) == reference.Location.Segment {
			if segmentPath != "" {
				return scannedRecord{}, fmt.Errorf("duplicate segment basename %s", reference.Location.Segment)
			}
			segmentPath = filepath.Join(s.path, segmentID)
		}
	}
	if segmentPath == "" {
		return scannedRecord{}, fmt.Errorf("segment %s is not in the family manifest", reference.Location.Segment)
	}
	var found scannedRecord
	err = scanSegmentFrom(segmentPath, segmentKind, s.encryption, reference.Location.Offset, func(scanned scannedRecord) error {
		found = scanned
		return errPreparedRecordRead
	})
	if !errors.Is(err, errPreparedRecordRead) {
		if err == nil {
			return scannedRecord{}, fmt.Errorf("record not found")
		}
		return scannedRecord{}, err
	}
	return found, nil
}

func (s *LocalStore) preparedFamilySegments(family FamilyKind) (SegmentKind, []string, error) {
	switch family {
	case FamilyGraphNode:
		return SegmentKindNode, s.manifest.NodeSegments, nil
	case FamilyGraphEdge:
		return SegmentKindEdge, s.manifest.EdgeSegments, nil
	case FamilyJournal:
		return SegmentKindJournal, s.manifest.JournalSegments, nil
	case FamilyDomainSchema:
		return SegmentKindSchema, s.manifest.SchemaSegments, nil
	case FamilyEmbeddingSet, FamilyEmbeddingBatch, FamilyEmbeddingInstance, FamilyEmbeddingLocation:
		return SegmentKindEmbedding, s.manifest.EmbeddingSegments, nil
	default:
		return 0, nil, fmt.Errorf("unsupported family %q", family)
	}
}

// CommittedRevisionForCommand returns the original authoritative revision for a
// command identity, allowing replay to return the first result after later
// domain transactions have committed.
func (s *LocalStore) CommittedRevisionForCommand(ctx context.Context, commandID string) (uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return 0, false, err
	}
	commit, ok := s.commandCommits[commandID]
	return commit.Revision, ok, nil
}

// VisibleWatermark returns the latest complete committed transaction revision.
func (s *LocalStore) VisibleWatermark() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.revision
}

// CommittedChangeBatches returns authoritative logical journal records after the
// supplied revision in ascending revision order.
func (s *LocalStore) CommittedChangeBatches(ctx context.Context, after uint64) ([]CommittedChangeBatch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, err
	}
	revisions := make([]uint64, 0, len(s.changeBatches))
	for revision := range s.changeBatches {
		if revision > after {
			revisions = append(revisions, revision)
		}
	}
	sort.Slice(revisions, func(i, j int) bool { return revisions[i] < revisions[j] })
	out := make([]CommittedChangeBatch, 0, len(revisions))
	for _, revision := range revisions {
		out = append(out, cloneCommittedChangeBatch(s.changeBatches[revision]))
	}
	return out, nil
}

// TransactionSnapshots returns complete committed transaction identities and
// logical batches suitable for a consistency-domain snapshot boundary.
func (s *LocalStore) TransactionSnapshots(ctx context.Context) ([]TransactionSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, err
	}
	commits := make(map[uint64]TransactionCommitRecord, len(s.transactionCommits))
	for _, commit := range s.transactionCommits {
		commits[commit.Revision] = commit
	}
	out := make([]TransactionSnapshot, 0, s.revision)
	for revision := uint64(1); revision <= s.revision; revision++ {
		batch, ok := s.changeBatches[revision]
		if !ok {
			return nil, fmt.Errorf("%w: revision %d has no committed change batch", ErrInvalidRecord, revision)
		}
		if commit, ok := commits[revision]; ok {
			out = append(out, TransactionSnapshot{Commit: cloneTransactionCommit(commit), ChangeBatch: cloneCommittedChangeBatch(batch)})
			continue
		}
		commit, err := finalizeTransactionCommit(TransactionCommitRecord{Version: transactionCommitVersion, TransactionID: batch.TransactionID.String(), CommandID: batch.CommandID, Revision: revision, PreviousRevision: revision - 1})
		if err != nil {
			return nil, err
		}
		out = append(out, TransactionSnapshot{Legacy: true, Commit: commit, ChangeBatch: cloneCommittedChangeBatch(batch)})
	}
	return out, nil
}

// TransactionLogBoundary identifies the latest durable commit-log record.
func (s *LocalStore) TransactionLogBoundary(ctx context.Context) (RecordLocation, uint64, error) {
	if err := ctx.Err(); err != nil {
		return RecordLocation{}, 0, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return RecordLocation{}, 0, err
	}
	return s.lastCommitLocation, s.revision, nil
}

func cloneTransactionCommit(record TransactionCommitRecord) TransactionCommitRecord {
	record.ParticipatingFamilies = append([]ParticipatingFamilyRange(nil), record.ParticipatingFamilies...)
	record.Records = append([]PreparedRecordReference(nil), record.Records...)
	return record
}

func cloneCommittedChangeBatch(batch CommittedChangeBatch) CommittedChangeBatch {
	batch.Payload = append([]byte(nil), batch.Payload...)
	return batch
}
