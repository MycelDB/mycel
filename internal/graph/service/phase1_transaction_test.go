package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	domaingraph "github.com/myceldb/mycel/internal/graph/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	"github.com/myceldb/mycel/internal/runtime/faultinject"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	walstore "github.com/myceldb/mycel/internal/wal"
)

func TestGraphApplyPersistsAuthoritativeChangeBatch(t *testing.T) {
	ctx := context.Background()
	m := newTestGraphRaftModule(t, ctx, t.TempDir())
	spaceID := uuid.NewString()
	domainID := uuid.New()
	record := graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), PutNodes: []domaingraph.Node{{ID: uuid.New(), DomainID: domainID, Content: "phase-one"}}, OperationCount: 1}
	revision, applied, info, err := m.applyGraphCommitRecordCommand(ctx, record, "phase-one-direct")
	if err != nil {
		t.Fatal(err)
	}
	if revision != 1 || info.NextRevision != 1 || applied.CommandID != "phase-one-direct" {
		t.Fatalf("revision=%d info=%+v applied=%+v", revision, info, applied)
	}
	store, err := m.store(ctx, spaceID, domainID.String())
	if err != nil {
		t.Fatal(err)
	}
	batches, err := store.CommittedChangeBatches(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 1 || batches[0].Revision != 1 || batches[0].Kind != graphstorage.ChangeBatchKindGraph {
		t.Fatalf("batches = %+v", batches)
	}
	entries, err := m.graphChangeJournalEntries(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Revision != 1 || entries[0].DomainID != domainID.String() {
		t.Fatalf("journal entries = %+v", entries)
	}
}

func TestDirectWALAndRaftGraphCommitsProduceEquivalentAuthoritativeState(t *testing.T) {
	ctx := context.Background()
	spaceID := uuid.NewString()
	domainID := uuid.New()
	nodeID := domaingraph.NodeID(uuid.New())
	transactionID := uuid.New()
	committedAt := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	record := graphCommitRecord{Version: 2, CommandID: "phase-one-equivalence", TransactionID: transactionID.String(), CommittedAt: committedAt, SpaceID: spaceID, DomainID: domainID.String(), PutNodes: []domaingraph.Node{{ID: nodeID, DomainID: domainID, Content: "equivalent"}}, OperationCount: 1}

	direct := newTestGraphRaftModule(t, ctx, t.TempDir())
	if _, _, _, err := direct.applyGraphCommitRecordCommand(ctx, record, record.CommandID); err != nil {
		t.Fatal(err)
	}
	walModule := newTestGraphRaftModule(t, ctx, t.TempDir())
	payload, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := walModule.applyGraphCommit(ctx, walstore.Record{Type: recordTypeGraphCommit, Payload: payload, LSN: 1, Timestamp: committedAt}); err != nil {
		t.Fatal(err)
	}
	raftModule := newTestGraphRaftModule(t, ctx, t.TempDir())
	command, err := raftModule.buildGraphCommitRaftCommand(record, 1, record.CommandID)
	if err != nil {
		t.Fatal(err)
	}
	if err := raftModule.applyGraphRaftCommand(ctx, consensus.ApplyContext{RaftIndex: 41, RaftTerm: 7}, command, 1); err != nil {
		t.Fatal(err)
	}

	observe := func(module *Module) []byte {
		store, err := module.store(ctx, spaceID, domainID.String())
		if err != nil {
			t.Fatal(err)
		}
		node, err := store.GetNode(ctx, nodeID)
		if err != nil {
			t.Fatal(err)
		}
		batches, err := store.CommittedChangeBatches(ctx, 0)
		if err != nil {
			t.Fatal(err)
		}
		transactions, err := store.TransactionSnapshots(ctx)
		if err != nil {
			t.Fatal(err)
		}
		entries, err := module.graphChangeJournalEntries(ctx, 0)
		if err != nil {
			t.Fatal(err)
		}
		value, err := json.Marshal(struct {
			Revision     uint64
			Node         domaingraph.Node
			Batches      []graphstorage.CommittedChangeBatch
			Transactions []graphstorage.TransactionSnapshot
			Entries      any
		}{Revision: store.VisibleWatermark(), Node: node, Batches: batches, Transactions: transactions, Entries: entries})
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	want := observe(direct)
	if got := observe(walModule); string(got) != string(want) {
		t.Fatalf("WAL authoritative state differs\n got: %s\nwant: %s", got, want)
	}
	if got := observe(raftModule); string(got) != string(want) {
		t.Fatalf("Raft authoritative state differs\n got: %s\nwant: %s", got, want)
	}
}

func TestDirectWALAndRaftSchemaCatalogCommitsProduceEquivalentAuthoritativeState(t *testing.T) {
	ctx := context.Background()
	spaceID := uuid.NewString()
	domainID := domaingraph.DomainID(uuid.New())
	value := schemamodel.DomainSchema{DomainID: domainID, Name: "documents", Mode: schemamodel.SchemaModeStrict}
	value.Catalog.Revision = 1
	expectedCatalogRevision := uint64(0)
	record := graphCommitRecord{
		Version:                 2,
		CommandID:               "phase-three-schema-equivalence",
		TransactionID:           uuid.NewString(),
		CommittedAt:             time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC),
		SpaceID:                 spaceID,
		DomainID:                domainID.String(),
		RevisionFences:          []graphstorage.RevisionFence{{Kind: "domain", ID: domainID, Revision: 0}},
		DomainSchema:            &value,
		ExpectedCatalogRevision: &expectedCatalogRevision,
		ChangeBatchKind:         graphstorage.ChangeBatchKindIndexCatalog,
		ChangeBatchPayload:      []byte(`{"version":1,"operation":"CREATE_INDEX","revision":1,"result_kind":"INDEX","result_id":"fixture"}`),
		OperationCount:          1,
	}

	direct := newTestGraphRaftModule(t, ctx, t.TempDir())
	if _, _, _, err := direct.applyGraphCommitRecordCommand(ctx, record, record.CommandID); err != nil {
		t.Fatal(err)
	}
	walModule := newTestGraphRaftModule(t, ctx, t.TempDir())
	payload, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := walModule.applyGraphCommit(ctx, walstore.Record{Type: recordTypeGraphCommit, Payload: payload, LSN: 1, Timestamp: record.CommittedAt}); err != nil {
		t.Fatal(err)
	}
	raftModule := newTestGraphRaftModule(t, ctx, t.TempDir())
	command, err := raftModule.buildGraphCommitRaftCommand(record, 1, record.CommandID)
	if err != nil {
		t.Fatal(err)
	}
	if err := raftModule.applyGraphRaftCommand(ctx, consensus.ApplyContext{RaftIndex: 42, RaftTerm: 7}, command, 1); err != nil {
		t.Fatal(err)
	}

	observe := func(module *Module) []byte {
		store, err := module.store(ctx, spaceID, domainID.String())
		if err != nil {
			t.Fatal(err)
		}
		stored, schemaRevision, err := store.GetDomainSchema(ctx)
		if err != nil {
			t.Fatal(err)
		}
		batches, err := store.CommittedChangeBatches(ctx, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(batches) != 1 || batches[0].Kind != graphstorage.ChangeBatchKindIndexCatalog || string(batches[0].Payload) != string(record.ChangeBatchPayload) {
			t.Fatalf("index catalog change batches = %#v", batches)
		}
		transactions, err := store.TransactionSnapshots(ctx)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := json.Marshal(struct {
			Revision       uint64
			SchemaRevision uint64
			Schema         schemamodel.DomainSchema
			Batches        []graphstorage.CommittedChangeBatch
			Transactions   []graphstorage.TransactionSnapshot
		}{Revision: store.VisibleWatermark(), SchemaRevision: schemaRevision, Schema: stored, Batches: batches, Transactions: transactions})
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	want := observe(direct)
	if got := observe(walModule); string(got) != string(want) {
		t.Fatalf("WAL schema authority differs\n got: %s\nwant: %s", got, want)
	}
	if got := observe(raftModule); string(got) != string(want) {
		t.Fatalf("Raft schema authority differs\n got: %s\nwant: %s", got, want)
	}
}

func TestCustomChangeBatchValidationFailsClosed(t *testing.T) {
	domainID := domaingraph.DomainID(uuid.New())
	schema := schemamodel.DomainSchema{DomainID: domainID, Name: "documents", Mode: schemamodel.SchemaModeStrict}
	if err := validateCustomChangeBatch(graphCommitRecord{DomainSchema: &schema, ChangeBatchKind: "unknown.catalog.v1", ChangeBatchPayload: []byte(`{}`)}); err == nil {
		t.Fatal("unknown custom change batch kind was accepted")
	}
	if err := validateCustomChangeBatch(graphCommitRecord{DomainSchema: &schema, ChangeBatchKind: graphstorage.ChangeBatchKindIndexCatalog, ChangeBatchPayload: []byte(`not-json`)}); err == nil {
		t.Fatal("corrupt index catalog change batch was accepted")
	}
	if err := validateCustomChangeBatch(graphCommitRecord{DomainSchema: &schema, PutNodes: []domaingraph.Node{{ID: uuid.New(), DomainID: domainID}}, ChangeBatchKind: graphstorage.ChangeBatchKindIndexCatalog, ChangeBatchPayload: []byte(`{}`)}); err == nil {
		t.Fatal("index catalog change batch with graph mutations was accepted")
	}
}

func TestCustomChangeBatchValidationAcceptsSearchProfileCatalog(t *testing.T) {
	domainID := domaingraph.DomainID(uuid.New())
	schema := schemamodel.DomainSchema{DomainID: domainID, Name: "documents", Mode: schemamodel.SchemaModeStrict}
	valid := []byte(`{"version":1,"operation":"CREATE_SEARCH_PROFILE","revision":1,"result_kind":"SEARCH_PROFILE","result_id":"fixture"}`)
	if err := validateCustomChangeBatch(graphCommitRecord{DomainSchema: &schema, ChangeBatchKind: graphstorage.ChangeBatchKindSearchProfileCatalog, ChangeBatchPayload: valid}); err != nil {
		t.Fatalf("valid search profile catalog change batch rejected: %v", err)
	}
	if err := validateCustomChangeBatch(graphCommitRecord{DomainSchema: &schema, ChangeBatchKind: graphstorage.ChangeBatchKindSearchProfileCatalog, ChangeBatchPayload: []byte(`{"version":1,"operation":"NOT_SUPPORTED","revision":1,"result_kind":"SEARCH_PROFILE","result_id":"fixture"}`)}); err == nil {
		t.Fatal("unsupported search profile catalog operation was accepted")
	}
	if err := validateCustomChangeBatch(graphCommitRecord{DomainSchema: &schema, PutNodes: []domaingraph.Node{{ID: uuid.New(), DomainID: domainID}}, ChangeBatchKind: graphstorage.ChangeBatchKindSearchProfileCatalog, ChangeBatchPayload: valid}); err == nil {
		t.Fatal("search profile catalog change batch with graph mutations was accepted")
	}
}

func TestGraphSnapshotPreservesAuthoritativeSchemaCatalogWatermark(t *testing.T) {
	ctx := context.Background()
	partitionCount := uint32(64)
	spaceID := uuid.NewString()
	domainID := domaingraph.DomainID(uuid.New())
	module := newTestGraphRaftModule(t, ctx, t.TempDir())
	first := schemamodel.DomainSchema{DomainID: domainID, Name: "documents-v1", Mode: schemamodel.SchemaModeStrict}
	first.Catalog.Revision = 1
	firstRecord := graphCommitRecord{SpaceID: spaceID, DomainID: domainID.String(), DomainSchema: &first, RevisionFences: []graphstorage.RevisionFence{{Kind: "domain", ID: domainID, Revision: 0}}, OperationCount: 1}
	firstCommand, err := module.buildGraphCommitRaftCommand(firstRecord, partitionCount, "schema-snapshot-v1")
	if err != nil {
		t.Fatal(err)
	}
	if err := module.applyGraphRaftCommand(ctx, consensus.ApplyContext{}, firstCommand, partitionCount); err != nil {
		t.Fatal(err)
	}
	second := first
	second.Name = "documents-v2"
	second.Catalog.Revision = 2
	secondRecord := graphCommitRecord{SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 1, DomainSchema: &second, RevisionFences: []graphstorage.RevisionFence{{Kind: "domain", ID: domainID, Revision: 1}}, ChangeBatchKind: graphstorage.ChangeBatchKindIndexCatalog, ChangeBatchPayload: []byte(`{"version":1,"operation":"CREATE_INDEX_VERSION","revision":2,"result_kind":"INDEX_VERSION","result_id":"fixture"}`), OperationCount: 1}
	secondCommand, err := module.buildGraphCommitRaftCommand(secondRecord, partitionCount, "schema-snapshot-v2")
	if err != nil {
		t.Fatal(err)
	}
	if err := module.applyGraphRaftCommand(ctx, consensus.ApplyContext{}, secondCommand, partitionCount); err != nil {
		t.Fatal(err)
	}

	snapshot, err := module.snapshotRaftPartition(ctx, firstCommand.PartitionID, partitionCount)
	if err != nil {
		t.Fatal(err)
	}
	restored := newTestGraphRaftModule(t, ctx, t.TempDir())
	if err := restored.restoreRaftPartition(ctx, snapshot, firstCommand.PartitionID, partitionCount); err != nil {
		t.Fatal(err)
	}
	store, err := restored.store(ctx, spaceID, domainID.String())
	if err != nil {
		t.Fatal(err)
	}
	stored, schemaRevision, err := store.GetDomainSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if store.VisibleWatermark() != 2 || schemaRevision != 2 || stored.Name != second.Name || stored.Catalog.Revision != 2 {
		t.Fatalf("restored watermark=%d schema_revision=%d schema=%+v", store.VisibleWatermark(), schemaRevision, stored)
	}
	versions, err := store.DomainSchemaVersionSnapshots(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 2 || versions[0].Revision != 1 || versions[1].Revision != 2 {
		t.Fatalf("restored schema versions=%+v", versions)
	}
	batches, err := store.CommittedChangeBatches(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 2 || batches[1].Kind != graphstorage.ChangeBatchKindIndexCatalog || string(batches[1].Payload) != string(secondRecord.ChangeBatchPayload) {
		t.Fatalf("restored index catalog change batch=%#v", batches)
	}
}

func TestGraphSnapshotFaultInjectionIsInstanceScoped(t *testing.T) {
	ctx := context.Background()
	m := newTestGraphRaftModule(t, ctx, t.TempDir())
	controller := &faultinject.Controller{}
	m.WithFaultInjection(controller)
	injected := errors.New("snapshot persist stopped")
	if err := controller.Arm(faultinject.SnapshotChunkPersist, 1, injected); err != nil {
		t.Fatal(err)
	}
	if _, err := m.snapshotRaftPartition(ctx, 0, 1); !errors.Is(err, injected) {
		t.Fatalf("snapshot error = %v, want injected", err)
	}
	snapshot, err := m.snapshotRaftPartition(ctx, 0, 1)
	if err != nil {
		t.Fatalf("snapshot remained faulted after one-shot injection: %v", err)
	}
	restored := newTestGraphRaftModule(t, ctx, t.TempDir())
	verifyController := &faultinject.Controller{}
	restored.WithFaultInjection(verifyController)
	verifyFailure := errors.New("snapshot verify stopped")
	if err := verifyController.Arm(faultinject.SnapshotChunkVerify, 1, verifyFailure); err != nil {
		t.Fatal(err)
	}
	if err := restored.restoreRaftPartition(ctx, snapshot, 0, 1); !errors.Is(err, verifyFailure) {
		t.Fatalf("restore error = %v, want verify failure", err)
	}
}

func TestGraphSnapshotRestoreBuildFailurePreservesExistingDomain(t *testing.T) {
	ctx := context.Background()
	m := newTestGraphRaftModule(t, ctx, t.TempDir())
	spaceID := uuid.NewString()
	domainID := uuid.New()
	nodeID := domaingraph.NodeID(uuid.New())
	first := graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), PutNodes: []domaingraph.Node{{ID: nodeID, DomainID: domainID, Content: "snapshot-old"}}, OperationCount: 1}
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, first, "snapshot-preserve-first"); err != nil {
		t.Fatal(err)
	}
	snapshot, err := m.snapshotRaftPartition(ctx, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	second := first
	second.BaseRevision = 1
	second.PutNodes = []domaingraph.Node{{ID: nodeID, DomainID: domainID, Content: "snapshot-newer"}}
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, second, "snapshot-preserve-second"); err != nil {
		t.Fatal(err)
	}
	controller := &faultinject.Controller{}
	m.WithFaultInjection(controller)
	injected := errors.New("restore family append stopped")
	if err := controller.Arm(faultinject.FamilyRecordAppend, 1, injected); err != nil {
		t.Fatal(err)
	}
	if err := m.restoreRaftPartition(ctx, snapshot, 0, 1); !errors.Is(err, injected) {
		t.Fatalf("restore error = %v, want injected", err)
	}
	store, err := m.store(ctx, spaceID, domainID.String())
	if err != nil {
		t.Fatal(err)
	}
	node, err := store.GetNode(ctx, nodeID)
	if err != nil {
		t.Fatal(err)
	}
	if store.VisibleWatermark() != 2 || node.Content != "snapshot-newer" {
		t.Fatalf("failed restore exposed partial state: watermark=%d node=%+v", store.VisibleWatermark(), node)
	}
}

func TestGraphSnapshotRestoreReplaysCommandAtOriginalDomainRevision(t *testing.T) {
	ctx := context.Background()
	partitionCount := uint32(64)
	spaceID := uuid.NewString()
	domainID := uuid.New()
	m := newTestGraphRaftModule(t, ctx, t.TempDir())
	record := graphCommitRecord{SpaceID: spaceID, DomainID: domainID.String(), PutNodes: []domaingraph.Node{{ID: uuid.New(), DomainID: domainID, Content: "snapshot transaction"}}, OperationCount: 1}
	cmd, err := m.buildGraphCommitRaftCommand(record, partitionCount, "snapshot-transaction-command")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.applyGraphRaftCommand(ctx, consensus.ApplyContext{}, cmd, partitionCount); err != nil {
		t.Fatal(err)
	}
	snapshot, err := m.snapshotRaftPartition(ctx, cmd.PartitionID, partitionCount)
	if err != nil {
		t.Fatal(err)
	}
	var decoded graphRaftSnapshot
	if err := json.Unmarshal(snapshot, &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.Spaces) != 1 || decoded.Spaces[0].Revision != 1 || decoded.Spaces[0].VisibleWatermark != 1 || len(decoded.Spaces[0].Transactions) != 1 || decoded.Spaces[0].TransactionLogBoundary.Length == 0 || len(decoded.Spaces[0].JournalEntries) != 1 {
		t.Fatalf("incomplete transaction snapshot boundary: %+v", decoded.Spaces)
	}
	restored := newTestGraphRaftModule(t, ctx, t.TempDir())
	if err := restored.restoreRaftPartition(ctx, snapshot, cmd.PartitionID, partitionCount); err != nil {
		t.Fatal(err)
	}
	store, err := restored.store(ctx, spaceID, domainID.String())
	if err != nil {
		t.Fatal(err)
	}
	transactions, err := store.TransactionSnapshots(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(transactions) != 1 || transactions[0].Commit.CommandID != cmd.CommandID || transactions[0].Commit.Revision != 1 {
		t.Fatalf("restored transactions = %+v", transactions)
	}
	restored.mu.Lock()
	delete(restored.raftAppliedCommands, cmd.CommandID)
	restored.mu.Unlock()
	if err := restored.applyGraphRaftCommand(ctx, consensus.ApplyContext{Replay: true}, cmd, partitionCount); err != nil {
		t.Fatal(err)
	}
	if store.VisibleWatermark() != 1 {
		t.Fatalf("replayed watermark = %d, want 1", store.VisibleWatermark())
	}
	transactions, err = store.TransactionSnapshots(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(transactions) != 1 {
		t.Fatalf("duplicate transaction after replay: %+v", transactions)
	}
	entries, err := restored.graphChangeJournalEntries(ctx, cmd.PartitionID)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Revision != 1 {
		t.Fatalf("restored journal entries = %+v", entries)
	}
}
