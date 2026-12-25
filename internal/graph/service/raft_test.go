package service

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	domaingraph "github.com/myceldb/mycel/internal/graph/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	config "github.com/myceldb/mycel/internal/runtime/runtimetest"
	daemonruntime "github.com/myceldb/mycel/internal/runtime/runtimetest"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	domainspace "github.com/myceldb/mycel/internal/space/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type denyingLocalWriteHost struct{ daemonruntime.Host }

type fakeBlobReferenceChecker struct{ err error }

func (f fakeBlobReferenceChecker) EnsureBlobReference(ctx context.Context, spaceID string, blobID string) error {
	return f.err
}

func (h *denyingLocalWriteHost) RequireLocalWriteAllowed() error {
	return status.Error(codes.Unavailable, "local writes denied")
}

func TestGraphCommitRejectsUnavailableBlobReference(t *testing.T) {
	ctx := context.Background()
	m := NewModule()
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	m.SetBlobReferenceChecker(fakeBlobReferenceChecker{err: status.Error(codes.NotFound, "blob missing")})
	spaceID := uuid.NewString()
	domainID := uuid.NewString()
	tx := graphTx(spaceID, domainID, 0)
	if _, err := m.CreateNode(ctx, tx, domaingraph.NodeInput{BlobID: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}); err != nil {
		t.Fatalf("CreateNode() error = %v", err)
	}
	if _, err := m.CommitTransactionGraph(ctx, tx); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("CommitTransactionGraph() error = %v, want FailedPrecondition", err)
	}
	if m.overlays[tx.ID] == nil {
		t.Fatal("failed commit should preserve transaction overlay")
	}
	if rev, err := m.CurrentRevision(ctx, spaceID); err != nil || rev != 0 {
		t.Fatalf("CurrentRevision() = %d, %v; want 0, nil", rev, err)
	}
}

func TestGraphRaftCommandIDUsesIdempotencyMetadata(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("idempotency-key", "commit-123"))
	if got := graphRaftCommandID(ctx, "tx-123"); got != "graph-commit-idempotency-commit-123" {
		t.Fatalf("graphRaftCommandID() = %q", got)
	}
	if got := graphRaftCommandID(context.Background(), "tx-123"); got != "graph-commit-tx-123" {
		t.Fatalf("fallback graphRaftCommandID() = %q", got)
	}
}

func TestBuildGraphCommitRaftCommand(t *testing.T) {
	m := NewModule()
	spaceID := uuid.NewString()
	record := graphCommitRecord{SpaceID: spaceID, BaseRevision: 0, PutNodes: []domaingraph.Node{{ID: uuid.New(), DomainID: uuid.New(), Content: "hello"}}, OperationCount: 1}
	cmd, err := m.buildGraphCommitRaftCommand(record, 64, "graph-commit-1")
	if err != nil {
		t.Fatalf("buildGraphCommitRaftCommand() error = %v", err)
	}
	if cmd.RecordType != recordTypeGraphCommit || cmd.SpaceID != spaceID || cmd.CommandID != "graph-commit-1" {
		t.Fatalf("unexpected command: %+v", cmd)
	}
	if err := cmd.Validate(64); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
}

type rejectSecondAutomationFenceValidation struct {
	mu    sync.Mutex
	calls int
}

func (v *rejectSecondAutomationFenceValidation) ValidateAutomationOutputFence(context.Context, domaingraph.AutomationOutputFenceValidation) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.calls++
	if v.calls > 1 {
		return status.Error(codes.FailedPrecondition, "deterministic apply rejection")
	}
	return nil
}

func TestGraphRaftProposalPreservesApplyStatus(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m := NewModule()
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	validator := &rejectSecondAutomationFenceValidation{}
	m.SetAutomationOutputFenceValidator(validator)
	router := consensus.NewLocalMessageRouter()
	groups, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{NodeID: 1, PeerNodeIDs: []consensus.NodeID{1}, PartitionCount: 4, Transport: consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(consensus.NodeID) (consensus.MessageSender, bool) { return router, true })}, StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() }, Partition: func(uint32) consensus.StateMachine { return RaftStateMachine{Module: m, PartitionCount: 4} }}, ElectionTick: 5, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("StartMultiGroup() error = %v", err)
	}
	defer groups.Stop()
	for _, group := range groups.Groups() {
		router.Register(group)
	}
	spaceID := uuid.NewString()
	probe, err := m.buildGraphCommitRaftCommand(graphCommitRecord{SpaceID: spaceID}, 4, "status-leader-check")
	if err != nil {
		t.Fatalf("buildGraphCommitRaftCommand() error = %v", err)
	}
	group, ok := groups.Group(consensus.PartitionGroupID(probe.PartitionID))
	if !ok {
		t.Fatal("partition group not found")
	}
	if err := consensus.TickUntil(ctx, 10*time.Millisecond, groups.Tick, func() bool { return group.Leader() == 1 }); err != nil {
		t.Fatalf("leader not elected: %v", err)
	}
	m.EnableExperimentalRaft(groups, 4)
	tx := graphTx(spaceID, uuid.NewString(), 0)
	_, err = m.CreateNode(ctx, tx, domaingraph.NodeInput{Content: "rejected", Meta: map[string]any{"automation": map[string]any{
		"invocation_id": "inv-a", "claim_owner_node_id": "1", "claim_version": "1", "claim_token": "token-a",
		"output_idempotency_key": "output-a", "procedure_id": "proc-a", "authorization_revision": "9007199254740993",
	}}, AutomationOutputFence: true})
	if err != nil {
		t.Fatalf("CreateNode() error = %v", err)
	}
	if _, err := m.CommitTransactionGraph(ctx, tx); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("CommitTransactionGraph() code=%v err=%v; want FailedPrecondition", status.Code(err), err)
	}
}

func TestMapGraphRaftProposalUnknownFailureToUnavailable(t *testing.T) {
	err := mapGraphRaftProposalError(3, errors.New("opaque proposal failure"))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("mapGraphRaftProposalError() code=%v err=%v; want Unavailable", status.Code(err), err)
	}
}

func TestExecuteLocalRaftGraphReadEnsuresSchemaBarrier(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m := NewModule()
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	router := consensus.NewLocalMessageRouter()
	transport := consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(nodeID consensus.NodeID) (consensus.MessageSender, bool) { return router, true })}
	groups, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{NodeID: 1, PeerNodeIDs: []consensus.NodeID{1}, PartitionCount: 4, Transport: transport, StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() }, Partition: func(uint32) consensus.StateMachine { return RaftStateMachine{Module: m, PartitionCount: 4} }}, ElectionTick: 5, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("StartMultiGroup() error = %v", err)
	}
	defer groups.Stop()
	for _, group := range groups.Groups() {
		router.Register(group)
	}
	spaceID := uuid.NewString()
	probe, err := m.buildGraphCommitRaftCommand(graphCommitRecord{SpaceID: spaceID}, 4, "schema-barrier-route")
	if err != nil {
		t.Fatalf("buildGraphCommitRaftCommand() error = %v", err)
	}
	group, ok := groups.Group(consensus.PartitionGroupID(probe.PartitionID))
	if !ok {
		t.Fatal("partition group not found")
	}
	if err := consensus.TickUntil(ctx, 10*time.Millisecond, groups.Tick, func() bool { return group.Leader() == 1 }); err != nil {
		t.Fatalf("leader not elected: %v", err)
	}
	m.EnableExperimentalRaft(groups, 4)
	payload, err := json.Marshal(raftGraphReadRequest{Op: "ensure_linearizable_domain_schema_read", SpaceID: spaceID})
	if err != nil {
		t.Fatal(err)
	}
	response, err := m.ExecuteLocalRaftGraphRead(ctx, spaceID, payload)
	if err != nil {
		t.Fatalf("ExecuteLocalRaftGraphRead() error = %v", err)
	}
	var result raftGraphOKResponse
	if err := json.Unmarshal(response, &result); err != nil {
		t.Fatal(err)
	}
	if !result.OK || result.Read == nil || !result.Read.Strong || result.Read.LeaderNodeID != 1 {
		t.Fatalf("schema barrier response = %#v", result)
	}

	// The backend target must not serve the same authoritative request after
	// its local route has become a follower.
	m.raftLocalNode = 2
	if _, err := m.ExecuteLocalRaftGraphRead(ctx, spaceID, payload); status.Code(err) != codes.Unavailable {
		t.Fatalf("follower schema barrier code=%v err=%v; want Unavailable", status.Code(err), err)
	}
}

func TestExecuteLocalRaftGraphReadMissingDomainSchemaReturnsNotFound(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m := NewModule()
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	router := consensus.NewLocalMessageRouter()
	transport := consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(nodeID consensus.NodeID) (consensus.MessageSender, bool) { return router, true })}
	groups, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{NodeID: 1, PeerNodeIDs: []consensus.NodeID{1}, PartitionCount: 4, Transport: transport, StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() }, Partition: func(uint32) consensus.StateMachine { return RaftStateMachine{Module: m, PartitionCount: 4} }}, ElectionTick: 5, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("StartMultiGroup() error = %v", err)
	}
	defer groups.Stop()
	for _, group := range groups.Groups() {
		router.Register(group)
	}
	spaceID := uuid.NewString()
	probe, err := m.buildGraphCommitRaftCommand(graphCommitRecord{SpaceID: spaceID}, 4, "missing-schema-route")
	if err != nil {
		t.Fatalf("buildGraphCommitRaftCommand() error = %v", err)
	}
	group, ok := groups.Group(consensus.PartitionGroupID(probe.PartitionID))
	if !ok {
		t.Fatal("partition group not found")
	}
	if err := consensus.TickUntil(ctx, 10*time.Millisecond, groups.Tick, func() bool { return group.Leader() == 1 }); err != nil {
		t.Fatalf("leader not elected: %v", err)
	}
	m.EnableExperimentalRaft(groups, 4)
	payload, err := json.Marshal(raftGraphReadRequest{Op: "get_domain_schema", SpaceID: spaceID, DomainID: uuid.NewString()})
	if err != nil {
		t.Fatal(err)
	}
	err = func() error {
		_, err := m.ExecuteLocalRaftGraphRead(ctx, spaceID, payload)
		return err
	}()
	if status.Code(err) != codes.NotFound {
		t.Fatalf("missing domain schema code=%v err=%v; want NotFound", status.Code(err), err)
	}
	if status.Convert(err).Message() != "schema not found" {
		t.Fatalf("missing domain schema message=%q; want schema not found", status.Convert(err).Message())
	}
}

func TestReadDomainSchemaMissingReturnsSchemaNotFound(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m := NewModule()
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	spaceID := uuid.NewString()
	domainID := domaingraph.DomainID(uuid.New())
	if _, _, _, err := m.ReadDomainSchemaTransaction(ctx, spaceID, domainID); !errors.Is(err, schemamodel.ErrNotFound) {
		t.Fatalf("ReadDomainSchemaTransaction() error=%v; want schema ErrNotFound", err)
	}
	if _, _, err := m.ReadDomainSchemaAtTransaction(ctx, spaceID, domainID, 1); !errors.Is(err, schemamodel.ErrNotFound) {
		t.Fatalf("ReadDomainSchemaAtTransaction() error=%v; want schema ErrNotFound", err)
	}
}

func TestCommitTransactionGraphUsesRaftWhenEnabled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m := NewModule()
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	router := consensus.NewLocalMessageRouter()
	transport := consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(nodeID consensus.NodeID) (consensus.MessageSender, bool) { return router, true })}
	groups, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{NodeID: 1, PeerNodeIDs: []consensus.NodeID{1}, PartitionCount: 4, Transport: transport, StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() }, Partition: func(uint32) consensus.StateMachine { return RaftStateMachine{Module: m, PartitionCount: 4} }}, ElectionTick: 5, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("StartMultiGroup() error = %v", err)
	}
	defer groups.Stop()
	for _, g := range groups.Groups() {
		router.Register(g)
	}
	spaceID := uuid.NewString()
	cmd, err := m.buildGraphCommitRaftCommand(graphCommitRecord{SpaceID: spaceID}, 4, "leader-check")
	if err != nil {
		t.Fatalf("buildGraphCommitRaftCommand() error = %v", err)
	}
	group, ok := groups.Group(consensus.PartitionGroupID(cmd.PartitionID))
	if !ok {
		t.Fatalf("partition group not found")
	}
	if err := consensus.TickUntil(ctx, 10*time.Millisecond, groups.Tick, func() bool { return group.Leader() == 1 }); err != nil {
		t.Fatalf("leader not elected: %v", err)
	}
	m.EnableExperimentalRaft(groups, 4)
	domainID := uuid.NewString()
	tx := graphTx(spaceID, domainID, 0)
	node, err := m.CreateNode(ctx, tx, domaingraph.NodeInput{Content: "raft node", Props: map[string]any{}})
	if err != nil {
		t.Fatalf("CreateNode() error = %v", err)
	}
	commit, err := m.CommitTransactionGraph(ctx, tx)
	if err != nil {
		t.Fatalf("CommitTransactionGraph() error = %v", err)
	}
	if commit.OperationCount != 1 || commit.CommittedRevision != 1 {
		t.Fatalf("commit=%#v", commit)
	}
	readTx := graphTx(spaceID, domainID, commit.CommittedRevision)
	readTx.Mode = sessionmodel.TransactionModeReadOnly
	got, err := m.GetNode(ctx, readTx, node.ID.String())
	if err != nil {
		t.Fatalf("GetNode() error = %v", err)
	}
	if got.Content != "raft node" {
		t.Fatalf("node content=%q want raft node", got.Content)
	}
	readDiag := group.ReadDiagnostics()
	if readDiag.ReadIndexAttempts < 1 || readDiag.ReadIndexSuccesses < 1 || readDiag.ReadIndexFailures != 0 || readDiag.LastReadIndex == 0 || readDiag.LastAppliedWaitSuccess != readDiag.LastReadIndex {
		t.Fatalf("ReadDiagnostics()=%#v", readDiag)
	}
	req := raftReadRequest("get_node", readTx)
	req.ID = node.ID.String()
	payload, _ := json.Marshal(req)
	resPayload, err := m.ExecuteLocalRaftGraphRead(ctx, spaceID, payload)
	if err != nil {
		t.Fatalf("ExecuteLocalRaftGraphRead(get_node) error = %v", err)
	}
	var readRes raftGraphNodeResponse
	if err := json.Unmarshal(resPayload, &readRes); err != nil {
		t.Fatal(err)
	}
	if readRes.Read == nil || !readRes.Read.Strong || readRes.Read.ReadIndex == 0 || readRes.Read.LeaderNodeID != 1 {
		t.Fatalf("forwarded read metadata=%#v", readRes.Read)
	}
	req.ID = uuid.NewString()
	payload, _ = json.Marshal(req)
	if _, err := m.ExecuteLocalRaftGraphRead(ctx, spaceID, payload); status.Code(err) != codes.NotFound {
		t.Fatalf("ExecuteLocalRaftGraphRead(missing node) code=%v err=%v; want NotFound", status.Code(err), err)
	}
}

func TestReadOnlyTransactionUsesLinearizableHistoricalSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m := NewModule()
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	router := consensus.NewLocalMessageRouter()
	transport := consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(nodeID consensus.NodeID) (consensus.MessageSender, bool) { return router, true })}
	groups, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{NodeID: 1, PeerNodeIDs: []consensus.NodeID{1}, PartitionCount: 4, Transport: transport, StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() }, Partition: func(uint32) consensus.StateMachine { return RaftStateMachine{Module: m, PartitionCount: 4} }}, ElectionTick: 5, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("StartMultiGroup() error = %v", err)
	}
	defer groups.Stop()
	for _, g := range groups.Groups() {
		router.Register(g)
	}
	spaceID := uuid.NewString()
	probe, err := m.buildGraphCommitRaftCommand(graphCommitRecord{SpaceID: spaceID}, 4, "f3-leader-check")
	if err != nil {
		t.Fatalf("buildGraphCommitRaftCommand() error = %v", err)
	}
	group, ok := groups.Group(consensus.PartitionGroupID(probe.PartitionID))
	if !ok {
		t.Fatalf("partition group not found")
	}
	if err := consensus.TickUntil(ctx, 10*time.Millisecond, groups.Tick, func() bool { return group.Leader() == 1 }); err != nil {
		t.Fatalf("leader not elected: %v", err)
	}
	m.EnableExperimentalRaft(groups, 4)
	domainID := uuid.NewString()
	firstTx := graphTx(spaceID, domainID, 0)
	first, err := m.CreateNode(ctx, firstTx, domaingraph.NodeInput{Content: "revision 1", Props: map[string]any{}})
	if err != nil {
		t.Fatalf("CreateNode(first) error = %v", err)
	}
	firstCommit, err := m.CommitTransactionGraph(ctx, firstTx)
	if err != nil {
		t.Fatalf("CommitTransactionGraph(first) error = %v", err)
	}
	if firstCommit.CommittedRevision != 1 {
		t.Fatalf("first committed revision=%d want 1", firstCommit.CommittedRevision)
	}

	readOnly := graphTx(spaceID, domainID, firstCommit.CommittedRevision)
	readOnly.Mode = sessionmodel.TransactionModeReadOnly
	if _, err := m.GetNode(ctx, readOnly, first.ID.String()); err != nil {
		t.Fatalf("GetNode(first through read-only tx) error = %v", err)
	}

	secondTx := graphTx(spaceID, domainID, firstCommit.CommittedRevision)
	second, err := m.CreateNode(ctx, secondTx, domaingraph.NodeInput{Content: "revision 2", Props: map[string]any{}})
	if err != nil {
		t.Fatalf("CreateNode(second) error = %v", err)
	}
	secondCommit, err := m.CommitTransactionGraph(ctx, secondTx)
	if err != nil {
		t.Fatalf("CommitTransactionGraph(second) error = %v", err)
	}
	if secondCommit.CommittedRevision != 2 {
		t.Fatalf("second committed revision=%d want 2", secondCommit.CommittedRevision)
	}

	if _, err := m.GetNode(ctx, readOnly, second.ID.String()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("read-only transaction GetNode(second) error = %v, want ErrNotFound for post-snapshot commit", err)
	}
	got, err := m.GetNode(ctx, readOnly, first.ID.String())
	if err != nil {
		t.Fatalf("read-only transaction GetNode(first after newer commit) error = %v", err)
	}
	if got.Content != "revision 1" {
		t.Fatalf("read-only snapshot content=%q want revision 1", got.Content)
	}
	futureBase := readOnly
	futureBase.ID = uuid.NewString()
	futureBase.BaseRevision = secondCommit.CommittedRevision + 1
	if _, err := m.GetNode(ctx, futureBase, first.ID.String()); status.Code(err) != codes.Unavailable {
		t.Fatalf("future-base read-only transaction code=%v err=%v; want Unavailable", status.Code(err), err)
	}
	readDiag := group.ReadDiagnostics()
	if readDiag.ReadIndexAttempts < 3 || readDiag.ReadIndexSuccesses < 3 || readDiag.ReadIndexFailures != 0 {
		t.Fatalf("ReadDiagnostics()=%#v", readDiag)
	}
}

func TestExecuteLocalRaftGraphReadChildrenAndParent(t *testing.T) {
	ctx := context.Background()
	m := NewModule()
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	spaceID := uuid.NewString()
	domainID := uuid.NewString()
	tx := graphTx(spaceID, domainID, 0)
	parent, err := m.CreateNode(ctx, tx, domaingraph.NodeInput{Content: "parent", Props: map[string]any{}})
	if err != nil {
		t.Fatalf("CreateNode(parent) error = %v", err)
	}
	child, err := m.CreateNode(ctx, tx, domaingraph.NodeInput{Content: "child", Props: map[string]any{}})
	if err != nil {
		t.Fatalf("CreateNode(child) error = %v", err)
	}
	blobID := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	if _, err := m.CreateNode(ctx, tx, domaingraph.NodeInput{BlobID: blobID}); err != nil {
		t.Fatalf("CreateNode(blob) error = %v", err)
	}
	edge, err := m.CreateEdge(ctx, tx, domaingraph.EdgeInput{FromNodeID: parent.ID.String(), ToNodeID: child.ID.String(), Labels: []string{"contains"}, Properties: map[string]any{"order": 1000}})
	if err != nil {
		t.Fatalf("CreateEdge() error = %v", err)
	}
	if _, err := m.CommitTransactionGraph(ctx, tx); err != nil {
		t.Fatalf("CommitTransactionGraph() error = %v", err)
	}
	readTx := graphTx(spaceID, domainID, 1)
	req := raftReadRequest("list_children", readTx)
	req.ID = parent.ID.String()
	mismatchReq := req
	mismatchReq.SpaceID = uuid.NewString()
	mismatchPayload, _ := json.Marshal(mismatchReq)
	if _, err := m.ExecuteLocalRaftGraphRead(ctx, spaceID, mismatchPayload); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ExecuteLocalRaftGraphRead(space mismatch) code = %v, err=%v; want InvalidArgument", status.Code(err), err)
	}
	payload, _ := json.Marshal(req)
	resPayload, err := m.ExecuteLocalRaftGraphRead(ctx, spaceID, payload)
	if err != nil {
		t.Fatalf("ExecuteLocalRaftGraphRead(list_children) error = %v", err)
	}
	var children raftGraphEdgesResponse
	if err := json.Unmarshal(resPayload, &children); err != nil {
		t.Fatal(err)
	}
	if len(children.Edges) != 1 || children.Edges[0].ID != edge.ID {
		t.Fatalf("children=%#v want edge %s", children.Edges, edge.ID)
	}
	req = raftReadRequest("get_parent", readTx)
	req.ID = child.ID.String()
	payload, _ = json.Marshal(req)
	resPayload, err = m.ExecuteLocalRaftGraphRead(ctx, spaceID, payload)
	if err != nil {
		t.Fatalf("ExecuteLocalRaftGraphRead(get_parent) error = %v", err)
	}
	var parentRes raftGraphOptionalEdgeResponse
	if err := json.Unmarshal(resPayload, &parentRes); err != nil {
		t.Fatal(err)
	}
	if parentRes.Edge == nil || parentRes.Edge.ID != edge.ID {
		t.Fatalf("parent edge=%#v want %s", parentRes.Edge, edge.ID)
	}
	req = raftGraphReadRequest{Op: "blob_ref_count", SpaceID: spaceID, ID: blobID}
	payload, _ = json.Marshal(req)
	resPayload, err = m.ExecuteLocalRaftGraphRead(ctx, spaceID, payload)
	if err != nil {
		t.Fatalf("ExecuteLocalRaftGraphRead(blob_ref_count) error = %v", err)
	}
	var countRes raftGraphCountResponse
	if err := json.Unmarshal(resPayload, &countRes); err != nil {
		t.Fatal(err)
	}
	if countRes.Count != 1 {
		t.Fatalf("blob ref count=%d want 1", countRes.Count)
	}
}

func TestGraphRaftChangeJournalSurvivesSinkFailureAndRestart(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	spaceID := uuid.NewString()
	domainID := uuid.New()
	nodeID := uuid.New()
	m := newTestGraphRaftModule(t, ctx, dataDir)
	m.SetRaftApplyChangeSink(graphchange.SinkFunc(func(context.Context, graphchange.CommittedEvent) error {
		return errors.New("derived sink unavailable")
	}))
	record := graphCommitRecord{SpaceID: spaceID, DomainID: domainID.String(), PutNodes: []domaingraph.Node{{ID: nodeID, DomainID: domainID, Content: "journaled"}}, OperationCount: 1}
	cmd, err := m.buildGraphCommitRaftCommand(record, 64, "journaled-command")
	if err != nil {
		t.Fatalf("buildGraphCommitRaftCommand() error = %v", err)
	}
	if err := applyGraphRaftCommand(ctx, m, 1, cmd); err != nil {
		t.Fatalf("ApplyCommand() error = %v", err)
	}
	entries, err := m.graphChangeJournalEntries(ctx, cmd.PartitionID)
	if err != nil {
		t.Fatalf("graphChangeJournalEntries() error = %v", err)
	}
	if len(entries) != 1 || entries[0].Revision != 1 || entries[0].DomainID != domainID.String() {
		t.Fatalf("journal entries = %+v", entries)
	}

	restarted := newTestGraphRaftModule(t, ctx, dataDir)
	entries, err = restarted.graphChangeJournalEntries(ctx, cmd.PartitionID)
	if err != nil {
		t.Fatalf("reopened graphChangeJournalEntries() error = %v", err)
	}
	if len(entries) != 1 || entries[0].Revision != 1 {
		t.Fatalf("reopened journal entries = %+v", entries)
	}
}

func TestGraphRaftJournalCursorApplyIsMonotonic(t *testing.T) {
	ctx := context.Background()
	m := newTestGraphRaftModule(t, ctx, t.TempDir())
	spaceID := uuid.NewString()
	domainID := uuid.NewString()
	scope := graphchange.Scope{SpaceID: spaceID, DomainID: domainID}
	makeCommand := func(revision uint64, commandID string) consensus.RaftCommand {
		payload, err := json.Marshal(graphChangeJournalCursorRecord{Consumer: "semantic-dirty-events", SpaceID: spaceID, DomainID: domainID, Revision: revision})
		if err != nil {
			t.Fatalf("marshal cursor: %v", err)
		}
		cmd, err := consensus.NewSpaceCommand(domainspace.SpaceID(uuid.MustParse(spaceID)), 64, recordTypeGraphJournalCursor, payload, commandID)
		if err != nil {
			t.Fatalf("NewSpaceCommand() error = %v", err)
		}
		return cmd
	}
	if err := applyGraphRaftCommand(ctx, m, 1, makeCommand(7, "cursor-7")); err != nil {
		t.Fatalf("apply cursor 7: %v", err)
	}
	if err := applyGraphRaftCommand(ctx, m, 2, makeCommand(3, "cursor-3")); err != nil {
		t.Fatalf("apply cursor 3: %v", err)
	}
	key := "semantic-dirty-events\x00" + scope.SpaceID + "\x00" + scope.DomainID
	cursor, ok := m.graphJournalCursors[key]
	if !ok || cursor.Revision != 7 {
		t.Fatalf("cursor = %+v, ok=%v; want revision 7", cursor, ok)
	}
}

func TestGraphRaftDedupeSurvivesRestart(t *testing.T) {
	fixture := newGraphRaftDedupeFixture(t, "durable", "durable-command")
	fixture.applyDuplicate(t, "after restart")
	fixture.requireRevision(t, 1)
}

func TestGraphRaftDedupeToleratesMissingMarkerWhenEffectsAlreadyApplied(t *testing.T) {
	fixture := newGraphRaftDedupeFixture(t, "durable-missing-marker", "missing-marker-command")
	if err := os.Remove(fixture.firstModule.raftAppliedCommandsPath()); err != nil {
		t.Fatalf("remove raft applied marker: %v", err)
	}
	fixture.applyDuplicate(t, "with missing marker")
	fixture.requireRevision(t, 1)
	fixture.requireAppliedMarkerContains(t)
}

type graphRaftDedupeFixture struct {
	ctx         context.Context
	dataDir     string
	spaceID     string
	commandID   string
	command     consensus.RaftCommand
	firstModule *Module
	lastModule  *Module
}

func newGraphRaftDedupeFixture(t *testing.T, content, commandID string) *graphRaftDedupeFixture {
	t.Helper()
	ctx := context.Background()
	spaceID := uuid.NewString()
	record := graphCommitRecord{
		SpaceID:        spaceID,
		BaseRevision:   0,
		PutNodes:       []domaingraph.Node{{ID: uuid.New(), DomainID: uuid.New(), Content: content}},
		OperationCount: 1,
	}
	dataDir := t.TempDir()
	m := newTestGraphRaftModule(t, ctx, dataDir)
	cmd, err := m.buildGraphCommitRaftCommand(record, 64, commandID)
	if err != nil {
		t.Fatalf("buildGraphCommitRaftCommand() error = %v", err)
	}
	if err := applyGraphRaftCommand(ctx, m, 1, cmd); err != nil {
		t.Fatalf("first ApplyCommand() error = %v", err)
	}
	return &graphRaftDedupeFixture{ctx: ctx, dataDir: dataDir, spaceID: spaceID, commandID: commandID, command: cmd, firstModule: m, lastModule: m}
}

func (f *graphRaftDedupeFixture) applyDuplicate(t *testing.T, label string) {
	t.Helper()
	m := newTestGraphRaftModule(t, f.ctx, f.dataDir)
	if err := applyGraphRaftCommand(f.ctx, m, 2, f.command); err != nil {
		t.Fatalf("duplicate ApplyCommand() %s error = %v", label, err)
	}
	f.lastModule = m
}

func (f *graphRaftDedupeFixture) requireRevision(t *testing.T, want int64) {
	t.Helper()
	if rev, err := f.lastModule.CurrentRevision(f.ctx, f.spaceID); err != nil || rev != want {
		t.Fatalf("CurrentRevision() = %d, %v; want %d", rev, err, want)
	}
}

func (f *graphRaftDedupeFixture) requireAppliedMarkerContains(t *testing.T) {
	t.Helper()
	data, err := os.ReadFile(f.lastModule.raftAppliedCommandsPath())
	if err != nil {
		t.Fatalf("read repaired marker: %v", err)
	}
	if !strings.Contains(string(data), f.commandID) {
		t.Fatalf("repaired marker does not include command: %s", string(data))
	}
}

func TestGraphRaftReplaySkipsSupersededStaleCommit(t *testing.T) {
	ctx, m, spaceID, domainID, nodeID, currentNode, cmd := supersededGraphCommitFixture(t, "graph-commit-stale-replay")
	if err := applyGraphRaftCommandReplay(ctx, m, 2, cmd); err != nil {
		t.Fatalf("stale replay ApplyCommand() error = %v", err)
	}
	store, err := m.store(ctx, spaceID, domainID.String())
	if err != nil {
		t.Fatalf("store() error = %v", err)
	}
	got, err := store.GetNode(ctx, nodeID)
	if err != nil {
		t.Fatalf("GetNode() error = %v", err)
	}
	if got.Content != currentNode.Content || !got.UpdatedAt.Equal(currentNode.UpdatedAt) {
		t.Fatalf("stale replay changed node: %+v want %+v", got, currentNode)
	}
	if rev, err := m.CurrentRevision(ctx, spaceID); err != nil || rev != 1 {
		t.Fatalf("CurrentRevision() = %d, %v; want 1", rev, err)
	}
	data, err := os.ReadFile(m.raftAppliedCommandsPath())
	if err != nil {
		t.Fatalf("read applied commands: %v", err)
	}
	if !strings.Contains(string(data), cmd.CommandID) {
		t.Fatalf("applied commands missing stale replay marker: %s", string(data))
	}
}

func TestGraphRaftLiveSupersededStaleCommitStillConflicts(t *testing.T) {
	ctx, m, _, _, _, _, cmd := supersededGraphCommitFixture(t, "graph-commit-stale-live")
	if err := applyGraphRaftCommand(ctx, m, 2, cmd); !errors.Is(err, ErrConflict) {
		t.Fatalf("live stale ApplyCommand() error = %v, want ErrConflict", err)
	}
}

func TestGraphRaftRevisionFenceRejectionDoesNotPoisonCommandID(t *testing.T) {
	ctx := context.Background()
	m := newTestGraphRaftModule(t, ctx, t.TempDir())
	spaceID := uuid.NewString()
	domainID := uuid.New()
	seed := domaingraph.Node{ID: uuid.New(), DomainID: domaingraph.DomainID(domainID), Content: "seed"}
	if _, _, _, err := m.applyGraphCommitRecord(ctx, graphCommitRecord{SpaceID: spaceID, DomainID: domainID.String(), PutNodes: []domaingraph.Node{seed}, OperationCount: 1}); err != nil {
		t.Fatalf("seed graph commit: %v", err)
	}

	commandID := "graph-commit-revision-fence-retry"
	node := domaingraph.Node{ID: uuid.New(), DomainID: domaingraph.DomainID(domainID), Content: "retryable"}
	staleRecord := graphCommitRecord{SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 0, RevisionFences: []graphstorage.RevisionFence{{Kind: "domain", ID: domainID, Revision: 0}}, PutNodes: []domaingraph.Node{node}, OperationCount: 1}
	staleCommand, err := m.buildGraphCommitRaftCommand(staleRecord, 64, commandID)
	if err != nil {
		t.Fatalf("build stale graph command: %v", err)
	}
	if err := m.applyGraphRaftCommand(ctx, consensus.ApplyContext{RaftIndex: 2, RaftTerm: 1}, staleCommand, 64); !errors.Is(err, ErrRevisionFenceConflict) {
		t.Fatalf("stale ApplyCommand() error = %v, want ErrRevisionFenceConflict", err)
	}
	if _, ok := m.raftAppliedCommands[commandID]; ok {
		t.Fatal("revision-fence rejection was marked as applied")
	}

	retryRecord := staleRecord
	retryRecord.BaseRevision = 1
	retryRecord.RevisionFences = []graphstorage.RevisionFence{{Kind: "domain", ID: domainID, Revision: 1}}
	retryCommand, err := m.buildGraphCommitRaftCommand(retryRecord, 64, commandID)
	if err != nil {
		t.Fatalf("build retry graph command: %v", err)
	}
	if err := m.applyGraphRaftCommand(ctx, consensus.ApplyContext{RaftIndex: 3, RaftTerm: 1}, retryCommand, 64); err != nil {
		t.Fatalf("retry ApplyCommand() error = %v", err)
	}
	store, err := m.store(ctx, spaceID, domainID.String())
	if err != nil {
		t.Fatalf("store() error = %v", err)
	}
	if _, err := store.GetNode(ctx, node.ID); err != nil {
		t.Fatalf("retry node was not committed: %v", err)
	}
}

func supersededGraphCommitFixture(t *testing.T, commandID string) (context.Context, *Module, string, uuid.UUID, uuid.UUID, domaingraph.Node, consensus.RaftCommand) {
	t.Helper()
	ctx := context.Background()
	m := newTestGraphRaftModule(t, ctx, t.TempDir())
	spaceID := uuid.NewString()
	domainID := uuid.New()
	nodeID := uuid.New()
	createdAt := time.Date(2026, 10, 10, 21, 19, 4, 0, time.UTC)
	staleNode := domaingraph.Node{ID: nodeID, DomainID: domainID, Content: "old", CreatedAt: createdAt, UpdatedAt: createdAt}
	currentNode := staleNode
	currentNode.Content = "newer"
	currentNode.UpdatedAt = createdAt.Add(time.Minute)
	if _, _, _, err := m.applyGraphCommitRecord(ctx, graphCommitRecord{SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 0, PutNodes: []domaingraph.Node{currentNode}, OperationCount: 1}); err != nil {
		t.Fatalf("seed current graph state: %v", err)
	}
	cmd, err := m.buildGraphCommitRaftCommand(graphCommitRecord{SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 0, PutNodes: []domaingraph.Node{staleNode}, OperationCount: 1}, 64, commandID)
	if err != nil {
		t.Fatalf("buildGraphCommitRaftCommand() error = %v", err)
	}
	return ctx, m, spaceID, domainID, nodeID, currentNode, cmd
}

func newTestGraphRaftModule(t *testing.T, ctx context.Context, dataDir string) *Module {
	t.Helper()
	m := NewModule()
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: dataDir}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init graph module failed: %v", result.Error)
	}
	return m
}

func applyGraphRaftCommand(ctx context.Context, m *Module, index uint64, cmd consensus.RaftCommand) error {
	return (RaftStateMachine{Module: m, PartitionCount: 64}).ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: index, RaftTerm: 1}, cmd)
}

func applyGraphRaftCommandReplay(ctx context.Context, m *Module, index uint64, cmd consensus.RaftCommand) error {
	return (RaftStateMachine{Module: m, PartitionCount: 64}).ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: index, RaftTerm: 1, Replay: true}, cmd)
}

func TestGraphRaftStateMachineRejectsSpaceMismatch(t *testing.T) {
	ctx := context.Background()
	m := NewModule()
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	record := graphCommitRecord{SpaceID: uuid.NewString(), BaseRevision: 0, PutNodes: []domaingraph.Node{{ID: uuid.New(), DomainID: uuid.New(), Content: "bad"}}, OperationCount: 1}
	cmd, err := m.buildGraphCommitRaftCommand(record, 64, "mismatch")
	if err != nil {
		t.Fatalf("buildGraphCommitRaftCommand() error = %v", err)
	}
	record.SpaceID = uuid.NewString()
	cmd.Payload, err = json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := (RaftStateMachine{Module: m, PartitionCount: 64}).ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 1, RaftTerm: 1}, cmd); err == nil {
		t.Fatal("ApplyCommand() error = nil, want space mismatch error")
	}
}

func TestGraphRaftStateMachineDedupesCommandID(t *testing.T) {
	ctx := context.Background()
	m := NewModule()
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	spaceID := uuid.NewString()
	domainID := uuid.New()
	nodeID := uuid.New()
	record := graphCommitRecord{SpaceID: spaceID, BaseRevision: 0, PutNodes: []domaingraph.Node{{ID: nodeID, DomainID: domainID, Content: "deduped"}}, OperationCount: 1}
	cmd, err := m.buildGraphCommitRaftCommand(record, 64, "same-command")
	if err != nil {
		t.Fatalf("buildGraphCommitRaftCommand() error = %v", err)
	}
	sm := RaftStateMachine{Module: m, PartitionCount: 64}
	if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 1, RaftTerm: 1}, cmd); err != nil {
		t.Fatalf("first ApplyCommand() error = %v", err)
	}
	if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 2, RaftTerm: 1}, cmd); err != nil {
		t.Fatalf("duplicate ApplyCommand() error = %v", err)
	}
	if rev, err := m.CurrentRevision(ctx, spaceID); err != nil || rev != 1 {
		t.Fatalf("CurrentRevision() = %d, %v; want 1", rev, err)
	}
}

func TestGraphMutationsFailClosedWhenLocalWritesRejected(t *testing.T) {
	ctx := context.Background()
	m := NewModule()
	host := &denyingLocalWriteHost{Host: daemonruntime.Host{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}}
	if result := m.Init(ctx, host); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	tx := graphTx(uuid.NewString(), uuid.NewString(), 0)
	if _, err := m.CreateNode(ctx, tx, domaingraph.NodeInput{Content: "blocked", Props: map[string]any{}}); status.Code(err) != codes.Unavailable {
		t.Fatalf("CreateNode() code = %v, err=%v; want Unavailable", status.Code(err), err)
	}
}

func TestGraphRaftOperationsFailClosedWithoutLeader(t *testing.T) {
	ctx := context.Background()
	m := NewModule()
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	spaceID := uuid.NewString()
	domainID := uuid.NewString()
	seedTx := graphTx(spaceID, domainID, 0)
	seed, err := m.CreateNode(ctx, seedTx, domaingraph.NodeInput{Content: "stale-local", Props: map[string]any{}})
	if err != nil {
		t.Fatalf("seed CreateNode() error = %v", err)
	}
	if _, err := m.CommitTransactionGraph(ctx, seedTx); err != nil {
		t.Fatalf("seed CommitTransactionGraph() error = %v", err)
	}
	router := consensus.NewLocalMessageRouter()
	groups, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{NodeID: 1, PeerNodeIDs: []consensus.NodeID{1}, PartitionCount: 4, Transport: consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(nodeID consensus.NodeID) (consensus.MessageSender, bool) { return router, true })}, StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() }, Partition: func(uint32) consensus.StateMachine { return RaftStateMachine{Module: m, PartitionCount: 4} }}, ElectionTick: 10, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("StartMultiGroup() error = %v", err)
	}
	defer groups.Stop()
	for _, g := range groups.Groups() {
		router.Register(g)
	}
	m.EnableExperimentalRaft(groups, 4)
	readTx := graphTx(spaceID, domainID, 1)
	if _, err := m.GetNode(ctx, readTx, seed.ID.String()); status.Code(err) != codes.Unavailable {
		t.Fatalf("GetNode() code = %v, err=%v; want Unavailable", status.Code(err), err)
	}
	if _, err := m.CurrentRevision(ctx, spaceID); status.Code(err) != codes.Unavailable {
		t.Fatalf("CurrentRevision() code = %v, err=%v; want Unavailable", status.Code(err), err)
	}
	if _, err := m.CreateEdge(ctx, readTx, domaingraph.EdgeInput{FromNodeID: seed.ID.String(), ToNodeID: uuid.NewString(), Labels: []string{"contains"}}); status.Code(err) != codes.Unavailable {
		t.Fatalf("CreateEdge() code = %v, err=%v; want Unavailable", status.Code(err), err)
	}
}

func TestGraphRaftCommitReplicatesAcrossThreeNodes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	peers := []consensus.NodeID{1, 2, 3}
	routers := map[consensus.NodeID]*consensus.LocalMessageRouter{1: consensus.NewLocalMessageRouter(), 2: consensus.NewLocalMessageRouter(), 3: consensus.NewLocalMessageRouter()}
	transport := consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(nodeID consensus.NodeID) (consensus.MessageSender, bool) { r, ok := routers[nodeID]; return r, ok })}
	modules := map[consensus.NodeID]*Module{}
	groupsByNode := map[consensus.NodeID]*consensus.MultiGroup{}
	partitionCount := uint32(4)
	for _, nodeID := range peers {
		m := NewModule()
		if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
			t.Fatalf("init node %d failed: %v", nodeID, result.Error)
		}
		modules[nodeID] = m
		mg, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{NodeID: nodeID, PeerNodeIDs: peers, PartitionCount: partitionCount, Transport: transport, StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() }, Partition: func(uint32) consensus.StateMachine {
			return RaftStateMachine{Module: m, PartitionCount: partitionCount}
		}}, ElectionTick: 5, HeartbeatTick: 1})
		if err != nil {
			t.Fatalf("StartMultiGroup(%d) error = %v", nodeID, err)
		}
		groupsByNode[nodeID] = mg
		m.EnableExperimentalRaft(mg, partitionCount)
		for _, g := range mg.Groups() {
			for _, router := range routers {
				router.Register(g)
			}
		}
	}
	defer func() {
		for _, mg := range groupsByNode {
			mg.Stop()
		}
	}()
	stopTick := make(chan struct{})
	defer close(stopTick)
	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopTick:
				return
			case <-ticker.C:
				for _, mg := range groupsByNode {
					mg.Tick()
				}
			}
		}
	}()
	spaceID := uuid.NewString()
	probe, err := modules[1].buildGraphCommitRaftCommand(graphCommitRecord{SpaceID: spaceID}, partitionCount, "probe")
	if err != nil {
		t.Fatalf("build probe command: %v", err)
	}
	if err := consensus.TickUntil(ctx, 20*time.Millisecond, func() {
		for _, mg := range groupsByNode {
			mg.Tick()
		}
	}, func() bool {
		leaders := map[consensus.NodeID]int{}
		for _, mg := range groupsByNode {
			if g, ok := mg.Group(consensus.PartitionGroupID(probe.PartitionID)); ok && g.Leader() != 0 {
				leaders[g.Leader()]++
			}
		}
		for _, count := range leaders {
			if count >= 2 {
				return true
			}
		}
		return false
	}); err != nil {
		t.Fatalf("leader not elected: %v", err)
	}
	writer := consensus.NodeID(0)
	for _, mg := range groupsByNode {
		if g, ok := mg.Group(consensus.PartitionGroupID(probe.PartitionID)); ok && g.Leader() != 0 {
			writer = g.Leader()
			break
		}
	}
	if writer == 0 {
		t.Fatal("partition leader not found")
	}
	nonWriter := consensus.NodeID(0)
	for _, peer := range peers {
		if peer != writer {
			nonWriter = peer
			break
		}
	}
	if nonWriter == 0 {
		t.Fatal("non-leader node not found")
	}
	domainID := uuid.NewString()
	nonLeaderTx := graphTx(spaceID, domainID, 0)
	nonLeaderNode := domaingraph.Node{ID: uuid.New(), DomainID: uuid.MustParse(domainID), Content: "unsafe", Props: map[string]any{}}
	modules[nonWriter].mu.Lock()
	modules[nonWriter].overlay(nonLeaderTx.ID).putNodes[nonLeaderNode.ID] = nonLeaderNode
	modules[nonWriter].overlays[nonLeaderTx.ID].opCount++
	modules[nonWriter].mu.Unlock()
	if _, _, err := modules[nonWriter].ListNodes(ctx, nonLeaderTx, 0, ""); err != nil {
		t.Fatalf("non-leader read-write ListNodes() error = %v", err)
	}
	if _, err := modules[nonWriter].CommitTransactionGraph(ctx, nonLeaderTx); err != nil {
		t.Fatalf("non-leader CommitTransactionGraph() error = %v", err)
	}
	if modules[nonWriter].overlays[nonLeaderTx.ID] != nil {
		t.Fatal("non-leader commit should delete transaction overlay after follower proposal is applied")
	}
	readNonLeaderTx := graphTx(spaceID, domainID, 1)
	for id, m := range modules {
		if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
			_, err := m.GetNode(ctx, readNonLeaderTx, nonLeaderNode.ID.String())
			return err == nil
		}); err != nil {
			t.Fatalf("node %d did not apply non-leader commit: %v", id, err)
		}
	}
	tx := graphTx(spaceID, domainID, 0)
	node, err := modules[writer].CreateNode(ctx, tx, domaingraph.NodeInput{Content: "replicated", Props: map[string]any{}})
	if err != nil {
		t.Fatalf("CreateNode() error = %v", err)
	}
	if _, err := modules[writer].CommitTransactionGraph(ctx, tx); err != nil {
		t.Fatalf("CommitTransactionGraph() error = %v", err)
	}
	readTx := graphTx(spaceID, domainID, 1)
	for id, m := range modules {
		if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
			got, err := m.node(ctx, readTx, node.ID)
			return err == nil && got.Content == "replicated"
		}); err != nil {
			t.Fatalf("node %d did not apply replicated graph commit: %v", id, err)
		}
	}
}

func TestGraphRaftCommitSurvivesLeaderFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	peers := []consensus.NodeID{1, 2, 3}
	routers := map[consensus.NodeID]*consensus.LocalMessageRouter{1: consensus.NewLocalMessageRouter(), 2: consensus.NewLocalMessageRouter(), 3: consensus.NewLocalMessageRouter()}
	transport := consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(nodeID consensus.NodeID) (consensus.MessageSender, bool) { r, ok := routers[nodeID]; return r, ok })}
	modules := map[consensus.NodeID]*Module{}
	groupsByNode := map[consensus.NodeID]*consensus.MultiGroup{}
	var raftSinkMu sync.Mutex
	raftSinkCalls := map[consensus.NodeID]int{}
	partitionCount := uint32(4)
	for _, nodeID := range peers {
		nodeID := nodeID
		m := NewModule()
		if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
			t.Fatalf("init node %d failed: %v", nodeID, result.Error)
		}
		modules[nodeID] = m
		m.SetRaftApplyChangeSink(graphchange.SinkFunc(func(context.Context, graphchange.CommittedEvent) error {
			raftSinkMu.Lock()
			raftSinkCalls[nodeID]++
			raftSinkMu.Unlock()
			return nil
		}))
		mg, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{NodeID: nodeID, PeerNodeIDs: peers, PartitionCount: partitionCount, Transport: transport, StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() }, Partition: func(uint32) consensus.StateMachine {
			return RaftStateMachine{Module: m, PartitionCount: partitionCount}
		}}, ElectionTick: 5, HeartbeatTick: 1})
		if err != nil {
			t.Fatalf("StartMultiGroup(%d) error = %v", nodeID, err)
		}
		groupsByNode[nodeID] = mg
		m.EnableExperimentalRaft(mg, partitionCount)
		for _, g := range mg.Groups() {
			for _, router := range routers {
				router.Register(g)
			}
		}
	}
	defer func() {
		for _, mg := range groupsByNode {
			mg.Stop()
		}
	}()
	active := map[consensus.NodeID]bool{1: true, 2: true, 3: true}
	var activeMu sync.RWMutex
	isActive := func(id consensus.NodeID) bool {
		activeMu.RLock()
		defer activeMu.RUnlock()
		return active[id]
	}
	tickActive := func() {
		for id, mg := range groupsByNode {
			if isActive(id) {
				mg.Tick()
			}
		}
	}
	stopTick := make(chan struct{})
	defer close(stopTick)
	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopTick:
				return
			case <-ticker.C:
				tickActive()
			}
		}
	}()
	spaceID := uuid.NewString()
	probe, err := modules[1].buildGraphCommitRaftCommand(graphCommitRecord{SpaceID: spaceID}, partitionCount, "failover-probe")
	if err != nil {
		t.Fatal(err)
	}
	leaderForPartition := func() consensus.NodeID {
		counts := map[consensus.NodeID]int{}
		for id, mg := range groupsByNode {
			if !isActive(id) {
				continue
			}
			if g, ok := mg.Group(consensus.PartitionGroupID(probe.PartitionID)); ok && g.Leader() != 0 {
				counts[g.Leader()]++
			}
		}
		for leader, count := range counts {
			if isActive(leader) && count >= 2 {
				return leader
			}
		}
		return 0
	}
	if err := consensus.TickUntil(ctx, 20*time.Millisecond, tickActive, func() bool { return leaderForPartition() != 0 }); err != nil {
		t.Fatalf("initial leader not elected: %v", err)
	}
	oldLeader := leaderForPartition()
	idempotencyDomainID := uuid.NewString()
	principalID := uuid.NewString()
	idempotencyNodeID := uuid.NewString()
	firstTx := idempotencyGraphTx(spaceID, idempotencyDomainID, principalID, 0, "failover-capture")
	firstTx.RetainIdempotencyUntilAcknowledged = true
	if _, err := modules[oldLeader].UpsertNode(ctx, firstTx, domaingraph.NodeInput{NodeID: idempotencyNodeID, Content: "before failover"}); err != nil {
		t.Fatalf("UpsertNode() before failover error = %v", err)
	}
	firstCommit, err := modules[oldLeader].CommitTransactionGraph(ctx, firstTx)
	if err != nil {
		t.Fatalf("idempotent commit before failover error = %v", err)
	}
	for id, m := range modules {
		if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
			_, found, err := m.lookupIdempotentCommitLocal(ctx, principalID, spaceID, idempotencyDomainID, "failover-capture")
			if err != nil || !found {
				return false
			}
			store, err := m.store(ctx, spaceID, idempotencyDomainID)
			if err != nil {
				return false
			}
			batches, err := store.CommittedChangeBatches(ctx, 0)
			return err == nil && store.VisibleWatermark() == 1 && len(batches) == 1 && batches[0].Revision == 1
		}); err != nil {
			t.Fatalf("node %d did not apply complete transaction/journal state before failover: %v", id, err)
		}
	}
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		raftSinkMu.Lock()
		defer raftSinkMu.Unlock()
		for _, id := range peers {
			if raftSinkCalls[id] != 1 {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("raft change sinks did not observe exactly one first commit: %v", err)
	}
	raftSinkMu.Lock()
	sinkCallsAfterFirstCommit := make(map[consensus.NodeID]int, len(raftSinkCalls))
	for _, id := range peers {
		sinkCallsAfterFirstCommit[id] = raftSinkCalls[id]
	}
	raftSinkMu.Unlock()
	activeMu.Lock()
	active[oldLeader] = false
	activeMu.Unlock()
	groupsByNode[oldLeader].Stop()
	for _, router := range routers {
		router.UnregisterNode(oldLeader)
	}
	if err := consensus.TickUntil(ctx, 20*time.Millisecond, tickActive, func() bool { l := leaderForPartition(); return l != 0 && l != oldLeader }); err != nil {
		t.Fatalf("new leader not elected after stopping %d: %v", oldLeader, err)
	}
	writer := leaderForPartition()
	if writer == 0 {
		t.Fatal("new partition leader not found")
	}
	retryTx := idempotencyGraphTx(spaceID, idempotencyDomainID, principalID, 1, "failover-capture")
	if _, err := modules[writer].UpsertNode(ctx, retryTx, domaingraph.NodeInput{NodeID: idempotencyNodeID, Content: "before failover"}); err != nil {
		t.Fatalf("UpsertNode() retry after failover error = %v", err)
	}
	replay, err := modules[writer].CommitTransactionGraph(ctx, retryTx)
	if err != nil {
		t.Fatalf("idempotent retry after failover error = %v", err)
	}
	if !replay.IdempotentReplay || replay.CommitID != firstCommit.CommitID || replay.CommittedRevision != firstCommit.CommittedRevision {
		t.Fatalf("failover replay = %#v, first = %#v", replay, firstCommit)
	}
	if revision, err := modules[writer].CurrentDomainRevision(ctx, spaceID, idempotencyDomainID); err != nil || revision != 1 {
		t.Fatalf("idempotency domain revision after failover replay = %d, %v; want 1", revision, err)
	}
	for id, module := range modules {
		if !isActive(id) {
			continue
		}
		store, err := module.store(ctx, spaceID, idempotencyDomainID)
		if err != nil {
			t.Fatal(err)
		}
		batches, err := store.CommittedChangeBatches(ctx, 0)
		if err != nil || store.VisibleWatermark() != 1 || len(batches) != 1 || batches[0].Revision != 1 {
			t.Fatalf("node %d transaction/journal state after failover replay: watermark=%d batches=%+v err=%v", id, store.VisibleWatermark(), batches, err)
		}
	}
	mismatchTx := idempotencyGraphTx(spaceID, idempotencyDomainID, principalID, 1, "failover-capture")
	if _, err := modules[writer].UpsertNode(ctx, mismatchTx, domaingraph.NodeInput{NodeID: idempotencyNodeID, Content: "different after failover"}); err != nil {
		t.Fatalf("UpsertNode() mismatch after failover error = %v", err)
	}
	if _, err := modules[writer].CommitTransactionGraph(ctx, mismatchTx); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("idempotency mismatch after failover error = %v, want ErrIdempotencyConflict", err)
	}
	if err := modules[writer].AcknowledgeIdempotentCommit(ctx, principalID, spaceID, idempotencyDomainID, "failover-capture", firstCommit.CommitID); err != nil {
		t.Fatalf("AcknowledgeIdempotentCommit() error = %v", err)
	}
	for id, module := range modules {
		if !isActive(id) {
			continue
		}
		store, err := module.store(ctx, spaceID, idempotencyDomainID)
		if err != nil {
			t.Fatal(err)
		}
		if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
			record, found, err := store.GetIdempotencyRecord(ctx, principalID, "failover-capture")
			return err == nil && found && record.PublicationAcknowledged
		}); err != nil {
			t.Fatalf("node %d did not apply receipt acknowledgement: %v", id, err)
		}
	}
	raftSinkMu.Lock()
	for id, calls := range raftSinkCalls {
		if calls != sinkCallsAfterFirstCommit[id] {
			raftSinkMu.Unlock()
			t.Fatalf("node %d raft sink calls after replay/mismatch = %d, want %d", id, calls, sinkCallsAfterFirstCommit[id])
		}
	}
	raftSinkMu.Unlock()
	domainID := uuid.NewString()
	tx := graphTx(spaceID, domainID, 0)
	node, err := modules[writer].CreateNode(ctx, tx, domaingraph.NodeInput{Content: "after failover", Props: map[string]any{}})
	if err != nil {
		t.Fatalf("CreateNode() error = %v", err)
	}
	if _, err := modules[writer].CommitTransactionGraph(ctx, tx); err != nil {
		t.Fatalf("CommitTransactionGraph() after failover error = %v", err)
	}
	readTx := graphTx(spaceID, domainID, 1)
	for id, m := range modules {
		if !isActive(id) {
			continue
		}
		if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
			got, err := m.node(ctx, readTx, node.ID)
			return err == nil && got.Content == "after failover"
		}); err != nil {
			t.Fatalf("node %d did not apply post-failover commit: %v", id, err)
		}
	}
}

func TestGraphRaftStateMachinePromotesLegacyIdempotencyReceipt(t *testing.T) {
	ctx := context.Background()
	m := newTestGraphRaftModule(t, ctx, t.TempDir())
	spaceID := uuid.NewString()
	domainID := uuid.NewString()
	principalID := uuid.NewString()
	nodeID := domaingraph.NodeID(uuid.New())
	tx := idempotencyGraphTx(spaceID, domainID, principalID, 0, "legacy-receipt")
	commitRecord := graphCommitRecord{SpaceID: spaceID, DomainID: domainID, BaseRevision: 0, PutNodes: []domaingraph.Node{{ID: nodeID, DomainID: domaingraph.DomainID(uuid.MustParse(domainID)), Content: "first"}}, OperationCount: 1}
	idempotency, err := newGraphCommitIdempotency(tx, commitRecord)
	if err != nil {
		t.Fatal(err)
	}
	commitRecord.Idempotency = idempotency
	commitCommand, err := m.buildGraphCommitRaftCommand(commitRecord, 64, graphRaftCommandIDForRecord(ctx, tx.ID, commitRecord))
	if err != nil {
		t.Fatal(err)
	}
	stateMachine := RaftStateMachine{Module: m, PartitionCount: 64}
	if err := stateMachine.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 1, RaftTerm: 1}, commitCommand); err != nil {
		t.Fatal(err)
	}
	store, err := m.store(ctx, spaceID, domainID)
	if err != nil {
		t.Fatal(err)
	}
	record, found, err := store.GetIdempotencyRecord(ctx, principalID, "legacy-receipt")
	if err != nil || !found || record.RetainUntilAcknowledged {
		t.Fatalf("legacy receipt=%+v found=%v err=%v", record, found, err)
	}
	record.RetainUntilAcknowledged = true
	retainRecord := graphCommitRecord{SpaceID: spaceID, DomainID: domainID, IdempotencyRetention: &graphIdempotencyRetention{Scope: principalID, Key: "legacy-receipt", Digest: record.Digest, Metadata: record.Metadata, Record: record}}
	retainCommand, err := m.buildGraphCommitRaftCommand(retainRecord, 64, "retain-legacy-receipt")
	if err != nil {
		t.Fatal(err)
	}
	if err := stateMachine.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 2, RaftTerm: 1}, retainCommand); err != nil {
		t.Fatal(err)
	}
	promoted, found, err := store.GetIdempotencyRecord(ctx, principalID, "legacy-receipt")
	if err != nil || !found || !promoted.RetainUntilAcknowledged {
		t.Fatalf("promoted receipt=%+v found=%v err=%v", promoted, found, err)
	}
}

func TestGraphRaftStateMachineTreatsIdempotencyMismatchAsDurableNoop(t *testing.T) {
	ctx := context.Background()
	m := newTestGraphRaftModule(t, ctx, t.TempDir())
	spaceID := uuid.NewString()
	domainID := uuid.NewString()
	principalID := uuid.NewString()
	nodeID := domaingraph.NodeID(uuid.New())
	firstTx := idempotencyGraphTx(spaceID, domainID, principalID, 0, "raft-mismatch")
	firstRecord := graphCommitRecord{SpaceID: spaceID, DomainID: domainID, BaseRevision: 0, PutNodes: []domaingraph.Node{{ID: nodeID, DomainID: domaingraph.DomainID(uuid.MustParse(domainID)), Content: "first"}}, OperationCount: 1}
	firstIdempotency, err := newGraphCommitIdempotency(firstTx, firstRecord)
	if err != nil {
		t.Fatal(err)
	}
	firstRecord.Idempotency = firstIdempotency
	firstCommand, err := m.buildGraphCommitRaftCommand(firstRecord, 64, graphRaftCommandIDForRecord(ctx, firstTx.ID, firstRecord))
	if err != nil {
		t.Fatal(err)
	}
	if err := (RaftStateMachine{Module: m, PartitionCount: 64}).ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 1, RaftTerm: 1}, firstCommand); err != nil {
		t.Fatal(err)
	}

	secondTx := idempotencyGraphTx(spaceID, domainID, principalID, 0, "raft-mismatch")
	secondRecord := graphCommitRecord{SpaceID: spaceID, DomainID: domainID, BaseRevision: 0, PutNodes: []domaingraph.Node{{ID: nodeID, DomainID: domaingraph.DomainID(uuid.MustParse(domainID)), Content: "different"}}, OperationCount: 1}
	secondIdempotency, err := newGraphCommitIdempotency(secondTx, secondRecord)
	if err != nil {
		t.Fatal(err)
	}
	secondRecord.Idempotency = secondIdempotency
	secondCommand, err := m.buildGraphCommitRaftCommand(secondRecord, 64, graphRaftCommandIDForRecord(ctx, secondTx.ID, secondRecord))
	if err != nil {
		t.Fatal(err)
	}
	if err := (RaftStateMachine{Module: m, PartitionCount: 64}).ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 2, RaftTerm: 1}, secondCommand); err != nil {
		t.Fatalf("idempotency mismatch apply error = %v, want durable no-op", err)
	}
	if _, ok := m.raftAppliedCommands[secondCommand.CommandID]; !ok {
		t.Fatal("idempotency mismatch command was not durably marked applied")
	}
	if revision, err := m.CurrentDomainRevision(ctx, spaceID, domainID); err != nil || revision != 1 {
		t.Fatalf("revision after mismatch = %d, %v; want 1", revision, err)
	}
	stored, err := m.GetNode(ctx, graphTx(spaceID, domainID, 1), nodeID.String())
	if err != nil || stored.Content != "first" {
		t.Fatalf("stored node after mismatch = %#v, %v", stored, err)
	}
}

func TestGraphRaftStateMachineAppliesCommit(t *testing.T) {
	ctx := context.Background()
	m := NewModule()
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	spaceID := uuid.NewString()
	domainID := uuid.New()
	nodeID := uuid.New()
	record := graphCommitRecord{SpaceID: spaceID, BaseRevision: 0, PutNodes: []domaingraph.Node{{ID: nodeID, DomainID: domainID, Content: "hello"}}, OperationCount: 1}
	cmd, err := m.buildGraphCommitRaftCommand(record, 64, "graph-commit-1")
	if err != nil {
		t.Fatalf("buildGraphCommitRaftCommand() error = %v", err)
	}
	if err := (RaftStateMachine{Module: m, PartitionCount: 64}).ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 1, RaftTerm: 1}, cmd); err != nil {
		t.Fatalf("ApplyCommand() error = %v", err)
	}
	tx := sessionmodel.GraphTransaction{ID: uuid.NewString(), SpaceID: spaceID, DomainID: domainID.String(), Mode: sessionmodel.TransactionModeReadOnly, State: sessionmodel.TransactionStateActive, BaseRevision: 1}
	got, err := m.GetNode(ctx, tx, nodeID.String())
	if err != nil {
		t.Fatalf("GetNode() error = %v", err)
	}
	if got.Content != "hello" {
		t.Fatalf("node content=%q want hello", got.Content)
	}
}
