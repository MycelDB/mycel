package backend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/clustering/model"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type captureRaftSender struct{ envs []consensus.MessageEnvelope }

func (s *captureRaftSender) SendRaftMessage(ctx context.Context, env consensus.MessageEnvelope) error {
	s.envs = append(s.envs, env)
	return nil
}

type fakeLocalRaftGraphReader struct {
	payload []byte
	err     error
}

func (r fakeLocalRaftGraphReader) ExecuteLocalRaftGraphRead(ctx context.Context, spaceID string, payload []byte) ([]byte, error) {
	return r.payload, r.err
}

type fakeLocalRaftAutomationRuntimeReader struct {
	payload []byte
	err     error
}

func (r fakeLocalRaftAutomationRuntimeReader) ExecuteLocalRaftAutomationRuntimeRead(ctx context.Context, partitionID uint32, payload []byte) ([]byte, error) {
	return r.payload, r.err
}

func TestDeliverRaftMessagesRoutesDecodedEnvelope(t *testing.T) {
	msg := raftpb.Message{From: 1, To: 2, Type: raftpb.MsgHeartbeat, Term: 7}
	data, err := msg.Marshal()
	if err != nil {
		t.Fatalf("marshal raft message: %v", err)
	}
	sender := &captureRaftSender{}
	svc := NewService(model.NodeIdentity{Version: model.NodeIdentityVersion, NodeID: "node_a", ClusterID: "cluster_a"}, model.NodeStateClustered, nil).WithRaftRouter(sender)
	_, err = svc.DeliverRaftMessages(context.Background(), &clusterpb.DeliverRaftMessagesRequest{ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1, Messages: []*clusterpb.RaftMessageEnvelope{{GroupId: "space-partition-3", FromNodeId: 1, Message: data}}})
	if err != nil {
		t.Fatalf("DeliverRaftMessages() error = %v", err)
	}
	if len(sender.envs) != 1 || sender.envs[0].GroupID != "space-partition-3" || sender.envs[0].From != 1 || sender.envs[0].To != 2 {
		t.Fatalf("unexpected delivered envelopes: %+v", sender.envs)
	}
}

func TestDeliverRaftMessagesReassemblesBoundedSnapshotChunks(t *testing.T) {
	message := raftpb.Message{From: 1, To: 2, Type: raftpb.MsgSnap, Snapshot: &raftpb.Snapshot{Data: bytes.Repeat([]byte{7}, RaftSnapshotTransferChunkSize+1024), Metadata: raftpb.SnapshotMetadata{Index: 9, Term: 3}}}
	envelope, err := consensus.EncodeMessage("space-partition-3", 1, message)
	if err != nil {
		t.Fatal(err)
	}
	transferID, chunks := raftSnapshotTransferChunks(envelope)
	sender := &captureRaftSender{}
	svc := NewService(model.NodeIdentity{Version: model.NodeIdentityVersion, NodeID: "node_a", ClusterID: "cluster_a"}, model.NodeStateClustered, nil).WithRaftRouter(sender)
	for index, chunk := range chunks {
		digest := sha256.Sum256(chunk)
		_, err := svc.DeliverRaftMessages(context.Background(), &clusterpb.DeliverRaftMessagesRequest{ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1, Messages: []*clusterpb.RaftMessageEnvelope{{GroupId: string(envelope.GroupID), FromNodeId: uint64(envelope.From), Message: chunk, TransferId: transferID, ChunkIndex: uint32(index), ChunkCount: uint32(len(chunks)), TotalSizeBytes: uint64(len(envelope.Message)), ChunkSha256: hex.EncodeToString(digest[:])}}})
		if err != nil {
			t.Fatal(err)
		}
		if index+1 < len(chunks) && len(sender.envs) != 0 {
			t.Fatal("partial snapshot transfer was routed before completion")
		}
	}
	if len(sender.envs) != 1 || !bytes.Equal(sender.envs[0].Message, envelope.Message) || sender.envs[0].To != 2 {
		t.Fatalf("delivered=%+v", sender.envs)
	}
}

func TestExecuteRaftGraphReadPreservesStatusError(t *testing.T) {
	svc := NewService(model.NodeIdentity{Version: model.NodeIdentityVersion, NodeID: "node_a", ClusterID: "cluster_a"}, model.NodeStateClustered, nil)
	svc.GraphReader = fakeLocalRaftGraphReader{err: status.Error(codes.FailedPrecondition, "not local leader")}
	_, err := svc.ExecuteRaftGraphRead(context.Background(), &clusterpb.ExecuteRaftGraphReadRequest{ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1, SpaceId: "space-1", Payload: []byte("read")})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ExecuteRaftGraphRead() code=%v want FailedPrecondition (err=%v)", status.Code(err), err)
	}
}

func TestExecuteRaftGraphReadWrapsPlainErrorAsInternal(t *testing.T) {
	svc := NewService(model.NodeIdentity{Version: model.NodeIdentityVersion, NodeID: "node_a", ClusterID: "cluster_a"}, model.NodeStateClustered, nil)
	svc.GraphReader = fakeLocalRaftGraphReader{err: errors.New("boom")}
	_, err := svc.ExecuteRaftGraphRead(context.Background(), &clusterpb.ExecuteRaftGraphReadRequest{ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1, SpaceId: "space-1", Payload: []byte("read")})
	if status.Code(err) != codes.Internal {
		t.Fatalf("ExecuteRaftGraphRead() code=%v want Internal (err=%v)", status.Code(err), err)
	}
}

func TestExecuteRaftAutomationRuntimeReadDispatchesReader(t *testing.T) {
	svc := NewService(model.NodeIdentity{Version: model.NodeIdentityVersion, NodeID: "node_a", ClusterID: "cluster_a"}, model.NodeStateClustered, nil)
	svc.AutomationRuntimeReader = fakeLocalRaftAutomationRuntimeReader{payload: []byte(`{"ok":true}`)}
	res, err := svc.ExecuteRaftAutomationRuntimeRead(context.Background(), &clusterpb.ExecuteRaftAutomationRuntimeReadRequest{ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1, PartitionId: 3, Payload: []byte("read")})
	if err != nil || string(res.GetPayload()) != `{"ok":true}` {
		t.Fatalf("ExecuteRaftAutomationRuntimeRead() res=%q err=%v", string(res.GetPayload()), err)
	}
}

func TestExecuteRaftAutomationRuntimeReadPreservesStatusError(t *testing.T) {
	svc := NewService(model.NodeIdentity{Version: model.NodeIdentityVersion, NodeID: "node_a", ClusterID: "cluster_a"}, model.NodeStateClustered, nil)
	svc.AutomationRuntimeReader = fakeLocalRaftAutomationRuntimeReader{err: status.Error(codes.Unavailable, "not local leader")}
	_, err := svc.ExecuteRaftAutomationRuntimeRead(context.Background(), &clusterpb.ExecuteRaftAutomationRuntimeReadRequest{ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1, PartitionId: 3, Payload: []byte("read")})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("ExecuteRaftAutomationRuntimeRead() code=%v want Unavailable (err=%v)", status.Code(err), err)
	}
}
