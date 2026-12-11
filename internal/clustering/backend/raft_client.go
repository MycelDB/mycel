package backend

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sync"
	"time"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
)

const DefaultRaftMessageSendTimeout = 500 * time.Millisecond

type RaftClientConnPool struct {
	Client Client

	mu     sync.Mutex
	conns  map[string]*grpc.ClientConn
	closed bool
}

func NewRaftClientConnPool(client Client) *RaftClientConnPool {
	return &RaftClientConnPool{Client: client, conns: map[string]*grpc.ClientConn{}}
}

func (p *RaftClientConnPool) Conn(ctx context.Context, addr string) (*grpc.ClientConn, error) {
	if p == nil {
		return nil, errors.New("raft client connection pool is nil")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, errors.New("raft client connection pool is closed")
	}
	if conn := p.conns[addr]; conn != nil {
		return conn, nil
	}
	conn, err := p.Client.dial(ctx, addr)
	if err != nil {
		return nil, err
	}
	p.conns[addr] = conn
	return conn, nil
}

func (p *RaftClientConnPool) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	var closeErr error
	for addr, conn := range p.conns {
		if err := conn.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
		delete(p.conns, addr)
	}
	return closeErr
}

type RaftMessageSender struct {
	Client  Client
	Addr    string
	Pool    *RaftClientConnPool
	Timeout time.Duration
}

func (s RaftMessageSender) SendRaftMessage(ctx context.Context, env consensus.MessageEnvelope) error {
	decoded, err := consensus.DecodeMessage(env)
	if err != nil {
		return err
	}
	if decoded.Type == raftpb.MsgSnap && len(env.Message) > RaftSnapshotTransferChunkSize {
		return s.sendRaftSnapshotChunks(ctx, env)
	}
	timeout := s.Timeout
	if timeout <= 0 {
		timeout = DefaultRaftMessageSendTimeout
	}
	sendCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, closeConn, err := s.conn(sendCtx)
	if err != nil {
		return err
	}
	if closeConn != nil {
		defer closeConn()
	}
	_, err = clusterpb.NewClusterBackendServiceClient(conn).DeliverRaftMessages(s.Client.authContext(sendCtx), &clusterpb.DeliverRaftMessagesRequest{
		ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1,
		Messages:        []*clusterpb.RaftMessageEnvelope{{GroupId: string(env.GroupID), FromNodeId: uint64(env.From), Message: append([]byte(nil), env.Message...)}},
	}, grpc.MaxCallSendMsgSize(16*1024*1024))
	return err
}

func (s RaftMessageSender) sendRaftSnapshotChunks(ctx context.Context, env consensus.MessageEnvelope) error {
	connCtx, cancel := context.WithTimeout(ctx, DefaultRaftSnapshotChunkSendTimeout)
	conn, closeConn, err := s.conn(connCtx)
	cancel()
	if err != nil {
		return err
	}
	if closeConn != nil {
		defer closeConn()
	}
	transferID, chunks := raftSnapshotTransferChunks(env)
	started := time.Now()
	var sent uint64
	client := clusterpb.NewClusterBackendServiceClient(conn)
	for index, chunk := range chunks {
		if err := ctx.Err(); err != nil {
			return err
		}
		digest := sha256.Sum256(chunk)
		chunkCtx, chunkCancel := context.WithTimeout(ctx, DefaultRaftSnapshotChunkSendTimeout)
		_, err := client.DeliverRaftMessages(s.Client.authContext(chunkCtx), &clusterpb.DeliverRaftMessagesRequest{
			ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1,
			Messages: []*clusterpb.RaftMessageEnvelope{{
				GroupId:        string(env.GroupID),
				FromNodeId:     uint64(env.From),
				Message:        append([]byte(nil), chunk...),
				TransferId:     transferID,
				ChunkIndex:     uint32(index),
				ChunkCount:     uint32(len(chunks)),
				TotalSizeBytes: uint64(len(env.Message)),
				ChunkSha256:    hex.EncodeToString(digest[:]),
			}},
		}, grpc.MaxCallSendMsgSize(16*1024*1024))
		chunkCancel()
		if err != nil {
			return err
		}
		sent += uint64(len(chunk))
		if err := limitRaftSnapshotTransferRate(ctx, started, sent); err != nil {
			return err
		}
	}
	return nil
}

func (s RaftMessageSender) conn(ctx context.Context) (*grpc.ClientConn, func(), error) {
	if s.Pool != nil {
		conn, err := s.Pool.Conn(ctx, s.Addr)
		return conn, nil, err
	}
	conn, err := s.Client.dial(ctx, s.Addr)
	if err != nil {
		return nil, nil, err
	}
	return conn, func() { _ = conn.Close() }, nil
}
