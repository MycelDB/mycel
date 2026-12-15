package backend

import (
	"context"
	"crypto/tls"
	"net"
	"strings"

	"github.com/myceldb/mycel/internal/clustering/model"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

type Client struct {
	DialOptions []grpc.DialOption
	AuthToken   string

	peerTLS            *tls.Config // immutable TLS template, with a per-dial peer name
	forwardingConnPool *ForwardingConnPool
}

// WithForwardingConnPool shares the daemon's channels without transferring
// ownership. Auth and cancellation are still scoped to each RPC.
func (c Client) WithForwardingConnPool(pool *ForwardingConnPool) Client {
	c.forwardingConnPool = pool
	return c
}

func (c Client) forwardingConn(ctx context.Context, addr string) (conn *grpc.ClientConn, release func() error, err error) {
	if c.forwardingConnPool != nil {
		conn, err = c.forwardingConnPool.conn(ctx, addr)
		return conn, nil, err
	}
	conn, err = c.dial(ctx, addr)
	if err != nil {
		return nil, nil, err
	}
	return conn, conn.Close, nil
}

func (c Client) authContext(ctx context.Context) context.Context {
	if strings.TrimSpace(c.AuthToken) == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "mycel-cluster-token", strings.TrimSpace(c.AuthToken))
}

func (c Client) dial(ctx context.Context, addr string) (*grpc.ClientConn, error) {
	if c.peerTLS != nil {
		return c.dialTLS(ctx, addr)
	}
	opts := c.DialOptions
	if len(opts) == 0 {
		opts = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	}
	return grpc.DialContext(ctx, peerDialTarget(addr), opts...)
}

// peerDialTarget opts hostnames into gRPC's DNS resolver so long-lived peer
// channels re-resolve Kubernetes pod addresses after rolling replacement.
// Literal IPs and explicit resolver targets retain their original semantics.
func peerDialTarget(addr string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" || strings.Contains(addr, "://") {
		return addr
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" || port == "" {
		return addr
	}
	if net.ParseIP(host) != nil || strings.Contains(host, ":") {
		return addr
	}
	return "dns:///" + net.JoinHostPort(host, port)
}

type RegisterNodeInput struct {
	Identity                 model.NodeIdentity
	State                    model.NodeState
	KnownPeers               []model.Peer
	NodePublicKeyFingerprint string
}

type RegisterNodeResult struct {
	Accepted bool
	Reason   string
	Snapshot model.Snapshot
}

func (c Client) RegisterNode(ctx context.Context, addr string, in RegisterNodeInput) (RegisterNodeResult, error) {
	conn, err := c.dial(ctx, addr)
	if err != nil {
		return RegisterNodeResult{}, err
	}
	defer conn.Close()
	known := make([]*clusterpb.Peer, 0, len(in.KnownPeers))
	for _, p := range in.KnownPeers {
		known = append(known, PeerToProto(p))
	}
	res, err := clusterpb.NewClusterBackendServiceClient(conn).RegisterNode(c.authContext(ctx), &clusterpb.RegisterNodeRequest{ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1, Identity: IdentityToProto(in.Identity), State: NodeStateToProto(in.State), KnownPeers: known, NodePublicKeyFingerprint: in.NodePublicKeyFingerprint})
	if err != nil {
		return RegisterNodeResult{}, err
	}
	snap, err := SnapshotFromProto(res.GetClusterView())
	if err != nil {
		return RegisterNodeResult{}, err
	}
	return RegisterNodeResult{Accepted: res.GetAccepted(), Reason: res.GetReason(), Snapshot: snap}, nil
}

func (c Client) GetClusterView(ctx context.Context, addr string) (model.Snapshot, error) {
	conn, err := c.dial(ctx, addr)
	if err != nil {
		return model.Snapshot{}, err
	}
	defer conn.Close()
	res, err := clusterpb.NewClusterBackendServiceClient(conn).GetClusterView(c.authContext(ctx), &clusterpb.GetClusterViewRequest{ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1})
	if err != nil {
		return model.Snapshot{}, err
	}
	return SnapshotFromProto(res.GetClusterView())
}
