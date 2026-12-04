package server

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestClusterPeerTLS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir := t.TempDir()
	ca, caKey, trust := writeTestCA(t, dir)
	_, _, wrongTrust := writeTestCA(t, t.TempDir())
	cert, key := writeTestCert(t, dir, "server", ca, caKey, true, net.ParseIP("127.0.0.1"))
	wrongNameCert, wrongNameKey := writeTestCert(t, dir, "dns-only", ca, caKey, true)
	clientCert, clientKey := writeTestCert(t, dir, "client", ca, caKey, false)
	const token = "fixture-peer-token"

	for _, tc := range []struct {
		name, serverCert, serverKey, roots, peerCert, peerKey, token string
		code                                                         codes.Code
	}{
		{"verified-mtls", cert, key, trust, clientCert, clientKey, token, codes.OK},
		{"auth-still-required", cert, key, trust, clientCert, clientKey, "", codes.Unauthenticated},
		{"wrong-root", cert, key, wrongTrust, clientCert, clientKey, token, codes.Unavailable},
		{"no-roots", cert, key, "", "", "", token, codes.Unavailable},
		{"wrong-name", wrongNameCert, wrongNameKey, trust, clientCert, clientKey, token, codes.Unavailable},
		{"missing-client-cert", cert, key, trust, "", "", token, codes.Unavailable},
		{"plaintext-peer", "", "", trust, clientCert, clientKey, token, codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srvCtx, stop := context.WithCancel(ctx)
			defer stop()
			peer := &tlsTestPeer{}
			cfg := testServerConfig(t, srvCtx)
			cfg.BackendClient.AuthToken = token
			cfg.ClusteringServer = peer
			if tc.serverCert != "" {
				var err error
				cfg.TLSConfig, err = LoadTLSConfig(tc.serverCert, tc.serverKey, trust, true)
				if err != nil {
					t.Fatal(err)
				}
			}
			srv, _, err := Start(srvCtx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Stop()
			client, err := backend.NewTLSClient(tc.token, tc.roots, tc.peerCert, tc.peerKey)
			if err != nil {
				t.Fatal(err)
			}
			// Check the unpooled membership path, and both production connection pools.
			pool := backend.NewForwardingConnPool(client, []string{srv.Addr()})
			defer pool.Close()
			forwarding := client.WithForwardingConnPool(pool)
			raftPool := backend.NewRaftClientConnPool(client)
			defer raftPool.Close()
			sender := backend.RaftMessageSender{Addr: srv.Addr(), Client: client, Pool: raftPool, Timeout: 2 * time.Second}
			raftEnvelope := raftpb.Message{From: 1, To: 2, Type: raftpb.MsgHeartbeat, Term: 1}
			raftMessage, err := raftEnvelope.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			for _, call := range []struct {
				name string
				fn   func(context.Context) error
			}{
				{"membership", func(ctx context.Context) error { _, err := client.GetClusterView(ctx, srv.Addr()); return err }},
				{"raft", func(ctx context.Context) error {
					return sender.SendRaftMessage(ctx, consensus.MessageEnvelope{GroupID: consensus.SystemGroupID, From: 1, To: 2, Message: raftMessage})
				}},
				{"forwarding", func(ctx context.Context) error {
					_, err := forwarding.ForwardClientRequest(ctx, srv.Addr(), backend.ForwardClientRequestInput{RequesterNode: 1, TargetNode: 2})
					return err
				}},
			} {
				callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				err := call.fn(callCtx)
				cancel()
				if code := status.Code(err); code != tc.code {
					t.Fatalf("%s returned %s, want %s: %v", call.name, code, tc.code, err)
				}
			}
			var want int32
			if tc.code == codes.OK {
				want = 3
			}
			if got := peer.calls.Load(); got != want {
				t.Fatalf("peer received %d RPCs, want %d", got, want)
			}
		})
	}
}

type tlsTestPeer struct {
	clusterpb.UnimplementedClusterBackendServiceServer
	calls atomic.Int32
}

func (p *tlsTestPeer) GetClusterView(context.Context, *clusterpb.GetClusterViewRequest) (*clusterpb.GetClusterViewResponse, error) {
	p.calls.Add(1)
	return &clusterpb.GetClusterViewResponse{ClusterView: &clusterpb.ClusterView{}}, nil
}

func (p *tlsTestPeer) DeliverRaftMessages(context.Context, *clusterpb.DeliverRaftMessagesRequest) (*clusterpb.DeliverRaftMessagesResponse, error) {
	p.calls.Add(1)
	return &clusterpb.DeliverRaftMessagesResponse{}, nil
}

func (p *tlsTestPeer) ForwardClientRequest(context.Context, *clusterpb.ForwardClientRequestRequest) (*clusterpb.ForwardClientRequestResponse, error) {
	p.calls.Add(1)
	return &clusterpb.ForwardClientRequestResponse{}, nil
}
