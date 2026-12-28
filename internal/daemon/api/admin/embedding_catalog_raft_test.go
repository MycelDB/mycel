package admin

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestInferenceControlPlaneForwardToUnsupportedPeerFailsClosed(t *testing.T) {
	listener := bufconn.Listen(64 * 1024)
	var calls atomic.Int32
	peer := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, _ grpc.ServerStream) error {
		calls.Add(1)
		return status.Error(codes.Unimplemented, "unknown method")
	}))
	go peer.Serve(listener)
	defer peer.Stop()
	defer listener.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	r := embeddingCatalogRaft{addrs: []string{"legacy-leader"}, client: backend.Client{
		AuthToken: "fixture-peer-token",
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		},
	}}
	route := embeddingCatalogRoute{clusterID: "fixture", local: 2, state: consensus.ReadinessState{Leader: 1, Term: 9}}
	response := new(wrapperspb.BytesValue)
	caller := daemonauth.Principal{PrincipalID: "fixture", AuthSessionID: "fixture-session"}
	err := r.forward(ctx, route, caller, backend.EmbeddingCatalogInferenceControlPlaneRead, &wrapperspb.BytesValue{Value: []byte("payload")}, response)
	if status.Code(err) != codes.Unavailable || calls.Load() != 1 || len(response.GetValue()) != 0 {
		t.Fatalf("unsupported inference peer: code=%s calls=%d response=%q", status.Code(err), calls.Load(), response.GetValue())
	}
}

func TestEmbeddingCatalogForwardToUnsupportedPeerFailsClosed(t *testing.T) {
	listener := bufconn.Listen(64 * 1024)
	var calls atomic.Int32
	var forwardedUserCredentials atomic.Bool
	peer := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		calls.Add(1)
		md, _ := metadata.FromIncomingContext(stream.Context())
		forwardedUserCredentials.Store(len(md.Get("authorization")) > 0)
		return status.Error(codes.Unimplemented, "unknown method")
	}))
	go peer.Serve(listener)
	defer peer.Stop()
	defer listener.Close()
	ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer fixture-user-token"), time.Second)
	defer cancel()
	r := embeddingCatalogRaft{addrs: []string{"legacy-leader"}, client: backend.Client{
		AuthToken: "fixture-peer-token",
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		},
	}}
	route := embeddingCatalogRoute{clusterID: "fixture", local: 2, state: consensus.ReadinessState{Leader: 1, Term: 9}}
	response := new(adminv1.ListEmbeddingTypesResponse)
	caller := daemonauth.Principal{PrincipalID: "fixture", AuthSessionID: "fixture-session"}
	err := r.forward(ctx, route, caller, backend.EmbeddingCatalogList, &adminv1.ListEmbeddingTypesRequest{}, response)
	if status.Code(err) != codes.Unavailable || calls.Load() != 1 || forwardedUserCredentials.Load() || len(response.GetEmbeddingTypes()) != 0 {
		t.Fatalf("unsupported peer: code=%s calls=%d user_credentials_forwarded=%t", status.Code(err), calls.Load(), forwardedUserCredentials.Load())
	}
}
