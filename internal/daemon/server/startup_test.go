package server

import (
	"context"
	"testing"

	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestStartupUnaryInterceptorAllowsOnlyPeerTransportUntilRelease(t *testing.T) {
	t.Parallel()
	gate := quiesce.NewGate("startup-test")
	lease, err := gate.Quiesce(context.Background(), quiesce.Request{Mode: quiesce.ModeStartup, Source: "test"})
	if err != nil {
		t.Fatal(err)
	}
	interceptor := startupUnaryInterceptor(gate)
	called := false
	handler := func(context.Context, any) (any, error) {
		called = true
		return "ok", nil
	}

	for _, blockedMethod := range []string{
		"/mycel.client.v1.SpaceService/GetSpace",
		clusterpb.ClusterBackendService_ForwardClientRequest_FullMethodName,
	} {
		if _, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: blockedMethod}, handler); status.Code(err) != codes.Unavailable {
			t.Fatalf("blocked method %q error = %v, want unavailable", blockedMethod, err)
		}
		if called {
			t.Fatalf("blocked method %q handler ran while startup gate was closed", blockedMethod)
		}
	}

	peerMethod := clusterpb.ClusterBackendService_DeliverRaftMessages_FullMethodName
	response, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: peerMethod}, handler)
	if err != nil || response != "ok" || !called {
		t.Fatalf("peer method response=%v called=%v err=%v", response, called, err)
	}

	called = false
	if err := lease.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	response, err = interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/mycel.client.v1.SpaceService/GetSpace"}, handler)
	if err != nil || response != "ok" || !called {
		t.Fatalf("released public method response=%v called=%v err=%v", response, called, err)
	}
}

func TestStartupStreamInterceptorAllowsSafePeerStreamsOnly(t *testing.T) {
	t.Parallel()
	gate := quiesce.NewGate("startup-stream-test")
	if _, err := gate.Quiesce(context.Background(), quiesce.Request{Mode: quiesce.ModeStartup, Source: "test"}); err != nil {
		t.Fatal(err)
	}
	interceptor := startupStreamInterceptor(gate)
	called := false
	handler := func(any, grpc.ServerStream) error {
		called = true
		return nil
	}
	stream := startupTestServerStream{ctx: context.Background()}

	if err := interceptor(nil, stream, &grpc.StreamServerInfo{FullMethod: "/mycel.client.v1.GraphChangeService/WatchGraphChanges"}, handler); status.Code(err) != codes.Unavailable {
		t.Fatalf("public stream error = %v, want unavailable", err)
	}
	if called {
		t.Fatal("public stream handler ran while startup gate was closed")
	}

	peerMethod := clusterpb.ClusterBackendService_WatchClusterUpdates_FullMethodName
	if err := interceptor(nil, stream, &grpc.StreamServerInfo{FullMethod: peerMethod}, handler); err != nil || !called {
		t.Fatalf("safe peer stream called=%v err=%v", called, err)
	}

	called = false
	unsafeMethod := clusterpb.ClusterBackendService_ForwardCreateBlobNode_FullMethodName
	if err := interceptor(nil, stream, &grpc.StreamServerInfo{FullMethod: unsafeMethod}, handler); status.Code(err) != codes.Unavailable {
		t.Fatalf("unsafe peer stream error = %v, want unavailable", err)
	}
	if called {
		t.Fatal("unsafe peer stream handler ran while startup gate was closed")
	}
}

type startupTestServerStream struct {
	ctx context.Context
}

func (s startupTestServerStream) SetHeader(metadata.MD) error  { return nil }
func (s startupTestServerStream) SendHeader(metadata.MD) error { return nil }
func (s startupTestServerStream) SetTrailer(metadata.MD)       {}
func (s startupTestServerStream) Context() context.Context     { return s.ctx }
func (s startupTestServerStream) SendMsg(any) error            { return nil }
func (s startupTestServerStream) RecvMsg(any) error            { return nil }
