package backend

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/clustering/model"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestForwardCreateBlobNodeAbortsWithoutHalfClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	handler := &blobRelayProbe{received: make(chan []byte, 1), terminal: make(chan error, 1)}
	svc := NewService(model.NodeIdentity{ClusterID: "fixture", ClusterAdmitted: true}, model.NodeStateClustered, nil).WithClientRequestForwarder(handler)
	lis := bufconn.Listen(64 * 1024)
	defer lis.Close()
	server := grpc.NewServer()
	clusterpb.RegisterClusterBackendServiceServer(server, svc)
	serveDone := make(chan struct{})
	go func() { defer close(serveDone); _ = server.Serve(lis) }()
	defer func() { server.Stop(); <-serveDone }()
	client := Client{AuthToken: "fixture", DialOptions: []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
	}}

	interrupted := status.Error(codes.Unavailable, "upstream transport interrupted")
	reads := 0
	out, err := client.ForwardCreateBlobNode(ctx, "passthrough:///fixture", ForwardedBlobNode{
		ClusterID: "fixture", RequesterNode: 1, TargetNode: 2, Principal: ForwardedPrincipal{PrincipalID: "fixture"},
	}, func() ([]byte, error) {
		reads++
		if reads == 1 {
			return []byte("partial"), nil
		}
		// The receiver must see bytes before the source finishes sending.
		select {
		case chunk := <-handler.received:
			if string(chunk) != "partial" {
				return nil, status.Error(codes.DataLoss, "chunk changed during relay")
			}
			return nil, interrupted
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	if out != nil || !errors.Is(err, interrupted) || reads != 2 {
		t.Fatalf("relay returned %v, %v after %d reads", out != nil, err, reads)
	}
	select {
	case err := <-handler.terminal:
		if err == nil || errors.Is(err, io.EOF) {
			t.Fatalf("home saw a clean completion after interruption: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("home stream was not canceled")
	}
	if got := handler.calls.Load(); got != 1 {
		t.Fatalf("home received %d attempts, want 1", got)
	}
}

type blobRelayProbe struct {
	calls    atomic.Int32
	received chan []byte
	terminal chan error
}

func (*blobRelayProbe) HandleForwardedClientRequest(context.Context, ForwardedClientRequest) (ForwardedClientResponse, error) {
	return ForwardedClientResponse{}, status.Error(codes.Unimplemented, "fixture only handles blob streams")
}

func (p *blobRelayProbe) HandleForwardedBlobNode(ctx context.Context, _ ForwardedBlobNode, next BlobNodeChunkSource) ([]byte, error) {
	p.calls.Add(1)
	chunk, err := next()
	if err != nil {
		return nil, err
	}
	select {
	case p.received <- chunk:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	_, err = next()
	p.terminal <- err
	return nil, err
}
