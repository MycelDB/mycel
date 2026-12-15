package server

import (
	"context"
	"strings"

	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	"google.golang.org/grpc"
)

func startupUnaryInterceptor(gate *quiesce.Gate) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if gate == nil || info == nil || isStartupPeerMethod(info.FullMethod) {
			return handler(ctx, req)
		}
		release, err := gate.Enter(ctx)
		if err != nil {
			return nil, quiesce.GRPCError(err)
		}
		defer release()
		return handler(ctx, req)
	}
}

func startupStreamInterceptor(gate *quiesce.Gate) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if gate == nil || info == nil || isStartupPeerMethod(info.FullMethod) {
			return handler(srv, stream)
		}
		release, err := gate.Enter(stream.Context())
		if err != nil {
			return quiesce.GRPCError(err)
		}
		defer release()
		return handler(srv, stream)
	}
}

func isStartupPeerMethod(method string) bool {
	return strings.HasPrefix(strings.TrimSpace(method), "/"+clusterpb.ClusterBackendService_ServiceDesc.ServiceName+"/")
}
