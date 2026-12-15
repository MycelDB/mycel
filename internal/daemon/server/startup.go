package server

import (
	"context"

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
	switch method {
	case clusterpb.ClusterBackendService_RegisterNode_FullMethodName,
		clusterpb.ClusterBackendService_GetClusterView_FullMethodName,
		clusterpb.ClusterBackendService_UpdateNodeStatus_FullMethodName,
		clusterpb.ClusterBackendService_WatchClusterUpdates_FullMethodName,
		clusterpb.ClusterBackendService_ListClusterMembers_FullMethodName,
		clusterpb.ClusterBackendService_GetBlobPayload_FullMethodName,
		clusterpb.ClusterBackendService_DeliverRaftMessages_FullMethodName,
		clusterpb.ClusterBackendService_GetRaftSpace_FullMethodName,
		clusterpb.ClusterBackendService_ListRaftSpaces_FullMethodName,
		clusterpb.ClusterBackendService_ExecuteRaftGraphRead_FullMethodName,
		clusterpb.ClusterBackendService_VerifyRaftReadiness_FullMethodName,
		clusterpb.ClusterBackendService_ExecuteRaftSemanticRead_FullMethodName,
		clusterpb.ClusterBackendService_ExecuteRaftAutomationRuntimeRead_FullMethodName,
		clusterpb.ClusterBackendService_GetLocalGraphConsistency_FullMethodName,
		clusterpb.ClusterBackendService_CheckLocalBackupReadiness_FullMethodName:
		return true
	default:
		return false
	}
}
