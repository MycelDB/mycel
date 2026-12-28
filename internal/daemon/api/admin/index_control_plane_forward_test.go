package admin

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/clustering/routing"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestIndexControlPlaneForwardingRoutesFollowerMutation(t *testing.T) {
	var captured backend.ForwardClientRequestInput
	r := &indexControlPlaneRaft{
		resolve: func(string) (indexControlPlaneRoute, error) {
			return indexControlPlaneRoute{clusterID: "cluster-a", local: 2, leader: 3, addr: "node-c:9091"}, nil
		},
		forward: func(_ context.Context, addr string, input backend.ForwardClientRequestInput) (backend.ForwardClientRequestResult, error) {
			if addr != "node-c:9091" {
				t.Fatalf("forward address=%q", addr)
			}
			captured = input
			payload, err := proto.Marshal(&adminv1.ActivateIndexVersionResponse{})
			if err != nil {
				t.Fatal(err)
			}
			return backend.ForwardClientRequestResult{PayloadType: backend.PayloadTypeProto, Payload: payload}, nil
		},
	}
	created := time.Now().UTC().Truncate(time.Second)
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{
		Kind:          daemonauth.PrincipalKindService,
		PrincipalID:   "principal-1",
		AuthSessionID: "session-1",
		Username:      "service",
		CreatedAt:     created,
	})
	req := &adminv1.ActivateIndexVersionRequest{Scope: &commonv1.ResourceScope{SpaceId: uuid.NewString(), DomainId: uuid.NewString()}, IndexVersionId: "version-1"}
	reply := new(adminv1.ActivateIndexVersionResponse)
	handled, err := r.forwardIfNeeded(ctx, req.GetScope().GetSpaceId(), adminv1.AdminIndexService_ActivateIndexVersion_FullMethodName, req, reply)
	if err != nil || !handled {
		t.Fatalf("forwardIfNeeded() handled=%t err=%v", handled, err)
	}
	if captured.ClusterID != "cluster-a" || captured.Operation != adminv1.AdminIndexService_ActivateIndexVersion_FullMethodName || captured.SessionID != "session-1" || captured.RequesterNode != 2 || captured.TargetNode != 3 {
		t.Fatalf("forwarded input=%+v", captured)
	}
	if captured.Principal.PrincipalID != "principal-1" || captured.Principal.AuthSessionID != "session-1" || captured.Principal.Kind != string(daemonauth.PrincipalKindService) || captured.Principal.CreatedAt != created.Format(time.RFC3339Nano) {
		t.Fatalf("forwarded principal=%+v", captured.Principal)
	}
}

func TestIndexControlPlaneForwardingTracksLeaderChanges(t *testing.T) {
	var leader atomic.Uint64
	leader.Store(3)
	var targets []consensus.NodeID
	r := &indexControlPlaneRaft{
		resolve: func(string) (indexControlPlaneRoute, error) {
			node := consensus.NodeID(leader.Load())
			addr := "node-c:9091"
			if node == 1 {
				addr = "node-a:9091"
			}
			return indexControlPlaneRoute{clusterID: "cluster-a", local: 2, leader: node, addr: addr}, nil
		},
		forward: func(_ context.Context, _ string, input backend.ForwardClientRequestInput) (backend.ForwardClientRequestResult, error) {
			targets = append(targets, input.TargetNode)
			payload, err := proto.Marshal(&adminv1.ActivateIndexVersionResponse{})
			if err != nil {
				return backend.ForwardClientRequestResult{}, err
			}
			return backend.ForwardClientRequestResult{PayloadType: backend.PayloadTypeProto, Payload: payload}, nil
		},
	}
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "session-1"})
	req := &adminv1.ActivateIndexVersionRequest{Scope: &commonv1.ResourceScope{SpaceId: uuid.NewString(), DomainId: uuid.NewString()}}
	if handled, err := r.forwardIfNeeded(ctx, req.GetScope().GetSpaceId(), adminv1.AdminIndexService_ActivateIndexVersion_FullMethodName, req, new(adminv1.ActivateIndexVersionResponse)); !handled || err != nil {
		t.Fatalf("first forwardIfNeeded() handled=%t err=%v", handled, err)
	}
	leader.Store(1)
	if handled, err := r.forwardIfNeeded(ctx, req.GetScope().GetSpaceId(), adminv1.AdminIndexService_ActivateIndexVersion_FullMethodName, req, new(adminv1.ActivateIndexVersionResponse)); !handled || err != nil {
		t.Fatalf("second forwardIfNeeded() handled=%t err=%v", handled, err)
	}
	if len(targets) != 2 || targets[0] != 3 || targets[1] != 1 {
		t.Fatalf("forward targets=%v; want [3 1]", targets)
	}
}

func TestIndexControlPlaneForwardingDoesNotForwardLeaderRequest(t *testing.T) {
	var calls atomic.Int32
	r := &indexControlPlaneRaft{
		resolve: func(string) (indexControlPlaneRoute, error) {
			return indexControlPlaneRoute{clusterID: "cluster-a", local: 3, leader: 3, addr: "node-c:9091"}, nil
		},
		forward: func(context.Context, string, backend.ForwardClientRequestInput) (backend.ForwardClientRequestResult, error) {
			calls.Add(1)
			return backend.ForwardClientRequestResult{}, nil
		},
	}
	req := &adminv1.ActivateIndexVersionRequest{Scope: &commonv1.ResourceScope{SpaceId: uuid.NewString(), DomainId: uuid.NewString()}}
	handled, err := r.forwardIfNeeded(context.Background(), req.GetScope().GetSpaceId(), adminv1.AdminIndexService_ActivateIndexVersion_FullMethodName, req, new(adminv1.ActivateIndexVersionResponse))
	if err != nil || handled {
		t.Fatalf("forwardIfNeeded() handled=%t err=%v; want local execution", handled, err)
	}
	if calls.Load() != 0 {
		t.Fatalf("forward calls=%d; want 0", calls.Load())
	}
}

func TestIndexControlPlaneForwardingFailsClosedWhenForwardedTargetLostLeadership(t *testing.T) {
	var calls atomic.Int32
	r := &indexControlPlaneRaft{
		resolve: func(string) (indexControlPlaneRoute, error) {
			return indexControlPlaneRoute{clusterID: "cluster-a", local: 2, leader: 3, addr: "node-c:9091"}, nil
		},
		forward: func(context.Context, string, backend.ForwardClientRequestInput) (backend.ForwardClientRequestResult, error) {
			calls.Add(1)
			return backend.ForwardClientRequestResult{}, nil
		},
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(routing.RouteDepthMetadataKey, "1"))
	req := &adminv1.ActivateIndexVersionRequest{Scope: &commonv1.ResourceScope{SpaceId: uuid.NewString(), DomainId: uuid.NewString()}}
	handled, err := r.forwardIfNeeded(ctx, req.GetScope().GetSpaceId(), adminv1.AdminIndexService_ActivateIndexVersion_FullMethodName, req, new(adminv1.ActivateIndexVersionResponse))
	if !handled || status.Code(err) != codes.Unavailable {
		t.Fatalf("forwardIfNeeded() handled=%t code=%s err=%v; want forwarded Unavailable", handled, status.Code(err), err)
	}
	if calls.Load() != 0 {
		t.Fatalf("forward calls=%d; want 0", calls.Load())
	}
}

func TestForwardedIndexRequestReauthorizesCallerBeforeDispatch(t *testing.T) {
	var got daemonauth.Principal
	r := &indexControlPlaneRaft{
		configuredLocal: 2,
		validateSession: func(_ context.Context, caller daemonauth.Principal) error {
			got = caller
			return nil
		},
	}
	s := &AdminIndexService{leaderForwarding: r}
	_, err := s.HandleForwardedClientRequest(context.Background(), backend.ForwardedClientRequest{
		Operation:     "/mycel.admin.v1.AdminIndexService/unsupported",
		RequesterNode: 1,
		TargetNode:    2,
		Principal: backend.ForwardedPrincipal{
			Kind:          string(daemonauth.PrincipalKindHuman),
			PrincipalID:   "principal-1",
			AuthSessionID: "session-1",
		},
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("HandleForwardedClientRequest() code=%s err=%v; want Unimplemented after auth", status.Code(err), err)
	}
	if got.PrincipalID != "principal-1" || got.AuthSessionID != "session-1" {
		t.Fatalf("validated caller=%+v", got)
	}
}
