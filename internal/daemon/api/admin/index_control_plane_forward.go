package admin

import (
	"context"
	"strings"
	"time"

	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/clustering/partitioning"
	"github.com/myceldb/mycel/internal/clustering/routing"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var errIndexControlPlaneRoute = status.Error(codes.Unavailable, "index source-partition leader route is unavailable")

// IndexControlPlaneForwardingConfig enables authenticated one-hop routing for
// index operations whose readiness and physical publication are owned by the
// source partition leader.
type IndexControlPlaneForwardingConfig struct {
	ClusterID           func() string
	Groups              *consensus.MultiGroup
	PartitionCount      uint32
	NodeAddrs           []string
	Forward             func(context.Context, string, backend.ForwardClientRequestInput) (backend.ForwardClientRequestResult, error)
	ValidateAuthSession func(context.Context, daemonauth.Principal) error
}

type indexControlPlaneRoute struct {
	clusterID string
	local     consensus.NodeID
	leader    consensus.NodeID
	term      uint64
	addr      string
}

type indexControlPlaneRaft struct {
	clusterID       func() string
	groups          *consensus.MultiGroup
	partitionCount  uint32
	addrs           []string
	forward         func(context.Context, string, backend.ForwardClientRequestInput) (backend.ForwardClientRequestResult, error)
	validateSession func(context.Context, daemonauth.Principal) error
	resolve         func(string) (indexControlPlaneRoute, error)
	configuredLocal consensus.NodeID
}

func newIndexControlPlaneRaft(config IndexControlPlaneForwardingConfig) *indexControlPlaneRaft {
	if config.Groups == nil || config.ClusterID == nil || config.PartitionCount == 0 || config.Forward == nil || config.ValidateAuthSession == nil {
		return nil
	}
	return &indexControlPlaneRaft{
		clusterID:       config.ClusterID,
		groups:          config.Groups,
		partitionCount:  config.PartitionCount,
		addrs:           append([]string(nil), config.NodeAddrs...),
		forward:         config.Forward,
		validateSession: config.ValidateAuthSession,
	}
}

func (r *indexControlPlaneRaft) localNode() consensus.NodeID {
	if r == nil {
		return 0
	}
	if r.groups != nil {
		return r.groups.NodeID()
	}
	return r.configuredLocal
}

func (r *indexControlPlaneRaft) route(spaceID string) (indexControlPlaneRoute, error) {
	if r == nil {
		return indexControlPlaneRoute{}, errIndexControlPlaneRoute
	}
	if r.resolve != nil {
		return r.resolve(spaceID)
	}
	clusterID := strings.TrimSpace(r.clusterID())
	if clusterID == "" || r.groups == nil || r.partitionCount == 0 {
		return indexControlPlaneRoute{}, errIndexControlPlaneRoute
	}
	partition, err := partitioning.PartitionForSpace(spaceID, r.partitionCount)
	if err != nil {
		return indexControlPlaneRoute{}, status.Error(codes.InvalidArgument, err.Error())
	}
	group, ok := r.groups.Group(consensus.PartitionGroupID(partition.Uint32()))
	if !ok || group == nil {
		return indexControlPlaneRoute{}, errIndexControlPlaneRoute
	}
	state := group.ReadinessState()
	local := r.groups.NodeID()
	if local == 0 || state.Unusable || state.Leader == 0 || state.Term == 0 {
		return indexControlPlaneRoute{}, errIndexControlPlaneRoute
	}
	leader := state.Leader
	addr := ""
	if leader != local {
		idx := int(leader) - 1
		if idx < 0 || idx >= len(r.addrs) || strings.TrimSpace(r.addrs[idx]) == "" {
			return indexControlPlaneRoute{}, errIndexControlPlaneRoute
		}
		addr = strings.TrimSpace(r.addrs[idx])
	}
	return indexControlPlaneRoute{clusterID: clusterID, local: local, leader: leader, term: state.Term, addr: addr}, nil
}

// forwardIfNeeded routes the complete public RPC before local readiness or
// physical publication is attempted. A forwarded request is never forwarded a
// second time; if leadership changed before arrival it fails closed.
func (r *indexControlPlaneRaft) forwardIfNeeded(ctx context.Context, spaceID, operation string, req, reply proto.Message) (bool, error) {
	if r == nil {
		return false, nil
	}
	route, err := r.route(spaceID)
	if err != nil {
		return true, err
	}
	if (routing.ForwardingGuard{}).IncomingDepth(ctx) > 0 {
		if route.local != route.leader {
			return true, errIndexControlPlaneRoute
		}
		return false, nil
	}
	if route.local == route.leader {
		return false, nil
	}
	caller, ok := daemonauth.PrincipalFromContext(ctx)
	if !ok || strings.TrimSpace(caller.PrincipalID) == "" || strings.TrimSpace(caller.AuthSessionID) == "" {
		return true, status.Error(codes.Unauthenticated, "principal authentication is required for index forwarding")
	}
	if req == nil || reply == nil {
		return true, status.Error(codes.Internal, "forwarded index request and response are required")
	}
	payload, err := proto.Marshal(req)
	if err != nil {
		return true, status.Error(codes.Internal, "encode forwarded index request")
	}
	result, err := r.forward(ctx, route.addr, backend.ForwardClientRequestInput{
		ClusterID:     route.clusterID,
		Operation:     operation,
		SessionID:     caller.AuthSessionID,
		RequesterNode: route.local,
		TargetNode:    route.leader,
		Principal: backend.ForwardedPrincipal{
			Kind:          string(caller.Kind),
			PrincipalID:   caller.PrincipalID,
			AuthSessionID: caller.AuthSessionID,
			Username:      caller.Username,
			CreatedAt:     caller.CreatedAt.UTC().Format(time.RFC3339Nano),
		},
		PayloadType: backend.PayloadTypeProto,
		Payload:     payload,
	})
	if err != nil {
		return true, err
	}
	if result.PayloadType != "" && result.PayloadType != backend.PayloadTypeProto {
		return true, status.Errorf(codes.Internal, "unsupported forwarded index response payload type %q", result.PayloadType)
	}
	if err := proto.Unmarshal(result.Payload, reply); err != nil {
		return true, status.Error(codes.Unavailable, "invalid forwarded index response")
	}
	return true, nil
}

func (r *indexControlPlaneRaft) validateForwardedTarget(req backend.ForwardedClientRequest) error {
	if r == nil {
		return status.Error(codes.FailedPrecondition, "index forwarding is not configured")
	}
	local := r.localNode()
	if local == 0 || req.TargetNode == 0 || req.TargetNode != local {
		return status.Errorf(codes.FailedPrecondition, "forwarded index request target node %d does not match local node %d", req.TargetNode, local)
	}
	if req.RequesterNode == 0 || req.RequesterNode == local {
		return status.Error(codes.FailedPrecondition, "forwarded index request requester node is invalid")
	}
	return nil
}

func forwardedPrincipalContext(ctx context.Context, principal backend.ForwardedPrincipal) context.Context {
	created := time.Time{}
	if strings.TrimSpace(principal.CreatedAt) != "" {
		if parsed, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(principal.CreatedAt)); err == nil {
			created = parsed
		}
	}
	return daemonauth.ContextWithPrincipal(ctx, daemonauth.Principal{
		Kind:          daemonauth.PrincipalKind(strings.TrimSpace(principal.Kind)),
		PrincipalID:   strings.TrimSpace(principal.PrincipalID),
		AuthSessionID: strings.TrimSpace(principal.AuthSessionID),
		Username:      strings.TrimSpace(principal.Username),
		CreatedAt:     created,
	})
}

func decodeForwardedAdminRequest(payload []byte, req proto.Message) error {
	if err := proto.Unmarshal(payload, req); err != nil {
		return status.Errorf(codes.InvalidArgument, "decode forwarded admin request: %v", err)
	}
	return nil
}

func encodeForwardedAdminResponse(reply proto.Message) (backend.ForwardedClientResponse, error) {
	payload, err := proto.Marshal(reply)
	if err != nil {
		return backend.ForwardedClientResponse{}, status.Errorf(codes.Internal, "encode forwarded admin response: %v", err)
	}
	return backend.ForwardedClientResponse{PayloadType: backend.PayloadTypeProto, Payload: payload}, nil
}

func (s *AdminIndexService) WithIndexControlPlaneForwarding(config IndexControlPlaneForwardingConfig) *AdminIndexService {
	if s != nil {
		s.leaderForwarding = newIndexControlPlaneRaft(config)
	}
	return s
}

func (s *AdminIndexService) HandleForwardedClientRequest(ctx context.Context, req backend.ForwardedClientRequest) (backend.ForwardedClientResponse, error) {
	if s == nil || s.leaderForwarding == nil {
		return backend.ForwardedClientResponse{}, status.Error(codes.FailedPrecondition, "index forwarding is not configured")
	}
	if err := s.leaderForwarding.validateForwardedTarget(req); err != nil {
		return backend.ForwardedClientResponse{}, err
	}
	ctx = forwardedPrincipalContext(ctx, req.Principal)
	caller, err := principalFromForwardedContext(ctx)
	if err != nil {
		return backend.ForwardedClientResponse{}, err
	}
	if err := s.leaderForwarding.validateSession(ctx, caller); err != nil {
		return backend.ForwardedClientResponse{}, err
	}
	switch req.Operation {
	case adminv1.AdminIndexService_CreateIndex_FullMethodName:
		in := new(adminv1.CreateIndexRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.CreateIndex(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminIndexService_CreateIndexVersion_FullMethodName:
		in := new(adminv1.CreateIndexVersionRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.CreateIndexVersion(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminIndexService_ActivateIndexVersion_FullMethodName:
		in := new(adminv1.ActivateIndexVersionRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.ActivateIndexVersion(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminIndexService_DeprecateIndexVersion_FullMethodName:
		in := new(adminv1.DeprecateIndexVersionRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.DeprecateIndexVersion(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminIndexService_ReactivateIndexVersion_FullMethodName:
		in := new(adminv1.ReactivateIndexVersionRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.ReactivateIndexVersion(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminIndexService_RetireIndexVersion_FullMethodName:
		in := new(adminv1.RetireIndexVersionRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.RetireIndexVersion(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminIndexService_DeleteIndex_FullMethodName:
		in := new(adminv1.DeleteIndexRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.DeleteIndex(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	default:
		return backend.ForwardedClientResponse{}, status.Errorf(codes.Unimplemented, "forwarded index operation %q is not supported", req.Operation)
	}
}

func principalFromForwardedContext(ctx context.Context) (daemonauth.Principal, error) {
	principal, ok := daemonauth.PrincipalFromContext(ctx)
	if !ok || strings.TrimSpace(principal.PrincipalID) == "" || strings.TrimSpace(principal.AuthSessionID) == "" {
		return daemonauth.Principal{}, status.Error(codes.Unauthenticated, "principal authentication is required")
	}
	return principal, nil
}
