package client

import (
	"context"
	"strings"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/clustering/partitioning"
	"github.com/myceldb/mycel/internal/clustering/routing"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type automationPartitionLeaderResolver func(spaceID string) (consensus.NodeID, error)

type automationReconciliationForwarding struct {
	localNode      consensus.NodeID
	leaderForSpace automationPartitionLeaderResolver
	router         ClientRequestRouter
}

// WithReconciliationLeaderForwarding enables authenticated, one-hop routing of
// the reconciliation lifecycle to the current source-partition leader.
func (s *AutomationService) WithReconciliationLeaderForwarding(localNode consensus.NodeID, groups *consensus.MultiGroup, partitionCount uint32, router ClientRequestRouter) *AutomationService {
	if s == nil || groups == nil || router == nil {
		return s
	}
	s.reconciliationForwarding = &automationReconciliationForwarding{
		localNode: localNode,
		router:    router,
		leaderForSpace: func(spaceID string) (consensus.NodeID, error) {
			return automationReconciliationPartitionLeader(groups, partitionCount, spaceID)
		},
	}
	return s
}

func (s *AutomationService) forwardReconciliationToLeader(ctx context.Context, spaceID, operation string, request, response proto.Message) (bool, error) {
	forwarding := s.reconciliationForwarding
	if forwarding == nil {
		return false, nil
	}
	if forwarding.localNode == 0 {
		return false, status.Error(codes.Unavailable, "automation reconciliation local raft node is not configured")
	}
	spaceID = strings.TrimSpace(spaceID)
	if spaceID == "" {
		return false, status.Error(codes.InvalidArgument, "space_id is required")
	}
	leader, err := forwarding.leaderForSpace(spaceID)
	if err != nil {
		return false, err
	}
	if leader == forwarding.localNode {
		return false, nil
	}
	guard := routing.ForwardingGuard{LocalNode: forwarding.localNode}
	if err := guard.Check(ctx); err != nil {
		if guard.IncomingDepth(ctx) == routing.DefaultMaxRouteDepth {
			return false, status.Error(codes.Unavailable, "automation reconciliation partition leader changed after forwarding; retry the request")
		}
		return false, err
	}
	principal, ok := daemonauth.PrincipalFromContext(ctx)
	if !ok || strings.TrimSpace(principal.PrincipalID) == "" || strings.TrimSpace(principal.AuthSessionID) == "" {
		return false, status.Error(codes.Unauthenticated, "authenticated principal and session are required for automation forwarding")
	}
	return forwarding.router.ForwardUnaryToNode(ctx, operation, leader, principal.AuthSessionID, "", request, response)
}

func automationReconciliationPartitionLeader(groups *consensus.MultiGroup, partitionCount uint32, spaceID string) (consensus.NodeID, error) {
	if groups == nil {
		return 0, status.Error(codes.Unavailable, "automation reconciliation raft groups are not available")
	}
	if partitionCount == 0 {
		return 0, status.Error(codes.Unavailable, "automation reconciliation raft partition count is not configured")
	}
	partitionID, err := partitioning.PartitionForSpace(strings.TrimSpace(spaceID), partitionCount)
	if err != nil {
		return 0, status.Error(codes.InvalidArgument, err.Error())
	}
	group, ok := groups.Group(consensus.PartitionGroupID(uint32(partitionID)))
	if !ok || group == nil {
		return 0, status.Errorf(codes.Unavailable, "automation reconciliation raft partition group %d is not available", partitionID)
	}
	leader := group.Leader()
	if leader == 0 {
		return 0, status.Errorf(codes.Unavailable, "automation reconciliation raft partition group %d has no leader", partitionID)
	}
	return leader, nil
}
