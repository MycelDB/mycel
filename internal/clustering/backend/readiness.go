package backend

import (
	"context"
	"errors"
	"time"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Service) WithReadinessVerifier(verify func(context.Context, consensus.ReadinessProofRequest) error) {
	s.verifyReadiness = verify
	s.readinessProofSlots = make(chan struct{}, 16)
}

func (s *Service) VerifyRaftReadiness(ctx context.Context, req *clusterpb.VerifyRaftReadinessRequest) (*clusterpb.VerifyRaftReadinessResponse, error) {
	if err := validateProtocol(req.GetProtocolVersion()); err != nil {
		return nil, err
	}
	if req.GetClusterId() == "" || req.GetGroupId() == "" || req.GetLeaderNodeId() == 0 || req.GetTerm() == 0 || len(req.GetVoterNodeIds()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "expected cluster, group, leader, term and voters are required")
	}
	if s.verifyReadiness == nil {
		return nil, status.Error(codes.Unavailable, "raft readiness verifier is not configured")
	}
	select {
	case s.readinessProofSlots <- struct{}{}:
		defer func() { <-s.readinessProofSlots }()
	default:
		return nil, status.Error(codes.ResourceExhausted, "raft readiness verifier is busy")
	}
	ctx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	voters := make([]consensus.NodeID, 0, len(req.GetVoterNodeIds()))
	for _, voter := range req.GetVoterNodeIds() {
		voters = append(voters, consensus.NodeID(voter))
	}
	err := s.verifyReadiness(ctx, consensus.ReadinessProofRequest{ClusterID: req.GetClusterId(), GroupID: consensus.GroupID(req.GetGroupId()), Leader: consensus.NodeID(req.GetLeaderNodeId()), Term: req.GetTerm(), Voters: voters})
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, status.FromContextError(err).Err()
		}
		return nil, status.Error(codes.Unavailable, "raft readiness proof unavailable")
	}
	return &clusterpb.VerifyRaftReadinessResponse{}, nil
}

func (c Client) VerifyRaftReadiness(ctx context.Context, addr string, req consensus.ReadinessProofRequest) error {
	if c.AuthToken == "" {
		return errors.New("raft readiness requires backend authentication")
	}
	conn, release, err := c.forwardingConn(ctx, addr)
	if err != nil {
		return err
	}
	if release != nil {
		defer release()
	}
	voters := make([]uint64, 0, len(req.Voters))
	for _, voter := range req.Voters {
		voters = append(voters, uint64(voter))
	}
	_, err = clusterpb.NewClusterBackendServiceClient(conn).VerifyRaftReadiness(c.authContext(ctx), &clusterpb.VerifyRaftReadinessRequest{
		ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1,
		ClusterId:       req.ClusterID, GroupId: string(req.GroupID), LeaderNodeId: uint64(req.Leader), Term: req.Term, VoterNodeIds: voters,
	})
	return err
}
