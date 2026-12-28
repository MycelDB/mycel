package backend

import (
	"context"
	"strings"

	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type EmbeddingCatalogOperation uint8

const (
	EmbeddingCatalogGet                         = EmbeddingCatalogOperation(clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_GET)
	EmbeddingCatalogList                        = EmbeddingCatalogOperation(clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_LIST)
	EmbeddingCatalogInternalGet                 = EmbeddingCatalogOperation(clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INTERNAL_GET)
	EmbeddingCatalogInternalUsageClaimGet       = EmbeddingCatalogOperation(clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INTERNAL_USAGE_CLAIM_GET)
	EmbeddingCatalogInternalPopulationGet       = EmbeddingCatalogOperation(clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INTERNAL_DOMAIN_ACCESS_POPULATION_GET)
	EmbeddingCatalogInternalManagedQueryProfile = EmbeddingCatalogOperation(clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INTERNAL_MANAGED_QUERY_PROFILE_GET)
	EmbeddingCatalogInternalManagedQueryResolve = EmbeddingCatalogOperation(clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INTERNAL_MANAGED_QUERY_RESOLVE)
	EmbeddingCatalogInternalManagedQueryInvoke  = EmbeddingCatalogOperation(clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INTERNAL_MANAGED_QUERY_INVOKE)
	EmbeddingCatalogInternalManagedQueryAttempt = EmbeddingCatalogOperation(clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INTERNAL_MANAGED_QUERY_ATTEMPT_GET)
	EmbeddingCatalogInferenceControlPlaneRead   = EmbeddingCatalogOperation(clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INFERENCE_CONTROL_PLANE_READ)
)

type EmbeddingCatalogRead struct {
	ClusterID     string
	SourceNodeID  uint64
	LeaderNodeID  uint64
	LeaderTerm    uint64
	PrincipalID   string
	AuthSessionID string
	Operation     EmbeddingCatalogOperation
	Payload       []byte
}

func (s *Service) WithEmbeddingCatalogReader(read func(context.Context, EmbeddingCatalogRead) ([]byte, error)) {
	s.readEmbeddingCatalog = read
}

func (s *Service) ReadEmbeddingCatalog(ctx context.Context, req *clusterpb.ReadEmbeddingCatalogRequest) (*clusterpb.ReadEmbeddingCatalogResponse, error) {
	if err := validateProtocol(req.GetProtocolVersion()); err != nil {
		return nil, err
	}
	if s.readEmbeddingCatalog == nil {
		return nil, status.Error(codes.Unavailable, "embedding catalog peer reads are not configured")
	}
	op := req.GetOperation()
	if op != clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_GET && op != clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_LIST && op != clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INTERNAL_GET && op != clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INTERNAL_USAGE_CLAIM_GET && op != clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INTERNAL_DOMAIN_ACCESS_POPULATION_GET && op != clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INTERNAL_MANAGED_QUERY_PROFILE_GET && op != clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INTERNAL_MANAGED_QUERY_RESOLVE && op != clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INTERNAL_MANAGED_QUERY_INVOKE && op != clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INTERNAL_MANAGED_QUERY_ATTEMPT_GET && op != clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_INFERENCE_CONTROL_PLANE_READ {
		return nil, status.Error(codes.InvalidArgument, "unknown embedding catalog read operation")
	}
	payload, err := s.readEmbeddingCatalog(ctx, EmbeddingCatalogRead{
		ClusterID: req.GetClusterId(), SourceNodeID: req.GetSourceNodeId(), LeaderNodeID: req.GetLeaderNodeId(), LeaderTerm: req.GetLeaderTerm(),
		PrincipalID: req.GetPrincipalId(), AuthSessionID: req.GetAuthSessionId(), Operation: EmbeddingCatalogOperation(op), Payload: req.GetPayload(),
	})
	if err != nil {
		return nil, err
	}
	return &clusterpb.ReadEmbeddingCatalogResponse{Payload: payload}, nil
}

func (c Client) ReadEmbeddingCatalog(ctx context.Context, addr string, req EmbeddingCatalogRead) ([]byte, error) {
	if strings.TrimSpace(c.AuthToken) == "" {
		return nil, status.Error(codes.Unavailable, "embedding catalog forwarding requires backend authentication")
	}
	conn, release, err := c.forwardingConn(ctx, addr)
	if err != nil {
		return nil, err
	}
	if release != nil {
		defer release()
	}
	// Only backend authentication belongs on the outgoing peer call.
	ctx = metadata.NewOutgoingContext(ctx, nil)
	res, err := clusterpb.NewClusterBackendServiceClient(conn).ReadEmbeddingCatalog(c.authContext(ctx), &clusterpb.ReadEmbeddingCatalogRequest{
		ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1,
		ClusterId:       req.ClusterID, SourceNodeId: req.SourceNodeID, LeaderNodeId: req.LeaderNodeID, LeaderTerm: req.LeaderTerm,
		PrincipalId: req.PrincipalID, AuthSessionId: req.AuthSessionID, Operation: clusterpb.EmbeddingCatalogReadOperation(req.Operation), Payload: req.Payload,
	})
	if err != nil {
		return nil, err
	}
	return res.GetPayload(), nil
}
