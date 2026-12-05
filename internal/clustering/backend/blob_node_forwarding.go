package backend

import (
	"context"
	"errors"
	"io"
	"strconv"
	"strings"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/clustering/routing"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ForwardedBlobNode carries the authenticated envelope for a single upload.
// Metadata is opaque to the transport; the daemon API validates its route.
type ForwardedBlobNode struct {
	ClusterID     string
	RequesterNode consensus.NodeID
	TargetNode    consensus.NodeID
	Principal     ForwardedPrincipal
	Metadata      []byte
}

// BlobNodeChunkSource returns one frame, or io.EOF for a clean half-close.
// Any other error interrupts the upload and must not become a half-close.
type BlobNodeChunkSource func() ([]byte, error)

type ForwardedBlobNodeHandler interface {
	HandleForwardedBlobNode(context.Context, ForwardedBlobNode, BlobNodeChunkSource) ([]byte, error)
}

func (c Client) ForwardCreateBlobNode(ctx context.Context, addr string, in ForwardedBlobNode, next BlobNodeChunkSource) ([]byte, error) {
	if strings.TrimSpace(c.AuthToken) == "" {
		return nil, status.Error(codes.Unauthenticated, "cluster backend authentication required for blob forwarding")
	}
	ctx, err := (routing.ForwardingGuard{LocalNode: in.RequesterNode}).OutgoingContext(c.authContext(ctx))
	if err != nil {
		return nil, err
	}
	conn, release, err := c.forwardingConn(ctx, addr)
	if err != nil {
		return nil, err
	}
	if release != nil {
		defer release()
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // in particular, abort without CloseSend on a receive error
	stream, err := clusterpb.NewClusterBackendServiceClient(conn).ForwardCreateBlobNode(ctx)
	if err != nil {
		return nil, err
	}
	// Committing the gRPC attempt via Context disables stream retries.
	stream.Context()
	start := &clusterpb.ForwardCreateBlobNodeStart{
		ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1,
		ClusterId:       in.ClusterID,
		RequesterNodeId: uint64(in.RequesterNode),
		TargetNodeId:    uint64(in.TargetNode),
		Principal:       principalToProto(in.Principal),
		Metadata:        in.Metadata,
	}
	if err := stream.Send(&clusterpb.ForwardCreateBlobNodeRequest{Part: &clusterpb.ForwardCreateBlobNodeRequest_Start{Start: start}}); err != nil {
		return nil, blobForwardSendError(stream, err)
	}
	for {
		chunk, err := next()
		if errors.Is(err, io.EOF) {
			if err := ctx.Err(); err != nil {
				return nil, status.FromContextError(err).Err()
			}
			break
		}
		if err != nil {
			return nil, err
		}
		if err := stream.Send(&clusterpb.ForwardCreateBlobNodeRequest{Part: &clusterpb.ForwardCreateBlobNodeRequest_Chunk{Chunk: chunk}}); err != nil {
			return nil, blobForwardSendError(stream, err)
		}
	}
	out, err := stream.CloseAndRecv()
	if errors.Is(err, io.EOF) {
		return nil, status.Error(codes.Internal, "blob forwarding ended without a response")
	}
	if err != nil {
		return nil, err
	}
	if err := validateProtocol(out.GetProtocolVersion()); err != nil {
		return nil, err
	}
	return out.GetPayload(), nil
}

func blobForwardSendError(stream clusterpb.ClusterBackendService_ForwardCreateBlobNodeClient, err error) error {
	if !errors.Is(err, io.EOF) {
		return err
	}
	// Send reports EOF when the peer has closed the stream. Read the actual
	// status without half-closing: a failed send never completes the upload.
	if recvErr := stream.RecvMsg(&clusterpb.ForwardCreateBlobNodeResponse{}); recvErr != nil && !errors.Is(recvErr, io.EOF) {
		return recvErr
	}
	return status.Error(codes.Internal, "blob forwarding ended before upload completed")
}

func (s *Service) ForwardCreateBlobNode(stream clusterpb.ClusterBackendService_ForwardCreateBlobNodeServer) error {
	ctx := stream.Context()
	first, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return status.Error(codes.InvalidArgument, "blob forwarding start is required")
	}
	if err != nil {
		return err
	}
	start := first.GetStart()
	if start == nil {
		return status.Error(codes.InvalidArgument, "blob forwarding start must be sent first")
	}
	if err := s.validateBlobNodeForwarding(ctx, start); err != nil {
		return err
	}
	handler, ok := s.ClientRequestForwarder.(ForwardedBlobNodeHandler)
	if !ok {
		return status.Error(codes.FailedPrecondition, "blob node forwarder is not configured")
	}
	out, err := handler.HandleForwardedBlobNode(ctx, ForwardedBlobNode{
		ClusterID:     start.GetClusterId(),
		RequesterNode: consensus.NodeID(start.GetRequesterNodeId()),
		TargetNode:    consensus.NodeID(start.GetTargetNodeId()),
		Principal:     principalFromProto(start.GetPrincipal()),
		Metadata:      start.GetMetadata(),
	}, func() ([]byte, error) {
		frame, err := stream.Recv()
		if err != nil {
			return nil, err
		}
		if part, ok := frame.GetPart().(*clusterpb.ForwardCreateBlobNodeRequest_Chunk); ok {
			return part.Chunk, nil
		}
		return nil, status.Error(codes.InvalidArgument, "expected a blob chunk after forwarding start")
	})
	if err != nil {
		return err
	}
	return stream.SendAndClose(&clusterpb.ForwardCreateBlobNodeResponse{
		ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1,
		Payload:         out,
	})
}

func (s *Service) validateBlobNodeForwarding(ctx context.Context, start *clusterpb.ForwardCreateBlobNodeStart) error {
	if err := validateProtocol(start.GetProtocolVersion()); err != nil {
		return err
	}
	clusterID := strings.TrimSpace(s.Identity.ClusterID)
	if !s.Identity.ClusterAdmitted || clusterID == "" {
		return status.Error(codes.Unavailable, "local node is not admitted to requested cluster")
	}
	if start.GetClusterId() != clusterID {
		return status.Error(codes.PermissionDenied, "forwarded blob request cluster_id mismatch")
	}
	if start.GetRequesterNodeId() == 0 || start.GetTargetNodeId() == 0 || start.GetRequesterNodeId() == start.GetTargetNodeId() {
		return status.Error(codes.InvalidArgument, "distinct requester and target nodes are required")
	}
	if (routing.ForwardingGuard{}).IncomingDepth(ctx) != routing.DefaultMaxRouteDepth {
		return status.Error(codes.FailedPrecondition, "blob forwarding requires a single route hop")
	}
	from := metadata.ValueFromIncomingContext(ctx, routing.ForwardedFromMetadataKey)
	if len(from) != 1 || from[0] != strconv.FormatUint(start.GetRequesterNodeId(), 10) {
		return status.Error(codes.FailedPrecondition, "blob forwarding requester does not match route metadata")
	}
	if strings.TrimSpace(start.GetPrincipal().GetPrincipalId()) == "" {
		return status.Error(codes.Unauthenticated, "forwarded blob request is missing the caller principal")
	}
	return nil
}
