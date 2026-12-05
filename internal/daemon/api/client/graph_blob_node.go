package client

import (
	"context"
	"errors"
	"io"
	"path/filepath"

	daemonblob "github.com/myceldb/mycel/internal/blob/service"
	clusterbackend "github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/routing"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	domaingraph "github.com/myceldb/mycel/internal/graph/model"
	daegraph "github.com/myceldb/mycel/internal/graph/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type blobNodeRouter interface {
	forwardBlobNode(context.Context, *clientv1.CreateBlobNodeMetadata, clusterbackend.BlobNodeChunkSource) (*clientv1.CreateBlobNodeResponse, bool, error)
}

func (s *GraphService) CreateBlobNode(stream clientv1.GraphService_CreateBlobNodeServer) error {
	if s.blobs == nil {
		return status.Error(codes.Unimplemented, "blob node creation is not configured")
	}
	ctx := stream.Context()
	first, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return status.Error(codes.InvalidArgument, "blob node metadata is required")
	}
	if err != nil {
		return err
	}
	meta := first.GetMetadata()
	if meta == nil {
		return status.Error(codes.InvalidArgument, "blob node metadata must be sent before chunks")
	}
	next := func() ([]byte, error) {
		req, err := stream.Recv()
		if err != nil {
			return nil, err
		}
		if part, ok := req.GetPart().(*clientv1.CreateBlobNodeRequest_Chunk); ok {
			return part.Chunk, nil
		}
		return nil, status.Error(codes.InvalidArgument, "expected a blob chunk after metadata")
	}
	if router, ok := s.router.(blobNodeRouter); ok {
		res, forwarded, err := router.forwardBlobNode(ctx, meta, next)
		if err != nil {
			return err
		}
		if forwarded {
			return stream.SendAndClose(res)
		}
	} else if s.router != nil {
		if err := s.router.EnsureLocalTransaction(ctx, meta.GetTransactionId()); err != nil {
			return err
		}
	}
	res, err := s.createBlobNodeLocal(ctx, meta, next)
	if err != nil {
		return err
	}
	return stream.SendAndClose(res)
}

func (r *BackendClientRequestRouter) forwardBlobNode(ctx context.Context, meta *clientv1.CreateBlobNodeMetadata, next clusterbackend.BlobNodeChunkSource) (*clientv1.CreateBlobNodeResponse, bool, error) {
	if r == nil || r.clusterID == nil {
		return nil, false, nil
	}
	const operation = clientv1.GraphService_CreateBlobNode_FullMethodName
	txID := meta.GetTransactionId()
	target, err := r.targetFor("", txID)
	if err != nil {
		r.recordRouteFailure(operation, "", txID, target, err)
		return nil, false, err
	}
	if target == r.LocalNode {
		r.recordLocalDecision()
		return nil, false, nil
	}
	clusterID := r.clusterID()
	if clusterID == "" {
		err := routing.NewRouteUnavailable("cluster identity and partition routing are not ready for blob forwarding", routing.WithTargetNode(target), routing.WithLocalNode(r.LocalNode))
		r.recordRouteFailure(operation, "", txID, target, err)
		return nil, false, err
	}
	addr, err := r.addrFor(target)
	if err != nil {
		r.recordRouteFailure(operation, "", txID, target, err)
		return nil, false, err
	}
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, false, err
	}
	payload, err := proto.Marshal(meta)
	if err != nil {
		return nil, false, status.Errorf(codes.InvalidArgument, "encode blob node metadata: %v", err)
	}
	r.recordForwardAttempt()
	out, err := r.Client.ForwardCreateBlobNode(ctx, addr, clusterbackend.ForwardedBlobNode{
		ClusterID: clusterID, RequesterNode: r.LocalNode, TargetNode: target,
		Principal: principalToForwarded(principal), Metadata: payload,
	}, next)
	res := &clientv1.CreateBlobNodeResponse{}
	if err == nil {
		if decodeErr := proto.Unmarshal(out, res); decodeErr != nil || res.GetNode() == nil || res.GetBlob() == nil {
			err = status.Error(codes.Internal, "invalid forwarded blob node response")
		}
	}
	if err != nil {
		r.recordForwardFailure(operation, "", txID, target, err)
		return nil, true, err
	}
	r.recordForwardSuccess()
	return res, true, nil
}

func (h ForwardedClientHandler) HandleForwardedBlobNode(ctx context.Context, in clusterbackend.ForwardedBlobNode, next clusterbackend.BlobNodeChunkSource) ([]byte, error) {
	if h.LocalNode == 0 || in.TargetNode != h.LocalNode {
		return nil, status.Error(codes.FailedPrecondition, "forwarded blob target does not match local node")
	}
	if h.BlobForwardingClusterID == nil || h.BlobForwardingClusterID() != in.ClusterID {
		return nil, status.Error(codes.Unavailable, "cluster identity and partition routing are not ready for blob forwarding")
	}
	meta := &clientv1.CreateBlobNodeMetadata{}
	if err := decodeForwarded(in.Metadata, meta); err != nil {
		return nil, err
	}
	home, ok, err := routing.ParseTransactionHomeNode(meta.GetTransactionId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if !ok || home != h.LocalNode {
		return nil, status.Error(codes.FailedPrecondition, "forwarded blob transaction home does not match local node")
	}
	if h.Graphs == nil || h.Graphs.blobs == nil {
		return nil, status.Error(codes.Unimplemented, "blob node creation is not configured")
	}
	// Deliberately bypass routing: this RPC never forwards again, even if a
	// different node is now reachable or leads the underlying Raft group.
	res, err := h.Graphs.createBlobNodeLocal(forwardedContext(ctx, in.Principal), meta, next)
	if err != nil {
		return nil, err
	}
	out, err := encodeForwarded(res)
	return out.Payload, err
}

func (s *GraphService) createBlobNodeLocal(ctx context.Context, meta *clientv1.CreateBlobNodeMetadata, next clusterbackend.BlobNodeChunkSource) (*clientv1.CreateBlobNodeResponse, error) {
	tx, err := s.writableBlobTransaction(ctx, meta.GetTransactionId())
	if err != nil {
		return nil, err
	}
	// The storage layer consumes the upload synchronously. A canceled or
	// malformed stream returns an error, never EOF. Before a clean EOF can
	// publish content, recheck that this transaction did not expire or close.
	reader := &blobNodeChunkReader{next: func() ([]byte, error) {
		chunk, err := next()
		if errors.Is(err, io.EOF) {
			if _, txErr := s.writableBlobTransaction(ctx, meta.GetTransactionId()); txErr != nil {
				return nil, txErr
			}
		}
		return chunk, err
	}}
	blob, err := s.blobs.UploadBlob(ctx, daemonblob.UploadInput{SpaceID: tx.SpaceID, DomainID: tx.DomainID, DeclaredMimeType: meta.GetDeclaredMimeType(), OriginalFilename: meta.GetOriginalFilename(), Reader: reader})
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return nil, mapBlobError(err, "upload blob node content")
	}
	payload := structMap(meta.GetPayload())
	if payload == nil {
		payload = map[string]any{}
	}
	payload["blob_id"] = blob.BlobID
	payload["mime_type"] = blob.MimeType
	payload["size_bytes"] = blob.SizeBytes
	if blob.DeclaredMimeType != "" {
		payload["declared_mime_type"] = blob.DeclaredMimeType
	}
	if blob.OriginalFilename != "" {
		payload["original_filename"] = filepath.Base(blob.OriginalFilename)
	}
	node, err := s.graphs.CreateNode(ctx, tx, domaingraph.NodeInput{NodeID: meta.GetNodeId(), Labels: meta.GetLabels(), BlobID: blob.BlobID, Properties: structMap(meta.GetProperties()), Payload: payload})
	if err != nil {
		return nil, mapGraphError(err, "create blob node")
	}
	return &clientv1.CreateBlobNodeResponse{Node: mapProtoNode(node), Blob: mapProtoBlob(blob)}, nil
}

func (s *GraphService) writableBlobTransaction(ctx context.Context, id string) (sessionmodel.GraphTransaction, error) {
	tx, err := s.transaction(ctx, id)
	if err != nil {
		return tx, err
	}
	if tx.State != sessionmodel.TransactionStateActive {
		return tx, status.Error(codes.FailedPrecondition, "blob node transaction is not active")
	}
	if tx.Mode != sessionmodel.TransactionModeReadWrite {
		return tx, mapGraphError(daegraph.ErrReadOnly, "create blob node")
	}
	return tx, nil
}

// Each Read pulls at most one nonempty chunk. Keep terminal errors sticky:
// UploadBlob sniffs content before passing the same reader to persistence.
type blobNodeChunkReader struct {
	next     clusterbackend.BlobNodeChunkSource
	pending  []byte
	terminal error
}

func (r *blobNodeChunkReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for len(r.pending) == 0 && r.terminal == nil {
		r.pending, r.terminal = r.next()
	}
	if len(r.pending) == 0 {
		return 0, r.terminal
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}
