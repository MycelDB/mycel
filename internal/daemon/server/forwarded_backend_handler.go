package server

import (
	"context"
	"strings"

	"github.com/myceldb/mycel/internal/clustering/backend"
	adminapi "github.com/myceldb/mycel/internal/daemon/api/admin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type forwardedBackendHandler struct {
	client      backend.ForwardedClientRequestHandler
	index       *adminapi.AdminIndexService
	maintenance *adminapi.AdminRetrievalMaintenanceService
}

func (h forwardedBackendHandler) HandleForwardedBlobNode(ctx context.Context, in backend.ForwardedBlobNode, next backend.BlobNodeChunkSource) ([]byte, error) {
	handler, ok := h.client.(backend.ForwardedBlobNodeHandler)
	if !ok {
		return nil, status.Error(codes.FailedPrecondition, "blob node forwarder is not configured")
	}
	return handler.HandleForwardedBlobNode(ctx, in, next)
}

func (h forwardedBackendHandler) HandleForwardedClientRequest(ctx context.Context, req backend.ForwardedClientRequest) (backend.ForwardedClientResponse, error) {
	switch {
	case strings.HasPrefix(req.Operation, "/mycel.admin.v1.AdminIndexService/"):
		if h.index == nil {
			return backend.ForwardedClientResponse{}, status.Error(codes.Unimplemented, "forwarded index service is not configured")
		}
		return h.index.HandleForwardedClientRequest(ctx, req)
	case strings.HasPrefix(req.Operation, "/mycel.admin.v1.AdminRetrievalMaintenanceService/"):
		if h.maintenance == nil {
			return backend.ForwardedClientResponse{}, status.Error(codes.Unimplemented, "forwarded retrieval maintenance service is not configured")
		}
		return h.maintenance.HandleForwardedClientRequest(ctx, req)
	default:
		if h.client == nil {
			return backend.ForwardedClientResponse{}, status.Error(codes.Unimplemented, "forwarded client service is not configured")
		}
		return h.client.HandleForwardedClientRequest(ctx, req)
	}
}
