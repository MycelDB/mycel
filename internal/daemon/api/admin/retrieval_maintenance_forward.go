package admin

import (
	"context"

	"github.com/myceldb/mycel/internal/clustering/backend"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (s *AdminRetrievalMaintenanceService) WithIndexControlPlaneForwarding(config IndexControlPlaneForwardingConfig) *AdminRetrievalMaintenanceService {
	if s != nil {
		s.leaderForwarding = newIndexControlPlaneRaft(config)
	}
	return s
}

func (s *AdminRetrievalMaintenanceService) forwardMaintenanceIfNeeded(ctx context.Context, spaceID, operation string, req, reply proto.Message) (bool, error) {
	return s.leaderForwarding.forwardIfNeeded(ctx, spaceID, operation, req, reply)
}

func (s *AdminRetrievalMaintenanceService) HandleForwardedClientRequest(ctx context.Context, req backend.ForwardedClientRequest) (backend.ForwardedClientResponse, error) {
	if s == nil || s.leaderForwarding == nil {
		return backend.ForwardedClientResponse{}, status.Error(codes.FailedPrecondition, "retrieval maintenance forwarding is not configured")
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
	case adminv1.AdminRetrievalMaintenanceService_InspectRetrievalMaintenance_FullMethodName:
		in := new(adminv1.InspectRetrievalMaintenanceRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.InspectRetrievalMaintenance(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminRetrievalMaintenanceService_ValidateRetrievalMaintenance_FullMethodName:
		in := new(adminv1.ValidateRetrievalMaintenanceRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.ValidateRetrievalMaintenance(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminRetrievalMaintenanceService_StartRetrievalRebuild_FullMethodName:
		in := new(adminv1.StartRetrievalRebuildRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.StartRetrievalRebuild(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminRetrievalMaintenanceService_StartRetrievalCompaction_FullMethodName:
		in := new(adminv1.StartRetrievalCompactionRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.StartRetrievalCompaction(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminRetrievalMaintenanceService_StartManagedEmbeddingGeneration_FullMethodName:
		in := new(adminv1.StartManagedEmbeddingGenerationRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.StartManagedEmbeddingGeneration(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminRetrievalMaintenanceService_StartEmbeddingBackfill_FullMethodName:
		in := new(adminv1.StartEmbeddingBackfillRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.StartEmbeddingBackfill(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminRetrievalMaintenanceService_StartRetrievalReconciliation_FullMethodName:
		in := new(adminv1.StartRetrievalReconciliationRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.StartRetrievalReconciliation(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminRetrievalMaintenanceService_RetryRetrievalMaintenanceOperation_FullMethodName:
		in := new(adminv1.RetryRetrievalMaintenanceOperationRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.RetryRetrievalMaintenanceOperation(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminRetrievalMaintenanceService_GetRetrievalMaintenanceOperation_FullMethodName:
		in := new(adminv1.GetRetrievalMaintenanceOperationRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.GetRetrievalMaintenanceOperation(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminRetrievalMaintenanceService_ListRetrievalMaintenanceOperations_FullMethodName:
		in := new(adminv1.ListRetrievalMaintenanceOperationsRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.ListRetrievalMaintenanceOperations(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	case adminv1.AdminRetrievalMaintenanceService_CancelRetrievalMaintenanceOperation_FullMethodName:
		in := new(adminv1.CancelRetrievalMaintenanceOperationRequest)
		if err := decodeForwardedAdminRequest(req.Payload, in); err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		out, err := s.CancelRetrievalMaintenanceOperation(ctx, in)
		if err != nil {
			return backend.ForwardedClientResponse{}, err
		}
		return encodeForwardedAdminResponse(out)
	default:
		return backend.ForwardedClientResponse{}, status.Errorf(codes.Unimplemented, "forwarded retrieval maintenance operation %q is not supported", req.Operation)
	}
}
