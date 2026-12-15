package admin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	structured "github.com/myceldb/mycel/internal/daemon/api/structured"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	retrievalstorage "github.com/myceldb/mycel/internal/retrieval/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type AdminRetrievalStorageService struct {
	adminv1.UnimplementedAdminRetrievalStorageServiceServer
	storage *retrievalstorage.Service
	spaces  indexDomainAuthorizer
	tokens  *structured.TokenCodec
}

func NewAdminRetrievalStorageService(storage *retrievalstorage.Service, spaces indexDomainAuthorizer, tokenKey []byte) (*AdminRetrievalStorageService, error) {
	if storage == nil || spaces == nil {
		return nil, errors.New("retrieval storage service dependencies are incomplete")
	}
	tokens, err := structured.NewTokenCodec(tokenKey, "retrieval-storage-v1")
	if err != nil {
		return nil, err
	}
	return &AdminRetrievalStorageService{storage: storage, spaces: spaces, tokens: tokens}, nil
}

func (s *AdminRetrievalStorageService) InspectRetrievalStorage(ctx context.Context, req *adminv1.InspectRetrievalStorageRequest) (*adminv1.InspectRetrievalStorageResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.storage.inspect")
	if err != nil {
		return nil, err
	}
	inspection, err := s.storage.Inspect(ctx, scope)
	if err != nil {
		return nil, structured.Storage(err)
	}
	return &adminv1.InspectRetrievalStorageResponse{Inspection: storageInspectionToProto(inspection)}, nil
}

func (s *AdminRetrievalStorageService) PlanRetrievalStorageAction(ctx context.Context, req *adminv1.PlanRetrievalStorageActionRequest) (*adminv1.PlanRetrievalStorageActionResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.storage.inspect")
	if err != nil {
		return nil, err
	}
	inventoryDigest, err := storageDigest(req.GetInventoryDigest(), "inventory_digest")
	if err != nil {
		return nil, err
	}
	action, err := storageActionFromProto(req.GetAction())
	if err != nil {
		return nil, err
	}
	plan, err := s.storage.Plan(ctx, scope, action, inventoryDigest, req.GetSelectedItemIds())
	if err != nil {
		return nil, structured.Storage(err)
	}
	return &adminv1.PlanRetrievalStorageActionResponse{Plan: storagePlanToProto(plan)}, nil
}

func (s *AdminRetrievalStorageService) ApplyRetrievalStorageAction(ctx context.Context, req *adminv1.ApplyRetrievalStorageActionRequest) (*adminv1.ApplyRetrievalStorageActionResponse, error) {
	scope, principalID, err := s.authorize(ctx, req.GetScope(), "retrieval.storage.apply")
	if err != nil {
		return nil, err
	}
	planDigest, err := storageDigest(req.GetPlanDigest(), "plan_digest")
	if err != nil {
		return nil, err
	}
	operation, err := s.storage.Apply(ctx, retrievalstorage.ApplyInput{PrincipalID: principalID, Scope: scope, PlanID: req.GetPlanId(), PlanDigest: planDigest, ConfirmationToken: req.GetConfirmationToken(), VerifiedBackupSetID: req.GetVerifiedBackupSetId(), AcknowledgeExternalDataCannotRegenerate: req.GetAcknowledgeExternalDataCannotBeRegenerated(), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, structured.Storage(err)
	}
	return &adminv1.ApplyRetrievalStorageActionResponse{Operation: storageOperationToProto(operation)}, nil
}

func (s *AdminRetrievalStorageService) GetRetrievalStorageOperation(ctx context.Context, req *adminv1.GetRetrievalStorageOperationRequest) (*adminv1.GetRetrievalStorageOperationResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.storage.inspect")
	if err != nil {
		return nil, err
	}
	operation, err := s.storage.Get(scope, req.GetOperationId())
	if err != nil {
		return nil, structured.Storage(err)
	}
	return &adminv1.GetRetrievalStorageOperationResponse{Operation: storageOperationToProto(operation)}, nil
}

func (s *AdminRetrievalStorageService) ListRetrievalStorageOperations(ctx context.Context, req *adminv1.ListRetrievalStorageOperationsRequest) (*adminv1.ListRetrievalStorageOperationsResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.storage.inspect")
	if err != nil {
		return nil, err
	}
	actions := make([]retrievalstorage.Action, 0, len(req.GetAction()))
	for _, action := range req.GetAction() {
		mapped, mapErr := storageActionFromProto(action)
		if mapErr != nil {
			return nil, mapErr
		}
		actions = append(actions, mapped)
	}
	states := make([]retrievalstorage.OperationState, 0, len(req.GetState()))
	for _, state := range req.GetState() {
		mapped, mapErr := storageOperationStateFromProto(state)
		if mapErr != nil {
			return nil, mapErr
		}
		states = append(states, mapped)
	}
	values := s.storage.List(scope, actions, states)
	filter := struct {
		Actions []adminv1.RetrievalStorageAction
		States  []commonv1.OperationState
	}{req.GetAction(), req.GetState()}
	offset, err := s.pageOffset(req.GetPageToken(), scope, filter, len(values))
	if err != nil {
		return nil, err
	}
	end := pageEnd(offset, normalizePageSize(req.GetPageSize()), len(values))
	out := make([]*commonv1.LongRunningOperation, 0, end-offset)
	for _, value := range values[offset:end] {
		out = append(out, storageOperationToProto(value))
	}
	next := ""
	if end < len(values) {
		next, err = s.tokens.Seal(retrievalStoragePageToken{Version: 1, SpaceID: scope.SpaceID, DomainID: scope.DomainID, FilterSHA256: retrievalStorageFilterDigest(filter), Offset: end})
		if err != nil {
			return nil, structured.Storage(err)
		}
	}
	return &adminv1.ListRetrievalStorageOperationsResponse{Operations: out, NextPageToken: next}, nil
}

func (s *AdminRetrievalStorageService) WatchRetrievalStorageOperation(req *adminv1.WatchRetrievalStorageOperationRequest, stream adminv1.AdminRetrievalStorageService_WatchRetrievalStorageOperationServer) error {
	ctx := stream.Context()
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.storage.inspect")
	if err != nil {
		return err
	}
	sequence := req.GetCursor().GetEventSequence()
	if req.GetCursor().GetOperationId() != "" && req.GetCursor().GetOperationId() != req.GetOperationId() {
		return status.Error(codes.InvalidArgument, "operation watch cursor does not match operation_id")
	}
	if sequence != 0 && len(req.GetCursor().GetToken()) == 0 {
		return status.Error(codes.InvalidArgument, "operation watch cursor token is required")
	}
	if len(req.GetCursor().GetToken()) != 0 {
		var cursor retrievalStorageWatchToken
		if err := s.tokens.Open(string(req.GetCursor().GetToken()), &cursor); err != nil || cursor.Version != 1 || cursor.OperationID != req.GetOperationId() || cursor.SpaceID != scope.SpaceID || cursor.DomainID != scope.DomainID || cursor.Sequence != sequence {
			return status.Error(codes.InvalidArgument, "operation watch cursor is invalid")
		}
		if cursor.ExpireUnix <= time.Now().UTC().Unix() {
			return structured.Error(codes.FailedPrecondition, "CURSOR_EXPIRED", "operation watch cursor has expired", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, nil)
		}
	}
	for {
		var operation retrievalstorage.Operation
		if sequence == 0 {
			operation, err = s.storage.Get(scope, req.GetOperationId())
		} else {
			operation, err = s.storage.WaitForSequence(ctx, scope, req.GetOperationId(), sequence)
		}
		if err != nil {
			return structured.Storage(err)
		}
		sequence = operation.EventSequence
		expireTime := time.Now().UTC().Add(10 * time.Minute)
		token, err := s.tokens.Seal(retrievalStorageWatchToken{Version: 1, OperationID: operation.OperationID, SpaceID: scope.SpaceID, DomainID: scope.DomainID, Sequence: sequence, ExpireUnix: expireTime.Unix()})
		if err != nil {
			return structured.Storage(err)
		}
		cursor := &commonv1.OperationWatchCursor{OperationId: operation.OperationID, EventSequence: sequence, Token: []byte(token), ExpireTime: timestamppb.New(expireTime)}
		if err := stream.Send(&adminv1.WatchRetrievalStorageOperationResponse{EventSequence: sequence, Operation: storageOperationToProto(operation), Cursor: cursor}); err != nil {
			return err
		}
		if storageTerminalState(operation.State) {
			return nil
		}
	}
}

func (s *AdminRetrievalStorageService) CancelRetrievalStorageOperation(ctx context.Context, req *adminv1.CancelRetrievalStorageOperationRequest) (*adminv1.CancelRetrievalStorageOperationResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.storage.apply")
	if err != nil {
		return nil, err
	}
	operation, err := s.storage.Cancel(scope, req.GetOperationId())
	if err != nil {
		return nil, structured.Storage(err)
	}
	return &adminv1.CancelRetrievalStorageOperationResponse{Operation: storageOperationToProto(operation)}, nil
}

func (s *AdminRetrievalStorageService) authorize(ctx context.Context, requested *commonv1.ResourceScope, capability string) (retrievalstorage.Scope, string, error) {
	principal, err := principalFromContext(ctx)
	if err != nil {
		return retrievalstorage.Scope{}, "", err
	}
	if requested == nil || strings.TrimSpace(requested.GetSpaceId()) == "" || strings.TrimSpace(requested.GetDomainId()) == "" {
		return retrievalstorage.Scope{}, "", status.Error(codes.InvalidArgument, "scope.space_id and scope.domain_id are required")
	}
	scope := retrievalstorage.Scope{SpaceID: strings.TrimSpace(requested.GetSpaceId()), DomainID: strings.TrimSpace(requested.GetDomainId())}
	if _, err := s.spaces.GetVisibleDomain(ctx, principal.PrincipalID, scope.SpaceID, scope.DomainID, ""); err != nil {
		return retrievalstorage.Scope{}, "", status.Error(codes.PermissionDenied, "retrieval storage scope is not authorized")
	}
	if err := s.spaces.AuthorizeDomainCapability(ctx, principal.PrincipalID, scope.SpaceID, scope.DomainID, principalservice.CanonicalCapability(capability)); err != nil {
		return retrievalstorage.Scope{}, "", status.Error(codes.PermissionDenied, "retrieval storage capability is not authorized")
	}
	return scope, principal.PrincipalID, nil
}

type retrievalStoragePageToken struct {
	Version      uint32 `json:"version"`
	SpaceID      string `json:"space_id"`
	DomainID     string `json:"domain_id"`
	FilterSHA256 string `json:"filter_sha256"`
	Offset       int    `json:"offset"`
}

type retrievalStorageWatchToken struct {
	Version     uint32 `json:"version"`
	OperationID string `json:"operation_id"`
	SpaceID     string `json:"space_id"`
	DomainID    string `json:"domain_id"`
	Sequence    uint64 `json:"sequence"`
	ExpireUnix  int64  `json:"expire_unix"`
}

func (s *AdminRetrievalStorageService) pageOffset(token string, scope retrievalstorage.Scope, filter any, count int) (int, error) {
	if token == "" {
		return 0, nil
	}
	var value retrievalStoragePageToken
	if err := s.tokens.Open(token, &value); err != nil || value.Version != 1 || value.SpaceID != scope.SpaceID || value.DomainID != scope.DomainID || value.FilterSHA256 != retrievalStorageFilterDigest(filter) || value.Offset < 0 || value.Offset > count {
		return 0, status.Error(codes.InvalidArgument, "page_token is invalid or does not match the request")
	}
	return value.Offset, nil
}

func retrievalStorageFilterDigest(value any) string {
	raw, _ := json.Marshal(value)
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func storageDigest(value []byte, field string) ([32]byte, error) {
	var out [32]byte
	if len(value) != len(out) {
		return out, status.Errorf(codes.InvalidArgument, "%s must be a 32-byte digest", field)
	}
	copy(out[:], value)
	return out, nil
}

func storageInspectionToProto(value retrievalstorage.Inspection) *adminv1.RetrievalStorageInspection {
	items := make([]*adminv1.RetrievalStorageInventoryItem, 0, len(value.Items))
	for _, item := range value.Items {
		items = append(items, storageInventoryItemToProto(item))
	}
	return &adminv1.RetrievalStorageInspection{Scope: storageScopeToProto(value.Scope), InspectedRevision: domainRevision(value.Scope.DomainID, value.Revision), InventoryDigest: append([]byte(nil), value.InventoryDigest[:]...), Items: items, ReadinessBlocked: value.ReadinessBlocked, Diagnostics: storageDiagnosticsToProto(value.Diagnostics), InspectTime: timestamppb.New(value.InspectTime)}
}

func storageInventoryItemToProto(value retrievalstorage.InventoryItem) *adminv1.RetrievalStorageInventoryItem {
	return &adminv1.RetrievalStorageInventoryItem{ItemId: value.ItemID, Classification: adminv1.RetrievalStorageClassification(value.Classification), Kind: adminv1.RetrievalStorageItemKind(value.Kind), State: adminv1.RetrievalStorageItemState(value.State), Scope: storageScopeToProto(value.Scope), ResourceId: value.ResourceID, VersionId: value.VersionID, NodeId: value.NodeID, FormatId: value.FormatID, Regenerable: value.Regenerable, ExternallyGenerated: value.ExternallyGenerated, Diagnostics: storageDiagnosticsToProto(value.Diagnostics)}
}

func storagePlanToProto(value retrievalstorage.Plan) *adminv1.RetrievalStorageActionPlan {
	consequences := make([]adminv1.RetrievalStorageConsequence, len(value.Consequences))
	for index, consequence := range value.Consequences {
		consequences[index] = adminv1.RetrievalStorageConsequence(consequence)
	}
	return &adminv1.RetrievalStorageActionPlan{PlanId: value.PlanID, Scope: storageScopeToProto(value.Scope), Action: adminv1.RetrievalStorageAction(value.Action), BaseRevision: domainRevision(value.Scope.DomainID, value.BaseRevision), InventoryDigest: append([]byte(nil), value.InventoryDigest[:]...), PlanDigest: append([]byte(nil), value.PlanDigest[:]...), ConfirmationToken: append([]byte(nil), value.ConfirmationToken...), SelectedItemIds: append([]string(nil), value.SelectedItemIDs...), Consequences: consequences, Requirements: &adminv1.RetrievalStorageActionRequirements{RequiresDomainQuiescence: value.Requirements.DomainQuiescence, RequiresVerifiedBackup: value.Requirements.VerifiedBackup, RequiresExternalDataAcknowledgement: value.Requirements.ExternalDataAcknowledgment, DevelopmentOnly: value.Requirements.DevelopmentOnly}, Diagnostics: storageDiagnosticsToProto(value.Diagnostics), Applicable: value.Applicable, ExpireTime: timestamppb.New(value.ExpireTime)}
}

func storageOperationToProto(value retrievalstorage.Operation) *commonv1.LongRunningOperation {
	operation := &commonv1.LongRunningOperation{OperationId: value.OperationID, OperationType: storageOperationType(value.Action), Scope: &commonv1.OperationScope{SpaceId: value.Scope.SpaceID, DomainId: value.Scope.DomainID}, Target: &commonv1.OperationTarget{ResourceType: "retrieval_storage_inventory", ResourceId: value.Scope.DomainID}, State: commonv1.OperationState(value.State), Progress: &commonv1.OperationProgress{CompletedUnits: value.CompletedUnits, TotalUnits: value.TotalUnits, Unit: "items", Stage: value.Stage}, Cancellable: value.Cancellable, LogicalIntentRevision: domainRevision(value.Scope.DomainID, value.LogicalRevision), CreateTime: timestamppb.New(value.CreateTime), UpdateTime: timestamppb.New(value.UpdateTime)}
	if value.TerminalReason != "" {
		operation.TerminalError = &commonv1.MycelErrorDetail{Reason: value.TerminalReason, RetryDisposition: commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION}
	}
	return operation
}

func storageDiagnosticsToProto(values []retrievalstorage.Diagnostic) []*commonv1.ValidationDiagnostic {
	out := make([]*commonv1.ValidationDiagnostic, 0, len(values))
	for _, value := range values {
		out = append(out, &commonv1.ValidationDiagnostic{Code: value.Code, Severity: commonv1.DiagnosticSeverity(value.Severity), Path: value.Field, Message: value.Message})
	}
	return out
}

func storageScopeToProto(value retrievalstorage.Scope) *commonv1.ResourceScope {
	return &commonv1.ResourceScope{SpaceId: value.SpaceID, DomainId: value.DomainID}
}

func storageActionFromProto(value adminv1.RetrievalStorageAction) (retrievalstorage.Action, error) {
	action := retrievalstorage.Action(value)
	if action < retrievalstorage.ActionValidate || action > retrievalstorage.ActionResetAuthoritativeEmbeddings {
		return 0, status.Error(codes.InvalidArgument, "action is required")
	}
	return action, nil
}

func storageOperationStateFromProto(value commonv1.OperationState) (retrievalstorage.OperationState, error) {
	state := retrievalstorage.OperationState(value)
	if state < retrievalstorage.OperationStatePending || state > retrievalstorage.OperationStateCancelled {
		return 0, status.Error(codes.InvalidArgument, "operation state filter is invalid")
	}
	return state, nil
}

func storageOperationType(action retrievalstorage.Action) string {
	switch action {
	case retrievalstorage.ActionValidate:
		return "retrieval_storage.validate"
	case retrievalstorage.ActionRebuildDerived:
		return "retrieval_storage.rebuild_derived"
	case retrievalstorage.ActionArchiveAmbiguousLegacy:
		return "retrieval_storage.archive_ambiguous_legacy"
	case retrievalstorage.ActionResetAuthoritativeEmbeddings:
		return "retrieval_storage.reset_authoritative_embeddings"
	default:
		return "retrieval_storage.unknown"
	}
}

func storageTerminalState(value retrievalstorage.OperationState) bool {
	return value == retrievalstorage.OperationStateSucceeded || value == retrievalstorage.OperationStateFailed || value == retrievalstorage.OperationStateCancelled
}
