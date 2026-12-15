package admin

import (
	"context"
	"strings"

	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	daemoninference "github.com/myceldb/mycel/internal/inference/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *AdminInferenceService) CreateInferenceCredential(ctx context.Context, req *adminv1.CreateInferenceCredentialRequest) (*adminv1.CreateInferenceCredentialResponse, error) {
	authority, scope, err := s.inferenceCredentialAuthority(ctx, req.GetScope(), capInferenceCredentialManage)
	if err != nil {
		return nil, err
	}
	secret := append([]byte(nil), req.GetSecretValue()...)
	defer zeroAdminSecret(secret)
	item, err := authority.CreateInferenceCredential(ctx, daemoninference.CreateInferenceCredentialInput{ID: req.GetInferenceCredentialId(), Scope: scope, Key: req.GetKey(), DisplayName: req.GetDisplayName(), EndpointID: req.GetEndpointId(), AuthType: managedCredentialAuthTypeFromProto(req.GetAuthType()), SecretValue: secret, Labels: req.GetLabels(), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateInferenceCredentialResponse{Credential: inferenceCredentialMetadataToProto(item)}, nil
}

func (s *AdminInferenceService) GetInferenceCredentialMetadata(ctx context.Context, req *adminv1.GetInferenceCredentialMetadataRequest) (*adminv1.GetInferenceCredentialMetadataResponse, error) {
	authority, scope, err := s.inferenceCredentialAuthority(ctx, req.GetScope(), capInferenceCredentialRead)
	if err != nil {
		return nil, err
	}
	item, err := authority.GetInferenceCredential(ctx, scope, req.GetInferenceCredentialId())
	if err != nil {
		return nil, err
	}
	return &adminv1.GetInferenceCredentialMetadataResponse{Credential: inferenceCredentialMetadataToProto(item)}, nil
}

func (s *AdminInferenceService) ListInferenceCredentials(ctx context.Context, req *adminv1.ListInferenceCredentialsRequest) (*adminv1.ListInferenceCredentialsResponse, error) {
	authority, scope, err := s.inferenceCredentialAuthority(ctx, req.GetScope(), capInferenceCredentialRead)
	if err != nil {
		return nil, err
	}
	items, err := authority.ListInferenceCredentials(ctx, scope)
	if err != nil {
		return nil, err
	}
	statuses := map[domaininference.ManagedCredentialStatus]bool{}
	for _, value := range req.GetStatus() {
		if statusValue := managedCredentialStatusFromProto(value); statusValue != "" {
			statuses[statusValue] = true
		}
	}
	filtered := items[:0]
	for _, item := range items {
		if req.GetEndpointId() != "" && item.EndpointID != req.GetEndpointId() {
			continue
		}
		if len(statuses) > 0 && !statuses[item.Status] {
			continue
		}
		filtered = append(filtered, item)
	}
	page, next, err := paginateAdminInference(filtered, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListInferenceCredentialsResponse{NextPageToken: next}
	for _, item := range page {
		response.Credentials = append(response.Credentials, inferenceCredentialMetadataToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) RotateInferenceCredential(ctx context.Context, req *adminv1.RotateInferenceCredentialRequest) (*adminv1.RotateInferenceCredentialResponse, error) {
	authority, scope, err := s.inferenceCredentialAuthority(ctx, req.GetScope(), capInferenceCredentialManage)
	if err != nil {
		return nil, err
	}
	secret := append([]byte(nil), req.GetSecretValue()...)
	defer zeroAdminSecret(secret)
	item, err := authority.RotateInferenceCredential(ctx, daemoninference.RotateInferenceCredentialInput{Scope: scope, CredentialID: req.GetInferenceCredentialId(), SecretValue: secret, ExpectedETag: etagFromProto(req.GetPrecondition()), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, err
	}
	return &adminv1.RotateInferenceCredentialResponse{Credential: inferenceCredentialMetadataToProto(item)}, nil
}

func (s *AdminInferenceService) SetInferenceCredentialStatus(ctx context.Context, req *adminv1.SetInferenceCredentialStatusRequest) (*adminv1.SetInferenceCredentialStatusResponse, error) {
	authority, scope, err := s.inferenceCredentialAuthority(ctx, req.GetScope(), capInferenceCredentialManage)
	if err != nil {
		return nil, err
	}
	target := managedCredentialStatusFromProto(req.GetStatus())
	if target == "" {
		return nil, status.Error(codes.InvalidArgument, "inference credential status is required")
	}
	item, err := authority.SetInferenceCredentialStatus(ctx, scope, req.GetInferenceCredentialId(), target, req.GetReason(), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.SetInferenceCredentialStatusResponse{Credential: inferenceCredentialMetadataToProto(item)}, nil
}

func (s *AdminInferenceService) DeleteInferenceCredential(ctx context.Context, req *adminv1.DeleteInferenceCredentialRequest) (*adminv1.DeleteInferenceCredentialResponse, error) {
	authority, scope, err := s.inferenceCredentialAuthority(ctx, req.GetScope(), capInferenceCredentialManage)
	if err != nil {
		return nil, err
	}
	item, err := authority.DeleteInferenceCredential(ctx, scope, req.GetInferenceCredentialId(), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.DeleteInferenceCredentialResponse{InferenceCredentialId: item.ID, DeleteTime: timestamppb.New(item.DeleteTime), AuthorizationRevision: digestBytes(item.AuthorizationRevisionToken)}, nil
}

func (s *AdminInferenceService) inferenceCredentialAuthority(ctx context.Context, rawScope *commonv1.ResourceScope, capability string) (InferenceCredentialAuthority, domaininference.ResourceScope, error) {
	authority, ok := s.inference.(InferenceCredentialAuthority)
	if !ok || authority == nil {
		return nil, domaininference.ResourceScope{}, status.Error(codes.FailedPrecondition, "replacement inference credential authority is unavailable")
	}
	scope, access, err := inferenceResourceScopeFromProto(rawScope)
	if err != nil {
		return nil, domaininference.ResourceScope{}, err
	}
	if _, err := s.requireInferenceCapability(ctx, capability, access); err != nil {
		return nil, domaininference.ResourceScope{}, err
	}
	return authority, scope, nil
}

func inferenceCredentialMetadataToProto(item domaininference.InferenceCredential) *adminv1.InferenceCredentialMetadata {
	return &adminv1.InferenceCredentialMetadata{InferenceCredentialId: item.ID, Scope: inferenceScopeToProto(item.Scope), Key: item.Key, DisplayName: item.DisplayName, EndpointId: item.EndpointID, AuthType: managedCredentialAuthTypeToProto(item.AuthType), Status: managedCredentialStatusToProto(item.Status), CurrentSecretVersion: item.CurrentSecretVersion, SecretSuffix: item.SecretSuffix, Etag: digestBytes(item.ETag), AuthorizationRevision: digestBytes(item.AuthorizationRevisionToken), Labels: copyCatalogStringMap(item.Labels), CreateTime: timestamppb.New(item.CreateTime), UpdateTime: timestamppb.New(item.UpdateTime), RotateTime: timestampOrNil(item.RotateTime), RevokeTime: timestampOrNil(item.RevokeTime)}
}

func managedCredentialAuthTypeFromProto(value commonv1.InferenceCredentialAuthType) domaininference.CredentialAuthType {
	switch value {
	case commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_NONE:
		return domaininference.CredentialAuthNone
	case commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_API_KEY:
		return domaininference.CredentialAuthAPIKey
	case commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_BEARER:
		return domaininference.CredentialAuthBearer
	case commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_BASIC:
		return domaininference.CredentialAuthBasic
	default:
		return ""
	}
}

func managedCredentialAuthTypeToProto(value domaininference.CredentialAuthType) commonv1.InferenceCredentialAuthType {
	switch value {
	case domaininference.CredentialAuthNone:
		return commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_NONE
	case domaininference.CredentialAuthAPIKey:
		return commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_API_KEY
	case domaininference.CredentialAuthBearer:
		return commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_BEARER
	case domaininference.CredentialAuthBasic:
		return commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_BASIC
	default:
		return commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_UNSPECIFIED
	}
}

func managedCredentialStatusFromProto(value commonv1.InferenceCredentialStatus) domaininference.ManagedCredentialStatus {
	if value == commonv1.InferenceCredentialStatus_INFERENCE_CREDENTIAL_STATUS_UNSPECIFIED {
		return ""
	}
	return domaininference.ManagedCredentialStatus(strings.TrimPrefix(value.String(), "INFERENCE_CREDENTIAL_STATUS_"))
}

func managedCredentialStatusToProto(value domaininference.ManagedCredentialStatus) commonv1.InferenceCredentialStatus {
	return commonv1.InferenceCredentialStatus(commonv1.InferenceCredentialStatus_value["INFERENCE_CREDENTIAL_STATUS_"+string(value)])
}

func zeroAdminSecret(value []byte) {
	for index := range value {
		value[index] = 0
	}
}
