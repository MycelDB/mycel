package admin

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	"github.com/myceldb/mycel/internal/clustering/backend"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type embeddingCatalogUsageClaimRead struct {
	UsageClaimID string `json:"usage_claim_id"`
}

// ForwardEmbeddingTypeRead and ForwardUsageClaimRead implement the explicit
// cross-group bridge used by domain-owned operations. The caller is already
// authorized by the outer operation; the peer hop still carries and
// revalidates the authenticated caller session. It must not impose the public
// System-scoped embedding-catalog capability a second time.
func (s *AdminInferenceService) ForwardEmbeddingTypeRead(ctx context.Context, id catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error) {
	reply := new(adminv1.GetEmbeddingTypeResponse)
	request, err := proto.Marshal(&adminv1.GetEmbeddingTypeRequest{EmbeddingTypeId: string(id)})
	if err != nil {
		return catalogmodel.EmbeddingType{}, status.Error(codes.Internal, "encode embedding type read")
	}
	err = s.forwardInternalEmbeddingCatalogRead(ctx, backend.EmbeddingCatalogInternalGet, request, reply)
	if err != nil {
		return catalogmodel.EmbeddingType{}, err
	}
	return embeddingTypeFromProto(reply.GetEmbeddingType())
}

func (s *AdminInferenceService) ForwardDomainAccessPopulationRead(ctx context.Context, spaceID, domainID string) (principalservice.DomainAccessPopulation, error) {
	payload, err := json.Marshal(struct {
		SpaceID  string `json:"space_id"`
		DomainID string `json:"domain_id"`
	}{SpaceID: spaceID, DomainID: domainID})
	if err != nil {
		return principalservice.DomainAccessPopulation{}, status.Error(codes.Internal, "encode domain access population read")
	}
	reply := new(wrapperspb.BytesValue)
	if err := s.forwardInternalEmbeddingCatalogRead(ctx, backend.EmbeddingCatalogInternalPopulationGet, payload, reply); err != nil {
		return principalservice.DomainAccessPopulation{}, err
	}
	var population principalservice.DomainAccessPopulation
	if err := json.Unmarshal(reply.GetValue(), &population); err != nil || population.Class == "" || population.MembershipPolicyFingerprint == "" || population.AuthorizationRevision == "" {
		return principalservice.DomainAccessPopulation{}, status.Error(codes.Unavailable, "invalid domain access population response from System leader")
	}
	return population, nil
}

func (s *AdminInferenceService) ForwardUsageClaimsRead(ctx context.Context, id catalogmodel.EmbeddingTypeID) ([]catalogmodel.UsageClaim, error) {
	payload, err := json.Marshal(forwardedInferenceControlPlaneRead{EmbeddingTypeID: string(id)})
	if err != nil {
		return nil, status.Error(codes.Internal, "encode embedding type usage claims read")
	}
	encoded, forwarded, err := s.ForwardInferenceControlPlaneRead(ctx, "list_embedding_type_usage_claims", payload)
	if err != nil {
		return nil, err
	}
	if !forwarded {
		return nil, errEmbeddingCatalogRoute
	}
	var claims []catalogmodel.UsageClaim
	if err := json.Unmarshal(encoded, &claims); err != nil {
		return nil, status.Error(codes.Unavailable, "invalid embedding type usage claims response from System leader")
	}
	return claims, nil
}

func (s *AdminInferenceService) ForwardUsageClaimRead(ctx context.Context, id catalogmodel.UsageClaimID) (catalogmodel.UsageClaim, error) {
	payload, err := json.Marshal(embeddingCatalogUsageClaimRead{UsageClaimID: string(id)})
	if err != nil {
		return catalogmodel.UsageClaim{}, status.Error(codes.Internal, "encode usage claim read")
	}
	reply := new(adminv1.ListEmbeddingTypeUsageClaimsResponse)
	err = s.forwardInternalEmbeddingCatalogRead(ctx, backend.EmbeddingCatalogInternalUsageClaimGet, payload, reply)
	if err != nil {
		return catalogmodel.UsageClaim{}, err
	}
	claims := reply.GetUsageClaims()
	if len(claims) != 1 {
		return catalogmodel.UsageClaim{}, status.Error(codes.Unavailable, "invalid usage claim response from System leader")
	}
	return usageClaimFromProto(claims[0])
}

func (s *AdminInferenceService) forwardInternalEmbeddingCatalogRead(ctx context.Context, operation backend.EmbeddingCatalogOperation, payload []byte, reply proto.Message) error {
	r := s.embeddingCatalogRaft
	if r == nil {
		return errEmbeddingCatalogRoute
	}
	caller, err := managedQueryCaller(ctx)
	if err != nil {
		return err
	}
	route, err := r.route()
	if err != nil || route.local == route.state.Leader {
		return errEmbeddingCatalogRoute
	}
	forwardErr := r.forwardPayload(ctx, route, caller, operation, payload, reply)
	return s.finishEmbeddingCatalogInternalRead(ctx, caller, route, forwardErr)
}

func embeddingTypeFromProto(value *adminv1.EmbeddingType) (catalogmodel.EmbeddingType, error) {
	if value == nil {
		return catalogmodel.EmbeddingType{}, status.Error(codes.Unavailable, "embedding catalog response is incomplete")
	}
	contract, err := embeddingNumericalContractFromProto(value.GetNumericalContract())
	if err != nil {
		return catalogmodel.EmbeddingType{}, status.Error(codes.Unavailable, "invalid embedding catalog response")
	}
	return catalogmodel.EmbeddingType{
		ID:                    catalogmodel.EmbeddingTypeID(value.GetEmbeddingTypeId()),
		Key:                   value.GetKey(),
		DisplayName:           value.GetDisplayName(),
		Description:           value.GetDescription(),
		SpaceID:               value.GetSpaceId(),
		Dimensions:            value.GetDimensions(),
		NumericalContract:     contract,
		StructuralFingerprint: hex.EncodeToString(value.GetStructuralFingerprint()),
		Lifecycle:             embeddingLifecycleFromProto(value.GetLifecycle()),
		ETag:                  hex.EncodeToString(value.GetEtag()),
		Labels:                cloneStringMap(value.GetLabels()),
		CreatedAt:             protoTime(value.GetCreateTime()),
		UpdatedAt:             protoTime(value.GetUpdateTime()),
		DeletedAt:             protoTime(value.GetDeleteTime()),
	}, nil
}

func usageClaimFromProto(value *adminv1.EmbeddingTypeUsageClaim) (catalogmodel.UsageClaim, error) {
	if value == nil || value.GetRootResource() == nil {
		return catalogmodel.UsageClaim{}, status.Error(codes.Unavailable, "usage claim response is incomplete")
	}
	rootScope := value.GetRootResource().GetScope()
	rootClass, ok := claimRootClassFromProto(value.GetRootClass())
	if !ok {
		return catalogmodel.UsageClaim{}, status.Error(codes.Unavailable, "invalid usage claim root class")
	}
	claimState := claimStateFromProto(value.GetState())
	if claimState == "" {
		return catalogmodel.UsageClaim{}, status.Error(codes.Unavailable, "invalid usage claim state")
	}
	diagnostic := ""
	if diagnostics := value.GetDiagnostics(); len(diagnostics) > 0 && diagnostics[0] != nil {
		diagnostic = diagnostics[0].GetMessage()
	}
	claim := catalogmodel.UsageClaim{
		ID:                       catalogmodel.UsageClaimID(value.GetUsageClaimId()),
		EmbeddingTypeID:          catalogmodel.EmbeddingTypeID(value.GetEmbeddingTypeId()),
		EmbeddingTypeFingerprint: hex.EncodeToString(value.GetEmbeddingTypeFingerprint()),
		OwnerPartitionID:         value.GetOwnerPartitionId(),
		Root: catalogmodel.ResourceIdentity{
			ResourceType: value.GetRootResource().GetResourceType(),
			ResourceID:   value.GetRootResource().GetResourceId(),
			VersionID:    value.GetRootResource().GetVersionId(),
		},
		RootClass:              rootClass,
		State:                  claimState,
		OperationIdentity:      value.GetOperationIdentity(),
		PartitionFence:         value.GetPartitionFence(),
		RetirementAcknowledged: value.GetRetirementAcknowledged(),
		Diagnostic:             diagnostic,
		CreatedAt:              protoTime(value.GetCreateTime()),
		BoundAt:                protoTime(value.GetBindTime()),
		ReleasedAt:             protoTime(value.GetReleaseTime()),
		UpdatedAt:              protoTime(value.GetUpdateTime()),
	}
	if rootScope != nil {
		claim.Root.SpaceID = rootScope.GetSpaceId()
		claim.Root.DomainID = rootScope.GetDomainId()
	}
	return claim, nil
}

func claimRootClassFromProto(value adminv1.EmbeddingTypeClaimRootClass) (catalogmodel.ClaimRootClass, bool) {
	switch value {
	case adminv1.EmbeddingTypeClaimRootClass_EMBEDDING_TYPE_CLAIM_ROOT_CLASS_DEFINITION_VERSION:
		return catalogmodel.ClaimRootDefinitionVersion, true
	case adminv1.EmbeddingTypeClaimRootClass_EMBEDDING_TYPE_CLAIM_ROOT_CLASS_INDEX_VERSION:
		return catalogmodel.ClaimRootIndexVersion, true
	case adminv1.EmbeddingTypeClaimRootClass_EMBEDDING_TYPE_CLAIM_ROOT_CLASS_INFERENCE_PROFILE_VERSION:
		return catalogmodel.ClaimRootInferenceProfileVersion, true
	case adminv1.EmbeddingTypeClaimRootClass_EMBEDDING_TYPE_CLAIM_ROOT_CLASS_STANDALONE_COLLECTION_VERSION:
		return catalogmodel.ClaimRootStandaloneCollection, true
	default:
		return "", false
	}
}

func protoTime(value *timestamppb.Timestamp) time.Time {
	if value == nil {
		return time.Time{}
	}
	return value.AsTime()
}
