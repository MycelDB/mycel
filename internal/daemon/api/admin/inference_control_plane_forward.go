package admin

import (
	"context"
	"encoding/json"
	"strings"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	"github.com/myceldb/mycel/internal/clustering/backend"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type inferenceControlPlaneReadEnvelope struct {
	Operation string `json:"operation"`
	Payload   []byte `json:"payload"`
}

func (s *AdminInferenceService) ForwardInferenceControlPlaneRead(ctx context.Context, operation string, payload []byte) ([]byte, bool, error) {
	caller, ok := daemonauth.PrincipalFromContext(ctx)
	if !ok || strings.TrimSpace(caller.PrincipalID) == "" || strings.TrimSpace(caller.AuthSessionID) == "" {
		// Internal callers without an authenticated ingress remain leader-only;
		// they must not be converted into unauthenticated cross-node reads.
		return nil, false, nil
	}
	r := s.embeddingCatalogRaft
	if r == nil {
		return nil, false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, embeddingCatalogTimeout)
	defer cancel()
	route, err := r.route()
	if err != nil {
		return nil, true, err
	}
	if route.local == route.state.Leader {
		return nil, false, nil
	}
	envelope, err := json.Marshal(inferenceControlPlaneReadEnvelope{Operation: strings.TrimSpace(operation), Payload: payload})
	if err != nil {
		return nil, true, status.Error(codes.Internal, "encode inference control-plane read")
	}
	reply := new(wrapperspb.BytesValue)
	if err := r.forwardPayload(ctx, route, caller, backend.EmbeddingCatalogInferenceControlPlaneRead, envelope, reply); err != nil {
		return nil, true, err
	}
	if err := s.finishEmbeddingCatalogInternalRead(ctx, caller, route, nil); err != nil {
		return nil, true, err
	}
	return reply.GetValue(), true, nil
}

type forwardedInferenceControlPlaneRead struct {
	Scope           domaininference.ResourceScope          `json:"scope"`
	Kind            domaininference.CatalogResourceKind    `json:"kind"`
	ID              string                                 `json:"id"`
	ResourceID      string                                 `json:"resource_id"`
	ProfileID       string                                 `json:"profile_id"`
	PolicyID        string                                 `json:"policy_id"`
	ClaimID         string                                 `json:"claim_id"`
	EmbeddingTypeID string                                 `json:"embedding_type_id"`
	VersionID       string                                 `json:"version_id"`
	IncludeDeleted  bool                                   `json:"include_deleted"`
	After           uint64                                 `json:"after"`
	BudgetVersionID string                                 `json:"budget_version_id"`
	Workload        domaininference.InferenceWorkloadScope `json:"workload"`
}

func decodeForwardedInferenceControlPlaneRead(payload []byte) (forwardedInferenceControlPlaneRead, error) {
	var read forwardedInferenceControlPlaneRead
	if err := json.Unmarshal(payload, &read); err != nil {
		return read, status.Error(codes.InvalidArgument, "invalid inference control-plane read request")
	}
	return read, nil
}

func encodeForwardedInferenceControlPlaneRead(value any) (proto.Message, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return nil, status.Error(codes.Internal, "encode inference control-plane read response")
	}
	return &wrapperspb.BytesValue{Value: payload}, nil
}

// readForwardedInferenceControlPlane is called only after the authenticated
// backend hop has validated the current System leader and caller session. The
// target repeats the public capability and scope check before executing
// the authoritative module read directly; it never forwards again.
func (s *AdminInferenceService) readForwardedInferenceControlPlane(ctx context.Context, operation string, payload []byte) (proto.Message, error) {
	read, err := decodeForwardedInferenceControlPlaneRead(payload)
	if err != nil {
		return nil, err
	}
	if err := s.authorizeForwardedInferenceControlPlaneRead(ctx, operation, read); err != nil {
		return nil, err
	}
	switch operation {
	case "get_catalog_resource":
		authority, ok := s.inference.(InferenceCatalogAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "inference catalog authority is unavailable")
		}
		value, err := authority.GetInferenceCatalogResource(ctx, read.Scope, read.Kind, read.ID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "list_catalog_resources":
		authority, ok := s.inference.(InferenceCatalogAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "inference catalog authority is unavailable")
		}
		value, err := authority.ListInferenceCatalogResources(ctx, read.Scope, read.Kind)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "get_catalog_version":
		authority, ok := s.inference.(InferenceCatalogAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "inference catalog authority is unavailable")
		}
		value, err := authority.GetInferenceCatalogVersion(ctx, read.Scope, read.ID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "list_catalog_versions":
		authority, ok := s.inference.(InferenceCatalogAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "inference catalog authority is unavailable")
		}
		value, err := authority.ListInferenceCatalogVersions(ctx, read.Scope, read.Kind, read.ResourceID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "control_plane_revision":
		authority, ok := s.inference.(ManagedInferenceAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "managed inference authority is unavailable")
		}
		value, err := authority.InferenceControlPlaneRevision(ctx)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "get_profile":
		authority, ok := s.inference.(ManagedInferenceAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "managed inference authority is unavailable")
		}
		value, err := authority.GetInferenceProfile(ctx, read.Scope, read.ID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "list_profiles":
		authority, ok := s.inference.(ManagedInferenceAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "managed inference authority is unavailable")
		}
		value, err := authority.ListInferenceProfiles(ctx, read.Scope, read.IncludeDeleted)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "get_profile_version":
		authority, ok := s.inference.(ManagedInferenceAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "managed inference authority is unavailable")
		}
		value, err := authority.GetInferenceProfileVersion(ctx, read.Scope, read.ID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "list_profile_versions":
		authority, ok := s.inference.(ManagedInferenceAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "managed inference authority is unavailable")
		}
		value, err := authority.ListInferenceProfileVersions(ctx, read.Scope, read.ProfileID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "get_profile_claim":
		authority, ok := s.inference.(ManagedInferenceAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "managed inference authority is unavailable")
		}
		value, err := authority.GetInferenceProfileClaim(ctx, read.Scope, read.ClaimID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "list_profile_usage":
		authority, ok := s.inference.(ManagedInferenceAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "managed inference authority is unavailable")
		}
		value, err := authority.ListInferenceProfileUsage(ctx, read.Scope, read.ProfileID, read.VersionID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "get_budget_policy":
		authority, ok := s.inference.(ManagedInferenceAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "managed inference authority is unavailable")
		}
		value, err := authority.GetInferenceBudgetPolicy(ctx, read.Scope, read.ID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "list_budget_policies":
		authority, ok := s.inference.(ManagedInferenceAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "managed inference authority is unavailable")
		}
		value, err := authority.ListInferenceBudgetPolicies(ctx, read.Scope)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "get_budget_policy_version":
		authority, ok := s.inference.(ManagedInferenceAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "managed inference authority is unavailable")
		}
		value, err := authority.GetInferenceBudgetPolicyVersion(ctx, read.Scope, read.ID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "list_budget_policy_versions":
		authority, ok := s.inference.(ManagedInferenceAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "managed inference authority is unavailable")
		}
		value, err := authority.ListInferenceBudgetPolicyVersions(ctx, read.Scope, read.PolicyID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "get_credential":
		authority, ok := s.inference.(InferenceCredentialAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "inference credential authority is unavailable")
		}
		value, err := authority.GetInferenceCredential(ctx, read.Scope, read.ID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "list_credentials":
		authority, ok := s.inference.(InferenceCredentialAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "inference credential authority is unavailable")
		}
		value, err := authority.ListInferenceCredentials(ctx, read.Scope)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "get_credential_grant":
		authority, ok := s.inference.(InferenceAuthorizationAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "inference authorization authority is unavailable")
		}
		value, err := authority.GetInferenceCredentialGrant(ctx, read.Scope, read.ID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "list_credential_grants":
		authority, ok := s.inference.(InferenceAuthorizationAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "inference authorization authority is unavailable")
		}
		value, err := authority.ListInferenceCredentialGrants(ctx, read.Scope)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "get_authorization_policy":
		authority, ok := s.inference.(InferenceAuthorizationAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "inference authorization authority is unavailable")
		}
		value, err := authority.GetInferenceAuthorizationPolicy(ctx, read.Scope, read.ID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "list_authorization_policies":
		authority, ok := s.inference.(InferenceAuthorizationAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "inference authorization authority is unavailable")
		}
		value, err := authority.ListInferenceAuthorizationPolicies(ctx, read.Scope)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "get_attempt":
		authority, ok := s.inference.(InferenceAttemptAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "inference attempt authority is unavailable")
		}
		value, err := authority.GetInferenceAttempt(ctx, read.Scope, read.ID)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "list_attempts":
		authority, ok := s.inference.(InferenceAttemptAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "inference attempt authority is unavailable")
		}
		value, err := authority.ListInferenceAttempts(ctx, read.Scope)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "list_attempt_events":
		authority, ok := s.inference.(InferenceAttemptAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "inference attempt authority is unavailable")
		}
		value, err := authority.ListInferenceAttemptEvents(ctx, read.Scope, read.After)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "list_embedding_type_usage_claims":
		catalog, err := s.requireEmbeddingTypeCatalog()
		if err != nil {
			return nil, err
		}
		value, err := catalog.ListUsageClaims(ctx, catalogmodel.EmbeddingTypeID(read.EmbeddingTypeID))
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	case "get_budget_usage":
		authority, ok := s.inference.(ManagedInferenceAuthority)
		if !ok || authority == nil {
			return nil, status.Error(codes.Unavailable, "managed inference authority is unavailable")
		}
		value, err := authority.GetInferenceBudgetUsage(ctx, read.Scope, read.BudgetVersionID, read.Workload)
		if err != nil {
			return nil, err
		}
		return encodeForwardedInferenceControlPlaneRead(value)
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unknown inference control-plane read operation %q", operation)
	}
}

func (s *AdminInferenceService) authorizeForwardedInferenceControlPlaneRead(ctx context.Context, operation string, read forwardedInferenceControlPlaneRead) error {
	var capability string
	switch operation {
	case "get_catalog_resource", "list_catalog_resources", "get_catalog_version", "list_catalog_versions":
		capability = capInferenceCatalogRead
	case "get_profile", "list_profiles", "get_profile_version", "list_profile_versions", "get_profile_claim", "list_profile_usage":
		capability = capInferenceProfileRead
	case "get_budget_policy", "list_budget_policies", "get_budget_policy_version", "list_budget_policy_versions", "get_budget_usage":
		capability = capInferenceBudgetRead
	case "get_credential", "list_credentials":
		capability = capInferenceCredentialRead
	case "get_credential_grant", "list_credential_grants", "get_authorization_policy", "list_authorization_policies":
		capability = capInferenceAuthorizationRead
	case "get_attempt", "list_attempts", "list_attempt_events":
		capability = capInferenceAttemptRead
	case "list_embedding_type_usage_claims":
		_, err := s.requireInferenceCapability(ctx, capEmbeddingTypeRead, inferenceScope("", ""))
		return err
	case "control_plane_revision":
		// This read only builds the result of an already authorized mutation.
		// The backend hop revalidates the authenticated session, while the
		// mutation's capability check remains the authority.
		return nil
	default:
		return status.Errorf(codes.InvalidArgument, "unknown inference control-plane read operation %q", operation)
	}
	_, err := s.requireInferenceCapability(ctx, capability, inferenceScope(read.Scope.SpaceID, read.Scope.DomainID))
	return err
}
