package admin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	structured "github.com/myceldb/mycel/internal/daemon/api/structured"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
	profileservice "github.com/myceldb/mycel/internal/search/profile/service"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type searchProfileCatalog interface {
	CreateProfile(context.Context, profileservice.CreateProfileInput) (profilemodel.Profile, uint64, error)
	GetProfile(context.Context, profileservice.Scope, profilemodel.ProfileID, uint64) (profilemodel.Profile, uint64, error)
	ListProfiles(context.Context, profileservice.Scope, bool, uint64) ([]profilemodel.Profile, uint64, error)
	CreateVersion(context.Context, profileservice.CreateVersionRequest) (profilemodel.Version, uint64, error)
	GetVersion(context.Context, profileservice.Scope, profilemodel.VersionID, uint64) (profilemodel.Version, uint64, error)
	ListVersions(context.Context, profileservice.Scope, profilemodel.ProfileID, []profilemodel.VersionLifecycle, uint64) ([]profilemodel.Version, uint64, error)
	ValidateVersion(context.Context, profileservice.Scope, profilemodel.VersionID, string) (profilemodel.ValidationPlan, error)
	ActivateVersion(context.Context, profileservice.MutateVersionInput) (profileservice.ActivationResult, error)
	DeprecateVersion(context.Context, profileservice.MutateVersionInput) (profilemodel.Version, uint64, error)
	ReactivateVersion(context.Context, profileservice.MutateVersionInput) (profileservice.ActivationResult, error)
	RetireVersion(context.Context, profileservice.MutateVersionInput) (profilemodel.Version, uint64, error)
	DeleteProfile(context.Context, profileservice.DeleteProfileInput) (profilemodel.Profile, uint64, error)
	ListUsage(context.Context, profileservice.Scope, profilemodel.ProfileID, profilemodel.VersionID, uint64) ([]catalogmodel.UsageReference, uint64, error)
}

type searchProfileDomainAuthorizer interface {
	spaceservice.Manager
	AuthorizeDomainCapability(context.Context, string, string, string, string) error
}

type AdminSearchProfileService struct {
	adminv1.UnimplementedAdminSearchProfileServiceServer
	profiles searchProfileCatalog
	spaces   searchProfileDomainAuthorizer
	tokens   *structured.TokenCodec
}

func NewAdminSearchProfileService(profiles searchProfileCatalog, spaces searchProfileDomainAuthorizer, tokenKey []byte) (*AdminSearchProfileService, error) {
	if profiles == nil || spaces == nil {
		return nil, errors.New("admin search profile service dependencies are incomplete")
	}
	tokens, err := structured.NewTokenCodec(tokenKey, "admin-search-profile-page-v1")
	if err != nil {
		return nil, err
	}
	return &AdminSearchProfileService{profiles: profiles, spaces: spaces, tokens: tokens}, nil
}

func (s *AdminSearchProfileService) CreateSearchProfile(ctx context.Context, req *adminv1.CreateSearchProfileRequest) (*adminv1.CreateSearchProfileResponse, error) {
	scope, principal, err := s.authorize(ctx, req.GetScope(), "search.profile.manage")
	if err != nil {
		return nil, err
	}
	value, _, err := s.profiles.CreateProfile(ctx, profileservice.CreateProfileInput{Scope: scope, PrincipalID: principal, ProfileID: profilemodel.ProfileID(strings.TrimSpace(req.GetSearchProfileId())), Key: req.GetKey(), DisplayName: req.GetDisplayName(), Description: req.GetDescription(), Labels: req.GetLabels(), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	return &adminv1.CreateSearchProfileResponse{SearchProfile: searchProfileToProto(value)}, nil
}
func (s *AdminSearchProfileService) GetSearchProfile(ctx context.Context, req *adminv1.GetSearchProfileRequest) (*adminv1.GetSearchProfileResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "search.profile.read")
	if err != nil {
		return nil, err
	}
	value, _, err := s.profiles.GetProfile(ctx, scope, profilemodel.ProfileID(strings.TrimSpace(req.GetSearchProfileId())), 0)
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	return &adminv1.GetSearchProfileResponse{SearchProfile: searchProfileToProto(value)}, nil
}
func (s *AdminSearchProfileService) ListSearchProfiles(ctx context.Context, req *adminv1.ListSearchProfilesRequest) (*adminv1.ListSearchProfilesResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "search.profile.read")
	if err != nil {
		return nil, err
	}
	values, _, err := s.profiles.ListProfiles(ctx, scope, req.GetIncludeDeleted(), 0)
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	filter := struct{ IncludeDeleted bool }{req.GetIncludeDeleted()}
	offset, err := s.pageOffset(req.GetPageToken(), "profiles", scope, filter, len(values))
	if err != nil {
		return nil, err
	}
	end := pageEnd(offset, normalizePageSize(req.GetPageSize()), len(values))
	out := make([]*adminv1.SearchProfile, 0, end-offset)
	for _, value := range values[offset:end] {
		out = append(out, searchProfileToProto(value))
	}
	next, err := s.nextPage("profiles", scope, filter, end, len(values))
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	return &adminv1.ListSearchProfilesResponse{SearchProfiles: out, NextPageToken: next}, nil
}

func (s *AdminSearchProfileService) CreateSearchProfileVersion(ctx context.Context, req *adminv1.CreateSearchProfileVersionRequest) (*adminv1.CreateSearchProfileVersionResponse, error) {
	scope, principal, err := s.authorize(ctx, req.GetScope(), "search.profile.manage")
	if err != nil {
		return nil, err
	}
	version, err := searchProfileVersionFromCreate(req)
	if err != nil {
		return nil, err
	}
	value, _, err := s.profiles.CreateVersion(ctx, profileservice.CreateVersionRequest{Scope: scope, PrincipalID: principal, ProfileID: profilemodel.ProfileID(strings.TrimSpace(req.GetSearchProfileId())), VersionID: profilemodel.VersionID(strings.TrimSpace(req.GetSearchProfileVersionId())), Version: version, ProfileETag: profileDigestFromProto(req.GetProfilePrecondition().GetEtag()), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	return &adminv1.CreateSearchProfileVersionResponse{SearchProfileVersion: searchProfileVersionToProto(value)}, nil
}
func (s *AdminSearchProfileService) GetSearchProfileVersion(ctx context.Context, req *adminv1.GetSearchProfileVersionRequest) (*adminv1.GetSearchProfileVersionResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "search.profile.read")
	if err != nil {
		return nil, err
	}
	value, _, err := s.profiles.GetVersion(ctx, scope, profilemodel.VersionID(strings.TrimSpace(req.GetSearchProfileVersionId())), 0)
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	return &adminv1.GetSearchProfileVersionResponse{SearchProfileVersion: searchProfileVersionToProto(value)}, nil
}
func (s *AdminSearchProfileService) ListSearchProfileVersions(ctx context.Context, req *adminv1.ListSearchProfileVersionsRequest) (*adminv1.ListSearchProfileVersionsResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "search.profile.read")
	if err != nil {
		return nil, err
	}
	lifecycles := make([]profilemodel.VersionLifecycle, 0, len(req.GetLifecycle()))
	for _, value := range req.GetLifecycle() {
		mapped, mapErr := profileLifecycleFromProto(value)
		if mapErr != nil {
			return nil, mapErr
		}
		lifecycles = append(lifecycles, mapped)
	}
	values, _, err := s.profiles.ListVersions(ctx, scope, profilemodel.ProfileID(strings.TrimSpace(req.GetSearchProfileId())), lifecycles, 0)
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	filter := struct {
		ProfileID  string
		Lifecycles []profilemodel.VersionLifecycle
	}{strings.TrimSpace(req.GetSearchProfileId()), lifecycles}
	offset, err := s.pageOffset(req.GetPageToken(), "versions", scope, filter, len(values))
	if err != nil {
		return nil, err
	}
	end := pageEnd(offset, normalizePageSize(req.GetPageSize()), len(values))
	out := make([]*adminv1.SearchProfileVersion, 0, end-offset)
	for _, value := range values[offset:end] {
		out = append(out, searchProfileVersionToProto(value))
	}
	next, err := s.nextPage("versions", scope, filter, end, len(values))
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	return &adminv1.ListSearchProfileVersionsResponse{SearchProfileVersions: out, NextPageToken: next}, nil
}
func (s *AdminSearchProfileService) ValidateSearchProfileVersion(ctx context.Context, req *adminv1.ValidateSearchProfileVersionRequest) (*adminv1.ValidateSearchProfileVersionResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "search.profile.manage")
	if err != nil {
		return nil, err
	}
	plan, err := s.profiles.ValidateVersion(ctx, scope, profilemodel.VersionID(strings.TrimSpace(req.GetSearchProfileVersionId())), profileDigestFromProto(req.GetPrecondition().GetEtag()))
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	return &adminv1.ValidateSearchProfileVersionResponse{ValidationPlan: searchProfileValidationPlanToProto(plan)}, nil
}
func (s *AdminSearchProfileService) ActivateSearchProfileVersion(ctx context.Context, req *adminv1.ActivateSearchProfileVersionRequest) (*adminv1.ActivateSearchProfileVersionResponse, error) {
	scope, principal, err := s.authorize(ctx, req.GetScope(), "search.profile.manage")
	if err != nil {
		return nil, err
	}
	result, err := s.profiles.ActivateVersion(ctx, profileMutationInput(scope, principal, req.GetSearchProfileVersionId(), req.GetPrecondition(), req.GetValidationPlanId(), req.GetValidationDigest(), req.GetIdempotencyKey()))
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	return &adminv1.ActivateSearchProfileVersionResponse{SearchProfile: searchProfileToProto(result.Profile), SearchProfileVersion: searchProfileVersionToProto(result.Version), PredecessorSearchProfileVersionId: string(result.PredecessorVersionID), ActivationRevision: domainRevision(result.Profile.DomainID, result.Revision)}, nil
}
func (s *AdminSearchProfileService) DeprecateSearchProfileVersion(ctx context.Context, req *adminv1.DeprecateSearchProfileVersionRequest) (*adminv1.DeprecateSearchProfileVersionResponse, error) {
	scope, principal, err := s.authorize(ctx, req.GetScope(), "search.profile.manage")
	if err != nil {
		return nil, err
	}
	input := profileMutationInput(scope, principal, req.GetSearchProfileVersionId(), req.GetPrecondition(), "", nil, req.GetIdempotencyKey())
	input.Reason = req.GetReason()
	value, _, err := s.profiles.DeprecateVersion(ctx, input)
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	return &adminv1.DeprecateSearchProfileVersionResponse{SearchProfileVersion: searchProfileVersionToProto(value)}, nil
}
func (s *AdminSearchProfileService) ReactivateSearchProfileVersion(ctx context.Context, req *adminv1.ReactivateSearchProfileVersionRequest) (*adminv1.ReactivateSearchProfileVersionResponse, error) {
	scope, principal, err := s.authorize(ctx, req.GetScope(), "search.profile.manage")
	if err != nil {
		return nil, err
	}
	result, err := s.profiles.ReactivateVersion(ctx, profileMutationInput(scope, principal, req.GetSearchProfileVersionId(), req.GetPrecondition(), req.GetValidationPlanId(), req.GetValidationDigest(), req.GetIdempotencyKey()))
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	return &adminv1.ReactivateSearchProfileVersionResponse{SearchProfile: searchProfileToProto(result.Profile), SearchProfileVersion: searchProfileVersionToProto(result.Version)}, nil
}
func (s *AdminSearchProfileService) RetireSearchProfileVersion(ctx context.Context, req *adminv1.RetireSearchProfileVersionRequest) (*adminv1.RetireSearchProfileVersionResponse, error) {
	scope, principal, err := s.authorize(ctx, req.GetScope(), "search.profile.manage")
	if err != nil {
		return nil, err
	}
	value, _, err := s.profiles.RetireVersion(ctx, profileMutationInput(scope, principal, req.GetSearchProfileVersionId(), req.GetPrecondition(), "", nil, req.GetIdempotencyKey()))
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	return &adminv1.RetireSearchProfileVersionResponse{SearchProfileVersion: searchProfileVersionToProto(value)}, nil
}
func (s *AdminSearchProfileService) DeleteSearchProfile(ctx context.Context, req *adminv1.DeleteSearchProfileRequest) (*adminv1.DeleteSearchProfileResponse, error) {
	scope, principal, err := s.authorize(ctx, req.GetScope(), "search.profile.manage")
	if err != nil {
		return nil, err
	}
	value, _, err := s.profiles.DeleteProfile(ctx, profileservice.DeleteProfileInput{Scope: scope, PrincipalID: principal, ProfileID: profilemodel.ProfileID(strings.TrimSpace(req.GetSearchProfileId())), ETag: profileDigestFromProto(req.GetPrecondition().GetEtag()), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	return &adminv1.DeleteSearchProfileResponse{SearchProfile: searchProfileToProto(value)}, nil
}
func (s *AdminSearchProfileService) ListSearchProfileUsage(ctx context.Context, req *adminv1.ListSearchProfileUsageRequest) (*adminv1.ListSearchProfileUsageResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "search.profile.read")
	if err != nil {
		return nil, err
	}
	values, _, err := s.profiles.ListUsage(ctx, scope, profilemodel.ProfileID(strings.TrimSpace(req.GetSearchProfileId())), profilemodel.VersionID(strings.TrimSpace(req.GetSearchProfileVersionId())), 0)
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	filter := struct{ ProfileID, VersionID string }{strings.TrimSpace(req.GetSearchProfileId()), strings.TrimSpace(req.GetSearchProfileVersionId())}
	offset, err := s.pageOffset(req.GetPageToken(), "usage", scope, filter, len(values))
	if err != nil {
		return nil, err
	}
	end := pageEnd(offset, normalizePageSize(req.GetPageSize()), len(values))
	out := make([]*commonv1.UsageReference, 0, end-offset)
	for _, value := range values[offset:end] {
		out = append(out, usageReferenceToProto(value))
	}
	next, err := s.nextPage("usage", scope, filter, end, len(values))
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	return &adminv1.ListSearchProfileUsageResponse{Usage: out, NextPageToken: next}, nil
}

func (s *AdminSearchProfileService) authorize(ctx context.Context, requested *commonv1.ResourceScope, capability string) (profileservice.Scope, string, error) {
	principal, err := principalFromContext(ctx)
	if err != nil {
		return profileservice.Scope{}, "", err
	}
	if requested == nil || strings.TrimSpace(requested.GetSpaceId()) == "" || strings.TrimSpace(requested.GetDomainId()) == "" {
		return profileservice.Scope{}, "", status.Error(codes.InvalidArgument, "scope.space_id and scope.domain_id are required")
	}
	scope := profileservice.Scope{SpaceID: strings.TrimSpace(requested.GetSpaceId()), DomainID: strings.TrimSpace(requested.GetDomainId())}
	if _, err := s.spaces.GetVisibleDomain(ctx, principal.PrincipalID, scope.SpaceID, scope.DomainID, ""); err != nil {
		return profileservice.Scope{}, "", status.Error(codes.PermissionDenied, "search profile scope is not authorized")
	}
	if err := s.spaces.AuthorizeDomainCapability(ctx, principal.PrincipalID, scope.SpaceID, scope.DomainID, principalservice.CanonicalCapability(capability)); err != nil {
		return profileservice.Scope{}, "", status.Error(codes.PermissionDenied, "search profile capability is not authorized")
	}
	return scope, principal.PrincipalID, nil
}

type searchProfilePageToken struct {
	Version      uint32 `json:"version"`
	Kind         string `json:"kind"`
	SpaceID      string `json:"space_id"`
	DomainID     string `json:"domain_id"`
	FilterSHA256 string `json:"filter_sha256"`
	Offset       int    `json:"offset"`
}

func (s *AdminSearchProfileService) pageOffset(token, kind string, scope profileservice.Scope, filter any, count int) (int, error) {
	if token == "" {
		return 0, nil
	}
	var value searchProfilePageToken
	if err := s.tokens.Open(token, &value); err != nil {
		return 0, status.Error(codes.InvalidArgument, "page_token is invalid")
	}
	if value.Version != 1 || value.Kind != kind || value.SpaceID != scope.SpaceID || value.DomainID != scope.DomainID || value.FilterSHA256 != searchProfileFilterDigest(filter) || value.Offset < 0 || value.Offset > count {
		return 0, status.Error(codes.InvalidArgument, "page_token does not match the request")
	}
	return value.Offset, nil
}
func (s *AdminSearchProfileService) nextPage(kind string, scope profileservice.Scope, filter any, offset, count int) (string, error) {
	if offset >= count {
		return "", nil
	}
	return s.tokens.Seal(searchProfilePageToken{Version: 1, Kind: kind, SpaceID: scope.SpaceID, DomainID: scope.DomainID, FilterSHA256: searchProfileFilterDigest(filter), Offset: offset})
}
func searchProfileFilterDigest(value any) string {
	raw, _ := json.Marshal(value)
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func profileMutationInput(scope profileservice.Scope, principal, versionID string, precondition *commonv1.EtagPrecondition, planID string, digest []byte, key string) profileservice.MutateVersionInput {
	return profileservice.MutateVersionInput{Scope: scope, PrincipalID: principal, VersionID: profilemodel.VersionID(strings.TrimSpace(versionID)), ETag: profileDigestFromProto(precondition.GetEtag()), ValidationPlanID: profilemodel.ValidationPlanID(strings.TrimSpace(planID)), ValidationDigest: profileDigestFromProto(digest), IdempotencyKey: key}
}
func profileDigestFromProto(value []byte) string {
	if len(value) == 0 {
		return ""
	}
	// Profile ETags and validation digests are opaque sha256:<hex> strings.
	// profileDigestToProto preserves those strings as bytes because they are not
	// valid hex as a whole; do not hex-encode their ASCII representation here.
	if strings.HasPrefix(string(value), "sha256:") {
		return string(value)
	}
	return hex.EncodeToString(value)
}
func profileDigestToProto(value string) []byte {
	if value == "" {
		return nil
	}
	raw, err := hex.DecodeString(value)
	if err != nil {
		return []byte(value)
	}
	return raw
}
func searchProfileToProto(value profilemodel.Profile) *adminv1.SearchProfile {
	return &adminv1.SearchProfile{SearchProfileId: string(value.ID), Scope: resourceScopeToProto(value.SpaceID, value.DomainID), Key: value.Key, DisplayName: value.DisplayName, Description: value.Description, ActiveVersionId: string(value.ActiveVersionID), Etag: profileDigestToProto(value.ETag), Labels: copyCatalogStringMap(value.Labels), CreateTime: timestamppb.New(value.CreateTime), UpdateTime: timestamppb.New(value.UpdateTime), DeleteTime: timestampOrNil(value.DeleteTime)}
}
func searchProfileValidationPlanToProto(value profilemodel.ValidationPlan) *adminv1.SearchProfileValidationPlan {
	dependencies := make([]*commonv1.ResolvedDependency, 0, len(value.ResolvedDependencies))
	for _, dependency := range value.ResolvedDependencies {
		dependencies = append(dependencies, resolvedDependencyToProto(dependency))
	}
	diagnostics := make([]*commonv1.ValidationDiagnostic, 0, len(value.Diagnostics))
	for _, diagnostic := range value.Diagnostics {
		diagnostics = append(diagnostics, validationDiagnosticToProto(diagnostic))
	}
	return &adminv1.SearchProfileValidationPlan{ValidationPlanId: string(value.ID), SearchProfileVersionId: string(value.VersionID), BaseRevision: domainRevision(value.DomainID, value.BaseRevision), ProfileStructuralFingerprint: profileDigestToProto(value.StructuralFingerprint), ResolvedDependencies: dependencies, Diagnostics: diagnostics, Valid: value.Valid, ValidationDigest: profileDigestToProto(value.Digest), ExpireTime: timestamppb.New(value.ExpireTime)}
}
