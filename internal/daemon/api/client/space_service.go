package client

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	domainspace "github.com/myceldb/mycel/internal/space/model"
	daemonspace "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type SpaceService struct {
	clientv1.UnimplementedSpaceServiceServer
	spaces daemonspace.Manager
}

func NewSpaceService(spaces daemonspace.Manager) *SpaceService { return &SpaceService{spaces: spaces} }

func (s *SpaceService) ListSpaces(ctx context.Context, req *clientv1.ListSpacesRequest) (*clientv1.ListSpacesResponse, error) {
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, err
	}
	offset, err := parsePageToken(req.GetPageToken())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	pageSize := normalizePageSize(req.GetPageSize())
	spaces, err := s.spaces.ListVisibleSpaces(ctx, principal.PrincipalID, req.GetIncludeArchived())
	if err != nil {
		return nil, mapSpaceError(err, "list spaces")
	}
	if offset > len(spaces) {
		return nil, status.Error(codes.InvalidArgument, "page_token offset is beyond the space list")
	}
	end := offset + pageSize
	if end > len(spaces) {
		end = len(spaces)
	}
	out := make([]*clientv1.Space, 0, end-offset)
	for _, sp := range spaces[offset:end] {
		access, err := s.spaces.EffectiveAccess(ctx, principal.PrincipalID, sp)
		if err != nil {
			return nil, mapSpaceError(err, "resolve effective access")
		}
		out = append(out, MapSpace(sp, access))
	}
	var next string
	if end < len(spaces) {
		next = strconv.Itoa(end)
	}
	return &clientv1.ListSpacesResponse{Spaces: out, NextPageToken: next}, nil
}

func (s *SpaceService) GetSpace(ctx context.Context, req *clientv1.GetSpaceRequest) (*clientv1.GetSpaceResponse, error) {
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, err
	}
	sp, err := s.spaces.GetVisibleSpace(ctx, principal.PrincipalID, req.GetSpaceId())
	if err != nil {
		return nil, mapSpaceError(err, "get space")
	}
	access, err := s.spaces.EffectiveAccess(ctx, principal.PrincipalID, sp)
	if err != nil {
		return nil, mapSpaceError(err, "resolve effective access")
	}
	return &clientv1.GetSpaceResponse{Space: MapSpace(sp, access)}, nil
}

func spaceUserPrincipalFromContext(ctx context.Context) (daemonauth.Principal, error) {
	principal, ok := daemonauth.PrincipalFromContext(ctx)
	if !ok || principal.PrincipalID == "" {
		return daemonauth.Principal{}, status.Error(codes.Unauthenticated, "principal authentication is required")
	}
	return principal, nil
}

func MapSpace(sp domainspace.Space, access daemonspace.EffectiveAccess) *clientv1.Space {
	roles := make([]commonv1.SpaceRole, 0, len(access.Roles))
	for _, role := range access.Roles {
		mapped := roleFromString(role)
		if mapped != commonv1.SpaceRole_SPACE_ROLE_UNSPECIFIED {
			roles = append(roles, mapped)
		}
	}
	capabilities := make([]commonv1.Capability, 0, len(access.Capabilities))
	for _, capability := range access.Capabilities {
		mapped := capabilityFromString(capability)
		if mapped != commonv1.Capability_CAPABILITY_UNSPECIFIED {
			capabilities = append(capabilities, mapped)
		}
	}
	state := clientv1.SpaceState_SPACE_STATE_ACTIVE
	if strings.EqualFold(sp.Status, "archived") {
		state = clientv1.SpaceState_SPACE_STATE_ARCHIVED
	}
	return &clientv1.Space{SpaceId: sp.SpaceID.String(), Name: sp.Name, Owner: &commonv1.Principal{Type: commonv1.PrincipalType_PRINCIPAL_TYPE_HUMAN, Id: string(sp.OwnerID)}, State: state, CreateTime: timestampOrNil(sp.CreatedAt), UpdateTime: timestampOrNil(sp.UpdatedAt), CallerAccess: &commonv1.EffectiveAccess{Roles: roles, Capabilities: capabilities}}
}

func mapSpaceError(err error, action string) error {
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		return err
	}
	if errors.Is(err, daemonspace.ErrInvalidInput) {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if errors.Is(err, daemonspace.ErrSpaceNotFound) {
		return status.Error(codes.NotFound, "space not found")
	}
	if errors.Is(err, daemonspace.ErrUnauthorized) {
		return status.Error(codes.PermissionDenied, "space access denied")
	}
	return status.Errorf(codes.Internal, "%s: %v", action, err)
}

func roleFromString(role string) commonv1.SpaceRole {
	switch strings.TrimSpace(role) {
	case "owner":
		return commonv1.SpaceRole_SPACE_ROLE_OWNER
	case "admin", "space.admin", "space.owner":
		return commonv1.SpaceRole_SPACE_ROLE_ADMIN
	case "writer", "space.editor":
		return commonv1.SpaceRole_SPACE_ROLE_WRITER
	case "reader", "space.viewer":
		return commonv1.SpaceRole_SPACE_ROLE_READER
	default:
		return commonv1.SpaceRole_SPACE_ROLE_UNSPECIFIED
	}
}

func capabilityFromString(capability string) commonv1.Capability {
	capability = strings.TrimSpace(capability)
	if value, ok := commonv1.Capability_value[capability]; ok {
		return commonv1.Capability(value)
	}
	switch capability {
	case "space.create":
		return commonv1.Capability_CAPABILITY_SPACE_CREATE
	case "space.read":
		return commonv1.Capability_CAPABILITY_SPACE_READ
	case "space.update":
		return commonv1.Capability_CAPABILITY_SPACE_UPDATE
	case "space.manage_access":
		return commonv1.Capability_CAPABILITY_SPACE_MANAGE_ACCESS
	case "space.archive":
		return commonv1.Capability_CAPABILITY_SPACE_ARCHIVE
	case "space.delete":
		return commonv1.Capability_CAPABILITY_SPACE_DELETE
	case "domain.read":
		return commonv1.Capability_CAPABILITY_DOMAIN_READ
	case "domain.create":
		return commonv1.Capability_CAPABILITY_DOMAIN_CREATE
	case "domain.update":
		return commonv1.Capability_CAPABILITY_DOMAIN_UPDATE
	case "domain.delete":
		return commonv1.Capability_CAPABILITY_DOMAIN_DELETE
	case "graph.read":
		return commonv1.Capability_CAPABILITY_GRAPH_READ
	case "graph.write":
		return commonv1.Capability_CAPABILITY_GRAPH_WRITE
	case "graph.delete":
		return commonv1.Capability_CAPABILITY_GRAPH_DELETE
	case "blob.read":
		return commonv1.Capability_CAPABILITY_BLOB_READ
	case "blob.write":
		return commonv1.Capability_CAPABILITY_BLOB_WRITE
	case "blob.delete":
		return commonv1.Capability_CAPABILITY_BLOB_DELETE
	case "metadata.read":
		return commonv1.Capability_CAPABILITY_METADATA_READ
	case "metadata.write":
		return commonv1.Capability_CAPABILITY_METADATA_WRITE
	case "query.run":
		return commonv1.Capability_CAPABILITY_QUERY_RUN
	case "semantic.search":
		return commonv1.Capability_CAPABILITY_SEMANTIC_SEARCH
	case "index.read":
		return commonv1.Capability_CAPABILITY_INDEX_READ
	case "index.manage":
		return commonv1.Capability_CAPABILITY_INDEX_MANAGE
	case "retrieval.execute":
		return commonv1.Capability_CAPABILITY_RETRIEVAL_EXECUTE
	case "retrieval.explain":
		return commonv1.Capability_CAPABILITY_RETRIEVAL_EXPLAIN
	case "retrieval.maintenance.read":
		return commonv1.Capability_CAPABILITY_RETRIEVAL_MAINTENANCE_READ
	case "retrieval.maintenance.manage":
		return commonv1.Capability_CAPABILITY_RETRIEVAL_MAINTENANCE_MANAGE
	case "retrieval.storage.inspect":
		return commonv1.Capability_CAPABILITY_RETRIEVAL_STORAGE_INSPECT
	case "retrieval.storage.apply":
		return commonv1.Capability_CAPABILITY_RETRIEVAL_STORAGE_APPLY
	case "search.profile.read":
		return commonv1.Capability_CAPABILITY_SEARCH_PROFILE_READ
	case "search.profile.manage":
		return commonv1.Capability_CAPABILITY_SEARCH_PROFILE_MANAGE
	case "search.profile.execute":
		return commonv1.Capability_CAPABILITY_SEARCH_PROFILE_EXECUTE
	default:
		return commonv1.Capability_CAPABILITY_UNSPECIFIED
	}
}

func timestampOrNil(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}
