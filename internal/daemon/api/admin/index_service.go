package admin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	structured "github.com/myceldb/mycel/internal/daemon/api/structured"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	indexstorage "github.com/myceldb/mycel/internal/index/storage"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type indexCatalogManager interface {
	CreateIndex(context.Context, indexservice.CreateIndexInput) (indexmodel.Index, uint64, error)
	GetIndex(context.Context, indexservice.Scope, indexmodel.IndexID, uint64) (indexmodel.Index, uint64, error)
	ListIndexes(context.Context, indexservice.Scope, bool, []indexmodel.Kind, uint64) ([]indexmodel.Index, uint64, error)
	CreateVersion(context.Context, indexservice.CreateVersionInput) (indexservice.CreateVersionResult, error)
	GetVersion(context.Context, indexservice.Scope, indexmodel.IndexVersionID, uint64) (indexmodel.Version, uint64, error)
	ListVersions(context.Context, indexservice.Scope, indexmodel.IndexID, []indexmodel.VersionLifecycle, uint64) ([]indexmodel.Version, uint64, error)
	ActivateVersion(context.Context, indexservice.MutateVersionInput) (indexservice.ActivationResult, error)
	DeprecateVersion(context.Context, indexservice.MutateVersionInput) (indexmodel.Version, uint64, error)
	ReactivateVersion(context.Context, indexservice.MutateVersionInput) (indexservice.ActivationResult, error)
	RetireVersion(context.Context, indexservice.MutateVersionInput) (indexservice.OperationResult, error)
	DeleteIndex(context.Context, indexservice.DeleteIndexInput) (indexservice.OperationResult, error)
	ListUsage(context.Context, indexservice.Scope, indexmodel.IndexID, indexmodel.IndexVersionID, uint64) ([]catalogmodel.UsageReference, uint64, error)
}

type indexGenerationStore interface {
	Generations(context.Context) ([]indexmodel.Generation, error)
}

type indexDomainAuthorizer interface {
	spaceservice.Manager
	AuthorizeDomainCapability(context.Context, string, string, string, string) error
}

type AdminIndexService struct {
	adminv1.UnimplementedAdminIndexServiceServer
	indexes          indexCatalogManager
	store            indexGenerationStore
	spaces           indexDomainAuthorizer
	tokens           *structured.TokenCodec
	leaderForwarding *indexControlPlaneRaft
}

func NewAdminIndexService(indexes indexCatalogManager, store indexGenerationStore, spaces indexDomainAuthorizer, tokenKey []byte) (*AdminIndexService, error) {
	if indexes == nil || store == nil || spaces == nil {
		return nil, errors.New("admin index service dependencies are incomplete")
	}
	tokens, err := structured.NewTokenCodec(tokenKey, "admin-index-page-v1")
	if err != nil {
		return nil, err
	}
	return &AdminIndexService{indexes: indexes, store: store, spaces: spaces, tokens: tokens}, nil
}

func (s *AdminIndexService) CreateIndex(ctx context.Context, req *adminv1.CreateIndexRequest) (*adminv1.CreateIndexResponse, error) {
	scope, principalID, err := s.authorize(ctx, req.GetScope(), "index.manage")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.CreateIndexResponse)
	if handled, forwardErr := s.leaderForwarding.forwardIfNeeded(ctx, scope.SpaceID, adminv1.AdminIndexService_CreateIndex_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	kind, err := indexKindFromProto(req.GetKind())
	if err != nil {
		return nil, err
	}
	value, _, err := s.indexes.CreateIndex(ctx, indexservice.CreateIndexInput{Scope: scope, PrincipalID: principalID, IndexID: indexmodel.IndexID(strings.TrimSpace(req.GetIndexId())), Key: req.GetKey(), DisplayName: req.GetDisplayName(), Description: req.GetDescription(), Kind: kind, Labels: req.GetLabels(), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, structured.Index(err)
	}
	return &adminv1.CreateIndexResponse{Index: indexToProto(value)}, nil
}

func (s *AdminIndexService) GetIndex(ctx context.Context, req *adminv1.GetIndexRequest) (*adminv1.GetIndexResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "index.read")
	if err != nil {
		return nil, err
	}
	value, _, err := s.indexes.GetIndex(ctx, scope, indexmodel.IndexID(strings.TrimSpace(req.GetIndexId())), 0)
	if err != nil {
		return nil, structured.Index(err)
	}
	return &adminv1.GetIndexResponse{Index: indexToProto(value)}, nil
}

func (s *AdminIndexService) ListIndexes(ctx context.Context, req *adminv1.ListIndexesRequest) (*adminv1.ListIndexesResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "index.read")
	if err != nil {
		return nil, err
	}
	kinds := make([]indexmodel.Kind, 0, len(req.GetKind()))
	for _, value := range req.GetKind() {
		kind, mapErr := indexKindFromProto(value)
		if mapErr != nil {
			return nil, mapErr
		}
		kinds = append(kinds, kind)
	}
	values, _, err := s.indexes.ListIndexes(ctx, scope, req.GetIncludeDeleted(), kinds, 0)
	if err != nil {
		return nil, structured.Index(err)
	}
	offset, err := s.pageOffset(req.GetPageToken(), "indexes", scope, struct {
		Kinds          []indexmodel.Kind
		IncludeDeleted bool
	}{kinds, req.GetIncludeDeleted()}, len(values))
	if err != nil {
		return nil, err
	}
	end := pageEnd(offset, normalizePageSize(req.GetPageSize()), len(values))
	out := make([]*adminv1.Index, 0, end-offset)
	for _, value := range values[offset:end] {
		out = append(out, indexToProto(value))
	}
	next, err := s.nextPage("indexes", scope, struct {
		Kinds          []indexmodel.Kind
		IncludeDeleted bool
	}{kinds, req.GetIncludeDeleted()}, end, len(values))
	if err != nil {
		return nil, structured.Index(err)
	}
	return &adminv1.ListIndexesResponse{Indexes: out, NextPageToken: next}, nil
}

func (s *AdminIndexService) CreateIndexVersion(ctx context.Context, req *adminv1.CreateIndexVersionRequest) (*adminv1.CreateIndexVersionResponse, error) {
	scope, principalID, err := s.authorize(ctx, req.GetScope(), "index.manage")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.CreateIndexVersionResponse)
	if handled, forwardErr := s.leaderForwarding.forwardIfNeeded(ctx, scope.SpaceID, adminv1.AdminIndexService_CreateIndexVersion_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	membership, err := indexMembershipFromProto(req.GetMembership())
	if err != nil {
		return nil, err
	}
	partitioning, err := indexPartitionFromProto(req.GetPartitioning())
	if err != nil {
		return nil, err
	}
	hasVectorConfiguration := req.GetVectorConfiguration() != nil
	hasLexicalConfiguration := req.GetLexicalConfiguration() != nil
	if hasVectorConfiguration == hasLexicalConfiguration {
		return nil, status.Error(codes.InvalidArgument, "exactly one of vector_configuration or lexical_configuration is required")
	}
	var embeddingTypeID string
	var algorithms []indexmodel.Algorithm
	var hnsw *indexmodel.HNSWConstructionConfiguration
	var lexicalConfiguration *indexmodel.LexicalConfiguration
	if hasVectorConfiguration {
		embeddingTypeID = req.GetVectorConfiguration().GetEmbeddingTypeId()
		algorithms = make([]indexmodel.Algorithm, 0, len(req.GetVectorConfiguration().GetPermittedAlgorithms()))
		for _, algorithm := range req.GetVectorConfiguration().GetPermittedAlgorithms() {
			switch algorithm {
			case adminv1.IndexAlgorithm_INDEX_ALGORITHM_FLAT:
				algorithms = append(algorithms, indexmodel.AlgorithmFlat)
			case adminv1.IndexAlgorithm_INDEX_ALGORITHM_HNSW:
				algorithms = append(algorithms, indexmodel.AlgorithmHNSW)
			default:
				return nil, status.Error(codes.InvalidArgument, "permitted vector index algorithm is invalid")
			}
		}
		if configuration := req.GetVectorConfiguration().GetHnsw(); configuration != nil {
			hnsw = &indexmodel.HNSWConstructionConfiguration{MaximumConnections: configuration.GetMaximumConnections(), ConstructionEffort: configuration.GetConstructionEffort()}
		}
	} else {
		lexicalConfiguration, err = lexicalConfigurationFromProto(req.GetLexicalConfiguration())
		if err != nil {
			return nil, err
		}
	}
	result, err := s.indexes.CreateVersion(ctx, indexservice.CreateVersionInput{Scope: scope, PrincipalID: principalID, IndexID: indexmodel.IndexID(strings.TrimSpace(req.GetIndexId())), VersionID: indexmodel.IndexVersionID(strings.TrimSpace(req.GetIndexVersionId())), Membership: membership, Partitioning: partitioning, EmbeddingTypeID: embeddingTypeID, LexicalConfiguration: lexicalConfiguration, PermittedAlgorithms: algorithms, HNSW: hnsw, IndexETag: etagPrecondition(req.GetIndexPrecondition()), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, structured.Index(err)
	}
	return &adminv1.CreateIndexVersionResponse{IndexVersion: indexVersionToProto(result.Version), BuildOperation: indexOperationToProto(scope, result.Operation)}, nil
}

func (s *AdminIndexService) GetIndexVersion(ctx context.Context, req *adminv1.GetIndexVersionRequest) (*adminv1.GetIndexVersionResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "index.read")
	if err != nil {
		return nil, err
	}
	value, _, err := s.indexes.GetVersion(ctx, scope, indexmodel.IndexVersionID(strings.TrimSpace(req.GetIndexVersionId())), 0)
	if err != nil {
		return nil, structured.Index(err)
	}
	return &adminv1.GetIndexVersionResponse{IndexVersion: indexVersionToProto(value)}, nil
}

func (s *AdminIndexService) ListIndexVersions(ctx context.Context, req *adminv1.ListIndexVersionsRequest) (*adminv1.ListIndexVersionsResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "index.read")
	if err != nil {
		return nil, err
	}
	lifecycles := make([]indexmodel.VersionLifecycle, 0, len(req.GetLifecycle()))
	for _, value := range req.GetLifecycle() {
		lifecycle, mapErr := indexLifecycleFromProto(value)
		if mapErr != nil {
			return nil, mapErr
		}
		lifecycles = append(lifecycles, lifecycle)
	}
	indexID := indexmodel.IndexID(strings.TrimSpace(req.GetIndexId()))
	values, _, err := s.indexes.ListVersions(ctx, scope, indexID, lifecycles, 0)
	if err != nil {
		return nil, structured.Index(err)
	}
	filter := struct {
		IndexID   indexmodel.IndexID
		Lifecycle []indexmodel.VersionLifecycle
	}{indexID, lifecycles}
	offset, err := s.pageOffset(req.GetPageToken(), "versions", scope, filter, len(values))
	if err != nil {
		return nil, err
	}
	end := pageEnd(offset, normalizePageSize(req.GetPageSize()), len(values))
	out := make([]*adminv1.IndexVersion, 0, end-offset)
	for _, value := range values[offset:end] {
		out = append(out, indexVersionToProto(value))
	}
	next, err := s.nextPage("versions", scope, filter, end, len(values))
	if err != nil {
		return nil, structured.Index(err)
	}
	return &adminv1.ListIndexVersionsResponse{IndexVersions: out, NextPageToken: next}, nil
}

func (s *AdminIndexService) ActivateIndexVersion(ctx context.Context, req *adminv1.ActivateIndexVersionRequest) (*adminv1.ActivateIndexVersionResponse, error) {
	scope, principalID, err := s.authorize(ctx, req.GetScope(), "index.manage")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.ActivateIndexVersionResponse)
	if handled, forwardErr := s.leaderForwarding.forwardIfNeeded(ctx, scope.SpaceID, adminv1.AdminIndexService_ActivateIndexVersion_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	result, err := s.indexes.ActivateVersion(ctx, mutateVersionInput(scope, principalID, req.GetIndexVersionId(), etagPrecondition(req.GetPrecondition()), "", req.GetIdempotencyKey()))
	if err != nil {
		return nil, structured.Index(err)
	}
	return &adminv1.ActivateIndexVersionResponse{Index: indexToProto(result.Index), IndexVersion: indexVersionToProto(result.Version), PredecessorIndexVersionId: string(result.PredecessorVersionID), ActivationRevision: domainRevision(scope.DomainID, result.Revision)}, nil
}

func (s *AdminIndexService) DeprecateIndexVersion(ctx context.Context, req *adminv1.DeprecateIndexVersionRequest) (*adminv1.DeprecateIndexVersionResponse, error) {
	scope, principalID, err := s.authorize(ctx, req.GetScope(), "index.manage")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.DeprecateIndexVersionResponse)
	if handled, forwardErr := s.leaderForwarding.forwardIfNeeded(ctx, scope.SpaceID, adminv1.AdminIndexService_DeprecateIndexVersion_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	value, _, err := s.indexes.DeprecateVersion(ctx, mutateVersionInput(scope, principalID, req.GetIndexVersionId(), etagPrecondition(req.GetPrecondition()), req.GetReason(), req.GetIdempotencyKey()))
	if err != nil {
		return nil, structured.Index(err)
	}
	return &adminv1.DeprecateIndexVersionResponse{IndexVersion: indexVersionToProto(value)}, nil
}

func (s *AdminIndexService) ReactivateIndexVersion(ctx context.Context, req *adminv1.ReactivateIndexVersionRequest) (*adminv1.ReactivateIndexVersionResponse, error) {
	scope, principalID, err := s.authorize(ctx, req.GetScope(), "index.manage")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.ReactivateIndexVersionResponse)
	if handled, forwardErr := s.leaderForwarding.forwardIfNeeded(ctx, scope.SpaceID, adminv1.AdminIndexService_ReactivateIndexVersion_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	result, err := s.indexes.ReactivateVersion(ctx, mutateVersionInput(scope, principalID, req.GetIndexVersionId(), etagPrecondition(req.GetPrecondition()), "", req.GetIdempotencyKey()))
	if err != nil {
		return nil, structured.Index(err)
	}
	return &adminv1.ReactivateIndexVersionResponse{IndexVersion: indexVersionToProto(result.Version)}, nil
}

func (s *AdminIndexService) RetireIndexVersion(ctx context.Context, req *adminv1.RetireIndexVersionRequest) (*adminv1.RetireIndexVersionResponse, error) {
	scope, principalID, err := s.authorize(ctx, req.GetScope(), "index.manage")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.RetireIndexVersionResponse)
	if handled, forwardErr := s.leaderForwarding.forwardIfNeeded(ctx, scope.SpaceID, adminv1.AdminIndexService_RetireIndexVersion_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	result, err := s.indexes.RetireVersion(ctx, mutateVersionInput(scope, principalID, req.GetIndexVersionId(), etagPrecondition(req.GetPrecondition()), "", req.GetIdempotencyKey()))
	if err != nil {
		return nil, structured.Index(err)
	}
	return &adminv1.RetireIndexVersionResponse{Operation: indexOperationToProto(scope, result.Operation)}, nil
}

func (s *AdminIndexService) DeleteIndex(ctx context.Context, req *adminv1.DeleteIndexRequest) (*adminv1.DeleteIndexResponse, error) {
	scope, principalID, err := s.authorize(ctx, req.GetScope(), "index.manage")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.DeleteIndexResponse)
	if handled, forwardErr := s.leaderForwarding.forwardIfNeeded(ctx, scope.SpaceID, adminv1.AdminIndexService_DeleteIndex_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	result, err := s.indexes.DeleteIndex(ctx, indexservice.DeleteIndexInput{Scope: scope, PrincipalID: principalID, IndexID: indexmodel.IndexID(strings.TrimSpace(req.GetIndexId())), ETag: etagPrecondition(req.GetPrecondition()), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, structured.Index(err)
	}
	return &adminv1.DeleteIndexResponse{Operation: indexOperationToProto(scope, result.Operation)}, nil
}

func (s *AdminIndexService) ListIndexUsage(ctx context.Context, req *adminv1.ListIndexUsageRequest) (*adminv1.ListIndexUsageResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "index.read")
	if err != nil {
		return nil, err
	}
	indexID, versionID := indexmodel.IndexID(strings.TrimSpace(req.GetIndexId())), indexmodel.IndexVersionID(strings.TrimSpace(req.GetIndexVersionId()))
	values, _, err := s.indexes.ListUsage(ctx, scope, indexID, versionID, 0)
	if err != nil {
		return nil, structured.Index(err)
	}
	filter := struct{ IndexID, VersionID string }{string(indexID), string(versionID)}
	offset, err := s.pageOffset(req.GetPageToken(), "usage", scope, filter, len(values))
	if err != nil {
		return nil, err
	}
	end := pageEnd(offset, normalizePageSize(req.GetPageSize()), len(values))
	out := make([]*commonv1.UsageReference, 0, end-offset)
	for _, value := range values[offset:end] {
		out = append(out, indexUsageToProto(value))
	}
	next, err := s.nextPage("usage", scope, filter, end, len(values))
	if err != nil {
		return nil, structured.Index(err)
	}
	return &adminv1.ListIndexUsageResponse{Usage: out, NextPageToken: next}, nil
}

func (s *AdminIndexService) GetIndexGeneration(ctx context.Context, req *adminv1.GetIndexGenerationRequest) (*adminv1.GetIndexGenerationResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "index.read")
	if err != nil {
		return nil, err
	}
	values, err := s.store.Generations(ctx)
	if err != nil {
		return nil, structured.Index(err)
	}
	for _, value := range values {
		if value.ID == indexmodel.IndexGenerationID(strings.TrimSpace(req.GetIndexGenerationId())) && (req.GetNodeId() == 0 || req.GetNodeId() == value.NodeID) {
			version, _, versionErr := s.indexes.GetVersion(ctx, scope, value.IndexVersionID, 0)
			if versionErr != nil || version.SpaceID != scope.SpaceID || version.DomainID != scope.DomainID {
				return nil, structured.Index(indexservice.ErrNotFound)
			}
			return &adminv1.GetIndexGenerationResponse{IndexGeneration: indexGenerationToProto(scope, value)}, nil
		}
	}
	return nil, structured.Index(indexstorage.ErrGenerationNotFound)
}

func (s *AdminIndexService) ListIndexGenerations(ctx context.Context, req *adminv1.ListIndexGenerationsRequest) (*adminv1.ListIndexGenerationsResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "index.read")
	if err != nil {
		return nil, err
	}
	values, err := s.store.Generations(ctx)
	if err != nil {
		return nil, structured.Index(err)
	}
	states := make(map[indexmodel.GenerationState]struct{}, len(req.GetState()))
	for _, state := range req.GetState() {
		mapped, mapErr := indexGenerationStateFromProto(state)
		if mapErr != nil {
			return nil, mapErr
		}
		states[mapped] = struct{}{}
	}
	indexID := indexmodel.IndexID(strings.TrimSpace(req.GetIndexId()))
	versionID := indexmodel.IndexVersionID(strings.TrimSpace(req.GetIndexVersionId()))
	versions, _, err := s.indexes.ListVersions(ctx, scope, indexID, nil, 0)
	if err != nil {
		return nil, structured.Index(err)
	}
	allowedVersions := make(map[indexmodel.IndexVersionID]struct{}, len(versions))
	for _, version := range versions {
		allowedVersions[version.ID] = struct{}{}
	}
	filtered := make([]indexmodel.Generation, 0)
	for _, value := range values {
		if _, ok := allowedVersions[value.IndexVersionID]; !ok {
			continue
		}
		if versionID != "" && value.IndexVersionID != versionID || strings.TrimSpace(req.GetPartitionKey()) != "" && value.PartitionKey != strings.TrimSpace(req.GetPartitionKey()) || req.GetNodeId() != 0 && value.NodeID != req.GetNodeId() {
			continue
		}
		if len(states) != 0 {
			if _, ok := states[value.State]; !ok {
				continue
			}
		}
		filtered = append(filtered, value)
	}
	sort.Slice(filtered, func(i, j int) bool { return filtered[i].ID < filtered[j].ID })
	filter := struct {
		IndexID, VersionID, PartitionKey string
		NodeID                           uint64
		States                           []adminv1.IndexGenerationState
	}{string(indexID), string(versionID), strings.TrimSpace(req.GetPartitionKey()), req.GetNodeId(), req.GetState()}
	offset, err := s.pageOffset(req.GetPageToken(), "generations", scope, filter, len(filtered))
	if err != nil {
		return nil, err
	}
	end := pageEnd(offset, normalizePageSize(req.GetPageSize()), len(filtered))
	out := make([]*adminv1.IndexGeneration, 0, end-offset)
	for _, value := range filtered[offset:end] {
		out = append(out, indexGenerationToProto(scope, value))
	}
	next, err := s.nextPage("generations", scope, filter, end, len(filtered))
	if err != nil {
		return nil, structured.Index(err)
	}
	return &adminv1.ListIndexGenerationsResponse{IndexGenerations: out, NextPageToken: next}, nil
}

func (s *AdminIndexService) authorize(ctx context.Context, requested *commonv1.ResourceScope, capability string) (indexservice.Scope, string, error) {
	return authorizeIndexDomainScope(ctx, requested, s.spaces, capability, "index")
}

func authorizeIndexDomainScope(ctx context.Context, requested *commonv1.ResourceScope, spaces indexDomainAuthorizer, capability, resource string) (indexservice.Scope, string, error) {
	principal, err := principalFromContext(ctx)
	if err != nil {
		return indexservice.Scope{}, "", err
	}
	if requested == nil || strings.TrimSpace(requested.GetSpaceId()) == "" || strings.TrimSpace(requested.GetDomainId()) == "" {
		return indexservice.Scope{}, "", status.Error(codes.InvalidArgument, "scope.space_id and scope.domain_id are required")
	}
	scope := indexservice.Scope{SpaceID: strings.TrimSpace(requested.GetSpaceId()), DomainID: strings.TrimSpace(requested.GetDomainId())}
	if _, err := spaces.GetVisibleDomain(ctx, principal.PrincipalID, scope.SpaceID, scope.DomainID, ""); err != nil {
		return indexservice.Scope{}, "", status.Error(codes.PermissionDenied, resource+" scope is not authorized")
	}
	if err := spaces.AuthorizeDomainCapability(ctx, principal.PrincipalID, scope.SpaceID, scope.DomainID, principalservice.CanonicalCapability(capability)); err != nil {
		return indexservice.Scope{}, "", status.Error(codes.PermissionDenied, resource+" capability is not authorized")
	}
	return scope, principal.PrincipalID, nil
}

type indexPageToken struct {
	Version      uint32 `json:"version"`
	Kind         string `json:"kind"`
	SpaceID      string `json:"space_id"`
	DomainID     string `json:"domain_id"`
	FilterSHA256 string `json:"filter_sha256"`
	Offset       int    `json:"offset"`
}

func (s *AdminIndexService) pageOffset(token, kind string, scope indexservice.Scope, filter any, count int) (int, error) {
	if token == "" {
		return 0, nil
	}
	var value indexPageToken
	if err := s.tokens.Open(token, &value); err != nil {
		return 0, status.Error(codes.InvalidArgument, "page_token is invalid")
	}
	if value.Version != 1 || value.Kind != kind || value.SpaceID != scope.SpaceID || value.DomainID != scope.DomainID || value.FilterSHA256 != indexFilterDigest(filter) || value.Offset < 0 || value.Offset > count {
		return 0, status.Error(codes.InvalidArgument, "page_token does not match the request")
	}
	return value.Offset, nil
}

func (s *AdminIndexService) nextPage(kind string, scope indexservice.Scope, filter any, offset, count int) (string, error) {
	if offset >= count {
		return "", nil
	}
	return s.tokens.Seal(indexPageToken{Version: 1, Kind: kind, SpaceID: scope.SpaceID, DomainID: scope.DomainID, FilterSHA256: indexFilterDigest(filter), Offset: offset})
}

func indexFilterDigest(value any) string {
	raw, _ := json.Marshal(value)
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func pageEnd(offset, size, count int) int {
	end := offset + size
	if end > count {
		return count
	}
	return end
}

func mutateVersionInput(scope indexservice.Scope, principalID, versionID, etag, reason, key string) indexservice.MutateVersionInput {
	return indexservice.MutateVersionInput{Scope: scope, PrincipalID: principalID, VersionID: indexmodel.IndexVersionID(strings.TrimSpace(versionID)), ETag: etag, Reason: reason, IdempotencyKey: key}
}

func etagPrecondition(value *commonv1.EtagPrecondition) string {
	if value == nil {
		return ""
	}
	return string(value.GetEtag())
}

func indexKindFromProto(value adminv1.IndexKind) (indexmodel.Kind, error) {
	switch value {
	case adminv1.IndexKind_INDEX_KIND_VECTOR:
		return indexmodel.KindVector, nil
	case adminv1.IndexKind_INDEX_KIND_LEXICAL:
		return indexmodel.KindLexical, nil
	default:
		return "", status.Error(codes.InvalidArgument, "index kind is required")
	}
}

func indexKindToProto(value indexmodel.Kind) adminv1.IndexKind {
	if value == indexmodel.KindVector {
		return adminv1.IndexKind_INDEX_KIND_VECTOR
	}
	if value == indexmodel.KindLexical {
		return adminv1.IndexKind_INDEX_KIND_LEXICAL
	}
	return adminv1.IndexKind_INDEX_KIND_UNSPECIFIED
}

func indexMembershipFromProto(value *adminv1.IndexMembershipDefinition) (indexmodel.MembershipDefinition, error) {
	if value == nil {
		return indexmodel.MembershipDefinition{}, nil
	}
	out := indexmodel.MembershipDefinition{EmbeddingDefinitionVersionIDs: append([]string(nil), value.GetEmbeddingDefinitionVersionIds()...)}
	out.LexicalProjections = make([]indexmodel.LexicalDocumentProjection, 0, len(value.GetLexicalProjections()))
	for _, projection := range value.GetLexicalProjections() {
		if projection == nil {
			return indexmodel.MembershipDefinition{}, status.Error(codes.InvalidArgument, "lexical projection is required")
		}
		mapped := indexmodel.LexicalDocumentProjection{ProjectionID: strings.TrimSpace(projection.GetProjectionId())}
		switch projection.GetEntityKind() {
		case commonv1.EntityKind_ENTITY_KIND_NODE:
			mapped.EntityKind = derivedmodel.EntityKindNode
		case commonv1.EntityKind_ENTITY_KIND_EDGE:
			mapped.EntityKind = derivedmodel.EntityKindEdge
		default:
			return indexmodel.MembershipDefinition{}, status.Error(codes.InvalidArgument, "lexical projection entity kind is required")
		}
		mapped.Fields = make([]indexmodel.LexicalFieldConfiguration, 0, len(projection.GetFields()))
		for _, field := range projection.GetFields() {
			if field == nil {
				return indexmodel.MembershipDefinition{}, status.Error(codes.InvalidArgument, "lexical field configuration is required")
			}
			mapped.Fields = append(mapped.Fields, indexmodel.LexicalFieldConfiguration{
				LexicalFieldID: strings.TrimSpace(field.GetLexicalFieldId()), SourceFieldID: strings.TrimSpace(field.GetSourceFieldId()),
				IndexAnalyzerVersionID: strings.TrimSpace(field.GetIndexAnalyzerVersionId()), SearchAnalyzerVersionID: strings.TrimSpace(field.GetSearchAnalyzerVersionId()),
				EmitPositions: field.GetEmitPositions(), EmitOffsets: field.GetEmitOffsets(),
			})
		}
		out.LexicalProjections = append(out.LexicalProjections, mapped)
	}
	return out, nil
}

func lexicalConfigurationFromProto(value *adminv1.LexicalIndexConfiguration) (*indexmodel.LexicalConfiguration, error) {
	if value == nil || value.GetDefaultRanking() == nil {
		return nil, status.Error(codes.InvalidArgument, "lexical_configuration.default_ranking is required")
	}
	ranking := value.GetDefaultRanking()
	out := &indexmodel.LexicalConfiguration{DefaultRanking: indexmodel.LexicalRankingConfiguration{}}
	switch ranking.GetAlgorithm() {
	case commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_UNSPECIFIED, commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_BM25:
		out.DefaultRanking.Algorithm = indexmodel.LexicalRankingBM25
	case commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_BM25F:
		out.DefaultRanking.Algorithm = indexmodel.LexicalRankingBM25F
	default:
		return nil, status.Error(codes.InvalidArgument, "lexical ranking algorithm is invalid")
	}
	if ranking.K1 != nil {
		k1 := ranking.GetK1()
		out.DefaultRanking.K1 = &k1
	}
	if ranking.B != nil {
		b := ranking.GetB()
		out.DefaultRanking.B = &b
	}
	out.DefaultRanking.Fields = make([]indexmodel.LexicalFieldRanking, 0, len(ranking.GetFields()))
	for _, field := range ranking.GetFields() {
		if field == nil {
			return nil, status.Error(codes.InvalidArgument, "lexical field ranking is required")
		}
		mapped := indexmodel.LexicalFieldRanking{LexicalFieldID: strings.TrimSpace(field.GetLexicalFieldId()), Weight: field.GetWeight()}
		if field.B != nil {
			b := field.GetB()
			mapped.B = &b
		}
		out.DefaultRanking.Fields = append(out.DefaultRanking.Fields, mapped)
	}
	return out, nil
}

func indexPartitionFromProto(value *adminv1.IndexPartitionDefinition) (indexmodel.PartitionDefinition, error) {
	if value == nil {
		return indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle, MissingValuePolicy: indexmodel.MissingPartitionValueReject}, nil
	}
	out := indexmodel.PartitionDefinition{FieldID: strings.TrimSpace(value.GetFieldId()), DefaultPartitionKey: strings.TrimSpace(value.GetDefaultPartitionKey())}
	switch value.GetMode() {
	case adminv1.IndexPartitionMode_INDEX_PARTITION_MODE_SINGLE:
		out.Mode = indexmodel.PartitionModeSingle
	case adminv1.IndexPartitionMode_INDEX_PARTITION_MODE_FIELD:
		out.Mode = indexmodel.PartitionModeField
	default:
		return indexmodel.PartitionDefinition{}, status.Error(codes.InvalidArgument, "partition mode is required")
	}
	switch value.GetMissingValuePolicy() {
	case adminv1.MissingPartitionValuePolicy_MISSING_PARTITION_VALUE_POLICY_REJECT:
		out.MissingValuePolicy = indexmodel.MissingPartitionValueReject
	case adminv1.MissingPartitionValuePolicy_MISSING_PARTITION_VALUE_POLICY_DEFAULT_PARTITION:
		out.MissingValuePolicy = indexmodel.MissingPartitionValueDefault
	default:
		return indexmodel.PartitionDefinition{}, status.Error(codes.InvalidArgument, "missing partition value policy is required")
	}
	return out, nil
}

func indexLifecycleFromProto(value adminv1.IndexVersionLifecycle) (indexmodel.VersionLifecycle, error) {
	switch value {
	case adminv1.IndexVersionLifecycle_INDEX_VERSION_LIFECYCLE_PREPARING:
		return indexmodel.VersionLifecyclePreparing, nil
	case adminv1.IndexVersionLifecycle_INDEX_VERSION_LIFECYCLE_ACTIVE:
		return indexmodel.VersionLifecycleActive, nil
	case adminv1.IndexVersionLifecycle_INDEX_VERSION_LIFECYCLE_DEPRECATED:
		return indexmodel.VersionLifecycleDeprecated, nil
	case adminv1.IndexVersionLifecycle_INDEX_VERSION_LIFECYCLE_RETIRED:
		return indexmodel.VersionLifecycleRetired, nil
	case adminv1.IndexVersionLifecycle_INDEX_VERSION_LIFECYCLE_DELETED:
		return indexmodel.VersionLifecycleDeleted, nil
	default:
		return "", status.Error(codes.InvalidArgument, "index version lifecycle is invalid")
	}
}

func indexLifecycleToProto(value indexmodel.VersionLifecycle) adminv1.IndexVersionLifecycle {
	switch value {
	case indexmodel.VersionLifecyclePreparing:
		return adminv1.IndexVersionLifecycle_INDEX_VERSION_LIFECYCLE_PREPARING
	case indexmodel.VersionLifecycleActive:
		return adminv1.IndexVersionLifecycle_INDEX_VERSION_LIFECYCLE_ACTIVE
	case indexmodel.VersionLifecycleDeprecated:
		return adminv1.IndexVersionLifecycle_INDEX_VERSION_LIFECYCLE_DEPRECATED
	case indexmodel.VersionLifecycleRetired:
		return adminv1.IndexVersionLifecycle_INDEX_VERSION_LIFECYCLE_RETIRED
	case indexmodel.VersionLifecycleDeleted:
		return adminv1.IndexVersionLifecycle_INDEX_VERSION_LIFECYCLE_DELETED
	default:
		return adminv1.IndexVersionLifecycle_INDEX_VERSION_LIFECYCLE_UNSPECIFIED
	}
}

func indexGenerationStateFromProto(value adminv1.IndexGenerationState) (indexmodel.GenerationState, error) {
	switch value {
	case adminv1.IndexGenerationState_INDEX_GENERATION_STATE_BUILDING:
		return indexmodel.GenerationStateBuilding, nil
	case adminv1.IndexGenerationState_INDEX_GENERATION_STATE_CATCHING_UP:
		return indexmodel.GenerationStateCatchingUp, nil
	case adminv1.IndexGenerationState_INDEX_GENERATION_STATE_READY:
		return indexmodel.GenerationStateReady, nil
	case adminv1.IndexGenerationState_INDEX_GENERATION_STATE_SERVING:
		return indexmodel.GenerationStateServing, nil
	case adminv1.IndexGenerationState_INDEX_GENERATION_STATE_SUPERSEDED:
		return indexmodel.GenerationStateSuperseded, nil
	case adminv1.IndexGenerationState_INDEX_GENERATION_STATE_FAILED:
		return indexmodel.GenerationStateFailed, nil
	default:
		return "", status.Error(codes.InvalidArgument, "index generation state is invalid")
	}
}

func indexGenerationStateToProto(value indexmodel.GenerationState) adminv1.IndexGenerationState {
	switch value {
	case indexmodel.GenerationStateBuilding:
		return adminv1.IndexGenerationState_INDEX_GENERATION_STATE_BUILDING
	case indexmodel.GenerationStateCatchingUp:
		return adminv1.IndexGenerationState_INDEX_GENERATION_STATE_CATCHING_UP
	case indexmodel.GenerationStateReady:
		return adminv1.IndexGenerationState_INDEX_GENERATION_STATE_READY
	case indexmodel.GenerationStateServing:
		return adminv1.IndexGenerationState_INDEX_GENERATION_STATE_SERVING
	case indexmodel.GenerationStateSuperseded:
		return adminv1.IndexGenerationState_INDEX_GENERATION_STATE_SUPERSEDED
	case indexmodel.GenerationStateFailed:
		return adminv1.IndexGenerationState_INDEX_GENERATION_STATE_FAILED
	default:
		return adminv1.IndexGenerationState_INDEX_GENERATION_STATE_UNSPECIFIED
	}
}

func indexToProto(value indexmodel.Index) *adminv1.Index {
	return &adminv1.Index{IndexId: string(value.ID), Scope: &commonv1.ResourceScope{SpaceId: value.SpaceID, DomainId: value.DomainID}, Key: value.Key, DisplayName: value.DisplayName, Description: value.Description, Kind: indexKindToProto(value.Kind), ActiveVersionId: string(value.ActiveVersionID), Etag: []byte(value.ETag), Labels: value.Labels, CreateTime: timestamp(value.CreateTime), UpdateTime: timestamp(value.UpdateTime), DeleteTime: timestamp(value.DeleteTime)}
}

func indexVersionToProto(value indexmodel.Version) *adminv1.IndexVersion {
	dependencies := make([]*commonv1.ResolvedDependency, 0, len(value.ResolvedDependencies))
	for _, dependency := range value.ResolvedDependencies {
		dependencies = append(dependencies, &commonv1.ResolvedDependency{Identity: indexResourceIdentityToProto(dependency.Identity), StructuralFingerprint: digest(dependency.StructuralFingerprint), DependencyKind: dependency.DependencyKind})
	}
	var vectorConfiguration *adminv1.VectorIndexConfiguration
	if value.Kind != indexmodel.KindLexical {
		algorithms := make([]adminv1.IndexAlgorithm, 0, len(value.VectorConfiguration.PermittedAlgorithms))
		for _, algorithm := range value.VectorConfiguration.PermittedAlgorithms {
			if algorithm == indexmodel.AlgorithmFlat {
				algorithms = append(algorithms, adminv1.IndexAlgorithm_INDEX_ALGORITHM_FLAT)
			} else if algorithm == indexmodel.AlgorithmHNSW {
				algorithms = append(algorithms, adminv1.IndexAlgorithm_INDEX_ALGORITHM_HNSW)
			}
		}
		vectorConfiguration = &adminv1.VectorIndexConfiguration{EmbeddingTypeId: value.VectorConfiguration.EmbeddingTypeID, EmbeddingTypeFingerprint: digest(value.VectorConfiguration.EmbeddingTypeFingerprint), Metric: indexMetricToProto(value.VectorConfiguration.Metric), PermittedAlgorithms: algorithms}
		if value.VectorConfiguration.HNSW != nil {
			maximumConnections := value.VectorConfiguration.HNSW.MaximumConnections
			constructionEffort := value.VectorConfiguration.HNSW.ConstructionEffort
			vectorConfiguration.Hnsw = &adminv1.HnswConstructionConfiguration{MaximumConnections: &maximumConnections, ConstructionEffort: &constructionEffort}
		}
	}
	return &adminv1.IndexVersion{
		IndexVersionId: string(value.ID), IndexId: string(value.IndexID), Version: value.Version,
		Scope: &commonv1.ResourceScope{SpaceId: value.SpaceID, DomainId: value.DomainID}, Kind: indexKindToProto(value.Kind),
		Membership:           indexMembershipToProto(value.Membership),
		Partitioning:         indexPartitionToProto(value.Partitioning),
		VectorConfiguration:  vectorConfiguration,
		LexicalConfiguration: lexicalConfigurationToProto(value.LexicalConfiguration),
		SecurityPopulation:   indexSecurityToProto(value.SecurityPopulation), ResolvedDependencies: dependencies,
		StructuralFingerprint: digest(value.StructuralFingerprint), Lifecycle: indexLifecycleToProto(value.Lifecycle), Readiness: indexReadinessToProto(value.Readiness), Diagnostics: schemaDiagnosticsToProto(value.Diagnostics),
		ActivationRevision: domainRevision(value.DomainID, value.ActivationRevision), Etag: []byte(value.ETag), CreateTime: timestamp(value.CreateTime), UpdateTime: timestamp(value.UpdateTime),
	}
}

func indexMembershipToProto(value indexmodel.MembershipDefinition) *adminv1.IndexMembershipDefinition {
	out := &adminv1.IndexMembershipDefinition{EmbeddingDefinitionVersionIds: append([]string(nil), value.EmbeddingDefinitionVersionIDs...)}
	out.LexicalProjections = make([]*adminv1.LexicalDocumentProjection, 0, len(value.LexicalProjections))
	for _, projection := range value.LexicalProjections {
		kind := commonv1.EntityKind_ENTITY_KIND_UNSPECIFIED
		if projection.EntityKind == derivedmodel.EntityKindNode {
			kind = commonv1.EntityKind_ENTITY_KIND_NODE
		} else if projection.EntityKind == derivedmodel.EntityKindEdge {
			kind = commonv1.EntityKind_ENTITY_KIND_EDGE
		}
		mapped := &adminv1.LexicalDocumentProjection{ProjectionId: projection.ProjectionID, EntityKind: kind, Fields: make([]*adminv1.LexicalFieldConfiguration, 0, len(projection.Fields))}
		for _, field := range projection.Fields {
			mapped.Fields = append(mapped.Fields, &adminv1.LexicalFieldConfiguration{
				LexicalFieldId: field.LexicalFieldID, SourceFieldId: field.SourceFieldID,
				IndexAnalyzerVersionId: field.IndexAnalyzerVersionID, SearchAnalyzerVersionId: field.SearchAnalyzerVersionID,
				EmitPositions: field.EmitPositions, EmitOffsets: field.EmitOffsets,
			})
		}
		out.LexicalProjections = append(out.LexicalProjections, mapped)
	}
	return out
}

func lexicalConfigurationToProto(value *indexmodel.LexicalConfiguration) *adminv1.LexicalIndexConfiguration {
	if value == nil {
		return nil
	}
	algorithm := commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_UNSPECIFIED
	if value.DefaultRanking.Algorithm == indexmodel.LexicalRankingBM25 {
		algorithm = commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_BM25
	} else if value.DefaultRanking.Algorithm == indexmodel.LexicalRankingBM25F {
		algorithm = commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_BM25F
	}
	ranking := &commonv1.LexicalRankingConfiguration{Algorithm: algorithm, Fields: make([]*commonv1.LexicalFieldRanking, 0, len(value.DefaultRanking.Fields))}
	if value.DefaultRanking.K1 != nil {
		k1 := *value.DefaultRanking.K1
		ranking.K1 = &k1
	}
	if value.DefaultRanking.B != nil {
		b := *value.DefaultRanking.B
		ranking.B = &b
	}
	for _, field := range value.DefaultRanking.Fields {
		mapped := &commonv1.LexicalFieldRanking{LexicalFieldId: field.LexicalFieldID, Weight: field.Weight}
		if field.B != nil {
			b := *field.B
			mapped.B = &b
		}
		ranking.Fields = append(ranking.Fields, mapped)
	}
	return &adminv1.LexicalIndexConfiguration{DefaultRanking: ranking}
}

func indexPartitionToProto(value indexmodel.PartitionDefinition) *adminv1.IndexPartitionDefinition {
	mode := adminv1.IndexPartitionMode_INDEX_PARTITION_MODE_SINGLE
	if value.Mode == indexmodel.PartitionModeField {
		mode = adminv1.IndexPartitionMode_INDEX_PARTITION_MODE_FIELD
	}
	missing := adminv1.MissingPartitionValuePolicy_MISSING_PARTITION_VALUE_POLICY_REJECT
	if value.MissingValuePolicy == indexmodel.MissingPartitionValueDefault {
		missing = adminv1.MissingPartitionValuePolicy_MISSING_PARTITION_VALUE_POLICY_DEFAULT_PARTITION
	}
	return &adminv1.IndexPartitionDefinition{Mode: mode, FieldId: value.FieldID, MissingValuePolicy: missing, DefaultPartitionKey: value.DefaultPartitionKey}
}

func indexSecurityToProto(value indexmodel.SecurityPopulationBinding) *adminv1.IndexSecurityPopulationBinding {
	return &adminv1.IndexSecurityPopulationBinding{SecurityPopulationId: string(value.SecurityPopulationID), SecurityPopulationVersionId: string(value.SecurityPopulationVersionID), MembershipPolicyFingerprint: digest(value.MembershipPolicyFingerprint)}
}

func indexGenerationToProto(scope indexservice.Scope, value indexmodel.Generation) *adminv1.IndexGeneration {
	algorithm := adminv1.IndexAlgorithm_INDEX_ALGORITHM_UNSPECIFIED
	if value.Algorithm == indexmodel.AlgorithmFlat {
		algorithm = adminv1.IndexAlgorithm_INDEX_ALGORITHM_FLAT
	} else if value.Algorithm == indexmodel.AlgorithmHNSW {
		algorithm = adminv1.IndexAlgorithm_INDEX_ALGORITHM_HNSW
	} else if value.Algorithm == indexmodel.AlgorithmLexicalNative {
		algorithm = adminv1.IndexAlgorithm_INDEX_ALGORITHM_LEXICAL_NATIVE
	}
	return &adminv1.IndexGeneration{IndexGenerationId: string(value.ID), IndexVersionId: string(value.IndexVersionID), PartitionKey: value.PartitionKey, NodeId: value.NodeID, Algorithm: algorithm, State: indexGenerationStateToProto(value.State), BuildRevision: domainRevision(scope.DomainID, value.BuildRevision), AppliedRevision: domainRevision(scope.DomainID, value.AppliedRevision), DurableRevision: domainRevision(scope.DomainID, value.DurableRevision), EntryCount: value.EntryCount, StorageBytes: value.StorageBytes, ManifestDigest: digest(value.ManifestDigest), SecurityPopulation: indexSecurityToProto(value.SecurityPopulation), Diagnostics: schemaDiagnosticsToProto(value.Diagnostics), CreateTime: timestamp(value.CreateTime), UpdateTime: timestamp(value.UpdateTime)}
}

func indexOperationToProto(scope indexservice.Scope, value indexmodel.OperationIntent) *commonv1.LongRunningOperation {
	state := commonv1.OperationState_OPERATION_STATE_PENDING
	switch value.State {
	case indexmodel.OperationSucceeded:
		state = commonv1.OperationState_OPERATION_STATE_SUCCEEDED
	case indexmodel.OperationFailed:
		state = commonv1.OperationState_OPERATION_STATE_FAILED
	case indexmodel.OperationCancelled:
		state = commonv1.OperationState_OPERATION_STATE_CANCELLED
	}
	target := &commonv1.OperationTarget{ResourceType: "index", ResourceId: string(value.TargetIndexID), VersionId: string(value.TargetVersionID)}
	out := &commonv1.LongRunningOperation{OperationId: string(value.ID), OperationType: string(value.Kind), Scope: &commonv1.OperationScope{SpaceId: scope.SpaceID, DomainId: scope.DomainID}, Target: target, State: state, Cancellable: false, LogicalIntentRevision: domainRevision(scope.DomainID, value.LogicalRevision), CreateTime: timestamp(value.CreateTime), UpdateTime: timestamp(value.UpdateTime)}
	if value.State == indexmodel.OperationFailed {
		out.TerminalError = &commonv1.MycelErrorDetail{Reason: "INDEX_MAINTENANCE_FAILED", RetryDisposition: commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, ResourceType: "index", ResourceId: string(value.TargetIndexID)}
	}
	return out
}

func indexUsageToProto(value catalogmodel.UsageReference) *commonv1.UsageReference {
	return &commonv1.UsageReference{Owner: indexResourceIdentityToProto(value.Owner), UsageKind: value.UsageKind, OwnerRevision: domainRevision(value.Owner.DomainID, value.OwnerRevision), CreateTime: timestamp(value.CreateTime)}
}

func indexResourceIdentityToProto(value catalogmodel.ResourceIdentity) *commonv1.ResourceIdentity {
	return &commonv1.ResourceIdentity{ResourceType: value.ResourceType, ResourceId: value.ResourceID, VersionId: value.VersionID, Scope: &commonv1.ResourceScope{SpaceId: value.SpaceID, DomainId: value.DomainID}}
}

func indexMetricToProto(value indexmodel.Metric) commonv1.VectorMetric {
	switch value {
	case indexmodel.MetricCosine:
		return commonv1.VectorMetric_VECTOR_METRIC_COSINE
	case indexmodel.MetricInnerProduct:
		return commonv1.VectorMetric_VECTOR_METRIC_INNER_PRODUCT
	case indexmodel.MetricSquaredL2:
		return commonv1.VectorMetric_VECTOR_METRIC_SQUARED_L2
	default:
		return commonv1.VectorMetric_VECTOR_METRIC_UNSPECIFIED
	}
}

func indexReadinessToProto(value catalogmodel.Readiness) commonv1.ResourceReadiness {
	switch value {
	case catalogmodel.ReadinessPending:
		return commonv1.ResourceReadiness_RESOURCE_READINESS_PENDING
	case catalogmodel.ReadinessReady:
		return commonv1.ResourceReadiness_RESOURCE_READINESS_READY
	case catalogmodel.ReadinessBlocked:
		return commonv1.ResourceReadiness_RESOURCE_READINESS_BLOCKED
	case catalogmodel.ReadinessFailed:
		return commonv1.ResourceReadiness_RESOURCE_READINESS_FAILED
	default:
		return commonv1.ResourceReadiness_RESOURCE_READINESS_UNSPECIFIED
	}
}

func domainRevision(domainID string, revision uint64) *commonv1.DomainRevision {
	if strings.TrimSpace(domainID) == "" || revision == 0 {
		return nil
	}
	return &commonv1.DomainRevision{ConsistencyDomainId: domainID, Revision: revision}
}

func digest(value string) []byte {
	decoded, err := hex.DecodeString(strings.TrimSpace(value))
	if err == nil {
		return decoded
	}
	return []byte(strings.TrimSpace(value))
}

func timestamp(value time.Time) *timestamppb.Timestamp {
	if value.IsZero() {
		return nil
	}
	return timestamppb.New(value.UTC())
}
