package admin

import (
	"context"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
)

const (
	capAnalyzerRead   = "analyzer.read"
	capAnalyzerManage = "analyzer.manage"
)

func (s *AdminInferenceService) CreateAnalyzer(ctx context.Context, req *adminv1.CreateAnalyzerRequest) (*adminv1.CreateAnalyzerResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capAnalyzerManage, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	if err := catalog.SeedAnalyzerBuiltins(ctx, scope); err != nil {
		return nil, err
	}
	item, err := catalog.CreateAnalyzer(ctx, schemaservice.CreateAnalyzerInput{Scope: scope, ID: analyzercatalog.ID(req.GetAnalyzerId()), Key: req.GetKey(), DisplayName: req.GetDisplayName(), Description: req.GetDescription(), Labels: req.GetLabels(), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateAnalyzerResponse{Analyzer: analyzerToProto(item)}, nil
}

func (s *AdminInferenceService) GetAnalyzer(ctx context.Context, req *adminv1.GetAnalyzerRequest) (*adminv1.GetAnalyzerResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capAnalyzerRead, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	item, err := catalog.GetAnalyzer(ctx, scope, analyzercatalog.ID(req.GetAnalyzerId()))
	if err != nil {
		return nil, err
	}
	return &adminv1.GetAnalyzerResponse{Analyzer: analyzerToProto(item)}, nil
}

func (s *AdminInferenceService) ListAnalyzers(ctx context.Context, req *adminv1.ListAnalyzersRequest) (*adminv1.ListAnalyzersResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capAnalyzerRead, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	if err := catalog.SeedAnalyzerBuiltins(ctx, scope); err != nil {
		return nil, err
	}
	items, err := catalog.ListAnalyzers(ctx, scope, req.GetIncludeDeleted())
	if err != nil {
		return nil, err
	}
	page, next, err := paginateAdminInference(items, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListAnalyzersResponse{NextPageToken: next}
	for _, item := range page {
		response.Analyzers = append(response.Analyzers, analyzerToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) CreateAnalyzerVersion(ctx context.Context, req *adminv1.CreateAnalyzerVersionRequest) (*adminv1.CreateAnalyzerVersionResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capAnalyzerManage, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	indexPipeline, err := analyzerPipelineFromProto(req.GetIndexPipeline())
	if err != nil {
		return nil, err
	}
	searchPipeline, err := analyzerPipelineFromProto(req.GetSearchPipeline())
	if err != nil {
		return nil, err
	}
	item, err := catalog.CreateAnalyzerVersion(ctx, schemaservice.CreateAnalyzerVersionInput{Scope: scope, AnalyzerID: analyzercatalog.ID(req.GetAnalyzerId()), ID: analyzercatalog.VersionID(req.GetAnalyzerVersionId()), IndexPipeline: indexPipeline, SearchPipeline: searchPipeline, AnalyzerExpectedETag: etagFromProto(req.GetAnalyzerPrecondition()), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateAnalyzerVersionResponse{AnalyzerVersion: analyzerVersionToProto(item)}, nil
}

func (s *AdminInferenceService) GetAnalyzerVersion(ctx context.Context, req *adminv1.GetAnalyzerVersionRequest) (*adminv1.GetAnalyzerVersionResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capAnalyzerRead, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	item, err := catalog.GetAnalyzerVersion(ctx, scope, analyzercatalog.VersionID(req.GetAnalyzerVersionId()))
	if err != nil {
		return nil, err
	}
	return &adminv1.GetAnalyzerVersionResponse{AnalyzerVersion: analyzerVersionToProto(item)}, nil
}

func (s *AdminInferenceService) ListAnalyzerVersions(ctx context.Context, req *adminv1.ListAnalyzerVersionsRequest) (*adminv1.ListAnalyzerVersionsResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capAnalyzerRead, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	items, err := catalog.ListAnalyzerVersions(ctx, scope, analyzercatalog.ID(req.GetAnalyzerId()))
	if err != nil {
		return nil, err
	}
	allowed := map[catalogmodel.Lifecycle]bool{}
	for _, lifecycle := range req.GetLifecycle() {
		if mapped := embeddingLifecycleFromProto(lifecycle); mapped != "" {
			allowed[mapped] = true
		}
	}
	filtered := items[:0]
	for _, item := range items {
		if len(allowed) == 0 || allowed[item.Lifecycle] {
			filtered = append(filtered, item)
		}
	}
	page, next, err := paginateAdminInference(filtered, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListAnalyzerVersionsResponse{NextPageToken: next}
	for _, item := range page {
		response.AnalyzerVersions = append(response.AnalyzerVersions, analyzerVersionToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) ActivateAnalyzerVersion(ctx context.Context, req *adminv1.ActivateAnalyzerVersionRequest) (*adminv1.ActivateAnalyzerVersionResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capAnalyzerManage, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	parent, item, err := catalog.ActivateAnalyzerVersion(ctx, scope, analyzercatalog.VersionID(req.GetAnalyzerVersionId()), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.ActivateAnalyzerVersionResponse{Analyzer: analyzerToProto(parent), AnalyzerVersion: analyzerVersionToProto(item)}, nil
}

func (s *AdminInferenceService) DeprecateAnalyzerVersion(ctx context.Context, req *adminv1.DeprecateAnalyzerVersionRequest) (*adminv1.DeprecateAnalyzerVersionResponse, error) {
	item, err := s.setAnalyzerVersionLifecycle(ctx, req.GetScope(), req.GetAnalyzerVersionId(), catalogmodel.LifecycleDeprecated, req.GetPrecondition(), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.DeprecateAnalyzerVersionResponse{AnalyzerVersion: analyzerVersionToProto(item)}, nil
}

func (s *AdminInferenceService) ReactivateAnalyzerVersion(ctx context.Context, req *adminv1.ReactivateAnalyzerVersionRequest) (*adminv1.ReactivateAnalyzerVersionResponse, error) {
	item, err := s.setAnalyzerVersionLifecycle(ctx, req.GetScope(), req.GetAnalyzerVersionId(), catalogmodel.LifecycleActive, req.GetPrecondition(), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.ReactivateAnalyzerVersionResponse{AnalyzerVersion: analyzerVersionToProto(item)}, nil
}

func (s *AdminInferenceService) RetireAnalyzerVersion(ctx context.Context, req *adminv1.RetireAnalyzerVersionRequest) (*adminv1.RetireAnalyzerVersionResponse, error) {
	item, err := s.setAnalyzerVersionLifecycle(ctx, req.GetScope(), req.GetAnalyzerVersionId(), catalogmodel.LifecycleRetired, req.GetPrecondition(), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.RetireAnalyzerVersionResponse{Operation: completedDomainCatalogOperation("analyzer_version.retire", "analyzer", string(item.AnalyzerID), string(item.ID), req.GetIdempotencyKey(), item.DomainID, item.UpdateRevision, item.UpdateTime)}, nil
}

func (s *AdminInferenceService) DeleteAnalyzer(ctx context.Context, req *adminv1.DeleteAnalyzerRequest) (*adminv1.DeleteAnalyzerResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capAnalyzerManage, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	item, err := catalog.DeleteAnalyzer(ctx, scope, analyzercatalog.ID(req.GetAnalyzerId()), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.DeleteAnalyzerResponse{Operation: completedDomainCatalogOperation("analyzer.delete", "analyzer", string(item.ID), "", req.GetIdempotencyKey(), item.DomainID, item.UpdateRevision, item.UpdateTime)}, nil
}

func (s *AdminInferenceService) ListAnalyzerUsage(ctx context.Context, req *adminv1.ListAnalyzerUsageRequest) (*adminv1.ListAnalyzerUsageResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capAnalyzerRead, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	items, err := catalog.ListAnalyzerUsage(ctx, scope, analyzercatalog.ID(req.GetAnalyzerId()), analyzercatalog.VersionID(req.GetAnalyzerVersionId()))
	if err != nil {
		return nil, err
	}
	page, next, err := paginateAdminInference(items, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListAnalyzerUsageResponse{NextPageToken: next}
	for _, item := range page {
		response.Usage = append(response.Usage, usageReferenceToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) setAnalyzerVersionLifecycle(ctx context.Context, rawScope *commonv1.ResourceScope, rawID string, target catalogmodel.Lifecycle, precondition *commonv1.EtagPrecondition, idempotencyKey string) (analyzercatalog.Version, error) {
	scope, access, err := domainCatalogScopeFromProto(rawScope)
	if err != nil {
		return analyzercatalog.Version{}, err
	}
	if _, err := s.requireInferenceCapability(ctx, capAnalyzerManage, access); err != nil {
		return analyzercatalog.Version{}, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return analyzercatalog.Version{}, err
	}
	return catalog.SetAnalyzerVersionLifecycle(ctx, scope, analyzercatalog.VersionID(rawID), target, etagFromProto(precondition), idempotencyKey)
}
