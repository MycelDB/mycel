package admin

import (
	"context"
	"strings"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	daemoninference "github.com/myceldb/mycel/internal/inference/service"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *AdminInferenceService) CreateInferenceBudgetPolicy(ctx context.Context, req *adminv1.CreateInferenceBudgetPolicyRequest) (*adminv1.CreateInferenceBudgetPolicyResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceBudgetManage)
	if err != nil {
		return nil, err
	}
	item, err := authority.CreateInferenceBudgetPolicy(ctx, daemoninference.CreateInferenceBudgetPolicyInput{ID: req.GetInferenceBudgetPolicyId(), Scope: scope, Key: req.GetKey(), DisplayName: req.GetDisplayName(), Description: req.GetDescription(), Labels: req.GetLabels(), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateInferenceBudgetPolicyResponse{InferenceBudgetPolicy: inferenceBudgetPolicyToProto(item)}, nil
}

func (s *AdminInferenceService) GetInferenceBudgetPolicy(ctx context.Context, req *adminv1.GetInferenceBudgetPolicyRequest) (*adminv1.GetInferenceBudgetPolicyResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceBudgetRead)
	if err != nil {
		return nil, err
	}
	item, err := authority.GetInferenceBudgetPolicy(ctx, scope, req.GetInferenceBudgetPolicyId())
	if err != nil {
		return nil, err
	}
	return &adminv1.GetInferenceBudgetPolicyResponse{InferenceBudgetPolicy: inferenceBudgetPolicyToProto(item)}, nil
}

func (s *AdminInferenceService) ListInferenceBudgetPolicies(ctx context.Context, req *adminv1.ListInferenceBudgetPoliciesRequest) (*adminv1.ListInferenceBudgetPoliciesResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceBudgetRead)
	if err != nil {
		return nil, err
	}
	items, err := authority.ListInferenceBudgetPolicies(ctx, scope)
	if err != nil {
		return nil, err
	}
	page, next, err := paginateAdminInference(items, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListInferenceBudgetPoliciesResponse{NextPageToken: next}
	for _, item := range page {
		response.InferenceBudgetPolicies = append(response.InferenceBudgetPolicies, inferenceBudgetPolicyToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) CreateInferenceBudgetPolicyVersion(ctx context.Context, req *adminv1.CreateInferenceBudgetPolicyVersionRequest) (*adminv1.CreateInferenceBudgetPolicyVersionResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceBudgetManage)
	if err != nil {
		return nil, err
	}
	item, err := authority.CreateInferenceBudgetPolicyVersion(ctx, daemoninference.CreateInferenceBudgetPolicyVersionInput{ID: req.GetInferenceBudgetPolicyVersionId(), PolicyID: req.GetInferenceBudgetPolicyId(), Scope: scope, Operations: operationsFromProto(req.GetOperations()), UsageModes: workloadModesFromProto(req.GetUsageModes()), Limits: budgetLimitsFromProto(req.GetLimits()), ExpectedETag: etagFromProto(req.GetPolicyPrecondition()), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateInferenceBudgetPolicyVersionResponse{InferenceBudgetPolicyVersion: inferenceBudgetVersionToProto(item)}, nil
}

func (s *AdminInferenceService) GetInferenceBudgetPolicyVersion(ctx context.Context, req *adminv1.GetInferenceBudgetPolicyVersionRequest) (*adminv1.GetInferenceBudgetPolicyVersionResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceBudgetRead)
	if err != nil {
		return nil, err
	}
	item, err := authority.GetInferenceBudgetPolicyVersion(ctx, scope, req.GetInferenceBudgetPolicyVersionId())
	if err != nil {
		return nil, err
	}
	return &adminv1.GetInferenceBudgetPolicyVersionResponse{InferenceBudgetPolicyVersion: inferenceBudgetVersionToProto(item)}, nil
}

func (s *AdminInferenceService) ListInferenceBudgetPolicyVersions(ctx context.Context, req *adminv1.ListInferenceBudgetPolicyVersionsRequest) (*adminv1.ListInferenceBudgetPolicyVersionsResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceBudgetRead)
	if err != nil {
		return nil, err
	}
	items, err := authority.ListInferenceBudgetPolicyVersions(ctx, scope, req.GetInferenceBudgetPolicyId())
	if err != nil {
		return nil, err
	}
	allowed := map[catalogmodel.Lifecycle]bool{}
	for _, value := range req.GetLifecycle() {
		if mapped := embeddingLifecycleFromProto(value); mapped != "" {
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
	response := &adminv1.ListInferenceBudgetPolicyVersionsResponse{NextPageToken: next}
	for _, item := range page {
		response.InferenceBudgetPolicyVersions = append(response.InferenceBudgetPolicyVersions, inferenceBudgetVersionToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) ActivateInferenceBudgetPolicyVersion(ctx context.Context, req *adminv1.ActivateInferenceBudgetPolicyVersionRequest) (*adminv1.ActivateInferenceBudgetPolicyVersionResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceBudgetManage)
	if err != nil {
		return nil, err
	}
	policy, version, err := authority.ActivateInferenceBudgetPolicyVersion(ctx, scope, req.GetInferenceBudgetPolicyVersionId(), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.ActivateInferenceBudgetPolicyVersionResponse{InferenceBudgetPolicy: inferenceBudgetPolicyToProto(policy), InferenceBudgetPolicyVersion: inferenceBudgetVersionToProto(version)}, nil
}

func (s *AdminInferenceService) GetInferenceBudgetUsage(ctx context.Context, req *adminv1.GetInferenceBudgetUsageRequest) (*adminv1.GetInferenceBudgetUsageResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceBudgetRead)
	if err != nil {
		return nil, err
	}
	workload, err := inferenceWorkloadScopeFromProto(req.GetWorkloadScope())
	if err != nil {
		return nil, err
	}
	usage, err := authority.GetInferenceBudgetUsage(ctx, scope, req.GetInferenceBudgetPolicyVersionId(), workload)
	if err != nil {
		return nil, err
	}
	return &adminv1.GetInferenceBudgetUsageResponse{Usage: inferenceBudgetUsageStatusToProto(usage)}, nil
}

func inferenceBudgetPolicyToProto(item domaininference.InferenceBudgetPolicy) *adminv1.InferenceBudgetPolicy {
	return &adminv1.InferenceBudgetPolicy{InferenceBudgetPolicyId: item.ID, Scope: inferenceScopeToProto(item.Scope), Key: item.Key, DisplayName: item.DisplayName, Description: item.Description, ActiveVersionId: item.ActiveVersionID, Etag: digestBytes(item.ETag), Labels: copyCatalogStringMap(item.Labels), CreateTime: timestamppb.New(item.CreateTime), UpdateTime: timestamppb.New(item.UpdateTime)}
}

func inferenceBudgetVersionToProto(item domaininference.InferenceBudgetPolicyVersion) *adminv1.InferenceBudgetPolicyVersion {
	out := &adminv1.InferenceBudgetPolicyVersion{InferenceBudgetPolicyVersionId: item.ID, InferenceBudgetPolicyId: item.PolicyID, Version: item.Version, Scope: inferenceScopeToProto(item.Scope), Operations: operationsToProto(item.Operations), UsageModes: workloadModesToProto(item.UsageModes), Limits: budgetLimitsToProto(item.Limits), StructuralFingerprint: digestBytes(item.StructuralFingerprint), Lifecycle: lifecycleToProto(item.Lifecycle), Readiness: readinessToProto(item.Readiness), Etag: digestBytes(item.ETag), CreateRevision: &commonv1.DomainRevision{ConsistencyDomainId: "system:inference-control-plane", Revision: item.CreateRevision}, CreateTime: timestamppb.New(item.CreateTime), UpdateTime: timestamppb.New(item.UpdateTime)}
	for _, value := range item.ResolvedDependencies {
		out.ResolvedDependencies = append(out.ResolvedDependencies, resolvedDependencyToProto(value))
	}
	for _, value := range item.Diagnostics {
		out.Diagnostics = append(out.Diagnostics, validationDiagnosticToProto(value))
	}
	return out
}

func operationsFromProto(values []commonv1.InferenceOperation) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		if operation := operationFromProto(value); operation != "" {
			out = append(out, operation)
		}
	}
	return out
}

func operationsToProto(values []string) []commonv1.InferenceOperation {
	out := make([]commonv1.InferenceOperation, 0, len(values))
	for _, value := range values {
		out = append(out, operationToProto(value))
	}
	return out
}

func budgetLimitsFromProto(value *commonv1.InferenceBudgetLimits) domaininference.BudgetLimitsContract {
	if value == nil {
		return domaininference.BudgetLimitsContract{}
	}
	return domaininference.BudgetLimitsContract{MaximumRequests: value.GetMaximumRequests(), MaximumAttempts: value.GetMaximumAttempts(), MaximumRetryAttempts: value.GetMaximumRetryAttempts(), MaximumConcurrentProviderCalls: value.GetMaximumConcurrentProviderCalls(), BatchingMode: strings.TrimPrefix(value.GetBatchingMode().String(), "INFERENCE_BATCHING_MODE_"), MaximumBatchItems: value.GetMaximumBatchItems(), MaximumInputTokensPerRequest: value.GetMaximumInputTokensPerRequest(), MaximumOutputTokensPerRequest: value.GetMaximumOutputTokensPerRequest(), MaximumInputTokens: value.GetMaximumInputTokens(), MaximumOutputTokens: value.GetMaximumOutputTokens(), MaximumProviderMillisPerRequest: value.GetMaximumProviderMillisPerRequest(), MaximumProviderMillis: value.GetMaximumProviderMillis(), MaximumEstimatedCostMicros: value.GetMaximumEstimatedCostMicros(), Currency: value.GetCurrency(), PriceDefinitionVersionID: value.GetPriceDefinitionVersionId()}
}

func budgetLimitsToProto(value domaininference.BudgetLimitsContract) *commonv1.InferenceBudgetLimits {
	return &commonv1.InferenceBudgetLimits{MaximumRequests: value.MaximumRequests, MaximumAttempts: value.MaximumAttempts, MaximumRetryAttempts: value.MaximumRetryAttempts, MaximumConcurrentProviderCalls: value.MaximumConcurrentProviderCalls, BatchingMode: commonv1.InferenceBatchingMode(commonv1.InferenceBatchingMode_value["INFERENCE_BATCHING_MODE_"+value.BatchingMode]), MaximumBatchItems: value.MaximumBatchItems, MaximumInputTokensPerRequest: value.MaximumInputTokensPerRequest, MaximumOutputTokensPerRequest: value.MaximumOutputTokensPerRequest, MaximumInputTokens: value.MaximumInputTokens, MaximumOutputTokens: value.MaximumOutputTokens, MaximumProviderMillisPerRequest: value.MaximumProviderMillisPerRequest, MaximumProviderMillis: value.MaximumProviderMillis, MaximumEstimatedCostMicros: value.MaximumEstimatedCostMicros, Currency: value.Currency, PriceDefinitionVersionId: value.PriceDefinitionVersionID}
}

func inferenceBudgetUsageStatusToProto(value domaininference.InferenceBudgetUsageStatus) *adminv1.InferenceBudgetUsageStatus {
	return &adminv1.InferenceBudgetUsageStatus{InferenceBudgetPolicyVersionId: value.BudgetPolicyVersionID, Scope: inferenceWorkloadScopeToProto(value.WorkloadScope), EffectiveLimits: budgetLimitsToProto(value.EffectiveLimits), Usage: &commonv1.InferenceBudgetUsage{Requests: value.Usage.Requests, Attempts: value.Usage.Attempts, RetryAttempts: value.Usage.RetryAttempts, BatchItems: value.Usage.BatchItems, ActiveProviderCalls: value.Usage.ActiveProviderCalls, InputTokens: value.Usage.InputTokens, OutputTokens: value.Usage.OutputTokens, ProviderMillis: value.Usage.ProviderMillis, EstimatedCostMicros: value.Usage.EstimatedCostMicros, AmbiguousAttempts: value.Usage.AmbiguousAttempts, AccountingOverflow: value.Usage.AccountingOverflow}, WindowStartTime: timestampOrNil(value.WindowStartTime), WindowEndTime: timestampOrNil(value.WindowEndTime), ObservedRevision: &commonv1.DomainRevision{ConsistencyDomainId: "system:inference-control-plane", Revision: value.ObservedRevision}}
}
