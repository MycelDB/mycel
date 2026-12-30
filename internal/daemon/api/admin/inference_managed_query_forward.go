package admin

import (
	"context"
	"encoding/json"
	"strings"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	"github.com/myceldb/mycel/internal/clustering/backend"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type managedQueryProfileRead struct {
	Scope domaininference.ResourceScope `json:"scope"`
	ID    string                        `json:"id"`
}

type managedQueryResolveResponse struct {
	Allowed  bool                           `json:"allowed"`
	Decision domaininference.PolicyDecision `json:"decision"`
}

type managedQueryInvokeRequest struct {
	Resolve                          inferenceruntime.ResolveRequest                     `json:"resolve"`
	Messages                         []domaininference.Message                           `json:"messages,omitempty"`
	ImageInputs                      []domaininference.ImageInput                        `json:"image_inputs,omitempty"`
	Prompt                           string                                              `json:"prompt,omitempty"`
	Input                            string                                              `json:"input,omitempty"`
	RequestID                        string                                              `json:"request_id,omitempty"`
	AutomationID                     string                                              `json:"automation_id,omitempty"`
	AutomationRunID                  string                                              `json:"automation_run_id,omitempty"`
	SemanticRuleID                   string                                              `json:"semantic_rule_id,omitempty"`
	EmbeddingBindingKey              string                                              `json:"embedding_binding_key,omitempty"`
	SemanticIndexID                  string                                              `json:"semantic_index_id,omitempty"`
	BudgetScopeID                    domaininference.BudgetScopeID                       `json:"budget_scope_id,omitempty"`
	BudgetAttemptID                  domaininference.BudgetAttemptID                     `json:"budget_attempt_id,omitempty"`
	BudgetRetry                      bool                                                `json:"budget_retry,omitempty"`
	BudgetRetryIndex                 int64                                               `json:"budget_retry_index,omitempty"`
	BatchItems                       int64                                               `json:"batch_items,omitempty"`
	ManagedProfileVersionID          string                                              `json:"managed_profile_version_id,omitempty"`
	ManagedAttemptID                 string                                              `json:"managed_attempt_id,omitempty"`
	ManagedRoutePriority             uint32                                              `json:"managed_route_priority,omitempty"`
	ManagedUsageMode                 domaininference.WorkloadMode                        `json:"managed_usage_mode,omitempty"`
	ManagedDataClasses               []string                                            `json:"managed_data_classes,omitempty"`
	Metadata                         map[string]any                                      `json:"metadata,omitempty"`
	ReuseUnchangedPolicyDecision     bool                                                `json:"reuse_unchanged_policy_decision,omitempty"`
	DeferManagedEmbeddingCompletion  bool                                                `json:"defer_managed_embedding_completion,omitempty"`
	ManagedEmbeddingCompletionReason string                                              `json:"managed_embedding_completion_reason,omitempty"`
	Completion                       *inferenceruntime.ManagedEmbeddingCompletionRequest `json:"completion,omitempty"`
	DeferredInvoke                   *managedQueryInvokeRequest                          `json:"deferred_invoke,omitempty"`
}

type managedQueryInvokeCompletionResponse struct {
	Attempt domaininference.InferenceAttempt `json:"attempt"`
	Usage   domaininference.UsageEvent       `json:"usage"`
}

func managedQueryInvokePayload(req inferenceruntime.InvokeRequest) managedQueryInvokeRequest {
	payload := managedQueryInvokeRequest{
		Resolve: req.Resolve, Messages: req.Messages, ImageInputs: req.ImageInputs, Prompt: req.Prompt, Input: req.Input,
		RequestID: req.RequestID, AutomationID: req.AutomationID, AutomationRunID: req.AutomationRunID,
		SemanticRuleID: req.SemanticRuleID, EmbeddingBindingKey: req.EmbeddingBindingKey, SemanticIndexID: req.SemanticIndexID,
		BudgetScopeID: req.BudgetScopeID, BudgetAttemptID: req.BudgetAttemptID, BudgetRetry: req.BudgetRetry,
		BudgetRetryIndex: req.BudgetRetryIndex, BatchItems: req.BatchItems, ManagedProfileVersionID: req.ManagedProfileVersionID,
		ManagedAttemptID: req.ManagedAttemptID, ManagedRoutePriority: req.ManagedRoutePriority, ManagedUsageMode: req.ManagedUsageMode,
		ManagedDataClasses: req.ManagedDataClasses, Metadata: req.Metadata, ReuseUnchangedPolicyDecision: req.ReuseUnchangedPolicyDecision,
		DeferManagedEmbeddingCompletion: req.DeferManagedEmbeddingCompletion, ManagedEmbeddingCompletionReason: req.ManagedEmbeddingCompletionFailureReason,
	}
	if req.DeferManagedEmbeddingCompletion {
		// Keep the top-level request invalid to older leaders: they ignore the
		// envelope field and reject the empty actor before invoking the provider.
		return managedQueryInvokeRequest{DeferredInvoke: &payload}
	}
	return payload
}

func (p managedQueryInvokeRequest) invokeRequest() inferenceruntime.InvokeRequest {
	return inferenceruntime.InvokeRequest{
		Resolve: p.Resolve, Messages: p.Messages, ImageInputs: p.ImageInputs, Prompt: p.Prompt, Input: p.Input,
		RequestID: p.RequestID, AutomationID: p.AutomationID, AutomationRunID: p.AutomationRunID,
		SemanticRuleID: p.SemanticRuleID, EmbeddingBindingKey: p.EmbeddingBindingKey, SemanticIndexID: p.SemanticIndexID,
		BudgetScopeID: p.BudgetScopeID, BudgetAttemptID: p.BudgetAttemptID, BudgetRetry: p.BudgetRetry,
		BudgetRetryIndex: p.BudgetRetryIndex, BatchItems: p.BatchItems, ManagedProfileVersionID: p.ManagedProfileVersionID,
		ManagedAttemptID: p.ManagedAttemptID, ManagedRoutePriority: p.ManagedRoutePriority, ManagedUsageMode: p.ManagedUsageMode,
		ManagedDataClasses: p.ManagedDataClasses, Metadata: p.Metadata, ReuseUnchangedPolicyDecision: p.ReuseUnchangedPolicyDecision,
		DeferManagedEmbeddingCompletion: p.DeferManagedEmbeddingCompletion, ManagedEmbeddingCompletionFailureReason: p.ManagedEmbeddingCompletionReason,
	}
}

type managedQueryAttemptRead struct {
	Scope domaininference.ResourceScope `json:"scope"`
	ID    string                        `json:"id"`
}

func (s *AdminInferenceService) forwardManagedQuery(ctx context.Context, caller daemonauth.Principal, operation backend.EmbeddingCatalogOperation, payload []byte) ([]byte, error) {
	r := s.embeddingCatalogRaft
	if r == nil {
		return nil, errEmbeddingCatalogRoute
	}
	ctx, cancel := context.WithTimeout(ctx, embeddingCatalogTimeout)
	defer cancel()
	route, err := r.route()
	if err != nil {
		return nil, err
	}
	if route.local == route.state.Leader {
		return nil, status.Error(codes.FailedPrecondition, "managed query forwarding reached the System leader")
	}
	reply := new(wrapperspb.BytesValue)
	if err := r.forwardPayload(ctx, route, caller, operation, payload, reply); err != nil {
		return nil, err
	}
	return reply.Value, nil
}

func managedQueryCaller(ctx context.Context) (daemonauth.Principal, error) {
	caller, ok := daemonauth.PrincipalFromContext(ctx)
	if !ok || strings.TrimSpace(caller.PrincipalID) == "" || strings.TrimSpace(caller.AuthSessionID) == "" {
		return daemonauth.Principal{}, status.Error(codes.Unauthenticated, "managed query forwarding requires an authenticated principal")
	}
	return caller, nil
}

func (s *AdminInferenceService) ForwardManagedQueryEmbeddingTypeRead(ctx context.Context, id catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error) {
	caller, err := managedQueryCaller(ctx)
	if err != nil {
		return catalogmodel.EmbeddingType{}, err
	}
	payload, err := proto.Marshal(&adminv1.GetEmbeddingTypeRequest{EmbeddingTypeId: string(id)})
	if err != nil {
		return catalogmodel.EmbeddingType{}, status.Error(codes.Internal, "encode managed query embedding type read")
	}
	response := new(adminv1.GetEmbeddingTypeResponse)
	r := s.embeddingCatalogRaft
	if r == nil {
		return catalogmodel.EmbeddingType{}, errEmbeddingCatalogRoute
	}
	route, err := r.route()
	if err != nil || route.local == route.state.Leader {
		return catalogmodel.EmbeddingType{}, errEmbeddingCatalogRoute
	}
	if err := r.forwardPayload(ctx, route, caller, backend.EmbeddingCatalogInternalGet, payload, response); err != nil {
		return catalogmodel.EmbeddingType{}, err
	}
	if err := s.finishEmbeddingCatalogInternalRead(ctx, caller, route, nil); err != nil {
		return catalogmodel.EmbeddingType{}, err
	}
	return embeddingTypeFromProto(response.GetEmbeddingType())
}

func (s *AdminInferenceService) ForwardManagedQueryProfile(ctx context.Context, scope domaininference.ResourceScope, id string) (domaininference.InferenceProfileVersion, error) {
	caller, err := managedQueryCaller(ctx)
	if err != nil {
		return domaininference.InferenceProfileVersion{}, err
	}
	payload, err := json.Marshal(managedQueryProfileRead{Scope: scope, ID: strings.TrimSpace(id)})
	if err != nil {
		return domaininference.InferenceProfileVersion{}, status.Error(codes.Internal, "encode managed query profile read")
	}
	encoded, err := s.forwardManagedQuery(ctx, caller, backend.EmbeddingCatalogInternalManagedQueryProfile, payload)
	if err != nil {
		return domaininference.InferenceProfileVersion{}, err
	}
	var profile domaininference.InferenceProfileVersion
	if err := json.Unmarshal(encoded, &profile); err != nil {
		return domaininference.InferenceProfileVersion{}, status.Error(codes.Unavailable, "invalid managed query profile response")
	}
	return profile, nil
}

func (s *AdminInferenceService) ForwardManagedQueryResolve(ctx context.Context, req inferenceruntime.ResolveRequest) (inferenceruntime.ResolveResult, error) {
	caller, err := managedQueryCaller(ctx)
	if err != nil {
		return inferenceruntime.ResolveResult{}, err
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return inferenceruntime.ResolveResult{}, status.Error(codes.Internal, "encode managed query resolve")
	}
	encoded, err := s.forwardManagedQuery(ctx, caller, backend.EmbeddingCatalogInternalManagedQueryResolve, payload)
	if err != nil {
		return inferenceruntime.ResolveResult{}, err
	}
	var response managedQueryResolveResponse
	if err := json.Unmarshal(encoded, &response); err != nil {
		return inferenceruntime.ResolveResult{}, status.Error(codes.Unavailable, "invalid managed query resolve response")
	}
	return inferenceruntime.ResolveResult{Allowed: response.Allowed, Decision: response.Decision}, nil
}

func (s *AdminInferenceService) ForwardManagedQueryInvoke(ctx context.Context, req inferenceruntime.InvokeRequest) (inferenceruntime.InvokeResponse, error) {
	caller, err := managedQueryCaller(ctx)
	if err != nil {
		return inferenceruntime.InvokeResponse{}, err
	}
	payload, err := json.Marshal(managedQueryInvokePayload(req))
	if err != nil {
		return inferenceruntime.InvokeResponse{}, status.Error(codes.Internal, "encode managed query invoke")
	}
	encoded, err := s.forwardManagedQuery(ctx, caller, backend.EmbeddingCatalogInternalManagedQueryInvoke, payload)
	if err != nil {
		return inferenceruntime.InvokeResponse{}, err
	}
	var response inferenceruntime.InvokeResponse
	if err := json.Unmarshal(encoded, &response); err != nil {
		return inferenceruntime.InvokeResponse{}, status.Error(codes.Unavailable, "invalid managed query invoke response")
	}
	return response, nil
}

func (s *AdminInferenceService) ForwardManagedQueryEmbeddingCompletion(ctx context.Context, request inferenceruntime.ManagedEmbeddingCompletionRequest) (domaininference.InferenceAttempt, domaininference.UsageEvent, error) {
	caller, err := managedQueryCaller(ctx)
	if err != nil {
		return domaininference.InferenceAttempt{}, domaininference.UsageEvent{}, err
	}
	payload, err := json.Marshal(managedQueryInvokeRequest{Completion: &request})
	if err != nil {
		return domaininference.InferenceAttempt{}, domaininference.UsageEvent{}, status.Error(codes.Internal, "encode managed embedding completion")
	}
	encoded, err := s.forwardManagedQuery(ctx, caller, backend.EmbeddingCatalogInternalManagedQueryInvoke, payload)
	if err != nil {
		return domaininference.InferenceAttempt{}, domaininference.UsageEvent{}, err
	}
	var response managedQueryInvokeCompletionResponse
	if err := json.Unmarshal(encoded, &response); err != nil {
		return domaininference.InferenceAttempt{}, domaininference.UsageEvent{}, status.Error(codes.Unavailable, "invalid managed embedding completion response")
	}
	return response.Attempt, response.Usage, nil
}

func (s *AdminInferenceService) ForwardManagedQueryAttempt(ctx context.Context, scope domaininference.ResourceScope, id string) (domaininference.InferenceAttempt, error) {
	caller, err := managedQueryCaller(ctx)
	if err != nil {
		return domaininference.InferenceAttempt{}, err
	}
	payload, err := json.Marshal(managedQueryAttemptRead{Scope: scope, ID: strings.TrimSpace(id)})
	if err != nil {
		return domaininference.InferenceAttempt{}, status.Error(codes.Internal, "encode managed query attempt read")
	}
	encoded, err := s.forwardManagedQuery(ctx, caller, backend.EmbeddingCatalogInternalManagedQueryAttempt, payload)
	if err != nil {
		return domaininference.InferenceAttempt{}, err
	}
	var attempt domaininference.InferenceAttempt
	if err := json.Unmarshal(encoded, &attempt); err != nil {
		return domaininference.InferenceAttempt{}, status.Error(codes.Unavailable, "invalid managed query attempt response")
	}
	return attempt, nil
}
