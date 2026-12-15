package service

import (
	"context"
	"fmt"
	"strings"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
)

type InferenceDependencySource interface {
	GetInferenceProfileVersion(context.Context, domaininference.ResourceScope, string) (domaininference.InferenceProfileVersion, error)
	GetInferenceBudgetPolicyVersion(context.Context, domaininference.ResourceScope, string) (domaininference.InferenceBudgetPolicyVersion, error)
}

type InferenceDependencyResolver struct{ source InferenceDependencySource }

func NewInferenceDependencyResolver(source InferenceDependencySource) *InferenceDependencyResolver {
	if source == nil {
		return nil
	}
	return &InferenceDependencyResolver{source: source}
}

func (r *InferenceDependencyResolver) ResolveProfileDependencies(ctx context.Context, scope Scope, version profilemodel.Version) ([]catalogmodel.ResolvedDependency, error) {
	if r == nil || r.source == nil {
		return nil, fmt.Errorf("%w: inference dependency source is unavailable", ErrVersionIncompatible)
	}
	inferenceScope := domaininference.ResourceScope{SpaceID: scope.SpaceID, DomainID: scope.DomainID}
	out := []catalogmodel.ResolvedDependency{}
	seenProfiles := map[string]struct{}{}
	for _, path := range version.RetrievalPaths {
		if path.Vector == nil || path.Vector.QueryTextParameter == "" {
			continue
		}
		profileID := strings.TrimSpace(path.Vector.InferenceProfileVersionID)
		if _, ok := seenProfiles[profileID]; ok {
			continue
		}
		profile, err := r.source.GetInferenceProfileVersion(ctx, inferenceScope, profileID)
		if err != nil {
			return nil, err
		}
		if profile.Lifecycle != catalogmodel.LifecycleActive || profile.Readiness != catalogmodel.ReadinessReady || profile.Operation != string(domaininference.OperationEmbeddings) || !containsWorkload(profile.UsageModes, domaininference.WorkloadRetrieval) || profile.EmbeddingTypeID != path.Vector.EmbeddingTypeID || profile.EmbeddingTypeFingerprint != path.Vector.EmbeddingTypeFingerprint || version.InferenceBudgetPolicyVersionID != "" && profile.BudgetPolicyVersionID != version.InferenceBudgetPolicyVersionID {
			return nil, fmt.Errorf("%w: inference profile %q is not active, ready, and type-compatible", ErrVersionIncompatible, profileID)
		}
		out = append(out, catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "inference_profile", ResourceID: profile.ProfileID, VersionID: profile.ID, SpaceID: profile.Scope.SpaceID, DomainID: profile.Scope.DomainID}, StructuralFingerprint: profile.StructuralFingerprint, DependencyKind: "SEARCH_PROFILE_QUERY_INFERENCE"})
		seenProfiles[profileID] = struct{}{}
	}
	if budgetID := strings.TrimSpace(version.InferenceBudgetPolicyVersionID); budgetID != "" {
		budget, err := r.source.GetInferenceBudgetPolicyVersion(ctx, inferenceScope, budgetID)
		if err != nil {
			return nil, err
		}
		if budget.Lifecycle != catalogmodel.LifecycleActive || budget.Readiness != catalogmodel.ReadinessReady || !containsString(budget.Operations, string(domaininference.OperationEmbeddings)) || !containsWorkload(budget.UsageModes, domaininference.WorkloadRetrieval) {
			return nil, fmt.Errorf("%w: inference budget policy %q is not active and ready", ErrVersionIncompatible, budgetID)
		}
		out = append(out, catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "inference_budget_policy", ResourceID: budget.PolicyID, VersionID: budget.ID, SpaceID: budget.Scope.SpaceID, DomainID: budget.Scope.DomainID}, StructuralFingerprint: budget.StructuralFingerprint, DependencyKind: "SEARCH_PROFILE_INFERENCE_BUDGET"})
	}
	return out, nil
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func containsWorkload(values []domaininference.WorkloadMode, want domaininference.WorkloadMode) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
