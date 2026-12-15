package client

import (
	"context"
	"strings"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	structured "github.com/myceldb/mycel/internal/daemon/api/structured"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
	profileplan "github.com/myceldb/mycel/internal/search/profile/plan"
	profileservice "github.com/myceldb/mycel/internal/search/profile/service"
	"google.golang.org/protobuf/types/known/durationpb"
)

func (s *RetrievalService) ExplainSearchProfile(ctx context.Context, req *clientv1.ExplainSearchProfileRequest) (*clientv1.ExplainSearchProfileResponse, error) {
	if err := s.requireSearchProfiles(); err != nil {
		return nil, err
	}
	scope, principal, err := s.authorizeProfile(ctx, req.GetScope(), "search.profile.execute")
	if err != nil {
		return nil, err
	}
	selection, err := s.resolveReadSelection(ctx, principal.PrincipalID, scope, req.GetReadContext(), false)
	if err != nil {
		return nil, err
	}
	root, version, _, err := s.profiles.ResolveActiveVersion(ctx, profileservice.Scope(scope), profilemodel.ProfileID(strings.TrimSpace(req.GetSearchProfileId())), profilemodel.VersionID(strings.TrimSpace(req.GetSearchProfileVersionId())), selection.revision)
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	if _, err := bindProfileParameters(version, req.GetParameters()); err != nil {
		return nil, profileParameterError(err)
	}
	limits, err := effectiveProfileLimits(version.ExecutionLimits, req.GetExecutionLimits())
	if err != nil {
		return nil, profileParameterError(err)
	}
	if err := validateEffectiveProfilePlan(version, limits); err != nil {
		return nil, profileParameterError(err)
	}
	operators := profilePlanOperators(version)
	dependencies := make([]*commonv1.ResolvedDependency, 0, len(version.ResolvedDependencies))
	for _, dependency := range version.ResolvedDependencies {
		dependencies = append(dependencies, profileDependencyToProto(dependency))
	}
	preconditions := []*clientv1.RetrievalExecutionPrecondition{{Code: "SEARCH_PROFILE_ACTIVE", Description: "the immutable search profile version is active and ready", Satisfied: true}, {Code: "READ_ONLY_TRANSACTION_REQUIRED", Description: "profile execution requires a read-only snapshot", Satisfied: !selection.readWrite}, {Code: "EXACT_VECTOR_AUTHORITY", Description: "production profile vector execution uses exact authoritative scoring", Satisfied: true}}
	provider := false
	for _, path := range version.RetrievalPaths {
		if path.Vector != nil && path.Vector.QueryTextParameter != "" {
			provider = true
			break
		}
	}
	return &clientv1.ExplainSearchProfileResponse{Operators: operators, Preconditions: preconditions, RequestedPolicy: retrievalPolicyToProto(version.Policy), PlannedFallback: commonv1.RetrievalFallback_RETRIEVAL_FALLBACK_NONE, ProviderInvocationRequiredAtExecution: provider, ExecutableInSelectedTransaction: !selection.readWrite, ResolvedSearchProfileId: string(root.ID), ResolvedSearchProfileVersionId: string(version.ID), ResolvedSearchProfileStructuralFingerprint: opaqueDigest(version.StructuralFingerprint), ResolvedProfileDependencies: dependencies, EffectiveExecutionLimits: profileLimitsToClientProto(limits)}, nil
}

func profilePlanOperators(version profilemodel.Version) []*clientv1.RetrievalPlanOperator {
	neutral := profileplan.Build(version)
	out := make([]*clientv1.RetrievalPlanOperator, 0, len(neutral))
	for _, operator := range neutral {
		out = append(out, &clientv1.RetrievalPlanOperator{OperatorId: operator.ID, Kind: profilePlanOperatorKind(operator.Kind), InputOperatorIds: append([]string(nil), operator.InputIDs...), EstimatedItems: operator.EstimatedItems, Properties: operator.Properties})
	}
	return out
}

func profilePlanOperatorKind(kind profileplan.Kind) clientv1.RetrievalPlanOperatorKind {
	switch kind {
	case profileplan.KindResolveQueryEmbedding:
		return clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_RESOLVE_QUERY_EMBEDDING
	case profileplan.KindLexicalScore:
		return clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_LEXICAL_SCORE
	case profileplan.KindVectorExactSearch:
		return clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_VECTOR_EXACT_SEARCH
	case profileplan.KindGraphConstraint:
		return clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_GRAPH_CONSTRAINT
	case profileplan.KindGraphDiscovery:
		return clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_GRAPH_DISCOVERY
	case profileplan.KindGraphExpansion:
		return clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_GRAPH_EXPANSION
	case profileplan.KindResultProjection:
		return clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_RESULT_PROJECTION
	case profileplan.KindPathDeduplication:
		return clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_PATH_DEDUPLICATION
	case profileplan.KindWeightedRRF:
		return clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_WEIGHTED_RECIPROCAL_RANK_FUSION
	case profileplan.KindTopK:
		return clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_TOP_K
	default:
		return clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_UNSPECIFIED
	}
}

func profileDependencyToProto(value catalogmodel.ResolvedDependency) *commonv1.ResolvedDependency {
	return &commonv1.ResolvedDependency{Identity: &commonv1.ResourceIdentity{ResourceType: value.Identity.ResourceType, ResourceId: value.Identity.ResourceID, VersionId: value.Identity.VersionID, Scope: &commonv1.ResourceScope{SpaceId: value.Identity.SpaceID, DomainId: value.Identity.DomainID}}, StructuralFingerprint: opaqueDigest(value.StructuralFingerprint), DependencyKind: value.DependencyKind}
}
func profileLimitsToClientProto(value profilemodel.ExecutionLimits) *commonv1.RetrievalExecutionLimits {
	return &commonv1.RetrievalExecutionLimits{MaximumRetrievalPaths: profileUint64(value.MaximumRetrievalPaths), MaximumTermExpansions: profileUint64(value.MaximumTermExpansions), MaximumPostingsOrIndexEntries: profileUint64(value.MaximumPostingsOrIndexEntries), MaximumCandidatesExamined: profileUint64(value.MaximumCandidatesExamined), MaximumVectorsScored: profileUint64(value.MaximumVectorsScored), MaximumGraphStartNodes: profileUint64(value.MaximumGraphStartNodes), MaximumNodesLoaded: profileUint64(value.MaximumNodesLoaded), MaximumEdgesLoaded: profileUint64(value.MaximumEdgesLoaded), MaximumAdjacencyCalls: profileUint64(value.MaximumAdjacencyCalls), MaximumIntermediateRows: profileUint64(value.MaximumIntermediateRows), MaximumOutputRows: profileUint64(value.MaximumOutputRows), MaximumRetainedMemoryBytes: profileUint64(value.MaximumRetainedMemoryBytes), MaximumParallelWorkers: profileUint32(value.MaximumParallelWorkers), MaximumTraversalDepth: profileUint32(value.MaximumTraversalDepth), MaximumExecutionTime: durationpb.New(value.MaximumExecutionTime)}
}
func profileUint64(value uint64) *uint64 {
	if value == 0 {
		return nil
	}
	return &value
}
func profileUint32(value uint32) *uint32 {
	if value == 0 {
		return nil
	}
	return &value
}
