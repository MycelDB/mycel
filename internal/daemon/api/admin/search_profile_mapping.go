package admin

import (
	"strings"
	"time"

	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func searchProfileVersionFromCreate(req *adminv1.CreateSearchProfileVersionRequest) (profilemodel.Version, error) {
	parameters := make([]profilemodel.ParameterDefinition, 0, len(req.GetParameters()))
	for _, value := range req.GetParameters() {
		mapped, err := profileParameterFromProto(value)
		if err != nil {
			return profilemodel.Version{}, err
		}
		parameters = append(parameters, mapped)
	}
	paths := make([]profilemodel.RetrievalPath, 0, len(req.GetRetrievalPaths()))
	for _, value := range req.GetRetrievalPaths() {
		mapped, err := profilePathFromProto(value)
		if err != nil {
			return profilemodel.Version{}, err
		}
		paths = append(paths, mapped)
	}
	traversals := make([]profilemodel.GraphTraversal, 0, len(req.GetGraphTraversals()))
	for _, value := range req.GetGraphTraversals() {
		mapped, err := profileTraversalFromProto(value)
		if err != nil {
			return profilemodel.Version{}, err
		}
		traversals = append(traversals, mapped)
	}
	projection, err := profileProjectionFromProto(req.GetProjection())
	if err != nil {
		return profilemodel.Version{}, err
	}
	fusion, err := profileFusionFromProto(req.GetFusion())
	if err != nil {
		return profilemodel.Version{}, err
	}
	policy, err := profilePolicyFromProto(req.GetPolicy())
	if err != nil {
		return profilemodel.Version{}, err
	}
	limits, err := profileLimitsFromProto(req.GetExecutionLimits())
	if err != nil {
		return profilemodel.Version{}, err
	}
	return profilemodel.Version{Parameters: parameters, RetrievalPaths: paths, GraphTraversals: traversals, Projection: projection, Fusion: fusion, Policy: policy, ExecutionLimits: limits, InferenceBudgetPolicyVersionID: strings.TrimSpace(req.GetInferenceBudgetPolicyVersionId())}, nil
}

func profileParameterFromProto(value *commonv1.TypedParameterDefinition) (profilemodel.ParameterDefinition, error) {
	if value == nil {
		return profilemodel.ParameterDefinition{}, status.Error(codes.InvalidArgument, "parameter definition is required")
	}
	out := profilemodel.ParameterDefinition{Name: strings.TrimSpace(value.GetName()), DisplayName: value.GetDisplayName(), Description: value.GetDescription(), ValueType: profileParameterTypeFromProto(value.GetValueType()), Required: value.GetRequired(), Sensitive: value.GetSensitive(), MinimumNumber: value.GetMinimumNumber(), MaximumNumber: value.GetMaximumNumber(), MaximumLength: value.GetMaximumLength(), EmbeddingTypeID: strings.TrimSpace(value.GetEmbeddingTypeId()), EmbeddingTypeFingerprint: profileDigestFromProto(value.GetEmbeddingTypeFingerprint())}
	if out.ValueType == "" {
		return profilemodel.ParameterDefinition{}, status.Error(codes.InvalidArgument, "parameter value_type is required")
	}
	if value.GetDefaultValue() != nil {
		mapped, err := parameterValueFromProto(value.GetDefaultValue())
		if err != nil {
			return profilemodel.ParameterDefinition{}, err
		}
		out.DefaultValue = &mapped
	}
	for _, allowed := range value.GetAllowedValues() {
		mapped, err := parameterValueFromProto(allowed)
		if err != nil {
			return profilemodel.ParameterDefinition{}, err
		}
		out.AllowedValues = append(out.AllowedValues, mapped)
	}
	return out, nil
}
func profileParameterTypeFromProto(value commonv1.ParameterValueType) string {
	switch value {
	case commonv1.ParameterValueType_PARAMETER_VALUE_TYPE_STRING:
		return "STRING"
	case commonv1.ParameterValueType_PARAMETER_VALUE_TYPE_INTEGER:
		return "INTEGER"
	case commonv1.ParameterValueType_PARAMETER_VALUE_TYPE_NUMBER:
		return "NUMBER"
	case commonv1.ParameterValueType_PARAMETER_VALUE_TYPE_BOOLEAN:
		return "BOOLEAN"
	case commonv1.ParameterValueType_PARAMETER_VALUE_TYPE_STRING_LIST:
		return "STRING_LIST"
	case commonv1.ParameterValueType_PARAMETER_VALUE_TYPE_TYPED_VECTOR:
		return "TYPED_VECTOR"
	default:
		return ""
	}
}
func profileParameterTypeToProto(value string) commonv1.ParameterValueType {
	switch value {
	case "STRING":
		return commonv1.ParameterValueType_PARAMETER_VALUE_TYPE_STRING
	case "INTEGER":
		return commonv1.ParameterValueType_PARAMETER_VALUE_TYPE_INTEGER
	case "NUMBER":
		return commonv1.ParameterValueType_PARAMETER_VALUE_TYPE_NUMBER
	case "BOOLEAN":
		return commonv1.ParameterValueType_PARAMETER_VALUE_TYPE_BOOLEAN
	case "STRING_LIST":
		return commonv1.ParameterValueType_PARAMETER_VALUE_TYPE_STRING_LIST
	case "TYPED_VECTOR":
		return commonv1.ParameterValueType_PARAMETER_VALUE_TYPE_TYPED_VECTOR
	default:
		return commonv1.ParameterValueType_PARAMETER_VALUE_TYPE_UNSPECIFIED
	}
}

func profilePathFromProto(value *adminv1.SearchProfileRetrievalPath) (profilemodel.RetrievalPath, error) {
	if value == nil {
		return profilemodel.RetrievalPath{}, status.Error(codes.InvalidArgument, "retrieval path is required")
	}
	out := profilemodel.RetrievalPath{ID: strings.TrimSpace(value.GetPathId()), DisplayName: value.GetDisplayName(), InputPathIDs: append([]string(nil), value.GetInputPathIds()...)}
	switch value.GetStage() {
	case adminv1.SearchProfilePathStage_SEARCH_PROFILE_PATH_STAGE_DISCOVERY:
		out.Stage = profilemodel.PathStageDiscovery
	case adminv1.SearchProfilePathStage_SEARCH_PROFILE_PATH_STAGE_REFINEMENT:
		out.Stage = profilemodel.PathStageRefinement
	default:
		return out, status.Error(codes.InvalidArgument, "retrieval path stage is required")
	}
	switch value.GetFailurePolicy() {
	case adminv1.SearchProfilePathFailurePolicy_SEARCH_PROFILE_PATH_FAILURE_POLICY_REQUIRED:
		out.FailurePolicy = profilemodel.PathFailureRequired
	case adminv1.SearchProfilePathFailurePolicy_SEARCH_PROFILE_PATH_FAILURE_POLICY_ALLOW_DEGRADATION:
		out.FailurePolicy = profilemodel.PathFailureAllowDegradation
	default:
		return out, status.Error(codes.InvalidArgument, "retrieval path failure_policy is required")
	}
	if lexical := value.GetLexical(); lexical != nil {
		ranking, err := profileLexicalRankingFromProto(lexical.GetRanking())
		if err != nil {
			return out, err
		}
		out.Lexical = &profilemodel.LexicalPath{IndexID: indexmodel.IndexID(strings.TrimSpace(lexical.GetIndexId())), IndexVersionID: indexmodel.IndexVersionID(strings.TrimSpace(lexical.GetIndexVersionId())), QueryParameter: strings.TrimSpace(lexical.GetQueryTextParameter()), ProjectionIDs: append([]string(nil), lexical.GetProjectionIds()...), Ranking: ranking, CandidateLimit: lexical.GetCandidateLimit(), MinimumScore: copyFloat64(lexical.MinimumScore)}
	} else if vector := value.GetVector(); vector != nil {
		out.Vector = &profilemodel.VectorPath{IndexID: indexmodel.IndexID(strings.TrimSpace(vector.GetIndexId())), IndexVersionID: indexmodel.IndexVersionID(strings.TrimSpace(vector.GetIndexVersionId())), QueryTextParameter: strings.TrimSpace(vector.GetQueryTextParameter()), QueryVectorParameter: strings.TrimSpace(vector.GetQueryVectorParameter()), EmbeddingDefinitionVersionID: strings.TrimSpace(vector.GetEmbeddingDefinitionVersionId()), InferenceProfileVersionID: strings.TrimSpace(vector.GetInferenceProfileVersionId()), EmbeddingTypeID: strings.TrimSpace(vector.GetEmbeddingTypeId()), EmbeddingTypeFingerprint: profileDigestFromProto(vector.GetEmbeddingTypeFingerprint()), CandidateLimit: vector.GetCandidateLimit(), MinimumScore: copyFloat64(vector.MinimumScore)}
	} else {
		return out, status.Error(codes.InvalidArgument, "retrieval path kind is required")
	}
	return out, nil
}
func profileLexicalRankingFromProto(value *commonv1.LexicalRankingConfiguration) (indexmodel.LexicalRankingConfiguration, error) {
	configuration, err := lexicalConfigurationFromProto(&adminv1.LexicalIndexConfiguration{DefaultRanking: value})
	if err != nil {
		return indexmodel.LexicalRankingConfiguration{}, err
	}
	return configuration.DefaultRanking, nil
}
func copyFloat64(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

func profileTraversalFromProto(value *adminv1.SearchProfileGraphTraversal) (profilemodel.GraphTraversal, error) {
	if value == nil {
		return profilemodel.GraphTraversal{}, status.Error(codes.InvalidArgument, "graph traversal is required")
	}
	out := profilemodel.GraphTraversal{ID: strings.TrimSpace(value.GetTraversalId()), InputPathIDs: append([]string(nil), value.GetInputPathIds()...), EdgeTypeID: strings.TrimSpace(value.GetEdgeTypeId()), MinimumDepth: value.GetMinimumDepth(), MaximumDepth: value.GetMaximumDepth(), TargetNodeTypeID: strings.TrimSpace(value.GetTargetNodeTypeId()), MaximumExpandedEntities: value.GetMaximumExpandedEntities()}
	switch value.GetRole() {
	case adminv1.SearchProfileGraphRole_SEARCH_PROFILE_GRAPH_ROLE_CONSTRAINT:
		out.Role = profilemodel.GraphRoleConstraint
	case adminv1.SearchProfileGraphRole_SEARCH_PROFILE_GRAPH_ROLE_DISCOVERY:
		out.Role = profilemodel.GraphRoleDiscovery
	case adminv1.SearchProfileGraphRole_SEARCH_PROFILE_GRAPH_ROLE_EXPANSION:
		out.Role = profilemodel.GraphRoleExpansion
	case adminv1.SearchProfileGraphRole_SEARCH_PROFILE_GRAPH_ROLE_REFINEMENT:
		out.Role = profilemodel.GraphRoleRefinement
	default:
		return out, status.Error(codes.InvalidArgument, "graph traversal role is required")
	}
	switch value.GetDirection() {
	case adminv1.SearchProfileGraphDirection_SEARCH_PROFILE_GRAPH_DIRECTION_OUTGOING:
		out.Direction = profilemodel.GraphDirectionOutgoing
	case adminv1.SearchProfileGraphDirection_SEARCH_PROFILE_GRAPH_DIRECTION_INCOMING:
		out.Direction = profilemodel.GraphDirectionIncoming
	case adminv1.SearchProfileGraphDirection_SEARCH_PROFILE_GRAPH_DIRECTION_UNDIRECTED:
		out.Direction = profilemodel.GraphDirectionUndirected
	default:
		return out, status.Error(codes.InvalidArgument, "graph traversal direction is required")
	}
	return out, nil
}
func profileProjectionFromProto(value *adminv1.SearchProfileProjection) (profilemodel.Projection, error) {
	if value == nil {
		return profilemodel.Projection{}, status.Error(codes.InvalidArgument, "projection is required")
	}
	out := profilemodel.Projection{TraversalID: strings.TrimSpace(value.GetTraversalId()), Deduplicate: value.GetDeduplicate()}
	switch value.GetTarget() {
	case adminv1.SearchProfileProjectionTarget_SEARCH_PROFILE_PROJECTION_TARGET_MATCHED_ENTITY:
		out.Target = profilemodel.ProjectionMatchedEntity
	case adminv1.SearchProfileProjectionTarget_SEARCH_PROFILE_PROJECTION_TARGET_TRAVERSAL_TARGET:
		out.Target = profilemodel.ProjectionTraversalTarget
	default:
		return out, status.Error(codes.InvalidArgument, "projection target is required")
	}
	return out, nil
}
func profileFusionFromProto(value *adminv1.SearchProfileFusion) (profilemodel.Fusion, error) {
	if value == nil {
		return profilemodel.Fusion{}, status.Error(codes.InvalidArgument, "fusion is required")
	}
	if value.GetAlgorithm() != adminv1.SearchProfileFusionAlgorithm_SEARCH_PROFILE_FUSION_ALGORITHM_WEIGHTED_RECIPROCAL_RANK {
		return profilemodel.Fusion{}, status.Error(codes.InvalidArgument, "fusion algorithm is required")
	}
	out := profilemodel.Fusion{Algorithm: profilemodel.FusionWeightedReciprocalRank, ReciprocalRankConstant: value.GetReciprocalRankConstant(), ResultLimit: value.GetResultLimit()}
	for _, input := range value.GetInputs() {
		if input == nil {
			return out, status.Error(codes.InvalidArgument, "fusion input is required")
		}
		out.Inputs = append(out.Inputs, profilemodel.FusionInput{PathID: strings.TrimSpace(input.GetPathId()), Weight: input.GetWeight()})
	}
	return out, nil
}

func profilePolicyFromProto(value *commonv1.RetrievalPolicy) (retrievalmodel.RetrievalPolicy, error) {
	if value == nil {
		return retrievalmodel.RetrievalPolicy{}, status.Error(codes.InvalidArgument, "retrieval policy is required")
	}
	out := retrievalmodel.RetrievalPolicy{}
	switch value.GetFreshness() {
	case commonv1.FreshnessPolicy_FRESHNESS_POLICY_CURRENT_ONLY:
		out.Freshness = retrievalmodel.FreshnessCurrentOnly
	case commonv1.FreshnessPolicy_FRESHNESS_POLICY_ALLOW_STALE:
		out.Freshness = retrievalmodel.FreshnessAllowStale
	default:
		return out, status.Error(codes.InvalidArgument, "freshness policy is required")
	}
	switch value.GetCoverage() {
	case commonv1.IndexCoveragePolicy_INDEX_COVERAGE_POLICY_INDEX_ONLY:
		out.Coverage = retrievalmodel.CoverageIndexOnly
	case commonv1.IndexCoveragePolicy_INDEX_COVERAGE_POLICY_SNAPSHOT_COMPLETE:
		out.Coverage = retrievalmodel.CoverageSnapshotComplete
	case commonv1.IndexCoveragePolicy_INDEX_COVERAGE_POLICY_WAIT_FOR_INDEX:
		out.Coverage = retrievalmodel.CoverageWaitForIndex
	default:
		return out, status.Error(codes.InvalidArgument, "coverage policy is required")
	}
	switch value.GetAccuracy() {
	case commonv1.AccuracyPolicy_ACCURACY_POLICY_EXACT:
		out.Accuracy = retrievalmodel.AccuracyExact
	case commonv1.AccuracyPolicy_ACCURACY_POLICY_AUTO:
		out.Accuracy = retrievalmodel.AccuracyAuto
	case commonv1.AccuracyPolicy_ACCURACY_POLICY_APPROXIMATE:
		out.Accuracy = retrievalmodel.AccuracyApproximate
	default:
		return out, status.Error(codes.InvalidArgument, "accuracy policy is required")
	}
	switch value.GetPartialResults() {
	case commonv1.PartialResultPolicy_PARTIAL_RESULT_POLICY_DISALLOW:
		out.PartialResults = retrievalmodel.PartialResultsDisallow
	case commonv1.PartialResultPolicy_PARTIAL_RESULT_POLICY_ALLOW:
		out.PartialResults = retrievalmodel.PartialResultsAllow
	default:
		return out, status.Error(codes.InvalidArgument, "partial result policy is required")
	}
	if budget := value.GetCoverageBudget(); budget != nil {
		maximumWait, err := profileDuration(budget.GetMaximumWait())
		if err != nil {
			return out, err
		}
		out.CoverageBudget = &retrievalmodel.CoverageBudget{MaximumPendingRevisionSpan: budget.GetMaximumPendingRevisionSpan(), MaximumPendingExactVectors: budget.GetMaximumPendingExactVectors(), MaximumFullFallbackPopulation: budget.GetMaximumFullFallbackPopulation(), MaximumAuthoritativeVectorBytes: budget.GetMaximumAuthoritativeVectorBytes(), MaximumWorkingMemoryBytes: budget.GetMaximumWorkingMemoryBytes(), MaximumWait: maximumWait, MaximumQueryLocalLexicalDocuments: budget.GetMaximumQueryLocalLexicalDocuments(), MaximumLexicalSourceBytes: budget.GetMaximumLexicalSourceBytes(), MaximumLexicalFallbackDocuments: budget.GetMaximumLexicalFallbackDocuments()}
	}
	return out, nil
}
func profileDuration(value *durationpb.Duration) (time.Duration, error) {
	if value == nil {
		return 0, nil
	}
	if err := value.CheckValid(); err != nil {
		return 0, status.Error(codes.InvalidArgument, "duration is invalid")
	}
	return value.AsDuration(), nil
}
func profileLimitsFromProto(value *commonv1.RetrievalExecutionLimits) (profilemodel.ExecutionLimits, error) {
	if value == nil {
		return profilemodel.ExecutionLimits{}, status.Error(codes.InvalidArgument, "execution_limits is required")
	}
	duration, err := profileDuration(value.GetMaximumExecutionTime())
	if err != nil {
		return profilemodel.ExecutionLimits{}, err
	}
	return profilemodel.ExecutionLimits{MaximumRetrievalPaths: value.GetMaximumRetrievalPaths(), MaximumTermExpansions: value.GetMaximumTermExpansions(), MaximumPostingsOrIndexEntries: value.GetMaximumPostingsOrIndexEntries(), MaximumCandidatesExamined: value.GetMaximumCandidatesExamined(), MaximumVectorsScored: value.GetMaximumVectorsScored(), MaximumGraphStartNodes: value.GetMaximumGraphStartNodes(), MaximumNodesLoaded: value.GetMaximumNodesLoaded(), MaximumEdgesLoaded: value.GetMaximumEdgesLoaded(), MaximumAdjacencyCalls: value.GetMaximumAdjacencyCalls(), MaximumIntermediateRows: value.GetMaximumIntermediateRows(), MaximumOutputRows: value.GetMaximumOutputRows(), MaximumRetainedMemoryBytes: value.GetMaximumRetainedMemoryBytes(), MaximumParallelWorkers: value.GetMaximumParallelWorkers(), MaximumTraversalDepth: value.GetMaximumTraversalDepth(), MaximumExecutionTime: duration}, nil
}

func searchProfileVersionToProto(value profilemodel.Version) *adminv1.SearchProfileVersion {
	parameters := make([]*commonv1.TypedParameterDefinition, 0, len(value.Parameters))
	for _, item := range value.Parameters {
		parameters = append(parameters, profileParameterToProto(item))
	}
	paths := make([]*adminv1.SearchProfileRetrievalPath, 0, len(value.RetrievalPaths))
	for _, item := range value.RetrievalPaths {
		paths = append(paths, profilePathToProto(item))
	}
	traversals := make([]*adminv1.SearchProfileGraphTraversal, 0, len(value.GraphTraversals))
	for _, item := range value.GraphTraversals {
		traversals = append(traversals, profileTraversalToProto(item))
	}
	dependencies := make([]*commonv1.ResolvedDependency, 0, len(value.ResolvedDependencies))
	for _, item := range value.ResolvedDependencies {
		dependencies = append(dependencies, resolvedDependencyToProto(item))
	}
	diagnostics := make([]*commonv1.ValidationDiagnostic, 0, len(value.Diagnostics))
	for _, item := range value.Diagnostics {
		diagnostics = append(diagnostics, validationDiagnosticToProto(item))
	}
	return &adminv1.SearchProfileVersion{SearchProfileVersionId: string(value.ID), SearchProfileId: string(value.ProfileID), Version: value.Version, Scope: resourceScopeToProto(value.SpaceID, value.DomainID), Parameters: parameters, RetrievalPaths: paths, GraphTraversals: traversals, Projection: profileProjectionToProto(value.Projection), Fusion: profileFusionToProto(value.Fusion), Policy: profilePolicyToProto(value.Policy), ExecutionLimits: profileLimitsToProto(value.ExecutionLimits), InferenceBudgetPolicyVersionId: value.InferenceBudgetPolicyVersionID, ResolvedDependencies: dependencies, StructuralFingerprint: profileDigestToProto(value.StructuralFingerprint), Lifecycle: profileLifecycleToProto(value.Lifecycle), Readiness: readinessToProto(value.Readiness), Diagnostics: diagnostics, ActivationRevision: domainRevision(value.DomainID, value.ActivationRevision), Etag: profileDigestToProto(value.ETag), CreateTime: timestamppb.New(value.CreateTime), UpdateTime: timestamppb.New(value.UpdateTime)}
}
func profileParameterToProto(value profilemodel.ParameterDefinition) *commonv1.TypedParameterDefinition {
	out := &commonv1.TypedParameterDefinition{Name: value.Name, DisplayName: value.DisplayName, Description: value.Description, ValueType: profileParameterTypeToProto(value.ValueType), Required: value.Required, Sensitive: value.Sensitive, MinimumNumber: value.MinimumNumber, MaximumNumber: value.MaximumNumber, MaximumLength: value.MaximumLength, EmbeddingTypeId: value.EmbeddingTypeID, EmbeddingTypeFingerprint: profileDigestToProto(value.EmbeddingTypeFingerprint)}
	if value.DefaultValue != nil {
		out.DefaultValue = parameterValueToProto(*value.DefaultValue)
	}
	for _, item := range value.AllowedValues {
		out.AllowedValues = append(out.AllowedValues, parameterValueToProto(item))
	}
	return out
}
func profilePathToProto(value profilemodel.RetrievalPath) *adminv1.SearchProfileRetrievalPath {
	out := &adminv1.SearchProfileRetrievalPath{PathId: value.ID, DisplayName: value.DisplayName, InputPathIds: append([]string(nil), value.InputPathIDs...)}
	if value.Stage == profilemodel.PathStageDiscovery {
		out.Stage = adminv1.SearchProfilePathStage_SEARCH_PROFILE_PATH_STAGE_DISCOVERY
	} else if value.Stage == profilemodel.PathStageRefinement {
		out.Stage = adminv1.SearchProfilePathStage_SEARCH_PROFILE_PATH_STAGE_REFINEMENT
	}
	if value.FailurePolicy == profilemodel.PathFailureRequired {
		out.FailurePolicy = adminv1.SearchProfilePathFailurePolicy_SEARCH_PROFILE_PATH_FAILURE_POLICY_REQUIRED
	} else if value.FailurePolicy == profilemodel.PathFailureAllowDegradation {
		out.FailurePolicy = adminv1.SearchProfilePathFailurePolicy_SEARCH_PROFILE_PATH_FAILURE_POLICY_ALLOW_DEGRADATION
	}
	if value.Lexical != nil {
		configuration := lexicalConfigurationToProto(&indexmodel.LexicalConfiguration{DefaultRanking: value.Lexical.Ranking})
		out.Retrieval = &adminv1.SearchProfileRetrievalPath_Lexical{Lexical: &adminv1.SearchProfileLexicalPath{IndexId: string(value.Lexical.IndexID), IndexVersionId: string(value.Lexical.IndexVersionID), QueryTextParameter: value.Lexical.QueryParameter, ProjectionIds: append([]string(nil), value.Lexical.ProjectionIDs...), Ranking: configuration.GetDefaultRanking(), CandidateLimit: value.Lexical.CandidateLimit, MinimumScore: copyFloat64(value.Lexical.MinimumScore)}}
	} else if value.Vector != nil {
		vector := &adminv1.SearchProfileVectorPath{IndexId: string(value.Vector.IndexID), IndexVersionId: string(value.Vector.IndexVersionID), EmbeddingDefinitionVersionId: value.Vector.EmbeddingDefinitionVersionID, InferenceProfileVersionId: value.Vector.InferenceProfileVersionID, EmbeddingTypeId: value.Vector.EmbeddingTypeID, EmbeddingTypeFingerprint: profileDigestToProto(value.Vector.EmbeddingTypeFingerprint), CandidateLimit: value.Vector.CandidateLimit, MinimumScore: copyFloat64(value.Vector.MinimumScore)}
		if value.Vector.QueryTextParameter != "" {
			vector.QueryBinding = &adminv1.SearchProfileVectorPath_QueryTextParameter{QueryTextParameter: value.Vector.QueryTextParameter}
		} else {
			vector.QueryBinding = &adminv1.SearchProfileVectorPath_QueryVectorParameter{QueryVectorParameter: value.Vector.QueryVectorParameter}
		}
		out.Retrieval = &adminv1.SearchProfileRetrievalPath_Vector{Vector: vector}
	}
	return out
}
func profileTraversalToProto(value profilemodel.GraphTraversal) *adminv1.SearchProfileGraphTraversal {
	out := &adminv1.SearchProfileGraphTraversal{TraversalId: value.ID, InputPathIds: append([]string(nil), value.InputPathIDs...), EdgeTypeId: value.EdgeTypeID, MinimumDepth: value.MinimumDepth, MaximumDepth: value.MaximumDepth, TargetNodeTypeId: value.TargetNodeTypeID, MaximumExpandedEntities: value.MaximumExpandedEntities}
	switch value.Role {
	case profilemodel.GraphRoleConstraint:
		out.Role = adminv1.SearchProfileGraphRole_SEARCH_PROFILE_GRAPH_ROLE_CONSTRAINT
	case profilemodel.GraphRoleDiscovery:
		out.Role = adminv1.SearchProfileGraphRole_SEARCH_PROFILE_GRAPH_ROLE_DISCOVERY
	case profilemodel.GraphRoleExpansion:
		out.Role = adminv1.SearchProfileGraphRole_SEARCH_PROFILE_GRAPH_ROLE_EXPANSION
	case profilemodel.GraphRoleRefinement:
		out.Role = adminv1.SearchProfileGraphRole_SEARCH_PROFILE_GRAPH_ROLE_REFINEMENT
	}
	switch value.Direction {
	case profilemodel.GraphDirectionOutgoing:
		out.Direction = adminv1.SearchProfileGraphDirection_SEARCH_PROFILE_GRAPH_DIRECTION_OUTGOING
	case profilemodel.GraphDirectionIncoming:
		out.Direction = adminv1.SearchProfileGraphDirection_SEARCH_PROFILE_GRAPH_DIRECTION_INCOMING
	case profilemodel.GraphDirectionUndirected:
		out.Direction = adminv1.SearchProfileGraphDirection_SEARCH_PROFILE_GRAPH_DIRECTION_UNDIRECTED
	}
	return out
}
func profileProjectionToProto(value profilemodel.Projection) *adminv1.SearchProfileProjection {
	out := &adminv1.SearchProfileProjection{TraversalId: value.TraversalID, Deduplicate: value.Deduplicate}
	if value.Target == profilemodel.ProjectionMatchedEntity {
		out.Target = adminv1.SearchProfileProjectionTarget_SEARCH_PROFILE_PROJECTION_TARGET_MATCHED_ENTITY
	} else if value.Target == profilemodel.ProjectionTraversalTarget {
		out.Target = adminv1.SearchProfileProjectionTarget_SEARCH_PROFILE_PROJECTION_TARGET_TRAVERSAL_TARGET
	}
	return out
}
func profileFusionToProto(value profilemodel.Fusion) *adminv1.SearchProfileFusion {
	out := &adminv1.SearchProfileFusion{Algorithm: adminv1.SearchProfileFusionAlgorithm_SEARCH_PROFILE_FUSION_ALGORITHM_WEIGHTED_RECIPROCAL_RANK, ReciprocalRankConstant: value.ReciprocalRankConstant, ResultLimit: value.ResultLimit}
	for _, input := range value.Inputs {
		out.Inputs = append(out.Inputs, &adminv1.SearchProfileFusionInput{PathId: input.PathID, Weight: input.Weight})
	}
	return out
}
func profileLifecycleFromProto(value adminv1.SearchProfileVersionLifecycle) (profilemodel.VersionLifecycle, error) {
	switch value {
	case adminv1.SearchProfileVersionLifecycle_SEARCH_PROFILE_VERSION_LIFECYCLE_PREPARING:
		return profilemodel.VersionLifecyclePreparing, nil
	case adminv1.SearchProfileVersionLifecycle_SEARCH_PROFILE_VERSION_LIFECYCLE_ACTIVE:
		return profilemodel.VersionLifecycleActive, nil
	case adminv1.SearchProfileVersionLifecycle_SEARCH_PROFILE_VERSION_LIFECYCLE_DEPRECATED:
		return profilemodel.VersionLifecycleDeprecated, nil
	case adminv1.SearchProfileVersionLifecycle_SEARCH_PROFILE_VERSION_LIFECYCLE_RETIRED:
		return profilemodel.VersionLifecycleRetired, nil
	case adminv1.SearchProfileVersionLifecycle_SEARCH_PROFILE_VERSION_LIFECYCLE_DELETED:
		return profilemodel.VersionLifecycleDeleted, nil
	default:
		return "", status.Error(codes.InvalidArgument, "search profile lifecycle is invalid")
	}
}
func profileLifecycleToProto(value profilemodel.VersionLifecycle) adminv1.SearchProfileVersionLifecycle {
	switch value {
	case profilemodel.VersionLifecyclePreparing:
		return adminv1.SearchProfileVersionLifecycle_SEARCH_PROFILE_VERSION_LIFECYCLE_PREPARING
	case profilemodel.VersionLifecycleActive:
		return adminv1.SearchProfileVersionLifecycle_SEARCH_PROFILE_VERSION_LIFECYCLE_ACTIVE
	case profilemodel.VersionLifecycleDeprecated:
		return adminv1.SearchProfileVersionLifecycle_SEARCH_PROFILE_VERSION_LIFECYCLE_DEPRECATED
	case profilemodel.VersionLifecycleRetired:
		return adminv1.SearchProfileVersionLifecycle_SEARCH_PROFILE_VERSION_LIFECYCLE_RETIRED
	case profilemodel.VersionLifecycleDeleted:
		return adminv1.SearchProfileVersionLifecycle_SEARCH_PROFILE_VERSION_LIFECYCLE_DELETED
	default:
		return adminv1.SearchProfileVersionLifecycle_SEARCH_PROFILE_VERSION_LIFECYCLE_UNSPECIFIED
	}
}
func profilePolicyToProto(value retrievalmodel.RetrievalPolicy) *commonv1.RetrievalPolicy {
	out := &commonv1.RetrievalPolicy{}
	switch value.Freshness {
	case retrievalmodel.FreshnessCurrentOnly:
		out.Freshness = commonv1.FreshnessPolicy_FRESHNESS_POLICY_CURRENT_ONLY
	case retrievalmodel.FreshnessAllowStale:
		out.Freshness = commonv1.FreshnessPolicy_FRESHNESS_POLICY_ALLOW_STALE
	}
	switch value.Coverage {
	case retrievalmodel.CoverageIndexOnly:
		out.Coverage = commonv1.IndexCoveragePolicy_INDEX_COVERAGE_POLICY_INDEX_ONLY
	case retrievalmodel.CoverageSnapshotComplete:
		out.Coverage = commonv1.IndexCoveragePolicy_INDEX_COVERAGE_POLICY_SNAPSHOT_COMPLETE
	case retrievalmodel.CoverageWaitForIndex:
		out.Coverage = commonv1.IndexCoveragePolicy_INDEX_COVERAGE_POLICY_WAIT_FOR_INDEX
	}
	switch value.Accuracy {
	case retrievalmodel.AccuracyExact:
		out.Accuracy = commonv1.AccuracyPolicy_ACCURACY_POLICY_EXACT
	case retrievalmodel.AccuracyApproximate:
		out.Accuracy = commonv1.AccuracyPolicy_ACCURACY_POLICY_APPROXIMATE
	case retrievalmodel.AccuracyAuto:
		out.Accuracy = commonv1.AccuracyPolicy_ACCURACY_POLICY_AUTO
	}
	switch value.PartialResults {
	case retrievalmodel.PartialResultsDisallow:
		out.PartialResults = commonv1.PartialResultPolicy_PARTIAL_RESULT_POLICY_DISALLOW
	case retrievalmodel.PartialResultsAllow:
		out.PartialResults = commonv1.PartialResultPolicy_PARTIAL_RESULT_POLICY_ALLOW
	}
	if budget := value.CoverageBudget; budget != nil {
		out.CoverageBudget = &commonv1.CoverageBudget{MaximumPendingRevisionSpan: uint64Pointer(budget.MaximumPendingRevisionSpan), MaximumPendingExactVectors: uint64Pointer(budget.MaximumPendingExactVectors), MaximumFullFallbackPopulation: uint64Pointer(budget.MaximumFullFallbackPopulation), MaximumAuthoritativeVectorBytes: uint64Pointer(budget.MaximumAuthoritativeVectorBytes), MaximumWorkingMemoryBytes: uint64Pointer(budget.MaximumWorkingMemoryBytes), MaximumWait: durationpb.New(budget.MaximumWait), MaximumQueryLocalLexicalDocuments: uint64Pointer(budget.MaximumQueryLocalLexicalDocuments), MaximumLexicalSourceBytes: uint64Pointer(budget.MaximumLexicalSourceBytes), MaximumLexicalFallbackDocuments: uint64Pointer(budget.MaximumLexicalFallbackDocuments)}
	}
	return out
}
func profileLimitsToProto(value profilemodel.ExecutionLimits) *commonv1.RetrievalExecutionLimits {
	return &commonv1.RetrievalExecutionLimits{MaximumRetrievalPaths: uint64Pointer(value.MaximumRetrievalPaths), MaximumTermExpansions: uint64Pointer(value.MaximumTermExpansions), MaximumPostingsOrIndexEntries: uint64Pointer(value.MaximumPostingsOrIndexEntries), MaximumCandidatesExamined: uint64Pointer(value.MaximumCandidatesExamined), MaximumVectorsScored: uint64Pointer(value.MaximumVectorsScored), MaximumGraphStartNodes: uint64Pointer(value.MaximumGraphStartNodes), MaximumNodesLoaded: uint64Pointer(value.MaximumNodesLoaded), MaximumEdgesLoaded: uint64Pointer(value.MaximumEdgesLoaded), MaximumAdjacencyCalls: uint64Pointer(value.MaximumAdjacencyCalls), MaximumIntermediateRows: uint64Pointer(value.MaximumIntermediateRows), MaximumOutputRows: uint64Pointer(value.MaximumOutputRows), MaximumRetainedMemoryBytes: uint64Pointer(value.MaximumRetainedMemoryBytes), MaximumParallelWorkers: uint32Pointer(value.MaximumParallelWorkers), MaximumTraversalDepth: uint32Pointer(value.MaximumTraversalDepth), MaximumExecutionTime: durationpb.New(value.MaximumExecutionTime)}
}
func uint64Pointer(value uint64) *uint64 {
	if value == 0 {
		return nil
	}
	return &value
}
func uint32Pointer(value uint32) *uint32 {
	if value == 0 {
		return nil
	}
	return &value
}
