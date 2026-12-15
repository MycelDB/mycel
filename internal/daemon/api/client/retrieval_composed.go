package client

import (
	"context"
	"math"
	"reflect"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	structured "github.com/myceldb/mycel/internal/daemon/api/structured"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func mapComposedRetrievalError(err error) error {
	if err == nil {
		return nil
	}
	if status.Code(err) != codes.Unknown {
		return err
	}
	return structured.Retrieval(err, nil)
}

type compiledComposedRetrieval struct {
	root       profilemodel.Profile
	version    profilemodel.Version
	parameters map[string]boundProfileParameter
	eligible   map[string][]retrievalmodel.EntityRef
	limits     profilemodel.ExecutionLimits
}

func (s *RetrievalService) explainComposed(ctx context.Context, req *clientv1.ExplainRetrievalRequest, scope indexservice.Scope, selection retrievalReadSelection) (*clientv1.ExplainRetrievalResponse, error) {
	compiled, err := s.compileComposed(ctx, scope, selection.revision, req.GetRetrieval().GetComposed(), nil)
	if err != nil {
		return nil, mapComposedRetrievalError(err)
	}
	operators := profilePlanOperators(compiled.version)
	provider := false
	for _, path := range compiled.version.RetrievalPaths {
		if path.Vector != nil && path.Vector.QueryTextParameter != "" {
			provider = true
			break
		}
	}
	readOnly := !selection.readWrite
	return &clientv1.ExplainRetrievalResponse{Operators: operators, Preconditions: []*clientv1.RetrievalExecutionPrecondition{{Code: "READ_ONLY_TRANSACTION_REQUIRED", Description: "composed retrieval requires a read-only snapshot", Satisfied: readOnly}, {Code: "EXACT_VECTOR_AUTHORITY", Description: "production composed vector execution uses exact authoritative scoring", Satisfied: true}}, RequestedPolicy: retrievalPolicyToProto(compiled.version.Policy), PlannedFallback: commonv1.RetrievalFallback_RETRIEVAL_FALLBACK_NONE, ProviderInvocationRequiredAtExecution: provider, ExecutableInSelectedTransaction: readOnly}, nil
}

func (s *RetrievalService) executeComposed(ctx context.Context, req *clientv1.ExecuteRetrievalRequest, scope indexservice.Scope, principal principalIdentity, pageSize uint32, selection retrievalReadSelection) (*clientv1.ExecuteRetrievalResponse, error) {
	started := time.Now()
	if strings.TrimSpace(req.GetRetrievalRequestId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "retrieval_request_id is required")
	}
	compiled, err := s.compileComposed(ctx, scope, selection.revision, req.GetRetrieval().GetComposed(), req.GetExecutionLimits())
	if err != nil {
		return nil, mapComposedRetrievalError(err)
	}
	if compiled.limits.MaximumExecutionTime > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, compiled.limits.MaximumExecutionTime)
		defer cancel()
	}
	executed, security, err := s.executeResolvedProfile(ctx, scope, principal, selection, compiled.version, compiled.parameters, compiled.eligible, compiled.limits, req.GetRetrievalRequestId(), started)
	if err != nil {
		return nil, err
	}
	binding, err := profileContinuationBinding(scope, principal, compiled.root, compiled.version, executed.Evidence.ServedRevision, security, selection.expireTime)
	if err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	return s.firstPage(ctx, executed, binding, pageSize)
}

func (s *RetrievalService) compileComposed(ctx context.Context, scope indexservice.Scope, revision uint64, spec *clientv1.ComposedRetrievalSpec, callerLimits *commonv1.RetrievalExecutionLimits) (compiledComposedRetrieval, error) {
	if spec == nil || len(spec.GetPaths()) == 0 {
		return compiledComposedRetrieval{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "at least one retrieval path is required", nil)
	}
	policy, err := retrievalPolicyFromProto(spec.GetPolicy())
	if err != nil {
		return compiledComposedRetrieval{}, err
	}
	if policy.Accuracy == retrievalmodel.AccuracyAuto {
		policy.Accuracy = retrievalmodel.AccuracyExact
	}
	if policy.Accuracy != retrievalmodel.AccuracyExact {
		return compiledComposedRetrieval{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "composed production execution requires EXACT accuracy", nil)
	}
	limits := profilemodel.DefaultExecutionLimits()
	limits, err = effectiveProfileLimits(limits, spec.GetExecutionLimits())
	if err != nil {
		return compiledComposedRetrieval{}, err
	}
	limits, err = effectiveProfileLimits(limits, callerLimits)
	if err != nil {
		return compiledComposedRetrieval{}, err
	}
	version := profilemodel.Version{SpaceID: scope.SpaceID, DomainID: scope.DomainID, Policy: policy, ExecutionLimits: limits}
	parameters := map[string]boundProfileParameter{}
	eligible := map[string][]retrievalmodel.EntityRef{}
	seen := map[string]struct{}{}
	for _, raw := range spec.GetPaths() {
		pathID := strings.TrimSpace(raw.GetPathId())
		if pathID == "" {
			return compiledComposedRetrieval{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "path_id is required", nil)
		}
		if _, ok := seen[pathID]; ok {
			return compiledComposedRetrieval{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "path_id must be unique", nil)
		}
		seen[pathID] = struct{}{}
		failure, err := composedFailurePolicy(raw.GetFailurePolicy())
		if err != nil {
			return compiledComposedRetrieval{}, err
		}
		path := profilemodel.RetrievalPath{ID: pathID, Stage: profilemodel.PathStageDiscovery, FailurePolicy: failure}
		parameterName := "path_" + pathID
		switch retrieval := raw.GetRetrieval().(type) {
		case *clientv1.ComposedRetrievalPath_Lexical:
			lexical := retrieval.Lexical
			if lexical == nil || lexical.GetPopulation() == nil || lexical.GetExpression() == nil || lexical.GetLimit() == 0 || lexical.GetLimit() > 100_000 {
				return compiledComposedRetrieval{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "lexical path is incomplete", nil)
			}
			pathPolicy, policyErr := retrievalPolicyFromProto(lexical.GetPolicy())
			if policyErr != nil {
				return compiledComposedRetrieval{}, policyErr
			}
			if !reflect.DeepEqual(pathPolicy, policy) {
				return compiledComposedRetrieval{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "path policy must match composed policy", nil)
			}
			indexVersion, indexErr := s.resolveComposedIndex(ctx, scope, revision, lexical.GetPopulation().GetIndexId(), lexical.GetPopulation().GetIndexVersionId(), indexmodel.KindLexical)
			if indexErr != nil {
				return compiledComposedRetrieval{}, indexErr
			}
			ranking, rankingErr := lexicalRankingFromProto(lexical.GetRanking())
			if rankingErr != nil {
				return compiledComposedRetrieval{}, rankingErr
			}
			expression, expressionErr := lexicalExpressionFromProto(lexical.GetExpression(), 0, new(int))
			if expressionErr != nil {
				return compiledComposedRetrieval{}, expressionErr
			}
			if expression == nil {
				return compiledComposedRetrieval{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "lexical expression is required", nil)
			}
			path.Lexical = &profilemodel.LexicalPath{IndexID: indexVersion.IndexID, IndexVersionID: indexVersion.ID, QueryParameter: parameterName, ProjectionIDs: append([]string(nil), lexical.GetPopulation().GetProjectionIds()...), Ranking: ranking, CandidateLimit: lexical.GetLimit(), MinimumScore: lexical.MinimumScore}
			parameters[parameterName] = boundProfileParameter{lexical: expression}
			for _, entity := range lexical.GetPopulation().GetEligibleEntities() {
				mapped, mapErr := retrievalEntityFromProto(entity)
				if mapErr != nil {
					return compiledComposedRetrieval{}, mapErr
				}
				eligible[pathID] = append(eligible[pathID], mapped)
			}
		case *clientv1.ComposedRetrievalPath_Vector:
			vectorSpec := &clientv1.RetrievalSpec{Retrieval: &clientv1.RetrievalSpec_Vector{Vector: retrieval.Vector}}
			parsed, parseErr := s.parseVectorSpec(ctx, scope, vectorSpec)
			if parseErr != nil {
				return compiledComposedRetrieval{}, parseErr
			}
			if !reflect.DeepEqual(parsed.policy, policy) {
				return compiledComposedRetrieval{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "path policy must match composed policy", nil)
			}
			indexVersion, indexErr := s.resolveComposedIndex(ctx, scope, revision, parsed.indexID, parsed.indexVersionID, indexmodel.KindVector)
			if indexErr != nil {
				return compiledComposedRetrieval{}, indexErr
			}
			if parsed.embeddingTypeID != indexVersion.VectorConfiguration.EmbeddingTypeID {
				return compiledComposedRetrieval{}, retrievalmodel.NewError(retrievalmodel.ReasonEmbeddingTypeIncompatible, "compile composed retrieval", "query embedding type does not match the index version", nil)
			}
			vector := &profilemodel.VectorPath{IndexID: indexVersion.IndexID, IndexVersionID: indexVersion.ID, EmbeddingTypeID: indexVersion.VectorConfiguration.EmbeddingTypeID, EmbeddingTypeFingerprint: indexVersion.VectorConfiguration.EmbeddingTypeFingerprint, CandidateLimit: parsed.limit, MinimumScore: parsed.minimumScore}
			if parsed.text != nil {
				vector.QueryTextParameter = parameterName
				vector.EmbeddingDefinitionVersionID = parsed.text.GetEmbeddingDefinitionVersionId()
				vector.InferenceProfileVersionID = parsed.text.GetInferenceProfileVersionId()
				parameters[parameterName] = boundProfileParameter{scalar: parsed.text.GetQueryText()}
			} else {
				vector.QueryVectorParameter = parameterName
				typed, typedErr := logicalTypedVectorParameter(parsed.typed)
				if typedErr != nil {
					return compiledComposedRetrieval{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "typed vector is invalid", typedErr)
				}
				if len(typed.Float32LE) > maximumSearchProfileParameterBytes {
					return compiledComposedRetrieval{}, retrievalmodel.NewError(retrievalmodel.ReasonQueryResourceLimitExceeded, "compile composed retrieval", "typed vector exceeds the parameter byte limit", nil)
				}
				parameters[parameterName] = boundProfileParameter{vectorTypeID: typed.EmbeddingTypeID, vector: append([]byte(nil), typed.Float32LE...)}
			}
			path.Vector = vector
			eligible[pathID] = append([]retrievalmodel.EntityRef(nil), parsed.eligibleEntities...)
		default:
			return compiledComposedRetrieval{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "each path requires lexical or vector retrieval", nil)
		}
		version.RetrievalPaths = append(version.RetrievalPaths, path)
	}
	version.GraphTraversals, err = s.compileComposedTraversals(ctx, scope, spec.GetGraphTraversals(), seen)
	if err != nil {
		return compiledComposedRetrieval{}, err
	}
	version.Projection, err = composedProjection(spec.GetProjection())
	if err != nil {
		return compiledComposedRetrieval{}, err
	}
	if version.Projection.Target == profilemodel.ProjectionTraversalTarget {
		found := false
		for _, traversal := range version.GraphTraversals {
			if traversal.ID == version.Projection.TraversalID {
				found = true
				break
			}
		}
		if !found {
			return compiledComposedRetrieval{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "projection traversal is unavailable", nil)
		}
	}
	version.Fusion, err = composedFusion(spec.GetFusion(), spec.GetLimit(), seen)
	if err != nil {
		return compiledComposedRetrieval{}, err
	}
	version = version.Normalized()
	if err := validateEffectiveProfilePlan(version, limits); err != nil {
		return compiledComposedRetrieval{}, err
	}
	fingerprint, err := profilemodel.StructuralFingerprint(version)
	if err != nil {
		return compiledComposedRetrieval{}, err
	}
	version.StructuralFingerprint = fingerprint
	version.ID = profilemodel.VersionID("composed-version-" + fingerprint)
	root := profilemodel.Profile{ID: profilemodel.ProfileID("composed-" + fingerprint), SpaceID: scope.SpaceID, DomainID: scope.DomainID, ActiveVersionID: version.ID}
	version.ProfileID = root.ID
	return compiledComposedRetrieval{root: root, version: version, parameters: parameters, eligible: eligible, limits: limits}, nil
}

func (s *RetrievalService) resolveComposedIndex(ctx context.Context, scope indexservice.Scope, revision uint64, indexID, indexVersionID string, kind indexmodel.Kind) (indexmodel.Version, error) {
	root, _, err := s.indexes.GetIndex(ctx, scope, indexmodel.IndexID(strings.TrimSpace(indexID)), revision)
	if err != nil {
		return indexmodel.Version{}, structured.Index(err)
	}
	versionID := indexmodel.IndexVersionID(strings.TrimSpace(indexVersionID))
	if versionID == "" {
		versionID = root.ActiveVersionID
	}
	if versionID == "" {
		return indexmodel.Version{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "compile composed retrieval", "index has no active immutable version", nil)
	}
	version, _, err := s.indexes.GetVersion(ctx, scope, versionID, revision)
	if err != nil {
		return indexmodel.Version{}, structured.Index(err)
	}
	if version.IndexID != root.ID || version.ID != root.ActiveVersionID || version.Kind != kind || version.Lifecycle != indexmodel.VersionLifecycleActive || version.Readiness != catalogmodel.ReadinessReady {
		return indexmodel.Version{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "compile composed retrieval", "index version is not active, ready, and compatible", nil)
	}
	return version, nil
}

func (s *RetrievalService) compileComposedTraversals(ctx context.Context, scope indexservice.Scope, values []*clientv1.ComposedRetrievalGraphTraversal, paths map[string]struct{}) ([]profilemodel.GraphTraversal, error) {
	if len(values) == 0 {
		return nil, nil
	}
	if s.profileGraph == nil || s.composedSchemas == nil {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "compile composed retrieval", "graph-assisted composed retrieval is unavailable", nil)
	}
	domainID, err := uuid.Parse(scope.DomainID)
	if err != nil {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "domain id is invalid", err)
	}
	schema, err := s.composedSchemas.GetDomainSchema(ctx, graphmodel.DomainID(domainID))
	if err != nil {
		return nil, err
	}
	edges := map[string]schemamodel.EdgeType{}
	nodes := map[string]schemamodel.NodeType{}
	for _, edge := range schema.EdgeTypes {
		edges[edge.ID.String()] = edge
	}
	for _, node := range schema.NodeTypes {
		nodes[node.ID.String()] = node
	}
	out := make([]profilemodel.GraphTraversal, 0, len(values))
	seen := map[string]struct{}{}
	for _, raw := range values {
		id := strings.TrimSpace(raw.GetTraversalId())
		if id == "" || raw.GetMinimumDepth() > raw.GetMaximumDepth() || raw.GetMaximumDepth() == 0 || raw.GetMaximumExpandedEntities() == 0 {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "graph traversal bounds are invalid", nil)
		}
		if _, ok := seen[id]; ok {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "graph traversal id must be unique", nil)
		}
		seen[id] = struct{}{}
		if len(raw.GetInputPathIds()) == 0 {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "graph traversal inputs are required", nil)
		}
		for _, input := range raw.GetInputPathIds() {
			if _, ok := paths[input]; !ok {
				return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "graph traversal input path is unavailable", nil)
			}
		}
		edge, ok := edges[strings.TrimSpace(raw.GetEdgeTypeId())]
		if !ok {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "graph edge type is unavailable", nil)
		}
		role, err := composedGraphRole(raw.GetRole())
		if err != nil {
			return nil, err
		}
		direction, err := composedGraphDirection(raw.GetDirection())
		if err != nil {
			return nil, err
		}
		traversal := profilemodel.GraphTraversal{ID: id, Role: role, InputPathIDs: append([]string(nil), raw.GetInputPathIds()...), EdgeTypeID: edge.ID.String(), Direction: direction, MinimumDepth: raw.GetMinimumDepth(), MaximumDepth: raw.GetMaximumDepth(), TargetNodeTypeID: strings.TrimSpace(raw.GetTargetNodeTypeId()), MaximumExpandedEntities: raw.GetMaximumExpandedEntities(), ResolvedEdgeLabels: append([]string(nil), edge.Labels...)}
		if len(traversal.ResolvedEdgeLabels) == 0 && edge.Name != "" {
			traversal.ResolvedEdgeLabels = []string{edge.Name}
		}
		if traversal.TargetNodeTypeID != "" {
			node, ok := nodes[traversal.TargetNodeTypeID]
			if !ok {
				return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "graph target node type is unavailable", nil)
			}
			traversal.ResolvedTargetNodeLabels = append([]string(nil), node.Labels...)
			if len(traversal.ResolvedTargetNodeLabels) == 0 && node.Name != "" {
				traversal.ResolvedTargetNodeLabels = []string{node.Name}
			}
		}
		out = append(out, traversal)
	}
	return out, nil
}

func composedFailurePolicy(value clientv1.ComposedRetrievalPathFailurePolicy) (profilemodel.PathFailurePolicy, error) {
	switch value {
	case clientv1.ComposedRetrievalPathFailurePolicy_COMPOSED_RETRIEVAL_PATH_FAILURE_POLICY_REQUIRED:
		return profilemodel.PathFailureRequired, nil
	case clientv1.ComposedRetrievalPathFailurePolicy_COMPOSED_RETRIEVAL_PATH_FAILURE_POLICY_ALLOW_DEGRADATION:
		return profilemodel.PathFailureAllowDegradation, nil
	default:
		return "", retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "path failure policy is required", nil)
	}
}
func composedGraphRole(value clientv1.ComposedRetrievalGraphRole) (profilemodel.GraphRole, error) {
	switch value {
	case clientv1.ComposedRetrievalGraphRole_COMPOSED_RETRIEVAL_GRAPH_ROLE_CONSTRAINT:
		return profilemodel.GraphRoleConstraint, nil
	case clientv1.ComposedRetrievalGraphRole_COMPOSED_RETRIEVAL_GRAPH_ROLE_DISCOVERY:
		return profilemodel.GraphRoleDiscovery, nil
	case clientv1.ComposedRetrievalGraphRole_COMPOSED_RETRIEVAL_GRAPH_ROLE_EXPANSION:
		return profilemodel.GraphRoleExpansion, nil
	case clientv1.ComposedRetrievalGraphRole_COMPOSED_RETRIEVAL_GRAPH_ROLE_REFINEMENT:
		return profilemodel.GraphRoleRefinement, nil
	default:
		return "", retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "graph role is required", nil)
	}
}
func composedGraphDirection(value clientv1.ComposedRetrievalGraphDirection) (profilemodel.GraphDirection, error) {
	switch value {
	case clientv1.ComposedRetrievalGraphDirection_COMPOSED_RETRIEVAL_GRAPH_DIRECTION_OUTGOING:
		return profilemodel.GraphDirectionOutgoing, nil
	case clientv1.ComposedRetrievalGraphDirection_COMPOSED_RETRIEVAL_GRAPH_DIRECTION_INCOMING:
		return profilemodel.GraphDirectionIncoming, nil
	case clientv1.ComposedRetrievalGraphDirection_COMPOSED_RETRIEVAL_GRAPH_DIRECTION_UNDIRECTED:
		return profilemodel.GraphDirectionUndirected, nil
	default:
		return "", retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "graph direction is required", nil)
	}
}
func composedProjection(value *clientv1.ComposedRetrievalProjection) (profilemodel.Projection, error) {
	if value == nil {
		return profilemodel.Projection{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "projection is required", nil)
	}
	target := profilemodel.ProjectionTarget("")
	switch value.GetTarget() {
	case clientv1.ComposedRetrievalProjectionTarget_COMPOSED_RETRIEVAL_PROJECTION_TARGET_MATCHED_ENTITY:
		target = profilemodel.ProjectionMatchedEntity
	case clientv1.ComposedRetrievalProjectionTarget_COMPOSED_RETRIEVAL_PROJECTION_TARGET_TRAVERSAL_TARGET:
		target = profilemodel.ProjectionTraversalTarget
	default:
		return profilemodel.Projection{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "projection target is required", nil)
	}
	return profilemodel.Projection{Target: target, TraversalID: strings.TrimSpace(value.GetTraversalId()), Deduplicate: value.GetDeduplicate()}, nil
}
func composedFusion(value *clientv1.ComposedRetrievalFusion, limit uint32, paths map[string]struct{}) (profilemodel.Fusion, error) {
	if value == nil || value.GetAlgorithm() != clientv1.ComposedRetrievalFusionAlgorithm_COMPOSED_RETRIEVAL_FUSION_ALGORITHM_WEIGHTED_RECIPROCAL_RANK || limit == 0 || limit > 100_000 {
		return profilemodel.Fusion{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "weighted fusion and a positive bounded limit are required", nil)
	}
	out := profilemodel.Fusion{Algorithm: profilemodel.FusionWeightedReciprocalRank, ReciprocalRankConstant: value.GetReciprocalRankConstant(), ResultLimit: limit}
	seen := map[string]struct{}{}
	for _, input := range value.GetInputs() {
		if _, ok := paths[input.GetPathId()]; !ok || input.GetWeight() <= 0 || math.IsNaN(input.GetWeight()) || math.IsInf(input.GetWeight(), 0) {
			return profilemodel.Fusion{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "fusion input is invalid", nil)
		}
		if _, ok := seen[input.GetPathId()]; ok {
			return profilemodel.Fusion{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "fusion input path must be unique", nil)
		}
		seen[input.GetPathId()] = struct{}{}
		out.Inputs = append(out.Inputs, profilemodel.FusionInput{PathID: input.GetPathId(), Weight: input.GetWeight()})
	}
	if len(out.Inputs) == 0 {
		return profilemodel.Fusion{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "compile composed retrieval", "fusion inputs are required", nil)
	}
	return out, nil
}

func (s *RetrievalService) authorizeComposedGraph(ctx context.Context, scope indexservice.Scope, principal principalIdentity) error {
	return s.spaces.AuthorizeDomainCapability(ctx, principal.PrincipalID, scope.SpaceID, scope.DomainID, principalservice.CanonicalCapability("graph.read"))
}
