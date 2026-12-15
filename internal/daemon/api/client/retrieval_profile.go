package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	structured "github.com/myceldb/mycel/internal/daemon/api/structured"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphquery "github.com/myceldb/mycel/internal/graph/query"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	lexicalexecution "github.com/myceldb/mycel/internal/search/lexical/execution"
	lexicalparser "github.com/myceldb/mycel/internal/search/lexical/parser"
	profileexecution "github.com/myceldb/mycel/internal/search/profile/execution"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
	profileservice "github.com/myceldb/mycel/internal/search/profile/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const maximumSearchProfileParameterBytes = 8 << 20

type searchProfileResolver interface {
	ResolveActiveVersion(context.Context, profileservice.Scope, profilemodel.ProfileID, profilemodel.VersionID, uint64) (profilemodel.Profile, profilemodel.Version, uint64, error)
}
type searchProfileGraphReader interface {
	GetNode(context.Context, sessionmodel.GraphTransaction, string) (graphmodel.Node, error)
	ScanAdjacency(context.Context, sessionmodel.GraphTransaction, graphquery.AdjacencyScan) ([]graphmodel.Edge, string, graphquery.IndexedReadStats, error)
}
type boundProfileParameter struct {
	scalar       any
	vectorTypeID string
	vector       []byte
	lexical      *lexicalexecution.Expression
}
type profilePathOutcome struct {
	candidates []profileexecution.Candidate
	result     retrievalmodel.ExecuteResult
	security   retrievalmodel.SecurityBinding
}

type profileExecutionTracker struct {
	limits                                                                                                                              profilemodel.ExecutionLimits
	paths, termExpansions, indexEntries, candidates, vectors, vectorBytes, graphStarts, nodes, edges, adjacency, intermediate, retained uint64
}

func newProfileExecutionTracker(limits profilemodel.ExecutionLimits) *profileExecutionTracker {
	return &profileExecutionTracker{limits: limits}
}
func (t *profileExecutionTracker) chargePath(result retrievalmodel.ExecuteResult) error {
	t.paths++
	t.termExpansions += result.Statistics.TermExpansions
	t.indexEntries += result.Statistics.PostingsDecoded
	t.candidates += result.Statistics.CandidatesExamined
	t.vectors += result.Statistics.VectorsScored
	t.vectorBytes += result.Statistics.AuthoritativeVectorBytesRead
	t.retained += result.Statistics.RetainedMemoryBytes
	return t.validate()
}
func (t *profileExecutionTracker) validate() error {
	checks := []struct {
		name         string
		value, limit uint64
	}{{"maximum_retrieval_paths", t.paths, t.limits.MaximumRetrievalPaths}, {"maximum_term_expansions", t.termExpansions, t.limits.MaximumTermExpansions}, {"maximum_postings_or_index_entries", t.indexEntries, t.limits.MaximumPostingsOrIndexEntries}, {"maximum_candidates_examined", t.candidates, t.limits.MaximumCandidatesExamined}, {"maximum_vectors_scored", t.vectors, t.limits.MaximumVectorsScored}, {"maximum_graph_start_nodes", t.graphStarts, t.limits.MaximumGraphStartNodes}, {"maximum_nodes_loaded", t.nodes, t.limits.MaximumNodesLoaded}, {"maximum_edges_loaded", t.edges, t.limits.MaximumEdgesLoaded}, {"maximum_adjacency_calls", t.adjacency, t.limits.MaximumAdjacencyCalls}, {"maximum_intermediate_rows", t.intermediate, t.limits.MaximumIntermediateRows}, {"maximum_retained_memory_bytes", t.retained, t.limits.MaximumRetainedMemoryBytes}}
	for _, check := range checks {
		if check.limit != 0 && check.value > check.limit {
			return retrievalmodel.NewError(retrievalmodel.ReasonQueryResourceLimitExceeded, "execute search profile", check.name+" was exceeded", nil)
		}
	}
	return nil
}

func (s *RetrievalService) ExecuteSearchProfile(ctx context.Context, req *clientv1.ExecuteSearchProfileRequest) (*clientv1.ExecuteSearchProfileResponse, error) {
	started := time.Now()
	if err := s.requireSearchProfiles(); err != nil {
		return nil, err
	}
	scope, principal, err := s.authorizeProfile(ctx, req.GetScope(), "search.profile.execute")
	if err != nil {
		return nil, err
	}
	pageSize, err := retrievalPageSize(req.GetPageSize())
	if err != nil {
		return nil, err
	}
	selection, err := s.resolveReadSelection(ctx, principal.PrincipalID, scope, req.GetReadContext(), true)
	if err != nil {
		return nil, err
	}
	if len(req.GetPageToken()) != 0 {
		return s.executeSearchProfileContinuation(ctx, req, scope, principal, pageSize, selection)
	}
	if strings.TrimSpace(req.GetRetrievalRequestId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "retrieval_request_id is required")
	}
	root, version, _, err := s.profiles.ResolveActiveVersion(ctx, profileservice.Scope(scope), profilemodel.ProfileID(strings.TrimSpace(req.GetSearchProfileId())), profilemodel.VersionID(strings.TrimSpace(req.GetSearchProfileVersionId())), selection.revision)
	if err != nil {
		return nil, structured.SearchProfile(err)
	}
	parameters, err := bindProfileParameters(version, req.GetParameters())
	if err != nil {
		return nil, profileParameterError(err)
	}
	limits, err := effectiveProfileLimits(version.ExecutionLimits, req.GetExecutionLimits())
	if err != nil {
		return nil, profileParameterError(err)
	}
	if err := validateEffectiveProfilePlan(version, limits); err != nil {
		return nil, profileParameterError(err)
	}
	deadline := limits.MaximumExecutionTime
	if deadline > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, deadline)
		defer cancel()
	}
	executed, security, err := s.executeResolvedProfile(ctx, scope, principal, selection, version, parameters, nil, limits, req.GetRetrievalRequestId(), started)
	if err != nil {
		return nil, err
	}
	binding, err := profileContinuationBinding(scope, principal, root, version, executed.Evidence.ServedRevision, security, selection.expireTime)
	if err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	delivered := pageSize
	if int(delivered) > len(executed.Results) {
		delivered = uint32(len(executed.Results))
	}
	response := executeProfileResultToProto(root, version, retrievalmodel.ExecuteResult{Results: executed.Results[:delivered], Evidence: executed.Evidence, Statistics: executed.Statistics})
	cursor, err := s.continuation.RetainMaterializedOrder(ctx, binding, executed, delivered, defaultRetrievalLease)
	if err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	if cursor != nil {
		response.NextPage = &clientv1.RetrievalCursorEvidence{Token: cursor.Token, ExpireTime: timestamppb.New(cursor.ExpireTime)}
	}
	s.observeRetrievalSuccess(executed)
	return response, nil
}

func (s *RetrievalService) executeResolvedProfile(ctx context.Context, scope indexservice.Scope, principal principalIdentity, selection retrievalReadSelection, version profilemodel.Version, parameters map[string]boundProfileParameter, explicitEligible map[string][]retrievalmodel.EntityRef, limits profilemodel.ExecutionLimits, requestID string, started time.Time) (retrievalmodel.ExecuteResult, retrievalmodel.SecurityBinding, error) {
	tracker := newProfileExecutionTracker(limits)
	queryExecution := s.queries.NewExecution()
	outcomes := map[string]profilePathOutcome{}
	degraded := map[string]bool{}
	servedRevision := selection.revision
	for _, path := range orderedProfilePaths(version.RetrievalPaths) {
		eligible, eligibleErr := profileEligibleEntities(path, outcomes)
		if eligibleErr != nil {
			if path.FailurePolicy == profilemodel.PathFailureAllowDegradation && version.Policy.PartialResults == retrievalmodel.PartialResultsAllow {
				degraded[path.ID] = true
				continue
			}
			return retrievalmodel.ExecuteResult{}, retrievalmodel.SecurityBinding{}, requiredProfilePathError()
		}
		if explicit := explicitEligible[path.ID]; len(explicit) != 0 {
			eligible = intersectProfileEligible(eligible, explicit)
		}
		outcome, pathErr := s.executeProfilePath(ctx, scope, principal, selection.revision, version, path, parameters, eligible, limits, tracker, queryExecution, requestID)
		if pathErr != nil {
			if path.FailurePolicy == profilemodel.PathFailureAllowDegradation && version.Policy.PartialResults == retrievalmodel.PartialResultsAllow && degradableProfilePathError(pathErr) {
				degraded[path.ID] = true
				continue
			}
			return retrievalmodel.ExecuteResult{}, retrievalmodel.SecurityBinding{}, structured.Retrieval(pathErr, nil)
		}
		if servedRevision == 0 {
			servedRevision = outcome.result.Evidence.ServedRevision
		}
		if servedRevision == 0 || outcome.result.Evidence.ServedRevision != servedRevision {
			return retrievalmodel.ExecuteResult{}, retrievalmodel.SecurityBinding{}, structured.Retrieval(retrievalmodel.NewError(retrievalmodel.ReasonSnapshotExpired, "execute search profile", "profile paths did not bind one data snapshot", nil), nil)
		}
		outcomes[path.ID] = outcome
	}
	if len(outcomes) == 0 {
		return retrievalmodel.ExecuteResult{}, retrievalmodel.SecurityBinding{}, requiredProfilePathError()
	}
	traversals, err := s.executeProfileTraversals(ctx, scope, principal, requestID, servedRevision, version, outcomes, tracker)
	if err != nil {
		return retrievalmodel.ExecuteResult{}, retrievalmodel.SecurityBinding{}, structured.Retrieval(err, nil)
	}
	paths := map[string][]profileexecution.Candidate{}
	for id, outcome := range outcomes {
		paths[id] = outcome.candidates
	}
	executionVersion := version
	if limits.MaximumOutputRows != 0 && uint64(executionVersion.Fusion.ResultLimit) > limits.MaximumOutputRows {
		executionVersion.Fusion.ResultLimit = uint32(limits.MaximumOutputRows)
	}
	results, err := profileexecution.ProjectAndFuse(profileexecution.Input{Version: executionVersion, Paths: paths, Traversals: traversals, DegradedPaths: degraded})
	if err != nil {
		return retrievalmodel.ExecuteResult{}, retrievalmodel.SecurityBinding{}, structured.Retrieval(err, nil)
	}
	evidence, statistics, security, err := aggregateProfileExecution(version, outcomes, servedRevision, tracker)
	statistics.Elapsed = time.Since(started)
	if err != nil {
		return retrievalmodel.ExecuteResult{}, retrievalmodel.SecurityBinding{}, structured.Retrieval(err, nil)
	}
	for _, outcome := range outcomes {
		if err := s.retrieval.RecheckSecurityBinding(ctx, outcome.security); err != nil {
			return retrievalmodel.ExecuteResult{}, retrievalmodel.SecurityBinding{}, structured.Retrieval(err, nil)
		}
	}
	if err := selection.recheck(ctx); err != nil {
		return retrievalmodel.ExecuteResult{}, retrievalmodel.SecurityBinding{}, structured.Retrieval(retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "finalize search profile", "authorization changed during execution", err), nil)
	}
	return retrievalmodel.ExecuteResult{Results: results, Evidence: evidence, Statistics: statistics}, security, nil
}

func (s *RetrievalService) executeSearchProfileContinuation(ctx context.Context, req *clientv1.ExecuteSearchProfileRequest, scope indexservice.Scope, principal principalIdentity, pageSize uint32, selection retrievalReadSelection) (*clientv1.ExecuteSearchProfileResponse, error) {
	binding, err := s.continuation.InspectBinding(ctx, req.GetPageToken())
	if err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	if binding.Scope != scope || binding.PrincipalID != principal.PrincipalID || binding.AuthSessionID != principal.AuthSessionID || binding.AccessPathID != strings.TrimSpace(req.GetSearchProfileId()) || binding.IndexVersionID != strings.TrimSpace(req.GetSearchProfileVersionId()) && strings.TrimSpace(req.GetSearchProfileVersionId()) != "" {
		return nil, structured.Retrieval(retrievalmodel.NewError(retrievalmodel.ReasonCursorExpired, "open search profile cursor", "cursor does not belong to this profile request", nil), nil)
	}
	if selection.revision != 0 && selection.revision != binding.DataRevision || selection.minimum != 0 && binding.DataRevision < selection.minimum {
		return nil, structured.Retrieval(retrievalmodel.NewError(retrievalmodel.ReasonCursorExpired, "open search profile cursor", "cursor snapshot does not match the selected read context", nil), nil)
	}
	if err := s.retrieval.RecheckSecurityBinding(ctx, binding.Security); err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	page, err := s.continuation.PageMaterializedOrder(ctx, binding, req.GetPageToken(), pageSize)
	if err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	return materializedProfilePageToProto(binding.AccessPathID, binding.IndexVersionID, scope.DomainID, page), nil
}

func (s *RetrievalService) executeProfilePath(ctx context.Context, scope indexservice.Scope, principal principalIdentity, requestedRevision uint64, version profilemodel.Version, path profilemodel.RetrievalPath, parameters map[string]boundProfileParameter, eligible []retrievalmodel.EntityRef, limits profilemodel.ExecutionLimits, tracker *profileExecutionTracker, queryExecution *retrievalservice.QueryEmbeddingExecution, requestID string) (profilePathOutcome, error) {
	if path.Lexical != nil {
		if s.lexical == nil {
			return profilePathOutcome{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "execute profile lexical path", "native lexical retrieval is unavailable", nil)
		}
		query, ok := parameters[path.Lexical.QueryParameter]
		if !ok {
			return profilePathOutcome{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "execute profile lexical path", "required query parameter is missing", nil)
		}
		expression := query.lexical
		if expression == nil {
			text, ok := query.scalar.(string)
			if !ok {
				return profilePathOutcome{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "execute profile lexical path", "query parameter is not text", nil)
			}
			source, err := lexicalparser.ParseSource(text)
			if err != nil {
				return profilePathOutcome{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse profile lexical path", "lexical query is invalid", err)
			}
			expression, err = lexicalSourceExpression(source)
			if err != nil {
				return profilePathOutcome{}, err
			}
		}
		executed, err := s.lexical.ExecuteLexical(ctx, retrievalservice.LexicalExecuteRequest{Scope: scope, PrincipalID: principal.PrincipalID, AuthSessionID: principal.AuthSessionID, RequestedRevision: requestedRevision, IndexID: path.Lexical.IndexID, IndexVersionID: path.Lexical.IndexVersionID, Expression: expression, Ranking: path.Lexical.Ranking, ProjectionIDs: append([]string(nil), path.Lexical.ProjectionIDs...), EligibleEntities: eligible, Limit: path.Lexical.CandidateLimit, MinimumScore: path.Lexical.MinimumScore, Policy: version.Policy, ExecutionBudget: &retrievalservice.LexicalExecutionBudget{MaximumTermExpansions: remaining(limits.MaximumTermExpansions, tracker.termExpansions), MaximumPostingsDecoded: remaining(limits.MaximumPostingsOrIndexEntries, tracker.indexEntries), MaximumCandidatesExamined: remaining(limits.MaximumCandidatesExamined, tracker.candidates)}})
		if err != nil {
			return profilePathOutcome{}, err
		}
		if err := tracker.chargePath(executed.Result); err != nil {
			return profilePathOutcome{}, err
		}
		return profilePathOutcome{candidates: profileCandidates(executed.Result), result: executed.Result, security: executed.Security}, nil
	}
	vector := path.Vector
	parameterName := vector.QueryTextParameter
	if parameterName == "" {
		parameterName = vector.QueryVectorParameter
	}
	parameter, ok := parameters[parameterName]
	if !ok {
		return profilePathOutcome{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "execute profile vector path", "required query parameter is missing", nil)
	}
	base := retrievalservice.ExecuteRequest{Scope: scope, PrincipalID: principal.PrincipalID, AuthSessionID: principal.AuthSessionID, DataRevision: requestedRevision, IndexID: vector.IndexID, IndexVersionID: vector.IndexVersionID, EmbeddingTypeID: vector.EmbeddingTypeID, EligibleEntities: eligible, Limit: vector.CandidateLimit, MinimumScore: vector.MinimumScore, Policy: version.Policy, ExecutionBudget: &retrievalmodel.ExecutionBudget{MaximumCandidatesExamined: remaining(limits.MaximumCandidatesExamined, tracker.candidates), MaximumVectorsScored: remaining(limits.MaximumVectorsScored, tracker.vectors), MaximumAuthoritativeVectorBytes: remaining(limits.MaximumRetainedMemoryBytes, tracker.vectorBytes)}}
	revision, security, err := s.retrieval.CaptureSecurityBinding(ctx, base)
	if err != nil {
		return profilePathOutcome{}, err
	}
	if requestedRevision != 0 && revision != requestedRevision {
		return profilePathOutcome{}, retrievalmodel.NewError(retrievalmodel.ReasonSnapshotExpired, "bind profile vector path", "vector path snapshot changed", nil)
	}
	base.DataRevision = revision
	input := retrievalservice.QueryEmbeddingInput{Scope: scope, DataRevision: revision, PrincipalID: principal.PrincipalID, Security: security, RetrievalRequestID: requestID + ":" + path.ID, BudgetContextID: requestID, EmbeddingTypeID: vector.EmbeddingTypeID}
	if vector.QueryTextParameter != "" {
		text, ok := parameter.scalar.(string)
		if !ok {
			return profilePathOutcome{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "execute profile vector path", "query parameter is not text", nil)
		}
		input.QueryText = text
		input.EmbeddingDefinitionVersionID = definitionmodel.VersionID(vector.EmbeddingDefinitionVersionID)
		input.InferenceProfileVersionID = vector.InferenceProfileVersionID
	} else {
		if parameter.vectorTypeID != vector.EmbeddingTypeID {
			return profilePathOutcome{}, retrievalmodel.NewError(retrievalmodel.ReasonEmbeddingTypeIncompatible, "execute profile vector path", "typed vector type does not match profile path", nil)
		}
		input.TypedVectorFloat32LE = append([]byte(nil), parameter.vector...)
	}
	query, err := queryExecution.ResolveQueryEmbedding(ctx, input)
	if err != nil {
		return profilePathOutcome{}, err
	}
	base.EmbeddingTypeID = string(query.EmbeddingType.ID)
	base.QueryVectorFloat32LE = query.VectorFloat32LE
	result, err := s.retrieval.ExecuteExact(ctx, base)
	if err != nil {
		return profilePathOutcome{}, err
	}
	if err := tracker.chargePath(result); err != nil {
		return profilePathOutcome{}, err
	}
	return profilePathOutcome{candidates: profileCandidates(result), result: result, security: security}, nil
}

func profileCandidates(result retrievalmodel.ExecuteResult) []profileexecution.Candidate {
	out := make([]profileexecution.Candidate, 0, len(result.Results))
	for _, value := range result.Results {
		candidate := profileexecution.Candidate{Entity: value.Entity, Score: value.Score, Rank: value.Rank, Freshness: value.Freshness, LexicalEvidence: cloneProfileLexical(value.LexicalEvidence)}
		if len(value.Evidence) != 0 {
			copy := value.Evidence[0]
			candidate.VectorEvidence = &copy
		}
		out = append(out, candidate)
	}
	return out
}
func cloneProfileLexical(value *retrievalmodel.LexicalEvidence) *retrievalmodel.LexicalEvidence {
	if value == nil {
		return nil
	}
	copy := *value
	copy.MatchedLexicalFields = append([]string(nil), value.MatchedLexicalFields...)
	return &copy
}
func profileEligibleEntities(path profilemodel.RetrievalPath, outcomes map[string]profilePathOutcome) ([]retrievalmodel.EntityRef, error) {
	if path.Stage != profilemodel.PathStageRefinement {
		return nil, nil
	}
	by := map[string]retrievalmodel.EntityRef{}
	for _, input := range path.InputPathIDs {
		outcome, ok := outcomes[input]
		if !ok {
			return nil, fmt.Errorf("refinement input unavailable")
		}
		for _, candidate := range outcome.candidates {
			by[candidate.Entity.Key()] = candidate.Entity
		}
	}
	out := make([]retrievalmodel.EntityRef, 0, len(by))
	for _, value := range by {
		out = append(out, value)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key() < out[j].Key() })
	return out, nil
}
func intersectProfileEligible(current, explicit []retrievalmodel.EntityRef) []retrievalmodel.EntityRef {
	if len(current) == 0 {
		return append([]retrievalmodel.EntityRef(nil), explicit...)
	}
	allowed := map[string]struct{}{}
	for _, entity := range explicit {
		allowed[entity.Key()] = struct{}{}
	}
	out := make([]retrievalmodel.EntityRef, 0, len(current))
	for _, entity := range current {
		if _, ok := allowed[entity.Key()]; ok {
			out = append(out, entity)
		}
	}
	return out
}

func orderedProfilePaths(values []profilemodel.RetrievalPath) []profilemodel.RetrievalPath {
	remainingPaths := append([]profilemodel.RetrievalPath(nil), values...)
	out := make([]profilemodel.RetrievalPath, 0, len(values))
	done := map[string]bool{}
	for len(remainingPaths) > 0 {
		advanced := false
		next := remainingPaths[:0]
		for _, path := range remainingPaths {
			ready := true
			for _, input := range path.InputPathIDs {
				if !done[input] {
					ready = false
					break
				}
			}
			if ready {
				out = append(out, path)
				done[path.ID] = true
				advanced = true
			} else {
				next = append(next, path)
			}
		}
		if !advanced {
			return values
		}
		remainingPaths = next
	}
	return out
}
func remaining(limit, used uint64) uint64 {
	if limit <= used {
		return 1
	}
	return limit - used
}
func degradableProfilePathError(err error) bool {
	var typed *retrievalmodel.Error
	if !errors.As(err, &typed) {
		return false
	}
	switch typed.Reason {
	case retrievalmodel.ReasonIndexNotReady, retrievalmodel.ReasonIndexGenerationLost, retrievalmodel.ReasonIndexCoverageUnavailable, retrievalmodel.ReasonIndexWaitTimeout, retrievalmodel.ReasonMissingDerivedData, retrievalmodel.ReasonInferenceProviderUnavailable, retrievalmodel.ReasonInferenceProviderRateLimited, retrievalmodel.ReasonInferenceProviderTimeout, retrievalmodel.ReasonInferenceBudgetExhausted:
		return true
	default:
		return false
	}
}

func requiredProfilePathError() error {
	return structured.Error(codes.FailedPrecondition, "SEARCH_PROFILE_REQUIRED_PATH_FAILED", "required search profile path failed", commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, &commonv1.MycelErrorDetail{Retrieval: &commonv1.RetrievalErrorDetail{}})
}

func aggregateProfileExecution(version profilemodel.Version, outcomes map[string]profilePathOutcome, revision uint64, tracker *profileExecutionTracker) (retrievalmodel.ReadEvidence, retrievalmodel.ExecutionStatistics, retrievalmodel.SecurityBinding, error) {
	var evidence retrievalmodel.ReadEvidence
	var security retrievalmodel.SecurityBinding
	first := true
	pathIDs := make([]string, 0, len(outcomes))
	for pathID := range outcomes {
		pathIDs = append(pathIDs, pathID)
	}
	sort.Strings(pathIDs)
	for _, pathID := range pathIDs {
		outcome := outcomes[pathID]
		if first {
			evidence = outcome.result.Evidence
			evidence.AccessPaths = nil
			security = outcome.security
			first = false
		} else if outcome.result.Evidence.AuthorizationRevision != evidence.AuthorizationRevision || outcome.result.Evidence.SecurityPopulationVersionID != evidence.SecurityPopulationVersionID {
			return retrievalmodel.ReadEvidence{}, retrievalmodel.ExecutionStatistics{}, retrievalmodel.SecurityBinding{}, retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "aggregate search profile", "path security bindings differ", nil)
		}
		for _, path := range outcome.result.Evidence.AccessPaths {
			path.PathID = pathID
			evidence.AccessPaths = append(evidence.AccessPaths, path)
		}
	}
	evidence.ServedRevision = revision
	evidence.RequestedPolicy = version.Policy
	evidence.AchievedPolicy = version.Policy
	statistics := retrievalmodel.ExecutionStatistics{CandidatesExamined: tracker.candidates, VectorsScored: tracker.vectors, AuthoritativeVectorBytesRead: tracker.vectorBytes, RetainedMemoryBytes: tracker.retained, PostingsDecoded: tracker.indexEntries, TermExpansions: tracker.termExpansions}
	return evidence, statistics, security, nil
}
func profileContinuationBinding(scope indexservice.Scope, principal principalIdentity, root profilemodel.Profile, version profilemodel.Version, revision uint64, security retrievalmodel.SecurityBinding, expire time.Time) (retrievalservice.ContinuationBinding, error) {
	raw, err := json.Marshal(struct{ ProfileID, VersionID, Fingerprint string }{string(root.ID), string(version.ID), version.StructuralFingerprint})
	if err != nil {
		return retrievalservice.ContinuationBinding{}, err
	}
	digest := sha256.Sum256(raw)
	return retrievalservice.ContinuationBinding{Scope: scope, PrincipalID: principal.PrincipalID, AuthSessionID: principal.AuthSessionID, DataRevision: revision, Security: security, RequestDigest: hex.EncodeToString(digest[:]), IndexVersionID: string(version.ID), AccessPathID: string(root.ID), RankingDigest: hex.EncodeToString(digest[:]), PlanDigest: hex.EncodeToString(digest[:]), SnapshotExpireTime: expire}, nil
}

func bindProfileParameters(version profilemodel.Version, values map[string]*clientv1.SearchProfileParameterValue) (map[string]boundProfileParameter, error) {
	definitions := map[string]profilemodel.ParameterDefinition{}
	for _, definition := range version.Parameters {
		definitions[definition.Name] = definition
	}
	for name := range values {
		if _, ok := definitions[name]; !ok {
			return nil, fmt.Errorf("unknown parameter %q", name)
		}
	}
	out := map[string]boundProfileParameter{}
	total := 0
	for name, definition := range definitions {
		raw, ok := values[name]
		if !ok || raw == nil {
			if definition.DefaultValue != nil {
				out[name] = boundProfileParameter{scalar: catalogParameterValue(*definition.DefaultValue)}
				continue
			}
			if definition.Required {
				return nil, fmt.Errorf("required parameter %q is missing", name)
			}
			continue
		}
		bound, size, err := bindProfileParameter(definition, raw)
		if err != nil {
			return nil, fmt.Errorf("parameter %q: %w", name, err)
		}
		total += size
		if total > maximumSearchProfileParameterBytes {
			return nil, fmt.Errorf("parameter data exceeds accepted bound")
		}
		out[name] = bound
	}
	return out, nil
}
func bindProfileParameter(definition profilemodel.ParameterDefinition, value *clientv1.SearchProfileParameterValue) (boundProfileParameter, int, error) {
	if vector := value.GetTypedVector(); vector != nil {
		if definition.ValueType != "TYPED_VECTOR" {
			return boundProfileParameter{}, 0, fmt.Errorf("typed vector is not accepted")
		}
		if strings.TrimSpace(vector.GetEmbeddingTypeId()) != definition.EmbeddingTypeID || len(vector.GetVectorFloat32Le()) == 0 || len(vector.GetVectorFloat32Le())%4 != 0 {
			return boundProfileParameter{}, 0, fmt.Errorf("typed vector contract is invalid")
		}
		return boundProfileParameter{vectorTypeID: strings.TrimSpace(vector.GetEmbeddingTypeId()), vector: append([]byte(nil), vector.GetVectorFloat32Le()...)}, len(vector.GetVectorFloat32Le()), nil
	}
	scalar := value.GetScalarOrStructured()
	if scalar == nil {
		return boundProfileParameter{}, 0, fmt.Errorf("parameter value is required")
	}
	mapped, size, err := scalarProfileValue(definition, scalar)
	return boundProfileParameter{scalar: mapped}, size, err
}
func scalarProfileValue(definition profilemodel.ParameterDefinition, value *structpb.Value) (any, int, error) {
	switch definition.ValueType {
	case "STRING":
		text, ok := value.Kind.(*structpb.Value_StringValue)
		if !ok {
			return nil, 0, fmt.Errorf("string is required")
		}
		if definition.MaximumLength != 0 && uint32(utf8.RuneCountInString(text.StringValue)) > definition.MaximumLength {
			return nil, 0, fmt.Errorf("string exceeds maximum_length")
		}
		return text.StringValue, len(text.StringValue), validateAllowed(definition, text.StringValue)
	case "INTEGER":
		number, ok := value.Kind.(*structpb.Value_NumberValue)
		if !ok || math.Trunc(number.NumberValue) != number.NumberValue || number.NumberValue > math.MaxInt64 || number.NumberValue < math.MinInt64 {
			return nil, 0, fmt.Errorf("integer is required")
		}
		integer := int64(number.NumberValue)
		if definition.MinimumNumber != 0 && float64(integer) < definition.MinimumNumber || definition.MaximumNumber != 0 && float64(integer) > definition.MaximumNumber {
			return nil, 0, fmt.Errorf("integer is outside accepted range")
		}
		return integer, 8, validateAllowed(definition, integer)
	case "NUMBER":
		number, ok := value.Kind.(*structpb.Value_NumberValue)
		if !ok || math.IsNaN(number.NumberValue) || math.IsInf(number.NumberValue, 0) {
			return nil, 0, fmt.Errorf("finite number is required")
		}
		if definition.MinimumNumber != 0 && number.NumberValue < definition.MinimumNumber || definition.MaximumNumber != 0 && number.NumberValue > definition.MaximumNumber {
			return nil, 0, fmt.Errorf("number is outside accepted range")
		}
		return number.NumberValue, 8, validateAllowed(definition, number.NumberValue)
	case "BOOLEAN":
		boolean, ok := value.Kind.(*structpb.Value_BoolValue)
		if !ok {
			return nil, 0, fmt.Errorf("boolean is required")
		}
		return boolean.BoolValue, 1, validateAllowed(definition, boolean.BoolValue)
	case "STRING_LIST":
		list, ok := value.Kind.(*structpb.Value_ListValue)
		if !ok {
			return nil, 0, fmt.Errorf("string list is required")
		}
		out := make([]string, 0, len(list.ListValue.GetValues()))
		size := 0
		for _, item := range list.ListValue.GetValues() {
			text, ok := item.Kind.(*structpb.Value_StringValue)
			if !ok {
				return nil, 0, fmt.Errorf("string list contains non-string value")
			}
			out = append(out, text.StringValue)
			size += len(text.StringValue)
		}
		return out, size, validateAllowed(definition, out)
	default:
		return nil, 0, fmt.Errorf("scalar value is not accepted")
	}
}
func validateAllowed(definition profilemodel.ParameterDefinition, value any) error {
	if len(definition.AllowedValues) == 0 {
		return nil
	}
	raw, _ := json.Marshal(value)
	for _, allowed := range definition.AllowedValues {
		candidate, _ := json.Marshal(catalogParameterValue(allowed))
		if string(raw) == string(candidate) {
			return nil
		}
	}
	return fmt.Errorf("value is not allowed")
}
func catalogParameterValue(value catalogmodel.ParameterValue) any {
	switch value.Kind {
	case catalogmodel.ParameterString:
		return value.String
	case catalogmodel.ParameterInteger:
		return value.Integer
	case catalogmodel.ParameterNumber:
		return value.Number
	case catalogmodel.ParameterBoolean:
		return value.Boolean
	case catalogmodel.ParameterStringList:
		return append([]string(nil), value.StringList...)
	default:
		return nil
	}
}
func profileParameterError(err error) error {
	return structured.Error(codes.InvalidArgument, "SEARCH_PROFILE_PARAMETER_INVALID", "search profile parameters are invalid", commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, &commonv1.MycelErrorDetail{})
}

func validateEffectiveProfilePlan(version profilemodel.Version, limits profilemodel.ExecutionLimits) error {
	if uint64(len(version.RetrievalPaths)) > limits.MaximumRetrievalPaths {
		return fmt.Errorf("maximum_retrieval_paths is below the immutable profile path count")
	}
	for _, traversal := range version.GraphTraversals {
		if traversal.MaximumDepth > limits.MaximumTraversalDepth {
			return fmt.Errorf("maximum_traversal_depth is below an immutable profile traversal")
		}
	}
	return nil
}

func effectiveProfileLimits(profile profilemodel.ExecutionLimits, caller *commonv1.RetrievalExecutionLimits) (profilemodel.ExecutionLimits, error) {
	out := profile
	if caller == nil {
		return out, nil
	}
	checks64 := []struct {
		name   string
		value  *uint64
		target *uint64
	}{{"maximum_retrieval_paths", caller.MaximumRetrievalPaths, &out.MaximumRetrievalPaths}, {"maximum_term_expansions", caller.MaximumTermExpansions, &out.MaximumTermExpansions}, {"maximum_postings_or_index_entries", caller.MaximumPostingsOrIndexEntries, &out.MaximumPostingsOrIndexEntries}, {"maximum_candidates_examined", caller.MaximumCandidatesExamined, &out.MaximumCandidatesExamined}, {"maximum_vectors_scored", caller.MaximumVectorsScored, &out.MaximumVectorsScored}, {"maximum_graph_start_nodes", caller.MaximumGraphStartNodes, &out.MaximumGraphStartNodes}, {"maximum_nodes_loaded", caller.MaximumNodesLoaded, &out.MaximumNodesLoaded}, {"maximum_edges_loaded", caller.MaximumEdgesLoaded, &out.MaximumEdgesLoaded}, {"maximum_adjacency_calls", caller.MaximumAdjacencyCalls, &out.MaximumAdjacencyCalls}, {"maximum_intermediate_rows", caller.MaximumIntermediateRows, &out.MaximumIntermediateRows}, {"maximum_output_rows", caller.MaximumOutputRows, &out.MaximumOutputRows}, {"maximum_retained_memory_bytes", caller.MaximumRetainedMemoryBytes, &out.MaximumRetainedMemoryBytes}}
	for _, check := range checks64 {
		if check.value != nil {
			if *check.value == 0 || *check.value > *check.target {
				return profilemodel.ExecutionLimits{}, fmt.Errorf("%s may only lower the profile limit", check.name)
			}
			*check.target = *check.value
		}
	}
	if caller.MaximumParallelWorkers != nil {
		if *caller.MaximumParallelWorkers == 0 || *caller.MaximumParallelWorkers > out.MaximumParallelWorkers {
			return profilemodel.ExecutionLimits{}, fmt.Errorf("maximum_parallel_workers may only lower the profile limit")
		}
		out.MaximumParallelWorkers = *caller.MaximumParallelWorkers
	}
	if caller.MaximumTraversalDepth != nil {
		if *caller.MaximumTraversalDepth == 0 || *caller.MaximumTraversalDepth > out.MaximumTraversalDepth {
			return profilemodel.ExecutionLimits{}, fmt.Errorf("maximum_traversal_depth may only lower the profile limit")
		}
		out.MaximumTraversalDepth = *caller.MaximumTraversalDepth
	}
	if caller.MaximumExecutionTime != nil {
		if err := caller.MaximumExecutionTime.CheckValid(); err != nil {
			return profilemodel.ExecutionLimits{}, err
		}
		duration := caller.MaximumExecutionTime.AsDuration()
		if duration <= 0 || duration > out.MaximumExecutionTime {
			return profilemodel.ExecutionLimits{}, fmt.Errorf("maximum_execution_time may only lower the profile limit")
		}
		out.MaximumExecutionTime = duration
	}
	return out, nil
}

func (s *RetrievalService) resolveQuerySearchProfile(ctx context.Context, tx sessionmodel.GraphTransaction, profileID, versionID string) (profilemodel.Version, error) {
	if err := s.requireSearchProfiles(); err != nil {
		return profilemodel.Version{}, err
	}
	scope, principal, err := s.authorizeProfile(ctx, &commonv1.ResourceScope{SpaceId: tx.SpaceID, DomainId: tx.DomainID}, "search.profile.execute")
	if err != nil {
		return profilemodel.Version{}, err
	}
	if scope.SpaceID != tx.SpaceID || scope.DomainID != tx.DomainID || principal.PrincipalID != tx.PrincipalID || principal.AuthSessionID != tx.AuthSessionID {
		return profilemodel.Version{}, status.Error(codes.PermissionDenied, "query profile security context does not match the transaction")
	}
	_, version, _, err := s.profiles.ResolveActiveVersion(ctx, profileservice.Scope(scope), profilemodel.ProfileID(strings.TrimSpace(profileID)), profilemodel.VersionID(strings.TrimSpace(versionID)), uint64(tx.BaseRevision))
	if err != nil {
		return profilemodel.Version{}, structured.SearchProfile(err)
	}
	return version, nil
}

func (s *RetrievalService) requireSearchProfiles() error {
	if s == nil || s.profiles == nil || s.profileGraph == nil {
		return status.Error(codes.Unimplemented, "search profiles are unavailable")
	}
	return nil
}
func (s *RetrievalService) authorizeProfile(ctx context.Context, requested *commonv1.ResourceScope, capability string) (indexservice.Scope, principalIdentity, error) {
	scope, principal, err := s.authorize(ctx, requested, capability)
	if err != nil {
		return indexservice.Scope{}, principalIdentity{}, err
	}
	if err := s.spaces.AuthorizeDomainCapability(ctx, principal.PrincipalID, scope.SpaceID, scope.DomainID, principalservice.CanonicalCapability("graph.read")); err != nil {
		return indexservice.Scope{}, principalIdentity{}, status.Error(codes.PermissionDenied, "search profile graph visibility is not authorized")
	}
	return scope, principal, nil
}

func executeProfileResultToProto(root profilemodel.Profile, version profilemodel.Version, value retrievalmodel.ExecuteResult) *clientv1.ExecuteSearchProfileResponse {
	direct := executeResultToProto(root.DomainID, value)
	return &clientv1.ExecuteSearchProfileResponse{Results: direct.Results, ReadEvidence: direct.ReadEvidence, ExecutionStatistics: direct.ExecutionStatistics, SearchProfileId: string(root.ID), SearchProfileVersionId: string(version.ID)}
}
func materializedProfilePageToProto(profileID, versionID, domainID string, page retrievalservice.MaterializedPage) *clientv1.ExecuteSearchProfileResponse {
	direct := materializedPageToProto(domainID, page)
	return &clientv1.ExecuteSearchProfileResponse{Results: direct.Results, ReadEvidence: direct.ReadEvidence, ExecutionStatistics: direct.ExecutionStatistics, NextPage: direct.NextPage, SearchProfileId: profileID, SearchProfileVersionId: versionID}
}
