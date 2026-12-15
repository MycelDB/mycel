package client

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	queryengine "github.com/myceldb/mycel/internal/query/engine"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	lexicalparser "github.com/myceldb/mycel/internal/search/lexical/parser"
)

type defaultRetrievalQueryResolver interface {
	retrievalQueryResolver
	ResolveDefaultManagedQueryContract(context.Context, indexservice.Scope, definitionmodel.VersionID) (retrievalservice.ManagedQueryEmbeddingContract, error)
}

type queryRetrievalReader struct {
	retrieval exactRetrievalExecutor
	lexical   lexicalRetrievalExecutor
	queries   defaultRetrievalQueryResolver
	indexes   retrievalIndexCatalog
	profiles  *RetrievalService
}

// NewQueryRetrievalReader adapts the qualified retrieval runtime to the query
// engine's consumer-owned direct SEARCH port.
func NewQueryRetrievalReader(retrieval exactRetrievalExecutor, queries retrievalQueryResolver, indexes retrievalIndexCatalog, profiles *RetrievalService) queryengine.RetrievalReader {
	resolvedQueries, ok := queries.(defaultRetrievalQueryResolver)
	if retrieval == nil || !ok || indexes == nil {
		return nil
	}
	reader := &queryRetrievalReader{retrieval: retrieval, queries: resolvedQueries, indexes: indexes, profiles: profiles}
	reader.lexical, _ = retrieval.(lexicalRetrievalExecutor)
	return reader
}

func (r *queryRetrievalReader) ExecuteRetrieval(ctx context.Context, request queryengine.RetrievalRequest) (queryengine.RetrievalBatch, error) {
	if r == nil {
		return queryengine.RetrievalBatch{}, errors.New("query retrieval runtime is unavailable")
	}
	if request.Transaction.Mode != "read_only" {
		return queryengine.RetrievalBatch{}, transactionLocalRetrievalError()
	}
	if request.Transaction.BaseRevision <= 0 || request.Limit == 0 {
		return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "execute query retrieval", "snapshot revision and retrieval limit are required", nil)
	}
	scope := indexservice.Scope{SpaceID: request.Transaction.SpaceID, DomainID: request.Transaction.DomainID}
	switch request.Kind {
	case queryengine.RetrievalKindLexical:
		return r.executeLexical(ctx, scope, request)
	case queryengine.RetrievalKindVector:
		return r.executeVector(ctx, scope, request)
	default:
		return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "execute query retrieval", "retrieval kind is unsupported", nil)
	}
}

func (r *queryRetrievalReader) ExecuteProfile(ctx context.Context, request queryengine.ProfileRetrievalRequest) (queryengine.RetrievalBatch, error) {
	if r == nil || r.profiles == nil {
		return queryengine.RetrievalBatch{}, errors.New("query profile runtime is unavailable")
	}
	if request.Transaction.Mode != "read_only" {
		return queryengine.RetrievalBatch{}, transactionLocalRetrievalError()
	}
	parameters := make(map[string]*clientv1.SearchProfileParameterValue, len(request.Parameters))
	for name, value := range request.Parameters {
		if value.Kind == querylogical.ValueTypedVector {
			if value.TypedVector == nil {
				return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "execute query profile", "typed vector parameter is missing", nil)
			}
			parameters[name] = &clientv1.SearchProfileParameterValue{Value: &clientv1.SearchProfileParameterValue_TypedVector{TypedVector: &clientv1.TypedQueryVector{EmbeddingTypeId: value.TypedVector.EmbeddingTypeID, VectorFloat32Le: append([]byte(nil), value.TypedVector.Float32LE...)}}}
		} else {
			parameters[name] = &clientv1.SearchProfileParameterValue{Value: &clientv1.SearchProfileParameterValue_ScalarOrStructured{ScalarOrStructured: protoNeutralValue(value)}}
		}
	}
	limits := &commonv1.RetrievalExecutionLimits{MaximumRetrievalPaths: u64ptr(request.MaximumRetrievalPaths), MaximumTermExpansions: u64ptr(request.MaximumTermExpansions), MaximumPostingsOrIndexEntries: u64ptr(request.MaximumIndexEntries), MaximumCandidatesExamined: u64ptr(request.MaximumCandidates), MaximumVectorsScored: u64ptr(request.MaximumVectorsScored), MaximumGraphStartNodes: u64ptr(request.MaximumGraphStartNodes), MaximumNodesLoaded: u64ptr(request.MaximumNodesLoaded), MaximumEdgesLoaded: u64ptr(request.MaximumEdgesLoaded), MaximumAdjacencyCalls: u64ptr(request.MaximumAdjacencyCalls), MaximumIntermediateRows: u64ptr(request.MaximumIntermediateRows), MaximumOutputRows: u64ptr(request.MaximumOutputRows), MaximumRetainedMemoryBytes: u64ptr(request.MaximumRetainedMemory), MaximumTraversalDepth: u32ptr(request.MaximumTraversalDepth)}
	profileRequest := &clientv1.ExecuteSearchProfileRequest{Scope: &commonv1.ResourceScope{SpaceId: request.Transaction.SpaceID, DomainId: request.Transaction.DomainID}, ReadContext: &commonv1.ReadContext{Selector: &commonv1.ReadContext_ReadOnlyTransactionId{ReadOnlyTransactionId: request.Transaction.ID}}, SearchProfileId: request.ProfileID, SearchProfileVersionId: request.ProfileVersionID, Parameters: parameters, RetrievalRequestId: "gql-profile-" + uuid.NewString(), PageSize: request.PageSize, ExecutionLimits: limits}
	response, err := r.profiles.ExecuteSearchProfile(ctx, profileRequest)
	if err != nil {
		return queryengine.RetrievalBatch{}, err
	}
	var recheckToken []byte
	if response.GetNextPage() != nil {
		recheckToken = append([]byte(nil), response.GetNextPage().GetToken()...)
	}
	for pages := 0; response.GetNextPage() != nil && len(response.GetNextPage().GetToken()) != 0 && pages < 4096; pages++ {
		if request.MaximumOutputRows != 0 && uint64(len(response.Results)) >= request.MaximumOutputRows {
			break
		}
		profileRequest.PageToken = append(profileRequest.PageToken[:0], response.GetNextPage().GetToken()...)
		profileRequest.Parameters = nil
		profileRequest.ExecutionLimits = nil
		next, nextErr := r.profiles.ExecuteSearchProfile(ctx, profileRequest)
		if nextErr != nil {
			return queryengine.RetrievalBatch{}, nextErr
		}
		response.Results = append(response.Results, next.GetResults()...)
		response.NextPage = next.GetNextPage()
	}
	if response.GetNextPage() != nil && len(response.GetNextPage().GetToken()) != 0 && (request.MaximumOutputRows == 0 || uint64(len(response.Results)) < request.MaximumOutputRows) {
		return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonQueryResourceLimitExceeded, "execute query profile", "profile continuation page limit was exceeded", nil)
	}
	batch := queryProfileRetrievalBatch(response)
	batch.Recheck = func(recheckCtx context.Context) error {
		if len(recheckToken) != 0 {
			_, err := r.profiles.ExecuteSearchProfile(recheckCtx, &clientv1.ExecuteSearchProfileRequest{Scope: profileRequest.Scope, ReadContext: profileRequest.ReadContext, SearchProfileId: request.ProfileID, SearchProfileVersionId: request.ProfileVersionID, PageSize: 1, PageToken: recheckToken})
			return err
		}
		_, err := r.profiles.resolveQuerySearchProfile(recheckCtx, request.Transaction, request.ProfileID, request.ProfileVersionID)
		return err
	}
	return batch, nil
}

func u64ptr(value uint64) *uint64 {
	if value == 0 {
		return nil
	}
	return &value
}
func u32ptr(value uint32) *uint32 {
	if value == 0 {
		return nil
	}
	return &value
}

func queryProfileRetrievalBatch(response *clientv1.ExecuteSearchProfileResponse) queryengine.RetrievalBatch {
	batch := queryengine.RetrievalBatch{Candidates: make([]queryengine.RetrievalCandidate, 0, len(response.GetResults()))}
	for _, item := range response.GetResults() {
		candidate := queryengine.RetrievalCandidate{EntityKind: strings.ToLower(strings.TrimPrefix(item.GetEntity().GetEntityKind().String(), "ENTITY_KIND_")), EntityID: item.GetEntity().GetEntityId(), Score: item.GetScore(), Rank: item.GetRank(), Evidence: queryengine.RetrievalEvidence{ProfileID: response.GetSearchProfileId(), ProfileVersionID: response.GetSearchProfileVersionId()}}
		for _, path := range item.GetPathEvidence() {
			candidate.Evidence.Paths = append(candidate.Evidence.Paths, queryProfilePathEvidence(path))
		}
		if len(item.GetPathEvidence()) != 0 {
			path := item.GetPathEvidence()[0]
			candidate.Evidence.PathID = path.GetPathId()
			if path.GetVectorEvidence() != nil {
				candidate.Evidence.Kind = queryengine.RetrievalKindVector
				candidate.Evidence.Vector = queryVectorEvidence(path.GetVectorEvidence())
			} else if path.GetLexicalEvidence() != nil {
				candidate.Evidence.Kind = queryengine.RetrievalKindLexical
				candidate.Evidence.Lexical = queryLexicalEvidence(path.GetLexicalEvidence())
			}
		}
		if fusion := item.GetFusionEvidence(); fusion != nil {
			candidate.Evidence.Fusion = &queryengine.ProfileFusionEvidence{Algorithm: strings.TrimPrefix(fusion.GetAlgorithm().String(), "COMPOSED_RETRIEVAL_FUSION_ALGORITHM_"), ReciprocalRankConstant: fusion.GetReciprocalRankConstant(), ContributingPathIDs: append([]string(nil), fusion.GetContributingPathIds()...)}
		}
		batch.Candidates = append(batch.Candidates, candidate)
	}
	stats := response.GetExecutionStatistics()
	batch.Work = queryengine.RetrievalWork{RetrievalPaths: stats.GetRetrievalPathsExecuted(), CandidatesExamined: stats.GetCandidatesExamined(), IndexEntriesExamined: stats.GetPostingsDecoded(), VectorsScored: stats.GetVectorsScored(), AuthoritativeVectorBytes: stats.GetAuthoritativeVectorBytesRead(), RetainedMemoryBytes: stats.GetRetainedMemoryBytes(), GraphEntitiesExamined: stats.GetGraphEntitiesExamined(), GraphEdgesExamined: stats.GetGraphEdgesExamined(), ProjectedCandidates: stats.GetProjectedCandidates(), FusedCandidates: stats.GetFusedCandidates()}
	return batch
}

func queryProfilePathEvidence(value *clientv1.RetrievalResultPathEvidence) queryengine.ProfileResultPathEvidence {
	out := queryengine.ProfileResultPathEvidence{PathID: value.GetPathId(), OriginalRank: value.GetOriginalRank(), RawScore: value.GetRawScore(), ReciprocalRankContribution: value.GetReciprocalRankContribution(), Degraded: value.GetDegraded(), Vector: queryVectorEvidence(value.GetVectorEvidence()), Lexical: queryLexicalEvidence(value.GetLexicalEvidence())}
	if source := value.GetSourceEntity(); source != nil {
		out.SourceEntityKind = strings.ToLower(strings.TrimPrefix(source.GetEntityKind().String(), "ENTITY_KIND_"))
		out.SourceEntityID = source.GetEntityId()
	}
	for _, graph := range value.GetGraphEvidence() {
		out.Graph = append(out.Graph, queryengine.ProfileGraphEvidence{TraversalID: graph.GetTraversalId(), Role: strings.TrimPrefix(graph.GetRole().String(), "COMPOSED_RETRIEVAL_GRAPH_ROLE_"), EdgeTypeID: graph.GetEdgeTypeId(), Depth: graph.GetDepth()})
	}
	return out
}

func queryVectorEvidence(value *clientv1.VectorRetrievalEvidence) *queryengine.VectorRetrievalEvidence {
	if value == nil {
		return nil
	}
	return &queryengine.VectorRetrievalEvidence{EmbeddingID: value.GetEmbeddingId(), EmbeddingSetID: value.GetEmbeddingSetId(), EmbeddingDefinitionVersionID: value.GetEmbeddingDefinitionVersionId(), IndexID: value.GetIndexId(), IndexVersionID: value.GetIndexVersionId(), IndexGenerationID: value.GetIndexGenerationId(), Metric: strings.TrimPrefix(value.GetMetric().String(), "VECTOR_METRIC_"), RawMetricValue: value.GetRawMetricValue(), RawMetricOrientation: strings.TrimPrefix(value.GetRawMetricOrientation().String(), "METRIC_ORIENTATION_")}
}
func queryLexicalEvidence(value *clientv1.LexicalRetrievalEvidence) *queryengine.LexicalRetrievalEvidence {
	if value == nil {
		return nil
	}
	return &queryengine.LexicalRetrievalEvidence{DocumentID: value.GetLexicalDocumentId(), ProjectionID: value.GetProjectionId(), IndexID: value.GetIndexId(), IndexVersionID: value.GetIndexVersionId(), IndexGenerationID: value.GetIndexGenerationId(), RankingAlgorithm: strings.TrimPrefix(value.GetRankingAlgorithm().String(), "LEXICAL_RANKING_ALGORITHM_"), MatchedLexicalFieldIDs: append([]string(nil), value.GetMatchedLexicalFieldIds()...)}
}

func (r *queryRetrievalReader) executeLexical(ctx context.Context, scope indexservice.Scope, request queryengine.RetrievalRequest) (queryengine.RetrievalBatch, error) {
	if r.lexical == nil || request.InputKind != queryengine.RetrievalInputText {
		return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "execute query lexical retrieval", "native lexical retrieval is unavailable", nil)
	}
	source, err := lexicalparser.ParseSource(request.QueryText)
	if err != nil {
		return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse query lexical retrieval", "lexical query text is invalid", err)
	}
	expression, err := lexicalSourceExpression(source)
	if err != nil {
		return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse query lexical retrieval", "lexical query expression is invalid", err)
	}
	policy := retrievalmodel.RetrievalPolicy{Freshness: retrievalmodel.FreshnessCurrentOnly, Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact, PartialResults: retrievalmodel.PartialResultsDisallow}
	executed, err := r.lexical.ExecuteLexical(ctx, retrievalservice.LexicalExecuteRequest{
		Scope: scope, PrincipalID: request.Transaction.PrincipalID, AuthSessionID: request.Transaction.AuthSessionID,
		RequestedRevision: uint64(request.Transaction.BaseRevision), IndexID: indexmodel.IndexID(request.IndexID), IndexVersionID: indexmodel.IndexVersionID(request.IndexVersionID),
		Expression: expression, Ranking: indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25}, Limit: request.Limit, Policy: policy,
		ExecutionBudget: &retrievalservice.LexicalExecutionBudget{MaximumTermExpansions: request.MaximumTermExpansions, MaximumPostingsDecoded: request.MaximumIndexEntries, MaximumCandidatesExamined: request.MaximumCandidates},
	})
	if err != nil {
		return queryengine.RetrievalBatch{}, err
	}
	if err := r.retrieval.RecheckSecurityBinding(ctx, executed.Security); err != nil {
		return queryengine.RetrievalBatch{}, err
	}
	batch := queryRetrievalBatch(executed.Result)
	batch.Recheck = func(recheckCtx context.Context) error {
		return r.retrieval.RecheckSecurityBinding(recheckCtx, executed.Security)
	}
	return batch, nil
}

func (r *queryRetrievalReader) executeVector(ctx context.Context, scope indexservice.Scope, request queryengine.RetrievalRequest) (queryengine.RetrievalBatch, error) {
	revision := uint64(request.Transaction.BaseRevision)
	index, _, err := r.indexes.GetIndex(ctx, scope, indexmodel.IndexID(strings.TrimSpace(request.IndexID)), revision)
	if err != nil {
		return queryengine.RetrievalBatch{}, err
	}
	versionID := indexmodel.IndexVersionID(strings.TrimSpace(request.IndexVersionID))
	if versionID == "" {
		versionID = index.ActiveVersionID
	}
	if versionID == "" {
		return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "resolve query vector index", "index has no active immutable version", nil)
	}
	version, _, err := r.indexes.GetVersion(ctx, scope, versionID, revision)
	if err != nil {
		return queryengine.RetrievalBatch{}, err
	}
	if version.IndexID != index.ID || version.Kind != indexmodel.KindVector {
		return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "resolve query vector index", "selected index version is not vector-compatible", nil)
	}
	base := retrievalservice.ExecuteRequest{
		Scope: scope, PrincipalID: request.Transaction.PrincipalID, AuthSessionID: request.Transaction.AuthSessionID, DataRevision: revision,
		IndexID: index.ID, IndexVersionID: versionID, EmbeddingTypeID: version.VectorConfiguration.EmbeddingTypeID, Limit: request.Limit,
		Policy:          retrievalmodel.RetrievalPolicy{Freshness: retrievalmodel.FreshnessCurrentOnly, Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact, PartialResults: retrievalmodel.PartialResultsDisallow},
		ExecutionBudget: &retrievalmodel.ExecutionBudget{MaximumCandidatesExamined: request.MaximumCandidates, MaximumVectorsScored: request.MaximumVectorsScored, MaximumAuthoritativeVectorBytes: request.MaximumVectorBytes},
	}
	boundRevision, security, err := r.retrieval.CaptureSecurityBinding(ctx, base)
	if err != nil {
		return queryengine.RetrievalBatch{}, err
	}
	if boundRevision != revision {
		return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonSnapshotExpired, "bind query vector retrieval", "retrieval snapshot changed during binding", nil)
	}
	queryInput := retrievalservice.QueryEmbeddingInput{
		Scope: scope, DataRevision: revision, PrincipalID: request.Transaction.PrincipalID, Security: security,
		RetrievalRequestID: "gql-search-" + request.Transaction.ID, BudgetContextID: "gql-search-" + request.Transaction.ID,
	}
	switch request.InputKind {
	case queryengine.RetrievalInputVector:
		queryInput.EmbeddingTypeID = request.EmbeddingTypeID
		queryInput.TypedVectorFloat32LE = append([]byte(nil), request.VectorFloat32LE...)
	case queryengine.RetrievalInputText:
		if len(version.Membership.EmbeddingDefinitionVersionIDs) != 1 {
			return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonInferenceRouteIncompatible, "resolve query vector text", "vector text SEARCH requires exactly one immutable embedding definition in the selected index version", nil)
		}
		definitionVersionID := definitionmodel.VersionID(version.Membership.EmbeddingDefinitionVersionIDs[0])
		contract, err := r.queries.ResolveDefaultManagedQueryContract(ctx, scope, definitionVersionID)
		if err != nil {
			return queryengine.RetrievalBatch{}, err
		}
		if string(contract.Type.ID) != version.VectorConfiguration.EmbeddingTypeID {
			return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonEmbeddingTypeIncompatible, "resolve query vector text", "query inference type does not match the selected index version", nil)
		}
		queryInput.QueryText = request.QueryText
		queryInput.EmbeddingDefinitionVersionID = definitionVersionID
		queryInput.InferenceProfileVersionID = contract.Definition.QueryInferenceProfileVersionID
	default:
		return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "execute query vector retrieval", "vector input kind is unsupported", nil)
	}
	queryResult, err := r.queries.NewExecution().ResolveQueryEmbedding(ctx, queryInput)
	if err != nil {
		return queryengine.RetrievalBatch{}, err
	}
	base.EmbeddingTypeID = string(queryResult.EmbeddingType.ID)
	base.QueryVectorFloat32LE = queryResult.VectorFloat32LE
	result, err := r.retrieval.ExecuteExact(ctx, base)
	if err != nil {
		return queryengine.RetrievalBatch{}, err
	}
	if err := r.retrieval.RecheckSecurityBinding(ctx, security); err != nil {
		return queryengine.RetrievalBatch{}, err
	}
	batch := queryRetrievalBatch(result)
	batch.Recheck = func(recheckCtx context.Context) error {
		return r.retrieval.RecheckSecurityBinding(recheckCtx, security)
	}
	return batch, nil
}

func queryRetrievalBatch(result retrievalmodel.ExecuteResult) queryengine.RetrievalBatch {
	batch := queryengine.RetrievalBatch{Candidates: make([]queryengine.RetrievalCandidate, 0, len(result.Results))}
	pathID := ""
	kind := queryengine.RetrievalKind("")
	if len(result.Evidence.AccessPaths) != 0 {
		pathID = result.Evidence.AccessPaths[0].PathID
		if result.Evidence.AccessPaths[0].Kind == retrievalmodel.AccessPathLexical {
			kind = queryengine.RetrievalKindLexical
		} else if result.Evidence.AccessPaths[0].Kind == retrievalmodel.AccessPathVector {
			kind = queryengine.RetrievalKindVector
		}
	}
	for _, item := range result.Results {
		candidate := queryengine.RetrievalCandidate{EntityKind: string(item.Entity.Kind), EntityID: item.Entity.ID, Score: item.Score, Rank: item.Rank, Evidence: queryengine.RetrievalEvidence{PathID: pathID, Kind: kind}}
		if len(item.Evidence) != 0 {
			value := item.Evidence[0]
			candidate.Evidence.Vector = &queryengine.VectorRetrievalEvidence{
				EmbeddingID: value.EmbeddingID, EmbeddingSetID: value.SetID, EmbeddingDefinitionVersionID: value.DefinitionVersionID,
				IndexID: string(value.IndexID), IndexVersionID: string(value.IndexVersionID), IndexGenerationID: string(value.IndexGenerationID),
				Metric: string(value.Metric), RawMetricValue: value.RawMetricValue, RawMetricOrientation: string(value.RawMetricOrientation),
			}
		}
		if item.LexicalEvidence != nil {
			value := item.LexicalEvidence
			candidate.Evidence.Lexical = &queryengine.LexicalRetrievalEvidence{
				DocumentID: value.DocumentID, ProjectionID: value.ProjectionID, IndexID: string(value.IndexID), IndexVersionID: string(value.IndexVersionID),
				IndexGenerationID: string(value.IndexGenerationID), RankingAlgorithm: string(value.RankingAlgorithm), MatchedLexicalFieldIDs: append([]string(nil), value.MatchedLexicalFields...),
			}
		}
		batch.Candidates = append(batch.Candidates, candidate)
	}
	batch.Work = queryengine.RetrievalWork{
		RetrievalPaths: 1, TermExpansions: result.Statistics.TermExpansions,
		CandidatesExamined: result.Statistics.CandidatesExamined, IndexEntriesExamined: result.Statistics.PostingsDecoded,
		VectorsScored: result.Statistics.VectorsScored, AuthoritativeVectorBytes: result.Statistics.AuthoritativeVectorBytesRead,
		RetainedMemoryBytes: result.Statistics.RetainedMemoryBytes,
	}
	return batch
}

func queryRetrievalError(operation string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", operation, err)
}
