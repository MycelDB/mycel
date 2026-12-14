package client

import (
	"context"
	"errors"
	"fmt"
	"strings"

	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	queryengine "github.com/myceldb/mycel/internal/query/engine"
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
}

// NewQueryRetrievalReader adapts the qualified retrieval runtime to the query
// engine's consumer-owned direct SEARCH port.
func NewQueryRetrievalReader(retrieval exactRetrievalExecutor, queries retrievalQueryResolver, indexes retrievalIndexCatalog) queryengine.RetrievalReader {
	resolvedQueries, ok := queries.(defaultRetrievalQueryResolver)
	if retrieval == nil || !ok || indexes == nil {
		return nil
	}
	reader := &queryRetrievalReader{retrieval: retrieval, queries: resolvedQueries, indexes: indexes}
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

func (r *queryRetrievalReader) executeLexical(ctx context.Context, scope indexservice.Scope, request queryengine.RetrievalRequest) (queryengine.RetrievalBatch, error) {
	if r.lexical == nil || request.InputKind != queryengine.RetrievalInputText {
		return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "execute query lexical retrieval", "native lexical retrieval is unavailable", nil)
	}
	source, err := lexicalparser.ParseSource(request.QueryText)
	if err != nil {
		return queryengine.RetrievalBatch{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse query lexical retrieval", "lexical query text is invalid", err)
	}
	expression, err := legacySourceExpression(source)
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
