// Package runtime connects typed retrieval execution to Phase 8 lexical
// acquisition, analyzer binding, exact DAAT search, and bounded plan evidence.
package runtime

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalsecurity "github.com/myceldb/mycel/internal/retrieval/security"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	lexicalacquisition "github.com/myceldb/mycel/internal/search/lexical/acquisition"
	lexicalexecution "github.com/myceldb/mycel/internal/search/lexical/execution"
	lexicalranking "github.com/myceldb/mycel/internal/search/lexical/ranking"
	lexicalreadview "github.com/myceldb/mycel/internal/search/lexical/readview"
)

var ErrUnavailable = errors.New("lexical runtime: unavailable")

type Resolved struct {
	IndexID          indexmodel.IndexID
	IndexVersionID   indexmodel.IndexVersionID
	Acquirer         *lexicalacquisition.Acquirer
	AnalyzerResolver lexicalexecution.AnalyzerResolver
}

type Description struct {
	IndexID          indexmodel.IndexID
	IndexVersionID   indexmodel.IndexVersionID
	AnalyzerBindings []lexicalreadview.AnalyzerBinding
}

type Provider interface {
	Resolve(context.Context, retrievalservice.LexicalExecuteRequest) (Resolved, error)
	Describe(context.Context, retrievalservice.LexicalExecuteRequest) (Description, error)
}

type Runtime struct {
	provider Provider
}

func New(provider Provider) (*Runtime, error) {
	if provider == nil {
		return nil, ErrUnavailable
	}
	return &Runtime{provider: provider}, nil
}

func (r *Runtime) ExecuteLexical(ctx context.Context, request retrievalservice.LexicalExecuteRequest) (retrievalservice.LexicalExecuteResult, error) {
	started := time.Now()
	if err := validateRequest(request); err != nil {
		return retrievalservice.LexicalExecuteResult{}, err
	}
	resolved, err := r.provider.Resolve(ctx, request)
	if err != nil {
		return retrievalservice.LexicalExecuteResult{}, err
	}
	if resolved.Acquirer == nil || resolved.AnalyzerResolver == nil || resolved.IndexID == "" || resolved.IndexVersionID == "" {
		return retrievalservice.LexicalExecuteResult{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "resolve lexical runtime", "lexical serving dependencies are unavailable", ErrUnavailable)
	}
	view, err := resolved.Acquirer.Open(ctx, lexicalacquisition.Request{
		Scope:       retrievalsecurity.Scope{SpaceID: request.Scope.SpaceID, DomainID: request.Scope.DomainID},
		PrincipalID: request.PrincipalID, AuthSessionID: request.AuthSessionID, RequestedRevision: request.RequestedRevision,
		EligibleEntities: append([]retrievalmodel.EntityRef(nil), request.EligibleEntities...), Policy: request.Policy,
	})
	if err != nil {
		return retrievalservice.LexicalExecuteResult{}, err
	}
	defer view.Close()
	var executionBudget *lexicalranking.SearchBudget
	if request.ExecutionBudget != nil {
		executionBudget = &lexicalranking.SearchBudget{
			MaximumTermExpansions:    request.ExecutionBudget.MaximumTermExpansions,
			MaximumPostingsDecoded:   request.ExecutionBudget.MaximumPostingsDecoded,
			MaximumDocumentsExamined: request.ExecutionBudget.MaximumCandidatesExamined,
			MaximumDocumentsScored:   request.ExecutionBudget.MaximumCandidatesExamined,
		}
	}
	response, err := lexicalexecution.Execute(ctx, view, resolved.AnalyzerResolver, lexicalexecution.Request{
		Expression: request.Expression, Ranking: request.Ranking, EligibleEntities: request.EligibleEntities,
		ProjectionIDs: request.ProjectionIDs, Limit: request.Limit, MinimumScore: request.MinimumScore,
		Strategy: lexicalranking.SearchStrategyDAATAuto, Budget: executionBudget,
	})
	if err != nil {
		return retrievalservice.LexicalExecuteResult{}, normalizeExecutionError(err)
	}
	securityContext, err := view.SecurityContext()
	if err != nil {
		return retrievalservice.LexicalExecuteResult{}, err
	}
	security, err := securityBinding(request, securityContext)
	if err != nil {
		return retrievalservice.LexicalExecuteResult{}, err
	}
	evidence := response.Search.Evidence
	fallback := retrievalmodel.FallbackNone
	if evidence.CoverageProof.FallbackDocuments != 0 {
		fallback = retrievalmodel.FallbackAuthorizedExactScan
	} else if evidence.CoverageProof.QueryLocalDocuments != 0 {
		fallback = retrievalmodel.FallbackPendingExactScan
	}
	rankingAlgorithm := request.Ranking.Algorithm
	if rankingAlgorithm == "" {
		rankingAlgorithm = indexmodel.LexicalRankingBM25
	}
	results := make([]retrievalmodel.SearchResult, 0, len(response.Search.Results))
	for index, result := range response.Search.Results {
		entity := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKind(result.Document.OwnerKind), ID: result.Document.OwnerID}.Normalize()
		if err := entity.Validate(); err != nil {
			return retrievalservice.LexicalExecuteResult{}, retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "publish lexical result", "indexed lexical owner identity is invalid", err)
		}
		results = append(results, retrievalmodel.SearchResult{
			Entity: entity, Score: result.Score, Rank: uint32(index + 1), Freshness: derivedmodel.FreshnessCurrent,
			LexicalEvidence: &retrievalmodel.LexicalEvidence{
				DocumentID: result.Document.DocumentID, ProjectionID: result.Document.ProjectionID,
				IndexID: resolved.IndexID, IndexVersionID: resolved.IndexVersionID, IndexGenerationID: indexmodel.IndexGenerationID(evidence.GenerationID),
				RankingAlgorithm: rankingAlgorithm, MatchedLexicalFields: append([]string(nil), result.MatchedFields...),
			},
		})
	}
	path := retrievalmodel.PathEvidence{
		PathID: "lexical-native-exact", Kind: retrievalmodel.AccessPathLexical, IndexID: resolved.IndexID, IndexVersionID: resolved.IndexVersionID,
		IndexGenerationID: indexmodel.IndexGenerationID(evidence.GenerationID), BaseRevision: evidence.Revisions.BaseIndexed,
		SearchableRevision: evidence.Revisions.Searchable, DurableRevision: evidence.Revisions.Durable, StatisticsRevision: evidence.Revisions.Statistics,
		Fallback: fallback, QueryLocalLexicalDocuments: evidence.CoverageProof.QueryLocalDocuments,
		LexicalSourceBytesAnalyzed: evidence.CoverageProof.LexicalSourceBytes, LexicalFallbackDocumentsScored: evidence.CoverageProof.FallbackDocuments,
	}
	result := retrievalmodel.ExecuteResult{
		Results: results,
		Evidence: retrievalmodel.ReadEvidence{
			RequestedRevision: evidence.Revisions.Requested, ServedRevision: evidence.Revisions.Served, VisibleRevision: evidence.Revisions.Visible,
			AuthorizationRevision: security.AuthorizationRevision, SecurityPopulationID: security.SecurityPopulationID,
			SecurityPopulationVersionID: security.SecurityPopulationVersionID, RequestedPolicy: request.Policy, AchievedPolicy: evidence.Policy,
			AccessPaths: []retrievalmodel.PathEvidence{path},
		},
		Statistics: retrievalmodel.ExecutionStatistics{
			CandidatesExamined: response.Search.Work.DocumentsExamined, LexicalDocumentsAnalyzed: evidence.CoverageProof.QueryLocalDocuments,
			LexicalSourceBytesRead: evidence.CoverageProof.LexicalSourceBytes, PostingsDecoded: response.Search.Work.PostingsDecoded,
			TermExpansions: response.BindingWork.TokensProduced, Elapsed: time.Since(started),
		},
	}
	return retrievalservice.LexicalExecuteResult{Result: result, Security: security}, nil
}

func (r *Runtime) ExplainLexical(ctx context.Context, request retrievalservice.LexicalExecuteRequest) (retrievalservice.LexicalExplainResult, error) {
	if err := validateRequest(request); err != nil {
		return retrievalservice.LexicalExplainResult{}, err
	}
	description, err := r.provider.Describe(ctx, request)
	if err != nil {
		return retrievalservice.LexicalExplainResult{}, err
	}
	if description.IndexID == "" || description.IndexVersionID == "" || len(description.AnalyzerBindings) == 0 {
		return retrievalservice.LexicalExplainResult{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "explain lexical retrieval", "lexical index description is unavailable", ErrUnavailable)
	}
	fields := make(map[string]struct{}, len(description.AnalyzerBindings))
	for _, binding := range description.AnalyzerBindings {
		fields[binding.LexicalFieldID] = struct{}{}
	}
	operators := make([]retrievalservice.LexicalPlanOperator, 0)
	root, err := explainExpression(request.Expression, fields, &operators, 0)
	if err != nil {
		return retrievalservice.LexicalExplainResult{}, err
	}
	scoreID := fmt.Sprintf("lexical-score-%d", len(operators)+1)
	operators = append(operators, retrievalservice.LexicalPlanOperator{ID: scoreID, Kind: retrievalservice.LexicalOperatorScore, InputIDs: []string{root}})
	topID := fmt.Sprintf("top-k-%d", len(operators)+1)
	operators = append(operators, retrievalservice.LexicalPlanOperator{ID: topID, Kind: retrievalservice.LexicalOperatorTopK, InputIDs: []string{scoreID}})
	ranking := request.Ranking
	if ranking.Algorithm == "" {
		ranking.Algorithm = indexmodel.LexicalRankingBM25
	}
	fallback := retrievalmodel.FallbackNone
	if request.Policy.Coverage == retrievalmodel.CoverageSnapshotComplete {
		fallback = retrievalmodel.FallbackPendingExactScan
	}
	return retrievalservice.LexicalExplainResult{
		Operators: operators, RequestedPolicy: request.Policy, PlannedFallback: fallback,
		ResolvedIndexID: description.IndexID, ResolvedIndexVersionID: description.IndexVersionID, ResolvedRanking: ranking,
	}, nil
}

func validateRequest(request retrievalservice.LexicalExecuteRequest) error {
	if strings.TrimSpace(request.Scope.SpaceID) == "" || strings.TrimSpace(request.Scope.DomainID) == "" || strings.TrimSpace(request.PrincipalID) == "" || request.Expression == nil || request.Limit == 0 || request.Limit > 100_000 {
		return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "validate lexical retrieval", "scope, principal, expression, and a bounded limit are required", nil)
	}
	policy, budget, err := request.Policy.Resolve(nil)
	if err != nil {
		return err
	}
	if policy.Accuracy == retrievalmodel.AccuracyApproximate {
		return retrievalmodel.NewError(retrievalmodel.ReasonRetrievalAccuracyUnsupported, "validate lexical retrieval", "lexical execution supports exact accuracy only", nil)
	}
	_ = budget
	return nil
}

func securityBinding(request retrievalservice.LexicalExecuteRequest, value lexicalreadview.SecurityContext) (retrievalmodel.SecurityBinding, error) {
	class := indexmodel.SecurityPopulationFineGrained
	switch value.PopulationMode {
	case lexicalreadview.PopulationHomogeneous:
		class = indexmodel.SecurityPopulationHomogeneous
	case lexicalreadview.PopulationMixed:
		class = indexmodel.SecurityPopulationMixed
	}
	binding := retrievalmodel.SecurityBinding{
		PrincipalID: request.PrincipalID, AuthSessionID: request.AuthSessionID, SpaceID: request.Scope.SpaceID, DomainID: request.Scope.DomainID,
		AuthorizationRevision: string(value.AuthorizationRevision), SecurityPopulationID: indexmodel.SecurityPopulationID(value.SecurityPopulationID),
		SecurityPopulationVersionID: indexmodel.SecurityPopulationVersionID(value.SecurityPopulationVersionID), MembershipPolicyFingerprint: value.MembershipPolicyFingerprint, Class: class,
	}
	if err := binding.Validate(); err != nil {
		return retrievalmodel.SecurityBinding{}, retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "bind lexical security", "lexical read view returned invalid security evidence", err)
	}
	return binding, nil
}

func explainExpression(expression *lexicalexecution.Expression, fields map[string]struct{}, operators *[]retrievalservice.LexicalPlanOperator, depth int) (string, error) {
	if expression == nil || depth > lexicalranking.MaximumExpressionDepth || len(*operators) >= lexicalranking.MaximumExpressionNodes {
		return "", retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "explain lexical expression", "lexical expression exceeds its accepted bound", nil)
	}
	properties := map[string]string{}
	var kind retrievalservice.LexicalPlanOperatorKind
	var children []*lexicalexecution.Expression
	switch expression.Kind {
	case lexicalexecution.ExpressionTerm, lexicalexecution.ExpressionKeyword:
		kind = retrievalservice.LexicalOperatorTermScan
	case lexicalexecution.ExpressionPhrase:
		kind = retrievalservice.LexicalOperatorPhraseMatch
	case lexicalexecution.ExpressionAnd:
		kind = retrievalservice.LexicalOperatorPostingIntersect
		children = expression.Children
	case lexicalexecution.ExpressionOr:
		kind = retrievalservice.LexicalOperatorPostingUnion
		children = expression.Children
	case lexicalexecution.ExpressionNot:
		kind = retrievalservice.LexicalOperatorPostingDifference
		children = expression.Children
	case lexicalexecution.ExpressionField:
		kind = retrievalservice.LexicalOperatorDictionaryScan
		children = expression.Children
	default:
		return "", retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "explain lexical expression", "lexical expression kind is unsupported", nil)
	}
	if expression.Kind == lexicalexecution.ExpressionField || expression.Kind == lexicalexecution.ExpressionKeyword {
		fieldID := strings.ToLower(strings.TrimSpace(expression.LexicalFieldID))
		if _, ok := fields[fieldID]; !ok {
			return "", retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "explain lexical expression", "lexical field is not in the immutable index membership", nil)
		}
		properties["lexical_field_id"] = fieldID
	}
	inputIDs := make([]string, 0, len(children))
	for _, child := range children {
		input, err := explainExpression(child, fields, operators, depth+1)
		if err != nil {
			return "", err
		}
		inputIDs = append(inputIDs, input)
	}
	id := fmt.Sprintf("lexical-op-%d", len(*operators)+1)
	*operators = append(*operators, retrievalservice.LexicalPlanOperator{ID: id, Kind: kind, InputIDs: inputIDs, Properties: properties})
	return id, nil
}

func normalizeExecutionError(err error) error {
	var resourceLimit *lexicalranking.ResourceLimitError
	switch {
	case errors.Is(err, lexicalexecution.ErrInvalidExpression), errors.Is(err, lexicalranking.ErrInvalidExpression), errors.Is(err, lexicalranking.ErrInvalidRanking):
		return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "execute lexical retrieval", "lexical expression or ranking is invalid", err)
	case errors.Is(err, lexicalexecution.ErrAnalyzerUnavailable):
		return retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "execute lexical retrieval", "required search analyzer is unavailable", err)
	case errors.Is(err, lexicalexecution.ErrAnalyzerIncompatible), errors.Is(err, lexicalranking.ErrIncompatibleCorpus):
		return retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "execute lexical retrieval", "lexical analyzer or corpus binding is incompatible", err)
	case errors.Is(err, lexicalexecution.ErrExpressionLimit):
		return retrievalmodel.NewError(retrievalmodel.ReasonQueryResourceLimitExceeded, "execute lexical retrieval", "lexical expression expansion exceeds the accepted bound", err)
	case errors.As(err, &resourceLimit):
		return retrievalmodel.NewError(retrievalmodel.ReasonQueryResourceLimitExceeded, "execute lexical retrieval", "lexical execution budget was exceeded", err)
	default:
		return err
	}
}

var _ retrievalservice.LexicalRuntime = (*Runtime)(nil)
