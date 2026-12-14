package service

import (
	"context"
	"errors"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	lexicalexecution "github.com/myceldb/mycel/internal/search/lexical/execution"
)

type LexicalExecutionBudget struct {
	MaximumTermExpansions     uint64
	MaximumPostingsDecoded    uint64
	MaximumCandidatesExamined uint64
}

type LexicalExecuteRequest struct {
	Scope             indexservice.Scope
	PrincipalID       string
	AuthSessionID     string
	RequestedRevision uint64
	IndexID           indexmodel.IndexID
	IndexVersionID    indexmodel.IndexVersionID
	Expression        *lexicalexecution.Expression
	Ranking           indexmodel.LexicalRankingConfiguration
	ProjectionIDs     []string
	EligibleEntities  []retrievalmodel.EntityRef
	Limit             uint32
	MinimumScore      *float64
	Policy            retrievalmodel.RetrievalPolicy
	ExecutionBudget   *LexicalExecutionBudget
}

type LexicalExecuteResult struct {
	Result   retrievalmodel.ExecuteResult
	Security retrievalmodel.SecurityBinding
}

type LexicalPlanOperatorKind string

const (
	LexicalOperatorTermScan          LexicalPlanOperatorKind = "LEXICAL_TERM_SCAN"
	LexicalOperatorDictionaryScan    LexicalPlanOperatorKind = "LEXICAL_DICTIONARY_SCAN"
	LexicalOperatorPostingIntersect  LexicalPlanOperatorKind = "LEXICAL_POSTING_INTERSECT"
	LexicalOperatorPostingUnion      LexicalPlanOperatorKind = "LEXICAL_POSTING_UNION"
	LexicalOperatorPostingDifference LexicalPlanOperatorKind = "LEXICAL_POSTING_DIFFERENCE"
	LexicalOperatorPhraseMatch       LexicalPlanOperatorKind = "LEXICAL_PHRASE_MATCH"
	LexicalOperatorScore             LexicalPlanOperatorKind = "LEXICAL_SCORE"
	LexicalOperatorDeltaScan         LexicalPlanOperatorKind = "LEXICAL_DELTA_SCAN"
	LexicalOperatorTopK              LexicalPlanOperatorKind = "TOP_K"
)

type LexicalPlanOperator struct {
	ID         string
	Kind       LexicalPlanOperatorKind
	InputIDs   []string
	Properties map[string]string
}

type LexicalExplainResult struct {
	Operators              []LexicalPlanOperator
	RequestedPolicy        retrievalmodel.RetrievalPolicy
	PlannedFallback        retrievalmodel.Fallback
	ResolvedIndexID        indexmodel.IndexID
	ResolvedIndexVersionID indexmodel.IndexVersionID
	ResolvedRanking        indexmodel.LexicalRankingConfiguration
}

type LexicalRuntime interface {
	ExecuteLexical(context.Context, LexicalExecuteRequest) (LexicalExecuteResult, error)
	ExplainLexical(context.Context, LexicalExecuteRequest) (LexicalExplainResult, error)
}

// ConfigureLexicalRuntime installs the qualified native lexical runtime during
// daemon composition. It is deliberately separate from New so Phase 8 cutover
// can remain an explicit serving decision and existing vector-only embeddings
// continue to fail closed with INDEX_NOT_READY.
func (m *Module) ConfigureLexicalRuntime(runtime LexicalRuntime) error {
	if m == nil || runtime == nil {
		return errors.New("retrieval service: lexical runtime is required")
	}
	m.lexicalMu.Lock()
	defer m.lexicalMu.Unlock()
	if m.lexical != nil {
		return errors.New("retrieval service: lexical runtime is already configured")
	}
	m.lexical = runtime
	return nil
}

func (m *Module) ExecuteLexical(ctx context.Context, request LexicalExecuteRequest) (LexicalExecuteResult, error) {
	if m == nil {
		return LexicalExecuteResult{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "open lexical retrieval", "native lexical serving is unavailable", nil)
	}
	m.lexicalMu.RLock()
	runtime := m.lexical
	m.lexicalMu.RUnlock()
	if runtime == nil {
		return LexicalExecuteResult{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "open lexical retrieval", "native lexical serving is not enabled", nil)
	}
	return runtime.ExecuteLexical(ctx, request)
}

func (m *Module) ExplainLexical(ctx context.Context, request LexicalExecuteRequest) (LexicalExplainResult, error) {
	if m == nil {
		return LexicalExplainResult{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "explain lexical retrieval", "native lexical serving is unavailable", nil)
	}
	m.lexicalMu.RLock()
	runtime := m.lexical
	m.lexicalMu.RUnlock()
	if runtime == nil {
		return LexicalExplainResult{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "explain lexical retrieval", "native lexical serving is not enabled", nil)
	}
	return runtime.ExplainLexical(ctx, request)
}
