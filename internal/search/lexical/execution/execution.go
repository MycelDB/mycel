// Package execution binds source lexical expressions to immutable search-time
// analyzer contracts and executes exact DAAT search over one acquired read view.
package execution

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	lexicalranking "github.com/myceldb/mycel/internal/search/lexical/ranking"
	lexicalreadview "github.com/myceldb/mycel/internal/search/lexical/readview"
)

var (
	ErrInvalidExpression    = errors.New("lexical execution: invalid expression")
	ErrAnalyzerUnavailable  = errors.New("lexical execution: analyzer unavailable")
	ErrAnalyzerIncompatible = errors.New("lexical execution: analyzer incompatible")
	ErrExpressionLimit      = errors.New("lexical execution: expression limit exceeded")
)

type ExpressionKind string

const (
	ExpressionTerm    ExpressionKind = "TERM"
	ExpressionAnd     ExpressionKind = "AND"
	ExpressionOr      ExpressionKind = "OR"
	ExpressionNot     ExpressionKind = "NOT"
	ExpressionPhrase  ExpressionKind = "PHRASE"
	ExpressionField   ExpressionKind = "FIELD"
	ExpressionKeyword ExpressionKind = "KEYWORD"
)

// Expression is the transport-neutral source form. Values are analyzed only
// after a read view has pinned the exact field/analyzer contract.
type Expression struct {
	Kind           ExpressionKind
	Value          string
	LexicalFieldID string
	Children       []*Expression
}

func Term(value string) *Expression   { return &Expression{Kind: ExpressionTerm, Value: value} }
func Phrase(value string) *Expression { return &Expression{Kind: ExpressionPhrase, Value: value} }
func Keyword(fieldID, value string) *Expression {
	return &Expression{Kind: ExpressionKeyword, LexicalFieldID: fieldID, Value: value}
}
func Field(fieldID string, child *Expression) *Expression {
	return &Expression{Kind: ExpressionField, LexicalFieldID: fieldID, Children: []*Expression{child}}
}
func And(children ...*Expression) *Expression {
	return &Expression{Kind: ExpressionAnd, Children: append([]*Expression(nil), children...)}
}
func Or(children ...*Expression) *Expression {
	return &Expression{Kind: ExpressionOr, Children: append([]*Expression(nil), children...)}
}
func Not(child *Expression) *Expression {
	return &Expression{Kind: ExpressionNot, Children: []*Expression{child}}
}

type AnalyzerResolver interface {
	ResolveAnalyzerVersion(context.Context, analyzercatalog.VersionID) (lexicalanalyzer.CompiledVersion, error)
}

type Request struct {
	Expression       *Expression
	Ranking          indexmodel.LexicalRankingConfiguration
	EligibleEntities []retrievalmodel.EntityRef
	ProjectionIDs    []string
	Limit            uint32
	MinimumScore     *float64
	Strategy         lexicalranking.SearchStrategy
	Budget           *lexicalranking.SearchBudget
}

type BindingWork struct {
	AnalyzerInvocations uint64
	SourceBytesAnalyzed uint64
	TokensProduced      uint64
}

type Response struct {
	Search      lexicalreadview.SearchResponse
	BindingWork BindingWork
}

type binder struct {
	resolver AnalyzerResolver
	bindings []lexicalreadview.AnalyzerBinding
	byField  map[string]lexicalreadview.AnalyzerBinding
	versions map[string]lexicalanalyzer.CompiledVersion
	analyzed map[string][]lexicalanalyzer.PipelineToken
	work     BindingWork
}

type analyzedPosition struct {
	position uint32
	terms    []string
}

func Execute(ctx context.Context, view *lexicalreadview.View, resolver AnalyzerResolver, request Request) (Response, error) {
	if view == nil || resolver == nil || request.Expression == nil || request.Limit == 0 {
		return Response{}, ErrInvalidExpression
	}
	bindings, err := view.AnalyzerBindings()
	if err != nil {
		return Response{}, err
	}
	if len(bindings) == 0 {
		return Response{}, fmt.Errorf("%w: read view has no lexical fields", ErrAnalyzerUnavailable)
	}
	b := &binder{resolver: resolver, bindings: bindings, byField: make(map[string]lexicalreadview.AnalyzerBinding, len(bindings)), versions: make(map[string]lexicalanalyzer.CompiledVersion), analyzed: make(map[string][]lexicalanalyzer.PipelineToken)}
	for _, binding := range bindings {
		b.byField[binding.LexicalFieldID] = binding
	}
	bound, err := b.bind(ctx, request.Expression, nil, 0)
	if err != nil {
		return Response{}, err
	}
	if request.Budget != nil && request.Budget.MaximumTermExpansions != 0 && b.work.TokensProduced > request.Budget.MaximumTermExpansions {
		return Response{}, fmt.Errorf("%w: analyzed term expansions exceed %d", ErrExpressionLimit, request.Budget.MaximumTermExpansions)
	}
	strategy := request.Strategy
	if strategy == "" {
		strategy = lexicalranking.SearchStrategyDAATAuto
	}
	response, err := view.Search(ctx, lexicalreadview.SearchRequest{
		Expression: bound, Ranking: request.Ranking, EligibleEntities: append([]retrievalmodel.EntityRef(nil), request.EligibleEntities...),
		ProjectionIDs: append([]string(nil), request.ProjectionIDs...), Limit: request.Limit, MinimumScore: request.MinimumScore, Strategy: strategy,
		Budget: request.Budget,
	})
	if err != nil {
		return Response{}, err
	}
	return Response{Search: response, BindingWork: b.work}, nil
}

func Bind(ctx context.Context, bindings []lexicalreadview.AnalyzerBinding, resolver AnalyzerResolver, expression *Expression) (*lexicalranking.Expression, BindingWork, error) {
	if resolver == nil || expression == nil || len(bindings) == 0 {
		return nil, BindingWork{}, ErrInvalidExpression
	}
	ordered := append([]lexicalreadview.AnalyzerBinding(nil), bindings...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].LexicalFieldID < ordered[j].LexicalFieldID })
	b := &binder{resolver: resolver, bindings: ordered, byField: make(map[string]lexicalreadview.AnalyzerBinding, len(ordered)), versions: make(map[string]lexicalanalyzer.CompiledVersion), analyzed: make(map[string][]lexicalanalyzer.PipelineToken)}
	for _, binding := range ordered {
		if strings.TrimSpace(binding.LexicalFieldID) == "" {
			return nil, BindingWork{}, ErrAnalyzerIncompatible
		}
		if _, duplicate := b.byField[binding.LexicalFieldID]; duplicate {
			return nil, BindingWork{}, ErrAnalyzerIncompatible
		}
		b.byField[binding.LexicalFieldID] = binding
	}
	bound, err := b.bind(ctx, expression, nil, 0)
	return bound, b.work, err
}

func (b *binder) bind(ctx context.Context, expression *Expression, scope []lexicalreadview.AnalyzerBinding, depth int) (*lexicalranking.Expression, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if expression == nil || depth > lexicalranking.MaximumExpressionDepth {
		return nil, ErrExpressionLimit
	}
	switch expression.Kind {
	case ExpressionTerm:
		if len(expression.Children) != 0 || strings.TrimSpace(expression.Value) == "" {
			return nil, ErrInvalidExpression
		}
		return b.bindTerm(ctx, expression.Value, b.selected(scope), false)
	case ExpressionPhrase:
		if len(expression.Children) != 0 || strings.TrimSpace(expression.Value) == "" {
			return nil, ErrInvalidExpression
		}
		return b.bindPhrase(ctx, expression.Value, b.selected(scope))
	case ExpressionKeyword:
		if len(expression.Children) != 0 || strings.TrimSpace(expression.Value) == "" {
			return nil, ErrInvalidExpression
		}
		binding, err := b.field(expression.LexicalFieldID, scope)
		if err != nil {
			return nil, err
		}
		return b.bindTerm(ctx, expression.Value, []lexicalreadview.AnalyzerBinding{binding}, true)
	case ExpressionField:
		if len(expression.Children) != 1 || expression.Children[0] == nil {
			return nil, ErrInvalidExpression
		}
		binding, err := b.field(expression.LexicalFieldID, scope)
		if err != nil {
			return nil, err
		}
		return b.bind(ctx, expression.Children[0], []lexicalreadview.AnalyzerBinding{binding}, depth+1)
	case ExpressionNot:
		if len(expression.Children) != 1 || expression.Children[0] == nil {
			return nil, ErrInvalidExpression
		}
		child, err := b.bind(ctx, expression.Children[0], scope, depth+1)
		if err != nil {
			return nil, err
		}
		return lexicalranking.Not(child), nil
	case ExpressionAnd, ExpressionOr:
		if len(expression.Children) < 2 || len(expression.Children) > lexicalranking.MaximumExpressionNodes {
			return nil, ErrInvalidExpression
		}
		children := make([]*lexicalranking.Expression, 0, len(expression.Children))
		for _, child := range expression.Children {
			bound, err := b.bind(ctx, child, scope, depth+1)
			if err != nil {
				return nil, err
			}
			if expression.Kind == ExpressionAnd && bound.Kind == lexicalranking.ExpressionNone {
				return lexicalranking.None(), nil
			}
			if expression.Kind == ExpressionOr && bound.Kind == lexicalranking.ExpressionNone {
				continue
			}
			children = append(children, bound)
		}
		if len(children) == 0 {
			return lexicalranking.None(), nil
		}
		if len(children) == 1 {
			return children[0], nil
		}
		if expression.Kind == ExpressionAnd {
			return lexicalranking.And(children...), nil
		}
		return lexicalranking.Or(children...), nil
	default:
		return nil, ErrInvalidExpression
	}
}

func (b *binder) selected(scope []lexicalreadview.AnalyzerBinding) []lexicalreadview.AnalyzerBinding {
	if len(scope) != 0 {
		return scope
	}
	return b.bindings
}

func (b *binder) field(fieldID string, scope []lexicalreadview.AnalyzerBinding) (lexicalreadview.AnalyzerBinding, error) {
	fieldID = strings.ToLower(strings.TrimSpace(fieldID))
	binding, ok := b.byField[fieldID]
	if !ok {
		return lexicalreadview.AnalyzerBinding{}, fmt.Errorf("%w: lexical field is not in the immutable index membership", ErrInvalidExpression)
	}
	if len(scope) != 0 && scope[0].LexicalFieldID != binding.LexicalFieldID {
		return lexicalreadview.AnalyzerBinding{}, fmt.Errorf("%w: nested field scope conflicts with its parent", ErrInvalidExpression)
	}
	return binding, nil
}

func (b *binder) bindTerm(ctx context.Context, value string, bindings []lexicalreadview.AnalyzerBinding, keyword bool) (*lexicalranking.Expression, error) {
	fields := make([]*lexicalranking.Expression, 0, len(bindings))
	for _, binding := range bindings {
		positions, err := b.analyze(ctx, binding, value)
		if err != nil {
			return nil, err
		}
		if len(positions) == 0 {
			continue
		}
		if keyword && len(positions) != 1 {
			return nil, fmt.Errorf("%w: keyword analysis must produce exactly one token position", ErrInvalidExpression)
		}
		groups := make([]*lexicalranking.Expression, 0, len(positions))
		for _, position := range positions {
			terms := make([]*lexicalranking.Expression, len(position.terms))
			for index, term := range position.terms {
				terms[index] = lexicalranking.Term(term)
			}
			if len(terms) == 1 {
				groups = append(groups, terms[0])
			} else {
				groups = append(groups, lexicalranking.Or(terms...))
			}
		}
		var child *lexicalranking.Expression
		if len(groups) == 1 {
			child = groups[0]
		} else {
			child = lexicalranking.And(groups...)
		}
		fields = append(fields, lexicalranking.Field(binding.LexicalFieldID, child))
	}
	return combineOr(fields), nil
}

func (b *binder) bindPhrase(ctx context.Context, value string, bindings []lexicalreadview.AnalyzerBinding) (*lexicalranking.Expression, error) {
	fields := make([]*lexicalranking.Expression, 0, len(bindings))
	for _, binding := range bindings {
		if !binding.EmitPositions {
			return nil, fmt.Errorf("%w: phrase execution requires indexed positions", ErrAnalyzerIncompatible)
		}
		positions, err := b.analyze(ctx, binding, value)
		if err != nil {
			return nil, err
		}
		if len(positions) == 0 {
			continue
		}
		combinations := uint64(1)
		for _, position := range positions {
			combinations *= uint64(len(position.terms))
			if combinations > lexicalranking.MaximumExpressionNodes {
				return nil, ErrExpressionLimit
			}
		}
		phrases := make([]*lexicalranking.Expression, 0, combinations)
		terms := make([]string, len(positions))
		offsets := make([]uint32, len(positions))
		for index := range positions {
			offsets[index] = positions[index].position
		}
		var build func(int)
		build = func(index int) {
			if index == len(positions) {
				phrases = append(phrases, lexicalranking.PhraseAt(terms, offsets))
				return
			}
			for _, term := range positions[index].terms {
				terms[index] = term
				build(index + 1)
			}
		}
		build(0)
		fields = append(fields, lexicalranking.Field(binding.LexicalFieldID, combineOr(phrases)))
	}
	return combineOr(fields), nil
}

func (b *binder) analyze(ctx context.Context, binding lexicalreadview.AnalyzerBinding, value string) ([]analyzedPosition, error) {
	versionID := strings.TrimSpace(binding.SearchAnalyzerVersionID)
	compiled, ok := b.versions[versionID]
	if !ok {
		resolved, err := b.resolver.ResolveAnalyzerVersion(ctx, analyzercatalog.VersionID(versionID))
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrAnalyzerUnavailable, err)
		}
		if string(resolved.VersionID) != versionID || !strings.EqualFold(resolved.CompatibilityFingerprint, binding.SearchAnalyzerCompatibilityFingerprint) {
			return nil, ErrAnalyzerIncompatible
		}
		compiled = resolved
		b.versions[versionID] = compiled
	}
	cacheKey := versionID + "\x00" + value
	tokens, ok := b.analyzed[cacheKey]
	if !ok {
		analyzed, err := compiled.Search.Analyze(value)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidExpression, err)
		}
		tokens = append([]lexicalanalyzer.PipelineToken(nil), analyzed...)
		b.analyzed[cacheKey] = tokens
		b.work.AnalyzerInvocations++
		b.work.SourceBytesAnalyzed += uint64(len(value))
		b.work.TokensProduced += uint64(len(tokens))
	}
	byPosition := make(map[uint32]map[string]struct{})
	for _, token := range tokens {
		if token.Term == "" || len(token.Term) > lexicalranking.MaximumTermBytes {
			return nil, ErrAnalyzerIncompatible
		}
		terms := byPosition[token.Position]
		if terms == nil {
			terms = make(map[string]struct{})
			byPosition[token.Position] = terms
		}
		terms[token.Term] = struct{}{}
	}
	positions := make([]analyzedPosition, 0, len(byPosition))
	for position, terms := range byPosition {
		values := make([]string, 0, len(terms))
		for term := range terms {
			values = append(values, term)
		}
		sort.Strings(values)
		positions = append(positions, analyzedPosition{position: position, terms: values})
	}
	sort.Slice(positions, func(i, j int) bool { return positions[i].position < positions[j].position })
	if len(positions) > lexicalranking.MaximumPhraseTerms {
		return nil, ErrExpressionLimit
	}
	return positions, nil
}

func combineOr(children []*lexicalranking.Expression) *lexicalranking.Expression {
	switch len(children) {
	case 0:
		return lexicalranking.None()
	case 1:
		return children[0]
	default:
		return lexicalranking.Or(children...)
	}
}
