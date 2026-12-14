// Package ranking implements exact lexical expression evaluation and
// BM25/BM25F scoring over immutable native snapshots. Phase 7 qualified it
// side-by-side; Phase 8 read views use it as the exhaustive score authority.
package ranking

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	lexicalcodec "github.com/myceldb/mycel/internal/search/lexical/codec"
	lexicalstatistics "github.com/myceldb/mycel/internal/search/lexical/statistics"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

var (
	ErrInvalidExpression    = errors.New("lexical ranking: invalid expression")
	ErrInvalidRanking       = errors.New("lexical ranking: invalid configuration")
	ErrIncompatibleCorpus   = errors.New("lexical ranking: incompatible corpus")
	ErrEligibilityRequired  = errors.New("lexical ranking: eligible universe is required")
	ErrPositionsUnavailable = errors.New("lexical ranking: positions are unavailable")
)

const (
	MaximumExpressionDepth = 64
	MaximumExpressionNodes = 4096
	MaximumPhraseTerms     = 1024
	MaximumTermBytes       = 32 << 10
)

type ExpressionKind uint8

const (
	ExpressionTerm ExpressionKind = iota + 1
	ExpressionAnd
	ExpressionOr
	ExpressionNot
	ExpressionPhrase
	ExpressionField
	ExpressionKeyword
	ExpressionNone
)

type Expression struct {
	Kind           ExpressionKind
	Term           string
	Terms          []string
	Positions      []uint32
	LexicalFieldID string
	Children       []*Expression
}

func None() *Expression             { return &Expression{Kind: ExpressionNone} }
func Term(value string) *Expression { return &Expression{Kind: ExpressionTerm, Term: value} }
func Keyword(fieldID, value string) *Expression {
	return &Expression{Kind: ExpressionKeyword, LexicalFieldID: fieldID, Term: value}
}
func Phrase(values ...string) *Expression {
	positions := make([]uint32, len(values))
	for index := range positions {
		positions[index] = uint32(index)
	}
	return &Expression{Kind: ExpressionPhrase, Terms: append([]string(nil), values...), Positions: positions}
}

func PhraseAt(values []string, positions []uint32) *Expression {
	return &Expression{Kind: ExpressionPhrase, Terms: append([]string(nil), values...), Positions: append([]uint32(nil), positions...)}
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

type SearchStrategy string

const (
	SearchStrategyExhaustive       SearchStrategy = "EXHAUSTIVE"
	SearchStrategyDAATAuto         SearchStrategy = "DAAT_AUTO"
	SearchStrategyDAATGraphFirst   SearchStrategy = "DAAT_GRAPH_FIRST"
	SearchStrategyDAATLexicalFirst SearchStrategy = "DAAT_LEXICAL_FIRST"
)

type SearchBudget struct {
	MaximumTermExpansions    uint64
	MaximumPostingsDecoded   uint64
	MaximumDocumentsExamined uint64
	MaximumDocumentsScored   uint64
}

type SearchRequest struct {
	Expression          *Expression
	Ranking             indexmodel.LexicalRankingConfiguration
	EligibleDocumentIDs []string
	Strategy            SearchStrategy
	Budget              *SearchBudget
}

type ResourceLimitError struct {
	Resource string
	Used     uint64
	Maximum  uint64
}

func (e *ResourceLimitError) Error() string {
	return fmt.Sprintf("lexical ranking: %s limit exceeded: used %d, maximum %d", e.Resource, e.Used, e.Maximum)
}

type Result struct {
	DocumentID    string
	Score         float64
	MatchedTerms  []string
	MatchedFields []string
}

type Work struct {
	EligibleDocuments uint64
	DocumentsExamined uint64
	DocumentsScored   uint64
	PostingsDecoded   uint64
	budget            *SearchBudget
}

type SearchResponse struct {
	Results  []Result
	Strategy SearchStrategy
	Work     Work
}

type fieldData struct {
	length        uint32
	emitPositions bool
	emitOffsets   bool
	terms         map[string]uint32
	occurrences   map[string][]lexicalcodec.Occurrence
}

type documentData struct {
	id     string
	length uint64
	fields map[string]*fieldData
}

type postingKey struct {
	fieldID string
	term    string
}

type Corpus struct {
	binding               lexicaltarget.Binding
	documents             map[string]*documentData
	documentIDs           []string
	postings              map[postingKey][]string
	statistics            lexicaltarget.Statistics
	fieldSet              map[string]struct{}
	averageDocumentLength float64
	averageFieldLength    map[string]float64
}

type matchEvidence struct {
	terms  map[string]struct{}
	fields map[string]struct{}
}

type scoreClause struct {
	term   string
	fields []string
}

type normalizedRanking struct {
	algorithm indexmodel.LexicalRankingAlgorithm
	k1        float64
	b         float64
	fields    map[string]indexmodel.LexicalFieldRanking
}

func NewCorpus(snapshots []lexicaltarget.Snapshot) (*Corpus, error) {
	if len(snapshots) == 0 {
		return nil, fmt.Errorf("%w: no snapshots", ErrIncompatibleCorpus)
	}
	binding := snapshots[0].Statistics.Binding.Normalized()
	if err := binding.Validate(); err != nil {
		return nil, err
	}
	indexVersionID := canonicalUUID(snapshots[0].IndexVersionID)
	if indexVersionID == "" {
		return nil, ErrIncompatibleCorpus
	}
	for _, snapshot := range snapshots[1:] {
		candidate := snapshot.Statistics.Binding.Normalized()
		if !candidate.CompatiblePopulation(binding) || canonicalUUID(snapshot.IndexVersionID) != indexVersionID {
			return nil, ErrIncompatibleCorpus
		}
		if candidate.SourceRevision > binding.SourceRevision {
			binding.SourceRevision = candidate.SourceRevision
		}
	}
	accumulator, err := lexicalstatistics.New(binding)
	if err != nil {
		return nil, err
	}
	corpus := &Corpus{binding: binding, documents: make(map[string]*documentData), postings: make(map[postingKey][]string), fieldSet: make(map[string]struct{}), averageFieldLength: make(map[string]float64)}
	for _, snapshot := range snapshots {
		if !snapshot.Statistics.Binding.CompatibleAtOrBefore(binding) || canonicalUUID(snapshot.IndexVersionID) != indexVersionID {
			return nil, ErrIncompatibleCorpus
		}
		localAccumulator, err := lexicalstatistics.FromSnapshot(snapshot)
		if err != nil {
			return nil, err
		}
		if !statisticsEqual(localAccumulator.Snapshot(), snapshot.Statistics) {
			return nil, fmt.Errorf("%w: segment statistics mismatch", ErrIncompatibleCorpus)
		}
		contributions, err := lexicalstatistics.Contributions(snapshot)
		if err != nil {
			return nil, err
		}
		for _, contribution := range contributions {
			if _, duplicate := corpus.documents[contribution.DocumentID]; duplicate {
				return nil, fmt.Errorf("%w: duplicate stable document", ErrIncompatibleCorpus)
			}
			document := &documentData{id: contribution.DocumentID, fields: make(map[string]*fieldData)}
			for _, field := range contribution.Fields {
				document.fields[field.LexicalFieldID] = &fieldData{length: field.Length, emitPositions: field.EmitPositions, emitOffsets: field.EmitOffsets, terms: cloneTerms(field.Terms), occurrences: make(map[string][]lexicalcodec.Occurrence)}
				document.length += uint64(field.Length)
				corpus.fieldSet[field.LexicalFieldID] = struct{}{}
			}
			corpus.documents[document.id] = document
			contribution.Binding = binding
			if err := accumulator.Apply(contribution); err != nil {
				return nil, err
			}
		}
		localDocuments := make(map[uint32]string, len(snapshot.Documents))
		for _, document := range snapshot.Documents {
			localDocuments[document.LocalID] = document.DocumentID
		}
		for _, entry := range snapshot.Index.Terms {
			key := postingKey{fieldID: entry.LexicalFieldID, term: entry.Term}
			for _, posting := range entry.Postings {
				documentID := localDocuments[posting.DocumentID]
				document := corpus.documents[documentID]
				if document == nil || document.fields[entry.LexicalFieldID] == nil {
					return nil, fmt.Errorf("%w: posting document binding", ErrIncompatibleCorpus)
				}
				field := document.fields[entry.LexicalFieldID]
				if field.terms[entry.Term] != posting.Frequency() {
					return nil, fmt.Errorf("%w: posting frequency mismatch", ErrIncompatibleCorpus)
				}
				field.occurrences[entry.Term] = append([]lexicalcodec.Occurrence(nil), posting.Occurrences...)
				corpus.postings[key] = append(corpus.postings[key], documentID)
			}
		}
	}
	for _, document := range corpus.documents {
		for _, field := range document.fields {
			for term := range field.terms {
				if _, ok := field.occurrences[term]; !ok {
					return nil, fmt.Errorf("%w: forward term is missing its posting", ErrIncompatibleCorpus)
				}
			}
		}
	}
	corpus.documentIDs = make([]string, 0, len(corpus.documents))
	for documentID := range corpus.documents {
		corpus.documentIDs = append(corpus.documentIDs, documentID)
	}
	sort.Slice(corpus.documentIDs, func(i, j int) bool { return uuidLess(corpus.documentIDs[i], corpus.documentIDs[j]) })
	for key := range corpus.postings {
		values := corpus.postings[key]
		sort.Slice(values, func(i, j int) bool { return uuidLess(values[i], values[j]) })
		corpus.postings[key] = values
	}
	corpus.statistics = accumulator.Snapshot()
	var totalLength uint64
	for _, document := range corpus.documents {
		totalLength += document.length
	}
	if len(corpus.documents) != 0 {
		corpus.averageDocumentLength = float64(totalLength) / float64(len(corpus.documents))
	}
	for _, field := range corpus.statistics.Fields {
		if field.DocumentCount != 0 {
			corpus.averageFieldLength[field.LexicalFieldID] = float64(field.TotalLength) / float64(field.DocumentCount)
		}
	}
	return corpus, nil
}

func (c *Corpus) Binding() lexicaltarget.Binding {
	if c == nil {
		return lexicaltarget.Binding{}
	}
	return c.binding
}

func (c *Corpus) Statistics() lexicaltarget.Statistics {
	if c == nil {
		return lexicaltarget.Statistics{}
	}
	value := c.statistics
	value.Fields = append([]lexicaltarget.FieldStatistics(nil), value.Fields...)
	value.GlobalTerms = append([]lexicaltarget.TermStatistics(nil), value.GlobalTerms...)
	value.FieldTerms = append([]lexicaltarget.FieldTermStatistics(nil), value.FieldTerms...)
	return value
}

func (c *Corpus) Search(request SearchRequest) (SearchResponse, error) {
	return c.SearchContext(context.Background(), request)
}

func (c *Corpus) SearchContext(ctx context.Context, request SearchRequest) (SearchResponse, error) {
	if c == nil {
		return SearchResponse{}, ErrIncompatibleCorpus
	}
	if request.EligibleDocumentIDs == nil {
		return SearchResponse{}, ErrEligibilityRequired
	}
	if err := validateExpression(request.Expression, 0); err != nil {
		return SearchResponse{}, err
	}
	if err := validateExpressionFields(request.Expression, c.fieldSet); err != nil {
		return SearchResponse{}, err
	}
	ranking, err := normalizeRanking(request.Ranking, c.fieldSet)
	if err != nil {
		return SearchResponse{}, err
	}
	eligible := make(map[string]matchEvidence)
	for _, value := range request.EligibleDocumentIDs {
		if err := ctx.Err(); err != nil {
			return SearchResponse{}, err
		}
		id, err := uuid.Parse(value)
		if err != nil || id == uuid.Nil {
			return SearchResponse{}, fmt.Errorf("%w: eligible document identity", ErrInvalidExpression)
		}
		canonical := id.String()
		if _, present := c.documents[canonical]; present {
			eligible[canonical] = emptyEvidence()
		}
	}
	strategy, err := c.resolveSearchStrategy(request.Strategy, len(eligible))
	if err != nil {
		return SearchResponse{}, err
	}
	work := Work{EligibleDocuments: uint64(len(eligible)), budget: request.Budget}
	evaluationUniverse := eligible
	if strategy == SearchStrategyDAATLexicalFirst {
		evaluationUniverse = c.completeUniverse()
	}
	var matches map[string]matchEvidence
	if strategy == SearchStrategyExhaustive {
		work.DocumentsExamined = uint64(len(evaluationUniverse))
		if err := checkSearchBudget(work); err != nil {
			return SearchResponse{}, err
		}
		matches, err = c.evaluate(ctx, request.Expression, nil, evaluationUniverse)
	} else {
		matches, err = c.evaluateDAAT(ctx, request.Expression, nil, evaluationUniverse, &work)
	}
	if err != nil {
		return SearchResponse{}, err
	}
	if strategy == SearchStrategyDAATLexicalFirst {
		matches = intersection(matches, eligible)
	}
	clauses := uniqueClauses(collectClauses(request.Expression, nil, false))
	results := make([]Result, 0, len(matches))
	for documentID, evidence := range matches {
		if err := ctx.Err(); err != nil {
			return SearchResponse{}, err
		}
		document := c.documents[documentID]
		score := c.score(document, clauses, ranking)
		work.DocumentsScored++
		if err := checkSearchBudget(work); err != nil {
			return SearchResponse{}, err
		}
		results = append(results, Result{DocumentID: documentID, Score: score, MatchedTerms: sortedSet(evidence.terms), MatchedFields: sortedUUIDSet(evidence.fields)})
	}
	sort.Slice(results, func(i, j int) bool {
		if results[i].Score != results[j].Score {
			return results[i].Score > results[j].Score
		}
		return uuidLess(results[i].DocumentID, results[j].DocumentID)
	})
	return SearchResponse{Results: results, Strategy: strategy, Work: work}, nil
}

func checkSearchBudget(work Work) error {
	if work.budget == nil {
		return nil
	}
	checks := []struct {
		resource string
		used     uint64
		maximum  uint64
	}{
		{"postings decoded", work.PostingsDecoded, work.budget.MaximumPostingsDecoded},
		{"documents examined", work.DocumentsExamined, work.budget.MaximumDocumentsExamined},
		{"documents scored", work.DocumentsScored, work.budget.MaximumDocumentsScored},
	}
	for _, check := range checks {
		if check.maximum != 0 && check.used > check.maximum {
			return &ResourceLimitError{Resource: check.resource, Used: check.used, Maximum: check.maximum}
		}
	}
	return nil
}

func (c *Corpus) resolveSearchStrategy(requested SearchStrategy, eligible int) (SearchStrategy, error) {
	switch requested {
	case "", SearchStrategyExhaustive:
		return SearchStrategyExhaustive, nil
	case SearchStrategyDAATGraphFirst, SearchStrategyDAATLexicalFirst:
		return requested, nil
	case SearchStrategyDAATAuto:
		if eligible*2 <= len(c.documents) {
			return SearchStrategyDAATGraphFirst, nil
		}
		return SearchStrategyDAATLexicalFirst, nil
	default:
		return "", fmt.Errorf("%w: unsupported search strategy", ErrInvalidRanking)
	}
}

func (c *Corpus) completeUniverse() map[string]matchEvidence {
	out := make(map[string]matchEvidence, len(c.documentIDs))
	for _, documentID := range c.documentIDs {
		out[documentID] = emptyEvidence()
	}
	return out
}

func (c *Corpus) evaluate(ctx context.Context, expression *Expression, scope []string, universe map[string]matchEvidence) (map[string]matchEvidence, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch expression.Kind {
	case ExpressionNone:
		return map[string]matchEvidence{}, nil
	case ExpressionTerm:
		return c.matchTerm(ctx, expression.Term, scope, universe)
	case ExpressionKeyword:
		fieldID := canonicalUUID(expression.LexicalFieldID)
		if len(scope) != 0 && !fieldAllowed(fieldID, scope) {
			return map[string]matchEvidence{}, nil
		}
		return c.matchTerm(ctx, expression.Term, []string{fieldID}, universe)
	case ExpressionPhrase:
		return c.matchPhrase(ctx, expression.Terms, expression.Positions, scope, universe)
	case ExpressionField:
		fieldID := canonicalUUID(expression.LexicalFieldID)
		if len(scope) != 0 && !fieldAllowed(fieldID, scope) {
			return map[string]matchEvidence{}, nil
		}
		return c.evaluate(ctx, expression.Children[0], []string{fieldID}, universe)
	case ExpressionNot:
		child, err := c.evaluate(ctx, expression.Children[0], scope, universe)
		if err != nil {
			return nil, err
		}
		return difference(universe, child), nil
	case ExpressionAnd:
		result, err := c.evaluate(ctx, expression.Children[0], scope, universe)
		if err != nil {
			return nil, err
		}
		for _, child := range expression.Children[1:] {
			next, err := c.evaluate(ctx, child, scope, universe)
			if err != nil {
				return nil, err
			}
			result = intersection(result, next)
		}
		return result, nil
	case ExpressionOr:
		result := make(map[string]matchEvidence)
		for _, child := range expression.Children {
			next, err := c.evaluate(ctx, child, scope, universe)
			if err != nil {
				return nil, err
			}
			result = union(result, next)
		}
		return result, nil
	default:
		return nil, ErrInvalidExpression
	}
}

func (c *Corpus) evaluateDAAT(ctx context.Context, expression *Expression, scope []string, universe map[string]matchEvidence, work *Work) (map[string]matchEvidence, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch expression.Kind {
	case ExpressionNone:
		return map[string]matchEvidence{}, nil
	case ExpressionTerm:
		return c.matchTermDAAT(ctx, expression.Term, scope, universe, work)
	case ExpressionKeyword:
		fieldID := canonicalUUID(expression.LexicalFieldID)
		if len(scope) != 0 && !fieldAllowed(fieldID, scope) {
			return map[string]matchEvidence{}, nil
		}
		return c.matchTermDAAT(ctx, expression.Term, []string{fieldID}, universe, work)
	case ExpressionPhrase:
		return c.matchPhraseDAAT(ctx, expression.Terms, expression.Positions, scope, universe, work)
	case ExpressionField:
		fieldID := canonicalUUID(expression.LexicalFieldID)
		if len(scope) != 0 && !fieldAllowed(fieldID, scope) {
			return map[string]matchEvidence{}, nil
		}
		return c.evaluateDAAT(ctx, expression.Children[0], []string{fieldID}, universe, work)
	case ExpressionNot:
		child, err := c.evaluateDAAT(ctx, expression.Children[0], scope, universe, work)
		if err != nil {
			return nil, err
		}
		return difference(universe, child), nil
	case ExpressionAnd:
		result, err := c.evaluateDAAT(ctx, expression.Children[0], scope, universe, work)
		if err != nil {
			return nil, err
		}
		for _, child := range expression.Children[1:] {
			next, err := c.evaluateDAAT(ctx, child, scope, result, work)
			if err != nil {
				return nil, err
			}
			result = intersection(result, next)
		}
		return result, nil
	case ExpressionOr:
		result := make(map[string]matchEvidence)
		for _, child := range expression.Children {
			next, err := c.evaluateDAAT(ctx, child, scope, universe, work)
			if err != nil {
				return nil, err
			}
			result = union(result, next)
		}
		return result, nil
	default:
		return nil, ErrInvalidExpression
	}
}

func (c *Corpus) matchTermDAAT(ctx context.Context, term string, scope []string, universe map[string]matchEvidence, work *Work) (map[string]matchEvidence, error) {
	out := make(map[string]matchEvidence)
	fields := scope
	if len(fields) == 0 {
		fields = make([]string, 0, len(c.fieldSet))
		for fieldID := range c.fieldSet {
			fields = append(fields, fieldID)
		}
		sort.Slice(fields, func(i, j int) bool { return uuidLess(fields[i], fields[j]) })
	}
	for _, fieldID := range fields {
		for _, documentID := range c.postings[postingKey{fieldID: fieldID, term: term}] {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			work.PostingsDecoded++
			work.DocumentsExamined++
			if err := checkSearchBudget(*work); err != nil {
				return nil, err
			}
			if _, allowed := universe[documentID]; !allowed {
				continue
			}
			evidence := out[documentID]
			if evidence.terms == nil {
				evidence = emptyEvidence()
			}
			evidence.terms[term] = struct{}{}
			evidence.fields[fieldID] = struct{}{}
			out[documentID] = evidence
		}
	}
	return out, nil
}

func (c *Corpus) matchPhraseDAAT(ctx context.Context, terms []string, positions []uint32, scope []string, universe map[string]matchEvidence, work *Work) (map[string]matchEvidence, error) {
	out := make(map[string]matchEvidence)
	selectedFields := scope
	if len(selectedFields) == 0 {
		selectedFields = make([]string, 0, len(c.fieldSet))
		for fieldID := range c.fieldSet {
			selectedFields = append(selectedFields, fieldID)
		}
		sort.Slice(selectedFields, func(i, j int) bool { return uuidLess(selectedFields[i], selectedFields[j]) })
	}
	for _, fieldID := range selectedFields {
		for _, document := range c.documents {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if field := document.fields[fieldID]; field != nil && !field.emitPositions {
				return nil, ErrPositionsUnavailable
			}
		}
		for _, documentID := range c.postings[postingKey{fieldID: fieldID, term: terms[0]}] {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			work.PostingsDecoded++
			work.DocumentsExamined++
			if err := checkSearchBudget(*work); err != nil {
				return nil, err
			}
			if _, allowed := universe[documentID]; !allowed {
				continue
			}
			field := c.documents[documentID].fields[fieldID]
			if field == nil || !phraseMatches(field, terms, positions) {
				continue
			}
			evidence := out[documentID]
			if evidence.terms == nil {
				evidence = emptyEvidence()
			}
			for _, term := range terms {
				evidence.terms[term] = struct{}{}
			}
			evidence.fields[fieldID] = struct{}{}
			out[documentID] = evidence
		}
	}
	return out, nil
}

func (c *Corpus) matchTerm(ctx context.Context, term string, scope []string, universe map[string]matchEvidence) (map[string]matchEvidence, error) {
	out := make(map[string]matchEvidence)
	for documentID := range universe {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		document := c.documents[documentID]
		for fieldID, field := range document.fields {
			if !fieldAllowed(fieldID, scope) || field.terms[term] == 0 {
				continue
			}
			evidence := out[documentID]
			if evidence.terms == nil {
				evidence = emptyEvidence()
			}
			evidence.terms[term] = struct{}{}
			evidence.fields[fieldID] = struct{}{}
			out[documentID] = evidence
		}
	}
	return out, nil
}

func (c *Corpus) matchPhrase(ctx context.Context, terms []string, positions []uint32, scope []string, universe map[string]matchEvidence) (map[string]matchEvidence, error) {
	out := make(map[string]matchEvidence)
	selectedFields := scope
	if len(selectedFields) == 0 {
		selectedFields = make([]string, 0, len(c.fieldSet))
		for fieldID := range c.fieldSet {
			selectedFields = append(selectedFields, fieldID)
		}
	}
	for _, fieldID := range selectedFields {
		for _, document := range c.documents {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if field := document.fields[fieldID]; field != nil && !field.emitPositions {
				return nil, ErrPositionsUnavailable
			}
		}
	}
	for documentID := range universe {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		document := c.documents[documentID]
		for _, fieldID := range selectedFields {
			field := document.fields[fieldID]
			if field == nil || !phraseMatches(field, terms, positions) {
				continue
			}
			evidence := out[documentID]
			if evidence.terms == nil {
				evidence = emptyEvidence()
			}
			for _, term := range terms {
				evidence.terms[term] = struct{}{}
			}
			evidence.fields[fieldID] = struct{}{}
			out[documentID] = evidence
		}
	}
	return out, nil
}

func (c *Corpus) score(document *documentData, clauses []scoreClause, ranking normalizedRanking) float64 {
	var score float64
	for _, clause := range clauses {
		if ranking.algorithm == indexmodel.LexicalRankingBM25F {
			score += c.bm25f(document, clause, ranking)
		} else {
			score += c.bm25(document, clause, ranking)
		}
	}
	if math.IsNaN(score) || math.IsInf(score, 0) {
		return 0
	}
	return score
}

func (c *Corpus) bm25(document *documentData, clause scoreClause, ranking normalizedRanking) float64 {
	var frequency uint64
	for fieldID, field := range document.fields {
		if fieldAllowed(fieldID, clause.fields) {
			frequency += uint64(field.terms[clause.term])
		}
	}
	if frequency == 0 {
		return 0
	}
	df := c.documentFrequency(clause.term, clause.fields)
	if df == 0 || c.statistics.LiveDocuments == 0 || c.averageDocumentLength == 0 {
		return 0
	}
	idf := inverseDocumentFrequency(c.statistics.LiveDocuments, df)
	tf := float64(frequency)
	normalization := 1 - ranking.b + ranking.b*(float64(document.length)/c.averageDocumentLength)
	return idf * (tf * (ranking.k1 + 1)) / (tf + ranking.k1*normalization)
}

func (c *Corpus) bm25f(document *documentData, clause scoreClause, ranking normalizedRanking) float64 {
	var weightedFrequency float64
	var selectedFields []string
	for fieldID, configuration := range ranking.fields {
		if configuration.Weight <= 0 || !fieldAllowed(fieldID, clause.fields) {
			continue
		}
		selectedFields = append(selectedFields, fieldID)
		field := document.fields[fieldID]
		if field == nil || field.terms[clause.term] == 0 {
			continue
		}
		b := ranking.b
		if configuration.B != nil {
			b = *configuration.B
		}
		average := c.averageFieldLength[fieldID]
		if average == 0 {
			continue
		}
		normalization := 1 - b + b*(float64(field.length)/average)
		weightedFrequency += configuration.Weight * float64(field.terms[clause.term]) / normalization
	}
	if weightedFrequency == 0 {
		return 0
	}
	df := c.documentFrequency(clause.term, selectedFields)
	if df == 0 || c.statistics.LiveDocuments == 0 {
		return 0
	}
	idf := inverseDocumentFrequency(c.statistics.LiveDocuments, df)
	return idf * ((ranking.k1 + 1) * weightedFrequency) / (ranking.k1 + weightedFrequency)
}

func (c *Corpus) documentFrequency(term string, fields []string) uint64 {
	var count uint64
	for _, document := range c.documents {
		for fieldID, field := range document.fields {
			if fieldAllowed(fieldID, fields) && field.terms[term] != 0 {
				count++
				break
			}
		}
	}
	return count
}

func validateExpression(expression *Expression, depth int) error {
	nodes := 0
	return validateExpressionBounded(expression, depth, &nodes)
}

func validateExpressionBounded(expression *Expression, depth int, nodes *int) error {
	if expression == nil || depth > MaximumExpressionDepth || *nodes >= MaximumExpressionNodes {
		return ErrInvalidExpression
	}
	*nodes++
	validTerm := func(term string) bool { return term != "" && len(term) <= MaximumTermBytes }
	switch expression.Kind {
	case ExpressionNone:
		if expression.Term != "" || len(expression.Terms) != 0 || len(expression.Positions) != 0 || expression.LexicalFieldID != "" || len(expression.Children) != 0 {
			return ErrInvalidExpression
		}
	case ExpressionTerm:
		if !validTerm(expression.Term) || len(expression.Children) != 0 {
			return ErrInvalidExpression
		}
	case ExpressionKeyword:
		if !validTerm(expression.Term) || canonicalUUID(expression.LexicalFieldID) == "" || len(expression.Children) != 0 {
			return ErrInvalidExpression
		}
	case ExpressionPhrase:
		if len(expression.Terms) == 0 || len(expression.Terms) > MaximumPhraseTerms || len(expression.Children) != 0 || len(expression.Positions) != len(expression.Terms) {
			return ErrInvalidExpression
		}
		for index, term := range expression.Terms {
			if !validTerm(term) || index != 0 && expression.Positions[index] <= expression.Positions[index-1] {
				return ErrInvalidExpression
			}
		}
	case ExpressionField, ExpressionNot:
		if len(expression.Children) != 1 || expression.Children[0] == nil {
			return ErrInvalidExpression
		}
		if expression.Kind == ExpressionField && canonicalUUID(expression.LexicalFieldID) == "" {
			return ErrInvalidExpression
		}
		return validateExpressionBounded(expression.Children[0], depth+1, nodes)
	case ExpressionAnd, ExpressionOr:
		if len(expression.Children) < 2 || len(expression.Children) > MaximumExpressionNodes {
			return ErrInvalidExpression
		}
		for _, child := range expression.Children {
			if err := validateExpressionBounded(child, depth+1, nodes); err != nil {
				return err
			}
		}
	default:
		return ErrInvalidExpression
	}
	return nil
}

func validateExpressionFields(expression *Expression, fieldSet map[string]struct{}) error {
	if expression == nil {
		return ErrInvalidExpression
	}
	if expression.Kind == ExpressionField || expression.Kind == ExpressionKeyword {
		if _, ok := fieldSet[canonicalUUID(expression.LexicalFieldID)]; !ok {
			return fmt.Errorf("%w: lexical field is not in the immutable membership", ErrInvalidExpression)
		}
	}
	for _, child := range expression.Children {
		if err := validateExpressionFields(child, fieldSet); err != nil {
			return err
		}
	}
	return nil
}

func normalizeRanking(value indexmodel.LexicalRankingConfiguration, fieldSet map[string]struct{}) (normalizedRanking, error) {
	algorithm := value.Algorithm
	if algorithm == "" {
		algorithm = indexmodel.LexicalRankingBM25
	}
	if algorithm != indexmodel.LexicalRankingBM25 && algorithm != indexmodel.LexicalRankingBM25F {
		return normalizedRanking{}, ErrInvalidRanking
	}
	k1, b := indexmodel.LexicalDefaultK1, indexmodel.LexicalDefaultB
	if value.K1 != nil {
		k1 = *value.K1
	}
	if value.B != nil {
		b = *value.B
	}
	if k1 <= 0 || math.IsNaN(k1) || math.IsInf(k1, 0) || b < 0 || b > 1 || math.IsNaN(b) || math.IsInf(b, 0) {
		return normalizedRanking{}, ErrInvalidRanking
	}
	out := normalizedRanking{algorithm: algorithm, k1: k1, b: b, fields: make(map[string]indexmodel.LexicalFieldRanking)}
	for _, field := range value.Fields {
		fieldID := canonicalUUID(field.LexicalFieldID)
		if fieldID == "" || field.Weight < 0 || math.IsNaN(field.Weight) || math.IsInf(field.Weight, 0) {
			return normalizedRanking{}, ErrInvalidRanking
		}
		if _, ok := fieldSet[fieldID]; !ok {
			return normalizedRanking{}, ErrInvalidRanking
		}
		if _, duplicate := out.fields[fieldID]; duplicate {
			return normalizedRanking{}, ErrInvalidRanking
		}
		if field.B != nil && (*field.B < 0 || *field.B > 1 || math.IsNaN(*field.B) || math.IsInf(*field.B, 0)) {
			return normalizedRanking{}, ErrInvalidRanking
		}
		field.LexicalFieldID = fieldID
		out.fields[fieldID] = field
	}
	if algorithm == indexmodel.LexicalRankingBM25 && len(out.fields) != 0 {
		return normalizedRanking{}, ErrInvalidRanking
	}
	if algorithm == indexmodel.LexicalRankingBM25F {
		var positive bool
		for _, field := range out.fields {
			positive = positive || field.Weight > 0
		}
		if !positive {
			return normalizedRanking{}, ErrInvalidRanking
		}
	}
	return out, nil
}

func collectClauses(expression *Expression, scope []string, negated bool) []scoreClause {
	if expression == nil {
		return nil
	}
	switch expression.Kind {
	case ExpressionTerm:
		if !negated {
			return []scoreClause{{term: expression.Term, fields: append([]string(nil), scope...)}}
		}
	case ExpressionKeyword:
		if !negated {
			fieldID := canonicalUUID(expression.LexicalFieldID)
			if len(scope) != 0 && !fieldAllowed(fieldID, scope) {
				return nil
			}
			return []scoreClause{{term: expression.Term, fields: []string{fieldID}}}
		}
	case ExpressionPhrase:
		if !negated {
			out := make([]scoreClause, 0, len(expression.Terms))
			for _, term := range expression.Terms {
				out = append(out, scoreClause{term: term, fields: append([]string(nil), scope...)})
			}
			return out
		}
	case ExpressionField:
		fieldID := canonicalUUID(expression.LexicalFieldID)
		if len(scope) != 0 && !fieldAllowed(fieldID, scope) {
			return nil
		}
		return collectClauses(expression.Children[0], []string{fieldID}, negated)
	case ExpressionNot:
		return collectClauses(expression.Children[0], scope, !negated)
	case ExpressionAnd, ExpressionOr:
		var out []scoreClause
		for _, child := range expression.Children {
			out = append(out, collectClauses(child, scope, negated)...)
		}
		return out
	}
	return nil
}

func uniqueClauses(values []scoreClause) []scoreClause {
	seen := make(map[string]struct{})
	out := make([]scoreClause, 0, len(values))
	for _, value := range values {
		fields := append([]string(nil), value.fields...)
		sort.Slice(fields, func(i, j int) bool { return uuidLess(fields[i], fields[j]) })
		key := value.term
		for _, field := range fields {
			key += "\x00" + field
		}
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		value.fields = fields
		out = append(out, value)
	}
	return out
}

func phraseMatches(field *fieldData, terms []string, positions []uint32) bool {
	if field == nil || len(terms) == 0 || len(positions) != len(terms) {
		return false
	}
	first := field.occurrences[terms[0]]
	for _, occurrence := range first {
		matched := true
		for termIndex := 1; termIndex < len(terms); termIndex++ {
			delta := positions[termIndex] - positions[0]
			if occurrence.Position > ^uint32(0)-delta || !containsOccurrence(field.occurrences[terms[termIndex]], occurrence.ValueOrdinal, occurrence.Position+delta) {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

func containsOccurrence(values []lexicalcodec.Occurrence, ordinal, position uint32) bool {
	for _, value := range values {
		if value.ValueOrdinal == ordinal && value.Position == position {
			return true
		}
	}
	return false
}

func inverseDocumentFrequency(documents, documentFrequency uint64) float64 {
	return math.Log(1 + (float64(documents)-float64(documentFrequency)+0.5)/(float64(documentFrequency)+0.5))
}

func fieldAllowed(fieldID string, fields []string) bool {
	if len(fields) == 0 {
		return true
	}
	for _, candidate := range fields {
		if candidate == fieldID {
			return true
		}
	}
	return false
}

func difference(universe, remove map[string]matchEvidence) map[string]matchEvidence {
	out := make(map[string]matchEvidence)
	for id, evidence := range universe {
		if _, excluded := remove[id]; !excluded {
			out[id] = cloneEvidence(evidence)
		}
	}
	return out
}

func intersection(left, right map[string]matchEvidence) map[string]matchEvidence {
	out := make(map[string]matchEvidence)
	for id, leftEvidence := range left {
		if rightEvidence, ok := right[id]; ok {
			out[id] = mergeEvidence(leftEvidence, rightEvidence)
		}
	}
	return out
}

func union(left, right map[string]matchEvidence) map[string]matchEvidence {
	out := make(map[string]matchEvidence, len(left)+len(right))
	for id, evidence := range left {
		out[id] = cloneEvidence(evidence)
	}
	for id, evidence := range right {
		if previous, ok := out[id]; ok {
			out[id] = mergeEvidence(previous, evidence)
		} else {
			out[id] = cloneEvidence(evidence)
		}
	}
	return out
}

func emptyEvidence() matchEvidence {
	return matchEvidence{terms: make(map[string]struct{}), fields: make(map[string]struct{})}
}

func cloneEvidence(value matchEvidence) matchEvidence {
	out := emptyEvidence()
	for term := range value.terms {
		out.terms[term] = struct{}{}
	}
	for field := range value.fields {
		out.fields[field] = struct{}{}
	}
	return out
}

func mergeEvidence(left, right matchEvidence) matchEvidence {
	out := cloneEvidence(left)
	for term := range right.terms {
		out.terms[term] = struct{}{}
	}
	for field := range right.fields {
		out.fields[field] = struct{}{}
	}
	return out
}

func sortedSet(values map[string]struct{}) []string {
	out := make([]string, 0, len(values))
	for value := range values {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func sortedUUIDSet(values map[string]struct{}) []string {
	out := sortedSet(values)
	sort.Slice(out, func(i, j int) bool { return uuidLess(out[i], out[j]) })
	return out
}

func cloneTerms(values map[string]uint32) map[string]uint32 {
	out := make(map[string]uint32, len(values))
	for term, frequency := range values {
		out[term] = frequency
	}
	return out
}

func canonicalUUID(value string) string {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return ""
	}
	return id.String()
}

func uuidLess(left, right string) bool {
	leftID, leftErr := uuid.Parse(left)
	rightID, rightErr := uuid.Parse(right)
	if leftErr != nil || rightErr != nil {
		return left < right
	}
	return bytes.Compare(leftID[:], rightID[:]) < 0
}

func statisticsEqual(left, right lexicaltarget.Statistics) bool {
	if left.Binding.Normalized() != right.Binding.Normalized() || left.LiveDocuments != right.LiveDocuments || left.FieldRecords != right.FieldRecords || left.Terms != right.Terms || left.Postings != right.Postings || left.Positions != right.Positions || left.Offsets != right.Offsets || len(left.Fields) != len(right.Fields) || len(left.GlobalTerms) != len(right.GlobalTerms) || len(left.FieldTerms) != len(right.FieldTerms) {
		return false
	}
	for index := range left.Fields {
		if left.Fields[index] != right.Fields[index] {
			return false
		}
	}
	for index := range left.GlobalTerms {
		if left.GlobalTerms[index] != right.GlobalTerms[index] {
			return false
		}
	}
	for index := range left.FieldTerms {
		if left.FieldTerms[index] != right.FieldTerms[index] {
			return false
		}
	}
	return true
}
