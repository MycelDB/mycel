// Package analysis performs semantic analysis for Mycel GQL ASTs.
package analysis

import (
	"fmt"
	"math"
	"strings"

	"github.com/myceldb/mycel/internal/query/gql/ast/model"
	queryparameter "github.com/myceldb/mycel/internal/query/parameter"
)

type AccessMode string

const (
	ReadOnly  AccessMode = "read_only"
	ReadWrite AccessMode = "read_write"
)

// Analysis is the semantic description of a valid GQL query.
type Analysis struct {
	Query      model.Query
	AccessMode AccessMode
	Params     map[string]any
}

// Analyzer validates a GQL AST and returns semantic information used by later
// planning/execution stages.
type Analyzer interface {
	Analyze(query model.Query) (Analysis, error)
}

type analyzer struct {
	schema SchemaContext
	params map[string]any
}

// Option configures the GQL analyzer.
type Option func(*analyzer)

// WithSchema enables schema-aware semantic validation.
func WithSchema(schema SchemaContext) Option {
	return func(a *analyzer) { a.schema = schema }
}

// WithParams supplies scalar values for GQL parameter references.
func WithParams(params map[string]any) Option {
	return func(a *analyzer) { a.params = params }
}

func NewAnalyzer(options ...Option) Analyzer {
	a := analyzer{}
	for _, option := range options {
		option(&a)
	}
	return a
}

func Analyze(query model.Query) (Analysis, error) { return NewAnalyzer().Analyze(query) }

func AnalyzeWithParams(query model.Query, params map[string]any) (Analysis, error) {
	return NewAnalyzer(WithParams(params)).Analyze(query)
}

func AnalyzeWithSchema(query model.Query, schema SchemaContext) (Analysis, error) {
	return NewAnalyzer(WithSchema(schema)).Analyze(query)
}

func AnalyzeWithSchemaAndParams(query model.Query, schema SchemaContext, params map[string]any) (Analysis, error) {
	return NewAnalyzer(WithSchema(schema), WithParams(params)).Analyze(query)
}

func (a analyzer) Analyze(query model.Query) (Analysis, error) {
	switch stmt := query.Statement.(type) {
	case model.InsertStatement:
		if err := analyzeInsertStatement(stmt, a.schema, a.params); err != nil {
			return Analysis{}, err
		}
		return Analysis{Query: query, AccessMode: ReadWrite, Params: a.params}, nil
	case model.MergeNodeStatement:
		if err := analyzeMergeNodeStatement(stmt, a.schema, a.params); err != nil {
			return Analysis{}, err
		}
		return Analysis{Query: query, AccessMode: ReadWrite, Params: a.params}, nil
	case model.MatchStatement:
		if err := analyzeMatchStatement(stmt, a.schema, a.params); err != nil {
			return Analysis{}, err
		}
		return Analysis{Query: query, AccessMode: ReadOnly, Params: a.params}, nil
	case model.MatchSetStatement:
		if err := analyzeMatchSetStatement(stmt, a.schema, a.params); err != nil {
			return Analysis{}, err
		}
		return Analysis{Query: query, AccessMode: ReadWrite, Params: a.params}, nil
	case model.MatchDeleteStatement:
		if err := analyzeMatchDeleteStatement(stmt, a.schema, a.params); err != nil {
			return Analysis{}, err
		}
		return Analysis{Query: query, AccessMode: ReadWrite, Params: a.params}, nil
	case model.MatchCreateStatement:
		if err := analyzeMatchCreateStatement(stmt, a.schema, a.params); err != nil {
			return Analysis{}, err
		}
		return Analysis{Query: query, AccessMode: ReadWrite, Params: a.params}, nil
	case model.MatchMergeRelationshipStatement:
		if err := analyzeMatchMergeRelationshipStatement(stmt, a.schema, a.params); err != nil {
			return Analysis{}, err
		}
		return Analysis{Query: query, AccessMode: ReadWrite, Params: a.params}, nil
	case nil:
		return Analysis{}, fmt.Errorf("query statement is required")
	default:
		return Analysis{}, fmt.Errorf("unsupported statement %T", query.Statement)
	}
}

func analyzeInsertStatement(stmt model.InsertStatement, schemaCtx SchemaContext, params map[string]any) error {
	pattern := stmt.Pattern
	if len(pattern.Labels) == 0 {
		return fmt.Errorf("insert node requires at least one label")
	}
	seenLabels := map[string]struct{}{}
	for _, label := range pattern.Labels {
		if label == "" {
			return fmt.Errorf("insert node label cannot be empty")
		}
		if _, exists := seenLabels[label]; exists {
			return fmt.Errorf("duplicate label %q", label)
		}
		seenLabels[label] = struct{}{}
	}
	seenProperties := map[string]struct{}{}
	for _, prop := range pattern.Properties {
		if prop.Key == "" {
			return fmt.Errorf("property key cannot be empty")
		}
		if _, exists := seenProperties[prop.Key]; exists {
			return fmt.Errorf("duplicate property key %q", prop.Key)
		}
		seenProperties[prop.Key] = struct{}{}
		if err := analyzeValue(prop.Value, params); err != nil {
			return fmt.Errorf("property %q: %w", prop.Key, err)
		}
	}
	return newSchemaState(schemaCtx).analyzeNodePattern(pattern)
}

func analyzeMatchCreateStatement(stmt model.MatchCreateStatement, schemaCtx SchemaContext, params map[string]any) error {
	if len(stmt.Matches) < 2 {
		return fmt.Errorf("match create requires at least two node patterns")
	}
	defined := map[string]struct{}{}
	schemaState := newSchemaState(schemaCtx)
	for _, pattern := range stmt.Matches {
		if pattern.Variable == "" {
			return fmt.Errorf("matched node variable is required")
		}
		if _, exists := defined[pattern.Variable]; exists {
			return fmt.Errorf("duplicate variable %q", pattern.Variable)
		}
		defined[pattern.Variable] = struct{}{}
		if err := analyzePatternProperties(pattern.Properties, params); err != nil {
			return err
		}
		if err := schemaState.analyzeNodePattern(pattern); err != nil {
			return err
		}
	}
	if _, ok := defined[stmt.Create.FromVariable]; !ok {
		return fmt.Errorf("create source variable %q is not defined", stmt.Create.FromVariable)
	}
	if _, ok := defined[stmt.Create.ToVariable]; !ok {
		return fmt.Errorf("create target variable %q is not defined", stmt.Create.ToVariable)
	}
	if len(stmt.Create.Relationship.Labels) == 0 {
		return fmt.Errorf("create relationship requires at least one label")
	}
	edgeTypes, err := schemaState.analyzeRelationshipPattern(stmt.Create.Relationship)
	if err != nil {
		return err
	}
	if err := analyzePatternProperties(stmt.Create.Relationship.Properties, params); err != nil {
		return fmt.Errorf("relationship pattern: %w", err)
	}
	if err := schemaState.validateRelationshipEndpoints(edgeTypes, stmt.Create.FromVariable, stmt.Create.ToVariable); err != nil {
		return err
	}
	return nil
}

func analyzeMergeNodeStatement(stmt model.MergeNodeStatement, schemaCtx SchemaContext, params map[string]any) error {
	if stmt.Pattern.Variable == "" {
		return fmt.Errorf("merge node variable is required")
	}
	if len(stmt.Pattern.Labels) == 0 && len(stmt.Pattern.Properties) == 0 {
		return fmt.Errorf("merge node requires at least one label or property")
	}
	if err := analyzePatternProperties(stmt.Pattern.Properties, params); err != nil {
		return err
	}
	if stmt.FetchFirst != nil && stmt.FetchFirst.Count <= 0 {
		return fmt.Errorf("fetch first count must be positive")
	}
	schemaState := newSchemaState(schemaCtx)
	if err := schemaState.analyzeNodePattern(stmt.Pattern); err != nil {
		return err
	}
	return validateReturns(stmt.Returns, map[string]struct{}{stmt.Pattern.Variable: {}}, schemaState)
}

func analyzeMatchSetStatement(stmt model.MatchSetStatement, schemaCtx SchemaContext, params map[string]any) error {
	if len(stmt.Assignments) == 0 {
		return fmt.Errorf("set statement requires at least one assignment")
	}
	if err := analyzeMatchStatement(model.MatchStatement{MatchPattern: stmt.MatchPattern, Where: stmt.Where, Returns: stmt.Returns, ReturnGraph: stmt.ReturnGraph, FetchFirst: stmt.FetchFirst}, schemaCtx, params); err != nil {
		return err
	}
	defined := definedVariables(stmt.MatchPattern)
	for _, assignment := range stmt.Assignments {
		if assignment.Variable == "" {
			return fmt.Errorf("set assignment variable cannot be empty")
		}
		if _, ok := defined[assignment.Variable]; !ok {
			return fmt.Errorf("set variable %q is not defined", assignment.Variable)
		}
		if assignment.Property == "" {
			return fmt.Errorf("set property cannot be empty")
		}
		switch assignment.Namespace {
		case "", "properties", "payload":
		default:
			return fmt.Errorf("unsupported set namespace %q", assignment.Namespace)
		}
		if err := analyzeValue(assignment.Value, params); err != nil {
			return fmt.Errorf("set property %q: %w", assignment.Property, err)
		}
	}
	return nil
}

func analyzeMatchDeleteStatement(stmt model.MatchDeleteStatement, schemaCtx SchemaContext, params map[string]any) error {
	if len(stmt.Targets) == 0 {
		return fmt.Errorf("delete statement requires at least one target")
	}
	if err := analyzeMatchStatement(model.MatchStatement{MatchPattern: stmt.MatchPattern, Where: stmt.Where, Returns: stmt.Returns, ReturnGraph: stmt.ReturnGraph, FetchFirst: stmt.FetchFirst}, schemaCtx, params); err != nil {
		return err
	}
	defined := definedVariables(stmt.MatchPattern)
	seen := map[string]struct{}{}
	for _, target := range stmt.Targets {
		if _, ok := defined[target]; !ok {
			return fmt.Errorf("delete variable %q is not defined", target)
		}
		if _, ok := seen[target]; ok {
			return fmt.Errorf("duplicate delete variable %q", target)
		}
		seen[target] = struct{}{}
	}
	return nil
}

func analyzeMatchMergeRelationshipStatement(stmt model.MatchMergeRelationshipStatement, schemaCtx SchemaContext, params map[string]any) error {
	if len(stmt.Matches) < 2 {
		return fmt.Errorf("match merge requires at least two node patterns")
	}
	if stmt.FetchFirst != nil && stmt.FetchFirst.Count <= 0 {
		return fmt.Errorf("fetch first count must be positive")
	}
	defined := map[string]struct{}{}
	schemaState := newSchemaState(schemaCtx)
	for _, pattern := range stmt.Matches {
		if pattern.Variable == "" {
			return fmt.Errorf("matched node variable is required")
		}
		if _, exists := defined[pattern.Variable]; exists {
			return fmt.Errorf("duplicate variable %q", pattern.Variable)
		}
		if len(pattern.Properties) == 0 {
			return fmt.Errorf("match merge endpoint %q requires at least one identifying property", pattern.Variable)
		}
		defined[pattern.Variable] = struct{}{}
		if err := analyzePatternProperties(pattern.Properties, params); err != nil {
			return err
		}
		if err := schemaState.analyzeNodePattern(pattern); err != nil {
			return err
		}
	}
	if _, ok := defined[stmt.Merge.FromVariable]; !ok {
		return fmt.Errorf("merge source variable %q is not defined", stmt.Merge.FromVariable)
	}
	if _, ok := defined[stmt.Merge.ToVariable]; !ok {
		return fmt.Errorf("merge target variable %q is not defined", stmt.Merge.ToVariable)
	}
	if len(stmt.Merge.Relationship.Labels) == 0 {
		return fmt.Errorf("merge relationship requires at least one label")
	}
	edgeTypes, err := schemaState.analyzeRelationshipPattern(stmt.Merge.Relationship)
	if err != nil {
		return err
	}
	if err := analyzePatternProperties(stmt.Merge.Relationship.Properties, params); err != nil {
		return fmt.Errorf("relationship pattern: %w", err)
	}
	if err := schemaState.validateRelationshipEndpoints(edgeTypes, stmt.Merge.FromVariable, stmt.Merge.ToVariable); err != nil {
		return err
	}
	if stmt.Merge.Relationship.Variable != "" {
		defined[stmt.Merge.Relationship.Variable] = struct{}{}
	}
	return validateReturns(stmt.Returns, defined, schemaState)
}

func definedVariables(pattern model.MatchPattern) map[string]struct{} {
	defined := map[string]struct{}{}
	if pattern.Start.Variable != "" {
		defined[pattern.Start.Variable] = struct{}{}
	}
	segments := pattern.Segments
	if len(segments) == 0 && pattern.Relationship != nil && pattern.End != nil {
		segments = []model.PathSegment{{Relationship: *pattern.Relationship, Node: *pattern.End}}
	}
	for _, segment := range segments {
		if segment.Relationship.Variable != "" {
			defined[segment.Relationship.Variable] = struct{}{}
		}
		if segment.Node.Variable != "" {
			defined[segment.Node.Variable] = struct{}{}
		}
	}
	return defined
}

func analyzeMatchStatement(stmt model.MatchStatement, schemaCtx SchemaContext, params map[string]any) error {
	pattern := stmt.MatchPattern
	if pattern.Start.Variable == "" && pattern.Relationship == nil {
		pattern.Start = stmt.Pattern
	}
	if pattern.Start.Variable == "" {
		return fmt.Errorf("match node variable is required")
	}
	defined := map[string]struct{}{pattern.Start.Variable: {}}
	if pattern.PathVariable != "" {
		if pattern.PathVariable == pattern.Start.Variable {
			return fmt.Errorf("path variable %q conflicts with node variable", pattern.PathVariable)
		}
		defined[pattern.PathVariable] = struct{}{}
	}
	schemaState := newSchemaState(schemaCtx)
	if err := schemaState.analyzeNodePattern(pattern.Start); err != nil {
		return err
	}
	segments := pattern.Segments
	if len(segments) == 0 && pattern.Relationship != nil {
		if pattern.End == nil {
			return fmt.Errorf("relationship pattern requires target node")
		}
		segments = []model.PathSegment{{Relationship: *pattern.Relationship, Node: *pattern.End}}
	}
	if pattern.PathVariable != "" && len(segments) == 0 {
		return fmt.Errorf("path binding requires a relationship path")
	}
	if len(segments) > 0 {
		fromVar := pattern.Start.Variable
		for _, segment := range segments {
			if segment.Node.Variable == "" {
				return fmt.Errorf("relationship target variable is required")
			}
			if _, exists := defined[segment.Node.Variable]; exists {
				return fmt.Errorf("duplicate variable %q", segment.Node.Variable)
			}
			defined[segment.Node.Variable] = struct{}{}
			if segment.Relationship.Quantifier != nil {
				max := segment.Relationship.Quantifier.Max
				if segment.Relationship.Quantifier.Min < 0 || (max != -1 && max < segment.Relationship.Quantifier.Min) || max > 5 {
					return fmt.Errorf("relationship quantifier must be within 0..5 or use an open upper bound")
				}
				if segment.Relationship.Variable != "" {
					return fmt.Errorf("relationship variables are not supported on variable-length traversals")
				}
			}
			if segment.Relationship.Variable != "" {
				if _, exists := defined[segment.Relationship.Variable]; exists {
					return fmt.Errorf("duplicate variable %q", segment.Relationship.Variable)
				}
				defined[segment.Relationship.Variable] = struct{}{}
			}
			edgeTypes, err := schemaState.analyzeRelationshipPattern(segment.Relationship)
			if err != nil {
				return err
			}
			if err := analyzePatternProperties(segment.Relationship.Properties, params); err != nil {
				return fmt.Errorf("relationship pattern: %w", err)
			}
			if err := analyzePatternProperties(segment.Node.Properties, params); err != nil {
				return fmt.Errorf("target node pattern: %w", err)
			}
			if err := schemaState.analyzeNodePattern(segment.Node); err != nil {
				return err
			}
			if err := schemaState.validateRelationshipEndpoints(edgeTypes, fromVar, segment.Node.Variable); err != nil {
				return err
			}
			fromVar = segment.Node.Variable
		}
	}
	if stmt.Search != nil {
		if err := analyzeSearchClause(*stmt.Search, defined, params); err != nil {
			return err
		}
	}
	if len(stmt.Returns) == 0 {
		return fmt.Errorf("match statement requires at least one return item")
	}
	seenOutputs := map[string]struct{}{}
	for _, ret := range stmt.Returns {
		kind := ret.Kind
		if kind == "" {
			kind = model.ReturnVariable
		}
		if kind == model.ReturnAggregate {
			if err := validateAggregateReturn(ret, defined); err != nil {
				return err
			}
			outputName := returnOutputName(ret)
			if _, exists := seenOutputs[outputName]; exists {
				return fmt.Errorf("duplicate return output name %q", outputName)
			}
			seenOutputs[outputName] = struct{}{}
			continue
		}
		if kind == model.ReturnScore || kind == model.ReturnRank || kind == model.ReturnEvidence {
			if stmt.Search == nil || ret.SearchAlias == "" || ret.SearchAlias != stmt.Search.HitAlias {
				return fmt.Errorf("%s requires the active search alias", kind)
			}
			outputName := returnOutputName(ret)
			if _, exists := seenOutputs[outputName]; exists {
				return fmt.Errorf("duplicate return output name %q", outputName)
			}
			seenOutputs[outputName] = struct{}{}
			continue
		}
		if ret.Variable == "" {
			return fmt.Errorf("return variable cannot be empty")
		}
		outputName := returnOutputName(ret)
		if _, exists := seenOutputs[outputName]; exists {
			return fmt.Errorf("duplicate return output name %q", outputName)
		}
		seenOutputs[outputName] = struct{}{}
		if _, ok := defined[ret.Variable]; !ok {
			return fmt.Errorf("return variable %q is not defined", ret.Variable)
		}
		switch kind {
		case model.ReturnVariable:
		case model.ReturnProperty:
			if ret.Variable == pattern.PathVariable {
				return fmt.Errorf("path variable %q does not support property projection", ret.Variable)
			}
			if ret.Property == "" {
				return fmt.Errorf("return property cannot be empty")
			}
			switch ret.Namespace {
			case "", "properties", "payload", "meta":
			default:
				return fmt.Errorf("unsupported return namespace %q", ret.Namespace)
			}
			if err := schemaState.validateReturn(ret); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported return item kind %q", kind)
		}
	}
	for _, order := range stmt.OrderBy {
		if order.SearchFunction != "" {
			if stmt.Search == nil || order.Variable != stmt.Search.HitAlias {
				return fmt.Errorf("order by %s requires the active search alias", order.SearchFunction)
			}
			if order.SearchFunction != model.ReturnScore && order.SearchFunction != model.ReturnRank {
				return fmt.Errorf("order by retrieval function %q is not sortable", order.SearchFunction)
			}
			switch order.Direction {
			case "", model.SortAscending, model.SortDescending:
			default:
				return fmt.Errorf("unsupported order by direction %q", order.Direction)
			}
			continue
		}
		if order.Variable == "" || order.Property == "" {
			return fmt.Errorf("order by item requires variable and property")
		}
		if _, ok := defined[order.Variable]; !ok {
			return fmt.Errorf("order by variable %q is not defined", order.Variable)
		}
		switch order.Namespace {
		case "", "properties", "payload", "meta":
		default:
			return fmt.Errorf("unsupported order by namespace %q", order.Namespace)
		}
		switch order.Direction {
		case "", model.SortAscending, model.SortDescending:
		default:
			return fmt.Errorf("unsupported order by direction %q", order.Direction)
		}
		if err := schemaState.validateWhereProperty(order.Variable, order.Namespace, order.Property); err != nil {
			return err
		}
	}
	if stmt.FetchFirst != nil && stmt.FetchFirst.Count <= 0 {
		return fmt.Errorf("fetch first count must be positive")
	}
	if stmt.Offset != nil && stmt.Offset.Count < 0 {
		return fmt.Errorf("offset count must be non-negative")
	}
	if stmt.Where != nil {
		if stmt.Where.Expr == nil && len(stmt.Where.Predicates) == 0 && len(stmt.Where.NullPredicates) == 0 && len(stmt.Where.StringPredicates) == 0 && len(stmt.Where.TextPredicates) == 0 && len(stmt.Where.SemanticPredicates) == 0 {
			return fmt.Errorf("where clause requires at least one predicate")
		}
		for _, predicate := range stmt.Where.NullPredicates {
			if _, ok := defined[predicate.Variable]; !ok {
				return fmt.Errorf("where variable %q is not defined", predicate.Variable)
			}
			if predicate.Property == "" {
				return fmt.Errorf("null predicate requires field")
			}
			switch predicate.Namespace {
			case "", "properties", "payload", "meta":
			default:
				return fmt.Errorf("unsupported null predicate namespace %q", predicate.Namespace)
			}
		}
		for _, predicate := range stmt.Where.StringPredicates {
			if _, ok := defined[predicate.Variable]; !ok {
				return fmt.Errorf("where variable %q is not defined", predicate.Variable)
			}
			if predicate.Property == "" || predicate.Query == "" {
				return fmt.Errorf("string predicate requires field and query")
			}
			switch predicate.Namespace {
			case "", "properties", "payload", "meta":
			default:
				return fmt.Errorf("unsupported string predicate namespace %q", predicate.Namespace)
			}
		}
		for _, predicate := range stmt.Where.TextPredicates {
			if _, ok := defined[predicate.Variable]; !ok {
				return fmt.Errorf("where variable %q is not defined", predicate.Variable)
			}
			if predicate.Property == "" || predicate.Query == "" {
				return fmt.Errorf("text predicate requires field and query")
			}
			switch predicate.Namespace {
			case "", "properties", "payload", "meta":
			default:
				return fmt.Errorf("unsupported text predicate namespace %q", predicate.Namespace)
			}
			if err := schemaState.validateWhereProperty(predicate.Variable, predicate.Namespace, predicate.Property); err != nil {
				return err
			}
		}
		for _, predicate := range stmt.Where.SemanticPredicates {
			if _, ok := defined[predicate.Variable]; !ok {
				return fmt.Errorf("where variable %q is not defined", predicate.Variable)
			}
			if predicate.Query == "" || predicate.TopK <= 0 {
				return fmt.Errorf("semantic predicate requires query and positive top k")
			}
		}
		for _, predicate := range stmt.Where.Predicates {
			if predicate.Variable == "" {
				return fmt.Errorf("where predicate variable cannot be empty")
			}
			if _, ok := defined[predicate.Variable]; !ok {
				return fmt.Errorf("where variable %q is not defined", predicate.Variable)
			}
			if predicate.Property == "" {
				return fmt.Errorf("where property cannot be empty")
			}
			if err := analyzeValue(predicate.Value, params); err != nil {
				return fmt.Errorf("where property %q: %w", predicate.Property, err)
			}
			if err := schemaState.validateWhereProperty(predicate.Variable, "properties", predicate.Property); err != nil {
				return err
			}
		}
	}
	if err := analyzePatternProperties(pattern.Start.Properties, params); err != nil {
		return err
	}
	return nil
}

func analyzeSearchClause(search model.SearchClause, defined map[string]struct{}, params map[string]any) error {
	if _, ok := defined[search.TargetAlias]; !ok {
		return fmt.Errorf("search target %q is not defined", search.TargetAlias)
	}
	if search.HitAlias == "" {
		return fmt.Errorf("search alias is required")
	}
	if _, exists := defined[search.HitAlias]; exists {
		return fmt.Errorf("search alias %q conflicts with a graph variable", search.HitAlias)
	}
	if search.Kind == model.SearchProfile {
		if search.ProfileID == "" {
			return fmt.Errorf("search profile id is required")
		}
		if len(search.ProfileParameters) == 0 {
			return fmt.Errorf("search profile parameters are required")
		}
		for name, parameter := range search.ProfileParameters {
			if strings.TrimSpace(name) == "" || strings.TrimSpace(parameter) == "" {
				return fmt.Errorf("search profile parameter binding is invalid")
			}
			if _, ok := params[parameter]; !ok {
				return fmt.Errorf("missing parameter %q", parameter)
			}
		}
		return nil
	}
	if search.IndexID == "" {
		return fmt.Errorf("search index id is required")
	}
	if search.QueryParameter == "" {
		return fmt.Errorf("search query parameter is required")
	}
	query, ok := params[search.QueryParameter]
	if !ok {
		return fmt.Errorf("missing parameter %q", search.QueryParameter)
	}
	switch search.Kind {
	case model.SearchLexical:
		if search.InputKind != model.SearchInputText {
			return fmt.Errorf("lexical SEARCH requires QUERY TEXT")
		}
		if _, ok := query.(string); !ok {
			return fmt.Errorf("lexical search parameter %q must be text", search.QueryParameter)
		}
	case model.SearchVector:
		switch search.InputKind {
		case model.SearchInputText:
			if _, ok := query.(string); !ok {
				return fmt.Errorf("vector text parameter %q must be text", search.QueryParameter)
			}
		case model.SearchInputVector:
			if _, ok := query.(queryparameter.TypedVector); !ok {
				return fmt.Errorf("vector search parameter %q must be a typed Float32 vector", search.QueryParameter)
			}
		default:
			return fmt.Errorf("unsupported vector search input %q", search.InputKind)
		}
	default:
		return fmt.Errorf("unsupported search kind %q", search.Kind)
	}
	if search.TopParameter != "" {
		top, ok := params[search.TopParameter]
		if !ok {
			return fmt.Errorf("missing parameter %q", search.TopParameter)
		}
		if !positiveIntegralParameter(top) {
			return fmt.Errorf("search TOP parameter %q must be a positive integer", search.TopParameter)
		}
	}
	return nil
}

func positiveIntegralParameter(value any) bool {
	switch typed := value.(type) {
	case int:
		return typed > 0
	case int32:
		return typed > 0
	case int64:
		return typed > 0
	case uint:
		return typed > 0
	case uint32:
		return typed > 0
	case uint64:
		return typed > 0
	case float32:
		return typed > 0 && typed == float32(math.Trunc(float64(typed)))
	case float64:
		return typed > 0 && typed == math.Trunc(typed)
	default:
		return false
	}
}

func validateReturns(returns []model.ReturnItem, defined map[string]struct{}, schemaState schemaState) error {
	if len(returns) == 0 {
		return fmt.Errorf("statement requires at least one return item")
	}
	seenOutputs := map[string]struct{}{}
	for _, ret := range returns {
		kind := ret.Kind
		if kind == "" {
			kind = model.ReturnVariable
		}
		if kind == model.ReturnAggregate {
			if err := validateAggregateReturn(ret, defined); err != nil {
				return err
			}
			outputName := returnOutputName(ret)
			if _, exists := seenOutputs[outputName]; exists {
				return fmt.Errorf("duplicate return output name %q", outputName)
			}
			seenOutputs[outputName] = struct{}{}
			continue
		}
		if ret.Variable == "" {
			return fmt.Errorf("return variable cannot be empty")
		}
		if _, ok := defined[ret.Variable]; !ok {
			return fmt.Errorf("return variable %q is not defined", ret.Variable)
		}
		outputName := returnOutputName(ret)
		if _, exists := seenOutputs[outputName]; exists {
			return fmt.Errorf("duplicate return output name %q", outputName)
		}
		seenOutputs[outputName] = struct{}{}
		switch kind {
		case model.ReturnVariable:
		case model.ReturnProperty:
			if ret.Property == "" {
				return fmt.Errorf("return property cannot be empty")
			}
			switch ret.Namespace {
			case "", "properties", "payload", "meta":
			default:
				return fmt.Errorf("unsupported return namespace %q", ret.Namespace)
			}
			if err := schemaState.validateReturn(ret); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported return item kind %q", kind)
		}
	}
	return nil
}

func validateAggregateReturn(ret model.ReturnItem, defined map[string]struct{}) error {
	switch ret.Aggregate {
	case "count", "sum", "avg", "min", "max":
	default:
		return fmt.Errorf("unsupported aggregate function %q", ret.Aggregate)
	}
	if ret.AggregateStar {
		if ret.Aggregate != "count" {
			return fmt.Errorf("%s(*) is not supported", ret.Aggregate)
		}
		return nil
	}
	if ret.AggregateAlias == "" {
		return fmt.Errorf("aggregate variable cannot be empty")
	}
	if _, ok := defined[ret.AggregateAlias]; !ok {
		return fmt.Errorf("aggregate variable %q is not defined", ret.AggregateAlias)
	}
	if ret.Aggregate != "count" && ret.AggregateProperty == "" {
		return fmt.Errorf("%s aggregate requires a property argument", ret.Aggregate)
	}
	return nil
}

func returnOutputName(ret model.ReturnItem) string {
	if ret.OutputName != "" {
		return ret.OutputName
	}
	if ret.Kind == model.ReturnAggregate {
		if ret.OutputName != "" {
			return ret.OutputName
		}
		if ret.Aggregate != "" {
			return ret.Aggregate
		}
		return "count"
	}
	switch ret.Kind {
	case model.ReturnScore:
		return "score"
	case model.ReturnRank:
		return "rank"
	case model.ReturnEvidence:
		return "evidence"
	}
	if ret.Kind == model.ReturnProperty {
		if ret.Namespace != "" {
			return ret.Variable + "." + ret.Namespace + "." + ret.Property
		}
		return ret.Variable + "." + ret.Property
	}
	return ret.Variable
}

func analyzePatternProperties(properties []model.Property, params map[string]any) error {
	seenProperties := map[string]struct{}{}
	for _, prop := range properties {
		if prop.Key == "" {
			return fmt.Errorf("property key cannot be empty")
		}
		if _, exists := seenProperties[prop.Key]; exists {
			return fmt.Errorf("duplicate property key %q", prop.Key)
		}
		seenProperties[prop.Key] = struct{}{}
		if err := analyzeValue(prop.Value, params); err != nil {
			return fmt.Errorf("property %q: %w", prop.Key, err)
		}
	}
	return nil
}

func analyzeValue(value model.Value, params map[string]any) error {
	switch value.Kind {
	case model.StringValue:
		if _, ok := value.Value.(string); !ok {
			return fmt.Errorf("string value kind requires string payload")
		}
	case model.IntValue:
		if _, ok := value.Value.(int64); !ok {
			return fmt.Errorf("int value kind requires int64 payload")
		}
	case model.FloatValue:
		if _, ok := value.Value.(float64); !ok {
			return fmt.Errorf("float value kind requires float64 payload")
		}
	case model.BoolValue:
		if _, ok := value.Value.(bool); !ok {
			return fmt.Errorf("bool value kind requires bool payload")
		}
	case model.NullValue:
		if value.Value != nil {
			return fmt.Errorf("null value kind requires nil payload")
		}
	case model.ParameterValue:
		name, ok := value.Value.(string)
		if !ok || name == "" {
			return fmt.Errorf("parameter value kind requires parameter name")
		}
		param, ok := params[name]
		if !ok {
			return fmt.Errorf("missing parameter %q", name)
		}
		switch param.(type) {
		case nil, string, int, int32, int64, uint, uint32, uint64, float32, float64, bool, []any, map[string]any:
		default:
			return fmt.Errorf("parameter %q has unsupported value type %T", name, param)
		}
	default:
		return fmt.Errorf("unsupported value kind %q", value.Kind)
	}
	return nil
}
