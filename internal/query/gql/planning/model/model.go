// Package model defines execution-oriented GQL plan structures.
package model

import "github.com/myceldb/mycel/internal/query/gql/analysis"

// Plan is the execution-oriented output of GQL planning.
type Plan struct {
	AccessMode analysis.AccessMode
	Operations []Operation
}

// Operation is implemented by all planned operation types.
type Operation interface {
	operation()
}

// InsertNodeOperation inserts one graph node with optional labels/properties.
type InsertNodeOperation struct {
	Variable   string
	Labels     []string
	Properties map[string]any
}

func (InsertNodeOperation) operation() {}

// QueryNodesOperation returns nodes matching optional labels/properties.
// SourceComparisons and SourcePatternProperties on read operations preserve
// namespaced equality, colliding property equality, and inline-pattern
// distinctions that legacy property folding cannot encode. Legacy execution
// ignores this normalization metadata.
type QueryNodesOperation struct {
	Variable                string
	Labels                  []string
	Properties              map[string]any
	Returns                 []ReturnItem
	Aggregates              []AggregateItem
	Distinct                bool
	Offset                  int64
	Limit                   int64
	Predicate               *PredicateExpr
	ComparisonPredicates    []ComparisonPredicate
	SourceComparisons       []ComparisonPredicate
	SourcePatternProperties map[string]map[string]any
	NullPredicates          []NullPredicate
	StringPredicates        []StringPredicate
	TextPredicates          []TextContainsPredicate
	SemanticPredicates      []SemanticSimilarPredicate
	Search                  *SearchSpec
	OrderBy                 []OrderItem
}

// SearchSpec retains structural resource identities and parameter names while
// excluding request values from the planned template.
type SearchSpec struct {
	TargetAlias       string
	Kind              string
	IndexID           string
	IndexVersionID    string
	InputKind         string
	QueryParameter    string
	TopParameter      string
	HitAlias          string
	ProfileID         string
	ProfileVersionID  string
	ProfileParameters map[string]string
}

func (QueryNodesOperation) operation() {}

// QueryPatternOperation returns rows matching a node-edge-node pattern.
type QueryPatternOperation struct {
	Start                   NodePattern
	Relationship            RelationshipPattern
	End                     NodePattern
	Returns                 []ReturnItem
	Aggregates              []AggregateItem
	Distinct                bool
	Offset                  int64
	Limit                   int64
	Predicate               *PredicateExpr
	ComparisonPredicates    []ComparisonPredicate
	SourceComparisons       []ComparisonPredicate
	SourcePatternProperties map[string]map[string]any
	NullPredicates          []NullPredicate
	StringPredicates        []StringPredicate
	TextPredicates          []TextContainsPredicate
	SemanticPredicates      []SemanticSimilarPredicate
	Search                  *SearchSpec
	OrderBy                 []OrderItem
}

func (QueryPatternOperation) operation() {}

type QueryPathOperation struct {
	PathVariable            string
	Start                   NodePattern
	Segments                []PathSegment
	Returns                 []ReturnItem
	Aggregates              []AggregateItem
	ReturnGraph             bool
	Distinct                bool
	Offset                  int64
	Limit                   int64
	Predicate               *PredicateExpr
	ComparisonPredicates    []ComparisonPredicate
	SourceComparisons       []ComparisonPredicate
	SourcePatternProperties map[string]map[string]any
	NullPredicates          []NullPredicate
	StringPredicates        []StringPredicate
	TextPredicates          []TextContainsPredicate
	SemanticPredicates      []SemanticSimilarPredicate
	Search                  *SearchSpec
	OrderBy                 []OrderItem
}

func (QueryPathOperation) operation() {}

// MergeNodeOperation matches or creates one node.
type MergeNodeOperation struct {
	Variable    string
	Labels      []string
	Properties  map[string]any
	Returns     []ReturnItem
	ReturnGraph bool
	Limit       int64
}

func (MergeNodeOperation) operation() {}

// MatchSetOperation updates properties or payload fields on matched nodes/edges.
type MatchSetOperation struct {
	Start                NodePattern
	Segments             []PathSegment
	Assignments          []SetAssignment
	Returns              []ReturnItem
	ReturnGraph          bool
	Limit                int64
	Predicate            *PredicateExpr
	ComparisonPredicates []ComparisonPredicate
	NullPredicates       []NullPredicate
	StringPredicates     []StringPredicate
	TextPredicates       []TextContainsPredicate
	SemanticPredicates   []SemanticSimilarPredicate
}

func (MatchSetOperation) operation() {}

// MatchDeleteOperation deletes matched nodes/edges.
type MatchDeleteOperation struct {
	Start                NodePattern
	Segments             []PathSegment
	Targets              []string
	Returns              []ReturnItem
	ReturnGraph          bool
	Limit                int64
	Predicate            *PredicateExpr
	ComparisonPredicates []ComparisonPredicate
	NullPredicates       []NullPredicate
	StringPredicates     []StringPredicate
	TextPredicates       []TextContainsPredicate
	SemanticPredicates   []SemanticSimilarPredicate
}

func (MatchDeleteOperation) operation() {}

// MatchMergeRelationshipOperation matches or creates relationships between matched nodes.
type MatchMergeRelationshipOperation struct {
	Matches      []NodePattern
	Relationship CreateRelationshipOperation
	Returns      []ReturnItem
	ReturnGraph  bool
	Limit        int64
}

func (MatchMergeRelationshipOperation) operation() {}

// SetAssignment updates one field on a matched variable.
type SetAssignment struct {
	Variable  string
	Namespace string
	Property  string
	Value     any
}

type PathSegment struct {
	Relationship RelationshipPattern
	Node         NodePattern
}

type PathValue struct {
	Nodes []NodePattern
	Edges []RelationshipPattern
}

// MatchCreateRelationshipOperation creates relationships between matched nodes.
type MatchCreateRelationshipOperation struct {
	Matches      []NodePattern
	Relationship CreateRelationshipOperation
}

func (MatchCreateRelationshipOperation) operation() {}

type CreateRelationshipOperation struct {
	Variable     string
	FromVariable string
	ToVariable   string
	Labels       []string
	Properties   map[string]any
}

type NodePattern struct {
	Variable   string
	Labels     []string
	Properties map[string]any
}

type RelationshipDirection string

const (
	RelationshipOutgoing   RelationshipDirection = "outgoing"
	RelationshipIncoming   RelationshipDirection = "incoming"
	RelationshipUndirected RelationshipDirection = "undirected"
)

type RelationshipPattern struct {
	Variable   string
	Labels     []string
	Properties map[string]any
	Direction  RelationshipDirection
	Quantifier *RelationshipQuantifier
}

type RelationshipQuantifier struct {
	Min int
	Max int
}

type ReturnItemKind string

const (
	ReturnVariable  ReturnItemKind = "variable"
	ReturnProperty  ReturnItemKind = "property"
	ReturnAggregate ReturnItemKind = "aggregate"
	ReturnScore     ReturnItemKind = "score"
	ReturnRank      ReturnItemKind = "rank"
	ReturnEvidence  ReturnItemKind = "evidence"
)

type ReturnItem struct {
	Kind               ReturnItemKind
	Variable           string
	Namespace          string
	Property           string
	OutputName         string
	Aggregate          string
	AggregateStar      bool
	AggregateAlias     string
	AggregateNamespace string
	AggregateProperty  string
	SearchAlias        string
}

type AggregateItem struct {
	Function  string
	Star      bool
	Alias     string
	Namespace string
	Property  string
	Output    string
}

type ComparisonPredicate struct {
	Variable  string
	Namespace string
	Property  string
	Operator  ComparisonOperator
	Value     any
}

type ComparisonOperator string

const (
	ComparisonEqual              ComparisonOperator = "="
	ComparisonNotEqual           ComparisonOperator = "!="
	ComparisonLessThan           ComparisonOperator = "<"
	ComparisonLessThanOrEqual    ComparisonOperator = "<="
	ComparisonGreaterThan        ComparisonOperator = ">"
	ComparisonGreaterThanOrEqual ComparisonOperator = ">="
)

type NullPredicate struct {
	Variable  string
	Namespace string
	Property  string
	IsNull    bool
}

type StringPredicateOperator string

const (
	StringContains   StringPredicateOperator = "contains"
	StringStartsWith StringPredicateOperator = "starts_with"
	StringEndsWith   StringPredicateOperator = "ends_with"
)

type StringPredicate struct {
	Variable  string
	Namespace string
	Property  string
	Operator  StringPredicateOperator
	Query     string
}

type TextContainsPredicate struct {
	Variable  string
	Namespace string
	Property  string
	Query     string
}

type PredicateOp string

const (
	PredicateLeaf PredicateOp = "leaf"
	PredicateAnd  PredicateOp = "and"
	PredicateOr   PredicateOp = "or"
	PredicateNot  PredicateOp = "not"
)

type PredicateExpr struct {
	Op    PredicateOp
	Terms []PredicateExpr
	Leaf  *PredicateLeafExpr
}

// ContainsNot reports whether a predicate would require a bounded native plan.
func (p *PredicateExpr) ContainsNot() bool {
	if p == nil {
		return false
	}
	if p.Op == PredicateNot {
		return true
	}
	for i := range p.Terms {
		if p.Terms[i].ContainsNot() {
			return true
		}
	}
	return false
}

type PredicateLeafKind string

const (
	PredicateLeafComparison PredicateLeafKind = "comparison"
	PredicateLeafNull       PredicateLeafKind = "null"
	PredicateLeafString     PredicateLeafKind = "string"
	PredicateLeafText       PredicateLeafKind = "text"
	PredicateLeafSemantic   PredicateLeafKind = "semantic"
)

type PredicateLeafExpr struct {
	Kind       PredicateLeafKind
	Comparison *ComparisonPredicate
	Null       *NullPredicate
	String     *StringPredicate
	Text       *TextContainsPredicate
	Semantic   *SemanticSimilarPredicate
}

type SemanticSimilarPredicate struct {
	Variable string
	Query    string
	TopK     int64
}

type SortDirection string

const (
	SortAscending  SortDirection = "asc"
	SortDescending SortDirection = "desc"
)

type OrderItem struct {
	Variable       string
	Namespace      string
	Property       string
	SearchFunction ReturnItemKind
	Direction      SortDirection
}
