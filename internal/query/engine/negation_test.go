package engine_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	graph "github.com/myceldb/mycel/internal/graph/model"
	querybinding "github.com/myceldb/mycel/internal/query/binding"
	queryengine "github.com/myceldb/mycel/internal/query/engine"
	queryexecution "github.com/myceldb/mycel/internal/query/execution"
	"github.com/myceldb/mycel/internal/query/gql"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
	queryphysical "github.com/myceldb/mycel/internal/query/physical"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

type negationLookup struct {
	tx    sessionmodel.GraphTransaction
	nodes map[string]graph.Node
	calls []string
	err   error
	hook  func()
}

func (a *negationLookup) LookupNode(ctx context.Context, tx sessionmodel.GraphTransaction, id string) (graph.Node, bool, error) {
	if tx != a.tx {
		return graph.Node{}, false, errors.New("wrong transaction view")
	}
	a.calls = append(a.calls, id)
	if a.hook != nil {
		a.hook()
	}
	if err := ctx.Err(); err != nil {
		return graph.Node{}, false, err
	}
	node, found := a.nodes[id]
	return node, found, a.err
}

func negationID(i int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", i) }

func TestBoundedNegationNativePages(t *testing.T) {
	ctx := context.Background()
	tx := indexedTransaction()
	lookup := &negationLookup{tx: tx, nodes: map[string]graph.Node{}}
	for i, props := range []map[string]any{
		{"name": "one", "kind": "blocked"},
		{"name": "two", "tags": []string{"hold"}, "rank": 7},
		{"name": "three", "tags": []string{"hold"}},
		{"name": "four", "kind": nil},
		{"name": "five"},
	} {
		id := negationID(i + 1)
		lookup.nodes[id] = graph.Node{ID: uuid.MustParse(id), DomainID: graph.DomainID(uuid.MustParse(tx.DomainID)), Labels: []string{"Document"}, Properties: props}
	}
	// ID 6 is not visible at this view; a NOT predicate must not turn an
	// absent candidate into a row. ID 0 must never be read at all.
	lookup.nodes[negationID(0)] = graph.Node{ID: uuid.MustParse(negationID(0)), Labels: []string{"Document"}}
	eng := queryengine.New(queryengine.Ports{NegationNodes: lookup, Indexes: panicIndexReader{}})
	if !eng.Capabilities().BoundedNegation {
		t.Fatal("configured point lookup did not enable bounded negation")
	}
	q := indexedBaseQuery()
	q.Start.NodeIDs = []string{negationID(6), negationID(5), negationID(4), negationID(3), negationID(2), negationID(1), negationID(1)}
	q.Page = querylogical.PageSpec{Size: 1, Limit: 2}
	rank := querylogical.ParseFieldRef("n", "rank")
	tags := querylogical.ParseFieldRef("n", "tags")
	hasTag := querylogical.LeafPredicate(querylogical.Leaf{Kind: querylogical.LeafHasTag, Field: &tags, Tag: "hold"})
	exists := querylogical.LeafPredicate(querylogical.Leaf{Kind: querylogical.LeafPropertyExists, Field: &rank})
	blocked := indexedComparison("n", "kind", "=", querylogical.NativeValue("blocked"))
	q.Predicate = querylogical.NotPredicate(querylogical.CombinePredicate(querylogical.PredicateOrOp, []querylogical.Predicate{
		*blocked, *querylogical.CombinePredicate(querylogical.PredicateAndOp, []querylogical.Predicate{*hasTag, *exists}),
	}))
	planning := queryengine.PlanningContext{Transaction: tx, Domain: querybinding.DomainPolicy{ExplicitSearchable: true}}
	diagnostics, err := eng.Explain(ctx, planning, querylogical.ReadStatement(q))
	if err != nil || len(lookup.calls) != 0 || diagnostics.FullScan || diagnostics.Plan != "BoundedNodeIDComplement" || len(diagnostics.Indexes) != 1 || !strings.Contains(diagnostics.Indexes[0], "node_id") || !strings.Contains(strings.Join(diagnostics.Operators, " "), "bounded_predicate_complement") {
		t.Fatalf("explain = %+v, calls = %v, err = %v", diagnostics, lookup.calls, err)
	}
	var got []string
	var token string
	for i := 0; i < 2; i++ {
		q.Page.Cursor = token
		prepared, err := eng.Prepare(ctx, planning, querylogical.ReadStatement(q))
		if err != nil {
			t.Fatal(err)
		}
		result, err := eng.Execute(ctx, queryengine.ExecutionContext{Transaction: tx}, prepared)
		if err != nil || len(result.Rows) != 1 || result.Diagnostics.FullScan {
			t.Fatalf("page %d = %+v, %v", i, result, err)
		}
		got = append(got, result.Rows[0].Fields["name"].Scalar.String)
		token = result.NextCursor
		if (token != "") != (i == 0) {
			t.Fatalf("unexpected cursor on page %d: %q", i, token)
		}
		if i == 0 {
			for _, change := range []struct {
				name string
				edit func(*querylogical.Query, *sessionmodel.GraphTransaction)
			}{
				{"principal", func(_ *querylogical.Query, tx *sessionmodel.GraphTransaction) { tx.PrincipalID = "other" }},
				{"transaction", func(_ *querylogical.Query, tx *sessionmodel.GraphTransaction) { tx.ID = "other" }},
				{"revision", func(_ *querylogical.Query, tx *sessionmodel.GraphTransaction) { tx.BaseRevision++ }},
				{"predicate", func(q *querylogical.Query, _ *sessionmodel.GraphTransaction) {
					q.Predicate = querylogical.NotPredicate(blocked)
				}},
				{"legacy", func(q *querylogical.Query, _ *sessionmodel.GraphTransaction) { q.Page.Cursor = "1" }},
			} {
				t.Run(change.name, func(t *testing.T) {
					query, plan := q, planning
					query.Page.Cursor = token
					change.edit(&query, &plan.Transaction)
					p, err := eng.Prepare(ctx, plan, querylogical.ReadStatement(query))
					if err != nil {
						t.Fatal(err)
					}
					before := len(lookup.calls)
					_, err = eng.Execute(ctx, queryengine.ExecutionContext{Transaction: plan.Transaction}, p)
					requireNegationError(t, err, querylogical.ErrorStaleCursor)
					if len(lookup.calls) != before {
						t.Fatal("stale cursor performed lookups")
					}
				})
			}
		}
	}
	if !reflect.DeepEqual(got, []string{"three", "four"}) {
		t.Fatalf("rows = %v", got)
	}
	if slices.Contains(lookup.calls, negationID(0)) {
		t.Fatalf("read outside the bounded universe: %v", lookup.calls)
	}

	// Read the full bounded set to account for absent IDs and show that a
	// missing property satisfies NOT(property_equals).
	q.Page = querylogical.PageSpec{}
	prepared, err := eng.Prepare(ctx, planning, querylogical.ReadStatement(q))
	if err != nil {
		t.Fatal(err)
	}
	result, err := eng.Execute(ctx, queryengine.ExecutionContext{Transaction: tx}, prepared)
	if err != nil || len(result.Rows) != 3 || result.Diagnostics.NodeReadCalls != 6 || result.Diagnostics.IndexEntriesScanned != 6 || result.Diagnostics.NodesLoaded != 5 || result.Rows[2].Fields["name"].Scalar.String != "five" {
		t.Fatalf("full result = %+v, %v", result, err)
	}

	before := len(lookup.calls)
	_, err = eng.Execute(ctx, queryengine.ExecutionContext{Transaction: tx, Budget: queryexecution.Budget{MaxCandidates: 5}}, prepared)
	requireNegationError(t, err, querylogical.ErrorResourceExhausted)
	if len(lookup.calls) != before {
		t.Fatal("candidate budget did not stop access before reads")
	}

	lookup.err = errors.New("snapshot dependency failed")
	_, err = eng.Execute(ctx, queryengine.ExecutionContext{Transaction: tx}, prepared)
	requireNegationError(t, err, querylogical.ErrorDependencyFailure)
	lookup.err = nil
	node := lookup.nodes[negationID(1)]
	wrongDomain := node
	wrongDomain.DomainID = graph.DomainID(uuid.New())
	lookup.nodes[negationID(1)] = wrongDomain
	_, err = eng.Execute(ctx, queryengine.ExecutionContext{Transaction: tx}, prepared)
	requireNegationError(t, err, querylogical.ErrorDependencyFailure)
	lookup.nodes[negationID(1)] = node
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	lookup.hook = cancel
	before = len(lookup.calls)
	_, err = eng.Execute(cancelCtx, queryengine.ExecutionContext{Transaction: tx}, prepared)
	requireNegationError(t, err, querylogical.ErrorCanceled)
	if len(lookup.calls) != before+1 {
		t.Fatal("lookups continued after cancellation")
	}
}

func TestBoundedNegationGQLIDAnchorAndRefusals(t *testing.T) {
	ctx := context.Background()
	tx := indexedTransaction()
	lookup := &negationLookup{tx: tx, nodes: map[string]graph.Node{}}
	id1, id2 := negationID(1), negationID(2)
	domain := graph.DomainID(uuid.MustParse(tx.DomainID))
	lookup.nodes[id1] = graph.Node{ID: uuid.MustParse(id1), DomainID: domain, Labels: []string{"Document"}, Properties: map[string]any{"name": "one"}}
	lookup.nodes[id2] = graph.Node{ID: uuid.MustParse(id2), DomainID: domain, Labels: []string{"Document"}, Properties: map[string]any{"name": "two", "kind": "blocked"}}
	eng := queryengine.New(queryengine.Ports{NegationNodes: lookup})
	planning := queryengine.PlanningContext{Transaction: tx, Domain: querybinding.DomainPolicy{ExplicitSearchable: true, BroadSearchable: true}}
	anchor := fmt.Sprintf("(n.node_id = '%s' OR n.node_id = '%s')", id1, id2)
	where := anchor + " AND NOT n.kind = 'blocked'"
	statement := compileNegationGQL(t, "MATCH (n:Document) WHERE "+where+" RETURN n.name AS name")
	prepared, err := eng.Prepare(ctx, planning, statement)
	if err != nil || prepared.Physical.Family != queryphysical.FamilyBoundedNegation || !slices.Equal(prepared.Physical.Access.NodeIDs, []string{id1, id2}) {
		t.Fatalf("prepare = %+v, %v", prepared.Physical, err)
	}
	result, err := eng.Execute(ctx, queryengine.ExecutionContext{Transaction: tx}, prepared)
	if err != nil || len(result.Rows) != 1 || result.Rows[0].Fields["name"].Scalar.String != "one" {
		t.Fatalf("result = %+v, %v", result, err)
	}
	// Keep the same complement plan family with a second NOT, and verify
	// that != does not turn an absent operand into a match.
	inequality := compileNegationGQL(t, "MATCH (n:Document) WHERE "+anchor+" AND n.kind != 'blocked' AND NOT n.name IS NULL RETURN n")
	prepared, err = eng.Prepare(ctx, planning, inequality)
	if err != nil {
		t.Fatal(err)
	}
	result, err = eng.Execute(ctx, queryengine.ExecutionContext{Transaction: tx}, prepared)
	if err != nil || len(result.Rows) != 0 {
		t.Fatalf("inequality includes a missing operand: %+v, %v", result, err)
	}

	before := len(lookup.calls)
	for _, predicate := range []string{
		"NOT n.kind = 'blocked'",
		"NOT " + anchor,
		anchor + " OR NOT n.kind = 'blocked'",
		anchor + " AND NOT TEXT_CONTAINS(n.name, 'blocked')",
	} {
		stmt := compileNegationGQL(t, "MATCH (n:Document) WHERE "+predicate+" RETURN n")
		_, err := eng.Prepare(ctx, planning, stmt)
		requireNegationError(t, err, querylogical.ErrorUnsupportedPlan)
	}
	_, err = queryengine.New(queryengine.Ports{}).Prepare(ctx, planning, statement)
	requireNegationError(t, err, querylogical.ErrorUnsupportedPlan)
	denied := planning
	denied.Domain.ExplicitSearchable = false
	_, err = eng.Prepare(ctx, denied, statement)
	requireNegationError(t, err, querylogical.ErrorUnsupportedPlan)
	rw := planning
	rw.Transaction.Mode = sessionmodel.TransactionModeReadWrite
	_, err = eng.Prepare(ctx, rw, statement)
	requireNegationError(t, err, querylogical.ErrorUnsupportedPlan)
	_, err = eng.Prepare(ctx, rw, compileNegationGQL(t, "MATCH (n:Document) WHERE "+where+" DELETE n RETURN n"))
	requireNegationError(t, err, querylogical.ErrorUnsupportedPlan)
	invalid := indexedBaseQuery()
	invalid.Start.NodeIDs = []string{id1}
	invalid.Predicate = querylogical.NotPredicate(nil)
	_, err = eng.Prepare(ctx, planning, querylogical.ReadStatement(invalid))
	requireNegationError(t, err, querylogical.ErrorInvalidQuery)
	invalid.Predicate = querylogical.NotPredicate(indexedComparison("n", "kind", "=", querylogical.NativeValue("blocked")))
	invalid.Start.NodeIDs = make([]string, queryphysical.MaxNegationNodes+1)
	for i := range invalid.Start.NodeIDs {
		invalid.Start.NodeIDs[i] = negationID(i + 1)
	}
	_, err = eng.Prepare(ctx, planning, querylogical.ReadStatement(invalid))
	requireNegationError(t, err, querylogical.ErrorUnsupportedPlan)
	if len(lookup.calls) != before {
		t.Fatal("refused query performed lookups")
	}
}

func compileNegationGQL(t *testing.T, text string) querylogical.Statement {
	t.Helper()
	plan, err := gql.Compile(text)
	if err != nil {
		t.Fatal(err)
	}
	statement, ok := querylogical.StatementFromGQLPlan(plan, querylogical.NormalizeOptions{})
	if !ok {
		t.Fatal("GQL statement did not normalize")
	}
	return statement
}

func requireNegationError(t *testing.T, err error, code querylogical.ErrorCode) {
	t.Helper()
	var got *querylogical.QueryError
	if !errors.As(err, &got) || got.Code != code {
		t.Fatalf("error = %v, want %s", err, code)
	}
}
