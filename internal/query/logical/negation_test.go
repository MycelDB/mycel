package logical_test

import (
	"testing"

	"github.com/myceldb/mycel/internal/query/gql"
	"github.com/myceldb/mycel/internal/query/logical"
)

func TestGQLNegationPrecedenceAndNull(t *testing.T) {
	for _, tc := range []struct {
		name  string
		where string
		want  string
	}{
		{"precedence", "NOT n.a = 'x' AND n.b = 'y' OR n.c IS NOT NULL", "or(and(b,not(a)),c:present)"},
		{"parentheses", "NOT (n.a = 'x' AND n.b = 'y' OR n.c IS NOT NULL)", "not(or(and(a,b),c:present))"},
		{"double", "NOT NOT n.c IS NOT NULL", "not(not(c:present))"},
		{"legacy null", "n.c IS NOT NULL", "c:present"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := gql.Compile("MATCH (n) WHERE " + tc.where + " RETURN n")
			if err != nil {
				t.Fatal(err)
			}
			statement, ok := logical.StatementFromGQLPlan(plan, logical.NormalizeOptions{})
			if !ok || statement.Read == nil {
				t.Fatal("expected a read statement")
			}
			if got := predicateShape(statement.Read.Predicate); got != tc.want {
				t.Fatalf("predicate = %s, want %s", got, tc.want)
			}
			if tc.name == "parentheses" && len(statement.Read.PredicatePlan.PushdownEligible) != 0 {
				t.Fatal("a leaf under NOT was classified as a positive index candidate")
			}
		})
	}
	if _, err := gql.Compile("MATCH (n) WHERE NOT RETURN n"); err == nil {
		t.Fatal("accepted NOT without an operand")
	}
}

func predicateShape(p *logical.Predicate) string {
	if p == nil {
		return "<nil>"
	}
	if p.Op == logical.PredicateLeafOp {
		switch p.Leaf.Kind {
		case logical.LeafComparison:
			return p.Leaf.Left.Field.Name
		case logical.LeafNull:
			if !p.Leaf.IsNull {
				return p.Leaf.Field.Name + ":present"
			}
		}
		return string(p.Leaf.Kind)
	}
	out := string(p.Op) + "("
	for i := range p.Terms {
		if i > 0 {
			out += ","
		}
		out += predicateShape(&p.Terms[i])
	}
	return out + ")"
}
