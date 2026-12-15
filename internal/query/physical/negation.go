package physical

import (
	"slices"

	"github.com/google/uuid"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
)

// MaxNegationNodes is a hard bound on the primary-key universe, not a page or
// output limit. A wider universe needs a separate, proven bounded access path.
const MaxNegationNodes = 256

func (p planner) planBoundedNegation(q querylogical.Query) (Plan, error) {
	if !p.environment.Capabilities.BoundedNegation || !p.environment.Domain.ExplicitSearchable {
		return Plan{}, unsupportedNegation("bounded predicate NOT is unavailable for this query context")
	}
	if len(q.Steps) != 0 || q.PathAlias != "" {
		return Plan{}, unsupportedNegation("bounded predicate NOT requires a single node pattern")
	}
	remaining := 128
	if !boundedNegationPredicate(q.Predicate, 32, &remaining) {
		return Plan{}, unsupportedNegation("bounded predicate NOT requires a small tree of equality, null, existence or tag predicates")
	}

	ids := q.Start.NodeIDs
	if len(ids) == 0 {
		ids = negationAnchor(q.Predicate, q.Start.Alias)
	}
	if len(ids) == 0 {
		return Plan{}, unsupportedNegation("bounded predicate NOT requires explicit node IDs or a positive node_id equality constraint")
	}
	if len(ids) > MaxNegationNodes {
		return Plan{}, unsupportedNegation("bounded predicate NOT exceeds the node ID anchor limit")
	}
	ids = slices.Clone(ids)
	for _, id := range ids {
		if !canonicalNodeID(id) {
			return Plan{}, p.invalid("bounded predicate NOT requires canonical node UUIDs")
		}
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	maxNodes := int64(MaxNegationNodes)
	if q.Safety.MaxNodes > 0 {
		maxNodes = min(maxNodes, int64(q.Safety.MaxNodes))
	}
	if int64(len(ids)) > maxNodes {
		return Plan{}, querylogical.NewError(querylogical.ErrorResourceExhausted, "plan query", "node ID universe exceeds the query budget", nil)
	}
	limits := p.resourceLimits(q, FamilyBoundedNegation)
	limits.MaxCandidates, limits.MaxNodesLoaded, limits.MaxIndexEntries = maxNodes, maxNodes, maxNodes
	return Plan{
		Name: "BoundedNodeIDComplement", Family: FamilyBoundedNegation,
		Access:            AccessPath{Kind: AccessNodeIDs, StartAlias: q.Start.Alias, NodeIDs: ids},
		Indexes:           []IndexUse{builtInIndex("node_id", "")},
		Ordering:          OrderingGuarantee{Stable: true, Source: "node_id"},
		ResidualPredicate: q.Predicate, Cursor: nativeCursor("node_position"), Limits: limits,
	}, nil
}

func unsupportedNegation(message string) error {
	return querylogical.NewError(querylogical.ErrorUnsupportedPlan, "plan query", message, nil)
}

// A positive conjunct is necessary for every matching row. At an OR, every
// branch must have its own necessary ID bound. Never derive a bound from NOT.
func negationAnchor(predicate *querylogical.Predicate, alias string) []string {
	switch predicate.Op {
	case querylogical.PredicateAndOp:
		for i := range predicate.Terms {
			if ids := negationAnchor(&predicate.Terms[i], alias); len(ids) > 0 {
				return ids
			}
		}
	case querylogical.PredicateOrOp:
		var ids []string
		for i := range predicate.Terms {
			branch := negationAnchor(&predicate.Terms[i], alias)
			if len(branch) == 0 {
				return nil
			}
			ids = append(ids, branch...)
		}
		return ids
	case querylogical.PredicateLeafOp:
		leaf := predicate.Leaf
		if leaf == nil || leaf.Kind != querylogical.LeafComparison || leaf.Operator != "=" || leaf.Left == nil || leaf.Right == nil {
			return nil
		}
		field, ok := valueField(*leaf.Left)
		if ok && field.Alias == alias && field.Namespace == querylogical.NamespaceProperties && field.Name == "node_id" &&
			leaf.Right.Kind == querylogical.ValueString && canonicalNodeID(leaf.Right.String) {
			return []string{leaf.Right.String}
		}
	}
	return nil
}

func canonicalNodeID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && value == id.String()
}

// Retrieval leaves and non-scalar expressions are not ordinary row tests.
// Validate the entire tree, regardless of evaluation short-circuiting.
func boundedNegationPredicate(p *querylogical.Predicate, depth int, remaining *int) bool {
	if p == nil || depth == 0 || *remaining == 0 {
		return false
	}
	*remaining = *remaining - 1
	switch p.Op {
	case querylogical.PredicateLeafOp:
		if p.Leaf == nil || len(p.Terms) != 0 {
			return false
		}
		switch p.Leaf.Kind {
		case querylogical.LeafNull, querylogical.LeafPropertyExists, querylogical.LeafHasTag:
			return true
		case querylogical.LeafComparison:
			if (p.Leaf.Operator != "=" && p.Leaf.Operator != "!=") || p.Leaf.Left == nil || p.Leaf.Left.Kind != querylogical.ValueField || p.Leaf.Right == nil {
				return false
			}
			switch p.Leaf.Right.Kind {
			case querylogical.ValueNull, querylogical.ValueString, querylogical.ValueBool, querylogical.ValueNumber, querylogical.ValueInteger, querylogical.ValueUnsigned:
				return true
			}
		}
		return false
	case querylogical.PredicateNotOp:
		if len(p.Terms) != 1 {
			return false
		}
	case querylogical.PredicateAndOp, querylogical.PredicateOrOp:
		if len(p.Terms) == 0 {
			return false
		}
	default:
		return false
	}
	if p.Leaf != nil {
		return false
	}
	for i := range p.Terms {
		if !boundedNegationPredicate(&p.Terms[i], depth-1, remaining) {
			return false
		}
	}
	return true
}
