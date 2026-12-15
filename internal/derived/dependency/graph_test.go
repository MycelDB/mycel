package dependency

import (
	"errors"
	"testing"

	derived "github.com/myceldb/mycel/internal/derived/model"
)

type revisions map[string]derived.DomainRevision

func (r revisions) Revision(ref derived.DataRef) (derived.DomainRevision, bool, error) {
	value, ok := r[ref.Key()]
	return value, ok, nil
}

func nodeProperty(node, field string) derived.DataRef {
	return derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: node, Kind: derived.DataKindProperty, FieldID: field}
}

func TestGraphSelectiveTransitiveInvalidationAndCycleRejection(t *testing.T) {
	a := nodeProperty("11111111-1111-1111-1111-111111111111", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	b := nodeProperty("22222222-2222-2222-2222-222222222222", "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	c := nodeProperty("33333333-3333-3333-3333-333333333333", "cccccccc-cccc-cccc-cccc-cccccccccccc")
	unrelated := nodeProperty("44444444-4444-4444-4444-444444444444", "dddddddd-dddd-dddd-dddd-dddddddddddd")
	graph := New(Limits{})
	if err := graph.Register(derived.DependencyEdge{Source: a, Target: b}, derived.DependencyEdge{Source: b, Target: c}); err != nil {
		t.Fatal(err)
	}
	if err := graph.Register(derived.DependencyEdge{Source: c, Target: a}); !errors.Is(err, ErrCycle) {
		t.Fatalf("cycle error = %v", err)
	}
	invalidated, err := graph.Invalidate([]derived.DataRef{a}, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(invalidated) != 2 || invalidated[0].Key() != b.Key() || invalidated[1].Key() != c.Key() {
		t.Fatalf("invalidated = %#v", invalidated)
	}
	if invalidated, err := graph.Invalidate([]derived.DataRef{unrelated}, false); err != nil || len(invalidated) != 0 {
		t.Fatalf("unrelated invalidation = %#v, %v", invalidated, err)
	}
}

func TestGraphPublishChecksSourceRevisionAndIsIdempotent(t *testing.T) {
	source := nodeProperty("11111111-1111-1111-1111-111111111111", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	target := nodeProperty("22222222-2222-2222-2222-222222222222", "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	revision := derived.DomainRevision{ConsistencyDomainID: "domain-1", Revision: 7}
	resolver := revisions{source.Key(): revision}
	provenance := derived.DerivationProvenance{DefinitionVersionID: "definition-v1", Sources: []derived.SourceSnapshot{{Ref: source, Revision: revision}}, PublishedRevision: derived.DomainRevision{ConsistencyDomainID: "domain-1", Revision: 8}}
	graph := New(Limits{})
	if err := graph.Publish(target, provenance, resolver); err != nil {
		t.Fatal(err)
	}
	if err := graph.Publish(target, provenance, resolver); err != nil {
		t.Fatalf("idempotent publish: %v", err)
	}
	if len(graph.Edges()) != 1 {
		t.Fatalf("edges = %#v", graph.Edges())
	}
	state, err := graph.Evaluate(target, resolver)
	if err != nil || state.Freshness != derived.FreshnessCurrent {
		t.Fatalf("state = %#v, err = %v", state, err)
	}
	resolver[source.Key()] = derived.DomainRevision{ConsistencyDomainID: "domain-1", Revision: 9}
	if err := graph.Publish(target, provenance, resolver); !errors.Is(err, ErrStaleSource) {
		t.Fatalf("stale publish error = %v", err)
	}
	state, err = graph.Evaluate(target, resolver)
	if err != nil || state.Freshness != derived.FreshnessStale {
		t.Fatalf("state = %#v, err = %v", state, err)
	}
}

func TestGraphFanoutLimitIsAtomic(t *testing.T) {
	source := nodeProperty("11111111-1111-1111-1111-111111111111", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	one := nodeProperty("22222222-2222-2222-2222-222222222222", "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	two := nodeProperty("33333333-3333-3333-3333-333333333333", "cccccccc-cccc-cccc-cccc-cccccccccccc")
	graph := New(Limits{MaxDirectFanout: 1})
	err := graph.Register(derived.DependencyEdge{Source: source, Target: one}, derived.DependencyEdge{Source: source, Target: two})
	if !errors.Is(err, ErrFanoutLimit) {
		t.Fatalf("error = %v", err)
	}
	if len(graph.Edges()) != 0 {
		t.Fatalf("failed batch must be atomic: %#v", graph.Edges())
	}
}
