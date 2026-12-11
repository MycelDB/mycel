package dependency

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	derived "github.com/myceldb/mycel/internal/derived/model"
)

var (
	ErrCycle       = errors.New("derived dependency cycle")
	ErrFanoutLimit = errors.New("derived dependency fan-out limit exceeded")
	ErrStaleSource = errors.New("derived source precondition changed")
)

type Limits struct {
	MaxDirectFanout  int
	MaxTraversalRefs int
}

func (l Limits) normalize() Limits {
	if l.MaxDirectFanout <= 0 {
		l.MaxDirectFanout = 1024
	}
	if l.MaxTraversalRefs <= 0 {
		l.MaxTraversalRefs = 100_000
	}
	return l
}

// RevisionResolver returns the latest logical change revision for one data
// reference at the caller's selected data snapshot.
type RevisionResolver interface {
	Revision(ref derived.DataRef) (derived.DomainRevision, bool, error)
}

type Snapshot struct {
	Edges  []derived.DependencyEdge `json:"edges,omitempty"`
	States []derived.DerivedState   `json:"states,omitempty"`
}

type Graph struct {
	mu      sync.RWMutex
	limits  Limits
	edges   map[string]derived.DependencyEdge
	forward map[string]map[string]derived.DataRef
	reverse map[string]map[string]derived.DataRef
	states  map[string]derived.DerivedState
}

func New(limits Limits) *Graph {
	return &Graph{limits: limits.normalize(), edges: map[string]derived.DependencyEdge{}, forward: map[string]map[string]derived.DataRef{}, reverse: map[string]map[string]derived.DataRef{}, states: map[string]derived.DerivedState{}}
}

func (g *Graph) Register(edges ...derived.DependencyEdge) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	candidate := g.cloneLocked()
	for _, edge := range edges {
		if err := candidate.registerLocked(edge); err != nil {
			return err
		}
	}
	g.edges, g.forward, g.reverse = candidate.edges, candidate.forward, candidate.reverse
	return nil
}

func (g *Graph) registerLocked(edge derived.DependencyEdge) error {
	edge.Source = edge.Source.Normalize()
	edge.Target = edge.Target.Normalize()
	if err := edge.Source.Validate(); err != nil {
		return fmt.Errorf("source: %w", err)
	}
	if err := edge.Target.Validate(); err != nil {
		return fmt.Errorf("target: %w", err)
	}
	if edge.Source.Key() == edge.Target.Key() {
		return ErrCycle
	}
	if _, ok := g.edges[edge.Key()]; ok {
		return nil
	}
	outgoing := g.forward[edge.Source.Key()]
	if len(outgoing) >= g.limits.MaxDirectFanout {
		return ErrFanoutLimit
	}
	if g.pathExistsLocked(edge.Target.Key(), edge.Source.Key()) {
		return ErrCycle
	}
	g.edges[edge.Key()] = edge
	if outgoing == nil {
		outgoing = map[string]derived.DataRef{}
		g.forward[edge.Source.Key()] = outgoing
	}
	outgoing[edge.Target.Key()] = edge.Target
	incoming := g.reverse[edge.Target.Key()]
	if incoming == nil {
		incoming = map[string]derived.DataRef{}
		g.reverse[edge.Target.Key()] = incoming
	}
	incoming[edge.Source.Key()] = edge.Source
	return nil
}

func (g *Graph) Unregister(edge derived.DependencyEdge) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.unregisterLocked(edge)
}

func (g *Graph) unregisterLocked(edge derived.DependencyEdge) {
	stored, ok := g.edges[edge.Key()]
	if !ok {
		return
	}
	delete(g.edges, edge.Key())
	delete(g.forward[stored.Source.Key()], stored.Target.Key())
	if len(g.forward[stored.Source.Key()]) == 0 {
		delete(g.forward, stored.Source.Key())
	}
	delete(g.reverse[stored.Target.Key()], stored.Source.Key())
	if len(g.reverse[stored.Target.Key()]) == 0 {
		delete(g.reverse, stored.Target.Key())
	}
}

// Publish validates every source revision and atomically replaces the target's
// incoming dependency set and provenance. Replaying identical publication is a
// no-op.
func (g *Graph) Publish(target derived.DataRef, provenance derived.DerivationProvenance, resolver RevisionResolver) error {
	target = target.Normalize()
	if err := target.Validate(); err != nil {
		return err
	}
	for _, source := range provenance.Sources {
		actual, ok, err := resolver.Revision(source.Ref)
		if err != nil {
			return err
		}
		if !ok || actual != source.Revision {
			return ErrStaleSource
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	candidate := g.cloneLocked()
	for _, source := range candidate.reverse[target.Key()] {
		candidate.unregisterLocked(derived.DependencyEdge{Source: source, Target: target})
	}
	for _, source := range provenance.Sources {
		if err := candidate.registerLocked(derived.DependencyEdge{Source: source.Ref, Target: target}); err != nil {
			return err
		}
	}
	candidate.states[target.Key()] = derived.DerivedState{Target: target, Freshness: derived.FreshnessCurrent, Provenance: provenance}
	g.edges, g.forward, g.reverse, g.states = candidate.edges, candidate.forward, candidate.reverse, candidate.states
	return nil
}

// Invalidate marks all transitively dependent targets stale or invalid and
// returns them in stable key order for ChangeBatch journaling.
func (g *Graph) Invalidate(changed []derived.DataRef, securityInvalid bool) ([]derived.DataRef, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	keys := make([]string, 0, len(changed))
	for _, ref := range changed {
		keys = append(keys, ref.Normalize().Key())
	}
	return g.invalidateKeysLocked(keys, securityInvalid)
}

// InvalidateEntity invalidates every derived target that directly or
// transitively depends on any retained data reference for one entity.
func (g *Graph) InvalidateEntity(entityKind derived.EntityKind, entityID string) ([]derived.DataRef, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	keys := make([]string, 0)
	for key, targets := range g.forward {
		if len(targets) == 0 {
			continue
		}
		ref, err := derived.ParseDataRefKey(key)
		if err == nil && ref.EntityKind == entityKind && ref.EntityID == entityID {
			keys = append(keys, key)
		}
	}
	for key, state := range g.states {
		if state.Target.EntityKind == entityKind && state.Target.EntityID == entityID {
			state.Freshness = derived.FreshnessInvalid
			state.Reasons = derived.CanonicalReasons(append(state.Reasons, "SECURITY_INVALIDATED"))
			g.states[key] = state
			keys = append(keys, key)
		}
	}
	return g.invalidateKeysLocked(keys, true)
}

func (g *Graph) invalidateKeysLocked(keys []string, securityInvalid bool) ([]derived.DataRef, error) {
	freshness := derived.FreshnessStale
	reason := "SOURCE_CHANGED"
	if securityInvalid {
		freshness = derived.FreshnessInvalid
		reason = "SECURITY_INVALIDATED"
	}
	queue := append([]string(nil), keys...)
	seen := map[string]bool{}
	invalidated := map[string]derived.DataRef{}
	visited := 0
	for len(queue) > 0 {
		key := queue[0]
		queue = queue[1:]
		if seen[key] {
			continue
		}
		seen[key] = true
		visited++
		if visited > g.limits.MaxTraversalRefs {
			return nil, ErrFanoutLimit
		}
		if state, exists := g.states[key]; exists {
			if state.Freshness != derived.FreshnessInvalid || freshness == derived.FreshnessInvalid {
				state.Freshness = freshness
			}
			state.Reasons = derived.CanonicalReasons(append(state.Reasons, reason))
			g.states[key] = state
			invalidated[key] = state.Target
		}
		for targetKey, target := range g.forward[key] {
			state, exists := g.states[targetKey]
			if exists {
				if state.Freshness != derived.FreshnessInvalid || freshness == derived.FreshnessInvalid {
					state.Freshness = freshness
				}
				state.Reasons = derived.CanonicalReasons(append(state.Reasons, reason))
				g.states[targetKey] = state
			}
			invalidated[targetKey] = target
			queue = append(queue, targetKey)
		}
	}
	out := make([]derived.DataRef, 0, len(invalidated))
	for _, ref := range invalidated {
		out = append(out, ref)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key() < out[j].Key() })
	return out, nil
}

func (g *Graph) Evaluate(target derived.DataRef, resolver RevisionResolver) (derived.DerivedState, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	state, ok := g.states[target.Normalize().Key()]
	if !ok {
		return derived.DerivedState{Target: target.Normalize(), Freshness: derived.FreshnessMissing}, nil
	}
	if state.Freshness == derived.FreshnessInvalid || state.Freshness == derived.FreshnessStale {
		return state, nil
	}
	for _, source := range state.Provenance.Sources {
		actual, exists, err := resolver.Revision(source.Ref)
		if err != nil {
			return derived.DerivedState{}, err
		}
		if !exists || actual != source.Revision {
			state.Freshness = derived.FreshnessStale
			state.Reasons = derived.CanonicalReasons(append(state.Reasons, "SOURCE_CHANGED"))
			return state, nil
		}
	}
	state.Freshness = derived.FreshnessCurrent
	return state, nil
}

func (g *Graph) Snapshot() Snapshot {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := Snapshot{Edges: make([]derived.DependencyEdge, 0, len(g.edges)), States: make([]derived.DerivedState, 0, len(g.states))}
	for _, edge := range g.edges {
		out.Edges = append(out.Edges, edge)
	}
	for _, state := range g.states {
		state.Reasons = append([]string(nil), state.Reasons...)
		state.Provenance.Sources = append([]derived.SourceSnapshot(nil), state.Provenance.Sources...)
		out.States = append(out.States, state)
	}
	sort.Slice(out.Edges, func(i, j int) bool { return out.Edges[i].Key() < out.Edges[j].Key() })
	sort.Slice(out.States, func(i, j int) bool { return out.States[i].Target.Key() < out.States[j].Target.Key() })
	return out
}

func Restore(snapshot Snapshot, limits Limits) (*Graph, error) {
	graph := New(limits)
	if err := graph.Register(snapshot.Edges...); err != nil {
		return nil, err
	}
	for _, state := range snapshot.States {
		state.Target = state.Target.Normalize()
		if err := state.Target.Validate(); err != nil {
			return nil, err
		}
		for _, source := range state.Provenance.Sources {
			if err := source.Ref.Validate(); err != nil {
				return nil, err
			}
		}
		state.Reasons = derived.CanonicalReasons(state.Reasons)
		graph.states[state.Target.Key()] = state
	}
	return graph, nil
}

func (g *Graph) Clone() *Graph {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.cloneLocked()
}

func (g *Graph) States() []derived.DerivedState {
	return g.Snapshot().States
}

func (g *Graph) Edges() []derived.DependencyEdge {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]derived.DependencyEdge, 0, len(g.edges))
	for _, edge := range g.edges {
		out = append(out, edge)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key() < out[j].Key() })
	return out
}

func (g *Graph) pathExistsLocked(from, to string) bool {
	queue := []string{from}
	seen := map[string]bool{}
	visited := 0
	for len(queue) > 0 {
		key := queue[0]
		queue = queue[1:]
		if key == to {
			return true
		}
		if seen[key] {
			continue
		}
		seen[key] = true
		visited++
		if visited > g.limits.MaxTraversalRefs {
			return true
		}
		for target := range g.forward[key] {
			queue = append(queue, target)
		}
	}
	return false
}

func (g *Graph) cloneLocked() *Graph {
	clone := New(g.limits)
	for key, edge := range g.edges {
		clone.edges[key] = edge
	}
	for key, refs := range g.forward {
		clone.forward[key] = cloneRefs(refs)
	}
	for key, refs := range g.reverse {
		clone.reverse[key] = cloneRefs(refs)
	}
	for key, state := range g.states {
		state.Reasons = append([]string(nil), state.Reasons...)
		state.Provenance.Sources = append([]derived.SourceSnapshot(nil), state.Provenance.Sources...)
		clone.states[key] = state
	}
	return clone
}

func cloneRefs(values map[string]derived.DataRef) map[string]derived.DataRef {
	out := make(map[string]derived.DataRef, len(values))
	for key, value := range values {
		out[key] = value
	}
	return out
}
