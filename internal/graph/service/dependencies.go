package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	dependency "github.com/myceldb/mycel/internal/derived/dependency"
	derived "github.com/myceldb/mycel/internal/derived/model"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type graphDataRevisionResolver struct {
	ctx      context.Context
	store    *graphstorage.LocalStore
	domainID string
	revision uint64
}

func (r graphDataRevisionResolver) Revision(ref derived.DataRef) (derived.DomainRevision, bool, error) {
	revision, ok, err := r.store.DataRevisionAt(r.ctx, ref, r.revision)
	return derived.DomainRevision{ConsistencyDomainID: r.domainID, Revision: revision}, ok, err
}

type committedSourceResolver map[string]derived.DomainRevision

func (r committedSourceResolver) Revision(ref derived.DataRef) (derived.DomainRevision, bool, error) {
	revision, ok := r[ref.Normalize().Key()]
	return revision, ok, nil
}

func (m *Module) dependencyGraph(ctx context.Context, key domainStoreKey, store *graphstorage.LocalStore) (*dependency.Graph, error) {
	m.mu.Lock()
	if graph := m.dependencies[key]; graph != nil {
		m.mu.Unlock()
		return graph, nil
	}
	m.mu.Unlock()

	graph := dependency.New(dependency.Limits{})
	batches, err := store.CommittedChangeBatches(ctx, 0)
	if err != nil {
		return nil, err
	}
	for _, batch := range batches {
		if batch.Kind != graphstorage.ChangeBatchKindGraph {
			continue
		}
		var event graphchange.CommittedEvent
		if err := json.Unmarshal(batch.Payload, &event); err != nil {
			return nil, fmt.Errorf("decode dependency change batch at revision %d: %w", batch.Revision, err)
		}
		if _, err := graph.Invalidate(event.ChangedDataRefs, false); err != nil {
			return nil, fmt.Errorf("rebuild dependency invalidation at revision %d: %w", batch.Revision, err)
		}
		for _, publication := range event.DependencyPublications {
			resolver := make(committedSourceResolver, len(publication.Provenance.Sources))
			for _, source := range publication.Provenance.Sources {
				resolver[source.Ref.Normalize().Key()] = source.Revision
			}
			if err := graph.Publish(publication.Target, publication.Provenance, resolver); err != nil {
				return nil, fmt.Errorf("rebuild dependency publication at revision %d: %w", batch.Revision, err)
			}
		}
		for _, mutation := range event.SecurityMutations {
			if mutation.Action == derived.SecurityOverlayInvalidate || mutation.Action == derived.SecurityOverlayErase {
				if _, err := graph.InvalidateEntity(mutation.Ref.EntityKind, mutation.Ref.EntityID); err != nil {
					return nil, fmt.Errorf("rebuild dependency security invalidation at revision %d: %w", batch.Revision, err)
				}
			}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing := m.dependencies[key]; existing != nil {
		return existing, nil
	}
	m.dependencies[key] = graph
	return graph, nil
}

func prepareDependencyCommit(ctx context.Context, graph *dependency.Graph, store *graphstorage.LocalStore, payload *graphCommitRecord, changed []derived.DataRef) (*dependency.Graph, []derived.DataRef, error) {
	candidate := graph.Clone()
	invalidated, err := candidate.Invalidate(changed, false)
	if err != nil {
		return nil, nil, err
	}
	resolver := graphDataRevisionResolver{ctx: ctx, store: store, domainID: payload.DomainID, revision: uint64(payload.BaseRevision)}
	publishedRevision := derived.DomainRevision{ConsistencyDomainID: payload.DomainID, Revision: store.Revision() + 1}
	for i := range payload.DependencyPublications {
		publication := &payload.DependencyPublications[i]
		publication.Freshness = derived.FreshnessCurrent
		publication.Provenance.PublishedRevision = publishedRevision
		publication.Reasons = nil
		if err := candidate.Publish(publication.Target, publication.Provenance, resolver); err != nil {
			return nil, nil, err
		}
	}
	sort.Slice(payload.DependencyPublications, func(i, j int) bool {
		return payload.DependencyPublications[i].Target.Key() < payload.DependencyPublications[j].Target.Key()
	})
	invalidatedByKey := make(map[string]derived.DataRef, len(invalidated))
	for _, ref := range invalidated {
		invalidatedByKey[ref.Key()] = ref
	}
	for _, mutation := range payload.SecurityMutations {
		if err := mutation.Validate(); err != nil {
			return nil, nil, err
		}
		if mutation.Action == derived.SecurityOverlayInvalidate || mutation.Action == derived.SecurityOverlayErase {
			refs, err := candidate.InvalidateEntity(mutation.Ref.EntityKind, mutation.Ref.EntityID)
			if err != nil {
				return nil, nil, err
			}
			for _, ref := range refs {
				invalidatedByKey[ref.Key()] = ref
			}
		}
	}
	invalidated = invalidated[:0]
	for _, ref := range invalidatedByKey {
		invalidated = append(invalidated, ref)
	}
	sort.Slice(invalidated, func(i, j int) bool { return invalidated[i].Key() < invalidated[j].Key() })
	return candidate, invalidated, nil
}

func mapDependencyError(err error) error {
	switch {
	case errors.Is(err, dependency.ErrStaleSource):
		return status.Error(codes.Aborted, "derived source precondition changed")
	case errors.Is(err, dependency.ErrCycle):
		return status.Error(codes.FailedPrecondition, "derived dependency cycle rejected")
	case errors.Is(err, dependency.ErrFanoutLimit):
		return status.Error(codes.ResourceExhausted, "derived dependency fan-out limit exceeded")
	default:
		return err
	}
}

func (m *Module) publishDependencyGraph(key domainStoreKey, graph *dependency.Graph) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dependencies[key] = graph
}

// DerivedState evaluates one target against the selected authoritative graph
// revision without exposing dependency storage through a public RPC.
func (m *Module) DerivedState(ctx context.Context, spaceID, domainID string, target derived.DataRef, revision uint64) (derived.DerivedState, error) {
	key, err := newDomainStoreKey(spaceID, domainID)
	if err != nil {
		return derived.DerivedState{}, err
	}
	store, err := m.store(ctx, spaceID, domainID)
	if err != nil {
		return derived.DerivedState{}, err
	}
	graph, err := m.dependencyGraph(ctx, key, store)
	if err != nil {
		return derived.DerivedState{}, err
	}
	if revision == 0 {
		revision = store.Revision()
	}
	return graph.Evaluate(target, graphDataRevisionResolver{ctx: ctx, store: store, domainID: domainID, revision: revision})
}
