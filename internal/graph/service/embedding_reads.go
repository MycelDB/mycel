package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
)

// EnsureLinearizableEmbeddingRead fences an external embedding read through the
// owning graph partition leader. Deterministic apply paths must use the local
// store directly and never call this method.
func (m *Module) EnsureLinearizableEmbeddingRead(ctx context.Context, spaceID string) error {
	spaceID = strings.TrimSpace(spaceID)
	if spaceID == "" {
		return fmt.Errorf("space_id is required")
	}
	_, err := m.strongGraphRead(ctx, spaceID)
	return err
}

// EmbeddingCommandRevision resolves one committed embedding command without
// exposing Raft indexes. The returned revision is the authoritative domain
// transaction revision originally assigned to the command.
func (m *Module) EmbeddingCommandRevision(ctx context.Context, spaceID, domainID, commandID string) (uint64, bool, error) {
	store, err := m.embeddingStore(ctx, spaceID, domainID)
	if err != nil {
		return 0, false, err
	}
	return store.CommittedRevisionForCommand(ctx, strings.TrimSpace(commandID))
}

// ReadEmbeddingSetTransaction returns one set and its exact immutable type
// descriptor at a retained domain revision. Revision zero selects the latest
// committed value and the returned revision is the served domain watermark.
func (m *Module) ReadEmbeddingSetTransaction(ctx context.Context, spaceID, domainID string, setID embeddingmodel.SetID, revision uint64) (embeddingmodel.Set, embeddingstorage.TypeDescriptor, uint64, error) {
	store, err := m.embeddingStore(ctx, spaceID, domainID)
	if err != nil {
		return embeddingmodel.Set{}, embeddingstorage.TypeDescriptor{}, 0, err
	}
	value, err := store.GetEmbeddingSetAt(ctx, setID, revision)
	if err != nil {
		return embeddingmodel.Set{}, embeddingstorage.TypeDescriptor{}, 0, mapStorageError(err)
	}
	descriptor, err := store.GetEmbeddingSetDescriptor(ctx, setID)
	if err != nil {
		return embeddingmodel.Set{}, embeddingstorage.TypeDescriptor{}, 0, mapStorageError(err)
	}
	served := revision
	if served == 0 {
		served = store.Revision()
	}
	return value, descriptor, served, nil
}

func (m *Module) CommittedGraphEventsAfter(ctx context.Context, spaceID, domainID string, afterRevision uint64) ([]graphchange.CommittedEvent, error) {
	store, err := m.embeddingStore(ctx, spaceID, domainID)
	if err != nil {
		return nil, err
	}
	batches, err := store.CommittedChangeBatches(ctx, afterRevision)
	if err != nil {
		return nil, mapStorageError(err)
	}
	out := make([]graphchange.CommittedEvent, 0)
	for _, batch := range batches {
		if batch.Kind != graphstorage.ChangeBatchKindGraph {
			continue
		}
		var event graphchange.CommittedEvent
		if err := json.Unmarshal(batch.Payload, &event); err != nil {
			return nil, fmt.Errorf("decode committed graph change batch at revision %d: %w", batch.Revision, err)
		}
		event.Revision = batch.Revision
		event.GraphRevision = batch.Revision
		event.TransactionID = batch.TransactionID
		event.TxnID = batch.TransactionID
		event.Normalize()
		out = append(out, event)
	}
	return out, nil
}

// ReadDerivedDomainSnapshot returns graph entities at one fixed authoritative
// revision after applying current security invalidation and erasure overlays.
func (m *Module) ReadDerivedDomainSnapshot(ctx context.Context, spaceID, domainID string, revision uint64) ([]graphmodel.Node, []graphmodel.Edge, uint64, error) {
	store, err := m.embeddingStore(ctx, spaceID, domainID)
	if err != nil {
		return nil, nil, 0, err
	}
	if revision == 0 {
		revision = store.Revision()
	}
	parsedDomainID, err := uuid.Parse(strings.TrimSpace(domainID))
	if err != nil {
		return nil, nil, 0, fmt.Errorf("%w: domain_id must be a UUID", ErrInvalidInput)
	}
	domain := graphmodel.DomainID(parsedDomainID)
	nodes, err := store.ListNodesByDomainAt(ctx, domain, revision)
	if err != nil {
		return nil, nil, 0, mapStorageError(err)
	}
	edges, err := store.ListEdgesAt(ctx, revision)
	if err != nil {
		return nil, nil, 0, mapStorageError(err)
	}
	visibleNodes := nodes[:0]
	for _, node := range nodes {
		denied, err := store.EntitySecurityDenied(derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: node.ID.String(), Kind: derivedmodel.DataKindEntity})
		if err != nil {
			return nil, nil, 0, err
		}
		if !denied {
			visibleNodes = append(visibleNodes, node)
		}
	}
	visibleEdges := edges[:0]
	for _, edge := range edges {
		if edge.DomainID != domain {
			continue
		}
		denied, err := store.EntitySecurityDenied(derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindEdge, EntityID: edge.ID.String(), Kind: derivedmodel.DataKindEntity})
		if err != nil {
			return nil, nil, 0, err
		}
		if !denied {
			visibleEdges = append(visibleEdges, edge)
		}
	}
	return visibleNodes, visibleEdges, revision, nil
}

// ListEmbeddingSetsTransaction returns all retained set aggregates visible at a
// selected domain revision. Filtering and pagination remain above this storage
// authority boundary.
func (m *Module) ListEmbeddingSetsTransaction(ctx context.Context, spaceID, domainID string, revision uint64) ([]embeddingmodel.Set, uint64, error) {
	store, err := m.embeddingStore(ctx, spaceID, domainID)
	if err != nil {
		return nil, 0, err
	}
	values, err := store.ListEmbeddingSetsAt(ctx, revision)
	if err != nil {
		return nil, 0, mapStorageError(err)
	}
	served := revision
	if served == 0 {
		served = store.Revision()
	}
	return values, served, nil
}

func (m *Module) ReadEmbeddingBatchProgressTransaction(ctx context.Context, spaceID, domainID string, setID embeddingmodel.SetID, batchID embeddingmodel.BatchID) (embeddingmodel.BatchProgress, error) {
	store, err := m.embeddingStore(ctx, spaceID, domainID)
	if err != nil {
		return embeddingmodel.BatchProgress{}, err
	}
	value, err := store.GetEmbeddingBatchProgress(ctx, setID, batchID)
	if err != nil {
		return embeddingmodel.BatchProgress{}, mapStorageError(err)
	}
	return value, nil
}

func (m *Module) ListEmbeddingInstancesTransaction(ctx context.Context, spaceID, domainID string, setID embeddingmodel.SetID, revision uint64) ([]embeddingmodel.Instance, uint64, error) {
	store, err := m.embeddingStore(ctx, spaceID, domainID)
	if err != nil {
		return nil, 0, err
	}
	values, err := store.ListEmbeddingInstancesAt(ctx, setID, revision)
	if err != nil {
		return nil, 0, mapStorageError(err)
	}
	served := revision
	if served == 0 {
		served = store.Revision()
	}
	return values, served, nil
}

// EmbeddingSetSecurityVisible applies current security overlays to an embedding
// set and every captured source while preserving ordinary historical visibility.
func (m *Module) EmbeddingSetSecurityVisible(ctx context.Context, spaceID, domainID string, set embeddingmodel.Set) (bool, error) {
	store, err := m.embeddingStore(ctx, spaceID, domainID)
	if err != nil {
		return false, err
	}
	owner := derivedmodel.DataRef{EntityKind: set.Owner.EntityKind, EntityID: set.Owner.EntityID, Kind: derivedmodel.DataKindEntity}
	if denied, err := store.EntitySecurityDenied(owner); err != nil || denied {
		return false, err
	}
	for _, source := range set.Sources {
		entity := derivedmodel.DataRef{EntityKind: source.Ref.EntityKind, EntityID: source.Ref.EntityID, Kind: derivedmodel.DataKindEntity}
		if denied, err := store.EntitySecurityDenied(entity); err != nil || denied {
			return false, err
		}
	}
	return true, nil
}

// EmbeddingSetDeletionBlocked conservatively fences logical deletion while a
// read-only transaction can still reference the set's retained pre-delete state.
func (m *Module) EmbeddingSetDeletionBlocked(ctx context.Context, spaceID, domainID string, _ embeddingmodel.Set) (bool, error) {
	validator := m.transactionValidator
	provider, ok := validator.(interface {
		OldestActiveReadRevision(context.Context, string, string) (int64, bool, error)
	})
	if !ok {
		return false, nil
	}
	_, found, err := provider.OldestActiveReadRevision(ctx, strings.TrimSpace(spaceID), strings.TrimSpace(domainID))
	if err != nil {
		return false, err
	}
	return found, nil
}

// ReadEmbeddingSourceRevision returns the logical source revision at a selected
// data snapshot for publication-precondition validation.
func (m *Module) ReadEmbeddingSourceRevision(ctx context.Context, spaceID, domainID string, ref derivedmodel.DataRef, revision uint64) (derivedmodel.DomainRevision, bool, error) {
	store, err := m.embeddingStore(ctx, spaceID, domainID)
	if err != nil {
		return derivedmodel.DomainRevision{}, false, err
	}
	value, ok, err := store.DataRevisionAt(ctx, ref, revision)
	return derivedmodel.DomainRevision{ConsistencyDomainID: strings.TrimSpace(domainID), Revision: value}, ok, mapStorageError(err)
}

func (m *Module) embeddingStore(ctx context.Context, spaceID, domainID string) (*graphstorage.LocalStore, error) {
	spaceID = strings.TrimSpace(spaceID)
	domainID = strings.TrimSpace(domainID)
	if spaceID == "" {
		return nil, fmt.Errorf("space_id is required")
	}
	parsed, err := uuid.Parse(domainID)
	if err != nil || parsed == uuid.Nil {
		return nil, fmt.Errorf("domain_id must be a UUID")
	}
	return m.store(ctx, spaceID, parsed.String())
}
