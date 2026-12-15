package service

import (
	"context"
	"errors"
	"time"

	graph "github.com/myceldb/mycel/internal/graph/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// BoundedNodeLookupReady is a standalone capability check, not authorization
// or a guarantee that a specific snapshot is still retained.
func (m *Module) BoundedNodeLookupReady(tx sessionmodel.GraphTransaction) bool {
	if m == nil || m.raftGroups != nil || boundedTransactionError(tx) != nil {
		return false
	}
	key, err := newDomainStoreKey(tx.SpaceID, tx.DomainID)
	return err == nil && m.peekBoundedStore(key) != nil
}

func boundedTransactionError(tx sessionmodel.GraphTransaction) error {
	if tx.State == sessionmodel.TransactionStateExpired || (!tx.ExpiresAt.IsZero() && !time.Now().Before(tx.ExpiresAt)) {
		return ErrSnapshotExpired
	}
	if tx.Mode != sessionmodel.TransactionModeReadOnly || tx.State != sessionmodel.TransactionStateActive || tx.BaseRevision < 0 {
		return status.Error(codes.FailedPrecondition, "bounded point lookup requires an active read-only snapshot")
	}
	return nil
}

func (m *Module) peekBoundedStore(key domainStoreKey) *graphstorage.LocalStore {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stores[key]
}

// BoundedLookupSecurityRevision validates the pinned snapshot and returns the
// current visibility revision without loading an entity or opening a store.
func (m *Module) BoundedLookupSecurityRevision(ctx context.Context, tx sessionmodel.GraphTransaction) (uint64, error) {
	point, err := m.readBoundedSnapshotPoint(ctx, tx, nil)
	return point.SecurityRevision, err
}

// LookupNode reads one exact ID from an already-open standalone store. The
// caller authorizes the transaction and fences security across the query.
func (m *Module) LookupNode(ctx context.Context, tx sessionmodel.GraphTransaction, nodeID string) (graph.Node, bool, error) {
	id, err := parseUUID[graph.NodeID](nodeID, "node_id")
	if err != nil {
		return graph.Node{}, false, err
	}
	point, err := m.readBoundedSnapshotPoint(ctx, tx, &id)
	if err != nil {
		return graph.Node{}, false, err
	}
	RecordReadMetadata(ctx, ReadMetadata{Consistency: ReadConsistencyStrong, ObservedRevision: int64(point.ObservedRevision)})
	if point.Node == nil || point.Node.DomainID != mustDomainID(tx.DomainID) {
		return graph.Node{}, false, nil
	}
	RecordReadDependency(ctx, RevisionDependency{Kind: "node", ID: id.String(), Revision: point.NodeRevision})
	return *point.Node, true, nil
}

func (m *Module) readBoundedSnapshotPoint(ctx context.Context, tx sessionmodel.GraphTransaction, id *graph.NodeID) (graphstorage.SnapshotPoint, error) {
	var zero graphstorage.SnapshotPoint
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := boundedTransactionError(tx); err != nil {
		return zero, err
	}
	if m.raftGroups != nil {
		return zero, status.Error(codes.Unimplemented, "bounded point lookup is available only in standalone mode")
	}
	key, err := newDomainStoreKey(tx.SpaceID, tx.DomainID)
	if err != nil {
		return zero, err
	}
	store := m.peekBoundedStore(key)
	if store == nil {
		return zero, status.Error(codes.Unavailable, "bounded point lookup store is not open")
	}
	point, err := store.ReadSnapshotPoint(ctx, uint64(tx.BaseRevision), id)
	if errors.Is(err, graphstorage.ErrSnapshotAhead) || errors.Is(err, graphstorage.ErrClosed) {
		return zero, status.Error(codes.Unavailable, "bounded point lookup snapshot is unavailable")
	}
	if err != nil {
		return zero, mapStorageError(err)
	}
	if m.peekBoundedStore(key) != store {
		return zero, status.Error(codes.Unavailable, "bounded point lookup store changed")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := boundedTransactionError(tx); err != nil {
		return zero, err
	}
	return point, nil
}
