package service

import (
	"context"
	"errors"
	"strings"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxColdCommitOutcomeReads = 4

type CommitOutcomeLookup struct {
	PrincipalID    string
	SpaceID        string
	DomainID       string
	IdempotencyKey string
	TransactionID  string
}

// LookupCommitOutcome reads only a retained receipt. In Raft mode ReadIndex
// goes to the current partition leader and the local replica waits for apply
// before the caller can authorize against local domain metadata or read data.
// The API's authorization callback must validate current identity and scope.
func (m *Module) LookupCommitOutcome(ctx context.Context, input CommitOutcomeLookup, authorize func(context.Context) error) (graphchange.CommitResult, bool, error) {
	var zero graphchange.CommitResult
	space, err := uuid.Parse(input.SpaceID)
	if err != nil || space == uuid.Nil || space.String() != input.SpaceID || strings.TrimSpace(input.PrincipalID) == "" || strings.TrimSpace(input.TransactionID) == "" || input.IdempotencyKey == "" || authorize == nil {
		return zero, false, ErrInvalidInput
	}
	key, err := newDomainStoreKey(input.SpaceID, input.DomainID)
	if err != nil {
		return zero, false, err
	}
	if err := validateGraphCommitIdempotencyKey(input.IdempotencyKey); err != nil {
		return zero, false, err
	}
	var group *consensus.Group
	var view consensus.ReadinessState
	if m.raftGroups != nil {
		_, _, g, partition, err := m.raftGraphGroupRoute(input.SpaceID)
		if err != nil {
			return zero, false, err
		}
		group, view = g, g.ReadinessState()
		if _, err := g.LinearizableReplicaRead(ctx); err != nil {
			return zero, false, mapRaftReadBarrierError(partition, err)
		}
	}
	if err := authorize(ctx); err != nil {
		return zero, false, err
	}
	m.mu.Lock()
	store := m.stores[key]
	m.mu.Unlock()
	var record graphstorage.IdempotencyRecord
	var found bool
	if store != nil {
		record, found, err = store.PeekRetainedIdempotencyRecord(ctx, input.PrincipalID, input.IdempotencyKey)
	} else {
		if m.coldCommitOutcomeReads.Add(1) > maxColdCommitOutcomeReads {
			m.coldCommitOutcomeReads.Add(-1)
			return zero, false, status.Error(codes.ResourceExhausted, "too many unopened graph store outcome lookups")
		}
		defer m.coldCommitOutcomeReads.Add(-1)
		record, found, err = graphstorage.ReadRetainedIdempotencyRecord(ctx, m.domainStorePath(key), graphstorage.Options{Encryption: m.encryption}, input.PrincipalID, input.IdempotencyKey)
		// An apply may have lazily opened this store during the scan. In
		// that case use its locked in-memory view, not concurrent file bytes
		// that could include a commit record written before its fsync.
		m.mu.Lock()
		store = m.stores[key]
		m.mu.Unlock()
		if store != nil {
			record, found, err = store.PeekRetainedIdempotencyRecord(ctx, input.PrincipalID, input.IdempotencyKey)
		}
	}
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return zero, false, err
		}
		return zero, false, status.Error(codes.Internal, "retained graph commit outcome could not be read")
	}
	if group != nil && group.ReadinessState() != view {
		return zero, false, raftGraphUnavailable("raft partition changed during graph commit outcome lookup")
	}
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	if !found {
		return zero, false, nil
	}
	result, err := graphCommitResultFromIdempotency(record, false)
	if err != nil {
		return zero, false, status.Error(codes.Internal, "retained graph commit metadata is invalid")
	}
	if result.TransactionID != input.TransactionID || result.SpaceID != key.SpaceID || result.DomainID != key.DomainID {
		return zero, false, nil
	}
	if result.CommitID == "" || result.CommittedRevision <= 0 {
		return zero, false, status.Error(codes.Internal, "retained graph commit metadata is invalid")
	}
	return result, true, ctx.Err()
}
