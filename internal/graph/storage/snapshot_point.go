package graphstorage

import (
	"context"
	"errors"

	graph "github.com/myceldb/mycel/internal/graph/model"
)

// ErrSnapshotAhead distinguishes a not-yet-available revision from a miss.
var ErrSnapshotAhead = errors.New("graph storage snapshot revision is ahead of the store")

// SnapshotPoint pairs an optional historical node with the current security
// revision that governed its visibility. A nil node is a successful miss only
// after the exact snapshot has been validated.
type SnapshotPoint struct {
	Node             *graph.Node
	NodeRevision     uint64
	ObservedRevision uint64
	SecurityRevision uint64
}

// ReadSnapshotPoint samples an already-open store under one lock. With no ID
// it validates the snapshot and reads only the security fence. It never opens
// storage, substitutes the latest data, or reads a transaction overlay.
func (s *LocalStore) ReadSnapshotPoint(ctx context.Context, revision uint64, id *graph.NodeID) (SnapshotPoint, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return SnapshotPoint{}, err
	}
	if err := s.ensureReady(); err != nil {
		return SnapshotPoint{}, err
	}
	if revision > s.revision {
		return SnapshotPoint{}, ErrSnapshotAhead
	}
	if err := s.snapshotRevisionErrorLocked(revision); err != nil {
		return SnapshotPoint{}, err
	}
	out := SnapshotPoint{ObservedRevision: s.revision, SecurityRevision: s.securityRevision}
	if id != nil && !s.nodeSecurityDeniedLocked(*id) {
		if node, ok := nodeAtRevision(s.nodeHistory[*id], revision); ok {
			out.Node = &node // nodeAtRevision returns a clone.
			out.NodeRevision = s.nodeModRev[*id]
		}
	}
	if err := ctx.Err(); err != nil {
		return SnapshotPoint{}, err
	}
	return out, nil
}
