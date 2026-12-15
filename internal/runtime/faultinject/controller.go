// Package faultinject provides deterministic, instance-scoped failure points for
// storage, recovery, inference and publication tests. A zero-value or nil
// controller is disabled. Production code must receive a controller explicitly;
// this package intentionally exposes no process-global switch.
package faultinject

import (
	"errors"
	"fmt"
	"sort"
	"sync"
)

// Point identifies one reviewed failure boundary.
type Point string

const (
	FamilyRecordAppend           Point = "family-record-append"
	FamilyRecordSync             Point = "family-record-sync"
	CommitRecordAppend           Point = "commit-record-append"
	CommitRecordSync             Point = "commit-record-sync"
	VisibleWatermarkPublish      Point = "visible-watermark-publish"
	RecoveryCommittedTransaction Point = "recovery-committed-transaction"
	SnapshotChunkPersist         Point = "snapshot-chunk-persist"
	SnapshotChunkVerify          Point = "snapshot-chunk-verify"
	VectorSnapshotTransfer       Point = "vector-snapshot-transfer"
	ProviderAttemptReserve       Point = "provider-attempt-reserve"
	ProviderStartFence           Point = "provider-start-fence"
	ProviderTerminalPublication  Point = "provider-terminal-publication"
	LocalManifestPublish         Point = "local-manifest-publish"
)

var knownPoints = map[Point]struct{}{
	FamilyRecordAppend:           {},
	FamilyRecordSync:             {},
	CommitRecordAppend:           {},
	CommitRecordSync:             {},
	VisibleWatermarkPublish:      {},
	RecoveryCommittedTransaction: {},
	SnapshotChunkPersist:         {},
	SnapshotChunkVerify:          {},
	VectorSnapshotTransfer:       {},
	ProviderAttemptReserve:       {},
	ProviderStartFence:           {},
	ProviderTerminalPublication:  {},
	LocalManifestPublish:         {},
}

// ErrUnknownPoint is returned when a test attempts to arm an unregistered point.
var ErrUnknownPoint = errors.New("unknown fault-injection point")

// Controller owns deterministic failure plans for one test or composed service.
// The zero value is ready to use and disabled until Arm is called.
type Controller struct {
	mu    sync.Mutex
	plans map[Point]*plan
}

type plan struct {
	remaining uint64
	err       error
}

// Arm causes the occurrence-th Hit at point to return err once. Occurrences are
// one-based. Existing state for the point is replaced.
func (c *Controller) Arm(point Point, occurrence uint64, err error) error {
	if _, ok := knownPoints[point]; !ok {
		return fmt.Errorf("%w: %q", ErrUnknownPoint, point)
	}
	if occurrence == 0 {
		return errors.New("fault-injection occurrence must be greater than zero")
	}
	if err == nil {
		return errors.New("fault-injection error must not be nil")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.plans == nil {
		c.plans = make(map[Point]*plan)
	}
	c.plans[point] = &plan{remaining: occurrence, err: err}
	return nil
}

// Hit advances one point. A nil controller, zero-value controller or unarmed
// point returns nil. A triggered plan is removed before its error is returned.
func (c *Controller) Hit(point Point) error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	armed := c.plans[point]
	if armed == nil {
		return nil
	}
	armed.remaining--
	if armed.remaining > 0 {
		return nil
	}
	delete(c.plans, point)
	return armed.err
}

// Reset removes all armed plans and occurrence counters.
func (c *Controller) Reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.plans)
}

// KnownPoints returns the sorted reviewed point names for inventories and tests.
func KnownPoints() []Point {
	points := make([]Point, 0, len(knownPoints))
	for point := range knownPoints {
		points = append(points, point)
	}
	sort.Slice(points, func(i, j int) bool { return points[i] < points[j] })
	return points
}
