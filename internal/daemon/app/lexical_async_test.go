package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	daemonconfig "github.com/myceldb/mycel/internal/daemon/config"
	daemonruntime "github.com/myceldb/mycel/internal/daemon/runtime"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graphjournal "github.com/myceldb/mycel/internal/graph/journal"
	graph "github.com/myceldb/mycel/internal/graph/model"
	graphnotification "github.com/myceldb/mycel/internal/graph/notification"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	"github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicalindex "github.com/myceldb/mycel/internal/search/lexical/index"
	lexicalservice "github.com/myceldb/mycel/internal/search/lexical/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	domainspace "github.com/myceldb/mycel/internal/space/model"
)

func TestValidateAsyncLexicalJournalEntriesRejectsGap(t *testing.T) {
	err := validateAsyncLexicalJournalEntries([]graphjournal.Entry{{Version: 1, Revision: 2}}, 0, 2)
	if !errors.Is(err, graphnotification.ErrOutOfRange) {
		t.Fatalf("validateAsyncLexicalJournalEntries() error = %v, want out-of-range", err)
	}
}

func TestValidateAsyncLexicalJournalEntriesAllowsNonGraphRevisionGaps(t *testing.T) {
	err := validateAsyncLexicalJournalEntriesWithFrontier([]graphjournal.Entry{{Version: 1, Revision: 31}, {Version: 1, Revision: 39}}, 0, 39, true)
	if err != nil {
		t.Fatalf("validateAsyncLexicalJournalEntriesWithFrontier() error = %v, want nil", err)
	}
}

func TestAsyncLexicalConsumerIndexesGraphChange(t *testing.T) {
	ctx := context.Background()
	lexical := newTestLexicalModule(t)
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	nodeID := graph.NodeID(uuid.New())
	event := lexicalNodeEvent(spaceID, domainID, nodeID, 7, "raft blossom")
	consumer := &asyncLexicalConsumer{lexical: lexical, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := consumer.HandleGraphChange(ctx, event); err != nil {
		t.Fatalf("HandleGraphChange() error = %v", err)
	}
	status := lexical.Status(ctx, spaceID.String(), domainID.String(), 7)
	if status.State != lexicalservice.StateFresh || status.IndexedGraphRevision != 7 || status.LiveDocumentCount != 1 || status.SegmentCount != 1 {
		t.Fatalf("unexpected lexical status: %+v", status)
	}
	if err := consumer.HandleGraphChange(ctx, event); err != nil {
		t.Fatalf("duplicate HandleGraphChange() error = %v", err)
	}
	status = lexical.Status(ctx, spaceID.String(), domainID.String(), 7)
	if status.IndexedGraphRevision != 7 || status.LiveDocumentCount != 1 || status.SegmentCount != 1 {
		t.Fatalf("unexpected lexical status after duplicate delivery: %+v", status)
	}
	res, err := lexical.Search(ctx, spaceID.String(), domainID.String(), "raft", lexicalindex.SearchOptions{PageSize: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	if len(res.Results) != 1 || res.Results[0].NodeID != nodeID.String() || res.Results[0].IndexedGraphRevision != 7 {
		t.Fatalf("unexpected search results: %+v", res.Results)
	}
}

func TestAsyncLexicalConsumerAdvancesRevisionForNonDocumentChange(t *testing.T) {
	ctx := context.Background()
	lexical := newTestLexicalModule(t)
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	event := graphchange.CommittedEvent{
		ID:            uuid.New(),
		SpaceID:       spaceID,
		DomainID:      domainID,
		DomainIDs:     []graph.DomainID{domainID},
		GraphRevision: 1,
		Revision:      1,
		Changes:       []graphchange.Change{{Type: graphchange.ChangeTypeEdgeCreated, EdgeID: uuid.NewString()}},
		CommittedAt:   time.Now().UTC(),
	}
	consumer := &asyncLexicalConsumer{lexical: lexical, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := consumer.HandleGraphChange(ctx, event); err != nil {
		t.Fatalf("HandleGraphChange() error = %v", err)
	}
	status := lexical.Status(ctx, spaceID.String(), domainID.String(), 1)
	if status.State != lexicalservice.StateFresh || status.IndexedGraphRevision != 1 || status.LiveDocumentCount != 0 {
		t.Fatalf("non-document graph change status = %+v", status)
	}
}

func TestAsyncLexicalReplayUsesIndexedRevisionCursor(t *testing.T) {
	ctx := context.Background()
	lexical := newTestLexicalModule(t)
	notifications := newTestGraphNotifications(t)
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	firstNode := graph.NodeID(uuid.New())
	secondNode := graph.NodeID(uuid.New())
	first := lexicalNodeEvent(spaceID, domainID, firstNode, 1, "alpha raft")
	second := lexicalNodeEvent(spaceID, domainID, secondNode, 2, "beta raft")
	if err := notifications.OnGraphCommitted(ctx, first); err != nil {
		t.Fatalf("OnGraphCommitted(first) error = %v", err)
	}
	if err := notifications.OnGraphCommitted(ctx, second); err != nil {
		t.Fatalf("OnGraphCommitted(second) error = %v", err)
	}
	consumer := &asyncLexicalConsumer{lexical: lexical, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	scope := graphchange.Scope{SpaceID: spaceID.String(), DomainID: domainID.String()}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := replayAsyncLexicalScope(ctx, logger, notifications, lexical, nil, consumer, scope); err != nil {
		t.Fatalf("replayAsyncLexicalScope() error = %v", err)
	}
	status := lexical.Status(ctx, spaceID.String(), domainID.String(), 2)
	if status.State != lexicalservice.StateFresh || status.IndexedGraphRevision != 2 || status.LiveDocumentCount != 2 || status.SegmentCount != 2 {
		t.Fatalf("unexpected lexical status after first replay: %+v", status)
	}
	if err := replayAsyncLexicalScope(ctx, logger, notifications, lexical, nil, consumer, scope); err != nil {
		t.Fatalf("second replayAsyncLexicalScope() error = %v", err)
	}
	status = lexical.Status(ctx, spaceID.String(), domainID.String(), 2)
	if status.IndexedGraphRevision != 2 || status.LiveDocumentCount != 2 || status.SegmentCount != 2 {
		t.Fatalf("unexpected lexical status after second replay: %+v", status)
	}
}

func TestAsyncLexicalReplayAutomaticallyRebuildsUnavailableIndexFromGraphSnapshot(t *testing.T) {
	ctx, lexical, notifications, spaceID, domainID, first, second := newAsyncLexicalReplayFixture(t, true)
	if err := lexical.Rebuild(ctx, spaceID.String(), domainID.String(), nil, 2); err != nil {
		t.Fatalf("seed lexical artifact: %v", err)
	}
	if err := lexical.MarkRebuildRequired(ctx, spaceID.String(), domainID.String(), "authoritative graph-change journal gap", 2); err != nil {
		t.Fatalf("mark lexical rebuild required: %v", err)
	}

	consumer := &asyncLexicalConsumer{
		lexical: lexical,
		graph:   &lexicalSnapshotReaderForTest{nodes: []graph.Node{*first.Changes[0].Node, *second.Changes[0].Node}},
	}
	scope := graphchange.Scope{SpaceID: spaceID.String(), DomainID: domainID.String()}
	if err := replayAsyncLexicalScope(ctx, nil, notifications, lexical, lexicalRevisionReaderForTest{revision: 2}, consumer, scope); err != nil {
		t.Fatalf("replayAsyncLexicalScope() error = %v", err)
	}
	status := lexical.Status(ctx, spaceID.String(), domainID.String(), 2)
	if status.State != lexicalservice.StateFresh || status.IndexedGraphRevision != 2 || status.LiveDocumentCount != 2 || status.SegmentCount != 1 {
		t.Fatalf("automatically rebuilt lexical status = %+v", status)
	}
	result, err := lexical.Search(ctx, spaceID.String(), domainID.String(), "beta", lexicalindex.SearchOptions{PageSize: 10})
	if err != nil {
		t.Fatalf("Search() after automatic rebuild: %v", err)
	}
	if len(result.Results) != 1 || result.Results[0].NodeID != second.Changes[0].NodeID {
		t.Fatalf("Search() after automatic rebuild results = %+v", result.Results)
	}
}

func TestAsyncLexicalCoordinatorAutomaticallyRepairsReplayGapFromGraphSnapshot(t *testing.T) {
	ctx := context.Background()
	lexical := newTestLexicalModule(t)
	notifications := newTestGraphNotifications(t)
	notifications.SetRetentionForTest(1, time.Hour)
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	events := []graphchange.CommittedEvent{
		lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), 1, "first raft"),
		lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), 2, "second raft"),
		lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), 3, "third raft"),
	}
	for _, event := range events {
		if err := notifications.OnGraphCommitted(ctx, event); err != nil {
			t.Fatalf("OnGraphCommitted(%d) error = %v", eventRevision(event), err)
		}
	}
	if err := lexical.Rebuild(ctx, spaceID.String(), domainID.String(), []lexicalindex.IndexedDocument{{Document: analyzer.ExtractNodeDocument(*events[0].Changes[0].Node), GraphRevision: 1}}, 1); err != nil {
		t.Fatalf("seed lexical artifact: %v", err)
	}
	reader := &lexicalSnapshotReaderForTest{nodes: []graph.Node{*events[0].Changes[0].Node, *events[1].Changes[0].Node, *events[2].Changes[0].Node}}
	registration, coordinator, err := registerAsyncLexicalConsumerWithJournal(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), notifications, lexical, lexicalRevisionReaderForTest{revision: 3}, nil, reader, 0)
	if err != nil {
		t.Fatalf("registerAsyncLexicalConsumerWithJournal() error = %v", err)
	}
	t.Cleanup(func() {
		if err := registration.Close(); err != nil {
			t.Errorf("close lexical registration: %v", err)
		}
	})
	t.Cleanup(coordinator.Close)
	coordinator.schedule(graphchange.Scope{SpaceID: spaceID.String(), DomainID: domainID.String()})
	deadline := time.Now().Add(3 * time.Second)
	for {
		status := lexical.Status(ctx, spaceID.String(), domainID.String(), 3)
		if status.State == lexicalservice.StateFresh && status.IndexedGraphRevision == 3 && status.LiveDocumentCount == 3 && status.SegmentCount == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("coordinator did not repair replay gap: %+v", status)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestAsyncLexicalReplayPublishesOnlyFinalFrontier(t *testing.T) {
	ctx := context.Background()
	notifications := newTestGraphNotifications(t)
	projection := &recordingAsyncLexicalProjection{status: lexicalservice.Status{State: lexicalservice.StateUnavailable}}
	consumer := &recordingAsyncLexicalReplayConsumer{projection: projection}
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	for revision := uint64(1); revision <= 3; revision++ {
		if err := notifications.OnGraphCommitted(ctx, lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), revision, "historical replay")); err != nil {
			t.Fatalf("OnGraphCommitted(%d) error = %v", revision, err)
		}
	}

	scope := graphchange.Scope{SpaceID: spaceID.String(), DomainID: domainID.String()}
	if err := replayAsyncLexicalScope(ctx, nil, notifications, projection, nil, consumer, scope); err != nil {
		t.Fatalf("replayAsyncLexicalScope() error = %v", err)
	}
	if len(projection.refreshes) != 1 || projection.refreshes[0] != 3 {
		t.Fatalf("common projection refreshes = %v, want only final revision [3]", projection.refreshes)
	}
	wantSequence := []string{"materialize:1", "materialize:2", "materialize:3", "refresh:3"}
	if !reflect.DeepEqual(projection.sequence, wantSequence) {
		t.Fatalf("replay publication sequence = %v, want %v", projection.sequence, wantSequence)
	}
}

func TestAsyncLexicalReplayGapDoesNotAdvanceLaterRevisions(t *testing.T) {
	ctx := context.Background()
	lexical := newTestLexicalModule(t)
	notifications := newTestGraphNotifications(t)
	notifications.SetRetentionForTest(1, time.Hour)
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	consumer := &asyncLexicalConsumer{lexical: lexical, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	first := lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), 1, "revision 1 raft")
	if err := consumer.HandleGraphChange(ctx, first); err != nil {
		t.Fatalf("HandleGraphChange(first) error = %v", err)
	}
	for revision := uint64(1); revision <= 3; revision++ {
		event := first
		if revision > 1 {
			event = lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), revision, "retained raft")
		}
		if err := notifications.OnGraphCommitted(ctx, event); err != nil {
			t.Fatalf("OnGraphCommitted(%d) error = %v", revision, err)
		}
	}
	scope := graphchange.Scope{SpaceID: spaceID.String(), DomainID: domainID.String()}
	if err := replayAsyncLexicalScope(ctx, consumer.logger, notifications, lexical, nil, consumer, scope); err == nil {
		t.Fatal("replayAsyncLexicalScope() error = nil, want retention gap")
	}
	fourth := lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), 4, "later raft")
	if err := notifications.OnGraphCommitted(ctx, fourth); err != nil {
		t.Fatalf("OnGraphCommitted(4) error = %v", err)
	}
	if err := replayAsyncLexicalScope(ctx, consumer.logger, notifications, lexical, nil, consumer, scope); err == nil {
		t.Fatal("second replayAsyncLexicalScope() error = nil, want retention gap")
	}
	status := lexical.Status(ctx, spaceID.String(), domainID.String(), 4)
	if status.State != lexicalservice.StateStale || status.IndexedGraphRevision != 1 {
		t.Fatalf("lexical cursor advanced across replay gap: %+v", status)
	}
}

func TestAsyncLexicalReplayStopsAtFailedRevision(t *testing.T) {
	ctx := context.Background()
	lexical := newTestLexicalModule(t)
	notifications := newTestGraphNotifications(t)
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	for revision := uint64(1); revision <= 3; revision++ {
		if err := notifications.OnGraphCommitted(ctx, lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), revision, "ordered raft")); err != nil {
			t.Fatalf("OnGraphCommitted(%d) error = %v", revision, err)
		}
	}
	delegate := &asyncLexicalConsumer{lexical: lexical, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	consumer := &failingAsyncLexicalConsumer{delegate: delegate, failRevision: 2}
	scope := graphchange.Scope{SpaceID: spaceID.String(), DomainID: domainID.String()}
	if err := replayAsyncLexicalScope(ctx, delegate.logger, notifications, lexical, nil, consumer, scope); err == nil {
		t.Fatal("replayAsyncLexicalScope() error = nil, want revision 2 failure")
	}
	status := lexical.Status(ctx, spaceID.String(), domainID.String(), 3)
	if status.State != lexicalservice.StateStale || status.IndexedGraphRevision != 1 || status.LiveDocumentCount != 1 {
		t.Fatalf("lexical replay advanced beyond failed revision: %+v", status)
	}
	consumer.failRevision = 0
	if err := replayAsyncLexicalScope(ctx, delegate.logger, notifications, lexical, nil, consumer, scope); err != nil {
		t.Fatalf("replayAsyncLexicalScope(retry) error = %v", err)
	}
	status = lexical.Status(ctx, spaceID.String(), domainID.String(), 3)
	if status.State != lexicalservice.StateFresh || status.IndexedGraphRevision != 3 || status.LiveDocumentCount != 3 {
		t.Fatalf("lexical replay retry status = %+v", status)
	}
}

func TestValidateAsyncLexicalReplayRejectsHolesAndOutOfOrderEvents(t *testing.T) {
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	event := func(revision uint64) graphchange.CommittedEvent {
		return lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), revision, "raft")
	}
	if err := validateAsyncLexicalReplay([]graphchange.CommittedEvent{event(1), event(3)}, 0, 3); !errors.Is(err, graphnotification.ErrOutOfRange) {
		t.Fatalf("hole validation error = %v, want ErrOutOfRange", err)
	}
	if err := validateAsyncLexicalReplay([]graphchange.CommittedEvent{event(2), event(1)}, 0, 2); !errors.Is(err, graphnotification.ErrOutOfRange) {
		t.Fatalf("out-of-order validation error = %v, want ErrOutOfRange", err)
	}
}

func TestAsyncLexicalCatchupPrecedesRegisteredLiveDelivery(t *testing.T) {
	ctx, lexical, notifications, spaceID, domainID, _, second := newAsyncLexicalReplayFixture(t, false)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	registration, coordinator, err := registerAsyncLexicalConsumer(ctx, logger, notifications, lexical, nil)
	if err != nil {
		t.Fatalf("registerAsyncLexicalConsumer() error = %v", err)
	}
	t.Cleanup(func() {
		if err := registration.Close(); err != nil {
			t.Errorf("close lexical registration: %v", err)
		}
	})
	t.Cleanup(coordinator.Close)
	coordinator.schedule(graphchange.Scope{SpaceID: spaceID.String(), DomainID: domainID.String()})
	if err := notifications.OnGraphCommitted(ctx, second); err != nil {
		t.Fatalf("OnGraphCommitted(second) error = %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		status := lexical.Status(ctx, spaceID.String(), domainID.String(), 2)
		if status.State == lexicalservice.StateFresh && status.IndexedGraphRevision == 2 && status.LiveDocumentCount == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("lexical catch-up did not finish before live delivery: %+v", status)
		}
		time.Sleep(time.Millisecond)
	}
	for {
		coordinator.mu.Lock()
		workerCount := len(coordinator.workers)
		coordinator.mu.Unlock()
		if workerCount == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("lexical scope workers retained after catch-up: %d", workerCount)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestAsyncLexicalTerminalMismatchPendingWakeupIsNotLost(t *testing.T) {
	ctx, lexical, notifications, spaceID, domainID, first, second := newAsyncLexicalReplayFixture(t, false)
	consumer := &asyncLexicalConsumer{lexical: lexical, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := consumer.HandleGraphChange(ctx, first); err != nil {
		t.Fatalf("HandleGraphChange(first) error = %v", err)
	}
	// Block the mismatch confirmation read after it captures notification
	// revision 1. Publishing revision 2 while blocked makes the current attempt
	// return terminal ErrOutOfRange with a pending wake-up.
	revisions := &blockingAsyncLexicalRevisionReader{revision: 2, blockCall: 2, started: make(chan struct{}), release: make(chan struct{})}
	registration, coordinator, err := registerAsyncLexicalConsumer(ctx, consumer.logger, notifications, lexical, revisions)
	if err != nil {
		t.Fatalf("registerAsyncLexicalConsumer() error = %v", err)
	}
	t.Cleanup(func() {
		if err := registration.Close(); err != nil {
			t.Errorf("close lexical registration: %v", err)
		}
	})
	t.Cleanup(coordinator.Close)
	revisionReadReleased := false
	t.Cleanup(func() {
		if !revisionReadReleased {
			close(revisions.release)
		}
	})
	scope := graphchange.Scope{SpaceID: spaceID.String(), DomainID: domainID.String()}
	coordinator.schedule(scope)
	select {
	case <-revisions.started:
	case <-time.After(3 * time.Second):
		t.Fatal("scope worker did not reach graph revision read")
	}
	if err := registration.Close(); err != nil {
		t.Fatalf("close lexical registration before isolated wake-up: %v", err)
	}
	if err := notifications.OnGraphCommitted(ctx, second); err != nil {
		t.Fatalf("OnGraphCommitted(second) error = %v", err)
	}
	coordinator.schedule(scope)
	close(revisions.release)
	revisionReadReleased = true
	deadline := time.Now().Add(3 * time.Second)
	for {
		status := lexical.Status(ctx, spaceID.String(), domainID.String(), 2)
		if status.State == lexicalservice.StateFresh && status.IndexedGraphRevision == 2 && status.LiveDocumentCount == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("lexical worker lost completing revision wake-up: %+v", status)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestAsyncLexicalReplayRepairsCursorAheadOfDomainRevision(t *testing.T) {
	ctx, lexical, notifications, spaceID, domainID, _, _ := newAsyncLexicalReplayFixture(t, true)
	if err := lexical.Rebuild(ctx, spaceID.String(), domainID.String(), nil, 9); err != nil {
		t.Fatalf("seed poisoned lexical cursor: %v", err)
	}
	if status := lexical.Status(ctx, spaceID.String(), domainID.String(), 2); status.State != lexicalservice.StateError {
		t.Fatalf("poisoned cursor status = %+v, want error", status)
	}

	consumer := &asyncLexicalConsumer{lexical: lexical, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := replayAsyncLexicalScope(ctx, consumer.logger, notifications, lexical, nil, consumer, graphchange.Scope{SpaceID: spaceID.String(), DomainID: domainID.String()}); err != nil {
		t.Fatalf("replayAsyncLexicalScope() error = %v", err)
	}
	status := lexical.Status(ctx, spaceID.String(), domainID.String(), 2)
	if status.State != lexicalservice.StateFresh || status.IndexedGraphRevision != 2 || status.LiveDocumentCount != 2 {
		t.Fatalf("repaired lexical status = %+v", status)
	}
	result, err := lexical.Search(ctx, spaceID.String(), domainID.String(), "raft", lexicalindex.SearchOptions{PageSize: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	if len(result.Results) != 2 {
		t.Fatalf("Search() results = %+v, want both replayed nodes", result.Results)
	}
}

func TestAsyncLexicalReplayPreservesInvalidCursorWhenFullHistoryIsUnavailable(t *testing.T) {
	ctx := context.Background()
	lexical := newTestLexicalModule(t)
	notifications := newTestGraphNotifications(t)
	notifications.SetRetentionForTest(1, time.Hour)
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	if err := notifications.OnGraphCommitted(ctx, lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), 1, "alpha raft")); err != nil {
		t.Fatalf("OnGraphCommitted(first) error = %v", err)
	}
	if err := notifications.OnGraphCommitted(ctx, lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), 2, "beta raft")); err != nil {
		t.Fatalf("OnGraphCommitted(second) error = %v", err)
	}
	if err := lexical.Rebuild(ctx, spaceID.String(), domainID.String(), nil, 9); err != nil {
		t.Fatalf("seed poisoned lexical cursor: %v", err)
	}
	consumer := &asyncLexicalConsumer{lexical: lexical, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	err := replayAsyncLexicalScope(ctx, consumer.logger, notifications, lexical, nil, consumer, graphchange.Scope{SpaceID: spaceID.String(), DomainID: domainID.String()})
	if err == nil {
		t.Fatal("replayAsyncLexicalScope() error = nil, want replay gap")
	}
	status := lexical.Status(ctx, spaceID.String(), domainID.String(), 2)
	if status.State != lexicalservice.StateError || status.IndexedGraphRevision != 9 {
		t.Fatalf("invalid cursor was reset without complete history: %+v", status)
	}
}

func TestAsyncLexicalDurableReplayStaysOrderedWithoutWriteBackpressure(t *testing.T) {
	ctx := context.Background()
	lexical := newTestLexicalModule(t)
	notifications := newTestGraphNotifications(t)
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	first := lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), 1, "revision 1 raft")
	if err := notifications.OnGraphCommitted(ctx, first); err != nil {
		t.Fatalf("OnGraphCommitted(first) error = %v", err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	consumer := &asyncLexicalConsumer{lexical: lexical, logger: logger}
	if err := consumer.HandleGraphChange(ctx, first); err != nil {
		t.Fatalf("HandleGraphChange(first) error = %v", err)
	}
	registration, coordinator, err := registerAsyncLexicalConsumer(ctx, logger, notifications, lexical, nil)
	if err != nil {
		t.Fatalf("registerAsyncLexicalConsumer() error = %v", err)
	}
	t.Cleanup(func() {
		if err := registration.Close(); err != nil {
			t.Errorf("close lexical registration: %v", err)
		}
	})
	t.Cleanup(coordinator.Close)

	snapshotStarted := make(chan struct{})
	releaseSnapshot := make(chan struct{})
	releaseOnce := sync.Once{}
	release := func() { releaseOnce.Do(func() { close(releaseSnapshot) }) }
	t.Cleanup(release)
	rebuildDone := make(chan error, 1)
	go func() {
		rebuildDone <- lexical.RebuildFromSnapshot(ctx, spaceID.String(), domainID.String(), func() ([]lexicalindex.IndexedDocument, uint64, error) {
			close(snapshotStarted)
			<-releaseSnapshot
			doc := analyzer.ExtractNodeDocument(*first.Changes[0].Node)
			return []lexicalindex.IndexedDocument{{Document: doc, GraphRevision: 1}}, 1, nil
		})
	}()
	<-snapshotStarted

	const lastRevision = uint64(68)
	publishDone := make(chan error, 1)
	go func() {
		for revision := uint64(2); revision <= lastRevision; revision++ {
			event := lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), revision, "queued raft")
			if err := notifications.OnGraphCommitted(ctx, event); err != nil {
				publishDone <- err
				return
			}
		}
		publishDone <- nil
	}()
	select {
	case err := <-publishDone:
		if err != nil {
			t.Fatalf("publish queued graph changes: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("graph-change publication blocked behind lexical rebuild")
	}
	current, err := notifications.CurrentRevision(ctx, spaceID.String(), domainID.String())
	if err != nil {
		t.Fatalf("CurrentRevision() error = %v", err)
	}
	if current != lastRevision {
		t.Fatalf("notification revision = %d, want %d before rebuild release", current, lastRevision)
	}
	release()
	if err := <-rebuildDone; err != nil {
		t.Fatalf("RebuildFromSnapshot() error = %v", err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		status := lexical.Status(ctx, spaceID.String(), domainID.String(), lastRevision)
		if status.State == lexicalservice.StateFresh && status.IndexedGraphRevision == lastRevision && status.LiveDocumentCount == int(lastRevision) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("lexical delivery did not reach revision %d: %+v", lastRevision, status)
		}
		time.Sleep(time.Millisecond)
	}
}

type recordingAsyncLexicalProjection struct {
	status    lexicalservice.Status
	refreshes []uint64
	sequence  []string
}

func (p *recordingAsyncLexicalProjection) RefreshCommonProjection(_ context.Context, _ string, _ string, revision uint64) error {
	p.refreshes = append(p.refreshes, revision)
	p.sequence = append(p.sequence, fmt.Sprintf("refresh:%d", revision))
	return nil
}

func (p *recordingAsyncLexicalProjection) RebuildWithoutPublication(_ context.Context, _ string, _ string, _ []lexicalindex.IndexedDocument, revision uint64) error {
	p.status.State = lexicalservice.StateFresh
	p.status.IndexedGraphRevision = revision
	p.status.LatestKnownGraphRevision = revision
	return nil
}

func (p *recordingAsyncLexicalProjection) Status(_ context.Context, _ string, _ string, latestRevision uint64) lexicalservice.Status {
	p.status.LatestKnownGraphRevision = latestRevision
	return p.status
}

type recordingAsyncLexicalReplayConsumer struct {
	projection *recordingAsyncLexicalProjection
}

func (c *recordingAsyncLexicalReplayConsumer) HandleGraphChange(ctx context.Context, event graphchange.CommittedEvent) error {
	if err := c.materialize(event); err != nil {
		return err
	}
	return c.projection.RefreshCommonProjection(ctx, event.SpaceID.String(), event.DomainID.String(), eventRevision(event))
}

func (c *recordingAsyncLexicalReplayConsumer) HandleGraphChangeForReplay(_ context.Context, event graphchange.CommittedEvent) error {
	return c.materialize(event)
}

func (c *recordingAsyncLexicalReplayConsumer) materialize(event graphchange.CommittedEvent) error {
	revision := eventRevision(event)
	c.projection.status.State = lexicalservice.StateFresh
	c.projection.status.IndexedGraphRevision = revision
	c.projection.status.LatestKnownGraphRevision = revision
	c.projection.sequence = append(c.projection.sequence, fmt.Sprintf("materialize:%d", revision))
	return nil
}

func (*recordingAsyncLexicalReplayConsumer) HandleGraphChangeGap(_ context.Context, _ graphchange.Gap) error {
	return errors.New("unexpected graph-change replay gap")
}

func newAsyncLexicalReplayFixture(t *testing.T, commitSecond bool) (context.Context, *lexicalservice.Module, *graphnotification.Module, domainspace.SpaceID, graph.DomainID, graphchange.CommittedEvent, graphchange.CommittedEvent) {
	t.Helper()
	ctx := context.Background()
	lexical := newTestLexicalModule(t)
	notifications := newTestGraphNotifications(t)
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	first := lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), 1, "alpha raft")
	second := lexicalNodeEvent(spaceID, domainID, graph.NodeID(uuid.New()), 2, "beta raft")
	if err := notifications.OnGraphCommitted(ctx, first); err != nil {
		t.Fatalf("OnGraphCommitted(first) error = %v", err)
	}
	if commitSecond {
		if err := notifications.OnGraphCommitted(ctx, second); err != nil {
			t.Fatalf("OnGraphCommitted(second) error = %v", err)
		}
	}
	return ctx, lexical, notifications, spaceID, domainID, first, second
}

type lexicalRevisionReaderForTest struct {
	revision int64
}

func (r lexicalRevisionReaderForTest) CurrentDomainRevision(context.Context, string, string) (int64, error) {
	return r.revision, nil
}

type lexicalSnapshotReaderForTest struct {
	nodes []graph.Node
}

func (r *lexicalSnapshotReaderForTest) GetNode(_ context.Context, _ sessionmodel.GraphTransaction, nodeID string) (graph.Node, error) {
	for _, node := range r.nodes {
		if node.ID.String() == nodeID {
			return node, nil
		}
	}
	return graph.Node{}, graphservice.ErrNotFound
}

func (r *lexicalSnapshotReaderForTest) ListNodes(_ context.Context, _ sessionmodel.GraphTransaction, _ int, pageToken string) ([]graph.Node, string, error) {
	if pageToken != "" {
		return nil, "", nil
	}
	return append([]graph.Node(nil), r.nodes...), "", nil
}

type blockingAsyncLexicalRevisionReader struct {
	mu        sync.Mutex
	revision  int64
	started   chan struct{}
	release   chan struct{}
	calls     int
	blockCall int
}

func (r *blockingAsyncLexicalRevisionReader) CurrentDomainRevision(context.Context, string, string) (int64, error) {
	r.mu.Lock()
	r.calls++
	shouldBlock := r.calls == r.blockCall
	r.mu.Unlock()
	if shouldBlock {
		close(r.started)
		<-r.release
	}
	return r.revision, nil
}

type failingAsyncLexicalConsumer struct {
	delegate     graphnotification.Consumer
	failRevision uint64
}

func (c *failingAsyncLexicalConsumer) HandleGraphChange(ctx context.Context, event graphchange.CommittedEvent) error {
	if eventRevision(event) == c.failRevision {
		return errors.New("injected lexical indexing failure")
	}
	return c.delegate.HandleGraphChange(ctx, event)
}

func (c *failingAsyncLexicalConsumer) HandleGraphChangeGap(ctx context.Context, gap graphchange.Gap) error {
	return c.delegate.HandleGraphChangeGap(ctx, gap)
}

func newTestLexicalModule(t *testing.T) *lexicalservice.Module {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := daemonconfig.Config{DataDir: t.TempDir(), Mode: daemonconfig.DefaultMode, LogLevel: daemonconfig.DefaultLogLevel, LogFormat: daemonconfig.DefaultLogFormat, GRPCAddr: "127.0.0.1:0"}
	rt := daemonruntime.New(cfg, logger, "", nil)
	lexical := lexicalservice.NewModule()
	if result := lexical.Init(context.Background(), rt); !result.OK {
		t.Fatalf("lexical Init() failed: %+v", result)
	}
	return lexical
}

func newTestGraphNotifications(t *testing.T) *graphnotification.Module {
	t.Helper()
	notifications := graphnotification.NewModule()
	notifications.SetDataDirForTest(t.TempDir())
	t.Cleanup(func() {
		if err := notifications.Close(); err != nil {
			t.Errorf("close graph notification module: %v", err)
		}
	})
	return notifications
}

func lexicalNodeEvent(spaceID domainspace.SpaceID, domainID graph.DomainID, nodeID graph.NodeID, revision uint64, text string) graphchange.CommittedEvent {
	node := graph.Node{ID: nodeID, DomainID: domainID, Labels: []string{"Document"}, Payload: map[string]any{"text": text}, Properties: map[string]any{"title": text}}
	return graphchange.CommittedEvent{
		ID:              uuid.New(),
		SpaceID:         spaceID,
		DomainID:        domainID,
		DomainIDs:       []graph.DomainID{domainID},
		TxnID:           uuid.New(),
		TransactionID:   uuid.New(),
		GraphRevision:   revision,
		Revision:        revision,
		Changes:         []graphchange.Change{{Type: graphchange.ChangeTypeNodeCreated, NodeID: nodeID.String(), Node: &node, AffectedNodeIDs: []string{nodeID.String()}}},
		CreatedNodeIDs:  []graph.NodeID{nodeID},
		AffectedNodeIDs: []graph.NodeID{nodeID},
		CommittedAt:     time.Now().UTC(),
	}
}
