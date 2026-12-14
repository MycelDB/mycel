package service

import (
	"context"
	"testing"

	"github.com/google/uuid"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graph "github.com/myceldb/mycel/internal/graph/model"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
	lexicalcutover "github.com/myceldb/mycel/internal/search/lexical/cutover"
	domainspace "github.com/myceldb/mycel/internal/space/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestModuleLegacyWriteGateSkipsCommittedGraphMutation(t *testing.T) {
	ctx := context.Background()
	m := NewModule()
	rt := runtimetest.New(t.TempDir(), nil)
	if result := m.Init(ctx, rt); !result.OK {
		t.Fatalf("Init() error=%v", result.Error)
	}
	if err := m.SetLegacyWritesEnabled(false); err != nil {
		t.Fatal(err)
	}
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	if err := m.MarkRebuildRequired(ctx, spaceID.String(), domainID.String(), "expected native-authority replay gap", 1); err != nil {
		t.Fatal(err)
	}
	if len(m.services) != 0 {
		t.Fatalf("disabled legacy writes created rebuild-required service state: %d", len(m.services))
	}
	nodeID := graph.NodeID(uuid.New())
	event := graphchange.CommittedEvent{ID: uuid.New(), SpaceID: spaceID, DomainID: domainID, DomainIDs: []graph.DomainID{domainID}, GraphRevision: 1, Revision: 1, Changes: []graphchange.Change{{Type: graphchange.ChangeTypeNodeCreated, NodeID: nodeID.String(), Node: &graph.Node{ID: nodeID, DomainID: domainID, Labels: []string{"Page"}, Payload: map[string]any{"text": "native authority"}}}}}
	if err := m.OnGraphCommitted(ctx, event); err != nil {
		t.Fatal(err)
	}
	if m.LegacyWritesEnabled() || len(m.services) != 0 {
		t.Fatalf("disabled legacy writes mutated services=%d enabled=%v", len(m.services), m.LegacyWritesEnabled())
	}
	if err := m.SetLegacyWritesEnabled(true); err != nil {
		t.Fatal(err)
	}
	if err := m.OnGraphCommitted(ctx, event); err != nil {
		t.Fatal(err)
	}
	if !m.LegacyWritesEnabled() || len(m.services) != 1 {
		t.Fatalf("enabled legacy writes services=%d enabled=%v", len(m.services), m.LegacyWritesEnabled())
	}
}

func TestModuleInitRestoresPersistentNativeAuthorityBeforeStart(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	first := NewModule()
	if result := first.Init(ctx, runtimetest.New(root, nil)); !result.OK {
		t.Fatalf("first Init() error=%v", result.Error)
	}
	if _, err := first.CutoverController().Promote(lexicalcutover.Evidence{ExpectedRevision: 1, TargetReady: true, EquivalenceQualified: true, RollbackReady: true, QualificationDigest: "digest", CompleteIndexVersionIDs: []string{"version"}}); err != nil {
		t.Fatal(err)
	}
	second := NewModule()
	if result := second.Init(ctx, runtimetest.New(root, nil)); !result.OK {
		t.Fatalf("second Init() error=%v", result.Error)
	}
	if second.LegacyWritesEnabled() {
		t.Fatal("legacy writes were enabled before module start under persisted native authority")
	}
	if state := second.CutoverController().State(); state.Authority != lexicalcutover.AuthorityNative || state.Revision != 2 {
		t.Fatalf("restored cutover state=%+v", state)
	}
}

func TestModuleQuiesceRejectsIndexMutation(t *testing.T) {
	ctx := context.Background()
	m := NewModule()
	rt := runtimetest.New(t.TempDir(), nil)
	if result := m.Init(ctx, rt); !result.OK {
		t.Fatalf("Init() error=%v", result.Error)
	}
	participants := rt.QuiesceCoordinator().Participants()
	if len(participants) != 1 || participants[0].Name() != ModuleName {
		t.Fatalf("participants=%v, want lexical_search", participants)
	}
	lease, err := rt.QuiesceCoordinator().QuiesceAll(ctx, quiesce.Request{Reason: "test backup", Mode: quiesce.ModeBackup, Source: "test"})
	if err != nil {
		t.Fatalf("QuiesceAll() error=%v", err)
	}
	defer lease.Release(context.Background())
	spaceID := uuid.New()
	domainID := graph.DomainID(uuid.New())
	nodeID := graph.NodeID(uuid.New())
	err = m.OnGraphCommitted(ctx, graphchange.CommittedEvent{
		ID:            uuid.New(),
		SpaceID:       domainspace.SpaceID(spaceID),
		DomainID:      domainID,
		DomainIDs:     []graph.DomainID{domainID},
		GraphRevision: 1,
		Revision:      1,
		Changes: []graphchange.Change{{Type: graphchange.ChangeTypeNodeCreated, NodeID: nodeID.String(), Node: &graph.Node{
			ID:       nodeID,
			DomainID: domainID,
			Labels:   []string{"Page"},
			Payload:  map[string]any{"text": "backup quiesce test"},
		}}},
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("OnGraphCommitted() error=%v, want Unavailable", err)
	}
}
