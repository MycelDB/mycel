package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
	lexicalcutover "github.com/myceldb/mycel/internal/search/lexical/cutover"
	lexicalservice "github.com/myceldb/mycel/internal/search/lexical/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

type lexicalCutoverTestNative struct {
	scopes []nativeLexicalPromotionScope
	err    error
}

func (n lexicalCutoverTestNative) PromotionScopes(context.Context) ([]nativeLexicalPromotionScope, error) {
	return append([]nativeLexicalPromotionScope(nil), n.scopes...), n.err
}

type lexicalCutoverTestWrites struct{ enabled bool }

func (w *lexicalCutoverTestWrites) SetLegacyWritesEnabled(enabled bool) error {
	w.enabled = enabled
	return nil
}

type lexicalCutoverTestGraph struct {
	revision uint64
	nodes    []graphmodel.Node
}

func (g *lexicalCutoverTestGraph) IndexBuildCurrentRevision(context.Context, string, string) (uint64, error) {
	return g.revision, nil
}

func (g *lexicalCutoverTestGraph) ListNodes(_ context.Context, tx sessionmodel.GraphTransaction, _ int, token string) ([]graphmodel.Node, string, error) {
	if uint64(tx.BaseRevision) != g.revision {
		return nil, "", errors.New("wrong revision")
	}
	if token != "" {
		return nil, "", nil
	}
	return append([]graphmodel.Node(nil), g.nodes...), "", nil
}

func TestLexicalCutoverOperatorPromotesOnlyExactReadyEvidence(t *testing.T) {
	versionID, domainID := uuid.NewString(), uuid.NewString()
	scopes := []nativeLexicalPromotionScope{{IndexVersionID: versionID, SpaceID: "space", DomainID: domainID, Revision: 9}}
	writes := &lexicalCutoverTestWrites{enabled: true}
	controller := lexicalcutover.NewWithLegacyWrites(writes)
	operator := &lexicalCutoverOperator{controller: controller, native: lexicalCutoverTestNative{scopes: scopes}, quiesce: quiesce.NewCoordinator()}
	report := lexicalcutover.EquivalenceReport{
		Version: lexicalcutover.EquivalenceReportVersion, Qualified: true, ComparedQueries: 100, CompleteIndexVersionIDs: []string{versionID},
		Scopes: []lexicalcutover.EquivalenceScope{{IndexVersionID: versionID, SpaceID: "space", DomainID: domainID, Revision: 9}}, CompletedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	state, digest, _, err := operator.promote(context.Background(), lexicalcutover.OperatorRequest{ExpectedRevision: 1, Equivalence: &report})
	if err != nil {
		t.Fatal(err)
	}
	if state.Authority != lexicalcutover.AuthorityNative || state.Revision != 2 || digest == "" || writes.enabled {
		t.Fatalf("state=%+v digest=%q writes=%v", state, digest, writes.enabled)
	}
	controller = lexicalcutover.NewWithLegacyWrites(&lexicalCutoverTestWrites{enabled: true})
	operator.controller = controller
	report.Scopes[0].Revision++
	if _, _, _, err := operator.promote(context.Background(), lexicalcutover.OperatorRequest{ExpectedRevision: 1, Equivalence: &report}); !errors.Is(err, lexicalcutover.ErrPrecondition) {
		t.Fatalf("stale equivalence error=%v", err)
	}
}

func TestLexicalCutoverOperatorRejectsDistributedMailboxCommands(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	legacy := lexicalservice.NewModule()
	host := runtimetest.New(t.TempDir(), nil)
	if result := legacy.Init(ctx, host); !result.OK {
		t.Fatalf("legacy init: %v", result.Error)
	}
	operator, err := startLexicalCutoverOperator(ctx, host.DataDir(), legacy.CutoverController(), lexicalCutoverTestNative{}, legacy, &lexicalCutoverTestGraph{}, host.QuiesceCoordinator(), true, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer operator.Close()
	mailbox, err := lexicalcutover.NewOperatorMailbox(host.DataDir())
	if err != nil {
		t.Fatal(err)
	}
	requestCtx, requestCancel := context.WithTimeout(ctx, 5*time.Second)
	defer requestCancel()
	response, err := mailbox.Submit(requestCtx, lexicalcutover.OperatorRequest{Version: lexicalcutover.OperatorProtocolVersion, RequestID: uuid.NewString(), Action: lexicalcutover.OperatorActionRollback, ExpectedRevision: 1})
	if err != nil {
		t.Fatal(err)
	}
	if response.Succeeded || response.ErrorCode != "DISTRIBUTED_CUTOVER_UNAVAILABLE" || response.State.Revision != 1 {
		t.Fatalf("response=%+v", response)
	}
}

func TestLexicalCutoverOperatorRebuildsLegacyBeforeRollback(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	legacy := lexicalservice.NewModule()
	host := runtimetest.New(root, nil)
	if result := legacy.Init(ctx, host); !result.OK {
		t.Fatalf("legacy init: %v", result.Error)
	}
	spaceID, domainID, versionID := "space", uuid.NewString(), uuid.NewString()
	graph := &lexicalCutoverTestGraph{revision: 4, nodes: []graphmodel.Node{{ID: graphmodel.NodeID(uuid.New()), DomainID: graphmodel.DomainID(uuid.MustParse(domainID)), Labels: []string{"Page"}, Payload: map[string]any{"text": "rollback"}}}}
	controller := lexicalcutover.NewWithLegacyWrites(legacy)
	promoted, err := controller.Promote(lexicalcutover.Evidence{ExpectedRevision: 1, TargetReady: true, EquivalenceQualified: true, RollbackReady: true, QualificationDigest: "digest", CompleteIndexVersionIDs: []string{versionID}})
	if err != nil {
		t.Fatal(err)
	}
	operator := &lexicalCutoverOperator{
		controller: controller,
		native: lexicalCutoverTestNative{scopes: []nativeLexicalPromotionScope{{
			IndexVersionID: versionID, SpaceID: spaceID, DomainID: domainID, Revision: graph.revision,
		}}},
		legacy: legacy, graph: graph, quiesce: host.QuiesceCoordinator(),
	}
	state, _, catchupDigest, err := operator.rollback(ctx, lexicalcutover.OperatorRequest{ExpectedRevision: promoted.Revision})
	if err != nil {
		t.Fatal(err)
	}
	if state.Authority != lexicalcutover.AuthorityLegacy || !state.LegacyWritesEnabled || catchupDigest == "" || !legacy.LegacyWritesEnabled() {
		t.Fatalf("state=%+v catchup=%q writes=%v", state, catchupDigest, legacy.LegacyWritesEnabled())
	}
	status := legacy.Status(ctx, spaceID, domainID, graph.revision)
	if status.State != lexicalservice.StateFresh || status.IndexedGraphRevision != graph.revision {
		t.Fatalf("legacy status=%+v", status)
	}
}
