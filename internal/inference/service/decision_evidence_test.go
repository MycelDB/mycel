package service

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/inference/connectors"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	"github.com/myceldb/mycel/internal/wal"
)

func TestQueryInvokeReusesDurableDecisionOnlyWithinInvocation(t *testing.T) {
	ctx := context.Background()
	m, f, req, fake, source := queryDecisionFixture(t, ctx)
	var previous domaininference.PolicyDecisionID
	for i := 1; i <= 2; i++ {
		resp, err := m.Invoke(ctx, req)
		if err != nil || !resp.Allowed || resp.Decision.ID == uuid.Nil || resp.Decision.ID == previous {
			t.Fatalf("invocation %d: allowed=%t distinct decision=%t, err=%v", i, resp.Allowed, resp.Decision.ID != previous, err)
		}
		previous = resp.Decision.ID
		assertQueryDecisionEvidence(t, ctx, m, f, resp, i, i, domaininference.PolicyDecisionAllowed)
		if source.evaluations != 4*i {
			t.Fatalf("got %d fresh evaluations for %d invocations", source.evaluations, i)
		}
		applied, err := m.walProgress.AppliedLSN(ctx)
		if committed := m.wal.LastCommittedLSN(); err != nil || committed != wal.LSN(2*i) || applied != committed {
			t.Fatalf("expected one committed and applied decision and usage write per invocation: wal=%d, applied=%d, err=%v", committed, applied, err)
		}
	}
	if n, _ := fake.Calls(); n != 2 {
		t.Fatalf("got %d provider attempts, want 2", n)
	}
}

func TestQueryInvokeRecordsChangedEvidenceBeforeProvider(t *testing.T) {
	for _, kind := range []string{"same route, new revision", "new policy match", "revoked", "changed grant"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			m, f, req, fake, source := queryDecisionFixture(t, ctx)
			var changedGrant domaininference.CredentialGrantID
			m.SetSecretResolver(decisionSecretResolver(func(ctx context.Context) error {
				// This runs after the early evaluations, before the final recheck.
				switch kind {
				case "same route, new revision":
					source.space++
				case "new policy match":
					_, err := f.spaceMgr.UpsertPolicy(ctx, domaininference.Policy{SpaceID: f.spaceID, Operations: []domaininference.Operation{domaininference.OperationEmbeddings}, Action: domaininference.PolicyActionAllow, State: domaininference.PolicyStateActive})
					return err
				case "revoked":
					// Leave the revision source unchanged deliberately: checking
					// only a revision would miss the changed authorization.
					_, err := f.spaceMgr.UpsertPolicy(ctx, domaininference.Policy{SpaceID: f.spaceID, Operations: []domaininference.Operation{domaininference.OperationEmbeddings}, Action: domaininference.PolicyActionDeny, State: domaininference.PolicyStateActive})
					return err
				case "changed grant":
					space, err := m.SpaceManager(ctx, f.spaceID)
					if err != nil {
						return err
					}
					grants, err := space.ListCredentialGrants(ctx)
					if err != nil {
						return err
					}
					for _, g := range grants {
						if len(g.Operations) != 1 || g.Operations[0] != domaininference.OperationEmbeddings {
							continue
						}
						if err := f.spaceMgr.DeleteCredentialGrant(ctx, g.ID); err != nil {
							return err
						}
						g.ID = uuid.New()
						changedGrant = g.ID
						_, err := f.spaceMgr.UpsertCredentialGrant(ctx, g)
						return err
					}
					return errors.New("missing query embedding grant")
				}
				return nil
			}))
			resp, err := m.Invoke(ctx, req)
			calls, _ := fake.Calls()
			if source.evaluations != 4 {
				t.Fatalf("got %d evaluations; final recheck did not run", source.evaluations)
			}
			if kind == "same route, new revision" || kind == "new policy match" {
				if err != nil || !resp.Allowed || calls != 1 || resp.Decision.SpaceAuthorizationRevision != source.space {
					t.Fatalf("fresh allowed evidence: allowed=%t, calls=%d, revision=%d, err=%v", resp.Allowed, calls, resp.Decision.SpaceAuthorizationRevision, err)
				}
				assertQueryDecisionEvidence(t, ctx, m, f, resp, 2, 1, domaininference.PolicyDecisionAllowed)
				return
			}
			if !errors.Is(err, inferenceruntime.ErrDenied) || resp.Allowed || calls != 0 {
				t.Fatalf("expected denial without provider access: allowed=%t, calls=%d, err=%v", resp.Allowed, calls, err)
			}
			if kind == "changed grant" && (resp.Decision.Reason != inferenceRouteChangedReason || resp.Decision.CredentialGrantID != changedGrant) {
				t.Fatal("missing denied evidence for changed route")
			}
			assertQueryDecisionEvidence(t, ctx, m, f, resp, 2, 1, domaininference.PolicyDecisionDenied)
		})
	}
}

func TestQueryDecisionReusePreservesQuiesceAndPersistenceFailure(t *testing.T) {
	ctx := context.Background()
	t.Run("quiesce at final recheck", func(t *testing.T) {
		m, f, req, fake, source := queryDecisionFixture(t, ctx)
		m.SetSecretResolver(decisionSecretResolver(func(ctx context.Context) error {
			lease, err := m.gate.Quiesce(ctx, quiesce.Request{Mode: quiesce.ModeBackup})
			if err == nil {
				t.Cleanup(func() { _ = lease.Release(context.Background()) })
			}
			return err
		}))
		_, err := m.Invoke(ctx, req)
		calls, _ := fake.Calls()
		decisions, listErr := f.spaceMgr.ListPolicyDecisions(ctx)
		reason, _ := quiesce.ErrorInfoReason(err)
		if reason != quiesce.ReasonClusterQuiesced || calls != 0 || source.evaluations != 4 || listErr != nil || len(decisions) != 1 {
			t.Fatalf("quiesced recheck did not stop provider: calls=%d evaluations=%d decisions=%d err=%v listErr=%v", calls, source.evaluations, len(decisions), err, listErr)
		}
	})
	t.Run("first durable write fails", func(t *testing.T) {
		m, _, req, fake, source := queryDecisionFixture(t, ctx)
		// progress.json cannot be atomically installed over a directory.
		m.walProgress = wal.NewFileProgressStore(t.TempDir())
		secret := &countingSecretResolver{}
		m.SetSecretResolver(secret)
		_, err := m.Invoke(ctx, req)
		calls, _ := fake.Calls()
		if err == nil || calls != 0 || secret.calls != 0 || source.evaluations != 1 {
			t.Fatalf("failed persistence did not stop provider: calls=%d secret=%d evaluations=%d err=%v", calls, secret.calls, source.evaluations, err)
		}
	})
}

func TestProcedureHookDisablesQueryDecisionReuse(t *testing.T) {
	ctx := context.Background()
	m, f, req, _, _ := queryDecisionFixture(t, ctx)
	var hookDecision domaininference.PolicyDecisionID
	req.AfterAuthorization = func(_ context.Context, result inferenceruntime.ResolveResult) error {
		hookDecision = result.Decision.ID
		return nil
	}
	resp, err := m.Invoke(ctx, req)
	if err != nil || !resp.Allowed || hookDecision == uuid.Nil || hookDecision == resp.Decision.ID {
		t.Fatalf("hook path lost distinct evidence: allowed=%t err=%v", resp.Allowed, err)
	}
	assertQueryDecisionEvidence(t, ctx, m, f, resp, 4, 1, domaininference.PolicyDecisionAllowed)
}

func assertQueryDecisionEvidence(t *testing.T, ctx context.Context, m *Module, f resolverFixture, resp inferenceruntime.InvokeResponse, decisions, usages int, action domaininference.PolicyDecisionAction) {
	t.Helper()
	stored, err := f.spaceMgr.ListPolicyDecisions(ctx)
	if err != nil || len(stored) != decisions {
		t.Fatalf("decision records = %d, want %d: %v", len(stored), decisions, err)
	}
	if latest := stored[len(stored)-1]; latest.Action != action || latest.ID != resp.Decision.ID || latest.Reason != resp.Decision.Reason {
		t.Fatal("invocation decision does not match persisted evidence")
	}
	events, err := m.UsageLedger().ListUsageEvents(ctx)
	if err != nil || len(events) != usages {
		t.Fatalf("usage events = %d, want %d: %v", len(events), usages, err)
	}
	wantStatus := domaininference.UsageStatusSucceeded
	if action == domaininference.PolicyDecisionDenied {
		wantStatus = domaininference.UsageStatusDenied
	}
	if latest := events[len(events)-1]; latest.PolicyDecisionID != resp.Decision.ID || latest.Status != wantStatus {
		t.Fatal("usage does not link to the durable invocation decision")
	}
}

func queryDecisionFixture(t *testing.T, ctx context.Context) (*Module, resolverFixture, inferenceruntime.InvokeRequest, *connectors.FakeConnector, *queryDecisionRevisionSource) {
	t.Helper()
	m, f := newResolverFixture(t, ctx)
	f.endpoint.Operations = []domaininference.Operation{domaininference.OperationEmbeddings}
	if _, err := m.GlobalManager().UpsertEndpoint(ctx, f.endpoint); err != nil {
		t.Fatal(err)
	}
	profile, model, capability := setupEmbeddingInvokePath(t, ctx, m, f, domaininference.Model{Key: "query-model", Kind: domaininference.ModelKindEmbedding, ProviderModelName: "query-model", EmbeddingDims: 2, VectorSpace: "query-test/2", Enabled: true})
	fake := &connectors.FakeConnector{Vector: []float64{1, 0}}
	m.SetConnector(domaininference.ConnectorOpenAICompatible, fake)
	m.SetSecretResolver(&countingSecretResolver{value: "test-only"})
	source := &queryDecisionRevisionSource{space: 2}
	m.WithAuthorizationRevisionSource(source)
	dir := t.TempDir()
	manager, err := wal.Open(ctx, wal.Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = manager.Close() })
	m.wal, m.walProgress = manager, wal.NewFileProgressStore(filepath.Join(dir, "progress.json"))
	req := inferenceruntime.InvokeRequest{Resolve: inferenceruntime.ResolveRequest{SpaceID: f.spaceID, DomainID: "domain-a", Operation: domaininference.OperationEmbeddings, UsageMode: domaininference.UsageModeSemantic, ProfileID: profile.ID, ActorPrincipalID: "actor-a", ModelID: model.ID, CapabilityID: capability.ID, Metadata: map[string]any{"semantic_reason": "semantic_query"}}, Input: "query", ReuseUnchangedPolicyDecision: true}
	return m, f, req, fake, source
}

type queryDecisionRevisionSource struct {
	evaluations int
	space       uint64
}

func (s *queryDecisionRevisionSource) GlobalAuthorizationRevision(context.Context) (uint64, error) {
	s.evaluations++
	return 1, nil
}

func (s *queryDecisionRevisionSource) SpaceAuthorizationRevision(context.Context, string) (uint64, error) {
	return s.space, nil
}

type decisionSecretResolver func(context.Context) error

func (s decisionSecretResolver) ResolveSecret(ctx context.Context, _ domaininference.Secret) (string, error) {
	return "test-only", s(ctx)
}
