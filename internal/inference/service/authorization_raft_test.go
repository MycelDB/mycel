package service

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	model "github.com/myceldb/mycel/internal/inference/model"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
	semanticservice "github.com/myceldb/mycel/internal/semantic/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAuthorizationRaftAssertionUsesAuthoritativeSourceNotDerivedProjection(t *testing.T) {
	ctx := context.Background()
	module, fixture := newResolverFixture(t, ctx)
	module.WithAuthorizationRevisionSource(fixedAuthorizationRevisionSource{global: 41, space: 42})
	payload, err := json.Marshal(globalAuthorizationAssertion{ExpectedRevision: 41})
	if err != nil {
		t.Fatal(err)
	}
	cmd := consensus.NewCommand(consensus.CommandScopeSystem, recordTypeInferenceGlobalAuthorizationAssert, payload, "authoritative-assert")
	fixture.credential.Status = "revoked"
	if _, err := module.GlobalManager().UpsertCredential(ctx, fixture.credential); err != nil {
		t.Fatal(err)
	}
	if err := (AuthorizationRaftStateMachine{Module: module}).ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 1, RaftTerm: 1}, cmd); err != nil {
		t.Fatalf("derived projection drift changed authoritative assertion: %v", err)
	}
}

func TestInferenceBudgetRaftApplyAndSnapshotRestore(t *testing.T) {
	ctx := context.Background()
	source, fixture := newResolverFixture(t, ctx)
	now := time.Now().UTC()
	scope := newTestBudgetScope(fixture, "raft-budget-scope", now)
	scope.ScopeSequence = 17
	payload, err := json.Marshal(inferenceMutationRecord{Kind: "budget_scope.upsert", Payload: rawInference(scope)})
	if err != nil {
		t.Fatal(err)
	}
	cmd := consensus.NewCommand(consensus.CommandScopeSystem, recordTypeInferenceBudget, payload, "budget-upsert")
	sm := AuthorizationRaftStateMachine{Module: source}
	if !sm.SupportsRaftCommandRecord(consensus.CommandScopeSystem, recordTypeInferenceBudget) {
		t.Fatal("budget raft record is not advertised")
	}
	if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 1, RaftTerm: 1}, cmd); err != nil {
		t.Fatalf("apply budget raft command: %v", err)
	}
	persisted, err := source.GetBudgetScope(ctx, scope.ID)
	if err != nil || persisted.ScopeSequence != 17 {
		t.Fatalf("replicated budget scope=%+v error=%v", persisted, err)
	}
	endpoint, endpointVersion, err := source.CreateInferenceCatalogResource(ctx, endpointCatalogInput(model.ResourceScope{}, "snapshot"))
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := sm.Snapshot()
	if err != nil {
		t.Fatalf("snapshot inference budgets: %v", err)
	}
	restored, _ := newResolverFixture(t, ctx)
	restoredSM := AuthorizationRaftStateMachine{Module: restored}
	if err := restoredSM.RestoreSnapshot(snapshot); err != nil {
		t.Fatalf("restore inference budget snapshot: %v", err)
	}
	restoredScope, err := restored.GetBudgetScope(ctx, scope.ID)
	if err != nil || restoredScope.ScopeSequence != 17 {
		t.Fatalf("restored budget scope=%+v error=%v", restoredScope, err)
	}
	highWater, err := restored.UsageLedger().BudgetScopeHighWater(ctx)
	if err != nil || highWater != 17 {
		t.Fatalf("restored budget high-water=%d error=%v", highWater, err)
	}
	restoredEndpoint, err := restored.GetInferenceCatalogResource(ctx, model.ResourceScope{}, model.CatalogResourceEndpoint, endpoint.ID)
	if err != nil || restoredEndpoint.ActiveVersionID != endpointVersion.ID {
		t.Fatalf("restored endpoint=%+v error=%v", restoredEndpoint, err)
	}
}

func TestInferenceBudgetRaftLinearizesScopeCreationHighWaterAndBinding(t *testing.T) {
	ctx := context.Background()
	module, fixture := newResolverFixture(t, ctx)
	now := time.Now().UTC()
	first := newTestBudgetScope(fixture, "raft-create-first", now)
	first.SpaceID, first.SemanticRuleID, first.EmbeddingBindingKey = "space-a", "rule-a", "search"
	second := first
	second.ID = "raft-create-second"
	command := func(id string, scope model.BudgetScope) consensus.RaftCommand {
		payload, err := json.Marshal(inferenceMutationRecord{Kind: "budget_scope.upsert", Payload: rawInference(scope), BudgetScopeDigest: budgetScopeDigest(scope), AllocateBudgetScopeSequence: true, EnforceActiveSemanticBinding: true})
		if err != nil {
			t.Fatal(err)
		}
		return consensus.NewCommand(consensus.CommandScopeSystem, recordTypeInferenceBudget, payload, id)
	}
	sm := AuthorizationRaftStateMachine{Module: module}
	if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 1, RaftTerm: 1}, command("create-first", first)); err != nil {
		t.Fatalf("apply first creation: %v", err)
	}
	if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 2, RaftTerm: 1}, command("create-second", second)); status.Code(err) != codes.FailedPrecondition || consensus.IsFatalApplyError(err) {
		t.Fatalf("concurrent creation error=%v code=%v fatal=%t", err, status.Code(err), consensus.IsFatalApplyError(err))
	}
	persisted, err := module.GetBudgetScope(ctx, first.ID)
	if err != nil || persisted.ScopeSequence != 1 {
		t.Fatalf("created scope=%+v error=%v", persisted, err)
	}
	if _, err := module.GetBudgetScope(ctx, second.ID); err == nil {
		t.Fatal("conflicting active scope was persisted")
	}
	third := second
	third.ID = "raft-create-third"
	third.EmbeddingBindingKey = "rerank"
	if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 3, RaftTerm: 1}, command("create-third", third)); err != nil {
		t.Fatalf("apply unrelated concurrent creation: %v", err)
	}
	persistedThird, err := module.GetBudgetScope(ctx, third.ID)
	if err != nil || persistedThird.ScopeSequence != 2 {
		t.Fatalf("unrelated scope=%+v error=%v", persistedThird, err)
	}
}

func TestInferenceBudgetRaftMigratesLegacyZeroSequenceDuringReplay(t *testing.T) {
	ctx := context.Background()
	module, fixture := newResolverFixture(t, ctx)
	created := newTestBudgetScope(fixture, "legacy-zero-sequence", time.Now().UTC())
	reserved := created
	reserved.UpdatedAt = created.UpdatedAt.Add(time.Second)
	reserved.Usage.Attempts = 1
	reserved.AttemptEvents = []model.BudgetAttemptEvent{{Sequence: 1, AttemptVersion: 1, Attempt: model.BudgetAttempt{ID: "attempt-1", State: model.BudgetAttemptReserved}, RecordedAt: reserved.UpdatedAt}}
	completed := reserved
	completed.UpdatedAt = reserved.UpdatedAt.Add(time.Second)
	completed.AttemptEvents = append(append([]model.BudgetAttemptEvent(nil), reserved.AttemptEvents...), model.BudgetAttemptEvent{Sequence: 2, AttemptVersion: 2, Attempt: model.BudgetAttempt{ID: "attempt-1", State: model.BudgetAttemptSucceeded}, RecordedAt: completed.UpdatedAt})
	command := func(scope model.BudgetScope, index uint64) consensus.RaftCommand {
		payload, err := json.Marshal(inferenceMutationRecord{Kind: "budget_scope.upsert", Payload: rawInference(scope)})
		if err != nil {
			t.Fatal(err)
		}
		return consensus.NewCommand(consensus.CommandScopeSystem, recordTypeInferenceBudget, payload, fmt.Sprintf("legacy-zero-sequence-%d", index))
	}
	sm := AuthorizationRaftStateMachine{Module: module}
	for index, scope := range []model.BudgetScope{created, reserved, completed} {
		if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: uint64(index + 1), RaftTerm: 1}, command(scope, uint64(index+1))); err != nil {
			t.Fatalf("apply legacy mutation %d: %v", index, err)
		}
	}
	// Replayed historical records must be idempotent and must not regress the terminal state.
	for index, scope := range []model.BudgetScope{created, reserved, completed} {
		if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: uint64(index + 1), RaftTerm: 1}, command(scope, uint64(index+1))); err != nil {
			t.Fatalf("replay legacy mutation %d: %v", index, err)
		}
	}
	persisted, err := module.GetBudgetScope(ctx, created.ID)
	if err != nil || persisted.ScopeSequence != 1 || len(persisted.AttemptEvents) != 2 || persisted.AttemptEvents[1].Attempt.State != model.BudgetAttemptSucceeded {
		t.Fatalf("legacy scope=%+v error=%v", persisted, err)
	}
	snapshot, err := sm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored, _ := newResolverFixture(t, ctx)
	if err := (AuthorizationRaftStateMachine{Module: restored}).RestoreSnapshot(snapshot); err != nil {
		t.Fatalf("restore migrated legacy scope: %v", err)
	}
}

func TestInferenceBudgetRaftPersistenceFailureIsFatal(t *testing.T) {
	ctx := context.Background()
	module, fixture := newResolverFixture(t, ctx)
	scope := newTestBudgetScope(fixture, "raft-persistence-failure", time.Now().UTC())
	module.mu.Lock()
	module.usageBase = failingBudgetLedger{UsageLedger: module.usageBase}
	module.mu.Unlock()
	payload, err := json.Marshal(inferenceMutationRecord{Kind: "budget_scope.upsert", Payload: rawInference(scope)})
	if err != nil {
		t.Fatal(err)
	}
	cmd := consensus.NewCommand(consensus.CommandScopeSystem, recordTypeInferenceBudget, payload, "fatal-budget-write")
	err = (AuthorizationRaftStateMachine{Module: module}).ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 1, RaftTerm: 1}, cmd)
	if !consensus.IsFatalApplyError(err) {
		t.Fatalf("persistence apply error=%v, want fatal", err)
	}
}

func TestInferenceBudgetRaftRejectsStaleConcurrentScopeMutation(t *testing.T) {
	ctx := context.Background()
	module, fixture := newResolverFixture(t, ctx)
	now := time.Now().UTC()
	initial := newTestBudgetScope(fixture, "raft-budget-cas", now)
	initial.ScopeSequence = 1
	if _, err := module.UsageLedger().UpsertBudgetScope(ctx, initial); err != nil {
		t.Fatalf("seed budget scope: %v", err)
	}
	first := initial
	first.Usage.Requests = 1
	first.UpdatedAt = now.Add(time.Second)
	second := initial
	second.Usage.Requests = 2
	second.UpdatedAt = now.Add(2 * time.Second)
	previousDigest := budgetScopeDigest(initial)
	command := func(id string, next model.BudgetScope) consensus.RaftCommand {
		payload, err := json.Marshal(inferenceMutationRecord{Kind: "budget_scope.upsert", Payload: rawInference(next), BudgetScopeCAS: true, PreviousBudgetScopeDigest: previousDigest, BudgetScopeDigest: budgetScopeDigest(next)})
		if err != nil {
			t.Fatal(err)
		}
		return consensus.NewCommand(consensus.CommandScopeSystem, recordTypeInferenceBudget, payload, id)
	}
	sm := AuthorizationRaftStateMachine{Module: module}
	if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 1, RaftTerm: 1}, command("first", first)); err != nil {
		t.Fatalf("apply first mutation: %v", err)
	}
	if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 2, RaftTerm: 1}, command("second", second)); status.Code(err) != codes.FailedPrecondition || consensus.IsFatalApplyError(err) {
		t.Fatalf("stale mutation error=%v code=%v fatal=%t", err, status.Code(err), consensus.IsFatalApplyError(err))
	}
	persisted, err := module.GetBudgetScope(ctx, initial.ID)
	if err != nil || !persisted.UpdatedAt.Equal(first.UpdatedAt) {
		t.Fatalf("stale mutation overwrote scope=%+v error=%v", persisted, err)
	}
}

func TestAuthorizationRaftAssertionRoutesFromFollowerToLeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	peers := []consensus.NodeID{1, 2, 3}
	routers := map[consensus.NodeID]*consensus.LocalMessageRouter{}
	for _, id := range peers {
		routers[id] = consensus.NewLocalMessageRouter()
	}
	transport := consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(id consensus.NodeID) (consensus.MessageSender, bool) {
		router, ok := routers[id]
		return router, ok
	})}
	modules := map[consensus.NodeID]*Module{}
	groups := map[consensus.NodeID]*consensus.MultiGroup{}
	for _, id := range peers {
		module := NewModule()
		if result := module.Init(ctx, runtimetest.New(t.TempDir(), slog.New(slog.NewTextHandler(io.Discard, nil)))); !result.OK {
			t.Fatalf("init inference module %d: %#v", id, result)
		}
		semanticModule := semanticservice.NewModule()
		if result := semanticModule.Init(ctx, runtimetest.New(t.TempDir(), slog.New(slog.NewTextHandler(io.Discard, nil)))); !result.OK {
			t.Fatalf("init semantic module %d: %#v", id, result)
		}
		module.WithAuthorizationRevisionSource(semanticModule)
		mg, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{
			NodeID: id, PeerNodeIDs: peers, PartitionCount: 1, Transport: transport,
			StateMachines: consensus.StateMachineFactoryFunc{
				System:    func() consensus.StateMachine { return AuthorizationRaftStateMachine{Module: module} },
				Partition: func(uint32) consensus.StateMachine { return &consensus.MemoryStateMachine{} },
			},
			ElectionTick: 5, HeartbeatTick: 1,
		})
		if err != nil {
			t.Fatalf("start inference raft groups for node %d: %v", id, err)
		}
		module.EnableExperimentalAuthorizationRaft(mg)
		modules[id], groups[id] = module, mg
		for _, group := range mg.Groups() {
			for _, router := range routers {
				router.Register(group)
			}
		}
	}
	stopTicks := make(chan struct{})
	ticksStopped := make(chan struct{})
	go func() {
		defer close(ticksStopped)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopTicks:
				return
			case <-ticker.C:
				for _, mg := range groups {
					mg.Tick()
				}
			}
		}
	}()
	t.Cleanup(func() {
		close(stopTicks)
		<-ticksStopped
		for _, mg := range groups {
			mg.Stop()
		}
	})
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		for _, mg := range groups {
			group, ok := mg.Group(consensus.SystemGroupID)
			if !ok || group.Leader() == 0 {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("system raft group leader was not elected: %v", err)
	}
	leaderGroup, ok := groups[1].Group(consensus.SystemGroupID)
	if !ok || leaderGroup == nil {
		t.Fatal("node 1 is missing the system raft group")
	}
	leader := leaderGroup.Leader()
	var follower consensus.NodeID
	for _, id := range peers {
		if id != leader {
			follower = id
			break
		}
	}
	if follower == 0 {
		t.Fatalf("system raft leader %d has no follower", leader)
	}
	if err := modules[follower].AssertGlobalAuthorizationRevision(ctx, 1); err != nil {
		t.Fatalf("follower node %d could not assert revision through system leader %d: %v", follower, leader, err)
	}
	for _, id := range peers {
		group, ok := groups[id].Group(consensus.SystemGroupID)
		if !ok || group == nil {
			t.Fatalf("system group is missing on node %d", id)
		}
		if group.Leader() != leader || group.ApplyFailure() != nil {
			t.Fatalf("system group on node %d leader=%d failure=%v; expected leader %d and healthy group", id, group.Leader(), group.ApplyFailure(), leader)
		}
	}
}

func TestGlobalAuthorizationFenceUnavailableHasSafeReason(t *testing.T) {
	ctx := context.Background()
	module := NewModule()
	if result := module.Init(ctx, runtimetest.New(t.TempDir(), slog.New(slog.NewTextHandler(io.Discard, nil)))); !result.OK {
		t.Fatalf("init inference module: %#v", result)
	}
	groups, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{
		NodeID: 1, PeerNodeIDs: []consensus.NodeID{1, 2, 3}, PartitionCount: 1,
		Transport: consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(consensus.NodeID) (consensus.MessageSender, bool) { return nil, false })},
		StateMachines: consensus.StateMachineFactoryFunc{
			System:    func() consensus.StateMachine { return AuthorizationRaftStateMachine{Module: module} },
			Partition: func(uint32) consensus.StateMachine { return &consensus.MemoryStateMachine{} },
		},
		ElectionTick: 50, HeartbeatTick: 1,
	})
	if err != nil {
		t.Fatalf("start inference raft groups: %v", err)
	}
	defer groups.Stop()
	module.EnableExperimentalAuthorizationRaft(groups)
	if err := module.AssertGlobalAuthorizationRevision(ctx, 1); status.Code(err) != codes.Unavailable {
		t.Fatalf("no-leader assertion error=%v code=%v, want UNAVAILABLE", err, status.Code(err))
	} else {
		fenceFailure, ok := err.(interface{ AuthorizationFenceFailureReason() string })
		if !ok || fenceFailure.AuthorizationFenceFailureReason() != "system_group_no_leader" {
			t.Fatalf("no-leader failure reason=%v, want system_group_no_leader", err)
		}
	}
}

func TestAuthorizationRaftAssertionOrdersCredentialRevocation(t *testing.T) {
	ctx := context.Background()
	module, _ := newResolverFixture(t, ctx)
	source := &fixedAuthorizationRevisionSource{global: 51, space: 52}
	module.WithAuthorizationRevisionSource(source)
	payload, err := json.Marshal(globalAuthorizationAssertion{ExpectedRevision: 51})
	if err != nil {
		t.Fatal(err)
	}
	cmd := consensus.NewCommand(consensus.CommandScopeSystem, recordTypeInferenceGlobalAuthorizationAssert, payload, "assert-before")
	sm := AuthorizationRaftStateMachine{Module: module}
	if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 1, RaftTerm: 1}, cmd); err != nil {
		t.Fatalf("current assertion: %v", err)
	}
	source.global = 53
	if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 2, RaftTerm: 1}, cmd); err == nil {
		t.Fatal("stale global authorization assertion succeeded after credential revocation")
	}
}
