package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	consensustest "github.com/myceldb/mycel/internal/clustering/consensus/testutil"
	"github.com/myceldb/mycel/internal/inference/connectors"
	inference "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	"github.com/myceldb/mycel/internal/runtime/faultinject"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func managedInvokeRequest(fixture managedAttemptFixture, requestID string) inferenceruntime.InvokeRequest {
	profileID, _ := uuid.Parse(fixture.profile.ProfileID)
	return inferenceruntime.InvokeRequest{
		Resolve: inferenceruntime.ResolveRequest{
			SpaceID:          fixture.scope.SpaceID,
			Operation:        inference.OperationChat,
			UsageMode:        inference.UsageModeInteractive,
			ProfileRef:       fixture.profile.ID,
			ProfileID:        profileID,
			ActorPrincipalID: fixture.actorID,
			Parameters:       inference.Parameters{MaxOutputTokens: 10},
		},
		Input:      "managed input that must not be persisted",
		RequestID:  requestID,
		BatchItems: 1,
	}
}

type managedQueryInvokeForwarderFunc func(context.Context, inferenceruntime.InvokeRequest) (inferenceruntime.InvokeResponse, error)

func (f managedQueryInvokeForwarderFunc) ForwardManagedQueryInvoke(ctx context.Context, req inferenceruntime.InvokeRequest) (inferenceruntime.InvokeResponse, error) {
	return f(ctx, req)
}

func (managedQueryInvokeForwarderFunc) ForwardManagedQueryProfile(context.Context, inference.ResourceScope, string) (inference.InferenceProfileVersion, error) {
	return inference.InferenceProfileVersion{}, errors.New("unexpected managed profile forward")
}

func (managedQueryInvokeForwarderFunc) ForwardManagedQueryResolve(context.Context, inferenceruntime.ResolveRequest) (inferenceruntime.ResolveResult, error) {
	return inferenceruntime.ResolveResult{}, errors.New("unexpected managed resolve forward")
}

func (managedQueryInvokeForwarderFunc) ForwardManagedQueryEmbeddingCompletion(context.Context, inferenceruntime.ManagedEmbeddingCompletionRequest) (inference.InferenceAttempt, inference.UsageEvent, error) {
	return inference.InferenceAttempt{}, inference.UsageEvent{}, errors.New("unexpected managed embedding completion forward")
}

func (managedQueryInvokeForwarderFunc) ForwardManagedQueryAttempt(context.Context, inference.ResourceScope, string) (inference.InferenceAttempt, error) {
	return inference.InferenceAttempt{}, errors.New("unexpected managed attempt forward")
}

type managedQueryCompletionForwarder struct {
	managedQueryInvokeForwarderFunc
	complete func(context.Context, inferenceruntime.ManagedEmbeddingCompletionRequest) (inference.InferenceAttempt, inference.UsageEvent, error)
}

func (f managedQueryCompletionForwarder) ForwardManagedQueryEmbeddingCompletion(ctx context.Context, request inferenceruntime.ManagedEmbeddingCompletionRequest) (inference.InferenceAttempt, inference.UsageEvent, error) {
	return f.complete(ctx, request)
}

func unreadyManagedQueryCaller(t *testing.T, leader *Module, forwarded *bool) *Module {
	t.Helper()
	groups, err := consensus.StartMultiGroup(context.Background(), consensus.MultiGroupOptions{
		NodeID: 2, PeerNodeIDs: []consensus.NodeID{1, 2}, PartitionCount: 1,
		Transport: consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(consensus.NodeID) (consensus.MessageSender, bool) { return nil, false })},
		StateMachines: consensus.StateMachineFactoryFunc{
			System:    func() consensus.StateMachine { return consensus.NewSystemStateMachine() },
			Partition: func(uint32) consensus.StateMachine { return &consensus.MemoryStateMachine{} },
		},
		ElectionTick: 5, HeartbeatTick: 1,
	})
	if err != nil {
		t.Fatalf("start follower inference control-plane Raft: %v", err)
	}
	t.Cleanup(groups.Stop)
	if system, ok := groups.Group(consensus.SystemGroupID); !ok || system.Leader() != 0 {
		t.Fatalf("test System group unexpectedly has a leader: group=%v ok=%t", system, ok)
	}
	caller := NewModule()
	caller.EnableExperimentalAuthorizationRaft(groups)
	caller.WithManagedQueryForwarder(managedQueryCompletionForwarder{
		managedQueryInvokeForwarderFunc: func(forwardCtx context.Context, forwardedRequest inferenceruntime.InvokeRequest) (inferenceruntime.InvokeResponse, error) {
			*forwarded = true
			if !forwardedRequest.DeferManagedEmbeddingCompletion {
				t.Errorf("forwarded embedding completion was not deferred")
			}
			// The internal JSON forwarding payload carries request data but cannot
			// carry process-local callbacks. Mirror that boundary at this fake hop.
			forwardedRequest.AfterAuthorization = nil
			forwardedRequest.BeforeProviderAttempt = nil
			forwardedRequest.BeforeManagedEmbeddingCompletion = nil
			return leader.Invoke(inferenceruntime.WithManagedQueryContext(forwardCtx), forwardedRequest)
		},
		complete: leader.CompleteManagedEmbeddingAttempt,
	})
	return caller
}

func TestInvokeUsesManagedAttemptAuthorityForExactProfileVersion(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedAttemptFixture(t, defaultManagedAttemptLimits())
	connector := &connectors.FakeConnector{Text: "managed response"}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, connector)
	requestID := uuid.NewString()

	resolved, err := fixture.module.Resolve(ctx, managedInvokeRequest(fixture, requestID).Resolve)
	if err != nil || !resolved.Allowed || resolved.Decision.ProfileID.String() != fixture.profile.ProfileID || resolved.Endpoint.ID.String() == "" || resolved.Decision.ID == uuid.Nil || resolved.Decision.AuthorizationRevision == 0 || resolved.Decision.GlobalAuthorizationRevision == 0 || resolved.Decision.SpaceAuthorizationRevision == 0 {
		t.Fatalf("managed resolve = %+v, %v", resolved, err)
	}
	response, err := fixture.module.Invoke(ctx, managedInvokeRequest(fixture, requestID))
	if err != nil || !response.Allowed || response.Status != inference.UsageStatusSucceeded || response.Text != "managed response" || response.Decision.ProfileID.String() != fixture.profile.ProfileID {
		t.Fatalf("managed invoke = %+v, %v", response, err)
	}
	_, calls := connector.Calls()
	if calls != 1 {
		t.Fatalf("provider calls = %d, want 1", calls)
	}
	attempts, err := fixture.module.ListInferenceAttempts(ctx, fixture.scope)
	if err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 1 || attempts[0].State != inference.InferenceAttemptSucceeded || !attempts[0].ProviderStartFenced || attempts[0].RequestID != requestID || attempts[0].ReservedOutputTokens != 10 {
		t.Fatalf("authoritative attempts = %+v", attempts)
	}
	if _, err := fixture.module.Invoke(ctx, managedInvokeRequest(fixture, requestID)); !errors.Is(err, ErrInferenceAttemptAlreadyStarted) {
		t.Fatalf("duplicate managed invoke error = %v, want already started", err)
	}
	_, calls = connector.Calls()
	if calls != 1 {
		t.Fatalf("provider calls after duplicate = %d, want 1", calls)
	}
}

func TestInvokeUsesActiveManagedProfileForRootProfileID(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedAttemptFixture(t, defaultManagedAttemptLimits())
	if _, _, err := fixture.module.ActivateInferenceProfileVersion(ctx, fixture.scope, fixture.profile.ID, fixture.profile.ETag, uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	connector := &connectors.FakeConnector{Text: "managed response"}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, connector)
	request := managedInvokeRequest(fixture, uuid.NewString())
	request.Resolve.ProfileRef = ""

	resolved, err := fixture.module.Resolve(ctx, request.Resolve)
	if err != nil || !resolved.Allowed || resolved.Decision.ProfileID.String() != fixture.profile.ProfileID {
		t.Fatalf("managed root-profile resolve = %+v, %v", resolved, err)
	}
	response, err := fixture.module.Invoke(ctx, request)
	if err != nil || !response.Allowed || response.Status != inference.UsageStatusSucceeded || response.Text != "managed response" {
		t.Fatalf("managed root-profile invoke = %+v, %v", response, err)
	}
	_, calls := connector.Calls()
	if calls != 1 {
		t.Fatalf("provider calls = %d, want 1", calls)
	}
	attempts, err := fixture.module.ListInferenceAttempts(ctx, fixture.scope)
	if err != nil || len(attempts) != 1 || attempts[0].State != inference.InferenceAttemptSucceeded || !attempts[0].ProviderStartFenced {
		t.Fatalf("root-profile authoritative attempts = %+v, %v", attempts, err)
	}
}

func TestManagedAutomationInvokeUsesActiveRootProfileWithDelegatedAuthorization(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedAttemptFixtureWithUsageModes(t, defaultManagedAttemptLimits(), []inference.WorkloadMode{inference.WorkloadAutomation})
	if _, _, err := fixture.module.ActivateInferenceProfileVersion(ctx, fixture.scope, fixture.profile.ID, fixture.profile.ETag, uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	writerID := uuid.NewString()
	procedureID := uuid.NewString()
	grant, err := fixture.module.CreateInferenceCredentialGrant(ctx, CreateInferenceCredentialGrantInput{
		ResourceScope: fixture.scope, CredentialID: fixture.credential.ID,
		WorkloadScope: inference.InferenceWorkloadScope{ResourceScope: fixture.scope, PrincipalID: builtInAutomationPrincipalID, ProcedureID: procedureID},
		Operations:    []string{string(inference.OperationChat)}, UsageModes: []inference.WorkloadMode{inference.WorkloadAutomation},
		ProfileVersionIDs: []string{fixture.profile.ID}, CapabilityVersionIDs: append([]string(nil), fixture.grant.CapabilityVersionIDs...),
		ActorPrincipalIDs: []string{builtInAutomationPrincipalID}, OnBehalfOfPrincipalIDs: []string{writerID}, IdempotencyKey: "managed-root-automation-grant",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.module.CreateInferenceAuthorizationPolicy(ctx, CreateInferenceAuthorizationPolicyInput{
		ResourceScope: fixture.scope,
		WorkloadScope: inference.InferenceWorkloadScope{ResourceScope: fixture.scope, PrincipalID: builtInAutomationPrincipalID, ProcedureID: procedureID},
		Operations:    []string{string(inference.OperationChat)}, UsageModes: []inference.WorkloadMode{inference.WorkloadAutomation},
		ProfileVersionIDs: []string{fixture.profile.ID}, CapabilityVersionIDs: append([]string(nil), fixture.grant.CapabilityVersionIDs...),
		Action: inference.InferencePolicyAllow, IdempotencyKey: "managed-root-automation-policy",
	}); err != nil {
		t.Fatal(err)
	}
	fixture.module.WithAuthorizationRevisionSource(fixedAuthorizationRevisionSource{global: 11, space: 22})
	enableManagedInferenceRaftForTest(t, fixture.module)
	connector := &connectors.FakeConnector{Text: "managed automation response"}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, connector)
	rootProfileID, err := uuid.Parse(fixture.profile.ProfileID)
	if err != nil {
		t.Fatal(err)
	}
	request := inferenceruntime.InvokeRequest{
		Resolve: inferenceruntime.ResolveRequest{
			SpaceID: fixture.scope.SpaceID, DomainID: fixture.scope.DomainID, ProcedureID: procedureID,
			InvocationID: uuid.NewString(), RunID: uuid.NewString(), Operation: inference.OperationChat,
			UsageMode: inference.UsageModeAutomation, ProfileID: rootProfileID,
			ActorPrincipalID: builtInAutomationPrincipalID, OnBehalfOfPrincipalID: writerID,
		},
		Input: "managed automation input", RequestID: uuid.NewString(), AutomationID: uuid.NewString(),
	}
	request.Resolve.RunID = request.RequestID
	afterAuthorizationCalled := false
	beforeProviderCalled := false
	request.AfterAuthorization = func(_ context.Context, resolved inferenceruntime.ResolveResult) error {
		afterAuthorizationCalled = true
		if !resolved.Allowed || resolved.Decision.CredentialGrantID.String() != grant.ID {
			return errors.New("unexpected managed authorization decision")
		}
		return nil
	}
	request.BeforeProviderAttempt = func(callbackCtx context.Context, resolved inferenceruntime.ResolveResult) error {
		beforeProviderCalled = true
		if !resolved.Allowed {
			return errors.New("managed authorization was not allowed before provider start")
		}
		return fixture.module.AssertGlobalAuthorizationRevision(callbackCtx, resolved.Decision.GlobalAuthorizationRevision)
	}
	response, err := fixture.module.Invoke(ctx, request)
	if err != nil || response.Status != inference.UsageStatusSucceeded || response.Text != "managed automation response" || !afterAuthorizationCalled || !beforeProviderCalled {
		t.Fatalf("managed automation root-profile invoke = %+v afterAuthorization=%v beforeProvider=%v err=%v", response, afterAuthorizationCalled, beforeProviderCalled, err)
	}
	_, calls := connector.Calls()
	if calls != 1 {
		t.Fatalf("managed automation provider calls = %d, want 1", calls)
	}
}

func TestManagedProfileLookupUsesLinearizableReplicaRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	peers := []consensus.NodeID{1, 2, 3}
	routers := map[consensus.NodeID]*consensus.LocalMessageRouter{
		1: consensus.NewLocalMessageRouter(),
		2: consensus.NewLocalMessageRouter(),
		3: consensus.NewLocalMessageRouter(),
	}
	transport := consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(nodeID consensus.NodeID) (consensus.MessageSender, bool) {
		router, ok := routers[nodeID]
		return router, ok
	})}
	modules := map[consensus.NodeID]*Module{}
	groups := map[consensus.NodeID]*consensus.MultiGroup{}
	for _, nodeID := range peers {
		module := newControlPlaneTestModule(t, t.TempDir())
		modules[nodeID] = module
		authorization := AuthorizationRaftStateMachine{Module: module}
		system := consensus.NewSystemStateMachine()
		systemMachine := consensus.StateMachineFunc(func(applyCtx context.Context, apply consensus.ApplyContext, command consensus.RaftCommand) error {
			if authorization.SupportsRaftCommandRecord(command.Scope, command.RecordType) {
				return authorization.ApplyCommand(applyCtx, apply, command)
			}
			return system.ApplyCommand(applyCtx, apply, command)
		})
		group, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{
			NodeID: nodeID, PeerNodeIDs: peers, PartitionCount: 1, Transport: transport,
			StateMachines: consensus.StateMachineFactoryFunc{
				System:    func() consensus.StateMachine { return systemMachine },
				Partition: func(uint32) consensus.StateMachine { return &consensus.MemoryStateMachine{} },
			},
			ElectionTick: 5, HeartbeatTick: 1,
		})
		if err != nil {
			t.Fatalf("start inference control-plane Raft on node %d: %v", nodeID, err)
		}
		groups[nodeID] = group
		module.EnableExperimentalAuthorizationRaft(group)
		for _, candidate := range groups {
			for _, raftGroup := range candidate.Groups() {
				for _, router := range routers {
					router.Register(raftGroup)
				}
			}
		}
	}
	stopTicks := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopTicks:
				return
			case <-ticker.C:
				for _, group := range groups {
					group.Tick()
				}
			}
		}
	}()
	t.Cleanup(func() {
		close(stopTicks)
		<-stopped
		for _, group := range groups {
			group.Stop()
		}
	})
	var leader consensus.NodeID
	stablePolls := 0
	for stablePolls < 3 {
		systemGroup, ok := groups[1].Group(consensus.SystemGroupID)
		candidate := consensus.NodeID(0)
		if ok && systemGroup != nil {
			candidate = systemGroup.Leader()
		}
		consistent := candidate != 0
		for _, group := range groups {
			replica, replicaOK := group.Group(consensus.SystemGroupID)
			if !replicaOK || replica == nil || replica.Leader() != candidate {
				consistent = false
				break
			}
		}
		if consistent {
			if candidate == leader {
				stablePolls++
			} else {
				leader, stablePolls = candidate, 1
			}
		} else {
			leader, stablePolls = 0, 0
		}
		if stablePolls < 3 {
			select {
			case <-ctx.Done():
				t.Fatalf("inference control-plane leader did not stabilize: %v", ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	followerID := consensus.NodeID(uint64(leader)%uint64(len(peers)) + 1)
	if followerID == leader {
		t.Fatalf("selected node %d as both leader and follower", leader)
	}
	follower := modules[followerID]
	attemptID := uuid.NewString()
	scope := inference.ResourceScope{SpaceID: uuid.NewString()}
	follower.controlMu.Lock()
	if follower.controlState.InferenceAttempts == nil {
		follower.controlState.InferenceAttempts = make(map[string]inference.InferenceAttempt)
	}
	follower.controlState.InferenceAttempts[attemptID] = inference.InferenceAttempt{ID: attemptID, ResourceScope: scope, State: inference.InferenceAttemptBudgetReserved}
	follower.controlMu.Unlock()
	attempt, err := follower.GetInferenceAttempt(ctx, scope, attemptID)
	if err != nil || attempt.ID != attemptID {
		t.Fatalf("strong inference-attempt read on follower node %d (leader %d): attempt=%+v err=%v", followerID, leader, attempt, err)
	}
	follower.controlMu.Lock()
	delete(follower.controlState.InferenceAttempts, attemptID)
	follower.controlMu.Unlock()
}

func enableManagedInferenceRaftForTest(t *testing.T, module *Module) {
	t.Helper()
	if module == nil {
		t.Fatal("inference module is required")
	}
	authorization := AuthorizationRaftStateMachine{Module: module}
	system := consensus.NewSystemStateMachine()
	systemMachine := consensus.StateMachineFunc(func(ctx context.Context, apply consensus.ApplyContext, command consensus.RaftCommand) error {
		if authorization.SupportsRaftCommandRecord(command.Scope, command.RecordType) {
			return authorization.ApplyCommand(ctx, apply, command)
		}
		return system.ApplyCommand(ctx, apply, command)
	})
	groups, err := consensus.StartMultiGroup(context.Background(), consensus.MultiGroupOptions{
		NodeID: 1, PeerNodeIDs: []consensus.NodeID{1}, PartitionCount: 1,
		Transport: consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(consensus.NodeID) (consensus.MessageSender, bool) { return nil, false })},
		StateMachines: consensus.StateMachineFactoryFunc{
			System:    func() consensus.StateMachine { return systemMachine },
			Partition: func(uint32) consensus.StateMachine { return &consensus.MemoryStateMachine{} },
		},
		ElectionTick: 5, HeartbeatTick: 1,
	})
	if err != nil {
		t.Fatalf("start inference authorization Raft: %v", err)
	}
	module.EnableExperimentalAuthorizationRaft(groups)
	t.Cleanup(func() { groups.Stop() })
	waitCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := consensustest.TickUntil(waitCtx, groups, 5*time.Millisecond, func() bool {
		group, ok := groups.Group(consensus.SystemGroupID)
		return ok && group.Leader() != 0
	}); err != nil {
		t.Fatalf("inference authorization system group did not elect a leader: %v", err)
	}
}

func TestInvokeFailsClosedForManagedProfileWithoutActiveVersion(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedAttemptFixture(t, defaultManagedAttemptLimits())
	connector := &connectors.FakeConnector{Text: "must not be called"}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, connector)
	request := managedInvokeRequest(fixture, uuid.NewString())
	request.Resolve.ProfileRef = ""

	_, err := fixture.module.Invoke(ctx, request)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("invoke error code = %s, want FailedPrecondition: %v", status.Code(err), err)
	}
	_, calls := connector.Calls()
	if calls != 0 {
		t.Fatalf("provider calls = %d, want 0", calls)
	}
}

func TestManagedInvokeTerminalPublicationFaultLeavesDurableStartedFence(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedAttemptFixture(t, defaultManagedAttemptLimits())
	connector := &connectors.FakeConnector{Text: "provider accepted"}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, connector)
	faults := &faultinject.Controller{}
	fixture.module.WithFaultInjection(faults)
	if err := faults.Arm(faultinject.ProviderTerminalPublication, 1, errors.New("terminal publication fault")); err != nil {
		t.Fatal(err)
	}
	request := managedInvokeRequest(fixture, uuid.NewString())
	response, err := fixture.module.Invoke(ctx, request)
	if err == nil || response.Status != inference.UsageStatusFailed {
		t.Fatalf("faulted managed invoke = %+v, %v", response, err)
	}
	attempts, listErr := fixture.module.ListInferenceAttempts(ctx, fixture.scope)
	if listErr != nil {
		t.Fatal(listErr)
	}
	if len(attempts) != 1 || attempts[0].State != inference.InferenceAttemptProviderStarted || !attempts[0].ProviderStartFenced {
		t.Fatalf("faulted managed attempt = %+v", attempts)
	}
	if _, retryErr := fixture.module.Invoke(ctx, request); !errors.Is(retryErr, ErrInferenceAttemptAlreadyStarted) {
		t.Fatalf("faulted managed retry error = %v, want already started", retryErr)
	}
	_, calls := connector.Calls()
	if calls != 1 {
		t.Fatalf("provider calls after faulted retry = %d, want 1", calls)
	}
}

func TestManagedEmbeddingCompletionFencePersistsBeforeSuccessfulAttempt(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedEmbeddingAttemptFixture(t, 2)
	connector := &connectors.FakeConnector{Vector: []float64{1, 0}}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, connector)
	persisted := false
	attemptID := uuid.NewString()
	request := inferenceruntime.InvokeRequest{
		Resolve: inferenceruntime.ResolveRequest{SpaceID: fixture.scope.SpaceID, Operation: inference.OperationEmbeddings, UsageMode: inference.UsageModeInteractive, ProfileRef: fixture.profile.ID, ActorPrincipalID: fixture.actorID},
		Input:   "fixed source", RequestID: uuid.NewString(), BatchItems: 1, ManagedAttemptID: attemptID,
		BeforeManagedEmbeddingCompletion: func(callbackCtx context.Context, vector []float64) error {
			if len(vector) != 2 || vector[0] != 1 || vector[1] != 0 {
				t.Fatalf("completion vector = %v", vector)
			}
			attempt, err := fixture.module.GetInferenceAttempt(callbackCtx, fixture.scope, attemptID)
			if err != nil || attempt.State != inference.InferenceAttemptProviderStarted {
				t.Fatalf("attempt before durable result staging = %+v, %v", attempt, err)
			}
			persisted = true
			return nil
		},
	}
	response, err := fixture.module.Invoke(ctx, request)
	if err != nil || !persisted || response.Status != inference.UsageStatusSucceeded || len(response.Embedding) != 2 {
		t.Fatalf("managed embedding invoke = %+v persisted=%v err=%v", response, persisted, err)
	}
	attempts, err := fixture.module.ListInferenceAttempts(ctx, fixture.scope)
	if err != nil || len(attempts) != 1 || attempts[0].State != inference.InferenceAttemptSucceeded {
		t.Fatalf("managed embedding attempts = %+v, %v", attempts, err)
	}
}

func TestManagedEmbeddingCompletionFenceFailureDoesNotReturnOrSucceedVector(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedEmbeddingAttemptFixture(t, 2)
	connector := &connectors.FakeConnector{Vector: []float64{1, 0}}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, connector)
	persistErr := errors.New("durable embedding staging failed")
	request := inferenceruntime.InvokeRequest{
		Resolve: inferenceruntime.ResolveRequest{SpaceID: fixture.scope.SpaceID, Operation: inference.OperationEmbeddings, UsageMode: inference.UsageModeInteractive, ProfileRef: fixture.profile.ID, ActorPrincipalID: fixture.actorID},
		Input:   "fixed source", RequestID: uuid.NewString(), BatchItems: 1,
		BeforeManagedEmbeddingCompletion: func(context.Context, []float64) error { return persistErr },
	}
	response, err := fixture.module.Invoke(ctx, request)
	if !errors.Is(err, persistErr) || len(response.Embedding) != 0 || response.Status != inference.UsageStatusFailed {
		t.Fatalf("failed managed embedding invoke = %+v, %v", response, err)
	}
	attempts, listErr := fixture.module.ListInferenceAttempts(ctx, fixture.scope)
	if listErr != nil || len(attempts) != 1 || attempts[0].State != inference.InferenceAttemptFailed || attempts[0].ErrorReason != "result_persistence_failed" || !attempts[0].OutcomeKnown {
		t.Fatalf("failed managed embedding attempts = %+v, %v", attempts, listErr)
	}
	calls, _ := connector.Calls()
	if calls != 1 {
		t.Fatalf("provider calls = %d, want 1", calls)
	}
}

func TestForwardedManagedEmbeddingCompletionFailureFailsAttemptWithoutReadySet(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedEmbeddingAttemptFixture(t, 2)
	connector := &connectors.FakeConnector{Vector: []float64{1, 0}}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, connector)

	forwarded := false
	caller := unreadyManagedQueryCaller(t, fixture.module, &forwarded)

	attemptID := uuid.NewString()
	callbackErr := status.Error(codes.Aborted, "embedding-set commit precondition changed")
	setState := "BUILDING"
	callbackSawProviderStartedAttempt := false
	request := inferenceruntime.InvokeRequest{
		Resolve: inferenceruntime.ResolveRequest{
			SpaceID: fixture.scope.SpaceID, Operation: inference.OperationEmbeddings,
			UsageMode: inference.UsageModeInteractive, ProfileRef: fixture.profile.ID,
			ActorPrincipalID: fixture.actorID,
		},
		Input: "fixed source", RequestID: uuid.NewString(), BatchItems: 1,
		ManagedProfileVersionID: fixture.profile.ID, ManagedAttemptID: attemptID,
		BeforeManagedEmbeddingCompletion: func(callbackCtx context.Context, vector []float64) error {
			if len(vector) != 2 {
				t.Errorf("completion vector length = %d, want 2", len(vector))
			}
			attempt, attemptErr := fixture.module.GetInferenceAttempt(callbackCtx, fixture.scope, attemptID)
			callbackSawProviderStartedAttempt = attemptErr == nil && attempt.State == inference.InferenceAttemptProviderStarted
			// Model the embedding-set batch commit: the injected Aborted result
			// prevents the BUILDING set from becoming READY.
			if callbackErr != nil {
				return callbackErr
			}
			setState = "READY"
			return nil
		},
	}

	response, invokeErr := caller.Invoke(ctx, request)
	if !forwarded || !callbackSawProviderStartedAttempt || status.Code(invokeErr) != codes.Aborted {
		t.Fatalf("forwarded invoke: forwarded=%t callbackSawProviderStarted=%t response=%+v err=%v", forwarded, callbackSawProviderStartedAttempt, response, invokeErr)
	}
	if response.Status != inference.UsageStatusFailed || len(response.Embedding) != 0 || setState != "BUILDING" {
		t.Fatalf("completed failure state: response=%+v setState=%s", response, setState)
	}
	attempt, err := fixture.module.GetInferenceAttempt(ctx, fixture.scope, attemptID)
	if err != nil || attempt.State != inference.InferenceAttemptFailed || attempt.ErrorReason != "result_persistence_failed" {
		t.Fatalf("forwarded durable attempt = %+v, %v; want FAILED after set callback abort", attempt, err)
	}
	calls, _ := connector.Calls()
	if calls != 1 {
		t.Fatalf("provider calls = %d, want 1", calls)
	}
}

func TestForwardedManagedEmbeddingCompletionSuccessCommitsAfterSetCallback(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedEmbeddingAttemptFixture(t, 2)
	connector := &connectors.FakeConnector{Vector: []float64{1, 0}}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, connector)
	forwarded := false
	caller := unreadyManagedQueryCaller(t, fixture.module, &forwarded)
	attemptID := uuid.NewString()
	setState := "BUILDING"
	callbackSawProviderStartedAttempt := false
	request := inferenceruntime.InvokeRequest{
		Resolve: inferenceruntime.ResolveRequest{
			SpaceID: fixture.scope.SpaceID, Operation: inference.OperationEmbeddings,
			UsageMode: inference.UsageModeInteractive, ProfileRef: fixture.profile.ID,
			ActorPrincipalID: fixture.actorID,
		},
		Input: "fixed source", RequestID: uuid.NewString(), BatchItems: 1,
		ManagedProfileVersionID: fixture.profile.ID, ManagedAttemptID: attemptID,
		BeforeManagedEmbeddingCompletion: func(callbackCtx context.Context, vector []float64) error {
			attempt, err := fixture.module.GetInferenceAttempt(callbackCtx, fixture.scope, attemptID)
			callbackSawProviderStartedAttempt = err == nil && attempt.State == inference.InferenceAttemptProviderStarted
			if len(vector) != 2 {
				return errors.New("completion vector dimensions mismatch")
			}
			setState = "READY"
			return nil
		},
	}

	response, err := caller.Invoke(ctx, request)
	if err != nil || !forwarded || !callbackSawProviderStartedAttempt || response.Status != inference.UsageStatusSucceeded || len(response.Embedding) != 2 || response.ManagedEmbeddingCompletion != nil || setState != "READY" {
		t.Fatalf("forwarded successful completion: forwarded=%t callbackSawProviderStarted=%t response=%+v setState=%s err=%v", forwarded, callbackSawProviderStartedAttempt, response, setState, err)
	}
	attempt, err := fixture.module.GetInferenceAttempt(ctx, fixture.scope, attemptID)
	if err != nil || attempt.State != inference.InferenceAttemptSucceeded {
		t.Fatalf("forwarded durable attempt = %+v, %v; want SUCCEEDED after set callback", attempt, err)
	}
	usage, err := fixture.module.UsageLedger().ListUsageEvents(ctx)
	if err != nil || len(usage) != 1 || usage[0].Status != inference.UsageStatusSucceeded || usage[0].RequestID != request.RequestID {
		t.Fatalf("forwarded usage events = %+v, %v", usage, err)
	}
}

func TestManagedWorkloadModeHonorsSideEffectFreeResolveContract(t *testing.T) {
	request := inferenceruntime.InvokeRequest{Resolve: inferenceruntime.ResolveRequest{UsageMode: inference.UsageModeSemantic, ManagedWorkloadMode: inference.WorkloadRetrieval}}
	if got := managedWorkloadMode(request); got != inference.WorkloadRetrieval {
		t.Fatalf("managed workload mode = %q, want %q", got, inference.WorkloadRetrieval)
	}
}

func TestCanonicalizeManagedInferenceResolveUsesPersistedWorkerUUID(t *testing.T) {
	request := canonicalizeManagedInferenceResolve(inferenceruntime.ResolveRequest{
		ActorPrincipalID:      " automation ",
		OnBehalfOfPrincipalID: "automation",
	})
	if request.ActorPrincipalID != managedGenerationPrincipalID || request.OnBehalfOfPrincipalID != managedGenerationPrincipalID {
		t.Fatalf("canonical managed principals = actor=%q on_behalf_of=%q", request.ActorPrincipalID, request.OnBehalfOfPrincipalID)
	}
	preserved := canonicalizeManagedInferenceResolve(inferenceruntime.ResolveRequest{ActorPrincipalID: "owner-id", OnBehalfOfPrincipalID: "owner-id"})
	if preserved.ActorPrincipalID != "owner-id" || preserved.OnBehalfOfPrincipalID != "owner-id" {
		t.Fatalf("non-legacy principals changed: %+v", preserved)
	}
}

func TestManagedEmbeddingCompletionUsesSanitizedCallerFailureReason(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedEmbeddingAttemptFixture(t, 2)
	connector := &connectors.FakeConnector{Vector: []float64{1, 0}}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, connector)
	callbackErr := errors.New("private validation detail")
	request := inferenceruntime.InvokeRequest{
		Resolve: inferenceruntime.ResolveRequest{SpaceID: fixture.scope.SpaceID, Operation: inference.OperationEmbeddings, UsageMode: inference.UsageModeInteractive, ProfileRef: fixture.profile.ID, ActorPrincipalID: fixture.actorID},
		Input:   "private query", RequestID: uuid.NewString(), BatchItems: 1,
		ManagedEmbeddingCompletionFailureReason: "invalid_provider_response",
		BeforeManagedEmbeddingCompletion:        func(context.Context, []float64) error { return callbackErr },
	}
	response, err := fixture.module.Invoke(ctx, request)
	if !errors.Is(err, callbackErr) || response.Status != inference.UsageStatusFailed || len(response.Embedding) != 0 {
		t.Fatalf("managed embedding completion response status=%q vector_count=%d err=%v", response.Status, len(response.Embedding), err)
	}
	attempts, listErr := fixture.module.ListInferenceAttempts(ctx, fixture.scope)
	if listErr != nil || len(attempts) != 1 || attempts[0].State != inference.InferenceAttemptFailed || attempts[0].ErrorReason != "invalid_provider_response" {
		t.Fatalf("managed embedding completion attempts=%+v err=%v", attempts, listErr)
	}
}

func TestManagedInvokeRecordsBudgetPreflightDenialAfterAuthorization(t *testing.T) {
	ctx := context.Background()
	limits := defaultManagedAttemptLimits()
	limits.Currency = "USD"
	limits.MaximumEstimatedCostMicros = 1000
	fixture := newManagedAttemptFixture(t, limits)
	connector := &connectors.FakeConnector{Text: "must not run"}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, connector)

	response, err := fixture.module.Invoke(ctx, managedInvokeRequest(fixture, uuid.NewString()))
	if status.Code(err) != codes.FailedPrecondition || !response.Allowed || response.Decision.Action != inference.PolicyDecisionAllowed || response.Status != inference.UsageStatusDenied {
		t.Fatalf("managed budget denial = %+v, %v", response, err)
	}
	_, calls := connector.Calls()
	if calls != 0 {
		t.Fatalf("provider calls after managed budget denial = %d, want 0", calls)
	}
	attempts, listErr := fixture.module.ListInferenceAttempts(ctx, fixture.scope)
	if listErr != nil {
		t.Fatal(listErr)
	}
	if len(attempts) != 1 || attempts[0].State != inference.InferenceAttemptDenied || attempts[0].ErrorReason != "price_definition_unavailable" || attempts[0].CredentialGrantID != fixture.grant.ID {
		t.Fatalf("managed budget denial attempt = %+v", attempts)
	}
}

func TestManagedInvokeRechecksAuthorizationAfterCallerFence(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedAttemptFixture(t, defaultManagedAttemptLimits())
	connector := &connectors.FakeConnector{Text: "must not run"}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, connector)
	request := managedInvokeRequest(fixture, uuid.NewString())
	request.AfterAuthorization = func(context.Context, inferenceruntime.ResolveResult) error {
		_, err := fixture.module.RevokeInferenceCredentialGrant(ctx, fixture.scope, fixture.grant.ID, "revoked at fence", fixture.grant.ETag, "managed-invoke-revoke")
		return err
	}

	response, err := fixture.module.Invoke(ctx, request)
	if !errors.Is(err, inferenceruntime.ErrDenied) || response.Allowed || response.Status != inference.UsageStatusDenied {
		t.Fatalf("revoked managed invoke = %+v, %v", response, err)
	}
	_, calls := connector.Calls()
	if calls != 0 {
		t.Fatalf("provider calls after authorization revocation = %d, want 0", calls)
	}
	attempts, listErr := fixture.module.ListInferenceAttempts(ctx, fixture.scope)
	if listErr != nil {
		t.Fatal(listErr)
	}
	if len(attempts) != 1 || attempts[0].State != inference.InferenceAttemptFailed || attempts[0].ProviderStartFenced || attempts[0].ErrorReason != "authorization_revoked" {
		t.Fatalf("revoked authoritative attempt = %+v", attempts)
	}
}
