package service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	automation "github.com/myceldb/mycel/internal/automation/model"
	"github.com/myceldb/mycel/internal/automation/storage"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	graph "github.com/myceldb/mycel/internal/graph/model"
	inferenceconnectors "github.com/myceldb/mycel/internal/inference/connectors"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	inferencestorage "github.com/myceldb/mycel/internal/inference/service"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
)

type managedAutomationRevisionSource struct{}

func (managedAutomationRevisionSource) GlobalAuthorizationRevision(context.Context) (uint64, error) {
	return 11, nil
}

func (managedAutomationRevisionSource) SpaceAuthorizationRevision(context.Context, string) (uint64, error) {
	return 22, nil
}

func TestManagedAutomationInferenceAttemptFencesProviderStartThroughRaft(t *testing.T) {
	ctx := context.Background()
	inferenceModule, fake, scope, domainID, profileID, writerID, procedureID := newManagedAutomationInferenceFixture(t, ctx)
	inferenceModule.WithAuthorizationRevisionSource(managedAutomationRevisionSource{})
	var diagnostics bytes.Buffer
	manager := NewManager(storage.NewFileStore(t.TempDir())).WithInferenceInvoker(inferenceModule).WithLogger(slog.New(slog.NewJSONHandler(&diagnostics, nil)))
	if err := manager.ApplySpaceAuthorizationRevision(ctx, scope.SpaceID, 22); err != nil {
		t.Fatalf("seed committed space authorization revision: %v", err)
	}
	groups := startManagedAutomationRaftForTest(t, ctx, inferenceModule, manager)
	if group, ok := groups.Group(consensus.SystemGroupID); !ok || group.Leader() != 1 {
		t.Fatalf("inference system leader = %v (available=%t), want node 1", group.Leader(), ok)
	}

	run := automation.Run{ID: uuid.NewString(), DomainID: domainID, BindingID: "managed-binding", BindingVersion: 1, ProcedureID: procedureID, ProcedureVersion: 1, AttemptNumber: 1}
	def := automation.Definition{ID: uuid.NewString(), Version: 1, DomainID: domainID, OwnerPrincipalID: writerID, Prompt: "Summarize", Inference: automation.InferenceRef{Operation: "chat", ProfileID: profileID}}
	inv := automation.Invocation{ID: uuid.NewString(), SpaceID: scope.SpaceID, DomainID: domainID, BindingID: run.BindingID, BindingVersion: run.BindingVersion, ProcedureID: procedureID, ProcedureVersion: 1, ChangedElementID: uuid.NewString(), ActorPrincipalID: automationActor, OwnerPrincipalID: writerID, OnBehalfOfPrincipalID: writerID, AutomationOwnerPrincipalID: writerID}
	text, err := manager.generateWithInference(ctx, def, inv, "managed automation input", &run)
	if err != nil {
		t.Fatalf("generate managed automation inference: %v (domain=%s invocation=%+v)", err, domainID, inv)
	}
	if text != "managed raft response" || run.CredentialGrantID == "" || run.PolicyDecisionID == "" || run.GlobalAuthorizationRevision == 0 {
		t.Fatalf("managed automation run provenance is incomplete: text=%q run=%+v", text, run)
	}
	if !strings.Contains(diagnostics.String(), `"stage":"global_authorization_fence","result":"completed"`) {
		t.Fatalf("provider-start authorization fence success was not recorded: %s", diagnostics.String())
	}
	_, calls := fake.Calls()
	if calls != 1 {
		t.Fatalf("managed automation provider calls = %d, want 1", calls)
	}
	ledger, err := manager.GetProcedureInferenceLedger(ctx, scope.SpaceID)
	if err != nil || len(ledger.Attempts) != 1 || ledger.Attempts[0].State != automation.InferenceAttemptStateSucceeded || ledger.Attempts[0].StartedAt.IsZero() {
		t.Fatalf("managed automation inference ledger = %+v, err=%v", ledger, err)
	}
}

func TestManagedInferenceAttemptStartAcceptsInitialSpaceAuthorizationRevisionWithoutMirrorRow(t *testing.T) {
	ctx := context.Background()
	inferenceModule, _, scope, domainID, _, _, procedureID := newManagedAutomationInferenceFixture(t, ctx)
	inferenceModule.WithAuthorizationRevisionSource(managedAutomationRevisionSource{})
	manager := NewManager(storage.NewFileStore(t.TempDir())).WithInferenceInvoker(inferenceModule)

	attempt := automation.ProcedureInferenceAttempt{
		ID: uuid.NewString(), RecordVersion: 1, SpaceID: scope.SpaceID, DomainID: domainID, ProcedureID: procedureID, ProcedureVersion: 1,
		BindingID: "managed-binding", BindingVersion: 1, InvocationID: uuid.NewString(), RunID: uuid.NewString(), RunAttemptNumber: 1, ProviderAttemptNumber: 1,
		AuthorizationRevision: 1, GlobalAuthorizationRevision: 11, SpaceAuthorizationRevision: 1, ConfigurationRevision: 1,
		State: automation.InferenceAttemptStateRequested, RequestedAt: time.Now().UTC(),
	}
	if err := manager.putProcedureInferenceAttemptRuntime(ctx, attempt); err != nil {
		t.Fatalf("persist requested attempt: %v", err)
	}
	attempt.RecordVersion++
	attempt.State = automation.InferenceAttemptStateAuthorized
	attempt.AuthorizedAt = attempt.RequestedAt.Add(time.Second)
	if err := manager.putProcedureInferenceAttemptRuntime(ctx, attempt); err != nil {
		t.Fatalf("persist authorized attempt: %v", err)
	}
	startManagedAutomationRaftForTest(t, ctx, inferenceModule, manager)

	started, err := manager.startProcedureInferenceAttempt(ctx, attempt)
	if err != nil {
		t.Fatalf("start attempt at initial space authorization revision: %v", err)
	}
	if started.State != automation.InferenceAttemptStateStarted || started.StartedAt.IsZero() {
		t.Fatalf("started attempt = %+v; want durable Started state", started)
	}
	ledger, err := manager.GetProcedureInferenceLedger(ctx, scope.SpaceID)
	if err != nil || len(ledger.Attempts) != 1 || ledger.Attempts[0].State != automation.InferenceAttemptStateStarted {
		t.Fatalf("attempt ledger = %+v, err=%v; want one Started attempt", ledger, err)
	}
}

func TestManagedInferenceAttemptStartSeparatesSystemFenceFromRemotePartitionLeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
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
	type raftNode struct {
		inference *inferencestorage.Module
		manager   *AutomationManager
		groups    *consensus.MultiGroup
	}
	nodes := map[consensus.NodeID]*raftNode{}
	for _, id := range peers {
		inferenceModule := inferencestorage.NewModule()
		if result := inferenceModule.Init(ctx, runtimetest.New(t.TempDir(), slog.New(slog.NewTextHandler(io.Discard, nil)))); !result.OK {
			t.Fatalf("init inference module %d: %#v", id, result)
		}
		inferenceModule.WithAuthorizationRevisionSource(managedAutomationRevisionSource{})
		manager := NewManager(storage.NewFileStore(t.TempDir())).WithInferenceInvoker(inferenceModule)
		authorization := inferencestorage.AuthorizationRaftStateMachine{Module: inferenceModule}
		system := consensus.NewSystemStateMachine()
		systemMachine := consensus.StateMachineFunc(func(applyCtx context.Context, apply consensus.ApplyContext, command consensus.RaftCommand) error {
			if authorization.SupportsRaftCommandRecord(command.Scope, command.RecordType) {
				return authorization.ApplyCommand(applyCtx, apply, command)
			}
			return system.ApplyCommand(applyCtx, apply, command)
		})
		groups, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{
			NodeID: id, PeerNodeIDs: peers, PartitionCount: 1, Transport: transport,
			StateMachines: consensus.StateMachineFactoryFunc{
				System: func() consensus.StateMachine { return systemMachine },
				Partition: func(partitionID uint32) consensus.StateMachine {
					return RaftStateMachine{Manager: manager, PartitionID: partitionID, PartitionCount: 1}
				},
			},
			ElectionTick: 20, HeartbeatTick: 1,
		})
		if err != nil {
			for _, started := range nodes {
				started.groups.Stop()
			}
			t.Fatalf("start managed automation Raft node %d: %v", id, err)
		}
		inferenceModule.EnableExperimentalAuthorizationRaft(groups)
		manager.EnableExperimentalRaft(groups, 1)
		nodes[id] = &raftNode{inference: inferenceModule, manager: manager, groups: groups}
		for _, group := range groups.Groups() {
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
				for _, node := range nodes {
					node.groups.Tick()
				}
			}
		}
	}()
	defer func() {
		close(stopTicks)
		<-ticksStopped
		for _, node := range nodes {
			node.groups.Stop()
		}
	}()
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		for _, node := range nodes {
			for _, groupID := range []consensus.GroupID{consensus.SystemGroupID, consensus.PartitionGroupID(0)} {
				group, ok := node.groups.Group(groupID)
				if !ok || group == nil || group.Leader() == 0 {
					return false
				}
			}
		}
		return true
	}); err != nil {
		t.Fatalf("multi-node system and partition leaders were not elected: %v", err)
	}
	var caller consensus.NodeID
	var partitionLeader consensus.NodeID
	for _, id := range peers {
		group, _ := nodes[id].groups.Group(consensus.PartitionGroupID(0))
		partitionLeader = group.Leader()
		if id != partitionLeader {
			caller = id
			break
		}
	}
	if caller == 0 {
		t.Fatalf("no partition follower found for leader %d", partitionLeader)
	}
	attempt := automation.ProcedureInferenceAttempt{
		ID: uuid.NewString(), SpaceID: uuid.NewString(), DomainID: graph.DomainID(uuid.New()), ProcedureID: uuid.NewString(), ProcedureVersion: 1,
		BindingID: uuid.NewString(), BindingVersion: 1, InvocationID: uuid.NewString(), RunID: uuid.NewString(), RunAttemptNumber: 1,
		AuthorizationRevision: 1, GlobalAuthorizationRevision: 11, SpaceAuthorizationRevision: 22, ConfigurationRevision: 1,
		State: automation.InferenceAttemptStateAuthorized,
	}
	_, err := nodes[caller].manager.startProcedureInferenceAttempt(ctx, attempt)
	if err == nil {
		t.Fatal("attempt start succeeded on a non-leader partition node")
	}
	var failure interface{ ProcedureInferenceAttemptStartFailureReason() string }
	if !errors.As(err, &failure) || failure.ProcedureInferenceAttemptStartFailureReason() != "partition_route_unavailable" {
		t.Fatalf("attempt start error=%v, want partition route failure after the system authorization fence", err)
	}
	if category := publicationFailureCategory(err); category != "procedure_inference_partition_route_unavailable" {
		t.Fatalf("attempt start category=%q, want procedure_inference_partition_route_unavailable", category)
	}
}

func TestManagedInferenceAttemptPersistenceFailureIsSeparateFromAuthorizationFence(t *testing.T) {
	ctx := context.Background()
	inferenceModule, _, scope, domainID, _, _, procedureID := newManagedAutomationInferenceFixture(t, ctx)
	inferenceModule.WithAuthorizationRevisionSource(managedAutomationRevisionSource{})
	manager := NewManager(storage.NewFileStore(t.TempDir())).WithInferenceInvoker(inferenceModule)
	if err := manager.ApplySpaceAuthorizationRevision(ctx, scope.SpaceID, 22); err != nil {
		t.Fatalf("seed committed space authorization revision: %v", err)
	}
	groups := startManagedAutomationRaftForTest(t, ctx, inferenceModule, manager)
	partition, ok := groups.Group(consensus.PartitionGroupID(0))
	if !ok || partition == nil {
		t.Fatal("automation partition group is missing")
	}
	system, ok := groups.Group(consensus.SystemGroupID)
	if !ok || system == nil || system.Leader() != 1 {
		t.Fatalf("system group is not healthy before fault injection: available=%t", ok)
	}

	// Stop only the automation partition group. The global authorization
	// assertion remains available, so the subsequent failure must be attempt
	// persistence rather than the system-group authorization fence.
	partition.Stop()
	attempt := automation.ProcedureInferenceAttempt{
		ID: uuid.NewString(), SpaceID: scope.SpaceID, DomainID: domainID, ProcedureID: procedureID, ProcedureVersion: 1,
		BindingID: "managed-binding", BindingVersion: 1, InvocationID: uuid.NewString(), RunID: uuid.NewString(), RunAttemptNumber: 1,
		AuthorizationRevision: 1, GlobalAuthorizationRevision: 11, SpaceAuthorizationRevision: 22, ConfigurationRevision: 1,
		State: automation.InferenceAttemptStateAuthorized,
	}
	_, err := manager.startProcedureInferenceAttempt(ctx, attempt)
	if err == nil {
		t.Fatal("attempt start succeeded after its partition group stopped")
	}
	var failure interface{ ProcedureInferenceAttemptStartFailureReason() string }
	if !errors.As(err, &failure) || failure.ProcedureInferenceAttemptStartFailureReason() != "partition_proposal_failed" {
		t.Fatalf("attempt start failure=%v, want partition_proposal_failed", err)
	}
	if category := publicationFailureCategory(err); category != "procedure_inference_partition_proposal_failed" {
		t.Fatalf("attempt start failure category=%q, want partition proposal category", category)
	}
	if system.ApplyFailure() != nil || system.Leader() != 1 {
		t.Fatalf("system group was affected by partition fault: leader=%d failure=%v", system.Leader(), system.ApplyFailure())
	}
}

func newManagedAutomationInferenceFixture(t *testing.T, ctx context.Context) (*inferencestorage.Module, *inferenceconnectors.FakeConnector, domaininference.ResourceScope, graph.DomainID, string, string, string) {
	t.Helper()
	module := inferencestorage.NewModule()
	if result := module.Init(ctx, runtimetest.New(t.TempDir(), slog.New(slog.NewTextHandler(io.Discard, nil)))); !result.OK {
		t.Fatalf("init managed inference module: %#v", result)
	}
	fake := &inferenceconnectors.FakeConnector{Text: "managed raft response"}
	module.SetConnector(domaininference.ConnectorOpenAICompatible, fake)
	scope := domaininference.ResourceScope{SpaceID: uuid.NewString(), DomainID: uuid.NewString()}
	endpointRoot, endpoint, err := module.CreateInferenceCatalogResource(ctx, inferencestorage.CreateInferenceCatalogResourceInput{
		Kind: domaininference.CatalogResourceEndpoint, Scope: scope, Key: "managed-endpoint", DisplayName: "Managed endpoint", IdempotencyKey: "managed-endpoint",
		InitialVersion: domaininference.InferenceCatalogVersion{Endpoint: &domaininference.EndpointVersionContract{
			ConnectorType: string(domaininference.ConnectorOpenAICompatible), EndpointURL: "http://127.0.0.1:1", NetworkClass: "LOCAL", PrivacyClass: "LOCAL_ONLY", CredentialAuthTypes: []string{"NONE"},
		}},
	})
	if err != nil {
		t.Fatalf("create managed endpoint: %v", err)
	}
	_, model, err := module.CreateInferenceCatalogResource(ctx, inferencestorage.CreateInferenceCatalogResourceInput{
		Kind: domaininference.CatalogResourceModel, Scope: scope, Key: "managed-model", DisplayName: "Managed model", IdempotencyKey: "managed-model",
		InitialVersion: domaininference.InferenceCatalogVersion{Model: &domaininference.ModelVersionContract{
			Kind: string(domaininference.ModelKindGenerative), ProviderModelName: "managed-test", InputModalities: []string{"text"}, OutputModalities: []string{"text"}, MaximumOutputTokens: 256,
			Preprocessing: domaininference.PreprocessingContract{ContractID: "managed-test", ContractVersion: 1, StructuralFingerprint: "managed-test-v1"},
			Output:        domaininference.OutputContract{OutputSchemaID: "text", StructuralFingerprint: "managed-text-v1"},
		}},
	})
	if err != nil {
		t.Fatalf("create managed model: %v", err)
	}
	_, capability, err := module.CreateInferenceCatalogResource(ctx, inferencestorage.CreateInferenceCatalogResourceInput{
		Kind: domaininference.CatalogResourceCapability, Scope: scope, Key: "managed-chat", DisplayName: "Managed chat", IdempotencyKey: "managed-capability",
		InitialVersion: domaininference.InferenceCatalogVersion{Capability: &domaininference.CapabilityVersionContract{
			EndpointVersionID: endpoint.ID, ModelVersionID: model.ID, Operation: string(domaininference.OperationChat), BatchingMode: "SINGLE", MaximumInputTokens: 4096, MaximumOutputTokens: 256,
		}},
	})
	if err != nil {
		t.Fatalf("create managed capability: %v", err)
	}
	credential, err := module.CreateInferenceCredential(ctx, inferencestorage.CreateInferenceCredentialInput{
		Scope: scope, Key: "managed-credential", DisplayName: "Managed credential", EndpointID: endpointRoot.ID, AuthType: domaininference.CredentialAuthNone, IdempotencyKey: "managed-credential",
	})
	if err != nil {
		t.Fatalf("create managed credential: %v", err)
	}
	budgetRoot, err := module.CreateInferenceBudgetPolicy(ctx, inferencestorage.CreateInferenceBudgetPolicyInput{Scope: scope, Key: "managed-budget", DisplayName: "Managed budget", IdempotencyKey: "managed-budget"})
	if err != nil {
		t.Fatalf("create managed budget: %v", err)
	}
	budget, err := module.CreateInferenceBudgetPolicyVersion(ctx, inferencestorage.CreateInferenceBudgetPolicyVersionInput{
		PolicyID: budgetRoot.ID, Scope: scope, Operations: []string{string(domaininference.OperationChat)}, UsageModes: []domaininference.WorkloadMode{domaininference.WorkloadAutomation},
		Limits:       domaininference.BudgetLimitsContract{MaximumRequests: 10, MaximumAttempts: 20, MaximumRetryAttempts: 10, MaximumConcurrentProviderCalls: 2, BatchingMode: "SINGLE", MaximumBatchItems: 1, MaximumInputTokensPerRequest: 4096, MaximumOutputTokensPerRequest: 256, MaximumInputTokens: 40000, MaximumOutputTokens: 2560, MaximumProviderMillisPerRequest: 10000, MaximumProviderMillis: 100000},
		ExpectedETag: budgetRoot.ETag, IdempotencyKey: "managed-budget-v1",
	})
	if err != nil {
		t.Fatalf("create managed budget version: %v", err)
	}
	profileRoot, err := module.CreateInferenceProfile(ctx, inferencestorage.CreateInferenceProfileInput{Scope: scope, Key: "managed-profile", DisplayName: "Managed profile", IdempotencyKey: "managed-profile"})
	if err != nil {
		t.Fatalf("create managed profile: %v", err)
	}
	profile, err := module.CreateInferenceProfileVersion(ctx, inferencestorage.CreateInferenceProfileVersionInput{
		ProfileID: profileRoot.ID, Scope: scope, Operation: string(domaininference.OperationChat), UsageModes: []domaininference.WorkloadMode{domaininference.WorkloadAutomation},
		ModelVersionID: model.ID, Preprocessing: model.Model.Preprocessing, Output: model.Model.Output,
		PrivacyRequirement:    domaininference.PrivacyRequirementContract{AllowedPrivacyClasses: []string{"LOCAL_ONLY"}, RequireLocalEndpoint: true, DisallowThirdParty: true},
		RoutePolicy:           domaininference.RoutePolicyContract{MaximumAttempts: 1, OrderedTargets: []domaininference.RouteTarget{{EndpointVersionID: endpoint.ID, ModelVersionID: model.ID, CapabilityVersionID: capability.ID, CredentialID: credential.ID, Priority: 1}}},
		BudgetPolicyVersionID: budget.ID, ExpectedETag: profileRoot.ETag, IdempotencyKey: "managed-profile-v1",
	})
	if err != nil {
		t.Fatalf("create managed profile version: %v", err)
	}
	if _, _, err := module.ActivateInferenceProfileVersion(ctx, scope, profile.ID, profile.ETag, "managed-profile-activate"); err != nil {
		t.Fatalf("activate managed profile version: %v", err)
	}
	writerID := uuid.NewString()
	procedureID := uuid.NewString()
	workload := domaininference.InferenceWorkloadScope{ResourceScope: scope, PrincipalID: automationActor, ProcedureID: procedureID}
	if _, err := module.CreateInferenceCredentialGrant(ctx, inferencestorage.CreateInferenceCredentialGrantInput{
		ResourceScope: scope, CredentialID: credential.ID, WorkloadScope: workload, Operations: []string{string(domaininference.OperationChat)}, UsageModes: []domaininference.WorkloadMode{domaininference.WorkloadAutomation},
		ProfileVersionIDs: []string{profile.ID}, CapabilityVersionIDs: []string{capability.ID}, ActorPrincipalIDs: []string{automationActor}, OnBehalfOfPrincipalIDs: []string{writerID}, IdempotencyKey: "managed-automation-grant",
	}); err != nil {
		t.Fatalf("create managed automation grant: %v", err)
	}
	if _, err := module.CreateInferenceAuthorizationPolicy(ctx, inferencestorage.CreateInferenceAuthorizationPolicyInput{
		ResourceScope: scope, WorkloadScope: workload, Operations: []string{string(domaininference.OperationChat)}, UsageModes: []domaininference.WorkloadMode{domaininference.WorkloadAutomation},
		ProfileVersionIDs: []string{profile.ID}, CapabilityVersionIDs: []string{capability.ID}, Action: domaininference.InferencePolicyAllow,
		PrivacyRequirement: domaininference.PrivacyRequirementContract{AllowedPrivacyClasses: []string{"LOCAL_ONLY"}, RequireLocalEndpoint: true, DisallowThirdParty: true}, IdempotencyKey: "managed-automation-policy",
	}); err != nil {
		t.Fatalf("create managed automation policy: %v", err)
	}
	return module, fake, scope, graph.DomainID(uuid.MustParse(scope.DomainID)), profileRoot.ID, writerID, procedureID
}

func startManagedAutomationRaftForTest(t *testing.T, ctx context.Context, inferenceModule *inferencestorage.Module, manager *AutomationManager) *consensus.MultiGroup {
	t.Helper()
	authorization := inferencestorage.AuthorizationRaftStateMachine{Module: inferenceModule}
	system := consensus.NewSystemStateMachine()
	systemMachine := consensus.StateMachineFunc(func(applyCtx context.Context, apply consensus.ApplyContext, command consensus.RaftCommand) error {
		if authorization.SupportsRaftCommandRecord(command.Scope, command.RecordType) {
			return authorization.ApplyCommand(applyCtx, apply, command)
		}
		return system.ApplyCommand(applyCtx, apply, command)
	})
	groups, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{
		NodeID: 1, PeerNodeIDs: []consensus.NodeID{1}, PartitionCount: 1,
		Transport: consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(consensus.NodeID) (consensus.MessageSender, bool) { return nil, false })},
		StateMachines: consensus.StateMachineFactoryFunc{
			System: func() consensus.StateMachine { return systemMachine },
			Partition: func(partitionID uint32) consensus.StateMachine {
				return RaftStateMachine{Manager: manager, PartitionID: partitionID, PartitionCount: 1}
			},
		},
		ElectionTick: 5, HeartbeatTick: 1,
	})
	if err != nil {
		t.Fatalf("start managed automation Raft: %v", err)
	}
	inferenceModule.EnableExperimentalAuthorizationRaft(groups)
	manager.EnableExperimentalRaft(groups, 1)
	stopTicks := make(chan struct{})
	ticksStopped := make(chan struct{})
	go func() {
		defer close(ticksStopped)
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopTicks:
				return
			case <-ticker.C:
				groups.Tick()
			}
		}
	}()
	t.Cleanup(func() {
		close(stopTicks)
		<-ticksStopped
		groups.Stop()
	})
	deadline := time.Now().Add(3 * time.Second)
	for {
		system, systemOK := groups.Group(consensus.SystemGroupID)
		partition, partitionOK := groups.Group(consensus.PartitionGroupID(0))
		var systemLeader, partitionLeader consensus.NodeID
		if systemOK {
			systemLeader = system.Leader()
		}
		if partitionOK {
			partitionLeader = partition.Leader()
		}
		if systemLeader == 1 && partitionLeader == 1 {
			return groups
		}
		if time.Now().After(deadline) {
			t.Fatalf("managed automation leaders unavailable: system=%d partition=%d", systemLeader, partitionLeader)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
