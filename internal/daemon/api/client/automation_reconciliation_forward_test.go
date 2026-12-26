package client

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	automationmodel "github.com/myceldb/mycel/internal/automation/model"
	automationservice "github.com/myceldb/mycel/internal/automation/service"
	clusterbackend "github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	clustermodel "github.com/myceldb/mycel/internal/clustering/model"
	"github.com/myceldb/mycel/internal/clustering/routing"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	daemonspace "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type reconciliationAutomationManagerStub struct {
	automationservice.Manager
	startCalls  int
	getCalls    int
	cancelCalls int
	started     automationmodel.ReconciliationOperation
	operation   automationmodel.ReconciliationOperation
	startErr    error
	getErr      error
	cancelErr   error
	startInput  struct {
		principalID, spaceID, bindingID, idempotencyKey string
		domainID                                        graphmodel.DomainID
		batchSize, maxConcurrency                       int
	}
}

func (m *reconciliationAutomationManagerStub) StartReconciliation(_ context.Context, principalID, spaceID string, domainID graphmodel.DomainID, bindingID, idempotencyKey string, batchSize, maxConcurrency int) (automationmodel.ReconciliationOperation, error) {
	m.startCalls++
	m.startInput.principalID, m.startInput.spaceID, m.startInput.domainID = principalID, spaceID, domainID
	m.startInput.bindingID, m.startInput.idempotencyKey = bindingID, idempotencyKey
	m.startInput.batchSize, m.startInput.maxConcurrency = batchSize, maxConcurrency
	return m.started, m.startErr
}

func (m *reconciliationAutomationManagerStub) GetReconciliation(context.Context, string, string) (automationmodel.ReconciliationOperation, error) {
	m.getCalls++
	return m.operation, m.getErr
}

func (m *reconciliationAutomationManagerStub) CancelReconciliation(context.Context, string, string) (automationmodel.ReconciliationOperation, error) {
	m.cancelCalls++
	return m.operation, m.cancelErr
}

type reconciliationSpaceManagerStub struct {
	daemonspace.Manager
	calls int
	err   error
}

func (s *reconciliationSpaceManagerStub) GetVisibleDomain(context.Context, string, string, string, string) (graphmodel.Domain, error) {
	s.calls++
	return graphmodel.Domain{}, s.err
}

type rejectUnexpectedForwardRouter struct{ calls int }

func (r *rejectUnexpectedForwardRouter) ForwardUnary(context.Context, string, string, string, proto.Message, proto.Message) (bool, error) {
	return false, status.Error(codes.Internal, "unexpected ForwardUnary")
}
func (r *rejectUnexpectedForwardRouter) ForwardUnaryToNode(context.Context, string, consensus.NodeID, string, string, proto.Message, proto.Message) (bool, error) {
	r.calls++
	return false, status.Error(codes.Internal, "unexpected second-hop forwarding")
}
func (*rejectUnexpectedForwardRouter) EnsureLocalSession(context.Context, string) error { return nil }
func (*rejectUnexpectedForwardRouter) EnsureLocalTransaction(context.Context, string) error {
	return nil
}

func TestAutomationReconciliationForwardingEndToEnd(t *testing.T) {
	spaceID := "822d812a-0202-4448-8d3b-1f25efa62bde"
	domainUUID := uuid.MustParse("48444b2e-d2d0-4991-93ab-b01765cd4d7a")
	domainID := graphmodel.DomainID(domainUUID)
	principal := daemonauth.Principal{Kind: daemonauth.PrincipalKindHuman, PrincipalID: "principal-1", AuthSessionID: "auth-session-1", Username: "alice"}

	targetManager := &reconciliationAutomationManagerStub{
		started:   automationmodel.ReconciliationOperation{ID: "operation-1", SpaceID: spaceID, DomainID: domainID, BindingID: "page-summary", Status: automationmodel.ReconciliationStatusQueued},
		operation: automationmodel.ReconciliationOperation{ID: "operation-1", SpaceID: spaceID, DomainID: domainID, BindingID: "page-summary", Status: automationmodel.ReconciliationStatusCanceled},
	}
	targetSpaces := &reconciliationSpaceManagerStub{}
	targetAPI := NewAutomationService(targetManager).WithSpaceManager(targetSpaces)
	secondHopRouter := &rejectUnexpectedForwardRouter{}
	targetAPI.reconciliationForwarding = &automationReconciliationForwarding{
		localNode: 2,
		leaderForSpace: func(got string) (consensus.NodeID, error) {
			if got != spaceID {
				t.Errorf("target route space_id=%q, want %q", got, spaceID)
				return 0, status.Error(codes.InvalidArgument, "unexpected target space_id")
			}
			return 2, nil
		},
		router: secondHopRouter,
	}

	var validations int
	listener := bufconn.Listen(1024 * 1024)
	backend := clusterbackend.NewService(clustermodel.NodeIdentity{Version: clustermodel.NodeIdentityVersion, NodeID: "node_2", ClusterID: "automation-test-cluster", ClusterAdmitted: true}, clustermodel.NodeStateClustered, nil).
		WithClientRequestForwarder(ForwardedClientHandler{
			LocalNode:   2,
			Automations: targetAPI,
			ValidateForwardedPrincipal: func(ctx context.Context, got daemonauth.Principal) error {
				validations++
				if got != principal {
					t.Errorf("forwarded principal=%#v, want %#v", got, principal)
				}
				if _, ok := ctx.Deadline(); !ok {
					t.Error("forwarded context lost the caller deadline")
				}
				return nil
			},
		})
	server := grpc.NewServer()
	clusterpb.RegisterClusterBackendServiceServer(server, backend)
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()
	defer func() {
		server.Stop()
		_ = listener.Close()
		select {
		case err := <-serveErr:
			if err != nil {
				t.Errorf("backend server: %v", err)
			}
		default:
		}
	}()

	router := NewBackendClientRequestRouter(testForwardingClusterID("automation-test-cluster"), 1, []string{"node_1", "bufnet", "node_3"}, clusterbackend.Client{})
	router.Client.DialOptions = []grpc.DialOption{
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	sourceManager := &reconciliationAutomationManagerStub{}
	sourceSpaces := &reconciliationSpaceManagerStub{}
	sourceAPI := NewAutomationService(sourceManager).WithSpaceManager(sourceSpaces)
	sourceAPI.reconciliationForwarding = &automationReconciliationForwarding{
		localNode: 1,
		leaderForSpace: func(got string) (consensus.NodeID, error) {
			if got != spaceID {
				t.Errorf("source route space_id=%q, want %q", got, spaceID)
				return 0, status.Error(codes.InvalidArgument, "unexpected source space_id")
			}
			return 2, nil
		},
		router: router,
	}

	callCtx, cancel := context.WithTimeout(daemonauth.ContextWithPrincipal(context.Background(), principal), 2*time.Second)
	defer cancel()
	started, err := sourceAPI.StartGraphAutomationReconciliation(callCtx, &clientv1.StartGraphAutomationReconciliationRequest{
		SpaceId: spaceID, DomainId: domainUUID.String(), BindingId: "page-summary", IdempotencyKey: "stable-key-1", BatchSize: 1, MaxConcurrency: 2,
	})
	if err != nil {
		t.Fatalf("StartGraphAutomationReconciliation() error=%v", err)
	}
	if started.GetOperation().GetOperationId() != "operation-1" || started.GetOperation().GetStatus() != automationmodel.ReconciliationStatusQueued {
		t.Fatalf("start response=%#v", started.GetOperation())
	}
	if sourceManager.startCalls != 0 || targetManager.startCalls != 1 {
		t.Fatalf("start calls source=%d target=%d; want 0 and 1", sourceManager.startCalls, targetManager.startCalls)
	}
	if in := targetManager.startInput; in.principalID != principal.PrincipalID || in.spaceID != spaceID || in.domainID != domainID || in.bindingID != "page-summary" || in.idempotencyKey != "stable-key-1" || in.batchSize != 1 || in.maxConcurrency != 2 {
		t.Fatalf("target start input=%#v", in)
	}
	got, err := sourceAPI.GetGraphAutomationReconciliation(callCtx, &clientv1.GetGraphAutomationReconciliationRequest{SpaceId: spaceID, OperationId: "operation-1"})
	if err != nil {
		t.Fatalf("GetGraphAutomationReconciliation() error=%v", err)
	}
	if got.GetOperation().GetOperationId() != "operation-1" || targetManager.getCalls != 1 {
		t.Fatalf("get response=%#v target get calls=%d", got.GetOperation(), targetManager.getCalls)
	}
	canceled, err := sourceAPI.CancelGraphAutomationReconciliation(callCtx, &clientv1.CancelGraphAutomationReconciliationRequest{SpaceId: spaceID, OperationId: "operation-1"})
	if err != nil {
		t.Fatalf("CancelGraphAutomationReconciliation() error=%v", err)
	}
	if canceled.GetOperation().GetOperationId() != "operation-1" || canceled.GetOperation().GetStatus() != automationmodel.ReconciliationStatusCanceled || targetManager.getCalls != 2 || targetManager.cancelCalls != 1 {
		t.Fatalf("cancel response=%#v target get calls=%d cancel calls=%d", canceled.GetOperation(), targetManager.getCalls, targetManager.cancelCalls)
	}
	if sourceManager.startCalls != 0 || sourceManager.getCalls != 0 || sourceManager.cancelCalls != 0 {
		t.Fatalf("source manager calls start=%d get=%d cancel=%d; all must be zero", sourceManager.startCalls, sourceManager.getCalls, sourceManager.cancelCalls)
	}
	if sourceSpaces.calls != 1 || targetSpaces.calls != 3 || validations != 3 {
		t.Fatalf("authorization calls source=%d target=%d forwarded-session=%d; want 1,3,3", sourceSpaces.calls, targetSpaces.calls, validations)
	}
	if secondHopRouter.calls != 0 {
		t.Fatalf("target attempted %d second-hop forwards", secondHopRouter.calls)
	}

	if diag := router.Diagnostics(); diag.ForwardAttempts != 3 || diag.ForwardSuccesses != 3 || diag.ForwardFailures != 0 {
		t.Fatalf("forwarding diagnostics=%#v", diag)
	}
}

func TestAutomationReconciliationForwardedPrincipalAuthorizationFailsClosed(t *testing.T) {
	manager := &reconciliationAutomationManagerStub{}
	service := NewAutomationService(manager).WithSpaceManager(&reconciliationSpaceManagerStub{})
	principal := daemonauth.Principal{Kind: daemonauth.PrincipalKindHuman, PrincipalID: "principal-1", AuthSessionID: "revoked-session"}
	request := &clientv1.StartGraphAutomationReconciliationRequest{SpaceId: "822d812a-0202-4448-8d3b-1f25efa62bde"}
	payload, err := proto.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	handler := ForwardedClientHandler{
		LocalNode:   2,
		Automations: service,
		ValidateForwardedPrincipal: func(context.Context, daemonauth.Principal) error {
			return status.Error(codes.Unauthenticated, "auth session is revoked")
		},
	}
	_, err = handler.HandleForwardedClientRequest(context.Background(), clusterbackend.ForwardedClientRequest{
		Operation:     clientv1.AutomationService_StartGraphAutomationReconciliation_FullMethodName,
		RequesterNode: 1, TargetNode: 2, Principal: clusterbackend.ForwardedPrincipal{
			Kind: string(principal.Kind), PrincipalID: principal.PrincipalID, AuthSessionID: principal.AuthSessionID,
		}, PayloadType: clusterbackend.PayloadTypeProto, Payload: payload,
	})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("forwarded request code=%v err=%v; want Unauthenticated", status.Code(err), err)
	}
	if manager.startCalls != 0 {
		t.Fatalf("unauthorized target request reached manager %d times", manager.startCalls)
	}
}

func TestAutomationReconciliationLeaderChangeAfterForwardFailsRetryablyWithoutSecondHop(t *testing.T) {
	spaceID := "822d812a-0202-4448-8d3b-1f25efa62bde"
	router := &rejectUnexpectedForwardRouter{}
	service := NewAutomationService(nil)
	service.reconciliationForwarding = &automationReconciliationForwarding{
		localNode:      2,
		leaderForSpace: func(string) (consensus.NodeID, error) { return 3, nil },
		router:         router,
	}
	principal := daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-session-1"}
	ctx := daemonauth.ContextWithPrincipal(context.Background(), principal)
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(routing.RouteDepthMetadataKey, "1"))
	_, err := service.forwardReconciliationToLeader(ctx, spaceID, clientv1.AutomationService_StartGraphAutomationReconciliation_FullMethodName, &clientv1.StartGraphAutomationReconciliationRequest{SpaceId: spaceID}, &clientv1.StartGraphAutomationReconciliationResponse{})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("forward after leader change code=%v err=%v; want retryable Unavailable", status.Code(err), err)
	}
	if router.calls != 0 {
		t.Fatalf("attempted %d second-hop forwards after leader change", router.calls)
	}
}

func TestAutomationReconciliationLeaderUnavailableDoesNotFallBackToLocalManager(t *testing.T) {
	spaceID := "822d812a-0202-4448-8d3b-1f25efa62bde"
	manager := &reconciliationAutomationManagerStub{}
	spaces := &reconciliationSpaceManagerStub{}
	router := &rejectUnexpectedForwardRouter{}
	service := NewAutomationService(manager).WithSpaceManager(spaces)
	service.reconciliationForwarding = &automationReconciliationForwarding{
		localNode: 1,
		leaderForSpace: func(string) (consensus.NodeID, error) {
			return 0, status.Error(codes.Unavailable, "partition has no leader")
		},
		router: router,
	}
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-session-1"})
	_, err := service.StartGraphAutomationReconciliation(ctx, &clientv1.StartGraphAutomationReconciliationRequest{SpaceId: spaceID, DomainId: uuid.NewString(), BindingId: "page-summary", IdempotencyKey: "stable-key-1"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("StartGraphAutomationReconciliation() code=%v err=%v; want Unavailable", status.Code(err), err)
	}
	if manager.startCalls != 0 || router.calls != 0 {
		t.Fatalf("fallback/forward calls manager=%d router=%d; want neither", manager.startCalls, router.calls)
	}
}
