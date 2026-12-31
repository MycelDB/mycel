package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	"github.com/myceldb/mycel/internal/clustering"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	consensustestutil "github.com/myceldb/mycel/internal/clustering/consensus/testutil"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	daemoninference "github.com/myceldb/mycel/internal/inference/service"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

const adminLeaderReadBufferSize = 1 << 20

type adminLeaderReadForwarder struct {
	mu         sync.Mutex
	operations []string
}

func (f *adminLeaderReadForwarder) ForwardInferenceControlPlaneRead(_ context.Context, operation string, payload []byte) ([]byte, bool, error) {
	var input map[string]any
	if err := json.Unmarshal(payload, &input); err != nil {
		return nil, true, err
	}
	f.mu.Lock()
	f.operations = append(f.operations, operation)
	f.mu.Unlock()
	return []byte("null"), true, nil
}

func (f *adminLeaderReadForwarder) takeOperations() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := append([]string(nil), f.operations...)
	f.operations = nil
	return out
}

type adminLeaderReadServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s adminLeaderReadServerStream) Context() context.Context { return s.ctx }

func startAdminPublicGRPCClient(t *testing.T, principal daemonauth.Principal, decorate func(context.Context) context.Context, register func(*grpc.Server), withStreams bool) *grpc.ClientConn {
	t.Helper()
	listener := bufconn.Listen(adminLeaderReadBufferSize)
	decorateContext := func(ctx context.Context) context.Context {
		ctx = daemonauth.ContextWithPrincipal(ctx, principal)
		if decorate != nil {
			ctx = decorate(ctx)
		}
		return ctx
	}
	serverOptions := []grpc.ServerOption{grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return handler(decorateContext(ctx), req)
	})}
	if withStreams {
		serverOptions = append(serverOptions, grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			return handler(srv, adminLeaderReadServerStream{ServerStream: stream, ctx: decorateContext(stream.Context())})
		}))
	}
	server := grpc.NewServer(serverOptions...)
	register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})
	connectCtx, connectCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer connectCancel()
	conn, err := grpc.DialContext(connectCtx, "bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		t.Fatalf("dial public admin gRPC service: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// TestPublicInferenceControlPlaneFollowerIngressForwardsReads exercises each
// in-scope unary inference control-plane read through its registered public
// gRPC service while the local node is a System-group follower. The lower-level
// routing test separately pins leader selection; target-side reauthorization is
// covered by TestReadForwardedInferenceControlPlaneReauthorizesTargetRead.
func TestPublicEmbeddingTypeUsageClaimsFollowerIngressForwardsToSystemLeader(t *testing.T) {
	groups, _, follower := startAdminLeaderReadGroups(t)
	forwarder := &adminUsageClaimsForwarder{}
	catalog := catalogservice.NewModule()
	catalog.EnableExperimentalRaft(groups[follower])
	catalog.WithReadForwarder(forwarder)
	service := NewAdminInferenceService(nil, daemoninference.NewModule(), fakeAuthorizer{allowed: true}).WithEmbeddingTypeCatalog(catalog)
	principal := daemonauth.Principal{Kind: daemonauth.PrincipalKindHuman, PrincipalID: "operator-1", AuthSessionID: "session-1"}
	conn := startAdminPublicGRPCClient(t, principal, nil, func(server *grpc.Server) {
		adminv1.RegisterAdminEmbeddingTypeServiceServer(server, service)
	}, false)
	response, err := adminv1.NewAdminEmbeddingTypeServiceClient(conn).ListEmbeddingTypeUsageClaims(context.Background(), &adminv1.ListEmbeddingTypeUsageClaimsRequest{EmbeddingTypeId: "type-1"})
	if err != nil {
		t.Fatalf("public follower ListEmbeddingTypeUsageClaims: %v", err)
	}
	if len(response.GetUsageClaims()) != 0 || forwarder.typeID != catalogmodel.EmbeddingTypeID("type-1") || forwarder.calls != 1 {
		t.Fatalf("response claims=%d forwarded type=%q calls=%d", len(response.GetUsageClaims()), forwarder.typeID, forwarder.calls)
	}
}

type adminUsageClaimsForwarder struct {
	calls  int
	typeID catalogmodel.EmbeddingTypeID
}

func (f *adminUsageClaimsForwarder) ForwardEmbeddingTypeRead(context.Context, catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error) {
	return catalogmodel.EmbeddingType{}, nil
}

func (f *adminUsageClaimsForwarder) ForwardUsageClaimRead(context.Context, catalogmodel.UsageClaimID) (catalogmodel.UsageClaim, error) {
	return catalogmodel.UsageClaim{}, nil
}

func (f *adminUsageClaimsForwarder) ForwardUsageClaimsRead(_ context.Context, typeID catalogmodel.EmbeddingTypeID) ([]catalogmodel.UsageClaim, error) {
	f.calls++
	f.typeID = typeID
	return []catalogmodel.UsageClaim{}, nil
}

func TestPublicInferenceControlPlaneFollowerIngressForwardsReads(t *testing.T) {
	groups, leader, follower := startAdminLeaderReadGroups(t)
	if groups[leader] == nil || groups[follower] == nil || leader == follower {
		t.Fatalf("invalid elected leader/follower pair: leader=%d follower=%d", leader, follower)
	}

	forwarder := &adminLeaderReadForwarder{}
	inference := daemoninference.NewModule().WithControlPlaneReadForwarder(forwarder)
	inference.EnableExperimentalAuthorizationRaft(groups[follower])
	service := NewAdminInferenceService(nil, inference, fakeAuthorizer{allowed: true})
	principal := daemonauth.Principal{Kind: daemonauth.PrincipalKindHuman, PrincipalID: "routing-test", Username: "routing-test", AuthSessionID: "routing-test-session"}
	conn := startAdminPublicGRPCClient(t, principal, nil, func(server *grpc.Server) {
		adminv1.RegisterAdminInferenceCatalogServiceServer(server, service)
		adminv1.RegisterAdminInferenceProfileServiceServer(server, service)
		adminv1.RegisterAdminInferenceBudgetServiceServer(server, service)
		adminv1.RegisterAdminInferenceCredentialServiceServer(server, service)
		adminv1.RegisterAdminInferenceAuthorizationServiceServer(server, service)
		adminv1.RegisterAdminInferenceAttemptServiceServer(server, service)
	}, true)

	catalog := adminv1.NewAdminInferenceCatalogServiceClient(conn)
	profiles := adminv1.NewAdminInferenceProfileServiceClient(conn)
	budgets := adminv1.NewAdminInferenceBudgetServiceClient(conn)
	credentials := adminv1.NewAdminInferenceCredentialServiceClient(conn)
	authorization := adminv1.NewAdminInferenceAuthorizationServiceClient(conn)
	attempts := adminv1.NewAdminInferenceAttemptServiceClient(conn)
	tests := []struct {
		name      string
		operation string
		call      func(context.Context) error
	}{
		{"GetInferenceEndpoint", "get_catalog_resource,get_catalog_version", func(ctx context.Context) error {
			_, err := catalog.GetInferenceEndpoint(ctx, &adminv1.GetInferenceEndpointRequest{InferenceEndpointId: "endpoint-1"})
			return err
		}},
		{"ListInferenceEndpoints", "list_catalog_resources", func(ctx context.Context) error {
			_, err := catalog.ListInferenceEndpoints(ctx, &adminv1.ListInferenceEndpointsRequest{})
			return err
		}},
		{"GetInferenceModel", "get_catalog_resource,get_catalog_version", func(ctx context.Context) error {
			_, err := catalog.GetInferenceModel(ctx, &adminv1.GetInferenceModelRequest{InferenceModelId: "model-1"})
			return err
		}},
		{"ListInferenceModels", "list_catalog_resources", func(ctx context.Context) error {
			_, err := catalog.ListInferenceModels(ctx, &adminv1.ListInferenceModelsRequest{})
			return err
		}},
		{"GetInferenceCapability", "get_catalog_resource,get_catalog_version", func(ctx context.Context) error {
			_, err := catalog.GetInferenceCapability(ctx, &adminv1.GetInferenceCapabilityRequest{InferenceCapabilityId: "capability-1"})
			return err
		}},
		{"ListInferenceCapabilities", "list_catalog_resources", func(ctx context.Context) error {
			_, err := catalog.ListInferenceCapabilities(ctx, &adminv1.ListInferenceCapabilitiesRequest{})
			return err
		}},
		{"GetInferencePriceDefinition", "get_catalog_resource,get_catalog_version", func(ctx context.Context) error {
			_, err := catalog.GetInferencePriceDefinition(ctx, &adminv1.GetInferencePriceDefinitionRequest{InferencePriceDefinitionId: "price-1"})
			return err
		}},
		{"ListInferencePriceDefinitions", "list_catalog_resources", func(ctx context.Context) error {
			_, err := catalog.ListInferencePriceDefinitions(ctx, &adminv1.ListInferencePriceDefinitionsRequest{})
			return err
		}},
		{"GetInferenceCatalogVersion", "get_catalog_version", func(ctx context.Context) error {
			_, err := catalog.GetInferenceCatalogVersion(ctx, &adminv1.GetInferenceCatalogVersionRequest{InferenceCatalogVersionId: "version-1"})
			return err
		}},
		{"ListInferenceCatalogVersions", "list_catalog_versions", func(ctx context.Context) error {
			_, err := catalog.ListInferenceCatalogVersions(ctx, &adminv1.ListInferenceCatalogVersionsRequest{ResourceKind: adminv1.InferenceCatalogResourceKind_INFERENCE_CATALOG_RESOURCE_KIND_ENDPOINT, ResourceId: "endpoint-1"})
			return err
		}},
		{"GetInferenceProfile", "get_profile", func(ctx context.Context) error {
			_, err := profiles.GetInferenceProfile(ctx, &adminv1.GetInferenceProfileRequest{InferenceProfileId: "profile-1"})
			return err
		}},
		{"ListInferenceProfiles", "list_profiles", func(ctx context.Context) error {
			_, err := profiles.ListInferenceProfiles(ctx, &adminv1.ListInferenceProfilesRequest{})
			return err
		}},
		{"GetInferenceProfileVersion", "get_profile_version", func(ctx context.Context) error {
			_, err := profiles.GetInferenceProfileVersion(ctx, &adminv1.GetInferenceProfileVersionRequest{InferenceProfileVersionId: "profile-version-1"})
			return err
		}},
		{"ListInferenceProfileVersions", "list_profile_versions", func(ctx context.Context) error {
			_, err := profiles.ListInferenceProfileVersions(ctx, &adminv1.ListInferenceProfileVersionsRequest{InferenceProfileId: "profile-1"})
			return err
		}},
		{"ListInferenceProfileUsage", "list_profile_usage", func(ctx context.Context) error {
			_, err := profiles.ListInferenceProfileUsage(ctx, &adminv1.ListInferenceProfileUsageRequest{InferenceProfileId: "profile-1"})
			return err
		}},
		{"GetInferenceBudgetPolicy", "get_budget_policy", func(ctx context.Context) error {
			_, err := budgets.GetInferenceBudgetPolicy(ctx, &adminv1.GetInferenceBudgetPolicyRequest{InferenceBudgetPolicyId: "policy-1"})
			return err
		}},
		{"ListInferenceBudgetPolicies", "list_budget_policies", func(ctx context.Context) error {
			_, err := budgets.ListInferenceBudgetPolicies(ctx, &adminv1.ListInferenceBudgetPoliciesRequest{})
			return err
		}},
		{"GetInferenceBudgetPolicyVersion", "get_budget_policy_version", func(ctx context.Context) error {
			_, err := budgets.GetInferenceBudgetPolicyVersion(ctx, &adminv1.GetInferenceBudgetPolicyVersionRequest{InferenceBudgetPolicyVersionId: "policy-version-1"})
			return err
		}},
		{"ListInferenceBudgetPolicyVersions", "list_budget_policy_versions", func(ctx context.Context) error {
			_, err := budgets.ListInferenceBudgetPolicyVersions(ctx, &adminv1.ListInferenceBudgetPolicyVersionsRequest{InferenceBudgetPolicyId: "policy-1"})
			return err
		}},
		{"GetInferenceBudgetUsage", "get_budget_usage", func(ctx context.Context) error {
			_, err := budgets.GetInferenceBudgetUsage(ctx, &adminv1.GetInferenceBudgetUsageRequest{InferenceBudgetPolicyVersionId: "policy-version-1"})
			return err
		}},
		{"GetInferenceCredentialMetadata", "get_credential", func(ctx context.Context) error {
			_, err := credentials.GetInferenceCredentialMetadata(ctx, &adminv1.GetInferenceCredentialMetadataRequest{InferenceCredentialId: "credential-1"})
			return err
		}},
		{"ListInferenceCredentials", "list_credentials", func(ctx context.Context) error {
			_, err := credentials.ListInferenceCredentials(ctx, &adminv1.ListInferenceCredentialsRequest{})
			return err
		}},
		{"GetInferenceCredentialGrant", "get_credential_grant", func(ctx context.Context) error {
			_, err := authorization.GetInferenceCredentialGrant(ctx, &adminv1.GetInferenceCredentialGrantRequest{InferenceCredentialGrantId: "grant-1"})
			return err
		}},
		{"ListInferenceCredentialGrants", "list_credential_grants", func(ctx context.Context) error {
			_, err := authorization.ListInferenceCredentialGrants(ctx, &adminv1.ListInferenceCredentialGrantsRequest{})
			return err
		}},
		{"GetInferenceAuthorizationPolicy", "get_authorization_policy", func(ctx context.Context) error {
			_, err := authorization.GetInferenceAuthorizationPolicy(ctx, &adminv1.GetInferenceAuthorizationPolicyRequest{InferenceAuthorizationPolicyId: "authorization-1"})
			return err
		}},
		{"ListInferenceAuthorizationPolicies", "list_authorization_policies", func(ctx context.Context) error {
			_, err := authorization.ListInferenceAuthorizationPolicies(ctx, &adminv1.ListInferenceAuthorizationPoliciesRequest{})
			return err
		}},
		{"GetInferenceAttempt", "get_attempt", func(ctx context.Context) error {
			_, err := attempts.GetInferenceAttempt(ctx, &adminv1.GetInferenceAttemptRequest{InferenceAttemptId: "attempt-1"})
			return err
		}},
		{"ListInferenceAttempts", "list_attempts", func(ctx context.Context) error {
			_, err := attempts.ListInferenceAttempts(ctx, &adminv1.ListInferenceAttemptsRequest{})
			return err
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			forwarder.takeOperations()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			callErr := test.call(ctx)
			got := forwarder.takeOperations()
			if callErr != nil {
				t.Fatalf("public follower ingress: %v (forwarded operations=%v)", callErr, got)
			}
			want := strings.Split(test.operation, ",")
			if len(got) != len(want) {
				t.Fatalf("forwarded operations=%v, want %v", got, want)
			}
			for i := range got {
				if got[i] != want[i] {
					t.Fatalf("forwarded operations=%v, want %v", got, want)
				}
			}
		})
	}

	t.Run("WatchInferenceAttempts", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		stream, err := attempts.WatchInferenceAttempts(ctx, &adminv1.WatchInferenceAttemptsRequest{})
		if err != nil {
			t.Fatalf("start public follower watch: %v", err)
		}
		if _, err := stream.Recv(); status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("watch cancellation code=%s err=%v, want DeadlineExceeded", status.Code(err), err)
		}
		if got := forwarder.takeOperations(); len(got) != 1 || got[0] != "list_attempt_events" {
			t.Fatalf("watch forwarded operations=%v, want [list_attempt_events]", got)
		}
	})
}

func assertPublicInferenceProfileReadFromFollower(t *testing.T, groups map[consensus.NodeID]*consensus.MultiGroup, leader, ingress consensus.NodeID) {
	t.Helper()
	forwarder := &adminLeaderReadForwarder{}
	inference := daemoninference.NewModule().WithControlPlaneReadForwarder(forwarder)
	inference.EnableExperimentalAuthorizationRaft(groups[ingress])
	service := NewAdminInferenceService(nil, inference, fakeAuthorizer{allowed: true})
	principal := daemonauth.Principal{Kind: daemonauth.PrincipalKindHuman, PrincipalID: "routing-test", Username: "routing-test", AuthSessionID: "routing-test-session"}
	conn := startAdminPublicGRPCClient(t, principal, nil, func(server *grpc.Server) {
		adminv1.RegisterAdminInferenceProfileServiceServer(server, service)
	}, false)
	response, err := adminv1.NewAdminInferenceProfileServiceClient(conn).GetInferenceProfile(context.Background(), &adminv1.GetInferenceProfileRequest{InferenceProfileId: "profile-1"})
	if err != nil {
		t.Fatalf("public profile read on follower ingress %d for leader %d: %v", ingress, leader, err)
	}
	if response == nil {
		t.Fatal("public profile read returned a nil response")
	}
	if got := forwarder.takeOperations(); !reflect.DeepEqual(got, []string{"get_profile"}) {
		t.Fatalf("follower ingress %d forwarded operations=%v, want [get_profile] (leader=%d)", ingress, got, leader)
	}
}

func electAdminSystemLeader(t *testing.T, groups map[consensus.NodeID]*consensus.MultiGroup, candidate consensus.NodeID) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	group, ok := groups[candidate].Group(consensus.SystemGroupID)
	if !ok {
		t.Fatalf("System group missing on candidate node %d", candidate)
	}
	if err := group.Campaign(ctx); err != nil {
		t.Fatalf("campaign System leader node %d: %v", candidate, err)
	}
	if err := consensus.TickUntil(ctx, 10*time.Millisecond, func() {
		for _, node := range groups {
			node.Tick()
		}
	}, func() bool {
		count := 0
		for _, node := range groups {
			if system, ok := node.Group(consensus.SystemGroupID); ok && system.Leader() == candidate {
				count++
			}
		}
		return count >= 2
	}); err != nil {
		t.Fatalf("System leadership did not move to node %d: %v", candidate, err)
	}
}

func TestPublicInferenceProfileReadsRouteFromEveryFollowerAcrossLeadershipChange(t *testing.T) {
	groups, leader, _ := startAdminLeaderReadGroups(t)
	for ingress := range groups {
		if ingress != leader {
			t.Run(fmt.Sprintf("leader_%d/ingress_%d", leader, ingress), func(t *testing.T) {
				assertPublicInferenceProfileReadFromFollower(t, groups, leader, ingress)
			})
		}
	}
	candidate := consensus.NodeID(1)
	for candidate == leader {
		candidate++
	}
	electAdminSystemLeader(t, groups, candidate)
	for ingress := range groups {
		if ingress != candidate {
			t.Run(fmt.Sprintf("leader_%d/ingress_%d", candidate, ingress), func(t *testing.T) {
				assertPublicInferenceProfileReadFromFollower(t, groups, candidate, ingress)
			})
		}
	}
}

type adminWatchLeaderReadForwarder struct {
	groups  map[consensus.NodeID]*consensus.MultiGroup
	ingress consensus.NodeID
	leaders chan consensus.NodeID
}

func (f *adminWatchLeaderReadForwarder) ForwardInferenceControlPlaneRead(_ context.Context, operation string, _ []byte) ([]byte, bool, error) {
	if operation == "list_attempt_events" {
		if group, ok := f.groups[f.ingress].Group(consensus.SystemGroupID); ok {
			select {
			case f.leaders <- group.Leader():
			default:
			}
		}
	}
	return []byte("null"), true, nil
}

func TestPublicWatchInferenceAttemptsRechecksSystemLeaderAfterLeadershipChange(t *testing.T) {
	groups, leader, ingress := startAdminLeaderReadGroups(t)
	var candidate consensus.NodeID
	for nodeID := range groups {
		if nodeID != leader && nodeID != ingress {
			candidate = nodeID
			break
		}
	}
	if candidate == 0 {
		t.Fatal("no distinct System-leader candidate found")
	}
	forwarder := &adminWatchLeaderReadForwarder{groups: groups, ingress: ingress, leaders: make(chan consensus.NodeID, 8)}
	inference := daemoninference.NewModule().WithControlPlaneReadForwarder(forwarder)
	inference.EnableExperimentalAuthorizationRaft(groups[ingress])
	service := NewAdminInferenceService(nil, inference, fakeAuthorizer{allowed: true})
	principal := daemonauth.Principal{Kind: daemonauth.PrincipalKindHuman, PrincipalID: "routing-test", Username: "routing-test", AuthSessionID: "routing-test-session"}
	conn := startAdminPublicGRPCClient(t, principal, nil, func(server *grpc.Server) {
		adminv1.RegisterAdminInferenceAttemptServiceServer(server, service)
	}, true)
	attempts := adminv1.NewAdminInferenceAttemptServiceClient(conn)
	streamCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := attempts.WatchInferenceAttempts(streamCtx, &adminv1.WatchInferenceAttemptsRequest{})
	if err != nil {
		cancel()
		t.Fatalf("start public WatchInferenceAttempts: %v", err)
	}
	firstLeader := waitForAdminWatchLeader(t, forwarder.leaders)
	if firstLeader != leader {
		cancel()
		t.Fatalf("initial watch forwarded to System leader %d, want %d", firstLeader, leader)
	}
	electAdminSystemLeader(t, groups, candidate)
	secondLeader := waitForAdminWatchLeaderChange(t, forwarder.leaders, leader, candidate)
	cancel()
	if secondLeader != candidate {
		t.Fatalf("watch forwarded to System leader %d after change, want %d", secondLeader, candidate)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("watch cancellation code=%s err=%v, want Canceled", status.Code(err), err)
	}
}

func waitForAdminWatchLeader(t *testing.T, leaders <-chan consensus.NodeID) consensus.NodeID {
	t.Helper()
	select {
	case leader := <-leaders:
		return leader
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for a public watch poll to reach the control-plane forwarder")
		return 0
	}
}

func waitForAdminWatchLeaderChange(t *testing.T, leaders <-chan consensus.NodeID, previous, want consensus.NodeID) consensus.NodeID {
	t.Helper()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for {
		select {
		case leader := <-leaders:
			if leader == want {
				return leader
			}
			if leader != previous {
				t.Fatalf("watch forwarded to unexpected System leader %d, previous=%d expected=%d", leader, previous, want)
			}
		case <-timer.C:
			t.Fatal("timed out waiting for WatchInferenceAttempts to route to the new System leader")
			return 0
		}
	}
}

func startAdminLeaderReadGroups(t *testing.T) (map[consensus.NodeID]*consensus.MultiGroup, consensus.NodeID, consensus.NodeID) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	peers := []consensus.NodeID{1, 2, 3}
	factory := consensus.StateMachineFactoryFunc{
		System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() },
		Partition: func(uint32) consensus.StateMachine {
			return consensus.StateMachineFunc(func(context.Context, consensus.ApplyContext, consensus.RaftCommand) error { return nil })
		},
	}
	groups, err := consensustestutil.StartInMemoryMultiGroupCluster(ctx, consensus.MultiGroupOptions{
		PeerNodeIDs: peers, PartitionCount: 1, StateMachines: factory, ElectionTick: 5, HeartbeatTick: 1, DeferPartitionGroups: true,
	})
	if err != nil {
		t.Fatalf("start in-memory Raft cluster: %v", err)
	}
	t.Cleanup(func() {
		for _, group := range groups {
			group.Stop()
		}
	})
	var leader consensus.NodeID
	if err := consensus.TickUntil(ctx, 10*time.Millisecond, func() {
		for _, group := range groups {
			group.Tick()
		}
	}, func() bool {
		counts := map[consensus.NodeID]int{}
		for _, group := range groups {
			if system, ok := group.Group(consensus.SystemGroupID); ok {
				if candidate := system.Leader(); candidate != 0 {
					counts[candidate]++
				}
			}
		}
		for candidate, count := range counts {
			if count >= 2 {
				leader = candidate
				return true
			}
		}
		return false
	}); err != nil {
		t.Fatalf("System leader not elected: %v", err)
	}
	for nodeID := range groups {
		if nodeID != leader {
			return groups, leader, nodeID
		}
	}
	t.Fatal("no System follower found")
	return nil, 0, 0
}

type adminEmbeddingCatalogReadBackend struct {
	clusterpb.UnimplementedClusterBackendServiceServer
	mu         sync.Mutex
	operations []clusterpb.EmbeddingCatalogReadOperation
	principals []string
	sessions   []string
}

func (s *adminEmbeddingCatalogReadBackend) ReadEmbeddingCatalog(_ context.Context, req *clusterpb.ReadEmbeddingCatalogRequest) (*clusterpb.ReadEmbeddingCatalogResponse, error) {
	s.mu.Lock()
	s.operations = append(s.operations, req.GetOperation())
	s.principals = append(s.principals, req.GetPrincipalId())
	s.sessions = append(s.sessions, req.GetAuthSessionId())
	s.mu.Unlock()
	item := &adminv1.EmbeddingType{EmbeddingTypeId: "type-from-system-leader"}
	var response proto.Message
	switch req.GetOperation() {
	case clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_GET:
		response = &adminv1.GetEmbeddingTypeResponse{EmbeddingType: item}
	case clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_LIST:
		response = &adminv1.ListEmbeddingTypesResponse{EmbeddingTypes: []*adminv1.EmbeddingType{item}}
	default:
		return nil, status.Error(codes.InvalidArgument, "unexpected embedding catalog operation")
	}
	payload, err := proto.Marshal(response)
	if err != nil {
		return nil, status.Error(codes.Internal, "marshal embedding catalog test response")
	}
	return &clusterpb.ReadEmbeddingCatalogResponse{Payload: payload}, nil
}

func (s *adminEmbeddingCatalogReadBackend) takeOperations() []clusterpb.EmbeddingCatalogReadOperation {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]clusterpb.EmbeddingCatalogReadOperation(nil), s.operations...)
}

func (s *adminEmbeddingCatalogReadBackend) takeCallers() ([]string, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.principals...), append([]string(nil), s.sessions...)
}

func TestPublicEmbeddingTypeGetAndListFollowerIngressForwardToSystemLeader(t *testing.T) {
	groups, leader, follower := startAdminLeaderReadGroups(t)
	leaderServer := grpc.NewServer()
	backendServer := &adminEmbeddingCatalogReadBackend{}
	clusterpb.RegisterClusterBackendServiceServer(leaderServer, backendServer)
	backendListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen System leader backend: %v", err)
	}
	go func() { _ = leaderServer.Serve(backendListener) }()
	t.Cleanup(func() {
		leaderServer.Stop()
		_ = backendListener.Close()
	})

	ctx := context.Background()
	localNode := fmt.Sprintf("node_%d", follower)
	manager, err := clustering.NewManager(ctx, clustering.Options{
		DataDir: t.TempDir(), NodeName: fmt.Sprintf("node-%d", follower), ClusterName: "dev",
		BackendAdvertiseAddr: "127.0.0.1:9095", RaftMode: true, RaftLocalNodeID: uint64(follower), RaftNodeCount: 3,
	}, nil)
	if err != nil {
		t.Fatalf("new follower cluster manager: %v", err)
	}
	metadata := consensus.SystemMetadata{
		ClusterID: "cluster_leader_routing_test", ClusterName: "dev", NodeCount: 3, PartitionCount: 1, ReplicaFactor: 3,
		Nodes: map[string]consensus.SystemNode{}, Placement: map[uint32]consensus.PartitionPlacement{},
	}
	for id := consensus.NodeID(1); id <= 3; id++ {
		nodeID := fmt.Sprintf("node_%d", id)
		backendAddress := backendListener.Addr().String()
		if id == follower {
			backendAddress = "127.0.0.1:9095"
		}
		metadata.Nodes[nodeID] = consensus.SystemNode{
			NodeID: nodeID, RaftNodeID: uint64(id), NodeName: fmt.Sprintf("node-%d", id),
			BackendAdvertiseAddr: backendAddress,
		}
	}
	if err := manager.ApplySystemMetadata(ctx, metadata, follower); err != nil {
		t.Fatalf("apply System metadata: %v", err)
	}
	if err := manager.MarkPartitionGroupsStarted(1, 1); err != nil {
		t.Fatalf("mark partition groups started: %v", err)
	}
	if manager.Identity().NodeID != localNode {
		t.Fatalf("manager local node id=%q, want %q", manager.Identity().NodeID, localNode)
	}

	var sessionValidations int
	service := NewAdminInferenceService(nil, nil, fakeAuthorizer{allowed: true}).WithEmbeddingTypeCatalog(catalogservice.NewModule())
	service.WithEmbeddingCatalogRaft(
		manager, groups[follower], []string{backendListener.Addr().String(), backendListener.Addr().String(), backendListener.Addr().String()}, backend.Client{AuthToken: "test-only-backend-token"},
		func(_ context.Context, caller daemonauth.Principal) error {
			sessionValidations++
			if caller.PrincipalID != "operator-1" || caller.AuthSessionID != "session-1" {
				return status.Error(codes.Unauthenticated, "invalid test session")
			}
			return nil
		},
	)
	route, err := service.embeddingCatalogRaft.route()
	if err != nil || route.local == route.state.Leader || route.state.Leader != leader {
		t.Fatalf("unexpected embedding catalog follower route: route=%+v err=%v expected leader=%d follower=%d", route, err, leader, follower)
	}
	principal := daemonauth.Principal{Kind: daemonauth.PrincipalKindHuman, PrincipalID: "operator-1", AuthSessionID: "session-1"}
	conn := startAdminPublicGRPCClient(t, principal, nil, func(server *grpc.Server) {
		adminv1.RegisterAdminEmbeddingTypeServiceServer(server, service)
	}, false)
	api := adminv1.NewAdminEmbeddingTypeServiceClient(conn)
	got, err := api.GetEmbeddingType(context.Background(), &adminv1.GetEmbeddingTypeRequest{EmbeddingTypeId: "type-1"})
	if err != nil {
		t.Fatalf("public GetEmbeddingType through follower ingress: %v; backend operations=%v session validations=%d", err, backendServer.takeOperations(), sessionValidations)
	}
	if got.GetEmbeddingType().GetEmbeddingTypeId() != "type-from-system-leader" {
		t.Fatalf("GetEmbeddingType returned %q", got.GetEmbeddingType().GetEmbeddingTypeId())
	}
	listed, err := api.ListEmbeddingTypes(context.Background(), &adminv1.ListEmbeddingTypesRequest{})
	if err != nil {
		t.Fatalf("public ListEmbeddingTypes through follower ingress: %v", err)
	}
	if len(listed.GetEmbeddingTypes()) != 1 || listed.GetEmbeddingTypes()[0].GetEmbeddingTypeId() != "type-from-system-leader" {
		t.Fatalf("ListEmbeddingTypes returned %#v", listed.GetEmbeddingTypes())
	}
	wantOps := []clusterpb.EmbeddingCatalogReadOperation{
		clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_GET,
		clusterpb.EmbeddingCatalogReadOperation_EMBEDDING_CATALOG_READ_OPERATION_LIST,
	}
	if gotOps := backendServer.takeOperations(); !reflect.DeepEqual(gotOps, wantOps) {
		t.Fatalf("System leader operations=%v, want %v", gotOps, wantOps)
	}
	principals, sessions := backendServer.takeCallers()
	if !reflect.DeepEqual(principals, []string{"operator-1", "operator-1"}) || !reflect.DeepEqual(sessions, []string{"session-1", "session-1"}) {
		t.Fatalf("forwarded caller context principals=%v sessions=%v", principals, sessions)
	}
	if sessionValidations != 2 {
		t.Fatalf("source session validated %d times, want 2", sessionValidations)
	}
	if manager.ClientForwardingClusterID() != metadata.ClusterID || leader == follower {
		t.Fatalf("unexpected follower routing topology: leader=%d follower=%d", leader, follower)
	}
}
