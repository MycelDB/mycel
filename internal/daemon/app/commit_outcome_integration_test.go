package app

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	outcomeTestPassword     = "commit-outcome-fixture-password"
	outcomeTestBackendToken = "outcome-fixture-token"
)

func TestCommitOutcomeViaSurvivingDaemon(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	cluster := newOutcomeDaemonCluster(t)
	for i := range cluster {
		cluster[i].start(t)
	}
	cluster[0].waitReady(t, ctx)
	initial := cluster[0].login(t, ctx, "admin")
	response, err := adminv1.NewAdminSpaceServiceClient(cluster[0].conn).CreateSpace(initial, &adminv1.CreateSpaceRequest{
		Name: "commit-outcomes", OwnerUsername: "admin", DefaultDomainKey: "notes", DefaultDomainName: "Notes",
	})
	if err != nil {
		t.Fatal(err)
	}
	space, domain := response.GetSpace().GetSpaceId(), response.GetDefaultDomainId()
	scope := &commonv1.AccessScope{Type: commonv1.AccessScopeType_ACCESS_SCOPE_TYPE_SPACE, SpaceId: &space}
	const graphRead = commonv1.Capability_CAPABILITY_GRAPH_READ
	principals := adminv1.NewAdminPrincipalServiceClient(cluster[0].conn)
	createUser := func(username string) *adminv1.CreatePrincipalResponse {
		t.Helper()
		caps := []commonv1.Capability{commonv1.Capability_CAPABILITY_SPACE_READ, commonv1.Capability_CAPABILITY_DOMAIN_READ, graphRead}
		if username == "writer" {
			caps = append(caps, commonv1.Capability_CAPABILITY_GRAPH_WRITE)
		}
		var grants []*adminv1.InitialPrincipalCapabilityGrant
		for _, cap := range caps {
			grants = append(grants, &adminv1.InitialPrincipalCapabilityGrant{Capability: cap, Scope: scope})
		}
		password := outcomeTestPassword
		res, err := principals.CreatePrincipal(initial, &adminv1.CreatePrincipalRequest{Username: username, Password: &password, Type: commonv1.PrincipalType_PRINCIPAL_TYPE_HUMAN, LoginEnabled: true, CapabilityGrants: grants})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	writer := createUser("writer")
	createUser("reader")
	var readGrantID string
	for _, grant := range writer.GetCapabilityGrants() {
		if grant.GetCapability() == graphRead {
			readGrantID = grant.GetCapabilityGrantId()
		}
	}
	if readGrantID == "" {
		t.Fatal("writer has no graph read grant")
	}
	leader, err := cluster[0].graphLeader(initial)
	if err != nil || leader < 1 || leader > 3 {
		t.Fatalf("initial graph leader = %d, %v", leader, err)
	}
	home := cluster[leader-1]
	home.waitReady(t, ctx)
	homeAdmin := home.login(t, ctx, "admin")
	if got, err := home.graphLeader(homeAdmin); err != nil || got != leader {
		t.Fatalf("home graph leader = %d, %v", got, err)
	}
	homeCtx := home.login(t, ctx, "writer")
	transaction := clientv1.NewTransactionServiceClient(home.conn)
	newAttempt := func(key string) *clientv1.GetCommitOutcomeRequest {
		t.Helper()
		opened, err := clientv1.NewSessionServiceClient(home.conn).OpenSession(homeCtx, &clientv1.OpenSessionRequest{SpaceId: space, DomainId: domain})
		if err != nil {
			t.Fatal(err)
		}
		started, err := transaction.BeginTransaction(homeCtx, &clientv1.BeginTransactionRequest{SessionId: opened.GetSession().GetSessionId(), Mode: clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE, OperationId: uuid.NewString()})
		if err != nil {
			t.Fatal(err)
		}
		tx := started.GetTransaction().GetTransactionId()
		if _, err := clientv1.NewGraphServiceClient(home.conn).CreateNode(homeCtx, &clientv1.CreateNodeRequest{TransactionId: tx, Node: &clientv1.NodeCreate{Labels: []string{"Note"}}}); err != nil {
			t.Fatal(err)
		}
		return &clientv1.GetCommitOutcomeRequest{TransactionId: tx, SpaceId: space, DomainId: domain, IdempotencyKey: key}
	}
	committed, undispatched := newAttempt("committed"), newAttempt("not-dispatched")
	// Inject at the client interceptor boundary: the application sees the
	// same Unavailable whether the real RPC succeeded or was never sent.
	var original *clientv1.TransactionCommit
	calls := 0
	conn, err := grpc.NewClient(home.addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			if method != clientv1.TransactionService_CommitTransaction_FullMethodName {
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			if req.(*clientv1.CommitTransactionRequest).GetIdempotencyKey() == committed.GetIdempotencyKey() {
				calls++
				if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
					return err
				}
				original = reply.(*clientv1.CommitTransactionResponse).GetCommit()
			}
			return status.Error(codes.Unavailable, "fixture: no commit response")
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, req := range []*clientv1.GetCommitOutcomeRequest{committed, undispatched} {
		res, err := clientv1.NewTransactionServiceClient(conn).CommitTransaction(homeCtx, &clientv1.CommitTransactionRequest{TransactionId: req.GetTransactionId(), SpaceId: space, DomainId: domain, IdempotencyKey: req.GetIdempotencyKey()})
		if res != nil || status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "fixture: no commit response" {
			t.Fatalf("ambiguous commit = %v, %v", res, err)
		}
	}
	if calls != 1 || original == nil || original.GetCommittedRevision() != 1 || original.GetOperationCount() != 1 {
		t.Fatal("fixture did not capture precisely one original commit")
	}
	left, right := cluster[leader%3], cluster[(leader+1)%3]
	left.waitReady(t, ctx)
	right.waitReady(t, ctx)
	leftCtx, rightCtx := left.login(t, ctx, "admin"), right.login(t, ctx, "admin")
	home.stop(t)
	replacement := waitOutcomeReplacement(t, left, right, leftCtx, rightCtx, leader)
	follower, followerAdmin := right, rightCtx
	if right.id == replacement {
		follower, followerAdmin = left, leftCtx
	}
	followerCtx := follower.login(t, ctx, "writer")
	api := clientv1.NewTransactionServiceClient(follower.conn)
	before, err := follower.groupStatuses(followerAdmin)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := api.GetTransaction(followerCtx, &clientv1.GetTransactionRequest{TransactionId: committed.GetTransactionId()}); res != nil || status.Code(err) != codes.Unavailable {
		t.Fatalf("GetTransaction with home offline: %v, %v", res, err)
	}
	if res, err := api.GetCommitOutcome(followerCtx, committed); err != nil || res.GetStatus() != clientv1.CommitOutcomeStatus_COMMIT_OUTCOME_STATUS_COMMITTED || !proto.Equal(res.GetCommit(), original) {
		t.Fatalf("committed outcome = %v, %v, want original = %v", res, err, original)
	}
	wrongTx, wrongKey := proto.CloneOf(committed), proto.CloneOf(committed)
	wrongTx.TransactionId, wrongKey.IdempotencyKey = undispatched.TransactionId, "wrong-key"
	for _, req := range []*clientv1.GetCommitOutcomeRequest{undispatched, wrongTx, wrongKey} {
		if res, err := api.GetCommitOutcome(followerCtx, req); err != nil || res.GetStatus() != clientv1.CommitOutcomeStatus_COMMIT_OUTCOME_STATUS_UNKNOWN || res.GetCommit() != nil {
			t.Fatalf("unmatched outcome = %v, %v", res, err)
		}
	}
	if res, err := api.GetCommitOutcome(ctx, committed); res != nil || status.Code(err) != codes.Unauthenticated {
		t.Fatalf("anonymous lookup = %v, %v", res, err)
	}
	readerCtx := follower.login(t, ctx, "reader")
	if res, err := api.GetCommitOutcome(readerCtx, committed); err != nil || res.GetStatus() != clientv1.CommitOutcomeStatus_COMMIT_OUTCOME_STATUS_UNKNOWN || res.GetCommit() != nil {
		t.Fatalf("another principal's outcome = %v, %v", res, err)
	}
	wrongDomain, wrongSpace := proto.CloneOf(committed), proto.CloneOf(committed)
	wrongDomain.DomainId, wrongSpace.SpaceId = uuid.NewString(), uuid.NewString()
	for _, req := range []*clientv1.GetCommitOutcomeRequest{wrongDomain, wrongSpace} {
		if res, err := api.GetCommitOutcome(followerCtx, req); res != nil || status.Code(err) != codes.NotFound {
			t.Fatalf("wrong scope = %v, %v", res, err)
		}
	}
	invalid := proto.CloneOf(committed)
	invalid.IdempotencyKey = strings.Repeat("a", 129)
	if res, err := api.GetCommitOutcome(followerCtx, invalid); res != nil || status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversize key = %v, %v", res, err)
	}
	followerPrincipals := adminv1.NewAdminPrincipalServiceClient(follower.conn)
	principalID := writer.GetPrincipal().GetPrincipalId()
	if _, err := followerPrincipals.RevokePrincipalCapability(followerAdmin, &adminv1.RevokePrincipalCapabilityRequest{PrincipalId: principalID, CapabilityGrantId: readGrantID}); err != nil {
		t.Fatal(err)
	}
	if res, err := api.GetCommitOutcome(followerCtx, committed); res != nil || status.Code(err) != codes.PermissionDenied {
		t.Fatalf("revoked graph access = %v, %v", res, err)
	}
	if _, err := followerPrincipals.GrantPrincipalCapability(followerAdmin, &adminv1.GrantPrincipalCapabilityRequest{PrincipalId: principalID, Capability: graphRead, Scope: scope}); err != nil {
		t.Fatal(err)
	}
	if _, err := commonv1.NewAuthServiceClient(follower.conn).Logout(followerCtx, &commonv1.LogoutRequest{}); err != nil {
		t.Fatal(err)
	}
	if res, err := api.GetCommitOutcome(followerCtx, committed); res != nil || status.Code(err) != codes.Unauthenticated {
		t.Fatalf("revoked auth session lookup = %v, %v", res, err)
	}
	followerCtx = follower.login(t, ctx, "writer")
	if res, err := api.GetCommitOutcome(followerCtx, committed); err != nil || !proto.Equal(res.GetCommit(), original) {
		t.Fatalf("restored access outcome = %v, %v", res, err)
	}
	after, err := follower.groupStatuses(followerAdmin)
	b, a := before[outcomePartitionGroup], after[outcomePartitionGroup]
	if err != nil || calls != 1 || a.GetReadDiagnostics().GetReadIndexSuccesses() <= b.GetReadDiagnostics().GetReadIndexSuccesses() {
		t.Fatalf("outcome calls must use the replica's read barrier without replay: before=%v after=%v calls=%d err=%v", b, a, calls, err)
	}
	// Other subsystems can legitimately append Raft entries during recovery.
	// Check the graph-domain revision directly instead of the shared log.
	opened, err := clientv1.NewSessionServiceClient(follower.conn).OpenSession(followerCtx, &clientv1.OpenSessionRequest{SpaceId: space, DomainId: domain})
	if err != nil {
		t.Fatal(err)
	}
	read, err := api.BeginTransaction(followerCtx, &clientv1.BeginTransactionRequest{SessionId: opened.GetSession().GetSessionId(), Mode: clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY})
	if err != nil || read.GetTransaction().GetBaseRevision() != original.GetCommittedRevision() {
		t.Fatalf("graph revision after lookup = %d, %v", read.GetTransaction().GetBaseRevision(), err)
	}
	// Removing the other voter leaves a replica with the exact local receipt
	// but without quorum. It must return an error, not cached evidence.
	cluster[replacement-1].stop(t)
	bounded, stop := context.WithTimeout(followerCtx, 350*time.Millisecond)
	defer stop()
	if res, err := api.GetCommitOutcome(bounded, committed); res != nil || (status.Code(err) != codes.Unavailable && status.Code(err) != codes.DeadlineExceeded) {
		t.Fatalf("lookup without quorum = %v, %v", res, err)
	}

	// Rejoin the killed home from its original data, still with the first
	// replacement leader offline. The receipt survives real process recovery.
	home.start(t)
	home.waitReady(t, ctx)
	homeCtx = home.login(t, ctx, "writer")
	if res, err := transaction.GetCommitOutcome(homeCtx, committed); err != nil || res.GetStatus() != clientv1.CommitOutcomeStatus_COMMIT_OUTCOME_STATUS_COMMITTED || !proto.Equal(res.GetCommit(), original) {
		t.Fatalf("restarted home outcome = %v, %v", res, err)
	}
}

// This subprocess runs the production server and Raft transport, but only
// when spawned with the isolated fixture environment below.
func TestCommitOutcomeDaemonProcess(t *testing.T) {
	if os.Getenv("MYCEL_OUTCOME_TEST_CHILD") != "1" {
		return
	}
	if code := Run(context.Background()); code != 0 {
		t.Fatalf("test daemon exited %d", code)
	}
}

type outcomeDaemon struct {
	id           int
	addr, health string
	path         string
	env          []string
	cmd          *exec.Cmd
	done         chan error
	conn         *grpc.ClientConn
}

func newOutcomeDaemonCluster(t *testing.T) []*outcomeDaemon {
	t.Helper()
	var listeners []net.Listener
	defer func() {
		for _, listener := range listeners {
			_ = listener.Close()
		}
	}()
	var addrs []string
	for range 6 {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, listener)
		addrs = append(addrs, listener.Addr().String())
	}
	var cluster []*outcomeDaemon
	for i, addr := range addrs[:3] {
		dir, health := t.TempDir(), addrs[i+3]
		d := &outcomeDaemon{id: i + 1, addr: addr, health: health, path: filepath.Join(dir, "daemon.log"), env: []string{
			"MYCEL_OUTCOME_TEST_CHILD=1", "HOME=" + dir, "MYCELD_DATA_DIR=" + filepath.Join(dir, "data"), "MYCELD_GRPC_ADDR=" + addr, "MYCELD_HEALTH_ADDR=" + health,
			"MYCELD_NODE_NAME=" + fmt.Sprintf("outcome-%d", i+1), "MYCELD_CLUSTER_NAME=commit-outcome-fixture", "MYCELD_CLUSTER_BACKEND_ADVERTISE_ADDR=" + addr,
			"MYCELD_CLUSTER_BACKEND_AUTH_TOKEN=" + outcomeTestBackendToken, "MYCELD_CLUSTER_RAFT_NODE_COUNT=3", "MYCELD_CLUSTER_RAFT_REPLICA_FACTOR=3",
			"MYCELD_CLUSTER_RAFT_PARTITION_COUNT=1", "MYCELD_CLUSTER_RAFT_LOCAL_NODE_ID=" + fmt.Sprint(i+1), "MYCELD_CLUSTER_RAFT_NODE_ADDRS=" + strings.Join(addrs[:3], ","),
			"MYCELD_BOOTSTRAP_ADMIN_USERNAME=admin", "MYCELD_BOOTSTRAP_ADMIN_PASSWORD=" + outcomeTestPassword,
			"MYCELD_CLUSTER_RAFT_ELECTION_TICK=10", "MYCELD_LOG_LEVEL=warn",
		}}
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		d.conn = conn
		t.Cleanup(func() {
			d.stop(t)
			_ = d.conn.Close()
			raw, _ := os.ReadFile(d.path)
			if strings.Contains(string(raw), "WARNING: DATA RACE") {
				t.Errorf("race detected in fixture daemon %d: %s", d.id, raw)
			} else if t.Failed() {
				if len(raw) > 6000 {
					raw = raw[len(raw)-6000:]
				}
				t.Logf("fixture daemon %d: %s", d.id, raw)
			}
		})
		cluster = append(cluster, d)
	}
	return cluster
}

func (d *outcomeDaemon) start(t *testing.T) {
	t.Helper()
	log, err := os.OpenFile(d.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	d.cmd = exec.Command(exe, "-test.run=^TestCommitOutcomeDaemonProcess$")
	d.cmd.Env, d.cmd.Stdout, d.cmd.Stderr = d.env, log, log
	if err := d.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	d.done = make(chan error, 1)
	go func(cmd *exec.Cmd, done chan error) { done <- cmd.Wait() }(d.cmd, d.done)
}

func (d *outcomeDaemon) stop(t *testing.T) {
	t.Helper()
	if d.done == nil {
		return
	}
	// Abrupt stop of the owned fixture process; the private data directory
	// remains intact so start can exercise disk recovery at the same address.
	if err := d.cmd.Process.Kill(); err != nil {
		t.Errorf("stop fixture daemon %d: %v", d.id, err)
	}
	<-d.done
	d.done = nil
}

func (d *outcomeDaemon) login(t *testing.T, ctx context.Context, username string) context.Context {
	t.Helper()
	call, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	res, err := commonv1.NewAuthServiceClient(d.conn).Login(call, &commonv1.LoginRequest{Username: username, Password: outcomeTestPassword}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("login on fixture daemon %d: %v", d.id, err)
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+res.GetAccessToken())
}

func (d *outcomeDaemon) waitReady(t *testing.T, ctx context.Context) {
	t.Helper()
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: time.Second}
	wait, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	for {
		req, err := http.NewRequestWithContext(wait, http.MethodGet, "http://"+d.health+"/health/ready", nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := client.Do(req)
		if err == nil {
			_ = res.Body.Close()
			if res.StatusCode == http.StatusOK {
				return
			}
		}
		select {
		case <-wait.Done():
			t.Fatalf("daemon %d did not become ready: %v", d.id, err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

const outcomePartitionGroup = "space-partition-0"

func (d *outcomeDaemon) graphLeader(ctx context.Context) (int, error) {
	groups, err := d.groupStatuses(ctx)
	return int(groups[outcomePartitionGroup].GetLeaderNodeId()), err
}

func (d *outcomeDaemon) groupStatuses(ctx context.Context) (map[string]*adminv1.RaftGroupStatus, error) {
	res, err := adminv1.NewAdminClusterServiceClient(d.conn).ListRaftGroups(ctx, &adminv1.ListRaftGroupsRequest{})
	groups := make(map[string]*adminv1.RaftGroupStatus)
	for _, group := range res.GetGroups() {
		groups[group.GetGroupId()] = group
	}
	return groups, err
}

func waitOutcomeReplacement(t *testing.T, left, right *outcomeDaemon, leftCtx, rightCtx context.Context, old int) int {
	t.Helper()
	leftCtx, leftCancel := context.WithTimeout(leftCtx, 10*time.Second)
	defer leftCancel()
	rightCtx, rightCancel := context.WithTimeout(rightCtx, 10*time.Second)
	defer rightCancel()
	for {
		a, errA := left.groupStatuses(leftCtx)
		b, errB := right.groupStatuses(rightCtx)
		if errA == nil && errB == nil {
			graphLeader := int(a[outcomePartitionGroup].GetLeaderNodeId())
			systemLeader := int(a["system"].GetLeaderNodeId())
			isSurvivor := func(id int) bool { return id != old && (id == left.id || id == right.id) }
			if isSurvivor(graphLeader) && isSurvivor(systemLeader) &&
				graphLeader == int(b[outcomePartitionGroup].GetLeaderNodeId()) && systemLeader == int(b["system"].GetLeaderNodeId()) {
				return graphLeader
			}
		}
		select {
		case <-leftCtx.Done():
			t.Fatalf("surviving daemons did not agree on their leaders: %v, %v", errA, errB)
		case <-time.After(40 * time.Millisecond):
		}
	}
}
