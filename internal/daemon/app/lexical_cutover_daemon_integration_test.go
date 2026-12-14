package app

import (
	"context"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	schemacompile "github.com/myceldb/mycel/internal/schema/compile"
	schemadsl "github.com/myceldb/mycel/internal/schema/dsl"
	lexicalcutover "github.com/myceldb/mycel/internal/search/lexical/cutover"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/structpb"
)

const lexicalCutoverDaemonPassword = "lexical-cutover-daemon-fixture-password"

func TestNativeLexicalAuthoritySurvivesRealDaemonRestartAndRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	daemon := newLexicalCutoverDaemon(t)
	daemon.start(t)
	daemon.waitReady(t, ctx)
	authCtx, principalID := daemon.login(t, ctx)

	report := provisionLexicalCutoverScope(t, ctx, daemon.conn, authCtx, principalID, "restart", nil, nil, nil, "")
	mailbox, err := lexicalcutover.NewOperatorMailbox(daemon.dataDir)
	if err != nil {
		t.Fatal(err)
	}
	promoted, err := mailbox.Submit(ctx, lexicalcutover.OperatorRequest{Version: lexicalcutover.OperatorProtocolVersion, RequestID: uuid.NewString(), Action: lexicalcutover.OperatorActionPromote, ExpectedRevision: 1, Equivalence: &report})
	if err != nil {
		t.Fatal(err)
	}
	if !promoted.Succeeded || promoted.State.Authority != lexicalcutover.AuthorityNative || promoted.State.Revision != 2 {
		t.Fatalf("promotion response=%+v", promoted)
	}

	daemon.stop(t)
	daemon.start(t)
	daemon.waitReady(t, ctx)
	recovered, err := mailbox.Submit(ctx, lexicalcutover.OperatorRequest{Version: lexicalcutover.OperatorProtocolVersion, RequestID: uuid.NewString(), Action: lexicalcutover.OperatorActionPromote, ExpectedRevision: 1, Equivalence: &report})
	if err != nil {
		t.Fatal(err)
	}
	if !recovered.Succeeded || recovered.State.Authority != lexicalcutover.AuthorityNative || recovered.State.Revision != 2 {
		t.Fatalf("recovered promotion response=%+v", recovered)
	}
	rolledBack, err := mailbox.Submit(ctx, lexicalcutover.OperatorRequest{Version: lexicalcutover.OperatorProtocolVersion, RequestID: uuid.NewString(), Action: lexicalcutover.OperatorActionRollback, ExpectedRevision: 2})
	if err != nil {
		t.Fatal(err)
	}
	if !rolledBack.Succeeded || rolledBack.State.Authority != lexicalcutover.AuthorityLegacy || rolledBack.State.Revision != 3 || rolledBack.CatchupDigest == "" {
		t.Fatalf("rollback response=%+v", rolledBack)
	}
}

func TestThreeDaemonLexicalCutoverPromotesAcrossLeaderChangeAndRollsBack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cluster := newOutcomeDaemonCluster(t)
	for _, daemon := range cluster {
		daemon.start(t)
	}
	for _, daemon := range cluster {
		daemon.waitReady(t, ctx)
	}
	nodeAuth := make([]context.Context, len(cluster))
	nodePrincipals := make([]string, len(cluster))
	for index, daemon := range cluster {
		nodeAuth[index], nodePrincipals[index] = loginLexicalCutoverCluster(t, ctx, daemon)
	}
	bootstrapCtx := nodeAuth[0]
	graphLeader, err := cluster[0].graphLeader(bootstrapCtx)
	if err != nil || graphLeader <= 0 || graphLeader > len(cluster) {
		t.Fatalf("resolve graph leader: leader=%d err=%v", graphLeader, err)
	}
	authCtx, principalID := nodeAuth[graphLeader-1], nodePrincipals[graphLeader-1]
	groups, err := cluster[0].groupStatuses(bootstrapCtx)
	if err != nil {
		t.Fatal(err)
	}
	systemLeader := int(groups[string(consensus.SystemGroupID)].GetLeaderNodeId())
	if systemLeader <= 0 || systemLeader > len(cluster) {
		t.Fatalf("system leader=%d", systemLeader)
	}
	versionCtx, versionPrincipalID := nodeAuth[systemLeader-1], nodePrincipals[systemLeader-1]
	report := provisionLexicalCutoverScope(t, ctx, cluster[graphLeader-1].conn, authCtx, principalID, "distributed", nil, cluster[systemLeader-1].conn, versionCtx, versionPrincipalID)
	mailbox, err := lexicalcutover.NewOperatorMailbox(outcomeDaemonDataDir(t, cluster[0]))
	if err != nil {
		t.Fatal(err)
	}
	promoted, err := mailbox.Submit(ctx, lexicalcutover.OperatorRequest{Version: lexicalcutover.OperatorProtocolVersion, RequestID: uuid.NewString(), Action: lexicalcutover.OperatorActionPromote, ExpectedRevision: 1, Equivalence: &report})
	if err != nil {
		t.Fatal(err)
	}
	if !promoted.Succeeded || promoted.State.Authority != lexicalcutover.AuthorityNative || promoted.State.Revision != 2 {
		t.Fatalf("distributed promotion response=%+v", promoted)
	}

	leader := waitLexicalCutoverSystemLeader(t, ctx, cluster, nodeAuth, 0)
	cluster[leader-1].stop(t)
	newLeader := waitLexicalCutoverSystemLeader(t, ctx, cluster, nodeAuth, leader)
	if newLeader == leader {
		t.Fatalf("system leader did not change from %d", leader)
	}
	cluster[leader-1].start(t)
	cluster[leader-1].waitReady(t, ctx)
	nodeAuth[leader-1], nodePrincipals[leader-1] = loginLexicalCutoverCluster(t, ctx, cluster[leader-1])
	waitLexicalCutoverStableLeaders(t, ctx, cluster, nodeAuth)

	coordinator := newLeader - 1
	rollbackMailbox, err := lexicalcutover.NewOperatorMailbox(outcomeDaemonDataDir(t, cluster[coordinator]))
	if err != nil {
		t.Fatal(err)
	}
	var rolledBack lexicalcutover.OperatorResponse
	for attempt := 0; attempt < 5; attempt++ {
		rolledBack, err = rollbackMailbox.Submit(ctx, lexicalcutover.OperatorRequest{Version: lexicalcutover.OperatorProtocolVersion, RequestID: uuid.NewString(), Action: lexicalcutover.OperatorActionRollback, ExpectedRevision: 2})
		if err == nil && rolledBack.Succeeded {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	if !rolledBack.Succeeded || rolledBack.State.Authority != lexicalcutover.AuthorityLegacy || rolledBack.State.Revision != 3 || rolledBack.CatchupDigest == "" {
		t.Fatalf("distributed rollback response=%+v", rolledBack)
	}
	for _, daemon := range cluster {
		localMailbox, err := lexicalcutover.NewOperatorMailbox(outcomeDaemonDataDir(t, daemon))
		if err != nil {
			t.Fatal(err)
		}
		confirmed, err := localMailbox.Submit(ctx, lexicalcutover.OperatorRequest{Version: lexicalcutover.OperatorProtocolVersion, RequestID: uuid.NewString(), Action: lexicalcutover.OperatorActionRollback, ExpectedRevision: 2})
		if err != nil {
			t.Fatal(err)
		}
		if !confirmed.Succeeded || confirmed.State.Authority != lexicalcutover.AuthorityLegacy || confirmed.State.Revision != 3 {
			t.Fatalf("replica rollback confirmation=%+v", confirmed)
		}
	}
}

func TestLexicalCutoverDaemonProcess(t *testing.T) {
	if os.Getenv("MYCEL_LEXICAL_CUTOVER_TEST_CHILD") != "1" {
		return
	}
	if code := Run(context.Background()); code != 0 {
		t.Fatalf("test daemon exited %d", code)
	}
}

func loginLexicalCutoverCluster(t *testing.T, ctx context.Context, daemon *outcomeDaemon) (context.Context, string) {
	t.Helper()
	response, err := commonv1.NewAuthServiceClient(daemon.conn).Login(ctx, &commonv1.LoginRequest{Username: "admin", Password: outcomeTestPassword}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatal(err)
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+response.GetAccessToken()), response.GetPrincipal().GetPrincipalId()
}

func outcomeDaemonDataDir(t *testing.T, daemon *outcomeDaemon) string {
	t.Helper()
	for _, value := range daemon.env {
		if strings.HasPrefix(value, "MYCELD_DATA_DIR=") {
			return strings.TrimPrefix(value, "MYCELD_DATA_DIR=")
		}
	}
	t.Fatal("outcome daemon data directory is unavailable")
	return ""
}

func waitLexicalCutoverStableLeaders(t *testing.T, ctx context.Context, cluster []*outcomeDaemon, authContexts []context.Context) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	stable := 0
	for time.Now().Before(deadline) {
		var expectedSystem, expectedPartition uint64
		consistent := true
		for index, daemon := range cluster {
			callCtx, cancel := context.WithTimeout(authContexts[index], time.Second)
			groups, err := daemon.groupStatuses(callCtx)
			cancel()
			if err != nil {
				consistent = false
				break
			}
			systemLeader := groups[string(consensus.SystemGroupID)].GetLeaderNodeId()
			partitionLeader := groups[string(consensus.PartitionGroupID(0))].GetLeaderNodeId()
			if systemLeader == 0 || partitionLeader == 0 {
				consistent = false
				break
			}
			if expectedSystem == 0 {
				expectedSystem, expectedPartition = systemLeader, partitionLeader
			} else if systemLeader != expectedSystem || partitionLeader != expectedPartition {
				consistent = false
				break
			}
		}
		if consistent {
			stable++
			if stable == 3 {
				return
			}
		} else {
			stable = 0
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatal("raft leaders did not stabilize across all lexical cutover daemons")
}

func waitLexicalCutoverSystemLeader(t *testing.T, ctx context.Context, cluster []*outcomeDaemon, authContexts []context.Context, previous int) int {
	t.Helper()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		for _, daemon := range cluster {
			if daemon.done == nil {
				continue
			}
			callCtx, cancel := context.WithTimeout(authContexts[daemon.id-1], time.Second)
			groups, err := daemon.groupStatuses(callCtx)
			cancel()
			if err == nil {
				leader := int(groups[string(consensus.SystemGroupID)].GetLeaderNodeId())
				if leader != 0 && leader != previous && leader <= len(cluster) && cluster[leader-1].done != nil {
					return leader
				}
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
}

type lexicalCutoverDaemon struct {
	addr, health string
	dataDir      string
	logPath      string
	env          []string
	cmd          *exec.Cmd
	done         chan error
	conn         *grpc.ClientConn
}

func newLexicalCutoverDaemon(t *testing.T) *lexicalCutoverDaemon {
	t.Helper()
	grpcListener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	healthListener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		_ = grpcListener.Close()
		t.Fatal(err)
	}
	addr, health := grpcListener.Addr().String(), healthListener.Addr().String()
	_ = grpcListener.Close()
	_ = healthListener.Close()
	root := t.TempDir()
	daemon := &lexicalCutoverDaemon{
		addr: addr, health: health, dataDir: filepath.Join(root, "data"), logPath: filepath.Join(root, "daemon.log"),
		env: []string{
			"MYCEL_LEXICAL_CUTOVER_TEST_CHILD=1", "HOME=" + root, "MYCELD_DATA_DIR=" + filepath.Join(root, "data"), "MYCELD_GRPC_ADDR=" + addr, "MYCELD_HEALTH_ADDR=" + health,
			"MYCELD_NODE_NAME=lexical-cutover-restart", "MYCELD_BOOTSTRAP_ADMIN_USERNAME=admin", "MYCELD_BOOTSTRAP_ADMIN_PASSWORD=" + lexicalCutoverDaemonPassword, "MYCELD_LOG_LEVEL=warn",
		},
	}
	daemon.conn, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		daemon.stop(t)
		_ = daemon.conn.Close()
		if t.Failed() {
			raw, _ := os.ReadFile(daemon.logPath)
			if len(raw) > 12000 {
				raw = raw[len(raw)-12000:]
			}
			t.Logf("lexical cutover fixture daemon: %s", raw)
		}
	})
	return daemon
}

func (d *lexicalCutoverDaemon) start(t *testing.T) {
	t.Helper()
	logFile, err := os.OpenFile(d.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	d.cmd = exec.Command(executable, "-test.run=^TestLexicalCutoverDaemonProcess$")
	d.cmd.Env, d.cmd.Stdout, d.cmd.Stderr = d.env, logFile, logFile
	if err := d.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	d.done = make(chan error, 1)
	go func() { d.done <- d.cmd.Wait() }()
}

func (d *lexicalCutoverDaemon) stop(t *testing.T) {
	t.Helper()
	if d.done == nil {
		return
	}
	if err := d.cmd.Process.Kill(); err != nil {
		t.Errorf("stop lexical cutover daemon: %v", err)
	}
	<-d.done
	d.done = nil
}

func (d *lexicalCutoverDaemon) waitReady(t *testing.T, ctx context.Context) {
	t.Helper()
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: time.Second}
	wait, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	for {
		request, err := http.NewRequestWithContext(wait, http.MethodGet, "http://"+d.health+"/health/ready", nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(request)
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return
			}
		}
		select {
		case <-wait.Done():
			t.Fatalf("lexical cutover daemon did not become ready: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (d *lexicalCutoverDaemon) login(t *testing.T, ctx context.Context) (context.Context, string) {
	t.Helper()
	response, err := commonv1.NewAuthServiceClient(d.conn).Login(ctx, &commonv1.LoginRequest{Username: "admin", Password: lexicalCutoverDaemonPassword}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatal(err)
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+response.GetAccessToken()), response.GetPrincipal().GetPrincipalId()
}

func provisionLexicalCutoverScope(t *testing.T, ctx context.Context, conn *grpc.ClientConn, authCtx context.Context, principalID, suffix string, route func(string) *grpc.ClientConn, versionConn *grpc.ClientConn, versionCtx context.Context, versionPrincipalID string) lexicalcutover.EquivalenceReport {
	t.Helper()
	ownerUsername := "owner-" + suffix
	ownerPassword := lexicalCutoverDaemonPassword + "-" + suffix
	if _, err := adminv1.NewAdminPrincipalServiceClient(conn).CreatePrincipal(authCtx, &adminv1.CreatePrincipalRequest{Username: ownerUsername, Password: &ownerPassword, Type: commonv1.PrincipalType_PRINCIPAL_TYPE_HUMAN, LoginEnabled: true}); err != nil {
		t.Fatal(err)
	}
	spaceResponse, err := adminv1.NewAdminSpaceServiceClient(conn).CreateSpace(authCtx, &adminv1.CreateSpaceRequest{Name: "lexical cutover " + suffix, OwnerUsername: ownerUsername, DefaultDomainKey: "pages", DefaultDomainName: "Pages"})
	if err != nil {
		t.Fatal(err)
	}
	spaceID := spaceResponse.GetSpace().GetSpaceId()
	domainID := spaceResponse.GetDefaultDomainId()
	workConn := conn
	if route != nil {
		workConn = route(spaceID)
	}
	if versionConn == nil {
		versionConn, versionCtx, versionPrincipalID = workConn, authCtx, principalID
	}
	accessScope := &commonv1.AccessScope{Type: commonv1.AccessScopeType_ACCESS_SCOPE_TYPE_DOMAIN, SpaceId: &spaceID, DomainId: &domainID}
	capabilities := []commonv1.Capability{
		commonv1.Capability_CAPABILITY_SPACE_READ, commonv1.Capability_CAPABILITY_DOMAIN_READ,
		commonv1.Capability_CAPABILITY_GRAPH_READ, commonv1.Capability_CAPABILITY_GRAPH_WRITE,
		commonv1.Capability_CAPABILITY_SCHEMA_READ, commonv1.Capability_CAPABILITY_SCHEMA_MANAGE,
		commonv1.Capability_CAPABILITY_ANALYZER_READ, commonv1.Capability_CAPABILITY_ANALYZER_MANAGE,
		commonv1.Capability_CAPABILITY_INDEX_READ, commonv1.Capability_CAPABILITY_INDEX_MANAGE,
	}
	grantCapabilities := func(target *grpc.ClientConn, targetCtx context.Context, targetPrincipalID string) {
		principalClient := adminv1.NewAdminPrincipalServiceClient(target)
		for _, capability := range capabilities {
			if _, err := principalClient.GrantPrincipalCapability(targetCtx, &adminv1.GrantPrincipalCapabilityRequest{PrincipalId: targetPrincipalID, Capability: capability, Scope: accessScope, Reason: "lexical cutover qualification"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	grantCapabilities(workConn, authCtx, principalID)
	if versionConn != workConn || versionPrincipalID != principalID {
		grantCapabilities(versionConn, versionCtx, versionPrincipalID)
	}
	const gwl = `schema "lexical-cutover" version "v1" mode strict
node Page {
  title: string required
}`
	if _, err := clientv1.NewSchemaServiceClient(workConn).PutDomainSchema(authCtx, &clientv1.PutDomainSchemaRequest{DomainId: domainID, Gwl: gwl}); err != nil {
		t.Fatal(err)
	}
	fieldID := lexicalCutoverFieldID(t, domainID, gwl)
	scope := &commonv1.ResourceScope{SpaceId: spaceID, DomainId: domainID}
	analyzers := adminv1.NewAdminAnalyzerServiceClient(workConn)
	analyzer, err := analyzers.CreateAnalyzer(authCtx, &adminv1.CreateAnalyzerRequest{Scope: scope, Key: "cutover-keyword-" + suffix, DisplayName: "Cutover keyword", IdempotencyKey: "cutover-analyzer-" + suffix})
	if err != nil {
		t.Fatal(err)
	}
	pipeline := &adminv1.AnalyzerPipeline{Tokenizer: &adminv1.AnalyzerComponent{Kind: adminv1.AnalyzerComponentKind_ANALYZER_COMPONENT_KIND_TOKENIZER, Implementation: "keyword"}, TokenFilters: []*adminv1.AnalyzerComponent{{Kind: adminv1.AnalyzerComponentKind_ANALYZER_COMPONENT_KIND_TOKEN_FILTER, Implementation: "lowercase"}}, EmitPositions: true}
	analyzerVersion, err := analyzers.CreateAnalyzerVersion(authCtx, &adminv1.CreateAnalyzerVersionRequest{Scope: scope, AnalyzerId: analyzer.GetAnalyzer().GetAnalyzerId(), IndexPipeline: pipeline, SearchPipeline: pipeline, AnalyzerPrecondition: &commonv1.EtagPrecondition{Etag: analyzer.GetAnalyzer().GetEtag()}, IdempotencyKey: "cutover-analyzer-v1-" + suffix})
	if err != nil {
		t.Fatal(err)
	}
	indexes := adminv1.NewAdminIndexServiceClient(workConn)
	index, err := indexes.CreateIndex(authCtx, &adminv1.CreateIndexRequest{Scope: scope, Key: "cutover-native-" + suffix, DisplayName: "Cutover native", Kind: adminv1.IndexKind_INDEX_KIND_LEXICAL, IdempotencyKey: "cutover-index-" + suffix})
	if err != nil {
		t.Fatalf("create lexical index: %v", err)
	}
	lexicalFieldID := uuid.NewString()
	versionID := uuid.NewString()
	versionRequest := &adminv1.CreateIndexVersionRequest{
		Scope: scope, IndexId: index.GetIndex().GetIndexId(), IndexVersionId: versionID, IndexPrecondition: &commonv1.EtagPrecondition{Etag: index.GetIndex().GetEtag()}, IdempotencyKey: "cutover-index-v1-" + suffix,
		Membership:           &adminv1.IndexMembershipDefinition{LexicalProjections: []*adminv1.LexicalDocumentProjection{{ProjectionId: uuid.NewString(), EntityKind: commonv1.EntityKind_ENTITY_KIND_NODE, Fields: []*adminv1.LexicalFieldConfiguration{{LexicalFieldId: lexicalFieldID, SourceFieldId: fieldID, IndexAnalyzerVersionId: analyzerVersion.GetAnalyzerVersion().GetAnalyzerVersionId(), SearchAnalyzerVersionId: analyzerVersion.GetAnalyzerVersion().GetAnalyzerVersionId(), EmitPositions: true}}}}},
		Partitioning:         &adminv1.IndexPartitionDefinition{Mode: adminv1.IndexPartitionMode_INDEX_PARTITION_MODE_SINGLE, MissingValuePolicy: adminv1.MissingPartitionValuePolicy_MISSING_PARTITION_VALUE_POLICY_REJECT},
		LexicalConfiguration: &adminv1.LexicalIndexConfiguration{DefaultRanking: &commonv1.LexicalRankingConfiguration{Algorithm: commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_BM25F, Fields: []*commonv1.LexicalFieldRanking{{LexicalFieldId: lexicalFieldID, Weight: 1}}}},
	}
	versionIndexes := adminv1.NewAdminIndexServiceClient(versionConn)
	var version *adminv1.CreateIndexVersionResponse
	for attempt := 0; attempt < 10; attempt++ {
		version, err = versionIndexes.CreateIndexVersion(versionCtx, versionRequest)
		if err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("create lexical index version: %v", err)
	}
	versionID = version.GetIndexVersion().GetIndexVersionId()
	ready := waitLexicalCutoverVersionReady(t, ctx, versionCtx, versionIndexes, scope, versionID)
	activationRequest := &adminv1.ActivateIndexVersionRequest{Scope: scope, IndexVersionId: versionID, Precondition: &commonv1.EtagPrecondition{Etag: ready.GetEtag()}, IdempotencyKey: "activate-cutover-index-v1-" + suffix}
	var activated *adminv1.ActivateIndexVersionResponse
	for attempt := 0; attempt < 10; attempt++ {
		activated, err = versionIndexes.ActivateIndexVersion(versionCtx, activationRequest)
		if err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("activate lexical index version: %v", err)
	}
	if activated.GetIndexVersion().GetLifecycle() != adminv1.IndexVersionLifecycle_INDEX_VERSION_LIFECYCLE_ACTIVE {
		t.Fatalf("activated version=%+v", activated.GetIndexVersion())
	}
	revision := readLexicalCutoverDaemonRevision(t, authCtx, workConn, spaceID, domainID)
	return lexicalcutover.EquivalenceReport{Version: lexicalcutover.EquivalenceReportVersion, Qualified: true, ComparedQueries: 1, CompleteIndexVersionIDs: []string{versionID}, Scopes: []lexicalcutover.EquivalenceScope{{IndexVersionID: versionID, SpaceID: spaceID, DomainID: domainID, Revision: revision}}, CompletedAt: time.Now().UTC().Format(time.RFC3339)}
}

func lexicalCutoverFieldID(t *testing.T, domainID, source string) string {
	t.Helper()
	parsed, err := schemadsl.Parse(source)
	if err != nil {
		t.Fatal(err)
	}
	parsed.DomainID = graphmodel.DomainID(uuid.MustParse(domainID))
	compiled, err := schemacompile.AssignStableIDs(parsed, nil)
	if err != nil {
		t.Fatal(err)
	}
	return compiled.NodeTypes[0].Properties[0].ID.String()
}

func writeLexicalCutoverDaemonNode(t *testing.T, ctx context.Context, conn *grpc.ClientConn, spaceID, domainID string) {
	t.Helper()
	sessions := clientv1.NewSessionServiceClient(conn)
	transactions := clientv1.NewTransactionServiceClient(conn)
	graphs := clientv1.NewGraphServiceClient(conn)
	opened, err := sessions.OpenSession(ctx, &clientv1.OpenSessionRequest{SpaceId: spaceID, DomainId: domainID})
	if err != nil {
		t.Fatal(err)
	}
	begun, err := transactions.BeginTransaction(ctx, &clientv1.BeginTransactionRequest{SessionId: opened.GetSession().GetSessionId(), Mode: clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE})
	if err != nil {
		t.Fatal(err)
	}
	properties, err := structpb.NewStruct(map[string]any{"title": "restart authority sentinel"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := graphs.CreateNode(ctx, &clientv1.CreateNodeRequest{TransactionId: begun.GetTransaction().GetTransactionId(), Node: &clientv1.NodeCreate{Labels: []string{"Page"}, Properties: properties}}); err != nil {
		t.Fatal(err)
	}
	committed, err := transactions.CommitTransaction(ctx, &clientv1.CommitTransactionRequest{TransactionId: begun.GetTransaction().GetTransactionId()})
	if err != nil {
		t.Fatal(err)
	}
	if committed.GetCommit().GetCommittedRevision() == 0 {
		t.Fatal("graph commit did not publish a revision")
	}
}

func readLexicalCutoverDaemonRevision(t *testing.T, ctx context.Context, conn *grpc.ClientConn, spaceID, domainID string) uint64 {
	t.Helper()
	sessions := clientv1.NewSessionServiceClient(conn)
	transactions := clientv1.NewTransactionServiceClient(conn)
	opened, err := sessions.OpenSession(ctx, &clientv1.OpenSessionRequest{SpaceId: spaceID, DomainId: domainID})
	if err != nil {
		t.Fatal(err)
	}
	begun, err := transactions.BeginTransaction(ctx, &clientv1.BeginTransactionRequest{SessionId: opened.GetSession().GetSessionId(), Mode: clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY})
	if err != nil {
		t.Fatal(err)
	}
	revision := begun.GetTransaction().GetBaseRevision()
	if _, err := transactions.CloseTransaction(ctx, &clientv1.CloseTransactionRequest{TransactionId: begun.GetTransaction().GetTransactionId()}); err != nil {
		t.Fatal(err)
	}
	if revision <= 0 {
		t.Fatalf("read transaction revision=%d", revision)
	}
	return uint64(revision)
}

func waitLexicalCutoverVersionReady(t *testing.T, ctx context.Context, authCtx context.Context, client adminv1.AdminIndexServiceClient, scope *commonv1.ResourceScope, versionID string) *adminv1.IndexVersion {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		response, err := client.GetIndexVersion(authCtx, &adminv1.GetIndexVersionRequest{Scope: scope, IndexVersionId: versionID})
		if err == nil && response.GetIndexVersion().GetReadiness() == commonv1.ResourceReadiness_RESOURCE_READINESS_READY {
			return response.GetIndexVersion()
		}
		select {
		case <-ctx.Done():
			t.Fatalf("native lexical version did not become ready: %v (last error %v)", ctx.Err(), err)
		case <-ticker.C:
		}
	}
}
