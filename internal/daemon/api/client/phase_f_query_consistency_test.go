package client

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	clusterbackend "github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/clustering/model"
	"github.com/myceldb/mycel/internal/clustering/routing"
	"github.com/myceldb/mycel/internal/daemon/auth"
	"github.com/myceldb/mycel/internal/daemon/config"
	daemonruntime "github.com/myceldb/mycel/internal/daemon/runtime"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	daegraph "github.com/myceldb/mycel/internal/graph/service"
	"github.com/myceldb/mycel/internal/identity/model"
	daemonsession "github.com/myceldb/mycel/internal/session/service"
	domainspace "github.com/myceldb/mycel/internal/space/model"
	daemonspace "github.com/myceldb/mycel/internal/space/service"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func TestGraphWriteTransactionThroughNonLeaderIngressRoutesSessionToPartitionLeader(t *testing.T) {
	cluster := newPhaseFQueryCluster(t)
	defer cluster.stop()

	leader, userID, spaceID, domainID := cluster.createSpaceOnPartitionLeader(t)
	ingress := cluster.nodeOtherThan(leader.id)
	ctx := auth.ContextWithPrincipal(cluster.ctx, auth.Principal{Kind: auth.PrincipalKindHuman, PrincipalID: userID, Username: "raft-write-routing-user"})

	opened, err := ingress.sessionsAPI.OpenSession(ctx, &clientv1.OpenSessionRequest{SpaceId: spaceID, DomainId: domainID})
	if err != nil {
		t.Fatalf("OpenSession(non-leader ingress) error = %v", err)
	}
	sessionID := opened.GetSession().GetSessionId()
	sessionHome, ok, err := routing.ParseSessionHomeNode(sessionID)
	if err != nil || !ok {
		t.Fatalf("ParseSessionHomeNode(%q)=(%d,%v,%v), want routed session", sessionID, sessionHome, ok, err)
	}
	if sessionHome != leader.id {
		t.Fatalf("OpenSession routed session home=%d, want graph partition leader %d", sessionHome, leader.id)
	}

	writeTx, err := ingress.transactionsAPI.BeginTransaction(ctx, &clientv1.BeginTransactionRequest{SessionId: sessionID, Mode: clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE})
	if err != nil {
		t.Fatalf("BeginTransaction(non-leader ingress) error = %v", err)
	}
	txID := writeTx.GetTransaction().GetTransactionId()
	txHome, ok, err := routing.ParseTransactionHomeNode(txID)
	if err != nil || !ok {
		t.Fatalf("ParseTransactionHomeNode(%q)=(%d,%v,%v), want routed transaction", txID, txHome, ok, err)
	}
	if txHome != leader.id {
		t.Fatalf("BeginTransaction routed tx home=%d, want graph partition leader %d", txHome, leader.id)
	}

	parent, err := ingress.graphsAPI.CreateNode(ctx, &clientv1.CreateNodeRequest{TransactionId: txID, Node: &clientv1.NodeCreate{NodeId: ptr(uuid.NewString()), Labels: []string{"Folder"}, Properties: mustStruct(t, map[string]any{"name": "parent"})}})
	if err != nil {
		t.Fatalf("CreateNode(parent) via non-leader ingress error = %v", err)
	}
	child, err := ingress.graphsAPI.CreateNode(ctx, &clientv1.CreateNodeRequest{TransactionId: txID, Node: &clientv1.NodeCreate{NodeId: ptr(uuid.NewString()), Labels: []string{"Note"}, Properties: mustStruct(t, map[string]any{"name": "child"})}})
	if err != nil {
		t.Fatalf("CreateNode(child) via non-leader ingress error = %v", err)
	}
	sibling, err := ingress.graphsAPI.UpsertNode(ctx, &clientv1.UpsertNodeRequest{TransactionId: txID, Node: &clientv1.NodeCreate{NodeId: ptr(uuid.NewString()), Labels: []string{"Note"}, Properties: mustStruct(t, map[string]any{"name": "sibling"})}})
	if err != nil {
		t.Fatalf("UpsertNode(sibling) via non-leader ingress error = %v", err)
	}
	if _, err := ingress.graphsAPI.UpdateNode(ctx, &clientv1.UpdateNodeRequest{TransactionId: txID, Node: &clientv1.Node{NodeId: parent.GetNode().GetNodeId(), Labels: []string{"Folder", "Updated"}}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"labels"}}}); err != nil {
		t.Fatalf("UpdateNode via non-leader ingress error = %v", err)
	}
	link, err := ingress.graphsAPI.CreateEdge(ctx, &clientv1.CreateEdgeRequest{TransactionId: txID, Edge: &clientv1.EdgeCreate{FromNodeId: parent.GetNode().GetNodeId(), ToNodeId: child.GetNode().GetNodeId(), Labels: []string{"related"}, Properties: mustStruct(t, map[string]any{"kind": "initial"})}})
	if err != nil {
		t.Fatalf("CreateEdge via non-leader ingress error = %v", err)
	}
	if _, err := ingress.graphsAPI.UpdateEdge(ctx, &clientv1.UpdateEdgeRequest{TransactionId: txID, Edge: &clientv1.Edge{EdgeId: link.GetEdge().GetEdgeId(), Properties: mustStruct(t, map[string]any{"kind": "updated"})}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"properties"}}}); err != nil {
		t.Fatalf("UpdateEdge via non-leader ingress error = %v", err)
	}
	if _, err := ingress.graphsAPI.DeleteEdge(ctx, &clientv1.DeleteEdgeRequest{TransactionId: txID, EdgeId: link.GetEdge().GetEdgeId()}); err != nil {
		t.Fatalf("DeleteEdge via non-leader ingress error = %v", err)
	}
	if _, err := ingress.graphsAPI.MoveSubtree(ctx, &clientv1.MoveSubtreeRequest{TransactionId: txID, NodeId: child.GetNode().GetNodeId(), NewParentNodeId: parent.GetNode().GetNodeId()}); err != nil {
		t.Fatalf("MoveSubtree(child) via non-leader ingress error = %v", err)
	}
	if _, err := ingress.graphsAPI.MoveSubtree(ctx, &clientv1.MoveSubtreeRequest{TransactionId: txID, NodeId: sibling.GetNode().GetNodeId(), NewParentNodeId: parent.GetNode().GetNodeId()}); err != nil {
		t.Fatalf("MoveSubtree(sibling) via non-leader ingress error = %v", err)
	}
	if _, err := ingress.graphsAPI.ReorderChildren(ctx, &clientv1.ReorderChildrenRequest{TransactionId: txID, ParentNodeId: parent.GetNode().GetNodeId(), ChildNodeIds: []string{sibling.GetNode().GetNodeId(), child.GetNode().GetNodeId()}}); err != nil {
		t.Fatalf("ReorderChildren via non-leader ingress error = %v", err)
	}
	if _, err := ingress.transactionsAPI.CommitTransaction(ctx, &clientv1.CommitTransactionRequest{TransactionId: txID}); err != nil {
		t.Fatalf("CommitTransaction via non-leader ingress error = %v", err)
	}

	batchTx, err := ingress.transactionsAPI.BeginTransaction(ctx, &clientv1.BeginTransactionRequest{SessionId: sessionID, Mode: clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE})
	if err != nil {
		t.Fatalf("BeginTransaction(batch) via non-leader ingress error = %v", err)
	}
	batchNodeID := uuid.NewString()
	if _, err := ingress.graphsAPI.ApplyGraphOperations(ctx, &clientv1.ApplyGraphOperationsRequest{TransactionId: batchTx.GetTransaction().GetTransactionId(), Operations: []*clientv1.GraphOperation{
		{Operation: &clientv1.GraphOperation_CreateNode{CreateNode: &clientv1.NodeCreate{NodeId: &batchNodeID, Labels: []string{"Batch"}, Properties: mustStruct(t, map[string]any{"name": "batch"})}}},
		{Operation: &clientv1.GraphOperation_UpdateNode{UpdateNode: &clientv1.NodeUpdate{Node: &clientv1.Node{NodeId: batchNodeID, Labels: []string{"Batch", "Updated"}}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"labels"}}}}},
	}}); err != nil {
		t.Fatalf("ApplyGraphOperations via non-leader ingress error = %v", err)
	}
	if _, err := ingress.transactionsAPI.CommitTransaction(ctx, &clientv1.CommitTransactionRequest{TransactionId: batchTx.GetTransaction().GetTransactionId()}); err != nil {
		t.Fatalf("CommitTransaction(batch) via non-leader ingress error = %v", err)
	}

	readTx, err := ingress.transactionsAPI.BeginTransaction(ctx, &clientv1.BeginTransactionRequest{SessionId: sessionID, Mode: clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY})
	if err != nil {
		t.Fatalf("BeginTransaction(read) via non-leader ingress error = %v", err)
	}
	got, err := ingress.graphsAPI.GetNode(ctx, &clientv1.GetNodeRequest{TransactionId: readTx.GetTransaction().GetTransactionId(), NodeId: batchNodeID})
	if err != nil {
		t.Fatalf("GetNode(batch) via non-leader ingress error = %v", err)
	}
	if got.GetNode().GetNodeId() != batchNodeID {
		t.Fatalf("GetNode(batch)=%q, want %q", got.GetNode().GetNodeId(), batchNodeID)
	}
	if diag := ingress.router.Diagnostics(); diag.ForwardSuccesses == 0 || diag.ForwardFailures != 0 {
		t.Fatalf("ingress router diagnostics after write routing = %#v", diag)
	}
}

func TestPhaseFPublicGraphAndQueryReadsRouteFromSystemLeaderToSpaceLeader(t *testing.T) {
	cluster := newPhaseFQueryCluster(t)
	defer cluster.stop()

	home, userID, spaceID, domainID := cluster.createSpaceOnPartitionLeader(t)
	systemLeader := cluster.systemLeader(t)
	if systemLeader == home.id {
		candidate := cluster.nodeOtherThan(home.id)
		system, ok := candidate.groups.Group(consensus.SystemGroupID)
		if !ok || system == nil {
			t.Fatalf("System group missing on candidate node %d", candidate.id)
		}
		if err := system.Campaign(cluster.ctx); err != nil {
			t.Fatalf("campaign System leader node %d: %v", candidate.id, err)
		}
		systemLeader = cluster.systemLeaderOtherThan(t, home.id)
	}
	ingress := cluster.nodes[systemLeader]
	partition := cluster.partitionGroup(t, ingress, spaceID)
	if partition.Leader() != home.id || ingress.id == home.id {
		t.Fatalf("leaders not distinct at public ingress: ingress=%d System=%d partition=%d expected partition=%d", ingress.id, systemLeader, partition.Leader(), home.id)
	}
	ctx := auth.ContextWithPrincipal(cluster.ctx, auth.Principal{Kind: auth.PrincipalKindHuman, PrincipalID: userID, Username: "phase-f-routing-user"})
	opened, err := home.sessionsAPI.OpenSession(ctx, &clientv1.OpenSessionRequest{SpaceId: spaceID, DomainId: domainID})
	if err != nil {
		t.Fatalf("OpenSession(space leader) error = %v", err)
	}
	var parent, child *clientv1.CreateNodeResponse
	var edge *clientv1.CreateEdgeResponse
	txID := commitGraphWriteAndBeginRead(t, ctx, home, opened.GetSession().GetSessionId(), func(writeTxID string) {
		var err error
		parent, err = home.graphsAPI.CreateNode(ctx, &clientv1.CreateNodeRequest{TransactionId: writeTxID, Node: &clientv1.NodeCreate{NodeId: ptr(uuid.NewString()), Labels: []string{"Folder"}, Properties: mustStruct(t, map[string]any{"name": "parent"})}})
		if err != nil {
			t.Fatalf("CreateNode(parent) error = %v", err)
		}
		child, err = home.graphsAPI.CreateNode(ctx, &clientv1.CreateNodeRequest{TransactionId: writeTxID, Node: &clientv1.NodeCreate{NodeId: ptr(uuid.NewString()), Labels: []string{"Note"}, Properties: mustStruct(t, map[string]any{"title": "committed"})}})
		if err != nil {
			t.Fatalf("CreateNode(child) error = %v", err)
		}
		edge, err = home.graphsAPI.CreateEdge(ctx, &clientv1.CreateEdgeRequest{TransactionId: writeTxID, Edge: &clientv1.EdgeCreate{FromNodeId: parent.GetNode().GetNodeId(), ToNodeId: child.GetNode().GetNodeId(), Labels: []string{"related"}}})
		if err != nil {
			t.Fatalf("CreateEdge() error = %v", err)
		}
	})

	for id, candidate := range cluster.nodes {
		candidate := candidate
		t.Run(fmt.Sprintf("before_failover_ingress_%d", id), func(t *testing.T) {
			assertPhaseFPublicGraphQueryReads(t, ctx, candidate, txID, parent.GetNode().GetNodeId(), child.GetNode().GetNodeId(), edge.GetEdge().GetEdgeId(), home.id)
		})
	}

	oldLeader := home.id
	spacePartition := phaseFPartitionGroupID(t, spaceID, cluster.partitionCount)
	home.groups.Stop()
	home.backendStop()
	home.backendStop = nil
	newLeader := cluster.leaderForSpace(t, spaceID)
	if newLeader == oldLeader {
		t.Fatalf("space partition leader did not change after node %d stopped", oldLeader)
	}
	newHome, newUserID, newSpaceID, newDomainID := cluster.createSpaceOnLeaderForGroup(t, newLeader, spacePartition)
	newCtx := auth.ContextWithPrincipal(cluster.ctx, auth.Principal{Kind: auth.PrincipalKindHuman, PrincipalID: newUserID, Username: "phase-f-routing-after-failover"})
	newSession, err := newHome.sessionsAPI.OpenSession(newCtx, &clientv1.OpenSessionRequest{SpaceId: newSpaceID, DomainId: newDomainID})
	if err != nil {
		t.Fatalf("OpenSession(after partition failover) error = %v", err)
	}
	var newParent, newChild *clientv1.CreateNodeResponse
	var newEdge *clientv1.CreateEdgeResponse
	newTxID := commitGraphWriteAndBeginRead(t, newCtx, newHome, newSession.GetSession().GetSessionId(), func(writeTxID string) {
		newParent, err = newHome.graphsAPI.CreateNode(newCtx, &clientv1.CreateNodeRequest{TransactionId: writeTxID, Node: &clientv1.NodeCreate{NodeId: ptr(uuid.NewString()), Labels: []string{"Folder"}, Properties: mustStruct(t, map[string]any{"name": "after-failover-parent"})}})
		if err != nil {
			t.Fatalf("CreateNode(after failover parent) error = %v", err)
		}
		newChild, err = newHome.graphsAPI.CreateNode(newCtx, &clientv1.CreateNodeRequest{TransactionId: writeTxID, Node: &clientv1.NodeCreate{NodeId: ptr(uuid.NewString()), Labels: []string{"Note"}, Properties: mustStruct(t, map[string]any{"title": "after-failover"})}})
		if err != nil {
			t.Fatalf("CreateNode(after failover child) error = %v", err)
		}
		newEdge, err = newHome.graphsAPI.CreateEdge(newCtx, &clientv1.CreateEdgeRequest{TransactionId: writeTxID, Edge: &clientv1.EdgeCreate{FromNodeId: newParent.GetNode().GetNodeId(), ToNodeId: newChild.GetNode().GetNodeId(), Labels: []string{"related"}}})
		if err != nil {
			t.Fatalf("CreateEdge(after failover) error = %v", err)
		}
	})
	for id, candidate := range cluster.nodes {
		if id == oldLeader {
			continue
		}
		candidate := candidate
		t.Run(fmt.Sprintf("after_failover_ingress_%d", id), func(t *testing.T) {
			assertPhaseFPublicGraphQueryReads(t, newCtx, candidate, newTxID, newParent.GetNode().GetNodeId(), newChild.GetNode().GetNodeId(), newEdge.GetEdge().GetEdgeId(), newHome.id)
		})
	}
}

func assertPhaseFPublicGraphQueryReads(t *testing.T, ctx context.Context, ingress *phaseFQueryNode, txID, parentID, childID, edgeID string, expectedLeader consensus.NodeID) {
	t.Helper()
	assertLeader := func(metadata *clientv1.ReadMetadata) {
		assertStrongReadMetadata(t, metadata)
		if metadata.GetLeaderNodeId() != uint64(expectedLeader) {
			t.Fatalf("strong read leader=%d, want current partition leader %d", metadata.GetLeaderNodeId(), expectedLeader)
		}
	}
	gotNode, err := ingress.graphsAPI.GetNode(ctx, &clientv1.GetNodeRequest{TransactionId: txID, NodeId: childID})
	if err != nil || gotNode.GetNode().GetNodeId() != childID {
		t.Fatalf("GetNode result=%v err=%v", gotNode, err)
	}
	assertLeader(gotNode.GetReadMetadata())
	listedNodes, err := ingress.graphsAPI.ListNodes(ctx, &clientv1.ListNodesRequest{TransactionId: txID, PageSize: 100})
	if err != nil || len(listedNodes.GetNodes()) != 2 {
		t.Fatalf("ListNodes count=%d err=%v", len(listedNodes.GetNodes()), err)
	}
	assertLeader(listedNodes.GetReadMetadata())
	gotEdge, err := ingress.graphsAPI.GetEdge(ctx, &clientv1.GetEdgeRequest{TransactionId: txID, EdgeId: edgeID})
	if err != nil || gotEdge.GetEdge().GetEdgeId() != edgeID {
		t.Fatalf("GetEdge result=%v err=%v", gotEdge, err)
	}
	assertLeader(gotEdge.GetReadMetadata())
	listedEdges, err := ingress.graphsAPI.ListEdges(ctx, &clientv1.ListEdgesRequest{TransactionId: txID, PageSize: 100})
	if err != nil || len(listedEdges.GetEdges()) != 1 {
		t.Fatalf("ListEdges count=%d err=%v", len(listedEdges.GetEdges()), err)
	}
	assertLeader(listedEdges.GetReadMetadata())
	children, err := ingress.graphsAPI.ListChildren(ctx, &clientv1.ListChildrenRequest{TransactionId: txID, ParentNodeId: parentID})
	if err != nil {
		t.Fatalf("ListChildren() error = %v", err)
	}
	assertLeader(children.GetReadMetadata())
	parent, err := ingress.graphsAPI.GetParent(ctx, &clientv1.GetParentRequest{TransactionId: txID, ChildNodeId: childID})
	if err != nil {
		t.Fatalf("GetParent() error = %v", err)
	}
	assertLeader(parent.GetReadMetadata())
	query, err := ingress.queryAPI.ExecuteQuery(ctx, &clientv1.ExecuteQueryRequest{TransactionId: txID, Query: &clientv1.GraphQuery{Match: &clientv1.GraphPattern{Start: &clientv1.NodePattern{Alias: "n", Labels: []string{"Note"}}}}})
	if err != nil || len(query.GetRows()) != 1 {
		t.Fatalf("ExecuteQuery rows=%v err=%v", query.GetRows(), err)
	}
	assertLeader(query.GetReadMetadata())
	gql, err := ingress.queryAPI.ExecuteGQL(ctx, &clientv1.ExecuteGQLRequest{TransactionId: txID, Query: "MATCH (n:Note) RETURN n.title"})
	if err != nil || gql.GetResult() == nil || len(gql.GetResult().GetRows()) != 1 {
		t.Fatalf("ExecuteGQL result=%v err=%v", gql.GetResult(), err)
	}
	assertLeader(gql.GetReadMetadata())
	script, err := ingress.queryAPI.ExecuteGQLScript(ctx, &clientv1.ExecuteGQLScriptRequest{TransactionId: txID, Script: "MATCH (n:Note) RETURN n.title;", StopOnError: true})
	if err != nil || len(script.GetStatements()) != 1 || !script.GetStatements()[0].GetSuccess() {
		t.Fatalf("ExecuteGQLScript statements=%v err=%v", script.GetStatements(), err)
	}
	assertLeader(script.GetReadMetadata())
	if diagnostics := ingress.router.Diagnostics(); diagnostics.ForwardFailures != 0 || (ingress.id != expectedLeader && diagnostics.ForwardSuccesses < 9) {
		t.Fatalf("public read routing diagnostics=%#v", diagnostics)
	}
}

func TestPhaseFQueryThroughNonHomeIngressRoutesToLeaderStrongRead(t *testing.T) {
	cluster := newPhaseFQueryCluster(t)
	defer cluster.stop()

	home, userID, spaceID, domainID := cluster.createSpaceOnPartitionLeader(t)
	ingress := cluster.nodeOtherThan(home.id)
	ctx := auth.ContextWithPrincipal(cluster.ctx, auth.Principal{Kind: auth.PrincipalKindHuman, PrincipalID: userID, Username: "phase-f4-user"})

	opened, err := home.sessionsAPI.OpenSession(ctx, &clientv1.OpenSessionRequest{SpaceId: spaceID, DomainId: domainID})
	if err != nil {
		t.Fatalf("OpenSession(home leader) error = %v", err)
	}
	properties := mustStruct(t, map[string]any{"title": "fresh", "tags": []any{"phase-f4"}})
	var created *clientv1.CreateNodeResponse
	txID := commitGraphWriteAndBeginRead(t, ctx, home, opened.GetSession().GetSessionId(), func(writeTxID string) {
		var err error
		created, err = home.graphsAPI.CreateNode(ctx, &clientv1.CreateNodeRequest{TransactionId: writeTxID, Node: &clientv1.NodeCreate{Labels: []string{"Note"}, Properties: properties}})
		if err != nil {
			t.Fatalf("CreateNode() error = %v", err)
		}
	})

	query := &clientv1.GraphQuery{Match: &clientv1.GraphPattern{Start: &clientv1.NodePattern{Alias: "n", Labels: []string{"Note"}}}}
	res, err := ingress.queryAPI.ExecuteQuery(ctx, &clientv1.ExecuteQueryRequest{TransactionId: txID, Query: query})
	if err != nil {
		t.Fatalf("ExecuteQuery(non-home ingress) error = %v", err)
	}
	if len(res.GetRows()) != 1 || res.GetRows()[0].GetFields()["n"].GetNode().GetNodeId() != created.GetNode().GetNodeId() {
		t.Fatalf("ExecuteQuery rows=%+v fields=%+v want committed node %s", res.GetRows(), res.GetRows()[0].GetFields(), created.GetNode().GetNodeId())
	}
	assertStrongReadMetadata(t, res.GetReadMetadata())
	if diag := ingress.router.Diagnostics(); diag.ForwardSuccesses == 0 || diag.ForwardFailures != 0 {
		t.Fatalf("ingress route diagnostics=%#v", diag)
	}
	// Discovery follows the transaction home, but the standalone capability
	// must remain absent in Raft and refusal must not touch the Graph group.
	group := cluster.partitionGroup(t, home, spaceID)
	beforeBounded := group.ReadDiagnostics().ReadIndexAttempts
	caps, err := ingress.queryAPI.GetQueryCapabilities(ctx, &clientv1.GetQueryCapabilitiesRequest{TransactionId: txID})
	if err != nil || caps.GetBoundedPredicateNegation() != nil {
		t.Fatalf("Raft bounded capability = %v, %v", caps, err)
	}
	gql := "MATCH (n:Doc) WHERE n.node_id = '" + created.GetNode().GetNodeId() + "' AND NOT n.title = 'archived' RETURN n"
	if result, err := ingress.queryAPI.ExecuteGQL(ctx, &clientv1.ExecuteGQLRequest{TransactionId: txID, Query: gql}); result.GetResult() != nil || status.Code(err) != codes.Unimplemented {
		t.Fatalf("Raft GQL NOT = %v, %v", result, err)
	}
	bounded := boundedQuery(created.GetNode().GetNodeId())
	if result, err := ingress.queryAPI.ExecuteBoundedQuery(ctx, &clientv1.ExecuteBoundedQueryRequest{TransactionId: txID, Query: bounded}); result.GetResult() != nil || status.Code(err) != codes.Unimplemented {
		t.Fatalf("Raft bounded execution = %v, %v", result, err)
	}
	if result, err := ingress.queryAPI.ExplainBoundedQuery(ctx, &clientv1.ExplainBoundedQueryRequest{TransactionId: txID, Query: bounded}); err != nil || result.GetDiagnostics().GetPlanKind() != "rejected" {
		t.Fatalf("Raft bounded explain = %v, %v", result, err)
	}
	if group.ReadDiagnostics().ReadIndexAttempts != beforeBounded {
		t.Fatal("unsupported bounded requests accessed the Graph group")
	}
	gotNode, err := ingress.graphsAPI.GetNode(ctx, &clientv1.GetNodeRequest{TransactionId: txID, NodeId: created.GetNode().GetNodeId()})
	if err != nil {
		t.Fatalf("GetNode(non-home ingress) error = %v", err)
	}
	if gotNode.GetNode().GetNodeId() != created.GetNode().GetNodeId() {
		t.Fatalf("GetNode(non-home ingress)=%#v want %s", gotNode.GetNode(), created.GetNode().GetNodeId())
	}
	assertStrongReadMetadata(t, gotNode.GetReadMetadata())

	metadata, err := ingress.metadataAPI.ListTags(ctx, &clientv1.ListTagsRequest{TransactionId: txID})
	if err != nil {
		t.Fatalf("ListTags(non-home ingress) error = %v", err)
	}
	if len(metadata.GetTags()) != 1 || metadata.GetTags()[0].GetName() != "phase-f4" || metadata.GetTags()[0].GetNodeCount() != 1 {
		t.Fatalf("metadata tags=%#v", metadata.GetTags())
	}
	assertStrongReadMetadata(t, metadata.GetReadMetadata())
	if diag := group.ReadDiagnostics(); diag.ReadIndexAttempts < 3 || diag.ReadIndexSuccesses < 3 || diag.ReadIndexFailures != 0 {
		t.Fatalf("leader read diagnostics after query+metadata=%#v", diag)
	}
}

func TestPhaseFGQLReadWriteTransactionReadsStagedOverlay(t *testing.T) {
	fixture := initDomainPolicyClientAPITest(t, domainPolicyFixtureOptions{})
	querySvc := nativeGQLQueryService(fixture)
	writeTx := fixture.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE)
	if _, err := querySvc.ExecuteGQL(fixture.ctx, &clientv1.ExecuteGQLRequest{TransactionId: writeTx, Query: "INSERT (:Note {title: 'draft'})"}); err != nil {
		t.Fatalf("ExecuteGQL(insert) error = %v", err)
	}
	res, err := querySvc.ExecuteGQL(fixture.ctx, &clientv1.ExecuteGQLRequest{TransactionId: writeTx, Query: "MATCH (n:Note {title: 'draft'}) RETURN n.title"})
	if err != nil {
		t.Fatalf("ExecuteGQL(read overlay) error = %v", err)
	}
	rows := res.GetResult().GetRows()
	if len(rows) != 1 || rows[0].GetFields()["n.title"].GetScalar().GetStringValue() != "draft" {
		t.Fatalf("overlay query rows=%#v", rows)
	}
	if res.GetReadMetadata().GetConsistency() != "overlay" || res.GetReadMetadata().GetStale() {
		t.Fatalf("overlay read metadata=%#v", res.GetReadMetadata())
	}
}

func TestPhaseFCommittedQueryFailsClosedWithoutLeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := initDomainPolicyClientAPITest(t, domainPolicyFixtureOptions{})
	readTx := fixture.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY)
	router := consensus.NewLocalMessageRouter()
	groups, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{NodeID: 1, PeerNodeIDs: []consensus.NodeID{1}, PartitionCount: 4, Transport: consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(nodeID consensus.NodeID) (consensus.MessageSender, bool) { return router, true })}, StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() }, Partition: func(uint32) consensus.StateMachine {
		return daegraph.RaftStateMachine{Module: fixture.graphs, PartitionCount: 4}
	}}, ElectionTick: 50, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("StartMultiGroup() error = %v", err)
	}
	defer groups.Stop()
	fixture.graphs.EnableExperimentalRaft(groups, 4)

	_, err = newQRX8QueryService(fixture, nil).ExecuteQuery(fixture.ctx, &clientv1.ExecuteQueryRequest{TransactionId: readTx, Query: &clientv1.GraphQuery{Match: &clientv1.GraphPattern{Start: &clientv1.NodePattern{Alias: "n"}}}})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("ExecuteQuery(no leader) code=%v err=%v; want Unavailable", status.Code(err), err)
	}
}

func assertStrongReadMetadata(t *testing.T, metadata *clientv1.ReadMetadata) {
	t.Helper()
	if metadata == nil || metadata.GetConsistency() != "strong" || metadata.GetStale() || metadata.GetRaftGroupId() == "" || metadata.GetLeaderNodeId() == 0 || metadata.GetReadIndex() == 0 || metadata.GetAppliedIndex() < metadata.GetReadIndex() || metadata.GetObservedRevision() == 0 {
		t.Fatalf("strong read metadata=%#v", metadata)
	}
}

type phaseFQueryCluster struct {
	ctx            context.Context
	cancel         context.CancelFunc
	partitionCount uint32
	nodes          map[consensus.NodeID]*phaseFQueryNode
	stopTick       chan struct{}
}

type phaseFQueryNode struct {
	id              consensus.NodeID
	spaces          *daemonspace.Module
	sessions        *daemonsession.Module
	graphs          *daegraph.Module
	sessionsAPI     *SessionService
	transactionsAPI *TransactionService
	graphsAPI       *GraphService
	queryAPI        *QueryService
	metadataAPI     *MetadataCatalogService
	router          *BackendClientRequestRouter
	forwarding      *clusterbackend.ForwardingConnPool
	groups          *consensus.MultiGroup
	backendAddr     string
	backendStop     func()
}

func commitGraphWriteAndBeginRead(t *testing.T, ctx context.Context, home *phaseFQueryNode, sessionID string, mutate func(string)) string {
	t.Helper()
	writeTx, err := home.transactionsAPI.BeginTransaction(ctx, &clientv1.BeginTransactionRequest{SessionId: sessionID, Mode: clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE})
	if err != nil {
		t.Fatalf("BeginTransaction(write) error = %v", err)
	}
	mutate(writeTx.GetTransaction().GetTransactionId())
	if _, err := home.transactionsAPI.CommitTransaction(ctx, &clientv1.CommitTransactionRequest{TransactionId: writeTx.GetTransaction().GetTransactionId()}); err != nil {
		t.Fatalf("CommitTransaction() error = %v", err)
	}
	readTx, err := home.transactionsAPI.BeginTransaction(ctx, &clientv1.BeginTransactionRequest{SessionId: sessionID, Mode: clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY})
	if err != nil {
		t.Fatalf("BeginTransaction(read) error = %v", err)
	}
	return readTx.GetTransaction().GetTransactionId()
}

func newPhaseFQueryCluster(t *testing.T) *phaseFQueryCluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	cluster := &phaseFQueryCluster{ctx: ctx, cancel: cancel, partitionCount: 4, nodes: map[consensus.NodeID]*phaseFQueryNode{}, stopTick: make(chan struct{})}
	peers := []consensus.NodeID{1, 2, 3}
	raftRouters := map[consensus.NodeID]*consensus.LocalMessageRouter{1: consensus.NewLocalMessageRouter(), 2: consensus.NewLocalMessageRouter(), 3: consensus.NewLocalMessageRouter()}
	transport := consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(nodeID consensus.NodeID) (consensus.MessageSender, bool) {
		r, ok := raftRouters[nodeID]
		return r, ok
	})}
	for _, id := range peers {
		logger := slog.New(slog.NewTextHandler(ioDiscard{}, nil))
		rt := &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir(), Cluster: config.ClusterConfig{RaftLocalNodeID: int(id), RaftNodeAddrs: []string{"node-a", "node-b", "node-c"}}}, Logger: logger}
		spaces := daemonspace.NewModule()
		if result := spaces.Init(ctx, rt); !result.OK {
			t.Fatalf("init spaces node %d: %v", id, result.Error)
		}
		sessions := daemonsession.NewModule()
		if result := sessions.Init(ctx, rt); !result.OK {
			t.Fatalf("init sessions node %d: %v", id, result.Error)
		}
		graphs := daegraph.NewModule()
		if result := graphs.Init(ctx, rt); !result.OK {
			t.Fatalf("init graphs node %d: %v", id, result.Error)
		}
		n := &phaseFQueryNode{id: id, spaces: spaces, sessions: sessions, graphs: graphs}
		n.sessionsAPI = NewSessionService(sessions, spaces).WithGraphWriteRouteProvider(graphs)
		n.transactionsAPI = NewTransactionService(sessions, graphs, spaces)
		n.graphsAPI = NewGraphService(sessions, graphs)
		n.queryAPI = NewQueryService(sessions, spaces).
			WithQueryEngine(queryEngineForExplainTest(graphs, nil))
		n.metadataAPI = NewMetadataCatalogService(sessions, graphs)
		// Keep the election timeout comfortably above the synthetic tick cadence so
		// loaded CI runs do not spuriously churn leaders between route discovery and
		// the read-index barrier under test.
		groups, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{NodeID: id, PeerNodeIDs: peers, PartitionCount: cluster.partitionCount, Transport: transport, StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() }, Partition: func(uint32) consensus.StateMachine {
			return daegraph.RaftStateMachine{Module: graphs, PartitionCount: cluster.partitionCount}
		}}, ElectionTick: 50, HeartbeatTick: 1})
		if err != nil {
			t.Fatalf("StartMultiGroup(%d) error = %v", id, err)
		}
		n.groups = groups
		n.graphs.EnableExperimentalRaft(groups, cluster.partitionCount)
		cluster.nodes[id] = n
	}
	for _, n := range cluster.nodes {
		for _, g := range n.groups.Groups() {
			for _, router := range raftRouters {
				router.Register(g)
			}
		}
	}
	addrs := make([]string, len(peers))
	for _, id := range peers {
		n := cluster.nodes[id]
		n.backendAddr, n.backendStop = startPhaseFQueryBackend(t, n)
		addrs[int(id)-1] = n.backendAddr
	}
	for _, n := range cluster.nodes {
		n.forwarding = clusterbackend.NewForwardingConnPool(clusterbackend.Client{}, addrs)
		n.graphs.EnableExperimentalRaftNetworking(n.id, addrs, clusterbackend.Client{})
		n.graphs.SetForwardingConnPool(n.forwarding)
		n.router = NewBackendClientRequestRouter(testForwardingClusterID("phase-f4"), n.id, addrs, clusterbackend.Client{})
		n.router.Client = n.router.Client.WithForwardingConnPool(n.forwarding)
		n.sessionsAPI.WithClientRequestRouter(n.router)
		n.transactionsAPI.WithClientRequestRouter(n.router)
		n.graphsAPI.WithClientRequestRouter(n.router)
		n.queryAPI.WithClientRequestRouter(n.router)
		n.metadataAPI.WithClientRequestRouter(n.router)
	}
	go cluster.tickLoop()
	return cluster
}

func (c *phaseFQueryCluster) tickLoop() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-c.stopTick:
			return
		case <-ticker.C:
			for _, n := range c.nodes {
				n.groups.Tick()
			}
		}
	}
}

func (c *phaseFQueryCluster) stop() {
	close(c.stopTick)
	for _, n := range c.nodes {
		_ = n.forwarding.Close()
		if n.backendStop != nil {
			n.backendStop()
		}
		if n.groups != nil {
			n.groups.Stop()
		}
	}
	c.cancel()
}

func (c *phaseFQueryCluster) createSpaceOnPartitionLeader(t *testing.T) (*phaseFQueryNode, string, string, string) {
	t.Helper()
	for attempt := 0; attempt < 60; attempt++ {
		candidate := c.nodes[consensus.NodeID(attempt%len(c.nodes)+1)]
		if len(candidate.groups.Groups()) == 0 {
			continue
		}
		owner := uuid.New()
		space, domain, err := candidate.spaces.CreateSpace(c.ctx, daemonspace.CreateSpaceInput{Name: fmt.Sprintf("phase-f4-%d", attempt), OwnerPrincipalID: identity.PrincipalID(owner.String())})
		if err != nil {
			t.Fatalf("CreateSpace() error = %v", err)
		}
		spaceID := space.SpaceID.String()
		if leader := c.leaderForSpace(t, spaceID); leader == candidate.id {
			return candidate, owner.String(), spaceID, domain.ID.String()
		}
	}
	t.Fatal("could not create a test space whose partition leader matches its session home")
	return nil, "", "", ""
}

func (c *phaseFQueryCluster) createSpaceOnLeaderForGroup(t *testing.T, leader consensus.NodeID, groupID consensus.GroupID) (*phaseFQueryNode, string, string, string) {
	t.Helper()
	candidate := c.nodes[leader]
	if candidate == nil || len(candidate.groups.Groups()) == 0 {
		t.Fatalf("space-partition leader node %d is not active", leader)
	}
	for attempt := 0; attempt < 120; attempt++ {
		owner := uuid.New()
		space, domain, err := candidate.spaces.CreateSpace(c.ctx, daemonspace.CreateSpaceInput{Name: fmt.Sprintf("phase-f4-after-failover-%d", attempt), OwnerPrincipalID: identity.PrincipalID(owner.String())})
		if err != nil {
			t.Fatalf("CreateSpace(after failover) error = %v", err)
		}
		spaceID := space.SpaceID.String()
		if phaseFPartitionGroupID(t, spaceID, c.partitionCount) != groupID {
			continue
		}
		if current := c.leaderForSpace(t, spaceID); current == leader {
			return candidate, owner.String(), spaceID, domain.ID.String()
		}
	}
	t.Fatalf("could not create a post-failover space on node %d for partition group %s", leader, groupID)
	return nil, "", "", ""
}

func (c *phaseFQueryCluster) systemLeader(t *testing.T) consensus.NodeID {
	return c.systemLeaderOtherThan(t, 0)
}

func (c *phaseFQueryCluster) systemLeaderOtherThan(t *testing.T, excluded consensus.NodeID) consensus.NodeID {
	t.Helper()
	var leader consensus.NodeID
	if err := consensus.WaitUntil(c.ctx, 20*time.Millisecond, func() bool {
		counts := map[consensus.NodeID]int{}
		for _, n := range c.nodes {
			if group, ok := n.groups.Group(consensus.SystemGroupID); ok && group.Leader() != 0 {
				counts[group.Leader()]++
			}
		}
		for candidate, count := range counts {
			if candidate != excluded && count >= 2 {
				leader = candidate
				return true
			}
		}
		return false
	}); err != nil {
		t.Fatalf("System group leader different from node %d not elected: %v", excluded, err)
	}
	return leader
}

func (c *phaseFQueryCluster) leaderForSpace(t *testing.T, spaceID string) consensus.NodeID {
	t.Helper()
	groupID := phaseFPartitionGroupID(t, spaceID, c.partitionCount)
	var leader consensus.NodeID
	if err := consensus.WaitUntil(c.ctx, 20*time.Millisecond, func() bool {
		counts := map[consensus.NodeID]int{}
		for _, n := range c.nodes {
			g, ok := n.groups.Group(groupID)
			if !ok || g.Leader() == 0 {
				continue
			}
			leader := c.nodes[g.Leader()]
			if leader == nil {
				continue
			}
			if _, ok := leader.groups.Group(groupID); !ok {
				continue
			}
			counts[g.Leader()]++
		}
		for candidate, count := range counts {
			if count >= 2 {
				leader = candidate
				return true
			}
		}
		return false
	}); err != nil {
		t.Fatalf("leader for space %s group %s not elected: %v", spaceID, groupID, err)
	}
	return leader
}

func (c *phaseFQueryCluster) partitionGroup(t *testing.T, node *phaseFQueryNode, spaceID string) *consensus.Group {
	t.Helper()
	groupID := phaseFPartitionGroupID(t, spaceID, c.partitionCount)
	group, ok := node.groups.Group(groupID)
	if !ok || group == nil {
		t.Fatalf("partition group %s not found on node %d", groupID, node.id)
	}
	return group
}

func phaseFPartitionGroupID(t *testing.T, spaceID string, partitionCount uint32) consensus.GroupID {
	t.Helper()
	parsed, err := uuid.Parse(spaceID)
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := consensus.NewSpaceCommand(domainspace.SpaceID(parsed), partitionCount, wal.RecordType("graph.commit.v1"), nil, "phase-f4-probe")
	if err != nil {
		t.Fatal(err)
	}
	return consensus.PartitionGroupID(cmd.PartitionID)
}

func (c *phaseFQueryCluster) nodeOtherThan(id consensus.NodeID) *phaseFQueryNode {
	for _, n := range c.nodes {
		if n.id != id {
			return n
		}
	}
	return nil
}

func startPhaseFQueryBackend(t *testing.T, node *phaseFQueryNode) (string, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen backend node %d: %v", node.id, err)
	}
	service := clusterbackend.NewService(model.NodeIdentity{Version: model.NodeIdentityVersion, NodeID: fmt.Sprintf("node_%d", node.id), ClusterID: "phase-f4", ClusterAdmitted: true}, model.NodeStateClustered, nil)
	service.GraphReader = node.graphs
	service.WithClientRequestForwarder(ForwardedClientHandler{LocalNode: node.id, Sessions: node.sessionsAPI, Transactions: node.transactionsAPI, Graphs: node.graphsAPI, Queries: node.queryAPI, Metadata: node.metadataAPI})
	server := grpc.NewServer()
	clusterpb.RegisterClusterBackendServiceServer(server, service)
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()
	return listener.Addr().String(), func() {
		server.Stop()
		_ = listener.Close()
		select {
		case err := <-serveErr:
			if err != nil && !strings.Contains(err.Error(), "closed") {
				t.Fatalf("backend node %d serve error: %v", node.id, err)
			}
		default:
		}
	}
}

func ptr[T any](v T) *T { return &v }

type ioDiscard struct{}

func (ioDiscard) Write(p []byte) (int, error) { return len(p), nil }
