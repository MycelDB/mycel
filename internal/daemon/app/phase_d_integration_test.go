package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	blobservice "github.com/myceldb/mycel/internal/blob/service"
	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/clustering/partitioning"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	"github.com/myceldb/mycel/internal/identity/model"
	inferenceservice "github.com/myceldb/mycel/internal/inference/service"
	"github.com/myceldb/mycel/internal/projection"
	runtimetest "github.com/myceldb/mycel/internal/runtime/runtimetest"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	semanticmodel "github.com/myceldb/mycel/internal/semantic/model"
	semanticservice "github.com/myceldb/mycel/internal/semantic/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	spacemodel "github.com/myceldb/mycel/internal/space/model"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
	"github.com/myceldb/mycel/internal/wal"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type phaseDIntegrationCluster struct {
	partitionCount uint32
	electionTick   int
	peers          []consensus.NodeID
	dataDirs       map[consensus.NodeID]string
	semanticConfig semanticservice.Config
	snapshotPolicy consensus.SnapshotPolicy
	nodes          map[consensus.NodeID]*phaseDIntegrationNode
	routers        map[consensus.NodeID]*consensus.LocalMessageRouter
	transport      consensus.RoutedTransport
	stopTick       chan struct{}
	stopTickDone   chan struct{}
	captureLogs    bool
	logs           map[consensus.NodeID]*phaseDLogBuffer
}

type phaseDLogBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *phaseDLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(p)
}

func (b *phaseDLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

type phaseDIntegrationNode struct {
	id          consensus.NodeID
	dataDir     string
	catalog     *catalogservice.Module
	space       *spaceservice.Module
	schema      *schemaservice.Module
	graph       *graphservice.Module
	blob        *blobservice.Module
	inference   *inferenceservice.Module
	semantic    *semanticservice.Module
	projections *projection.RegistryManager
	groups      *consensus.MultiGroup
}

func TestPhaseDMultiSubsystemRaftConvergesAndRestarts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cluster := newPhaseDIntegrationCluster(t, 4)
	cluster.snapshotPolicy = consensus.SnapshotPolicy{SnapshotEntries: 5, SnapshotInterval: time.Hour, MinRetainEntries: 1}
	cluster.start(ctx, t)
	defer cluster.close()
	cluster.waitForLeaders(ctx, t)

	ownerID := uuid.New()
	created, err := cluster.nodes[1].space.CreateSpaceWithResult(ctx, spaceservice.CreateSpaceInput{Name: "phase-d", OwnerPrincipalID: identity.PrincipalID(ownerID.String()), DefaultDomainKey: "notes", DefaultDomainName: "Notes", CommandID: "phase-d-space"})
	if err != nil {
		t.Fatalf("CreateSpaceWithResult() error = %v", err)
	}
	spaceID := created.Space.SpaceID.String()
	domainID := created.Domain.ID
	cluster.waitForSpace(ctx, t, spaceID)

	schemaLeader := cluster.leaderForSpace(ctx, t, spaceID)
	if err := cluster.nodes[schemaLeader].schema.PutDomainSchema(ctx, phaseDTestSchema(domainID)); err != nil {
		t.Fatalf("PutDomainSchema() error = %v", err)
	}
	cluster.waitForSchema(ctx, t, domainID)

	graphLeader := cluster.leaderForSpace(ctx, t, spaceID)
	graphNode := cluster.nodes[graphLeader]
	tx := phaseDGraphTx(spaceID, domainID.String(), 1)
	node, err := graphNode.graph.CreateNode(ctx, tx, graphmodel.NodeInput{Labels: []string{"Person"}, Properties: map[string]any{"firstName": "Ada"}})
	if err != nil {
		t.Fatalf("CreateNode() error = %v", err)
	}
	if _, err := graphNode.graph.CommitTransactionGraph(ctx, tx); err != nil {
		t.Fatalf("CommitTransactionGraph() error = %v", err)
	}
	cluster.waitForGraphNode(ctx, t, spaceID, domainID.String(), node.ID.String(), 2, "Ada")

	vectorStore, err := cluster.nodes[1].semantic.GlobalManager().UpsertVectorStore(ctx, semanticmodel.VectorStoreBackend{Key: "phase-d-store", Name: "Phase D Store", Type: semanticmodel.VectorStoreMycelFile, PrivacyClass: semanticmodel.PrivacyClassLocalOnly, Enabled: true})
	if err != nil {
		t.Fatalf("UpsertVectorStore() error = %v", err)
	}
	cluster.waitForVectorStore(ctx, t, "phase-d-store")

	updateTx := phaseDGraphTx(spaceID, domainID.String(), 2)
	if _, err := graphNode.graph.UpdateNode(ctx, updateTx, graphmodel.UpdateNodeInput{NodeID: node.ID.String(), Labels: []string{"Person"}, Properties: map[string]any{"firstName": "Ada Lovelace"}}); err != nil {
		t.Fatalf("UpdateNode() error = %v", err)
	}
	if _, err := graphNode.graph.CommitTransactionGraph(ctx, updateTx); err != nil {
		t.Fatalf("CommitTransactionGraph(update) error = %v", err)
	}
	cluster.waitForGraphNode(ctx, t, spaceID, domainID.String(), node.ID.String(), 3, "Ada Lovelace")
	if err := cluster.nodes[1].semantic.GlobalManager().DeleteVectorStore(ctx, vectorStore.ID); err != nil {
		t.Fatalf("DeleteVectorStore() error = %v", err)
	}
	cluster.waitForNoVectorStore(ctx, t, "phase-d-store")
	partitionID, err := partitioning.PartitionForSpaceID(created.Space.SpaceID, cluster.partitionCount)
	if err != nil {
		t.Fatalf("PartitionForSpaceID() error = %v", err)
	}
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		for _, node := range cluster.nodes {
			var systemSnapshot, partitionSnapshot bool
			for _, group := range node.groups.Status() {
				if group.GroupID == consensus.SystemGroupID && group.SnapshotIndex > 0 {
					systemSnapshot = true
				}
				if group.GroupID == consensus.PartitionGroupID(partitionID.Uint32()) && group.SnapshotIndex > 0 {
					partitionSnapshot = true
				}
			}
			if !systemSnapshot || !partitionSnapshot {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("automatic snapshots did not reach system and active partition groups on every replica: %v", err)
	}

	cluster.restart(ctx, t)
	cluster.waitForLeaders(ctx, t)
	cluster.waitForSpace(ctx, t, spaceID)
	cluster.waitForSchema(ctx, t, domainID)
	cluster.waitForGraphNode(ctx, t, spaceID, domainID.String(), node.ID.String(), 3, "Ada Lovelace")
	cluster.waitForNoVectorStore(ctx, t, "phase-d-store")
}

func TestPhaseDSchemaPlanStaleReplayFailoverAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cluster := newPhaseDIntegrationCluster(t, 1)
	cluster.start(ctx, t)
	defer cluster.close()
	cluster.waitForLeaders(ctx, t)

	ownerID := uuid.NewString()
	created, err := cluster.nodes[1].space.CreateSpaceWithResult(ctx, spaceservice.CreateSpaceInput{Name: "schema authority", OwnerPrincipalID: identity.PrincipalID(ownerID)})
	if err != nil {
		t.Fatal(err)
	}
	spaceID := created.Space.SpaceID.String()
	domainID := created.Domain.ID
	cluster.waitForSpace(ctx, t, spaceID)
	leader := cluster.leaderForSpace(ctx, t, spaceID)
	if err := cluster.nodes[leader].schema.PutDomainSchema(ctx, phaseDTestSchema(domainID)); err != nil {
		t.Fatal(err)
	}
	cluster.waitForSchema(ctx, t, domainID)

	plannedSource := fmt.Sprintf("schema \"phase-d\" version \"v2\" mode strict domain %s\nnode Person {\n  firstName: string required\n  lastName?: string\n}", domainID)
	base := uint64(1)
	stalePlan, err := cluster.nodes[leader].schema.PlanSchema(ctx, domainID, plannedSource, &base)
	if err != nil {
		t.Fatal(err)
	}
	tx := phaseDGraphTx(spaceID, domainID.String(), 1)
	if _, err := cluster.nodes[leader].graph.CreateNode(ctx, tx, graphmodel.NodeInput{Labels: []string{"Person"}, Properties: map[string]any{"firstName": "Concurrent"}}); err != nil {
		t.Fatal(err)
	}
	if result, err := cluster.nodes[leader].graph.CommitTransactionGraph(ctx, tx); err != nil {
		t.Fatal(err)
	} else if result.CommittedRevision != 2 {
		t.Fatalf("concurrent revision=%d, want 2", result.CommittedRevision)
	}
	if _, err := cluster.nodes[leader].schema.ApplySchemaPlan(ctx, domainID, stalePlan.ID, stalePlan.StructuralFingerprint, stalePlan.BaseRevision, "stale-after-graph"); status.Code(err) != codes.Aborted {
		t.Fatalf("stale schema plan error=%v, want ABORTED", err)
	}

	base = 2
	plan, err := cluster.nodes[leader].schema.PlanSchema(ctx, domainID, plannedSource, &base)
	if err != nil {
		t.Fatal(err)
	}
	applied, err := cluster.nodes[leader].schema.ApplySchemaPlan(ctx, domainID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "apply-after-graph")
	if err != nil {
		t.Fatal(err)
	}
	if applied.Revision != 3 {
		t.Fatalf("schema apply revision=%d, want 3", applied.Revision)
	}
	readLeader := cluster.leaderForSpace(ctx, t, spaceID)
	for _, node := range cluster.nodes {
		node.graph.EnableExperimentalRaftNetworking(readLeader, nil, backend.Client{})
	}
	err = consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		for _, node := range cluster.nodes {
			value, domainRevision, schemaRevision, readErr := node.graph.ReadDomainSchemaTransaction(ctx, spaceID, domainID)
			if readErr != nil || domainRevision != 3 || schemaRevision != 3 || len(value.NodeTypes) != 1 || len(value.NodeTypes[0].Properties) != 2 || value.Catalog.AppliedSchemaPlans[plan.ID].AppliedRevision != 3 {
				return false
			}
		}
		return true
	})
	cluster.configureGraphLocalIDs()
	if err != nil {
		t.Fatalf("schema plan did not converge atomically: %v", err)
	}

	nextLeader := leader%3 + 1
	leader = promoteClusteredLexicalNodeForTest(t, ctx, cluster, spaceID, leader, nextLeader)
	replayed, err := cluster.nodes[leader].schema.ApplySchemaPlan(ctx, domainID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "apply-after-graph")
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Revision != 3 {
		t.Fatalf("failover replay revision=%d, want 3", replayed.Revision)
	}
	catalogDefinition, err := cluster.nodes[leader].schema.CreateEmbeddingDefinition(ctx, schemaservice.CreateEmbeddingDefinitionInput{Scope: schemaservice.DomainCatalogScope{SpaceID: spaceID, DomainID: domainID}, Key: "documents", DisplayName: "Documents", IdempotencyKey: "schema-failover-documents"})
	if err != nil {
		t.Fatal(err)
	}
	if catalogDefinition.CreateRevision != 4 || catalogDefinition.UpdateRevision != 4 {
		t.Fatalf("catalog definition revisions=%d/%d, want 4", catalogDefinition.CreateRevision, catalogDefinition.UpdateRevision)
	}
	duplicateDefinition, err := cluster.nodes[leader].schema.CreateEmbeddingDefinition(ctx, schemaservice.CreateEmbeddingDefinitionInput{Scope: schemaservice.DomainCatalogScope{SpaceID: spaceID, DomainID: domainID}, Key: "documents", DisplayName: "Documents", IdempotencyKey: "schema-failover-documents"})
	if err != nil {
		t.Fatal(err)
	}
	if duplicateDefinition.ID != catalogDefinition.ID || duplicateDefinition.CreateRevision != 4 {
		t.Fatalf("catalog replay=%+v, want id=%s revision=4", duplicateDefinition, catalogDefinition.ID)
	}

	cluster.restart(ctx, t)
	cluster.waitForLeaders(ctx, t)
	cluster.waitForSpace(ctx, t, spaceID)
	cluster.waitForSchema(ctx, t, domainID)
	leader = cluster.leaderForSpace(ctx, t, spaceID)
	duplicateDefinition, err = cluster.nodes[leader].schema.CreateEmbeddingDefinition(ctx, schemaservice.CreateEmbeddingDefinitionInput{Scope: schemaservice.DomainCatalogScope{SpaceID: spaceID, DomainID: domainID}, Key: "documents", DisplayName: "Documents", IdempotencyKey: "schema-failover-documents"})
	if err != nil {
		t.Fatal(err)
	}
	if duplicateDefinition.ID != catalogDefinition.ID || duplicateDefinition.CreateRevision != 4 {
		t.Fatalf("restart catalog replay=%+v, want id=%s revision=4", duplicateDefinition, catalogDefinition.ID)
	}
	replayed, err = cluster.nodes[leader].schema.ApplySchemaPlan(ctx, domainID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "apply-after-graph")
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Revision != 3 {
		t.Fatalf("restart replay revision=%d, want 3", replayed.Revision)
	}
	_, domainRevision, schemaRevision, err := cluster.nodes[leader].graph.ReadDomainSchemaTransaction(ctx, spaceID, domainID)
	if err != nil {
		t.Fatal(err)
	}
	if domainRevision != 4 || schemaRevision != 4 {
		t.Fatalf("replay advanced authority domain=%d schema=%d", domainRevision, schemaRevision)
	}
}

func TestPhaseDSchemaBackfillLeaseFailoverReclaimAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	cluster := newPhaseDIntegrationCluster(t, 1)
	cluster.start(ctx, t)
	defer cluster.close()
	cluster.waitForLeaders(ctx, t)

	created, err := cluster.nodes[1].space.CreateSpaceWithResult(ctx, spaceservice.CreateSpaceInput{Name: "schema backfill lease", OwnerPrincipalID: identity.PrincipalID(uuid.NewString())})
	if err != nil {
		t.Fatal(err)
	}
	spaceID := created.Space.SpaceID.String()
	domainID := created.Domain.ID
	cluster.waitForSpace(ctx, t, spaceID)
	leader := cluster.leaderForSpace(ctx, t, spaceID)
	if err := cluster.nodes[leader].schema.PutDomainSchema(ctx, phaseDTestSchema(domainID)); err != nil {
		t.Fatal(err)
	}
	cluster.waitForSchema(ctx, t, domainID)
	plannedSource := fmt.Sprintf("schema \"phase-d\" version \"v2\" mode strict domain %s\nnode Person {\n  firstName: string required\n  summary?: string promote properties.summary backfill\n}", domainID)
	base := uint64(1)
	plan, err := cluster.nodes[leader].schema.PlanSchema(ctx, domainID, plannedSource, &base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.nodes[leader].schema.ApplySchemaPlan(ctx, domainID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "phase-d-backfill-plan"); err != nil {
		t.Fatal(err)
	}
	scope := schemaservice.DomainCatalogScope{SpaceID: spaceID, DomainID: domainID}
	actions, err := cluster.nodes[leader].schema.ListSchemaBackfillActions(ctx, scope, schemamodel.SchemaBackfillPending)
	if err != nil || len(actions) != 1 {
		t.Fatalf("pending backfills=%+v err=%v", actions, err)
	}
	first, err := cluster.nodes[leader].schema.AcquireSchemaBackfillAction(ctx, schemaservice.AcquireSchemaBackfillInput{Scope: scope, ID: actions[0].ID, WorkerID: "worker-a", LeaseDuration: 5 * time.Second, IdempotencyKey: "phase-d-lease-a"})
	if err != nil {
		t.Fatal(err)
	}
	readLeader := cluster.leaderForSpace(ctx, t, spaceID)
	for _, node := range cluster.nodes {
		node.graph.EnableExperimentalRaftNetworking(readLeader, nil, backend.Client{})
	}
	err = consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		for _, node := range cluster.nodes {
			value, _, _, readErr := node.graph.ReadDomainSchemaTransaction(ctx, spaceID, domainID)
			item := value.Catalog.BackfillActions[first.ID]
			if readErr != nil || item.LeaseGeneration != 1 || item.LeaseOwner != "worker-a" {
				return false
			}
		}
		return true
	})
	cluster.configureGraphLocalIDs()
	if err != nil {
		t.Fatalf("first lease did not converge: %v", err)
	}

	nextLeader := leader%3 + 1
	leader = promoteClusteredLexicalNodeForTest(t, ctx, cluster, spaceID, leader, nextLeader)
	if _, err := cluster.nodes[leader].schema.AcquireSchemaBackfillAction(ctx, schemaservice.AcquireSchemaBackfillInput{Scope: scope, ID: first.ID, WorkerID: "worker-b", LeaseDuration: 5 * time.Second, IdempotencyKey: "phase-d-lease-b-early"}); status.Code(err) != codes.Aborted {
		t.Fatalf("early failover acquire error=%v, want ABORTED", err)
	}
	if delay := time.Until(first.LeaseExpireTime.Add(100 * time.Millisecond)); delay > 0 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(delay):
		}
	}
	second, err := cluster.nodes[leader].schema.AcquireSchemaBackfillAction(ctx, schemaservice.AcquireSchemaBackfillInput{Scope: scope, ID: first.ID, WorkerID: "worker-b", LeaseDuration: 5 * time.Second, IdempotencyKey: "phase-d-lease-b-reclaim"})
	if err != nil {
		t.Fatal(err)
	}
	if second.LeaseGeneration != 2 || second.LeaseOwner != "worker-b" {
		t.Fatalf("reclaimed lease=%+v", second)
	}
	if _, err := cluster.nodes[leader].schema.CheckpointSchemaBackfillAction(ctx, schemaservice.CheckpointSchemaBackfillInput{Scope: scope, ID: first.ID, WorkerID: "worker-a", ExpectedLeaseGeneration: first.LeaseGeneration, LeaseDuration: 5 * time.Second, Checkpoint: "stale", IdempotencyKey: "phase-d-stale-worker"}); status.Code(err) != codes.Aborted {
		t.Fatalf("stale worker checkpoint error=%v, want ABORTED", err)
	}
	completed, err := cluster.nodes[leader].schema.CompleteSchemaBackfillAction(ctx, schemaservice.FinishSchemaBackfillInput{Scope: scope, ID: first.ID, WorkerID: "worker-b", ExpectedLeaseGeneration: second.LeaseGeneration, Checkpoint: "complete", ProcessedCount: 11, IdempotencyKey: "phase-d-complete-b"})
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != schemamodel.SchemaBackfillComplete || completed.ProcessedCount != 11 {
		t.Fatalf("completed=%+v", completed)
	}

	cluster.restart(ctx, t)
	cluster.waitForLeaders(ctx, t)
	cluster.waitForSpace(ctx, t, spaceID)
	cluster.waitForSchema(ctx, t, domainID)
	leader = cluster.leaderForSpace(ctx, t, spaceID)
	restored, err := cluster.nodes[leader].schema.GetSchemaBackfillAction(ctx, scope, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if restored.State != schemamodel.SchemaBackfillComplete || restored.LeaseGeneration != 2 || restored.ProcessedCount != 11 || restored.LeaseOwner != "" {
		t.Fatalf("restored backfill=%+v", restored)
	}
}

func TestPhaseDGraphCheckpointPublishesCommonMetadata(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cluster := newPhaseDIntegrationCluster(t, 1)
	cluster.start(ctx, t)
	defer cluster.close()
	cluster.waitForLeaders(ctx, t)

	ownerID := uuid.New()
	created, err := cluster.nodes[1].space.CreateSpaceWithResult(ctx, spaceservice.CreateSpaceInput{Name: "phase-5-checkpoint", OwnerPrincipalID: identity.PrincipalID(ownerID.String()), DefaultDomainKey: "notes", DefaultDomainName: "Notes", CommandID: "phase-5-checkpoint-space"})
	if err != nil {
		t.Fatal(err)
	}
	spaceID := created.Space.SpaceID.String()
	domainID := created.Domain.ID
	cluster.waitForSpace(ctx, t, spaceID)
	schema := phaseDTestSchema(domainID)
	schema.Indexes = []schemamodel.IndexDefinition{{Name: "person-first-name", TargetKind: schemamodel.IndexTargetNode, TargetType: "Person", Labels: []string{"Person"}, Field: schemamodel.FieldPath{Namespace: "properties", Name: "firstName"}, Kind: schemamodel.IndexKindEquality}}
	schemaLeader := cluster.leaderForSpace(ctx, t, spaceID)
	if err := cluster.nodes[schemaLeader].schema.PutDomainSchema(ctx, schema); err != nil {
		t.Fatal(err)
	}
	cluster.waitForSchema(ctx, t, domainID)
	leader := cluster.leaderForSpace(ctx, t, spaceID)
	node := cluster.nodes[leader]
	tx := phaseDGraphTx(spaceID, domainID.String(), 1)
	createdNode, err := node.graph.CreateNode(ctx, tx, graphmodel.NodeInput{Labels: []string{"Person"}, Properties: map[string]any{"firstName": "Checkpoint"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.graph.CommitTransactionGraph(ctx, tx); err != nil {
		t.Fatal(err)
	}
	cluster.waitForGraphNode(ctx, t, spaceID, domainID.String(), createdNode.ID.String(), 2, "Checkpoint")
	if err := node.graph.ConfigureIndexes(ctx, phaseDGraphTx(spaceID, domainID.String(), 2), "phase-d-schema-with-index", schema.Indexes); err != nil {
		t.Fatalf("ConfigureIndexes() error = %v", err)
	}
	if _, err := node.graph.CreateGraphCheckpoint(ctx, spaceID, domainID.String()); err != nil {
		t.Fatalf("CreateGraphCheckpoint() error = %v", err)
	}
	projectionID, err := projection.IDFor(projection.KindMetadata, projection.Scope{SpaceID: spaceID, DomainID: domainID.String()}, "graph-checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	partition := phaseDSpacePartition(t, spaceID, cluster.partitionCount)
	reader, ok := node.projections.Reader(partition)
	if !ok {
		t.Fatalf("projection registry for partition %d unavailable", partition)
	}
	if err := consensus.WaitUntil(ctx, 10*time.Millisecond, func() bool {
		definition, definitionOK := reader.Definition(projectionID)
		desired, desiredOK := reader.DesiredFrontier(projectionID)
		checkpoint, checkpointOK := reader.Checkpoint(projectionID)
		return definitionOK && definition.Kind == projection.KindMetadata && definition.Key == "graph-checkpoint" && desiredOK && desired.Required.Revision == 2 && checkpointOK && checkpoint.State == projection.StateReady && checkpoint.Published.Revision == 2
	}); err != nil {
		t.Fatalf("common graph checkpoint metadata did not become ready: %v", err)
	}
	queryProjectionID, err := projection.IDFor(projection.KindMetadata, projection.Scope{SpaceID: spaceID, DomainID: domainID.String()}, "query-index:person-first-name")
	if err != nil {
		t.Fatal(err)
	}
	if err := consensus.WaitUntil(ctx, 10*time.Millisecond, func() bool {
		definition, definitionOK := reader.Definition(queryProjectionID)
		desired, desiredOK := reader.DesiredFrontier(queryProjectionID)
		checkpoint, checkpointOK := reader.Checkpoint(queryProjectionID)
		return definitionOK && definition.Key == "query-index:person-first-name" && desiredOK && desired.Required.Revision == 2 && checkpointOK && checkpoint.State == projection.StateReady && checkpoint.Published.Revision == 2
	}); err != nil {
		t.Fatalf("common graph query-index metadata did not become ready: %v", err)
	}
}

func TestPhaseDCompositeSnapshotRestoresEmptyStorageRejoin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cluster := newPhaseDIntegrationCluster(t, 4)
	cluster.start(ctx, t)
	defer cluster.close()
	cluster.waitForLeaders(ctx, t)

	ownerID := uuid.New()
	created, err := cluster.nodes[1].space.CreateSpaceWithResult(ctx, spaceservice.CreateSpaceInput{Name: "phase-d-rejoin", OwnerPrincipalID: identity.PrincipalID(ownerID.String()), DefaultDomainKey: "notes", DefaultDomainName: "Notes", CommandID: "phase-d-rejoin-space"})
	if err != nil {
		t.Fatalf("CreateSpaceWithResult() error = %v", err)
	}
	spaceID := created.Space.SpaceID.String()
	domainID := created.Domain.ID
	cluster.waitForSpace(ctx, t, spaceID)
	schemaLeader := cluster.leaderForSpace(ctx, t, spaceID)
	if err := cluster.nodes[schemaLeader].schema.PutDomainSchema(ctx, phaseDTestSchema(domainID)); err != nil {
		t.Fatalf("PutDomainSchema() error = %v", err)
	}
	cluster.waitForSchema(ctx, t, domainID)

	graphLeader := cluster.leaderForSpace(ctx, t, spaceID)
	graphNode := cluster.nodes[graphLeader]
	tx := phaseDGraphTx(spaceID, domainID.String(), 1)
	node, err := graphNode.graph.CreateNode(ctx, tx, graphmodel.NodeInput{Labels: []string{"Person"}, Properties: map[string]any{"firstName": "Ada"}})
	if err != nil {
		t.Fatalf("CreateNode() error = %v", err)
	}
	if _, err := graphNode.graph.CommitTransactionGraph(ctx, tx); err != nil {
		t.Fatalf("CommitTransactionGraph() error = %v", err)
	}
	cluster.waitForGraphNode(ctx, t, spaceID, domainID.String(), node.ID.String(), 2, "Ada")
	if _, err := graphNode.graph.CreateGraphCheckpoint(ctx, spaceID, domainID.String()); err != nil {
		t.Fatalf("CreateGraphCheckpoint() error = %v", err)
	}

	wipedID := consensus.NodeID(3)
	cluster.stopAndWipeNode(ctx, t, wipedID)
	activeIDs := []consensus.NodeID{1, 2}
	cluster.waitForLeadersOn(ctx, t, activeIDs)

	graphLeader = cluster.leaderForSpace(ctx, t, spaceID)
	graphNode = cluster.nodes[graphLeader]
	updateTx := phaseDGraphTx(spaceID, domainID.String(), 2)
	if _, err := graphNode.graph.UpdateNode(ctx, updateTx, graphmodel.UpdateNodeInput{NodeID: node.ID.String(), Labels: []string{"Person"}, Properties: map[string]any{"firstName": "Ada Lovelace"}}); err != nil {
		t.Fatalf("UpdateNode(snapshot) error = %v", err)
	}
	if _, err := graphNode.graph.CommitTransactionGraph(ctx, updateTx); err != nil {
		t.Fatalf("CommitTransactionGraph(snapshot update) error = %v", err)
	}
	cluster.waitForGraphNodeOn(ctx, t, activeIDs, spaceID, domainID.String(), node.ID.String(), 3, "Ada Lovelace")

	spacePartition := phaseDSpacePartition(t, spaceID, cluster.partitionCount)
	snapshotIndex := cluster.createSnapshotsOn(ctx, t, activeIDs, consensus.PartitionGroupID(spacePartition))
	if snapshotIndex == 0 {
		t.Fatal("expected non-zero partition snapshot index")
	}

	graphLeader = cluster.leaderForSpace(ctx, t, spaceID)
	graphNode = cluster.nodes[graphLeader]
	tailTx := phaseDGraphTx(spaceID, domainID.String(), 3)
	if _, err := graphNode.graph.UpdateNode(ctx, tailTx, graphmodel.UpdateNodeInput{NodeID: node.ID.String(), Labels: []string{"Person"}, Properties: map[string]any{"firstName": "Ada Byron"}}); err != nil {
		t.Fatalf("UpdateNode(tail) error = %v", err)
	}
	if _, err := graphNode.graph.CommitTransactionGraph(ctx, tailTx); err != nil {
		t.Fatalf("CommitTransactionGraph(tail update) error = %v", err)
	}
	cluster.waitForGraphNodeOn(ctx, t, activeIDs, spaceID, domainID.String(), node.ID.String(), 4, "Ada Byron")

	cluster.rejoinWipedNode(ctx, t, wipedID)
	cluster.waitForSpaceOn(ctx, t, []consensus.NodeID{wipedID}, spaceID)
	cluster.waitForSchemaOn(ctx, t, []consensus.NodeID{wipedID}, domainID)
	cluster.waitForGraphNodeOn(ctx, t, []consensus.NodeID{wipedID}, spaceID, domainID.String(), node.ID.String(), 4, "Ada Byron")
	if got := cluster.snapshotIndexForNodeGroup(t, wipedID, consensus.PartitionGroupID(spacePartition)); got < snapshotIndex {
		t.Fatalf("rejoined node partition snapshot index=%d want at least %d", got, snapshotIndex)
	}
	projectionID, err := projection.IDFor(projection.KindMetadata, projection.Scope{SpaceID: spaceID, DomainID: domainID.String()}, "graph-checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	reader, ok := cluster.nodes[wipedID].projections.Reader(spacePartition)
	if !ok {
		t.Fatalf("rejoined node projection registry for partition %d unavailable", spacePartition)
	}
	definition, definitionOK := reader.Definition(projectionID)
	checkpoint, checkpointOK := reader.Checkpoint(projectionID)
	if !definitionOK || !checkpointOK || definition.Key != "graph-checkpoint" || checkpoint.Published.Revision != 2 {
		t.Fatalf("projection lifecycle metadata did not survive snapshot rejoin: definition=%+v checkpoint=%+v", definition, checkpoint)
	}
}

func newPhaseDIntegrationCluster(t *testing.T, partitionCount uint32) *phaseDIntegrationCluster {
	t.Helper()
	peers := []consensus.NodeID{1, 2, 3}
	dataDirs := map[consensus.NodeID]string{}
	for _, id := range peers {
		dataDirs[id] = filepath.Join(t.TempDir(), fmt.Sprintf("node-%d", id))
	}
	return &phaseDIntegrationCluster{partitionCount: partitionCount, electionTick: 20, peers: peers, dataDirs: dataDirs, captureLogs: os.Getenv("MYCELD_RUN_ISSUE313_BASELINE") == "1", logs: map[consensus.NodeID]*phaseDLogBuffer{}}
}

func (c *phaseDIntegrationCluster) start(ctx context.Context, t *testing.T) {
	t.Helper()
	c.nodes = map[consensus.NodeID]*phaseDIntegrationNode{}
	c.routers = map[consensus.NodeID]*consensus.LocalMessageRouter{}
	for _, id := range c.peers {
		c.routers[id] = consensus.NewLocalMessageRouter()
	}
	c.transport = consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(nodeID consensus.NodeID) (consensus.MessageSender, bool) {
		r, ok := c.routers[nodeID]
		return r, ok
	})}
	for _, id := range c.peers {
		node := c.newNode(ctx, t, id, c.dataDirs[id])
		c.startGroupsForNode(ctx, t, node, false)
		c.enableRaftForNode(id, node)
		c.nodes[id] = node
	}
	for _, node := range c.nodes {
		for _, g := range node.groups.Groups() {
			for _, router := range c.routers {
				router.Register(g)
			}
		}
	}
	c.startTicker()
}

func (c *phaseDIntegrationCluster) enableRaftForNode(id consensus.NodeID, node *phaseDIntegrationNode) {
	node.catalog.EnableExperimentalRaft(node.groups)
	node.space.EnableExperimentalRaft(node.groups, id, nil, backend.Client{})
	node.schema.EnableExperimentalRaft(node.groups, c.partitionCount)
	node.graph.EnableExperimentalRaft(node.groups, c.partitionCount)
	node.graph.EnableProjectionLifecycle(node.groups, id, c.partitionCount)
	node.graph.EnableExperimentalRaftNetworking(id, nil, backend.Client{})
	node.blob.EnableExperimentalRaft(node.groups, c.partitionCount)
	node.inference.EnableExperimentalAuthorizationRaft(node.groups)
	node.semantic.EnableExperimentalRaft(node.groups, c.partitionCount)
}

func (c *phaseDIntegrationCluster) startGroupsForNode(ctx context.Context, t *testing.T, node *phaseDIntegrationNode, recoverEmptyStorageRejoin bool) {
	t.Helper()
	electionTick := c.electionTick
	if electionTick <= 0 {
		electionTick = 20
	}
	mg, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{NodeID: node.id, PeerNodeIDs: c.peers, PartitionCount: c.partitionCount, Transport: c.transport, StorageDir: filepath.Join(node.dataDir, "meta", "raft"), StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine {
		return compositeSystemStateMachine{consensus.NewSystemStateMachine(), catalogservice.RaftStateMachine{Module: node.catalog}, inferenceservice.AuthorizationRaftStateMachine{Module: node.inference}, semanticservice.RaftStateMachine{Module: node.semantic, PartitionCount: c.partitionCount}}
	}, Partition: func(partitionID uint32) consensus.StateMachine {
		return compositePartitionStateMachine{spaceservice.RaftStateMachine{Module: node.space, PartitionID: partitionID, PartitionCount: c.partitionCount}, schemaservice.RaftStateMachine{Manager: node.schema.SchemaManager, PartitionID: partitionID, PartitionCount: c.partitionCount}, graphservice.RaftStateMachine{Module: node.graph, PartitionID: partitionID, PartitionCount: c.partitionCount}, blobservice.RaftStateMachine{Module: node.blob, PartitionID: partitionID, PartitionCount: c.partitionCount}, semanticservice.RaftStateMachine{Module: node.semantic, PartitionID: partitionID, PartitionCount: c.partitionCount}, node.projections.NewRaftStateMachine(partitionID)}
	}}, ElectionTick: electionTick, HeartbeatTick: 1, RecoverEmptyStorageRejoin: recoverEmptyStorageRejoin, SnapshotPolicy: c.snapshotPolicy})
	if err != nil {
		t.Fatalf("StartMultiGroup(%d) error = %v", node.id, err)
	}
	node.groups = mg
}

func (c *phaseDIntegrationCluster) startTicker() {
	c.stopTick = make(chan struct{})
	c.stopTickDone = make(chan struct{})
	go func() {
		defer close(c.stopTickDone)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-c.stopTick:
				return
			case <-ticker.C:
				for _, node := range c.nodes {
					if node.groups != nil {
						node.groups.Tick()
					}
				}
			}
		}
	}()
}

func (c *phaseDIntegrationCluster) stopTicker() {
	if c.stopTick == nil {
		return
	}
	close(c.stopTick)
	if c.stopTickDone != nil {
		<-c.stopTickDone
	}
	c.stopTick = nil
	c.stopTickDone = nil
}

func (c *phaseDIntegrationCluster) newNode(ctx context.Context, t *testing.T, id consensus.NodeID, dataDir string) *phaseDIntegrationNode {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if c.captureLogs {
		buffer := &phaseDLogBuffer{}
		c.logs[id] = buffer
		logger = slog.New(slog.NewJSONHandler(buffer, nil))
	}
	host := &runtimetest.Runtime{Config: runtimetest.Config{DataDir: dataDir, Cluster: runtimetest.ClusterConfig{RaftPartitionCount: int(c.partitionCount)}}, LoggerValue: logger}
	node := &phaseDIntegrationNode{id: id, dataDir: dataDir, catalog: catalogservice.NewModule(), space: spaceservice.NewModule(), schema: schemaservice.NewModule(""), graph: graphservice.NewModule(), blob: blobservice.NewModule(nil), inference: inferenceservice.NewModule()}
	semanticConfig := c.semanticConfig
	semanticConfig.SchemaReader = node.schema
	semanticConfig.GraphReader = node.graph
	semanticConfig.GraphRevisionReader = node.graph
	node.semantic = semanticservice.NewModule(semanticConfig)
	node.projections = projection.NewRegistryManager(c.partitionCount)
	node.graph.WithProjectionRegistryManager(node.projections)
	if result := node.catalog.Init(ctx, host); !result.OK {
		t.Fatalf("catalog Init(%d): %v", id, result.Error)
	}
	if result := node.space.Init(ctx, host); !result.OK {
		t.Fatalf("space Init(%d): %v", id, result.Error)
	}
	if result := node.schema.Init(ctx, host); !result.OK {
		t.Fatalf("schema Init(%d): %v", id, result.Error)
	}
	if result := node.graph.Init(ctx, host); !result.OK {
		t.Fatalf("graph Init(%d): %v", id, result.Error)
	}
	if result := node.blob.Init(ctx, host); !result.OK {
		t.Fatalf("blob Init(%d): %v", id, result.Error)
	}
	if result := node.inference.Init(ctx, host); !result.OK {
		t.Fatalf("inference Init(%d): %v", id, result.Error)
	}
	if result := node.semantic.Init(ctx, host); !result.OK {
		t.Fatalf("semantic Init(%d): %v", id, result.Error)
	}
	node.schema.SetDomainSpaceResolver(node.space)
	node.schema.SetDomainTransactionAuthority(node.graph)
	node.schema.SetEmbeddingTypeAuthority(node.catalog)
	node.schema.SetSchemaClaimAuthority(schemaClaimAuthorityAdapter{catalog: node.catalog})
	if err := node.schema.MigrateLegacyDomainSchemas(ctx); err != nil {
		t.Fatalf("schema authority migration(%d): %v", id, err)
	}
	node.graph.SetSchemaValidator(node.schema.SchemaManager)
	node.graph.SetBlobReferenceChecker(node.blob)
	return node
}

func (c *phaseDIntegrationCluster) restart(ctx context.Context, t *testing.T) {
	t.Helper()
	c.close()
	c.start(ctx, t)
}

func (c *phaseDIntegrationCluster) close() {
	c.stopTicker()
	for _, node := range c.nodes {
		if node.groups != nil {
			node.groups.Stop()
		}
	}
}

func (c *phaseDIntegrationCluster) stopAndWipeNode(ctx context.Context, t *testing.T, id consensus.NodeID) {
	t.Helper()
	c.stopTicker()
	for _, router := range c.routers {
		router.UnregisterNode(id)
	}
	if node := c.nodes[id]; node != nil && node.groups != nil {
		node.groups.Stop()
	}
	delete(c.nodes, id)
	if err := os.RemoveAll(c.dataDirs[id]); err != nil {
		t.Fatalf("remove node %d data dir: %v", id, err)
	}
	if err := os.MkdirAll(c.dataDirs[id], 0o755); err != nil {
		t.Fatalf("recreate node %d data dir: %v", id, err)
	}
	c.startTicker()
}

func (c *phaseDIntegrationCluster) rejoinWipedNode(ctx context.Context, t *testing.T, id consensus.NodeID) {
	t.Helper()
	c.stopTicker()
	node := c.newNode(ctx, t, id, c.dataDirs[id])
	c.startGroupsForNode(ctx, t, node, true)
	c.enableRaftForNode(id, node)
	c.nodes[id] = node
	for _, g := range node.groups.Groups() {
		for _, router := range c.routers {
			router.Register(g)
		}
	}
	c.startTicker()
}

func (c *phaseDIntegrationCluster) createSnapshotsOn(ctx context.Context, t *testing.T, ids []consensus.NodeID, target consensus.GroupID) uint64 {
	t.Helper()
	var snapshotIndex uint64
	for _, id := range ids {
		node := c.nodes[id]
		if node == nil || node.groups == nil {
			t.Fatalf("node %d is not running", id)
		}
		for _, status := range node.groups.Status() {
			g, ok := node.groups.Group(status.GroupID)
			if !ok {
				t.Fatalf("node %d group %s not found", id, status.GroupID)
			}
			idx, err := g.CreateSnapshot(0, true)
			if err != nil {
				t.Fatalf("CreateSnapshot(node=%d group=%s): %v", id, status.GroupID, err)
			}
			if status.GroupID == target && idx > snapshotIndex {
				snapshotIndex = idx
			}
		}
	}
	return snapshotIndex
}

func (c *phaseDIntegrationCluster) snapshotIndexForNodeGroup(t *testing.T, id consensus.NodeID, groupID consensus.GroupID) uint64 {
	t.Helper()
	node := c.nodes[id]
	if node == nil || node.groups == nil {
		t.Fatalf("node %d is not running", id)
	}
	for _, status := range node.groups.Status() {
		if status.GroupID == groupID {
			return status.SnapshotIndex
		}
	}
	t.Fatalf("node %d group %s not found", id, groupID)
	return 0
}

func (c *phaseDIntegrationCluster) waitForLeaders(ctx context.Context, t *testing.T) {
	t.Helper()
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		for _, node := range c.nodes {
			if g, ok := node.groups.Group(consensus.SystemGroupID); !ok || g.Leader() == 0 {
				return false
			}
			for p := uint32(0); p < c.partitionCount; p++ {
				if g, ok := node.groups.Group(consensus.PartitionGroupID(p)); !ok || g.Leader() == 0 {
					return false
				}
			}
		}
		return true
	}); err != nil {
		t.Fatalf("leaders not elected: %v", err)
	}
}

func (c *phaseDIntegrationCluster) waitForLeadersOn(ctx context.Context, t *testing.T, ids []consensus.NodeID) {
	t.Helper()
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		for _, id := range ids {
			node := c.nodes[id]
			if node == nil || node.groups == nil {
				return false
			}
			if g, ok := node.groups.Group(consensus.SystemGroupID); !ok || !phaseDContainsNodeID(ids, g.Leader()) {
				return false
			}
			for p := uint32(0); p < c.partitionCount; p++ {
				if g, ok := node.groups.Group(consensus.PartitionGroupID(p)); !ok || !phaseDContainsNodeID(ids, g.Leader()) {
					return false
				}
			}
		}
		return true
	}); err != nil {
		t.Fatalf("leaders not elected on %v: %v", ids, err)
	}
}

func (c *phaseDIntegrationCluster) configureGraphLocalIDs() {
	for id, node := range c.nodes {
		node.graph.EnableExperimentalRaftNetworking(id, nil, backend.Client{})
	}
}

func (c *phaseDIntegrationCluster) leaderForSpace(ctx context.Context, t *testing.T, spaceID string) consensus.NodeID {
	t.Helper()
	cmd, err := consensus.NewSpaceCommand(spacemodel.SpaceID(uuid.MustParse(spaceID)), c.partitionCount, wal.RecordType("graph.commit.v1"), nil, "route")
	if err != nil {
		t.Fatal(err)
	}
	var leader consensus.NodeID
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		leader = 0
		for _, node := range c.nodes {
			g, ok := node.groups.Group(consensus.PartitionGroupID(cmd.PartitionID))
			if !ok || g.Leader() == 0 {
				continue
			}
			if leader == 0 {
				leader = g.Leader()
				continue
			}
			if g.Leader() != leader {
				return false
			}
		}
		return leader != 0
	}); err != nil {
		t.Fatalf("space partition leader unavailable or inconsistent: %v", err)
	}
	return leader
}

func (c *phaseDIntegrationCluster) systemLeader(ctx context.Context, t *testing.T) consensus.NodeID {
	t.Helper()
	var leader consensus.NodeID
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		leader = 0
		for _, node := range c.nodes {
			group, ok := node.groups.Group(consensus.SystemGroupID)
			if !ok || group.Leader() == 0 {
				return false
			}
			if leader == 0 {
				leader = group.Leader()
				continue
			}
			if group.Leader() != leader {
				return false
			}
		}
		return leader != 0
	}); err != nil {
		t.Fatalf("system leader unavailable or inconsistent: %v", err)
	}
	return leader
}

func (c *phaseDIntegrationCluster) promoteGroup(ctx context.Context, t *testing.T, groupID consensus.GroupID, target consensus.NodeID) consensus.NodeID {
	t.Helper()
	current := c.systemLeader(ctx, t)
	if groupID != consensus.SystemGroupID {
		current = 0
		for _, node := range c.nodes {
			group, ok := node.groups.Group(groupID)
			if ok && group.Leader() != 0 {
				current = group.Leader()
				break
			}
		}
	}
	if current == target {
		return target
	}
	promoteCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	oldGroup, ok := c.nodes[current].groups.Group(groupID)
	if !ok {
		t.Fatalf("old leader %d has no group %s", current, groupID)
	}
	_, leaderCommit, _ := oldGroup.Progress()
	if err := consensus.WaitUntil(promoteCtx, 10*time.Millisecond, func() bool {
		candidate, ok := c.nodes[target].groups.Group(groupID)
		if !ok {
			return false
		}
		_, targetCommit, targetApplied := candidate.Progress()
		return targetCommit >= leaderCommit && targetApplied >= leaderCommit
	}); err != nil {
		t.Fatalf("target %d did not catch up for group %s: %v", target, groupID, err)
	}
	candidate, _ := c.nodes[target].groups.Group(groupID)
	term, _, _ := candidate.Progress()
	if err := candidate.Step(promoteCtx, raftpb.Message{Type: raftpb.MsgTimeoutNow, From: uint64(current), To: uint64(target), Term: term}); err != nil {
		t.Fatalf("promote group %s to node %d: %v", groupID, target, err)
	}
	if err := consensus.WaitUntil(promoteCtx, 10*time.Millisecond, func() bool {
		for _, node := range c.nodes {
			group, ok := node.groups.Group(groupID)
			if !ok || group.Leader() != target {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("group %s did not promote to node %d: %v", groupID, target, err)
	}
	return target
}

func (c *phaseDIntegrationCluster) waitForSpace(ctx context.Context, t *testing.T, spaceID string) {
	t.Helper()
	ids := make([]consensus.NodeID, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	c.waitForSpaceOn(ctx, t, ids, spaceID)
}

func (c *phaseDIntegrationCluster) waitForSpaceOn(ctx context.Context, t *testing.T, ids []consensus.NodeID, spaceID string) {
	t.Helper()
	last := ""
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		last = ""
		for _, id := range ids {
			node := c.nodes[id]
			if node == nil {
				last += fmt.Sprintf(" node%d(missing)", id)
				return false
			}
			if _, err := node.space.GetLocalRaftSpace(ctx, spaceID); err != nil {
				last += fmt.Sprintf(" node%d(err=%v)", id, err)
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("space %s did not converge on %v: %v;%s", spaceID, ids, err, last)
	}
}

func (c *phaseDIntegrationCluster) waitForSchema(ctx context.Context, t *testing.T, domainID graphmodel.DomainID) {
	t.Helper()
	ids := make([]consensus.NodeID, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	c.waitForSchemaOn(ctx, t, ids, domainID)
}

func (c *phaseDIntegrationCluster) waitForSchemaOn(ctx context.Context, t *testing.T, ids []consensus.NodeID, domainID graphmodel.DomainID) {
	t.Helper()
	// This in-process fixture has no gRPC backend addresses. Read the
	// replicated local state directly while asserting convergence, as the graph
	// assertion helper does below; production schema reads still use the
	// leader-routed authority path.
	domain, err := c.nodes[ids[0]].space.GetDomain(ctx, domainID.String())
	if err != nil {
		t.Fatalf("resolve schema space for convergence: %v", err)
	}
	leader := c.leaderForSpace(ctx, t, domain.SpaceID.String())
	for _, node := range c.nodes {
		node.graph.EnableExperimentalRaftNetworking(leader, nil, backend.Client{})
	}
	defer c.configureGraphLocalIDs()
	last := ""
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		last = ""
		for _, id := range ids {
			node := c.nodes[id]
			if node == nil {
				last += fmt.Sprintf(" node%d(missing)", id)
				return false
			}
			if _, err := node.schema.GetDomainSchema(ctx, domainID); err != nil {
				last += fmt.Sprintf(" node%d(err=%v)", id, err)
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("schema %s did not converge on %v: %v;%s", domainID, ids, err, last)
	}
}

func (c *phaseDIntegrationCluster) waitForGraphNode(ctx context.Context, t *testing.T, spaceID, domainID, nodeID string, revision int64, firstName string) {
	t.Helper()
	ids := make([]consensus.NodeID, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	c.waitForGraphNodeOn(ctx, t, ids, spaceID, domainID, nodeID, revision, firstName)
}

func (c *phaseDIntegrationCluster) waitForGraphNodeOn(ctx context.Context, t *testing.T, ids []consensus.NodeID, spaceID, domainID, nodeID string, revision int64, firstName string) {
	t.Helper()
	leader := c.leaderForSpace(ctx, t, spaceID)
	for _, node := range c.nodes {
		node.graph.EnableExperimentalRaftNetworking(leader, nil, backend.Client{})
	}
	defer c.configureGraphLocalIDs()
	last := ""
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		last = ""
		for _, id := range ids {
			node := c.nodes[id]
			if node == nil {
				last += fmt.Sprintf(" node%d(missing)", id)
				return false
			}
			got, err := phaseDLocalGraphNode(ctx, node.graph, spaceID, domainID, nodeID, revision)
			value, ok := graphmodel.Property(got, "firstName")
			if err != nil || !ok || value != firstName {
				last += fmt.Sprintf(" node%d(value=%v ok=%v err=%v)", id, value, ok, err)
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("graph node %s did not converge to firstName=%q on %v: %v;%s", nodeID, firstName, ids, err, last)
	}
}

func (c *phaseDIntegrationCluster) waitForVectorStore(ctx context.Context, t *testing.T, key string) {
	t.Helper()
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		for _, node := range c.nodes {
			if !phaseDHasVectorStore(ctx, node.semantic, key) {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("vector store %q did not converge: %v", key, err)
	}
}

func (c *phaseDIntegrationCluster) waitForNoVectorStore(ctx context.Context, t *testing.T, key string) {
	t.Helper()
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		for _, node := range c.nodes {
			if phaseDHasVectorStore(ctx, node.semantic, key) {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("vector store %q deletion did not converge: %v", key, err)
	}
}

func phaseDLocalGraphNode(ctx context.Context, m *graphservice.Module, spaceID, domainID, nodeID string, revision int64) (graphmodel.Node, error) {
	tx := phaseDGraphTx(spaceID, domainID, revision)
	req := map[string]any{"op": "get_node", "space_id": spaceID, "id": nodeID, "tx": map[string]any{"ID": tx.ID, "SessionID": tx.SessionID, "PrincipalID": tx.PrincipalID, "SpaceID": tx.SpaceID, "DomainID": tx.DomainID, "Mode": string(tx.Mode), "State": string(tx.State), "BaseRevision": tx.BaseRevision}}
	payload, err := json.Marshal(req)
	if err != nil {
		return graphmodel.Node{}, err
	}
	raw, err := m.ExecuteLocalRaftGraphRead(ctx, spaceID, payload)
	if err != nil {
		return graphmodel.Node{}, err
	}
	var out struct {
		Node graphmodel.Node `json:"node"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return graphmodel.Node{}, err
	}
	return out.Node, nil
}

func phaseDHasVectorStore(ctx context.Context, m *semanticservice.Module, key string) bool {
	stores, err := m.GlobalManager().ListVectorStores(ctx)
	if err != nil {
		return false
	}
	for _, store := range stores {
		if store.Key == key {
			return true
		}
	}
	return false
}

func phaseDSpacePartition(t *testing.T, spaceID string, partitionCount uint32) uint32 {
	t.Helper()
	cmd, err := consensus.NewSpaceCommand(spacemodel.SpaceID(uuid.MustParse(spaceID)), partitionCount, wal.RecordType("graph.commit.v1"), nil, "partition-probe")
	if err != nil {
		t.Fatal(err)
	}
	return cmd.PartitionID
}

func phaseDContainsNodeID(ids []consensus.NodeID, want consensus.NodeID) bool {
	for _, id := range ids {
		if id == want {
			return true
		}
	}
	return false
}

func phaseDGraphTx(spaceID string, domainID string, baseRevision int64) sessionmodel.GraphTransaction {
	now := time.Now().UTC()
	return sessionmodel.GraphTransaction{ID: uuid.NewString(), SessionID: uuid.NewString(), PrincipalID: uuid.NewString(), SpaceID: spaceID, DomainID: domainID, Mode: sessionmodel.TransactionModeReadWrite, State: sessionmodel.TransactionStateActive, BaseRevision: baseRevision, CreatedAt: now, LastSeen: now, ExpiresAt: now.Add(time.Hour)}
}

func phaseDTestSchema(domainID graphmodel.DomainID) schemamodel.DomainSchema {
	return schemamodel.DomainSchema{Name: "phase-d", Version: "v1", DomainID: domainID, Mode: schemamodel.SchemaModeStrict, NodeTypes: []schemamodel.NodeType{{Name: "Person", Labels: []string{"Person"}, Properties: []schemamodel.FieldSpec{{Name: "firstName", Type: schemamodel.FieldTypeString, Required: true}}}}}
}
