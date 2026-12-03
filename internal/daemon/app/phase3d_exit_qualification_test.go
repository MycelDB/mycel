package app

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	derived "github.com/myceldb/mycel/internal/derived/model"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	"github.com/myceldb/mycel/internal/identity/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
)

func TestPhaseDClaimReconciliationAcrossSplitLeadersAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cluster := newPhaseDIntegrationCluster(t, 1)
	cluster.start(ctx, t)
	defer cluster.close()
	cluster.waitForLeaders(ctx, t)

	created, err := cluster.nodes[1].space.CreateSpaceWithResult(ctx, spaceservice.CreateSpaceInput{Name: "schema claim reconciliation", OwnerPrincipalID: identity.PrincipalID(uuid.NewString())})
	if err != nil {
		t.Fatal(err)
	}
	spaceID := created.Space.SpaceID.String()
	domainID := created.Domain.ID
	cluster.waitForSpace(ctx, t, spaceID)
	partitionGroupID := consensus.PartitionGroupID(phaseDSpacePartition(t, spaceID, cluster.partitionCount))
	partitionLeader := cluster.leaderForSpace(ctx, t, spaceID)
	if err := cluster.nodes[partitionLeader].schema.PutDomainSchema(ctx, phaseDTestSchema(domainID)); err != nil {
		t.Fatal(err)
	}
	cluster.waitForSchema(ctx, t, domainID)

	systemLeader := cluster.systemLeader(ctx, t)
	typeItem, err := cluster.nodes[systemLeader].catalog.CreateEmbeddingType(ctx, catalogservice.CreateEmbeddingTypeInput{
		ID:          catalogmodel.EmbeddingTypeID(uuid.NewString()),
		Key:         "phase-d-claims",
		DisplayName: "Phase D Claims",
		SpaceID:     spaceID,
		Dimensions:  8,
		NumericalContract: catalogmodel.NumericalContract{
			ComponentFormat:          catalogmodel.ComponentFloat32,
			Metric:                   catalogmodel.MetricCosine,
			Normalization:            catalogmodel.NormalizationNone,
			PreserveFiniteSubnormals: true,
			PreserveSignedZeroBytes:  true,
			UnitL2Tolerance:          1e-4,
		},
		IdempotencyKey: "phase-d-claims-type",
	})
	if err != nil {
		t.Fatal(err)
	}

	scope := schemaservice.DomainCatalogScope{SpaceID: spaceID, DomainID: domainID}
	definitionID := definition.ID(uuid.NewString())
	versionID := definition.VersionID(uuid.NewString())
	claimID := catalogmodel.UsageClaimID(uuid.NewString())
	root := catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: string(definitionID), VersionID: string(versionID), SpaceID: spaceID, DomainID: domainID.String()}
	claim, err := cluster.nodes[systemLeader].catalog.ReserveUsageClaim(ctx, catalogservice.ReserveUsageClaimInput{ID: claimID, EmbeddingTypeID: typeItem.ID, OwnerPartitionID: cluster.nodes[partitionLeader].schema.CatalogOwnerPartitionID(domainID), Root: root, RootClass: catalogmodel.ClaimRootDefinitionVersion, OperationIdentity: "phase-d-reserve-before-local-bind"})
	if err != nil {
		t.Fatal(err)
	}
	if claim.State != catalogmodel.ClaimReserved {
		t.Fatalf("reserved claim=%+v", claim)
	}
	parent, err := cluster.nodes[partitionLeader].schema.CreateEmbeddingDefinition(ctx, schemaservice.CreateEmbeddingDefinitionInput{Scope: scope, ID: definitionID, Key: "phase-d-definition", DisplayName: "Phase D Definition", IdempotencyKey: "phase-d-definition"})
	if err != nil {
		t.Fatal(err)
	}
	version, err := cluster.nodes[partitionLeader].schema.CreateEmbeddingDefinitionVersion(ctx, schemaservice.CreateEmbeddingDefinitionVersionInput{
		Scope:                     scope,
		DefinitionID:              definitionID,
		ID:                        versionID,
		EmbeddingTypeID:           string(typeItem.ID),
		EmbeddingTypeFingerprint:  typeItem.StructuralFingerprint,
		EmbeddingTypeUsageClaimID: string(claimID),
		GenerationMode:            definition.GenerationExternal,
		FieldBindings: []definition.FieldBinding{{OutputName: "firstName", Source: definition.SourceSelector{
			ValueKind:   definition.SourceDynamicPath,
			DynamicPath: "properties.firstName",
			Cardinality: definition.SourceSingle,
		}}},
		DefinitionExpectedETag: parent.ETag,
		IdempotencyKey:         "phase-d-definition-version",
	})
	if err != nil {
		t.Fatal(err)
	}

	newSystemLeader := systemLeader%3 + 1
	cluster.promoteGroup(ctx, t, consensus.SystemGroupID, newSystemLeader)
	partitionTarget := phaseDDistinctLeader(cluster.peers, partitionLeader, newSystemLeader)
	partitionLeader = cluster.promoteGroup(ctx, t, partitionGroupID, partitionTarget)
	if partitionLeader == newSystemLeader {
		t.Fatalf("qualification requires split leaders, both are node %d", partitionLeader)
	}
	reconciler := catalogservice.NewClaimReconciler(catalogservice.ClaimReconcilerConfig{Enabled: true}, cluster.nodes[partitionLeader].catalog, catalogClaimRootReader{schema: cluster.nodes[partitionLeader].schema})
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		_ = reconciler.RunOnce(ctx)
		current, readErr := cluster.nodes[newSystemLeader].catalog.GetUsageClaim(ctx, claimID)
		return readErr == nil && current.State == catalogmodel.ClaimBound
	}); err != nil {
		t.Fatalf("lost bind acknowledgement did not reconcile across split leaders: %v", err)
	}

	version, err = cluster.nodes[partitionLeader].schema.SetEmbeddingDefinitionVersionLifecycle(ctx, scope, version.ID, catalogmodel.LifecycleDeprecated, version.ETag, "phase-d-deprecate-version")
	if err != nil {
		t.Fatal(err)
	}
	version, err = cluster.nodes[partitionLeader].schema.SetEmbeddingDefinitionVersionLifecycle(ctx, scope, version.ID, catalogmodel.LifecycleRetired, version.ETag, "phase-d-retire-version")
	if err != nil {
		t.Fatal(err)
	}
	if _, tombstones, err := cluster.nodes[partitionLeader].schema.DeleteEmbeddingDefinition(ctx, scope, definitionID, parent.ETag, "phase-d-delete-definition"); err != nil {
		t.Fatal(err)
	} else if len(tombstones) != 1 || tombstones[0].State != catalogmodel.LocalClaimDeleted {
		t.Fatalf("delete tombstones=%+v", tombstones)
	}
	partitionLeader = cluster.promoteGroup(ctx, t, partitionGroupID, phaseDDistinctLeader(cluster.peers, partitionLeader, newSystemLeader))
	reconciler = catalogservice.NewClaimReconciler(catalogservice.ClaimReconcilerConfig{Enabled: true}, cluster.nodes[partitionLeader].catalog, catalogClaimRootReader{schema: cluster.nodes[partitionLeader].schema})
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		_ = reconciler.RunOnce(ctx)
		current, readErr := cluster.nodes[newSystemLeader].catalog.GetUsageClaim(ctx, claimID)
		return readErr == nil && current.State == catalogmodel.ClaimReleased
	}); err != nil {
		t.Fatalf("lost release acknowledgement did not reconcile: %v", err)
	}

	abandonedClaimID := catalogmodel.UsageClaimID(uuid.NewString())
	abandonedRoot := catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: uuid.NewString(), VersionID: uuid.NewString(), SpaceID: spaceID, DomainID: domainID.String()}
	if _, err := cluster.nodes[newSystemLeader].catalog.ReserveUsageClaim(ctx, catalogservice.ReserveUsageClaimInput{ID: abandonedClaimID, EmbeddingTypeID: typeItem.ID, OwnerPartitionID: cluster.nodes[partitionLeader].schema.CatalogOwnerPartitionID(domainID), Root: abandonedRoot, RootClass: catalogmodel.ClaimRootDefinitionVersion, OperationIdentity: "phase-d-ambiguous-reserve"}); err != nil {
		t.Fatal(err)
	}
	if err := cluster.nodes[partitionLeader].schema.RecordAbandonedEmbeddingDefinitionClaim(ctx, scope, catalogmodel.LocalClaimTombstone{UsageClaimID: string(abandonedClaimID), EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, Root: abandonedRoot, State: catalogmodel.LocalClaimAbandoned, Diagnostic: "reserve response was ambiguous"}, "phase-d-abandoned-reserve"); err != nil {
		t.Fatal(err)
	}
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		_ = reconciler.RunOnce(ctx)
		current, readErr := cluster.nodes[newSystemLeader].catalog.GetUsageClaim(ctx, abandonedClaimID)
		return readErr == nil && current.State == catalogmodel.ClaimReleased
	}); err != nil {
		t.Fatalf("ambiguous reserve cleanup did not reconcile: %v", err)
	}

	missingClaimID := catalogmodel.UsageClaimID(uuid.NewString())
	missingRoot := catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: uuid.NewString(), VersionID: uuid.NewString(), SpaceID: spaceID, DomainID: domainID.String()}
	if _, err := cluster.nodes[newSystemLeader].catalog.ReserveUsageClaim(ctx, catalogservice.ReserveUsageClaimInput{ID: missingClaimID, EmbeddingTypeID: typeItem.ID, OwnerPartitionID: cluster.nodes[partitionLeader].schema.CatalogOwnerPartitionID(domainID), Root: missingRoot, RootClass: catalogmodel.ClaimRootDefinitionVersion, OperationIdentity: "phase-d-missing-root"}); err != nil {
		t.Fatal(err)
	}
	finalSystemLeader := phaseDDistinctLeader(cluster.peers, newSystemLeader, partitionLeader)
	cluster.promoteGroup(ctx, t, consensus.SystemGroupID, finalSystemLeader)
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		_ = reconciler.RunOnce(ctx)
		current, readErr := cluster.nodes[finalSystemLeader].catalog.GetUsageClaim(ctx, missingClaimID)
		return readErr == nil && current.State == catalogmodel.ClaimUnresolved && current.Diagnostic != ""
	}); err != nil {
		t.Fatalf("missing root did not become an unresolved fence: %v", err)
	}
	currentType, err := cluster.nodes[finalSystemLeader].catalog.GetEmbeddingType(ctx, typeItem.ID)
	if err != nil {
		t.Fatal(err)
	}
	deprecated, err := cluster.nodes[finalSystemLeader].catalog.DeprecateEmbeddingType(ctx, currentType.ID, currentType.ETag, "phase-d unresolved claim fence", "phase-d-deprecate-type")
	if err != nil {
		t.Fatal(err)
	}
	_, retirement, err := cluster.nodes[finalSystemLeader].catalog.RequestRetireEmbeddingType(ctx, deprecated.ID, deprecated.ETag, "phase-d-retire-type")
	if err != nil {
		t.Fatal(err)
	}
	if retirement.State != catalogmodel.CatalogOperationWaitingForConfirmation {
		t.Fatalf("retirement=%+v", retirement)
	}

	cluster.restart(ctx, t)
	cluster.waitForLeaders(ctx, t)
	systemLeader = cluster.systemLeader(ctx, t)
	restoredClaim, err := cluster.nodes[systemLeader].catalog.GetUsageClaim(ctx, missingClaimID)
	if err != nil {
		t.Fatal(err)
	}
	restoredOperation, err := cluster.nodes[systemLeader].catalog.GetCatalogOperation(ctx, retirement.ID)
	if err != nil {
		t.Fatal(err)
	}
	if restoredClaim.State != catalogmodel.ClaimUnresolved || restoredClaim.Diagnostic == "" || restoredOperation.State != catalogmodel.CatalogOperationWaitingForConfirmation {
		t.Fatalf("restored claim=%+v operation=%+v", restoredClaim, restoredOperation)
	}
}

type phaseDBackfillScopes []schemaservice.DomainCatalogScope

func (s phaseDBackfillScopes) ListSchemaBackfillScopes(context.Context) ([]schemaservice.DomainCatalogScope, error) {
	return append([]schemaservice.DomainCatalogScope(nil), s...), nil
}

func TestPhaseDBackfillCrashAfterGraphCommitReclaimsIdempotently(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cluster := newPhaseDIntegrationCluster(t, 1)
	cluster.start(ctx, t)
	defer cluster.close()
	cluster.waitForLeaders(ctx, t)

	created, err := cluster.nodes[1].space.CreateSpaceWithResult(ctx, spaceservice.CreateSpaceInput{Name: "schema backfill crash", OwnerPrincipalID: identity.PrincipalID(uuid.NewString())})
	if err != nil {
		t.Fatal(err)
	}
	spaceID := created.Space.SpaceID.String()
	domainID := created.Domain.ID
	cluster.waitForSpace(ctx, t, spaceID)
	partitionGroupID := consensus.PartitionGroupID(phaseDSpacePartition(t, spaceID, cluster.partitionCount))
	leader := cluster.leaderForSpace(ctx, t, spaceID)
	initial := fmt.Sprintf("schema \"phase-d\" version \"v1\" mode permissive domain %s\nnode Person {\n  firstName: string required\n}", domainID)
	if err := cluster.nodes[leader].schema.PutDomainSchemaGWL(ctx, domainID, initial); err != nil {
		t.Fatal(err)
	}
	cluster.waitForSchema(ctx, t, domainID)
	createTx := phaseDGraphTx(spaceID, domainID.String(), 1)
	node, err := cluster.nodes[leader].graph.CreateNode(ctx, createTx, graphmodel.NodeInput{Labels: []string{"Person"}, Properties: map[string]any{"firstName": "Ada", "summary": "crash-safe"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.nodes[leader].graph.CommitTransactionGraph(ctx, createTx); err != nil {
		t.Fatal(err)
	}
	plannedSource := fmt.Sprintf("schema \"phase-d\" version \"v2\" mode permissive domain %s\nnode Person {\n  firstName: string required\n  summary?: string promote properties.summary backfill\n}", domainID)
	base := uint64(2)
	plan, err := cluster.nodes[leader].schema.PlanSchema(ctx, domainID, plannedSource, &base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.nodes[leader].schema.ApplySchemaPlan(ctx, domainID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "phase-d-crash-backfill"); err != nil {
		t.Fatal(err)
	}
	scope := schemaservice.DomainCatalogScope{SpaceID: spaceID, DomainID: domainID}
	actions, err := cluster.nodes[leader].schema.ListSchemaBackfillActions(ctx, scope, schemamodel.SchemaBackfillPending)
	if err != nil || len(actions) != 1 {
		t.Fatalf("actions=%+v err=%v", actions, err)
	}
	leased, err := cluster.nodes[leader].schema.AcquireSchemaBackfillAction(ctx, schemaservice.AcquireSchemaBackfillInput{Scope: scope, ID: actions[0].ID, WorkerID: "crashed-worker", LeaseDuration: 5 * time.Second, IdempotencyKey: "phase-d-crashed-worker"})
	if err != nil {
		t.Fatal(err)
	}
	value, err := cluster.nodes[leader].schema.GetDomainSchema(ctx, domainID)
	if err != nil {
		t.Fatal(err)
	}
	result, err := (schemaBackfillGraphExecutor{graph: cluster.nodes[leader].graph}).ExecuteSchemaBackfill(ctx, schemaservice.SchemaBackfillExecutionInput{Scope: scope, Schema: value, Action: leased, BatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Complete || result.ProcessedDelta != 1 || result.Checkpoint == "" {
		t.Fatalf("lost worker result=%+v", result)
	}
	stillRunning, err := cluster.nodes[leader].schema.GetSchemaBackfillAction(ctx, scope, leased.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stillRunning.State != schemamodel.SchemaBackfillRunning || stillRunning.Checkpoint != "" || stillRunning.LeaseGeneration != 1 {
		t.Fatalf("crashed worker unexpectedly checkpointed: %+v", stillRunning)
	}

	newLeader := phaseDDistinctLeader(cluster.peers, leader, 0)
	leader = cluster.promoteGroup(ctx, t, partitionGroupID, newLeader)
	worker := schemaservice.NewSchemaBackfillWorker(schemaservice.SchemaBackfillWorkerConfig{Enabled: true, WorkerID: "recovery-worker", LeaseDuration: 5 * time.Second, RetryDelay: 5 * time.Second, BatchSize: 10}, cluster.nodes[leader].schema, phaseDBackfillScopes{scope}, schemaBackfillLeaderGate{graph: cluster.nodes[leader].graph}, schemaBackfillGraphExecutor{graph: cluster.nodes[leader].graph})
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	beforeExpiry, err := cluster.nodes[leader].schema.GetSchemaBackfillAction(ctx, scope, leased.ID)
	if err != nil {
		t.Fatal(err)
	}
	if beforeExpiry.LeaseGeneration != 1 || beforeExpiry.LeaseOwner != "crashed-worker" {
		t.Fatalf("unexpired lease was reclaimed: %+v", beforeExpiry)
	}
	if delay := time.Until(leased.LeaseExpireTime.Add(100 * time.Millisecond)); delay > 0 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(delay):
		}
	}
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	completed, err := cluster.nodes[leader].schema.GetSchemaBackfillAction(ctx, scope, leased.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != schemamodel.SchemaBackfillComplete || completed.LeaseGeneration != 2 || completed.LeaseOwner != "" {
		t.Fatalf("recovered action=%+v", completed)
	}
	assertPhaseDPromotedNode(t, ctx, cluster.nodes[leader], scope, node.ID.String(), actions[0])

	cluster.restart(ctx, t)
	cluster.waitForLeaders(ctx, t)
	cluster.waitForSpace(ctx, t, spaceID)
	cluster.waitForSchema(ctx, t, domainID)
	leader = cluster.leaderForSpace(ctx, t, spaceID)
	restored, err := cluster.nodes[leader].schema.GetSchemaBackfillAction(ctx, scope, leased.ID)
	if err != nil {
		t.Fatal(err)
	}
	if restored.State != schemamodel.SchemaBackfillComplete || restored.LeaseGeneration != 2 {
		t.Fatalf("restored action=%+v", restored)
	}
	assertPhaseDPromotedNode(t, ctx, cluster.nodes[leader], scope, node.ID.String(), actions[0])
}

func phaseDDistinctLeader(peers []consensus.NodeID, excluded ...consensus.NodeID) consensus.NodeID {
	for _, candidate := range peers {
		blocked := false
		for _, id := range excluded {
			if candidate == id {
				blocked = true
				break
			}
		}
		if !blocked {
			return candidate
		}
	}
	panic("no distinct phase D leader available")
}

func assertPhaseDPromotedNode(t *testing.T, ctx context.Context, node *phaseDIntegrationNode, scope schemaservice.DomainCatalogScope, nodeID string, action schemamodel.SchemaBackfillAction) {
	t.Helper()
	revision, err := node.graph.CurrentDomainRevision(ctx, scope.SpaceID, scope.DomainID.String())
	if err != nil {
		t.Fatal(err)
	}
	readTx := sessionmodel.GraphTransaction{ID: uuid.NewString(), SpaceID: scope.SpaceID, DomainID: scope.DomainID.String(), Mode: sessionmodel.TransactionModeReadOnly, State: sessionmodel.TransactionStateActive, BaseRevision: revision}
	stored, err := node.graph.GetNode(ctx, readTx, nodeID)
	if err != nil {
		t.Fatal(err)
	}
	stable := derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: nodeID, Kind: derived.DataKindProperty, FieldID: action.Target.VersionID}
	dynamic := derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: nodeID, Kind: derived.DataKindProperty, DynamicPath: "summary"}
	if stored.Properties["summary"] != "crash-safe" {
		t.Fatalf("stored properties=%+v", stored.Properties)
	}
	if _, ok := stored.CanonicalFields[stable.Key()]; !ok {
		t.Fatalf("stable field missing after recovery: %+v", stored.CanonicalFields)
	}
	if _, ok := stored.CanonicalFields[dynamic.Key()]; ok {
		t.Fatalf("dynamic field remains after recovery: %+v", stored.CanonicalFields)
	}
}
