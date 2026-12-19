package app

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Use real daemon startup: built-ins are seeded before enabling Raft, so
// equality must include the leader's timestamps and ETags, not just the keys.
func TestEmbeddingCatalogReadsThroughSystemFollowers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	cluster := newOutcomeDaemonCluster(t)
	for _, node := range cluster {
		node.start(t)
	}
	callers := make(map[int]context.Context, len(cluster))
	apis := make(map[int]adminv1.AdminEmbeddingTypeServiceClient, len(cluster))
	for _, node := range cluster {
		node.waitReady(t, ctx)
		callers[node.id] = node.login(t, ctx, "admin")
		apis[node.id] = adminv1.NewAdminEmbeddingTypeServiceClient(node.conn)
	}
	leader, term := waitEmbeddingCatalogLeader(t, ctx, cluster, callers, 0)
	leaderCtx, leaderAPI := callers[leader], apis[leader]
	list := &adminv1.ListEmbeddingTypesRequest{PageSize: 100}
	expected, err := leaderAPI.ListEmbeddingTypes(leaderCtx, list)
	if err != nil || len(expected.GetEmbeddingTypes()) != 3 {
		t.Fatalf("initial leader catalog has %d types, err=%v", len(expected.GetEmbeddingTypes()), err)
	}
	missing := &adminv1.GetEmbeddingTypeRequest{EmbeddingTypeId: uuid.NewString()}
	for _, node := range cluster {
		api := apis[node.id]
		if res, err := api.ListEmbeddingTypes(ctx, list); res != nil || status.Code(err) != codes.Unauthenticated {
			t.Fatalf("node %d accepted unauthenticated list: %v", node.id, err)
		}
		if res, err := api.ListEmbeddingTypes(callers[node.id], list); err != nil || !proto.Equal(res, expected) {
			t.Fatalf("node %d list does not match System leader %d (including ETags): %v", node.id, leader, err)
		}
		for _, item := range expected.GetEmbeddingTypes() {
			if point, err := api.GetEmbeddingType(callers[node.id], &adminv1.GetEmbeddingTypeRequest{EmbeddingTypeId: item.GetEmbeddingTypeId()}); err != nil || !proto.Equal(point.GetEmbeddingType(), item) {
				t.Fatalf("node %d get %s does not match leader %d: %v", node.id, item.GetKey(), leader, err)
			}
		}
		if point, err := api.GetEmbeddingType(callers[node.id], missing); point != nil || status.Code(err) != codes.NotFound {
			t.Fatalf("node %d missing type: %v", node.id, err)
		}
	}

	follower := cluster[leader%len(cluster)]
	followerAPI := apis[follower.id]
	principals := adminv1.NewAdminPrincipalServiceClient(cluster[leader-1].conn)
	password := outcomeTestPassword
	reader, err := principals.CreatePrincipal(leaderCtx, &adminv1.CreatePrincipalRequest{
		Username: "catalog-reader", Password: &password, Type: commonv1.PrincipalType_PRINCIPAL_TYPE_HUMAN, LoginEnabled: true,
		CapabilityGrants: []*adminv1.InitialPrincipalCapabilityGrant{{Capability: commonv1.Capability_CAPABILITY_EMBEDDING_TYPE_READ, Scope: &commonv1.AccessScope{Type: commonv1.AccessScopeType_ACCESS_SCOPE_TYPE_SYSTEM}}},
	})
	if err != nil || len(reader.GetCapabilityGrants()) != 1 {
		t.Fatalf("create catalog-only reader: %v", err)
	}
	login, err := commonv1.NewAuthServiceClient(follower.conn).Login(ctx, &commonv1.LoginRequest{Username: "catalog-reader", Password: password})
	if err != nil {
		t.Fatalf("login original caller at follower: %v", err)
	}
	readerCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+login.GetAccessToken())
	first := &adminv1.ListEmbeddingTypesRequest{PageSize: 1}
	page, err := leaderAPI.ListEmbeddingTypes(leaderCtx, first)
	if err != nil || page.GetNextPageToken() == "" {
		t.Fatalf("leader first page lacks a continuation: %v", err)
	}
	if got, err := followerAPI.ListEmbeddingTypes(readerCtx, first); err != nil || !proto.Equal(got, page) {
		t.Fatalf("catalog-only caller's follower page differs from leader: %v", err)
	}
	second := &adminv1.ListEmbeddingTypesRequest{PageSize: 1, PageToken: page.GetNextPageToken()}
	page2, err := leaderAPI.ListEmbeddingTypes(leaderCtx, second)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := followerAPI.ListEmbeddingTypes(readerCtx, second); err != nil || !proto.Equal(got, page2) {
		t.Fatalf("follower continuation differs from leader: %v", err)
	}
	if _, err := principals.RevokePrincipalSession(leaderCtx, &adminv1.RevokePrincipalSessionRequest{PrincipalId: reader.GetPrincipal().GetPrincipalId(), AuthSessionId: login.GetAuthSessionId()}); err != nil {
		t.Fatalf("revoke original follower session on leader: %v", err)
	}
	if got, err := followerAPI.ListEmbeddingTypes(readerCtx, list); got != nil || status.Code(err) != codes.Unauthenticated {
		t.Fatalf("revoked session received a follower result: %v", err)
	}
	if point, err := followerAPI.GetEmbeddingType(readerCtx, missing); point != nil || status.Code(err) != codes.Unauthenticated {
		t.Fatalf("revoked session received a follower absence: %v", err)
	}
	readerCtx = follower.login(t, ctx, "catalog-reader")
	if _, err := principals.RevokePrincipalCapability(leaderCtx, &adminv1.RevokePrincipalCapabilityRequest{PrincipalId: reader.GetPrincipal().GetPrincipalId(), CapabilityGrantId: reader.GetCapabilityGrants()[0].GetCapabilityGrantId()}); err != nil {
		t.Fatalf("revoke catalog read grant: %v", err)
	}
	if got, err := followerAPI.ListEmbeddingTypes(readerCtx, list); got != nil || status.Code(err) != codes.PermissionDenied {
		t.Fatalf("caller without system catalog grant received a follower result: %v", err)
	}

	// Commit a new type through Raft, not by modifying the independently
	// seeded built-ins. It must be readable through the follower immediately.
	created, err := leaderAPI.CreateEmbeddingType(leaderCtx, &adminv1.CreateEmbeddingTypeRequest{
		Key: "raft-fixture", DisplayName: "Raft Fixture", SpaceId: "fixture/space/v1", Dimensions: 8, IdempotencyKey: "create-raft-fixture",
		NumericalContract: &adminv1.EmbeddingNumericalContract{
			ComponentFormat: adminv1.EmbeddingComponentFormat_EMBEDDING_COMPONENT_FORMAT_FLOAT32,
			Metric:          adminv1.EmbeddingMetric_EMBEDDING_METRIC_COSINE, Normalization: adminv1.EmbeddingNormalization_EMBEDDING_NORMALIZATION_NONE,
			PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true, UnitL2Tolerance: 1e-4,
		},
	})
	if err != nil {
		t.Fatalf("commit fixture type: %v", err)
	}
	get := &adminv1.GetEmbeddingTypeRequest{EmbeddingTypeId: created.GetEmbeddingType().GetEmbeddingTypeId()}
	point, err := followerAPI.GetEmbeddingType(callers[follower.id], get)
	if err != nil || !proto.Equal(point.GetEmbeddingType(), created.GetEmbeddingType()) {
		t.Fatalf("follower did not read the committed type: %v", err)
	}
	updated, err := leaderAPI.UpdateEmbeddingTypeMetadata(leaderCtx, &adminv1.UpdateEmbeddingTypeMetadataRequest{
		EmbeddingTypeId: get.GetEmbeddingTypeId(), DisplayName: "Updated Fixture", IdempotencyKey: "update-raft-fixture",
		Precondition: &commonv1.EtagPrecondition{Etag: point.GetEmbeddingType().GetEtag()},
	})
	if err != nil || updated.GetEmbeddingType().GetDisplayName() != "Updated Fixture" {
		t.Fatalf("leader update using the follower read ETag: %v", err)
	}
	if got, err := followerAPI.GetEmbeddingType(callers[follower.id], get); err != nil || !proto.Equal(got.GetEmbeddingType(), updated.GetEmbeddingType()) {
		t.Fatalf("follower did not read the committed update: %v", err)
	}

	// Stop only the fixture's leader, and locate the new System leader without
	// making or retrying catalog calls during the election.
	cluster[leader-1].stop(t)
	survivors := []*outcomeDaemon{follower, cluster[(leader+1)%len(cluster)]}
	replacement, _ := waitEmbeddingCatalogLeader(t, ctx, survivors, callers, term)
	newList, err := apis[replacement].ListEmbeddingTypes(callers[replacement], list)
	if err != nil || len(newList.GetEmbeddingTypes()) != 4 {
		t.Fatalf("new System leader did not return the catalog: %v", err)
	}
	for _, node := range survivors {
		if node.id != replacement {
			if got, err := apis[node.id].ListEmbeddingTypes(callers[node.id], list); err != nil || !proto.Equal(got, newList) {
				t.Fatalf("after failover follower %d does not match leader %d: %v", node.id, replacement, err)
			}
			node.stop(t)
		}
	}
	withoutQuorum, cancelRead := context.WithTimeout(callers[replacement], 600*time.Millisecond)
	defer cancelRead()
	if got, err := apis[replacement].ListEmbeddingTypes(withoutQuorum, list); got != nil || (status.Code(err) != codes.Unavailable && status.Code(err) != codes.DeadlineExceeded) {
		t.Fatalf("leader returned data without a System quorum: %v", err)
	}
}

func waitEmbeddingCatalogLeader(t *testing.T, ctx context.Context, nodes []*outcomeDaemon, callers map[int]context.Context, priorTerm uint64) (int, uint64) {
	t.Helper()
	for {
		var leader, term uint64
		for _, node := range nodes {
			call, cancel := context.WithTimeout(callers[node.id], time.Second)
			groups, err := node.groupStatuses(call)
			cancel()
			system := groups[string(consensus.SystemGroupID)]
			id, epoch := system.GetLeaderNodeId(), system.GetTerm()
			if err != nil || id == 0 || epoch <= priorTerm || (leader != 0 && (id != leader || epoch != term)) {
				leader = 0
				break
			}
			leader, term = id, epoch
		}
		for _, node := range nodes {
			if leader == uint64(node.id) {
				return node.id, term
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("live fixture nodes did not agree on a System leader after term %d", priorTerm)
		case <-time.After(30 * time.Millisecond):
		}
	}
}
