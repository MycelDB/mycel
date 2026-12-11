package client

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	derived "github.com/myceldb/mycel/internal/derived/model"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	domaingraph "github.com/myceldb/mycel/internal/graph/model"
	daegraph "github.com/myceldb/mycel/internal/graph/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	daemonspace "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestMapProtoNodeExposesDomainAndDataRevisions(t *testing.T) {
	domainID := uuid.New()
	nodeID := uuid.New()
	ref := derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: nodeID.String(), Kind: derived.DataKindProperty, DynamicPath: "title"}
	node := domaingraph.Node{
		ID: domaingraph.NodeID(nodeID), DomainID: domaingraph.DomainID(domainID), EntityRevision: 9,
		DataRevisions: map[string]uint64{ref.Key(): 8, "invalid": 99},
	}
	mapped := mapProtoNode(node)
	if mapped.GetEntityRevision().GetConsistencyDomainId() != domainID.String() || mapped.GetEntityRevision().GetRevision() != 9 {
		t.Fatalf("entity revision = %+v", mapped.GetEntityRevision())
	}
	if len(mapped.GetDataRevisions()) != 1 || mapped.GetDataRevisions()[0].GetRevision().GetRevision() != 8 || mapped.GetDataRevisions()[0].GetRef().GetDynamicPath() != "title" {
		t.Fatalf("data revisions = %+v", mapped.GetDataRevisions())
	}
}

func TestMapProtoEdgeExposesDomainAndDataRevisions(t *testing.T) {
	domainID := uuid.New()
	edgeID := uuid.New()
	ref := derived.DataRef{EntityKind: derived.EntityKindEdge, EntityID: edgeID.String(), Kind: derived.DataKindPayload, DynamicPath: "weight"}
	edge := domaingraph.Edge{
		ID: domaingraph.EdgeID(edgeID), DomainID: domaingraph.DomainID(domainID), EntityRevision: 5,
		DataRevisions: map[string]uint64{ref.Key(): 4},
	}
	mapped := mapProtoEdge(edge)
	if mapped.GetEntityRevision().GetConsistencyDomainId() != domainID.String() || mapped.GetEntityRevision().GetRevision() != 5 {
		t.Fatalf("entity revision = %+v", mapped.GetEntityRevision())
	}
	if len(mapped.GetDataRevisions()) != 1 || mapped.GetDataRevisions()[0].GetRevision().GetRevision() != 4 || mapped.GetDataRevisions()[0].GetRef().GetDynamicPath() != "weight" {
		t.Fatalf("data revisions = %+v", mapped.GetDataRevisions())
	}
}

func TestReadContextValidation(t *testing.T) {
	domainRevision := &commonv1.DomainRevision{ConsistencyDomainId: "domain-1", Revision: 7}
	valid := []*commonv1.ReadContext{
		{Selector: &commonv1.ReadContext_Latest{Latest: &emptypb.Empty{}}},
		{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: domainRevision}},
		{Selector: &commonv1.ReadContext_MinimumRevision{MinimumRevision: domainRevision}},
		{Selector: &commonv1.ReadContext_ReadOnlyTransactionId{ReadOnlyTransactionId: "tx-1"}},
	}
	for _, readContext := range valid {
		if err := rejectUnsupportedStaleRead(&clientv1.ReadOptions{ReadContext: readContext}); err != nil {
			t.Fatalf("valid read context rejected: %v", err)
		}
	}
	invalid := []*commonv1.ReadContext{
		{},
		{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: &commonv1.DomainRevision{ConsistencyDomainId: "domain-1"}}},
		{Selector: &commonv1.ReadContext_ReadOnlyTransactionId{}},
	}
	for _, readContext := range invalid {
		err := rejectUnsupportedStaleRead(&clientv1.ReadOptions{ReadContext: readContext})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("invalid read context error = %v", err)
		}
	}
}

func TestEnforceReadContextPinsExistingTransaction(t *testing.T) {
	tx := sessionmodel.GraphTransaction{ID: "tx-1", DomainID: "domain-1", BaseRevision: 7, Mode: sessionmodel.TransactionModeReadOnly}
	exact := &clientv1.ReadOptions{ReadContext: &commonv1.ReadContext{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: &commonv1.DomainRevision{ConsistencyDomainId: "domain-1", Revision: 7}}}}
	if err := enforceReadContext(exact, "tx-1", tx); err != nil {
		t.Fatalf("exact context rejected: %v", err)
	}
	minimum := &clientv1.ReadOptions{ReadContext: &commonv1.ReadContext{Selector: &commonv1.ReadContext_MinimumRevision{MinimumRevision: &commonv1.DomainRevision{ConsistencyDomainId: "domain-1", Revision: 8}}}}
	if status.Code(enforceReadContext(minimum, "tx-1", tx)) != codes.FailedPrecondition {
		t.Fatal("minimum revision beyond transaction snapshot was accepted")
	}
	selected := &clientv1.ReadOptions{ReadContext: &commonv1.ReadContext{Selector: &commonv1.ReadContext_ReadOnlyTransactionId{ReadOnlyTransactionId: "tx-1"}}}
	if err := enforceReadContext(selected, "tx-1", tx); err != nil {
		t.Fatalf("read-only selector rejected: %v", err)
	}
	tx.Mode = sessionmodel.TransactionModeReadWrite
	if status.Code(enforceReadContext(selected, "tx-1", tx)) != codes.FailedPrecondition {
		t.Fatal("read-write transaction accepted as read-only selector")
	}
}

func TestResolveBeginReadRevisionRejectsBelowRetentionWatermark(t *testing.T) {
	readContext := &commonv1.ReadContext{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: &commonv1.DomainRevision{ConsistencyDomainId: "domain-1", Revision: 4}}}
	_, err := resolveBeginReadRevision(context.Background(), readContext, "domain-1", 5, 9, func() (int64, error) { return 9, nil })
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expired exact revision code=%v err=%v", status.Code(err), err)
	}
	for _, item := range status.Convert(err).Details() {
		if info, ok := item.(*errdetails.ErrorInfo); ok && info.GetReason() == "SNAPSHOT_EXPIRED" {
			return
		}
	}
	t.Fatalf("expired exact revision lacks SNAPSHOT_EXPIRED detail: %v", status.Convert(err).Details())
}

func TestEnforceReadContextRejectsExpiredSnapshotWithStructuredError(t *testing.T) {
	tx := sessionmodel.GraphTransaction{
		ID: "tx-expired", DomainID: "domain-1", BaseRevision: 7,
		Mode: sessionmodel.TransactionModeReadOnly, State: sessionmodel.TransactionStateExpired,
		ExpiresAt: time.Now().UTC().Add(-time.Second),
	}
	err := enforceReadContext(nil, tx.ID, tx)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("snapshot expiry code=%v err=%v", status.Code(err), err)
	}
	for _, item := range status.Convert(err).Details() {
		if info, ok := item.(*errdetails.ErrorInfo); ok && info.GetDomain() == "myceldb.io" && info.GetReason() == "SNAPSHOT_EXPIRED" {
			return
		}
	}
	t.Fatalf("snapshot expiry lacks ErrorInfo: %v", status.Convert(err).Details())
}

type changingSecurityRevisionProvider struct {
	daemonspace.Manager
	calls int
}

func (p *changingSecurityRevisionProvider) ReadSecurityRevisions(context.Context, string, string, string, string) (uint64, uint64, uint64, uint64, error) {
	p.calls++
	return uint64(p.calls), 2, 3, 4, nil
}

func TestReadSecurityBarrierRechecksBeforeReturning(t *testing.T) {
	provider := &changingSecurityRevisionProvider{}
	ctx, recorder := daegraph.WithReadMetadataRecorder(context.Background())
	tx := sessionmodel.GraphTransaction{
		PrincipalID: uuid.NewString(), AuthSessionID: uuid.NewString(),
		SpaceID: uuid.NewString(), DomainID: uuid.NewString(),
	}
	daegraph.RecordReadScope(ctx, tx.SpaceID, tx.DomainID)
	recheck, err := recordReadRevisionDependencies(ctx, provider, tx)
	if err != nil {
		t.Fatal(err)
	}
	if status.Code(recheck()) != codes.PermissionDenied {
		t.Fatal("security revision change was not rejected by the final recheck")
	}
	daegraph.RecordReadMetadata(ctx, daegraph.ReadMetadata{Consistency: daegraph.ReadConsistencyStrong})
	_, _, dependencies, err := daegraph.DecodeRevisionWitness(recorder.Summary().RevisionWitness)
	if err != nil || len(dependencies) != 4 {
		t.Fatalf("security witness dependencies=%+v err=%v", dependencies, err)
	}
}

type stableSecurityRevisionProvider struct{ daemonspace.Manager }

func (*stableSecurityRevisionProvider) ReadSecurityRevisions(context.Context, string, string, string, string) (uint64, uint64, uint64, uint64, error) {
	return 1, 2, 3, 4, nil
}

type changingGraphSecurityRevisionProvider struct {
	daegraph.Manager
	calls int
}

func (p *changingGraphSecurityRevisionProvider) DomainSecurityRevision(context.Context, string, string) (uint64, error) {
	p.calls++
	return uint64(p.calls), nil
}

func TestReadSecurityBarrierIncludesCurrentGraphSecurityOverlay(t *testing.T) {
	graphs := &changingGraphSecurityRevisionProvider{}
	ctx, recorder := withReadMetadataRecorder(context.Background(), graphs)
	tx := sessionmodel.GraphTransaction{PrincipalID: uuid.NewString(), AuthSessionID: uuid.NewString(), SpaceID: uuid.NewString(), DomainID: uuid.NewString()}
	daegraph.RecordReadScope(ctx, tx.SpaceID, tx.DomainID)
	recheck, err := recordReadRevisionDependencies(ctx, &stableSecurityRevisionProvider{}, tx)
	if err != nil {
		t.Fatal(err)
	}
	if status.Code(recheck()) != codes.PermissionDenied {
		t.Fatal("graph security overlay change was not rejected by the final recheck")
	}
	daegraph.RecordReadMetadata(ctx, daegraph.ReadMetadata{Consistency: daegraph.ReadConsistencyStrong})
	_, _, dependencies, err := daegraph.DecodeRevisionWitness(recorder.Summary().RevisionWitness)
	if err != nil || len(dependencies) != 5 {
		t.Fatalf("security witness dependencies=%+v err=%v", dependencies, err)
	}
}

func TestProtoReadMetadataUsesDomainRevisionNotRaftIndex(t *testing.T) {
	mapped := protoReadMetadata(&daegraph.ReadMetadata{
		Consistency: daegraph.ReadConsistencyStrong,
		DomainID:    "domain-1", ObservedRevision: 12, ReadIndex: 99, AppliedIndex: 98,
	})
	if mapped.GetServedRevision().GetRevision() != 12 || mapped.GetVisibleRevision().GetRevision() != 12 {
		t.Fatalf("domain revisions = served=%+v visible=%+v", mapped.GetServedRevision(), mapped.GetVisibleRevision())
	}
	if mapped.GetServedRevision().GetRevision() == mapped.GetReadIndex() {
		t.Fatal("public domain revision was populated from Raft read index")
	}
}
