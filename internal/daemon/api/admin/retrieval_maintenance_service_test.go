package admin

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	maintenancescheduler "github.com/myceldb/mycel/internal/maintenance/scheduler"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type maintenanceTestIndexes struct{ operations []indexmodel.OperationIntent }

func (f maintenanceTestIndexes) GetVersion(context.Context, indexservice.Scope, indexmodel.IndexVersionID, uint64) (indexmodel.Version, uint64, error) {
	return indexmodel.Version{}, 0, indexservice.ErrNotFound
}
func (f maintenanceTestIndexes) ListVersions(context.Context, indexservice.Scope, indexmodel.IndexID, []indexmodel.VersionLifecycle, uint64) ([]indexmodel.Version, uint64, error) {
	return nil, 1, nil
}
func (f maintenanceTestIndexes) GetOperation(_ context.Context, _ indexservice.Scope, id indexmodel.OperationID, _ uint64) (indexmodel.OperationIntent, uint64, error) {
	for _, operation := range f.operations {
		if operation.ID == id {
			return operation, operation.LogicalRevision, nil
		}
	}
	return indexmodel.OperationIntent{}, 0, indexservice.ErrNotFound
}
func (f maintenanceTestIndexes) ListOperations(context.Context, indexservice.Scope, []indexmodel.OperationState, uint64) ([]indexmodel.OperationIntent, uint64, error) {
	return append([]indexmodel.OperationIntent(nil), f.operations...), 1, nil
}

type maintenanceTestStore struct{}

func (maintenanceTestStore) Generations(context.Context) ([]indexmodel.Generation, error) {
	return nil, nil
}
func (maintenanceTestStore) Deactivate(context.Context, indexmodel.IndexVersionID, indexmodel.IndexPartitionID) (indexmodel.IndexGenerationID, error) {
	return "", nil
}
func (maintenanceTestStore) Retire(context.Context, indexmodel.IndexGenerationID) error { return nil }

type maintenanceTestRevisions struct{}

func (maintenanceTestRevisions) IndexBuildCurrentRevision(context.Context, string, string) (uint64, error) {
	return 7, nil
}
func (maintenanceTestRevisions) CompactEmbeddingVectors(context.Context, string, string) error {
	return nil
}

type maintenanceTestWorker struct {
	mu    sync.Mutex
	calls int
	wait  <-chan struct{}
}

func (f *maintenanceTestWorker) run(ctx context.Context) error {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	if f.wait == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.wait:
		return nil
	}
}
func (f *maintenanceTestWorker) RunScope(ctx context.Context, _ indexservice.Scope) error {
	return f.run(ctx)
}
func (f *maintenanceTestWorker) RunDomain(ctx context.Context, _, _ string) error {
	return f.run(ctx)
}
func (f *maintenanceTestWorker) RunEmbeddingDefinition(ctx context.Context, _, _, _ string) error {
	return f.run(ctx)
}
func (f *maintenanceTestWorker) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

type maintenanceTestSpaces struct {
	spaceservice.Manager
	mu           sync.Mutex
	capabilities []string
}

func (f *maintenanceTestSpaces) GetVisibleDomain(context.Context, string, string, string, string) (graphmodel.Domain, error) {
	return graphmodel.Domain{}, nil
}
func (f *maintenanceTestSpaces) AuthorizeDomainCapability(_ context.Context, _, _, _, capability string) error {
	f.mu.Lock()
	f.capabilities = append(f.capabilities, capability)
	f.mu.Unlock()
	return nil
}

func newMaintenanceTestService(t *testing.T, indexes maintenanceTestIndexes, indexWorker, schemaWorker *maintenanceTestWorker, spaces *maintenanceTestSpaces) *AdminRetrievalMaintenanceService {
	t.Helper()
	admission, err := maintenancescheduler.New(maintenancescheduler.Config{MaximumConcurrent: 2, MaximumPerDomain: 1, MaximumCPUUnits: 10, MaximumMemoryBytes: 16 << 20, MaximumIOBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewAdminRetrievalMaintenanceService(indexes, maintenanceTestStore{}, maintenanceTestRevisions{}, indexWorker, schemaWorker, admission, spaces, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func maintenanceTestContext() context.Context {
	return daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-1"})
}

func maintenanceTestScope() *commonv1.ResourceScope {
	return &commonv1.ResourceScope{SpaceId: "space-1", DomainId: "domain-1"}
}

func TestRetrievalMaintenanceReconciliationIsIdempotentAndUsesExactCapability(t *testing.T) {
	indexWorker, schemaWorker := &maintenanceTestWorker{}, &maintenanceTestWorker{}
	spaces := &maintenanceTestSpaces{}
	service := newMaintenanceTestService(t, maintenanceTestIndexes{}, indexWorker, schemaWorker, spaces)
	req := &adminv1.StartRetrievalReconciliationRequest{Scope: maintenanceTestScope(), IdempotencyKey: "retry-safe-1"}
	first, err := service.StartRetrievalReconciliation(maintenanceTestContext(), req)
	if err != nil {
		t.Fatal(err)
	}
	second, err := service.StartRetrievalReconciliation(maintenanceTestContext(), req)
	if err != nil {
		t.Fatal(err)
	}
	if first.GetOperation().GetOperationId() == "" || first.GetOperation().GetOperationId() != second.GetOperation().GetOperationId() {
		t.Fatalf("operation identities first=%q second=%q", first.GetOperation().GetOperationId(), second.GetOperation().GetOperationId())
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && (indexWorker.count() == 0 || schemaWorker.count() == 0) {
		time.Sleep(time.Millisecond)
	}
	if indexWorker.count() != 1 || schemaWorker.count() != 1 {
		t.Fatalf("worker calls index=%d schema=%d", indexWorker.count(), schemaWorker.count())
	}
	spaces.mu.Lock()
	defer spaces.mu.Unlock()
	for _, capability := range spaces.capabilities {
		if capability != "retrieval.maintenance.manage" {
			t.Fatalf("capability=%q", capability)
		}
	}
}

func TestRetrievalMaintenanceListTokenIsOpaqueAndRequestBound(t *testing.T) {
	now := time.Now().UTC()
	operations := []indexmodel.OperationIntent{
		{ID: "operation-1", Kind: indexmodel.OperationBuildVersion, State: indexmodel.OperationSucceeded, LogicalRevision: 1, CreateTime: now, UpdateTime: now},
		{ID: "operation-2", Kind: indexmodel.OperationBuildVersion, State: indexmodel.OperationSucceeded, LogicalRevision: 2, CreateTime: now.Add(time.Second), UpdateTime: now.Add(time.Second)},
	}
	service := newMaintenanceTestService(t, maintenanceTestIndexes{operations: operations}, &maintenanceTestWorker{}, &maintenanceTestWorker{}, &maintenanceTestSpaces{})
	response, err := service.ListRetrievalMaintenanceOperations(maintenanceTestContext(), &adminv1.ListRetrievalMaintenanceOperationsRequest{Scope: maintenanceTestScope(), PageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.GetOperations()) != 1 || response.GetNextPageToken() == "" {
		t.Fatalf("response=%+v", response)
	}
	if strings.Contains(response.GetNextPageToken(), "space-1") || strings.Contains(response.GetNextPageToken(), "operation") || strings.HasPrefix(response.GetNextPageToken(), "{") {
		t.Fatalf("page token is not opaque: %q", response.GetNextPageToken())
	}
	_, err = service.ListRetrievalMaintenanceOperations(maintenanceTestContext(), &adminv1.ListRetrievalMaintenanceOperationsRequest{Scope: maintenanceTestScope(), PageSize: 1, PageToken: response.GetNextPageToken(), State: []commonv1.OperationState{commonv1.OperationState_OPERATION_STATE_FAILED}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("cross-filter token code=%s err=%v", status.Code(err), err)
	}
}

func TestRetrievalMaintenanceCancelStopsNodeLocalWork(t *testing.T) {
	block := make(chan struct{})
	service := newMaintenanceTestService(t, maintenanceTestIndexes{}, &maintenanceTestWorker{wait: block}, &maintenanceTestWorker{wait: block}, &maintenanceTestSpaces{})
	started, err := service.StartRetrievalReconciliation(maintenanceTestContext(), &adminv1.StartRetrievalReconciliationRequest{Scope: maintenanceTestScope(), IdempotencyKey: "cancel-1"})
	if err != nil {
		t.Fatal(err)
	}
	cancelled, err := service.CancelRetrievalMaintenanceOperation(maintenanceTestContext(), &adminv1.CancelRetrievalMaintenanceOperationRequest{Scope: maintenanceTestScope(), OperationId: started.GetOperation().GetOperationId()})
	if err != nil {
		t.Fatal(err)
	}
	if cancelled.GetOperation().GetState() != commonv1.OperationState_OPERATION_STATE_CANCELLED {
		t.Fatalf("state=%s", cancelled.GetOperation().GetState())
	}
}
