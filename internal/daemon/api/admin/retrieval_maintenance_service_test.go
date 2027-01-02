package admin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	maintenancescheduler "github.com/myceldb/mycel/internal/maintenance/scheduler"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type maintenanceTestIndexes struct {
	operations []indexmodel.OperationIntent
	state      *maintenanceTestCatalog
}

type maintenanceTestCatalog struct {
	mu          sync.Mutex
	maintenance map[indexmodel.OperationID]indexmodel.MaintenanceOperation
	revision    uint64
}

func (f *maintenanceTestIndexes) catalog() *maintenanceTestCatalog {
	if f.state == nil {
		f.state = &maintenanceTestCatalog{maintenance: map[indexmodel.OperationID]indexmodel.MaintenanceOperation{}}
	}
	return f.state
}

func (f *maintenanceTestIndexes) CreateMaintenanceOperation(_ context.Context, input indexservice.CreateMaintenanceOperationInput) (indexmodel.MaintenanceOperation, uint64, error) {
	catalog := f.catalog()
	catalog.mu.Lock()
	defer catalog.mu.Unlock()
	if existing, ok := catalog.maintenance[input.Operation.ID]; ok {
		if existing.RequestDigest != input.Operation.RequestDigest {
			return indexmodel.MaintenanceOperation{}, 0, indexservice.ErrIdempotencyConflict
		}
		return existing, catalog.revision, nil
	}
	catalog.revision++
	operation := input.Operation
	operation.LogicalRevision = catalog.revision
	operation.CreateTime = time.Now().UTC()
	operation.UpdateTime = operation.CreateTime
	if err := operation.Validate(); err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	catalog.maintenance[operation.ID] = operation
	return operation, catalog.revision, nil
}

func (f *maintenanceTestIndexes) GetMaintenanceOperation(_ context.Context, _ indexservice.Scope, id indexmodel.OperationID, _ uint64) (indexmodel.MaintenanceOperation, uint64, error) {
	catalog := f.catalog()
	catalog.mu.Lock()
	defer catalog.mu.Unlock()
	operation, ok := catalog.maintenance[id]
	if !ok {
		return indexmodel.MaintenanceOperation{}, 0, indexservice.ErrNotFound
	}
	return operation, catalog.revision, nil
}

func (f *maintenanceTestIndexes) ListMaintenanceOperations(_ context.Context, _ indexservice.Scope, _ uint64) ([]indexmodel.MaintenanceOperation, uint64, error) {
	catalog := f.catalog()
	catalog.mu.Lock()
	defer catalog.mu.Unlock()
	operations := make([]indexmodel.MaintenanceOperation, 0, len(catalog.maintenance))
	for _, operation := range catalog.maintenance {
		operations = append(operations, operation)
	}
	return operations, catalog.revision, nil
}

func (f *maintenanceTestIndexes) TransitionMaintenanceOperation(_ context.Context, input indexservice.TransitionMaintenanceOperationInput) (indexmodel.MaintenanceOperation, uint64, error) {
	catalog := f.catalog()
	catalog.mu.Lock()
	defer catalog.mu.Unlock()
	operation, ok := catalog.maintenance[input.OperationID]
	if !ok || operation.LogicalRevision != input.ExpectedLogicalRevision || operation.Attempt != input.ExpectedAttempt || operation.OwnerNodeID != input.ExpectedOwnerNodeID || operation.OwnerTerm != input.ExpectedOwnerTerm || operation.OwnerEpoch != input.ExpectedOwnerEpoch || operation.State != indexmodel.MaintenanceOperationRunning {
		return indexmodel.MaintenanceOperation{}, 0, indexservice.ErrPreconditionChanged
	}
	catalog.revision++
	operation.State = input.State
	operation.Cancellable = false
	operation.TerminalErrorReason = input.TerminalErrorReason
	operation.TerminalErrorRetryDisposition = input.TerminalErrorRetryDisposition
	operation.TerminalErrorMetadata = input.TerminalErrorMetadata
	operation.LogicalRevision = catalog.revision
	operation.UpdateTime = time.Now().UTC()
	catalog.maintenance[input.OperationID] = operation
	return operation, catalog.revision, nil
}

func (f *maintenanceTestIndexes) RetryMaintenanceOperation(_ context.Context, input indexservice.RetryMaintenanceOperationInput) (indexmodel.MaintenanceOperation, uint64, error) {
	catalog := f.catalog()
	catalog.mu.Lock()
	defer catalog.mu.Unlock()
	operation, ok := catalog.maintenance[input.OperationID]
	if !ok || operation.LogicalRevision != input.ExpectedLogicalRevision || operation.Attempt != input.ExpectedAttempt || (operation.State != indexmodel.MaintenanceOperationFailed && operation.State != indexmodel.MaintenanceOperationCancelled) {
		return indexmodel.MaintenanceOperation{}, 0, indexservice.ErrPreconditionChanged
	}
	catalog.revision++
	operation.State = indexmodel.MaintenanceOperationRunning
	operation.Cancellable = true
	operation.TerminalErrorReason = ""
	operation.TerminalErrorRetryDisposition = ""
	operation.TerminalErrorMetadata = nil
	operation.Attempt++
	operation.OwnerNodeID = input.OwnerNodeID
	operation.OwnerTerm = input.OwnerTerm
	operation.OwnerEpoch = input.OwnerEpoch
	operation.LogicalRevision = catalog.revision
	operation.UpdateTime = time.Now().UTC()
	catalog.maintenance[input.OperationID] = operation
	return operation, catalog.revision, nil
}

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

type maintenanceReadinessIndexes struct {
	maintenanceTestIndexes
	versions []indexmodel.Version
	ready    bool
}

func (f maintenanceReadinessIndexes) ListVersions(context.Context, indexservice.Scope, indexmodel.IndexID, []indexmodel.VersionLifecycle, uint64) ([]indexmodel.Version, uint64, error) {
	return append([]indexmodel.Version(nil), f.versions...), 1, nil
}
func (f maintenanceReadinessIndexes) ReadyForActivation(context.Context, indexservice.Scope, indexmodel.IndexVersionID) (bool, error) {
	return f.ready, nil
}

type maintenanceTestStore struct {
	generations []indexmodel.Generation
}

func (s maintenanceTestStore) Generations(context.Context) ([]indexmodel.Generation, error) {
	return append([]indexmodel.Generation(nil), s.generations...), nil
}
func (maintenanceTestStore) Deactivate(context.Context, indexmodel.IndexVersionID, indexmodel.IndexPartitionID) (indexmodel.IndexGenerationID, error) {
	return "", nil
}
func (maintenanceTestStore) Retire(context.Context, indexmodel.IndexGenerationID) error { return nil }

type maintenanceTestRevisions struct{ integrityErr error }

func (maintenanceTestRevisions) IndexBuildCurrentRevision(context.Context, string, string) (uint64, error) {
	return 7, nil
}
func (maintenanceTestRevisions) CompactEmbeddingVectors(context.Context, string, string) error {
	return nil
}
func (f maintenanceTestRevisions) ValidateEmbeddingVectors(context.Context, string, string) error {
	return f.integrityErr
}

type maintenanceTestWorker struct {
	mu     sync.Mutex
	calls  int
	wait   <-chan struct{}
	runErr error
}

func (f *maintenanceTestWorker) run(ctx context.Context) error {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	if f.wait != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-f.wait:
		}
	}
	return f.runErr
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

type maintenanceTestObserver struct {
	mu     sync.Mutex
	events []string
}

func (o *maintenanceTestObserver) ObserveMaintenanceOperation(operation, outcome string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = append(o.events, operation+":"+outcome)
}

func (o *maintenanceTestObserver) snapshot() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.events...)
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

func newMaintenanceTestService(t *testing.T, indexes retrievalMaintenanceIndexManager, indexWorker, schemaWorker *maintenanceTestWorker, spaces *maintenanceTestSpaces, options ...RetrievalMaintenanceServiceOption) *AdminRetrievalMaintenanceService {
	t.Helper()
	return newMaintenanceTestServiceWithRevisions(t, indexes, maintenanceTestRevisions{}, indexWorker, schemaWorker, spaces, options...)
}

func newMaintenanceTestServiceWithRevisions(t *testing.T, indexes retrievalMaintenanceIndexManager, revisions maintenanceTestRevisions, indexWorker, schemaWorker *maintenanceTestWorker, spaces *maintenanceTestSpaces, options ...RetrievalMaintenanceServiceOption) *AdminRetrievalMaintenanceService {
	t.Helper()
	admission, err := maintenancescheduler.New(maintenancescheduler.Config{MaximumConcurrent: 2, MaximumPerDomain: 1, MaximumCPUUnits: 10, MaximumMemoryBytes: 16 << 20, MaximumIOBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewAdminRetrievalMaintenanceService(indexes, maintenanceTestStore{}, revisions, indexWorker, schemaWorker, admission, spaces, []byte("0123456789abcdef0123456789abcdef"), options...)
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

func TestRetrievalMaintenanceValidationFailsClosedOnAuthoritativeVectorCorruption(t *testing.T) {
	service := newMaintenanceTestServiceWithRevisions(t, &maintenanceTestIndexes{}, maintenanceTestRevisions{integrityErr: errors.New("secret storage detail")}, &maintenanceTestWorker{}, &maintenanceTestWorker{}, &maintenanceTestSpaces{})
	response, err := service.ValidateRetrievalMaintenance(maintenanceTestContext(), &adminv1.ValidateRetrievalMaintenanceRequest{Scope: maintenanceTestScope(), Target: &adminv1.RetrievalMaintenanceTarget{}})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetValid() || len(response.GetDiagnostics()) != 1 || response.GetDiagnostics()[0].GetCode() != "AUTHORITATIVE_VECTOR_INTEGRITY_FAILED" {
		t.Fatalf("response=%+v", response)
	}
	if strings.Contains(response.GetDiagnostics()[0].GetMessage(), "secret") {
		t.Fatal("integrity diagnostic exposed the underlying storage error")
	}
}

func TestInspectRetrievalMaintenanceWaitsForProjectionReadiness(t *testing.T) {
	version := indexmodel.Version{ID: "version-1", IndexID: "index-1", SpaceID: "space-1", DomainID: "domain-1", Lifecycle: indexmodel.VersionLifecycleActive, Readiness: catalogmodel.ReadinessReady}
	indexes := maintenanceReadinessIndexes{versions: []indexmodel.Version{version}, ready: false}
	service := newMaintenanceTestService(t, &indexes, &maintenanceTestWorker{}, &maintenanceTestWorker{}, &maintenanceTestSpaces{})
	response, err := service.InspectRetrievalMaintenance(maintenanceTestContext(), &adminv1.InspectRetrievalMaintenanceRequest{Scope: maintenanceTestScope(), Target: &adminv1.RetrievalMaintenanceTarget{IndexId: "index-1", IndexVersionId: "version-1"}})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetStatus().GetOutstandingWork() == 0 {
		t.Fatalf("status=%+v", response.GetStatus())
	}
}

func TestInspectRetrievalMaintenanceIgnoresSupersededGenerationLag(t *testing.T) {
	version := indexmodel.Version{ID: "version-1", IndexID: "index-1", SpaceID: "space-1", DomainID: "domain-1", Lifecycle: indexmodel.VersionLifecycleActive, Readiness: catalogmodel.ReadinessReady}
	indexes := maintenanceReadinessIndexes{versions: []indexmodel.Version{version}, ready: true}
	store := maintenanceTestStore{generations: []indexmodel.Generation{
		{ID: "serving-1", IndexVersionID: version.ID, PartitionID: "partition-1", State: indexmodel.GenerationStateServing, AppliedRevision: 7, DurableRevision: 7},
		{ID: "superseded-1", IndexVersionID: version.ID, PartitionID: "partition-1", State: indexmodel.GenerationStateSuperseded, AppliedRevision: 6, DurableRevision: 6},
	}}
	admission, err := maintenancescheduler.New(maintenancescheduler.Config{MaximumConcurrent: 2, MaximumPerDomain: 1, MaximumCPUUnits: 10, MaximumMemoryBytes: 16 << 20, MaximumIOBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewAdminRetrievalMaintenanceService(&indexes, store, maintenanceTestRevisions{}, &maintenanceTestWorker{}, &maintenanceTestWorker{}, admission, &maintenanceTestSpaces{}, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	response, err := service.InspectRetrievalMaintenance(maintenanceTestContext(), &adminv1.InspectRetrievalMaintenanceRequest{Scope: maintenanceTestScope(), Target: &adminv1.RetrievalMaintenanceTarget{IndexId: "index-1", IndexVersionId: "version-1"}})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetStatus().GetOutstandingWork() != 0 {
		t.Fatalf("superseded lag counted as outstanding work: status=%+v", response.GetStatus())
	}
}

func TestRetrievalMaintenanceReconciliationIsIdempotentAndUsesExactCapability(t *testing.T) {
	indexWorker, schemaWorker := &maintenanceTestWorker{}, &maintenanceTestWorker{}
	spaces := &maintenanceTestSpaces{}
	observer := &maintenanceTestObserver{}
	service := newMaintenanceTestService(t, &maintenanceTestIndexes{}, indexWorker, schemaWorker, spaces, WithRetrievalMaintenanceObserver(observer))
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
	for time.Now().Before(deadline) && len(observer.snapshot()) == 0 {
		time.Sleep(time.Millisecond)
	}
	if events := observer.snapshot(); len(events) != 1 || events[0] != "reconcile:succeeded" {
		t.Fatalf("observer events=%v", events)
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
	service := newMaintenanceTestService(t, &maintenanceTestIndexes{operations: operations}, &maintenanceTestWorker{}, &maintenanceTestWorker{}, &maintenanceTestSpaces{})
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

func TestRetrievalMaintenanceRestartFailsClosedForEveryExecutableKind(t *testing.T) {
	cases := []struct {
		name   string
		kind   adminv1.RetrievalMaintenanceKind
		target *adminv1.RetrievalMaintenanceTarget
	}{
		{"index rebuild", adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_INDEX_REBUILD, &adminv1.RetrievalMaintenanceTarget{IndexId: "22222222-2222-4222-8222-222222222222", IndexVersionId: "33333333-3333-4333-8333-333333333333"}},
		{"index compaction", adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_INDEX_COMPACTION, &adminv1.RetrievalMaintenanceTarget{IndexGenerationId: "44444444-4444-4444-8444-444444444444"}},
		{"vector compaction", adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_VECTOR_COMPACTION, &adminv1.RetrievalMaintenanceTarget{}},
		{"managed generation", adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_MANAGED_GENERATION, &adminv1.RetrievalMaintenanceTarget{EmbeddingDefinitionVersionId: "55555555-5555-4555-8555-555555555555"}},
		{"embedding backfill", adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_EMBEDDING_BACKFILL, &adminv1.RetrievalMaintenanceTarget{EmbeddingDefinitionVersionId: "55555555-5555-4555-8555-555555555555"}},
		{"reconciliation", adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_RECONCILIATION, &adminv1.RetrievalMaintenanceTarget{}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			store, err := newRetrievalMaintenanceFileStateStore(filepath.Join(t.TempDir(), "operations.json"))
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC().Add(-time.Minute)
			operationID := "11111111-1111-4111-8111-111111111111"
			operation := &commonv1.LongRunningOperation{OperationId: operationID, OperationType: testCase.kind.String(), Scope: &commonv1.OperationScope{SpaceId: "space-1", DomainId: "domain-1"}, Target: maintenanceTargetToOperationTarget(testCase.target), State: commonv1.OperationState_OPERATION_STATE_RUNNING, Cancellable: true, CreateTime: timestamppb.New(now), UpdateTime: timestamppb.New(now)}
			digest := retrievalMaintenanceOperationDigest("space-1", "domain-1", testCase.kind, testCase.target)
			if err := store.Save(retrievalMaintenanceStateSnapshot{Operations: []retrievalMaintenanceStateRecord{{Operation: operation, Digest: digest, Kind: testCase.kind, Target: testCase.target, Sequence: 1}}}); err != nil {
				t.Fatal(err)
			}
			service := newMaintenanceTestService(t, &maintenanceTestIndexes{}, &maintenanceTestWorker{}, &maintenanceTestWorker{}, &maintenanceTestSpaces{}, func(options *retrievalMaintenanceServiceOptions) { options.stateStore = store })
			recovered, err := service.GetRetrievalMaintenanceOperation(maintenanceTestContext(), &adminv1.GetRetrievalMaintenanceOperationRequest{Scope: maintenanceTestScope(), OperationId: operationID})
			if err != nil {
				t.Fatal(err)
			}
			if recovered.GetOperation().GetState() != commonv1.OperationState_OPERATION_STATE_FAILED || recovered.GetOperation().GetTerminalError().GetReason() != "DAEMON_RESTARTED" || recovered.GetOperation().GetCancellable() {
				t.Fatalf("recovered operation=%+v", recovered.GetOperation())
			}
		})
	}
}

func TestRetrievalMaintenanceRestartRetainsFailureAndRetryOwner(t *testing.T) {
	path := filepath.Join(t.TempDir(), "control", "retrieval-maintenance-operations.json")
	store, err := newRetrievalMaintenanceFileStateStore(path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Add(-time.Minute)
	operation := &commonv1.LongRunningOperation{
		OperationId:   "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
		OperationType: adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_MANAGED_GENERATION.String(),
		Scope:         &commonv1.OperationScope{SpaceId: "space-1", DomainId: "domain-1"},
		Target:        &commonv1.OperationTarget{ResourceType: "embedding_definition", ResourceId: "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", VersionId: "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"},
		State:         commonv1.OperationState_OPERATION_STATE_RUNNING,
		Cancellable:   true,
		CreateTime:    timestamppb.New(now),
		UpdateTime:    timestamppb.New(now),
	}
	target := &adminv1.RetrievalMaintenanceTarget{EmbeddingDefinitionVersionId: "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"}
	digest := retrievalMaintenanceOperationDigest("space-1", "domain-1", adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_MANAGED_GENERATION, target)
	if err := store.Save(retrievalMaintenanceStateSnapshot{Operations: []retrievalMaintenanceStateRecord{{Operation: operation, Digest: digest, Kind: adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_MANAGED_GENERATION, Target: target, Sequence: 4}}}); err != nil {
		t.Fatal(err)
	}
	option := func(options *retrievalMaintenanceServiceOptions) { options.stateStore = store }
	worker := &maintenanceTestWorker{}
	indexes := &maintenanceTestIndexes{}
	service := newMaintenanceTestService(t, indexes, &maintenanceTestWorker{}, worker, &maintenanceTestSpaces{}, option)
	recovered, err := service.GetRetrievalMaintenanceOperation(maintenanceTestContext(), &adminv1.GetRetrievalMaintenanceOperationRequest{Scope: maintenanceTestScope(), OperationId: operation.GetOperationId()})
	if err != nil {
		t.Fatal(err)
	}
	if recovered.GetOperation().GetState() != commonv1.OperationState_OPERATION_STATE_FAILED || recovered.GetOperation().GetTerminalError().GetReason() != "DAEMON_RESTARTED" || recovered.GetOperation().GetCancellable() {
		t.Fatalf("recovered operation=%+v", recovered.GetOperation())
	}
	retried, err := service.RetryRetrievalMaintenanceOperation(maintenanceTestContext(), &adminv1.RetryRetrievalMaintenanceOperationRequest{Scope: maintenanceTestScope(), OperationId: operation.GetOperationId()})
	if err != nil {
		t.Fatal(err)
	}
	if retried.GetOperation().GetOperationId() != operation.GetOperationId() {
		t.Fatalf("retry operation id=%q", retried.GetOperation().GetOperationId())
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		current, getErr := service.GetRetrievalMaintenanceOperation(maintenanceTestContext(), &adminv1.GetRetrievalMaintenanceOperationRequest{Scope: maintenanceTestScope(), OperationId: operation.GetOperationId()})
		if getErr != nil {
			t.Fatal(getErr)
		}
		if current.GetOperation().GetState() == commonv1.OperationState_OPERATION_STATE_SUCCEEDED {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if worker.count() != 1 {
		t.Fatalf("worker calls=%d", worker.count())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "idempotency") || strings.Contains(string(raw), "provider") {
		t.Fatalf("state exposed unsafe request/provider material: %s", raw)
	}
	restarted := newMaintenanceTestService(t, indexes, &maintenanceTestWorker{}, &maintenanceTestWorker{}, &maintenanceTestSpaces{}, option)
	retained, err := restarted.GetRetrievalMaintenanceOperation(maintenanceTestContext(), &adminv1.GetRetrievalMaintenanceOperationRequest{Scope: maintenanceTestScope(), OperationId: operation.GetOperationId()})
	if err != nil || retained.GetOperation().GetState() != commonv1.OperationState_OPERATION_STATE_SUCCEEDED {
		t.Fatalf("retained operation=%+v err=%v", retained.GetOperation(), err)
	}
}

func TestRetrievalMaintenanceCancelStopsNodeLocalWork(t *testing.T) {
	block := make(chan struct{})
	observer := &maintenanceTestObserver{}
	service := newMaintenanceTestService(t, &maintenanceTestIndexes{}, &maintenanceTestWorker{wait: block}, &maintenanceTestWorker{wait: block}, &maintenanceTestSpaces{}, WithRetrievalMaintenanceObserver(observer))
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
	if events := observer.snapshot(); len(events) != 1 || events[0] != "reconcile:cancelled" {
		t.Fatalf("observer events=%v", events)
	}
}

func TestRetrievalMaintenanceRunFailureUsesBoundedCauseAndDisposition(t *testing.T) {
	indexNotReadyStatus, err := status.New(codes.Unavailable, "private index detail").WithDetails(
		&errdetails.ErrorInfo{Reason: "INDEX_NOT_READY", Domain: "myceldb.io", Metadata: map[string]string{"private": "detail"}},
		&commonv1.MycelErrorDetail{Reason: "INDEX_NOT_READY", RetryDisposition: commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, Metadata: map[string]string{"private": "detail"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	ambiguousStatus, err := status.New(codes.Unavailable, "private provider detail").WithDetails(
		&errdetails.ErrorInfo{Reason: "INFERENCE_PROVIDER_OUTCOME_AMBIGUOUS", Domain: "myceldb.io", Metadata: map[string]string{"private": "detail"}},
		&commonv1.MycelErrorDetail{Reason: "INFERENCE_PROVIDER_OUTCOME_AMBIGUOUS", RetryDisposition: commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, Metadata: map[string]string{"private": "detail"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name          string
		err           error
		wantReason    string
		wantRetry     commonv1.RetryDisposition
		wantCauseCode string
	}{
		{name: "unstructured unavailable", err: status.Error(codes.Unavailable, "private route detail"), wantReason: "RETRIEVAL_MAINTENANCE_DEPENDENCY_UNAVAILABLE", wantRetry: commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, wantCauseCode: codes.Unavailable.String()},
		{name: "typed retryable cause", err: indexNotReadyStatus.Err(), wantReason: "INDEX_NOT_READY", wantRetry: commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, wantCauseCode: codes.Unavailable.String()},
		{name: "typed ambiguous cause", err: ambiguousStatus.Err(), wantReason: "INFERENCE_PROVIDER_OUTCOME_AMBIGUOUS", wantRetry: commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, wantCauseCode: codes.Unavailable.String()},
		{name: "unrecognized internal failure", err: status.Error(codes.Internal, "private internal detail"), wantReason: "RETRIEVAL_MAINTENANCE_FAILED", wantRetry: commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, wantCauseCode: codes.Internal.String()},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			worker := &maintenanceTestWorker{runErr: fmt.Errorf("wrapped worker error: %w", testCase.err)}
			service := newMaintenanceTestService(t, &maintenanceTestIndexes{}, worker, &maintenanceTestWorker{}, &maintenanceTestSpaces{})
			started, err := service.StartRetrievalReconciliation(maintenanceTestContext(), &adminv1.StartRetrievalReconciliationRequest{Scope: maintenanceTestScope(), IdempotencyKey: "failure-" + strings.ReplaceAll(testCase.name, " ", "-")})
			if err != nil {
				t.Fatal(err)
			}
			var terminal *commonv1.LongRunningOperation
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				current, getErr := service.GetRetrievalMaintenanceOperation(maintenanceTestContext(), &adminv1.GetRetrievalMaintenanceOperationRequest{Scope: maintenanceTestScope(), OperationId: started.GetOperation().GetOperationId()})
				if getErr != nil {
					t.Fatal(getErr)
				}
				if current.GetOperation().GetState() == commonv1.OperationState_OPERATION_STATE_FAILED {
					terminal = current.GetOperation()
					break
				}
				time.Sleep(time.Millisecond)
			}
			if terminal == nil {
				t.Fatal("maintenance operation did not reach a failed terminal state")
			}
			failure := terminal.GetTerminalError()
			if failure.GetReason() != testCase.wantReason || failure.GetRetryDisposition() != testCase.wantRetry || failure.GetMetadata()["cause_code"] != testCase.wantCauseCode {
				t.Fatalf("terminal error=%+v, want reason=%q retry=%s cause_code=%q", failure, testCase.wantReason, testCase.wantRetry, testCase.wantCauseCode)
			}
			for _, value := range failure.GetMetadata() {
				if strings.Contains(value, "private") || strings.Contains(value, "detail") {
					t.Fatalf("terminal error exposed underlying error text: %+v", failure)
				}
			}
		})
	}
}
