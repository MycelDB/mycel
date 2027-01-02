package service

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	indexhnsw "github.com/myceldb/mycel/internal/index/hnsw"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexstorage "github.com/myceldb/mycel/internal/index/storage"
	maintenancescheduler "github.com/myceldb/mycel/internal/maintenance/scheduler"
	"github.com/myceldb/mycel/internal/projection"
)

type fakeBuildManager struct {
	mu         sync.Mutex
	versions   []indexmodel.Version
	operations []indexmodel.OperationIntent
	finished   []FinishOperationInput
}

func (m *fakeBuildManager) ListVersions(_ context.Context, _ Scope, indexID indexmodel.IndexID, lifecycles []indexmodel.VersionLifecycle, _ uint64) ([]indexmodel.Version, uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	filter := map[indexmodel.VersionLifecycle]struct{}{}
	for _, lifecycle := range lifecycles {
		filter[lifecycle] = struct{}{}
	}
	out := make([]indexmodel.Version, 0)
	for _, version := range m.versions {
		if indexID != "" && version.IndexID != indexID {
			continue
		}
		if len(filter) != 0 {
			if _, ok := filter[version.Lifecycle]; !ok {
				continue
			}
		}
		out = append(out, version)
	}
	return out, 1, nil
}

func (m *fakeBuildManager) ListOperations(_ context.Context, _ Scope, states []indexmodel.OperationState, _ uint64) ([]indexmodel.OperationIntent, uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	filter := map[indexmodel.OperationState]struct{}{}
	for _, state := range states {
		filter[state] = struct{}{}
	}
	out := make([]indexmodel.OperationIntent, 0)
	for _, operation := range m.operations {
		if len(filter) != 0 {
			if _, ok := filter[operation.State]; !ok {
				continue
			}
		}
		out = append(out, operation)
	}
	return out, 1, nil
}

func (m *fakeBuildManager) GetVersion(_ context.Context, _ Scope, id indexmodel.IndexVersionID, _ uint64) (indexmodel.Version, uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, version := range m.versions {
		if version.ID == id {
			return version, 1, nil
		}
	}
	return indexmodel.Version{}, 0, ErrNotFound
}

func (m *fakeBuildManager) FinishOperation(_ context.Context, input FinishOperationInput) (OperationResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for index := range m.operations {
		if m.operations[index].ID == input.OperationID {
			m.operations[index].State = input.State
			m.finished = append(m.finished, input)
			return OperationResult{Operation: m.operations[index], Revision: 1}, nil
		}
	}
	return OperationResult{}, ErrNotFound
}

type fakeBuildSource struct {
	mu               sync.Mutex
	currentRevisions []uint64
	currentIndex     int
	partitions       map[uint64]map[string][]string
	changeTarget     uint64
	changes          []graphstorage.CommittedChangeBatch
	vectorBatches    [][]string
	vectorRevisions  []uint64
}

func (s *fakeBuildSource) IndexBuildCurrentRevision(context.Context, string, string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.currentRevisions) == 0 {
		return 0, errors.New("missing current revision")
	}
	index := s.currentIndex
	if index >= len(s.currentRevisions) {
		index = len(s.currentRevisions) - 1
	} else {
		s.currentIndex++
	}
	return s.currentRevisions[index], nil
}

func (s *fakeBuildSource) CaptureIndexMembership(_ context.Context, _ indexmodel.Version, revision uint64) (map[string][]string, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	values, ok := s.partitions[revision]
	if !ok {
		return nil, revision, errors.New("missing snapshot")
	}
	return clonePartitions(values), revision, nil
}

func (s *fakeBuildSource) CaptureIndexVectors(_ context.Context, version indexmodel.Version, embeddingIDs []string, revision uint64) (map[string][]byte, uint64, error) {
	s.mu.Lock()
	s.vectorBatches = append(s.vectorBatches, append([]string(nil), embeddingIDs...))
	s.vectorRevisions = append(s.vectorRevisions, revision)
	s.mu.Unlock()
	dimensions := int(version.VectorConfiguration.Dimensions)
	if dimensions == 0 {
		dimensions = 4
	}
	vectors := make(map[string][]byte, len(embeddingIDs))
	for identityIndex, id := range embeddingIDs {
		raw := make([]byte, dimensions*4)
		for dimension := 0; dimension < dimensions; dimension++ {
			value := float32((identityIndex+1)*(dimension+1)) / float32(dimensions)
			binary.LittleEndian.PutUint32(raw[dimension*4:], math.Float32bits(value))
		}
		vectors[id] = raw
	}
	return vectors, revision, nil
}

func (s *fakeBuildSource) CommittedIndexChangesAfter(context.Context, string, string, uint64) ([]graphstorage.CommittedChangeBatch, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]graphstorage.CommittedChangeBatch(nil), s.changes...), s.changeTarget, nil
}

type fakeProjectionControl struct {
	mu        sync.Mutex
	registry  *projection.Registry
	fences    [][2]uint64
	fenceCall int
	failType  projection.RecordType
	failCount int
}

func newFakeProjectionControl(fence uint64) *fakeProjectionControl {
	return &fakeProjectionControl{registry: projection.NewRegistry(), fences: [][2]uint64{{1, fence}}}
}

func (c *fakeProjectionControl) setFences(values ...[2]uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fences = values
	c.fenceCall = 0
}

func (c *fakeProjectionControl) LocalIndexProjectionFence(context.Context, string) (uint64, uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.fences) == 0 {
		return 0, 0, errors.New("no leader")
	}
	index := c.fenceCall
	if index >= len(c.fences) {
		index = len(c.fences) - 1
	} else {
		c.fenceCall++
	}
	return c.fences[index][0], c.fences[index][1], nil
}

func (c *fakeProjectionControl) IndexProjectionSnapshot(context.Context, string) (projection.Snapshot, error) {
	return c.registry.Snapshot(), nil
}

func (c *fakeProjectionControl) PublishIndexProjectionRecord(ctx context.Context, _ string, record projection.Record, commandID string) error {
	c.mu.Lock()
	if c.failType == record.Type && c.failCount > 0 {
		c.failCount--
		c.mu.Unlock()
		return errors.New("injected projection publication failure")
	}
	c.mu.Unlock()
	payload, err := json.Marshal(record)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(payload)
	return c.registry.Apply(ctx, commandID, digest[:], record)
}

type failBuildFenceControl struct {
	base   *fakeProjectionControl
	failAt int
	calls  int
}

func (c *failBuildFenceControl) LocalIndexProjectionFence(ctx context.Context, spaceID string) (uint64, uint64, error) {
	c.calls++
	if c.calls == c.failAt {
		return 0, 0, errors.New("injected local projection fence loss")
	}
	return c.base.LocalIndexProjectionFence(ctx, spaceID)
}

func (c *failBuildFenceControl) IndexProjectionSnapshot(ctx context.Context, spaceID string) (projection.Snapshot, error) {
	return c.base.IndexProjectionSnapshot(ctx, spaceID)
}

func (c *failBuildFenceControl) PublishIndexProjectionRecord(ctx context.Context, spaceID string, record projection.Record, commandID string) error {
	return c.base.PublishIndexProjectionRecord(ctx, spaceID, record, commandID)
}

type fixedBuildScopes struct{ scopes []Scope }

func (s fixedBuildScopes) ListIndexBuildScopes(context.Context) ([]Scope, error) {
	return append([]Scope(nil), s.scopes...), nil
}

func TestBuildWorkerExplicitRunScopeReportsLeadershipChange(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	newWorker := func() (*BuildWorker, *failBuildFenceControl) {
		control := &failBuildFenceControl{base: newFakeProjectionControl(1), failAt: 2}
		source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: {uuid.NewString()}}}, changeTarget: 5}
		store, scheduler := openWorkerDependencies(t)
		return NewBuildWorker(BuildWorkerConfig{Enabled: true}, &fakeBuildManager{versions: []indexmodel.Version{version}}, source, control, fixedBuildScopes{[]Scope{scope}}, store, scheduler), control
	}
	explicit, _ := newWorker()
	if err := explicit.RunScope(ctx, scope); !errors.Is(err, errIndexLeadershipChanged) {
		t.Fatalf("explicit maintenance pass error=%v, want leadership change", err)
	}
	background, control := newWorker()
	if err := background.RunOnce(ctx); err != nil {
		t.Fatalf("background pass should defer a transient leadership change: %v", err)
	}
	if control.calls < 2 {
		t.Fatalf("background pass did not reach the injected fence: calls=%d", control.calls)
	}
}

func TestBuildWorkerBuildsAndCatchesUpExactMembership(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	firstID, finalID := uuid.NewString(), uuid.NewString()
	operation := indexmodel.OperationIntent{ID: indexmodel.StableOperationID("build", indexmodel.OperationBuildVersion), Kind: indexmodel.OperationBuildVersion, State: indexmodel.OperationPending, TargetVersionID: version.ID, LogicalRevision: 2}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}, operations: []indexmodel.OperationIntent{operation}}
	source := &fakeBuildSource{currentRevisions: []uint64{5, 7}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: {firstID}}, 7: {indexmodel.SinglePartitionKey: {finalID}}}, changeTarget: 7, changes: []graphstorage.CommittedChangeBatch{{Revision: 6}, {Revision: 7}}}
	control := newFakeProjectionControl(3)
	store, scheduler := openWorkerDependencies(t)
	worker := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, control, fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	handle, err := store.OpenActive(ctx, version.ID, partitionID)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	header := handle.Reader().Header()
	if header.BuildRevision != 5 || header.AppliedRevision != 7 || header.DurableRevision != 7 || handle.Reader().Count() != 1 {
		t.Fatalf("header = %#v count=%d", header, handle.Reader().Count())
	}
	gotID, err := handle.Reader().Entry(0)
	if err != nil || gotID != finalID {
		t.Fatalf("entry = %q, %v; want %q", gotID, err, finalID)
	}
	if len(manager.finished) != 1 || manager.finished[0].State != indexmodel.OperationSucceeded {
		t.Fatalf("finished = %#v", manager.finished)
	}
	assertReadyProjection(t, control.registry.Snapshot(), version, 7)
}

func TestBuildWorkerBuildsHNSWFromAuthoritativeSnapshot(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	version.VectorConfiguration.Dimensions = 4
	version.VectorConfiguration.PermittedAlgorithms = []indexmodel.Algorithm{indexmodel.AlgorithmHNSW}
	version.VectorConfiguration.HNSW = &indexmodel.HNSWConstructionConfiguration{MaximumConnections: indexmodel.HNSWDefaultMaximumConnections, ConstructionEffort: indexmodel.HNSWDefaultConstructionEffort}
	version = version.Normalized()
	version.StructuralFingerprint, _ = indexmodel.StructuralFingerprint(version)
	version.ETag, _ = indexmodel.VersionETag(version)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	ids := []string{uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()}
	operation := indexmodel.OperationIntent{ID: indexmodel.StableOperationID("hnsw-build", indexmodel.OperationBuildVersion), Kind: indexmodel.OperationBuildVersion, State: indexmodel.OperationPending, TargetVersionID: version.ID, LogicalRevision: 2}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}, operations: []indexmodel.OperationIntent{operation}}
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: ids}}, changeTarget: 5}
	control := newFakeProjectionControl(3)
	store, scheduler := openWorkerDependencies(t)
	worker := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, control, fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	handle, err := store.OpenActive(ctx, version.ID, partitionID)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	if handle.Manifest().Header.Algorithm != indexmodel.AlgorithmHNSW || handle.HNSWReader() == nil || handle.Reader() != nil {
		t.Fatalf("HNSW handle = %+v", handle.Manifest())
	}
	result, err := handle.HNSWReader().Search([]float32{1, 1, 1, 1}, indexhnsw.SearchOptions{Limit: 2, Effort: 4, MaximumCandidates: 64})
	if err != nil || len(result.Candidates) != 2 {
		t.Fatalf("HNSW Search() result=%+v error=%v", result, err)
	}
}

func TestBuildWorkerStreamsBoundedHNSWSegmentsAtOneRevision(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	version.VectorConfiguration.Dimensions = 4
	version.VectorConfiguration.PermittedAlgorithms = []indexmodel.Algorithm{indexmodel.AlgorithmHNSW}
	version.VectorConfiguration.HNSW = &indexmodel.HNSWConstructionConfiguration{MaximumConnections: indexmodel.HNSWDefaultMaximumConnections, ConstructionEffort: indexmodel.HNSWDefaultConstructionEffort}
	version = version.Normalized()
	version.StructuralFingerprint, _ = indexmodel.StructuralFingerprint(version)
	version.ETag, _ = indexmodel.VersionETag(version)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	ids := make([]string, 7)
	for index := range ids {
		ids[index] = uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("worker-segment-%d", index))).String()
	}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: ids}}, changeTarget: 5}
	control := newFakeProjectionControl(3)
	store, scheduler := openWorkerDependencies(t)
	worker := NewBuildWorker(BuildWorkerConfig{Enabled: true, HNSWSegmentEntries: 3}, manager, source, control, fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	handle, err := store.OpenActive(ctx, version.ID, partitionID)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	if handle.Manifest().Version != indexstorage.SegmentedManifestVersion || len(handle.Manifest().Segments) != 3 || handle.HNSWReader() != nil || len(handle.HNSWReaders()) != 3 {
		t.Fatalf("segmented HNSW handle = %+v readers=%d", handle.Manifest(), len(handle.HNSWReaders()))
	}
	var actual []string
	if err := handle.Iterate(ctx, func(id string) error {
		actual = append(actual, id)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	sort.Strings(ids)
	if !reflect.DeepEqual(actual, ids) {
		t.Fatalf("segmented identities = %v, want %v", actual, ids)
	}
	source.mu.Lock()
	batches := append([][]string(nil), source.vectorBatches...)
	revisions := append([]uint64(nil), source.vectorRevisions...)
	source.mu.Unlock()
	if len(batches) != 3 || len(batches[0]) != 3 || len(batches[1]) != 3 || len(batches[2]) != 1 || !reflect.DeepEqual(revisions, []uint64{5, 5, 5}) {
		t.Fatalf("vector batches=%v revisions=%v", batches, revisions)
	}
	captured := append(append(append([]string(nil), batches[0]...), batches[1]...), batches[2]...)
	if !reflect.DeepEqual(captured, ids) {
		t.Fatalf("captured segment order = %v, want %v", captured, ids)
	}
}

func TestBuildWorkerRejectsOversizedSegmentBeforeVectorMaterialization(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	version.VectorConfiguration.Dimensions = indexhnsw.MaximumDimensions
	version.VectorConfiguration.PermittedAlgorithms = []indexmodel.Algorithm{indexmodel.AlgorithmHNSW}
	version.VectorConfiguration.HNSW = &indexmodel.HNSWConstructionConfiguration{MaximumConnections: indexmodel.HNSWDefaultMaximumConnections, ConstructionEffort: indexmodel.HNSWDefaultConstructionEffort}
	version = version.Normalized()
	version.StructuralFingerprint, _ = indexmodel.StructuralFingerprint(version)
	version.ETag, _ = indexmodel.VersionETag(version)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	ids := make([]string, 6_000)
	for index := range ids {
		ids[index] = uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("oversized-segment-%d", index))).String()
	}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: ids}}, changeTarget: 5}
	store, err := indexstorage.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	scheduler, err := maintenancescheduler.New(maintenancescheduler.Config{MaximumConcurrent: 1, MaximumPerDomain: 1, MaximumCPUUnits: 2, MaximumMemoryBytes: maximumHNSWBuildWorkingMemoryBytes, MaximumIOBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	worker := NewBuildWorker(BuildWorkerConfig{Enabled: true, HNSWSegmentEntries: 6_000}, manager, source, newFakeProjectionControl(3), fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	err = worker.RunOnce(ctx)
	if err == nil || !strings.Contains(err.Error(), "HNSW segment working memory ceiling exceeded") {
		t.Fatalf("RunOnce() error = %v", err)
	}
	source.mu.Lock()
	captureCount := len(source.vectorBatches)
	source.mu.Unlock()
	if captureCount != 0 {
		t.Fatalf("vector captures = %d, want 0 before memory rejection", captureCount)
	}
}

func TestBuildWorkerSegmentedLeadershipChangePublishesNoPartialGeneration(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	version.VectorConfiguration.Dimensions = 4
	version.VectorConfiguration.PermittedAlgorithms = []indexmodel.Algorithm{indexmodel.AlgorithmHNSW}
	version.VectorConfiguration.HNSW = &indexmodel.HNSWConstructionConfiguration{MaximumConnections: indexmodel.HNSWDefaultMaximumConnections, ConstructionEffort: indexmodel.HNSWDefaultConstructionEffort}
	version = version.Normalized()
	version.StructuralFingerprint, _ = indexmodel.StructuralFingerprint(version)
	version.ETag, _ = indexmodel.VersionETag(version)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	ids := []string{uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: ids}}, changeTarget: 5}
	control := newFakeProjectionControl(3)
	control.setFences([2]uint64{1, 3}, [2]uint64{1, 3}, [2]uint64{1, 3}, [2]uint64{2, 4})
	store, scheduler := openWorkerDependencies(t)
	worker := NewBuildWorker(BuildWorkerConfig{Enabled: true, HNSWSegmentEntries: 2}, manager, source, control, fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	if _, err := store.OpenActive(ctx, version.ID, partitionID); !errors.Is(err, indexstorage.ErrGenerationNotFound) {
		t.Fatalf("OpenActive() error = %v, want no partial generation", err)
	}
}

func TestBuildWorkerPromotedReplicaRebuildsHNSWWithNewFence(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	version.VectorConfiguration.Dimensions = 4
	version.VectorConfiguration.PermittedAlgorithms = []indexmodel.Algorithm{indexmodel.AlgorithmHNSW}
	version.VectorConfiguration.HNSW = &indexmodel.HNSWConstructionConfiguration{MaximumConnections: indexmodel.HNSWDefaultMaximumConnections, ConstructionEffort: indexmodel.HNSWDefaultConstructionEffort}
	version = version.Normalized()
	version.StructuralFingerprint, _ = indexmodel.StructuralFingerprint(version)
	version.ETag, _ = indexmodel.VersionETag(version)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	ids := []string{uuid.NewString(), uuid.NewString(), uuid.NewString()}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: ids}}, changeTarget: 5}
	store, scheduler := openWorkerDependencies(t)
	first := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, newFakeProjectionControl(1), fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := first.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	oldGeneration, _ := store.ActiveGenerationID(version.ID, partitionID)
	source.currentIndex = 0
	promoted := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, newFakeProjectionControl(2), fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := promoted.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	handle, err := store.OpenActive(ctx, version.ID, partitionID)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	if handle.Manifest().Header.GenerationID == oldGeneration || handle.Manifest().Header.Algorithm != indexmodel.AlgorithmHNSW || handle.HNSWReader() == nil {
		t.Fatalf("promoted HNSW manifest = %+v", handle.Manifest())
	}
}

func TestBuildWorkerPromotedReplicaRebuildsLostSegmentedHNSWWithNewFence(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	version.VectorConfiguration.Dimensions = 4
	version.VectorConfiguration.PermittedAlgorithms = []indexmodel.Algorithm{indexmodel.AlgorithmHNSW}
	version.VectorConfiguration.HNSW = &indexmodel.HNSWConstructionConfiguration{MaximumConnections: indexmodel.HNSWDefaultMaximumConnections, ConstructionEffort: indexmodel.HNSWDefaultConstructionEffort}
	version = version.Normalized()
	version.StructuralFingerprint, _ = indexmodel.StructuralFingerprint(version)
	version.ETag, _ = indexmodel.VersionETag(version)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	ids := []string{uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: ids}}, changeTarget: 5}
	root := t.TempDir()
	store, err := indexstorage.Open(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	first := NewBuildWorker(BuildWorkerConfig{Enabled: true, HNSWSegmentEntries: 2}, manager, source, newFakeProjectionControl(1), fixedBuildScopes{[]Scope{scope}}, store, newTestScheduler(t))
	if err := first.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	oldGeneration, ok := store.ActiveGenerationID(version.ID, partitionID)
	if !ok {
		t.Fatal("missing initial segmented generation")
	}
	initial, err := store.OpenActive(ctx, version.ID, partitionID)
	if err != nil {
		t.Fatal(err)
	}
	if initial.Manifest().Version != indexstorage.SegmentedManifestVersion || len(initial.HNSWReaders()) != 3 {
		t.Fatalf("initial segmented generation = %+v", initial.Manifest())
	}
	_ = initial.Close()
	if err := os.RemoveAll(filepath.Join(root, "generations", string(oldGeneration))); err != nil {
		t.Fatal(err)
	}
	recoveredStore, err := indexstorage.Open(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	source.currentIndex = 0
	promoted := NewBuildWorker(BuildWorkerConfig{Enabled: true, HNSWSegmentEntries: 2}, manager, source, newFakeProjectionControl(2), fixedBuildScopes{[]Scope{scope}}, recoveredStore, newTestScheduler(t))
	if err := promoted.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	rebuilt, err := recoveredStore.OpenActive(ctx, version.ID, partitionID)
	if err != nil {
		t.Fatal(err)
	}
	defer rebuilt.Close()
	if rebuilt.Manifest().Header.GenerationID == oldGeneration || rebuilt.Manifest().FencingEpoch != 2 || rebuilt.Manifest().Version != indexstorage.SegmentedManifestVersion || len(rebuilt.HNSWReaders()) != 3 {
		t.Fatalf("rebuilt segmented generation = %+v readers=%d", rebuilt.Manifest(), len(rebuilt.HNSWReaders()))
	}
}

func TestBuildWorkerAdaptivelyReplacesFlatAndHNSWWithHysteresis(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	version.VectorConfiguration.Dimensions = 4
	version.VectorConfiguration.PermittedAlgorithms = []indexmodel.Algorithm{indexmodel.AlgorithmFlat, indexmodel.AlgorithmHNSW}
	version.VectorConfiguration.HNSW = &indexmodel.HNSWConstructionConfiguration{MaximumConnections: indexmodel.HNSWDefaultMaximumConnections, ConstructionEffort: indexmodel.HNSWDefaultConstructionEffort}
	version = version.Normalized()
	version.StructuralFingerprint, _ = indexmodel.StructuralFingerprint(version)
	version.ETag, _ = indexmodel.VersionETag(version)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	ids := []string{uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{
		currentRevisions: []uint64{5, 6, 7},
		partitions: map[uint64]map[string][]string{
			5: {indexmodel.SinglePartitionKey: ids[:2]},
			6: {indexmodel.SinglePartitionKey: ids},
			7: {indexmodel.SinglePartitionKey: ids[:1]},
		},
		changeTarget: 5,
	}
	store, scheduler := openWorkerDependencies(t)
	worker := NewBuildWorker(BuildWorkerConfig{Enabled: true, AdaptivePolicy: &AdaptiveGenerationPolicy{PromotionEntryCount: 3, DemotionEntryCount: 1}}, manager, source, newFakeProjectionControl(3), fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	assertAlgorithm := func(want indexmodel.Algorithm) indexmodel.IndexGenerationID {
		t.Helper()
		if err := worker.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
		handle, err := store.OpenActive(ctx, version.ID, partitionID)
		if err != nil {
			t.Fatal(err)
		}
		defer handle.Close()
		if got := handle.Manifest().Header.Algorithm; got != want {
			t.Fatalf("active algorithm = %s, want %s", got, want)
		}
		return handle.Manifest().Header.GenerationID
	}
	flatGeneration := assertAlgorithm(indexmodel.AlgorithmFlat)
	source.mu.Lock()
	source.changeTarget = 6
	source.changes = []graphstorage.CommittedChangeBatch{{Revision: 6}}
	source.mu.Unlock()
	hnswGeneration := assertAlgorithm(indexmodel.AlgorithmHNSW)
	if hnswGeneration == flatGeneration {
		t.Fatal("promotion reused the Flat generation identity")
	}
	source.mu.Lock()
	source.changeTarget = 7
	source.changes = []graphstorage.CommittedChangeBatch{{Revision: 7}}
	source.mu.Unlock()
	demotedGeneration := assertAlgorithm(indexmodel.AlgorithmFlat)
	if demotedGeneration == hnswGeneration || demotedGeneration == flatGeneration {
		t.Fatal("demotion did not create a new Flat generation")
	}
}

func TestBuildWorkerJournalGapUsesFreshRebuild(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	id := uuid.NewString()
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{currentRevisions: []uint64{5, 8}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: {uuid.NewString()}}, 8: {indexmodel.SinglePartitionKey: {id}}}, changeTarget: 8, changes: []graphstorage.CommittedChangeBatch{{Revision: 8}}}
	control := newFakeProjectionControl(4)
	store, scheduler := openWorkerDependencies(t)
	worker := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, control, fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	handle, err := store.OpenActive(ctx, version.ID, indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey))
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	if header := handle.Reader().Header(); header.BuildRevision != 8 || header.DurableRevision != 8 {
		t.Fatalf("header = %#v, want fresh rebuild at revision 8", header)
	}
}

func TestBuildWorkerPartitionMoveRemovesEmptyArtifactAndBuildsDestination(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	embeddingID := uuid.NewString()
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {"partition:a": {embeddingID}}}, changeTarget: 5}
	store, scheduler := openWorkerDependencies(t)
	control := newFakeProjectionControl(1)
	worker := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, control, fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	source.currentIndex = 0
	source.currentRevisions = []uint64{6}
	source.partitions[6] = map[string][]string{"partition:b": {embeddingID}}
	source.changeTarget = 6
	source.changes = []graphstorage.CommittedChangeBatch{{Revision: 6}}
	control.setFences([2]uint64{1, 1})
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.OpenActive(ctx, version.ID, indexmodel.StablePartitionID(version.ID, "partition:a")); !errors.Is(err, indexstorage.ErrGenerationNotFound) {
		t.Fatalf("source partition remains active: %v", err)
	}
	destination, err := store.OpenActive(ctx, version.ID, indexmodel.StablePartitionID(version.ID, "partition:b"))
	if err != nil {
		t.Fatal(err)
	}
	defer destination.Close()
	if got, err := destination.Reader().Entry(0); err != nil || got != embeddingID {
		t.Fatalf("destination entry = %q, %v", got, err)
	}
}

func TestBuildWorkerCheckpointFailureExposesNoPartialGeneration(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: {uuid.NewString()}}}, changeTarget: 5}
	control := newFakeProjectionControl(1)
	control.failType = projection.RecordTypeCheckpointPublish
	control.failCount = 1
	store, scheduler := openWorkerDependencies(t)
	worker := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, control, fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := worker.RunOnce(ctx); err == nil {
		t.Fatal("RunOnce succeeded despite checkpoint publication failure")
	}
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	if _, ok := store.ActiveGenerationID(version.ID, partitionID); ok {
		t.Fatal("checkpoint failure exposed a local active generation")
	}
	source.currentIndex = 0
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.ActiveGenerationID(version.ID, partitionID); !ok {
		t.Fatal("retry did not publish a complete generation")
	}
}

func TestBuildWorkerLeadershipChangeLeavesPredecessorServing(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: {uuid.NewString()}}}, changeTarget: 5}
	control := newFakeProjectionControl(1)
	store, scheduler := openWorkerDependencies(t)
	worker := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, control, fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	predecessor, ok := store.ActiveGenerationID(version.ID, partitionID)
	if !ok {
		t.Fatal("missing predecessor")
	}
	source.currentIndex = 0
	source.currentRevisions = []uint64{6}
	source.partitions[6] = map[string][]string{indexmodel.SinglePartitionKey: {uuid.NewString()}}
	source.changeTarget = 6
	source.changes = []graphstorage.CommittedChangeBatch{{Revision: 6}}
	control.setFences([2]uint64{1, 1}, [2]uint64{1, 1}, [2]uint64{1, 2})
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	active, ok := store.ActiveGenerationID(version.ID, partitionID)
	if !ok || active != predecessor {
		t.Fatalf("active = %s, %v; want predecessor %s", active, ok, predecessor)
	}
}

func TestBuildWorkerReplacementRetainsPinnedPredecessor(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: {uuid.NewString()}}}, changeTarget: 5}
	control := newFakeProjectionControl(1)
	store, scheduler := openWorkerDependencies(t)
	worker := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, control, fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	pinned, err := store.OpenActive(ctx, version.ID, partitionID)
	if err != nil {
		t.Fatal(err)
	}
	predecessor := pinned.Manifest().Header.GenerationID
	source.currentIndex = 0
	source.currentRevisions = []uint64{6}
	source.partitions[6] = map[string][]string{indexmodel.SinglePartitionKey: {uuid.NewString()}}
	source.changeTarget = 6
	source.changes = []graphstorage.CommittedChangeBatch{{Revision: 6}}
	control.setFences([2]uint64{1, 1})
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	active, _ := store.ActiveGenerationID(version.ID, partitionID)
	if active == predecessor {
		t.Fatal("replacement did not supersede predecessor")
	}
	oldHandle, err := store.OpenGeneration(ctx, predecessor)
	if err != nil {
		t.Fatalf("pinned predecessor unavailable: %v", err)
	}
	_ = oldHandle.Close()
	_ = pinned.Close()
	if _, err := store.OpenGeneration(ctx, predecessor); !errors.Is(err, indexstorage.ErrGenerationNotFound) {
		t.Fatalf("OpenGeneration after pins drained error = %v", err)
	}
}

func TestBuildWorkerRecoversPublishedGenerationIntoFreshRegistry(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: {uuid.NewString()}}}, changeTarget: 5}
	store, scheduler := openWorkerDependencies(t)
	firstControl := newFakeProjectionControl(1)
	first := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, firstControl, fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := first.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	generationID, _ := store.ActiveGenerationID(version.ID, partitionID)
	source.currentIndex = 0
	freshControl := newFakeProjectionControl(1)
	second := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, freshControl, fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := second.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	got, _ := store.ActiveGenerationID(version.ID, partitionID)
	if got != generationID {
		t.Fatalf("recovery replaced valid generation: got %s want %s", got, generationID)
	}
	assertReadyProjection(t, freshControl.registry.Snapshot(), version, 5)
}

func TestBuildWorkerRetireOperationWaitsForPinnedReaders(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: {uuid.NewString()}}}, changeTarget: 5}
	store, scheduler := openWorkerDependencies(t)
	worker := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, newFakeProjectionControl(1), fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	pinned, err := store.OpenActive(ctx, version.ID, partitionID)
	if err != nil {
		t.Fatal(err)
	}
	generationID := pinned.Manifest().Header.GenerationID
	operation := indexmodel.OperationIntent{ID: indexmodel.StableOperationID("retire", indexmodel.OperationRetireVersion), Kind: indexmodel.OperationRetireVersion, State: indexmodel.OperationPending, TargetVersionID: version.ID, LogicalRevision: 6}
	manager.mu.Lock()
	manager.versions[0].Lifecycle = indexmodel.VersionLifecycleRetired
	manager.operations = []indexmodel.OperationIntent{operation}
	manager.mu.Unlock()
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	manager.mu.Lock()
	state := manager.operations[0].State
	manager.mu.Unlock()
	if state != indexmodel.OperationPending {
		t.Fatalf("retire operation state while pinned = %s", state)
	}
	_ = pinned.Close()
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	manager.mu.Lock()
	state = manager.operations[0].State
	manager.mu.Unlock()
	if state != indexmodel.OperationSucceeded {
		t.Fatalf("retire operation state = %s", state)
	}
	if _, err := store.OpenGeneration(ctx, generationID); !errors.Is(err, indexstorage.ErrGenerationNotFound) {
		t.Fatalf("retired generation remains available: %v", err)
	}
}

func TestBuildWorkerTransitionsReadyServingAndSupersededLocalStates(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: {uuid.NewString()}}}, changeTarget: 5}
	store, scheduler := openWorkerDependencies(t)
	worker := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, newFakeProjectionControl(1), fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	assertOnlyGenerationState(t, store, indexmodel.GenerationStateReady)
	manager.mu.Lock()
	manager.versions[0].Lifecycle = indexmodel.VersionLifecycleActive
	manager.versions[0].ActivationRevision = 5
	manager.versions[0].ETag, _ = indexmodel.VersionETag(manager.versions[0])
	manager.mu.Unlock()
	source.currentIndex = 0
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	assertOnlyGenerationState(t, store, indexmodel.GenerationStateServing)
	manager.mu.Lock()
	manager.versions[0].Lifecycle = indexmodel.VersionLifecycleDeprecated
	manager.mu.Unlock()
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	assertOnlyGenerationState(t, store, indexmodel.GenerationStateSuperseded)
}

func TestValidateBuildPostconditionRequiresCurrentGenerationForNonEmptyMembership(t *testing.T) {
	version := projectionVersion(t)
	partitionKey := indexmodel.SinglePartitionKey
	partitionID := indexmodel.StablePartitionID(version.ID, partitionKey)
	serving := indexmodel.Generation{IndexVersionID: version.ID, PartitionID: partitionID, State: indexmodel.GenerationStateServing, EntryCount: 1, AppliedRevision: 5, DurableRevision: 5}
	tests := []struct {
		name        string
		lifecycle   indexmodel.VersionLifecycle
		entries     map[string]uint64
		generations []indexmodel.Generation
		wantErr     bool
	}{
		{name: "non-empty membership with serving generation", lifecycle: indexmodel.VersionLifecycleActive, entries: map[string]uint64{partitionKey: 1}, generations: []indexmodel.Generation{serving}},
		{name: "non-empty membership with superseded generation only", lifecycle: indexmodel.VersionLifecycleActive, entries: map[string]uint64{partitionKey: 1}, generations: []indexmodel.Generation{{IndexVersionID: version.ID, PartitionID: partitionID, State: indexmodel.GenerationStateSuperseded, EntryCount: 1, AppliedRevision: 5, DurableRevision: 5}}, wantErr: true},
		{name: "non-empty membership with lagging serving generation", lifecycle: indexmodel.VersionLifecycleActive, entries: map[string]uint64{partitionKey: 1}, generations: []indexmodel.Generation{{IndexVersionID: version.ID, PartitionID: partitionID, State: indexmodel.GenerationStateServing, EntryCount: 1, AppliedRevision: 4, DurableRevision: 4}}, wantErr: true},
		{name: "preparing version requires ready generation", lifecycle: indexmodel.VersionLifecyclePreparing, entries: map[string]uint64{partitionKey: 1}, generations: []indexmodel.Generation{{IndexVersionID: version.ID, PartitionID: partitionID, State: indexmodel.GenerationStateReady, EntryCount: 1, AppliedRevision: 5, DurableRevision: 5}}},
		{name: "empty membership requires no generation", lifecycle: indexmodel.VersionLifecycleActive},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			candidate := version
			candidate.Lifecycle = testCase.lifecycle
			err := validateBuildPostcondition(candidate, 5, testCase.entries, testCase.generations)
			if (err != nil) != testCase.wantErr {
				t.Fatalf("validation error=%v wantErr=%v", err, testCase.wantErr)
			}
		})
	}
}

func TestBuildWorkerQuarantinesAndRebuildsRuntimeCorruption(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: {uuid.NewString()}}}, changeTarget: 5}
	root := t.TempDir()
	store, err := indexstorage.Open(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	_, scheduler := openWorkerDependencies(t)
	control := newFakeProjectionControl(1)
	worker := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, control, fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	corruptGeneration, _ := store.ActiveGenerationID(version.ID, partitionID)
	if err := os.WriteFile(filepath.Join(root, "generations", string(corruptGeneration), "generation.mycelflat"), []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	source.currentIndex = 0
	control.setFences([2]uint64{1, 1})
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	rebuilt, ok := store.ActiveGenerationID(version.ID, partitionID)
	if !ok || rebuilt == corruptGeneration {
		t.Fatalf("rebuilt generation = %s, %v; corrupt = %s", rebuilt, ok, corruptGeneration)
	}
	quarantined, err := os.ReadDir(filepath.Join(root, "quarantine"))
	if err != nil || len(quarantined) == 0 {
		t.Fatalf("quarantine = %#v, %v", quarantined, err)
	}
}

func TestBuildWorkerPromotedLeaderRebuildsWithNewFence(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	manager := &fakeBuildManager{versions: []indexmodel.Version{version}}
	source := &fakeBuildSource{currentRevisions: []uint64{5}, partitions: map[uint64]map[string][]string{5: {indexmodel.SinglePartitionKey: {uuid.NewString()}}}, changeTarget: 5}
	store, scheduler := openWorkerDependencies(t)
	first := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, newFakeProjectionControl(1), fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := first.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	oldGeneration, _ := store.ActiveGenerationID(version.ID, partitionID)
	source.currentIndex = 0
	promotedControl := newFakeProjectionControl(2)
	promoted := NewBuildWorker(BuildWorkerConfig{Enabled: true}, manager, source, promotedControl, fixedBuildScopes{[]Scope{scope}}, store, scheduler)
	if err := promoted.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	newGeneration, _ := store.ActiveGenerationID(version.ID, partitionID)
	if newGeneration == oldGeneration {
		t.Fatal("promoted leader reused a generation carrying the stale fencing epoch")
	}
	snapshot := promotedControl.registry.Snapshot()
	if len(snapshot.Checkpoints) != 1 || snapshot.Checkpoints[0].FencingEpoch != 2 {
		t.Fatalf("checkpoints = %#v", snapshot.Checkpoints)
	}
}

func TestProjectionActivationReadinessRequiresCompleteCurrentCoverage(t *testing.T) {
	ctx := context.Background()
	version := projectionVersion(t)
	scope := Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	source := &fakeBuildSource{currentRevisions: []uint64{8}, partitions: map[uint64]map[string][]string{8: {indexmodel.SinglePartitionKey: {uuid.NewString()}}}}
	control := newFakeProjectionControl(3)
	definition, err := ProjectionDefinition(version, indexmodel.SinglePartitionKey, 1)
	if err != nil {
		t.Fatal(err)
	}
	applyProjectionRecord(t, control, projection.Record{Version: projection.RecordVersion, Type: projection.RecordTypeDefinitionUpsert, Definition: &definition}, "definition")
	checkpoint := projection.Checkpoint{ProjectionID: definition.ID, Published: projection.Frontier{Revision: 7}, ConfigurationEpoch: 1, ConfigurationHash: definition.ConfigurationHash, MaterializerVersion: definition.MaterializerVersion, FencingEpoch: 3, ArtifactGeneration: uuid.NewString(), State: projection.StateReady}
	applyProjectionRecord(t, control, projection.Record{Version: projection.RecordVersion, Type: projection.RecordTypeCheckpointPublish, Checkpoint: &checkpoint, Expected: &projection.CheckpointExpectation{ProjectionID: definition.ID}}, "checkpoint-7")
	status := projection.ReplicaStatus{ProjectionID: definition.ID, NodeID: "1", State: projection.StateReady, Required: projection.Frontier{Revision: 7}, Published: projection.Frontier{Revision: 7}, ConfigurationEpoch: 1, MaterializerVersion: definition.MaterializerVersion, FencingEpoch: 3, ArtifactGeneration: checkpoint.ArtifactGeneration}
	applyProjectionRecord(t, control, projection.Record{Version: projection.RecordVersion, Type: projection.RecordTypeReplicaStatus, Replica: &status}, "status-7")
	readiness := NewProjectionActivationReadiness(source, control, newTestScheduler(t))
	ready, err := readiness.ReadyForActivation(ctx, scope, version)
	if err != nil || ready {
		t.Fatalf("ReadyForActivation lagged = %v, %v", ready, err)
	}
	checkpoint8 := checkpoint
	checkpoint8.Published.Revision = 8
	expected := projection.CheckpointExpectation{ProjectionID: definition.ID, Exists: true, Published: checkpoint.Published, ConfigurationEpoch: checkpoint.ConfigurationEpoch, FencingEpoch: checkpoint.FencingEpoch, ArtifactGeneration: checkpoint.ArtifactGeneration}
	applyProjectionRecord(t, control, projection.Record{Version: projection.RecordVersion, Type: projection.RecordTypeCheckpointPublish, Checkpoint: &checkpoint8, Expected: &expected}, "checkpoint-8")
	status.Required.Revision = 8
	status.Published.Revision = 8
	applyProjectionRecord(t, control, projection.Record{Version: projection.RecordVersion, Type: projection.RecordTypeReplicaStatus, Replica: &status}, "status-8")
	source.currentIndex = 0
	ready, err = readiness.ReadyForActivation(ctx, scope, version)
	if err != nil || !ready {
		t.Fatalf("ReadyForActivation complete = %v, %v", ready, err)
	}
}

func openWorkerDependencies(t *testing.T) (*indexstorage.Store, *maintenancescheduler.Scheduler) {
	t.Helper()
	store, err := indexstorage.Open(context.Background(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return store, newTestScheduler(t)
}

func newTestScheduler(t *testing.T) *maintenancescheduler.Scheduler {
	t.Helper()
	scheduler, err := maintenancescheduler.New(maintenancescheduler.Config{MaximumConcurrent: 2, MaximumPerDomain: 1, MaximumCPUUnits: 2, MaximumMemoryBytes: 8 << 20, MaximumIOBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	return scheduler
}

func assertOnlyGenerationState(t *testing.T, store *indexstorage.Store, want indexmodel.GenerationState) {
	t.Helper()
	generations, err := store.Generations(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(generations) != 1 || generations[0].State != want {
		t.Fatalf("generations = %#v, want state %s", generations, want)
	}
}

func clonePartitions(values map[string][]string) map[string][]string {
	out := make(map[string][]string, len(values))
	for key, ids := range values {
		out[key] = append([]string(nil), ids...)
	}
	return out
}

func assertReadyProjection(t *testing.T, snapshot projection.Snapshot, version indexmodel.Version, revision uint64) {
	t.Helper()
	definition, err := ProjectionDefinition(version, indexmodel.SinglePartitionKey, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, checkpoint := range snapshot.Checkpoints {
		if checkpoint.ProjectionID == definition.ID && checkpoint.State == projection.StateReady && checkpoint.Published.Revision >= revision {
			return
		}
	}
	t.Fatalf("ready checkpoint through %d not found: %#v", revision, snapshot.Checkpoints)
}

func applyProjectionRecord(t *testing.T, control *fakeProjectionControl, record projection.Record, commandID string) {
	t.Helper()
	if err := control.PublishIndexProjectionRecord(context.Background(), "space", record, commandID); err != nil {
		t.Fatal(err)
	}
}
