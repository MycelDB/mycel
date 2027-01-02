package service

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	indexhnsw "github.com/myceldb/mycel/internal/index/hnsw"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexstorage "github.com/myceldb/mycel/internal/index/storage"
	maintenancescheduler "github.com/myceldb/mycel/internal/maintenance/scheduler"
	"github.com/myceldb/mycel/internal/projection"
	"github.com/myceldb/mycel/internal/runtime"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
)

const (
	BuildWorkerModuleName              = "index-build-worker"
	DefaultHNSWSegmentEntries          = uint32(25_000)
	MaximumHNSWSegmentEntries          = uint32(100_000)
	maximumHNSWBuildWorkingMemoryBytes = uint64(512 << 20)
)

var errIndexLeadershipChanged = errors.New("index build leadership changed")

type BuildWorkerConfig struct {
	Enabled            bool
	Interval           time.Duration
	AdaptivePolicy     *AdaptiveGenerationPolicy
	HNSWSegmentEntries uint32
}

type buildManager interface {
	ListVersions(context.Context, Scope, indexmodel.IndexID, []indexmodel.VersionLifecycle, uint64) ([]indexmodel.Version, uint64, error)
	ListOperations(context.Context, Scope, []indexmodel.OperationState, uint64) ([]indexmodel.OperationIntent, uint64, error)
	GetVersion(context.Context, Scope, indexmodel.IndexVersionID, uint64) (indexmodel.Version, uint64, error)
	FinishOperation(context.Context, FinishOperationInput) (OperationResult, error)
}

type BuildWorker struct {
	mu        sync.Mutex
	config    BuildWorkerConfig
	manager   buildManager
	source    BuildSource
	control   ProjectionControl
	scopes    BuildScopeLister
	storage   *indexstorage.Store
	scheduler *maintenancescheduler.Scheduler
	logger    *slog.Logger
	cancel    context.CancelFunc
	done      chan struct{}
	started   time.Time
	lastRun   time.Time
	lastErr   string
	wake      chan struct{}
}

type buildVersionResult struct {
	targetRevision   uint64
	ready            bool
	partitionEntries map[string]uint64
}

func NewBuildWorker(config BuildWorkerConfig, manager buildManager, source BuildSource, control ProjectionControl, scopes BuildScopeLister, storage *indexstorage.Store, scheduler *maintenancescheduler.Scheduler) *BuildWorker {
	if config.Interval <= 0 {
		config.Interval = 5 * time.Second
	}
	if config.HNSWSegmentEntries == 0 {
		config.HNSWSegmentEntries = DefaultHNSWSegmentEntries
	}
	return &BuildWorker{config: config, manager: manager, source: source, control: control, scopes: scopes, storage: storage, scheduler: scheduler, wake: make(chan struct{}, 1)}
}

func (w *BuildWorker) Name() string { return BuildWorkerModuleName }

func (w *BuildWorker) Init(_ context.Context, host runtime.Host) runtime.InitResult {
	if host != nil {
		w.logger = host.Log()
	}
	if w.manager == nil || w.source == nil || w.control == nil || w.scopes == nil || w.storage == nil || w.scheduler == nil {
		return runtime.Abort(BuildWorkerModuleName, "dependencies", "index build worker dependencies are incomplete", errors.New("manager, source, projection control, scopes, storage, and scheduler are required"))
	}
	if w.config.AdaptivePolicy != nil {
		if err := w.config.AdaptivePolicy.Validate(); err != nil {
			return runtime.Abort(BuildWorkerModuleName, "configuration", "index adaptive generation policy is invalid", err)
		}
	}
	if w.config.HNSWSegmentEntries == 0 || w.config.HNSWSegmentEntries > MaximumHNSWSegmentEntries {
		return runtime.Abort(BuildWorkerModuleName, "configuration", "index HNSW segment population is invalid", errors.New("HNSW segment entries must be between 1 and 100000"))
	}
	return runtime.OK(BuildWorkerModuleName)
}

func (w *BuildWorker) Start(parent context.Context) error {
	if !w.config.Enabled {
		return nil
	}
	w.mu.Lock()
	if w.cancel != nil {
		w.mu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	w.cancel = cancel
	w.done = make(chan struct{})
	w.started = time.Now().UTC()
	done := w.done
	w.mu.Unlock()
	go w.loop(ctx, done)
	return nil
}

func (w *BuildWorker) Stop(ctx context.Context) error {
	w.mu.Lock()
	cancel, done := w.cancel, w.done
	w.cancel, w.done = nil, nil
	w.mu.Unlock()
	if cancel == nil || done == nil {
		return nil
	}
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *BuildWorker) Status(context.Context) runtime.ServiceStatus {
	w.mu.Lock()
	defer w.mu.Unlock()
	state := "disabled"
	if w.config.Enabled {
		state = "stopped"
	}
	if w.cancel != nil {
		state = "running"
	}
	return runtime.ServiceStatus{Name: BuildWorkerModuleName, State: state, Started: w.cancel != nil, StartedAt: w.started, LastError: w.lastErr}
}

func (w *BuildWorker) loop(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	w.runAndRecord(ctx)
	ticker := time.NewTicker(w.config.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.runAndRecord(ctx)
		case <-w.wake:
			w.runAndRecord(ctx)
		}
	}
}

func (w *BuildWorker) Wake() {
	if w == nil || w.wake == nil {
		return
	}
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *BuildWorker) runAndRecord(ctx context.Context) {
	err := w.RunOnce(ctx)
	w.mu.Lock()
	w.lastRun = time.Now().UTC()
	if err != nil && !errors.Is(err, context.Canceled) {
		w.lastErr = err.Error()
	} else {
		w.lastErr = ""
	}
	w.mu.Unlock()
	if err != nil && !errors.Is(err, context.Canceled) && w.logger != nil {
		w.logger.Warn("index build worker pass failed", "error", err)
	}
}

// RunScope performs one leader-fenced build/reconciliation pass for exactly one
// authorized domain scope. It is used by explicit maintenance APIs so an
// operator cannot trigger work in unrelated scopes.
func (w *BuildWorker) RunScope(ctx context.Context, scope Scope) error {
	if !w.config.Enabled {
		return nil
	}
	validated, _, err := validateScope(scope)
	if err != nil {
		return err
	}
	scope = validated
	if _, _, err := w.control.LocalIndexProjectionFence(ctx, scope.SpaceID); err != nil {
		return err
	}
	return w.runScope(ctx, scope, true)
}

func (w *BuildWorker) RunOnce(ctx context.Context) error {
	if !w.config.Enabled {
		return nil
	}
	scopes, err := w.scopes.ListIndexBuildScopes(ctx)
	if err != nil {
		return err
	}
	sort.Slice(scopes, func(i, j int) bool {
		if scopes[i].SpaceID != scopes[j].SpaceID {
			return scopes[i].SpaceID < scopes[j].SpaceID
		}
		return scopes[i].DomainID < scopes[j].DomainID
	})
	var joined error
	for _, scope := range scopes {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, _, err := w.control.LocalIndexProjectionFence(ctx, scope.SpaceID); err != nil {
			continue
		}
		if err := w.runScope(ctx, scope, false); err != nil {
			// Scope discovery includes domains that have no schema/catalog yet.
			// Those are not index-worker failures; explicit RunScope still
			// returns the error to its caller.
			if errors.Is(err, schemamodel.ErrNotFound) {
				continue
			}
			joined = errors.Join(joined, err)
		}
	}
	return joined
}

// runScope lets background passes defer transient leader changes, while explicit
// maintenance callers must observe them so a fenced pass cannot report success.
func (w *BuildWorker) runScope(ctx context.Context, scope Scope, failOnLeadershipChange bool) error {
	versions, _, err := w.manager.ListVersions(ctx, scope, "", nil, 0)
	if err != nil {
		return fmt.Errorf("list index versions: %w", err)
	}
	operations, _, err := w.manager.ListOperations(ctx, scope, []indexmodel.OperationState{indexmodel.OperationPending}, 0)
	if err != nil {
		return fmt.Errorf("list index operations: %w", err)
	}
	buildOperations := map[indexmodel.IndexVersionID]indexmodel.OperationIntent{}
	for _, operation := range operations {
		if operation.Kind == indexmodel.OperationBuildVersion {
			buildOperations[operation.TargetVersionID] = operation
		}
	}
	var joined error
	for _, version := range versions {
		if version.Kind != indexmodel.KindVector {
			// Phase 7 lexical generations are built by the isolated target lexical
			// builder. The legacy vector worker must not consume their intents.
			continue
		}
		if version.Lifecycle != indexmodel.VersionLifecyclePreparing && version.Lifecycle != indexmodel.VersionLifecycleActive {
			continue
		}
		result, buildErr := w.buildVersion(ctx, scope, version)
		if buildErr != nil {
			if failOnLeadershipChange || !errors.Is(buildErr, errIndexLeadershipChanged) {
				joined = errors.Join(joined, buildErr)
			}
			continue
		}
		if result.ready && len(result.partitionEntries) > 0 {
			if postconditionErr := w.verifyBuildPostcondition(ctx, version, result); postconditionErr != nil {
				joined = errors.Join(joined, postconditionErr)
				continue
			}
		}
		operation, pending := buildOperations[version.ID]
		if !pending || !result.ready {
			continue
		}
		current, err := w.source.IndexBuildCurrentRevision(ctx, scope.SpaceID, scope.DomainID)
		if err != nil {
			joined = errors.Join(joined, err)
			continue
		}
		if current != result.targetRevision {
			continue
		}
		_, err = w.manager.FinishOperation(ctx, FinishOperationInput{Scope: scope, OperationID: operation.ID, State: indexmodel.OperationSucceeded, IdempotencyKey: finishOperationIdentity(operation, result.targetRevision, "succeeded")})
		if err != nil {
			joined = errors.Join(joined, err)
		}
	}
	statePermit, err := w.scheduler.Acquire(ctx, maintenancescheduler.Request{Class: maintenancescheduler.WorkIndexValidation, SpaceID: scope.SpaceID, DomainID: scope.DomainID, CPUUnits: 1, MemoryBytes: 1 << 20, IOBytes: 1 << 20})
	if err != nil {
		joined = errors.Join(joined, err)
	} else {
		if err := w.reconcileGenerationStates(ctx, versions); err != nil {
			joined = errors.Join(joined, err)
		}
		statePermit.Release()
	}
	for _, operation := range operations {
		if operation.Kind == indexmodel.OperationRetireVersion || operation.Kind == indexmodel.OperationDeleteIndex {
			if err := w.finishDestructiveOperation(ctx, scope, operation); err != nil && !errors.Is(err, indexstorage.ErrPinned) {
				joined = errors.Join(joined, err)
			}
		}
	}
	return joined
}

func (w *BuildWorker) buildVersion(ctx context.Context, scope Scope, version indexmodel.Version) (buildVersionResult, error) {
	nodeID, fencingEpoch, err := w.control.LocalIndexProjectionFence(ctx, scope.SpaceID)
	if err != nil {
		return buildVersionResult{}, errIndexLeadershipChanged
	}
	workClass := maintenancescheduler.WorkIndexBuild
	switch version.Readiness {
	case catalogmodel.ReadinessReady:
		workClass = maintenancescheduler.WorkIndexCatchUp
	case catalogmodel.ReadinessBlocked, catalogmodel.ReadinessFailed:
		workClass = maintenancescheduler.WorkIndexRebuild
	}
	baselineRevision, err := w.source.IndexBuildCurrentRevision(ctx, scope.SpaceID, scope.DomainID)
	if err != nil {
		return buildVersionResult{}, err
	}
	partitions, served, err := w.source.CaptureIndexMembership(ctx, version, baselineRevision)
	if err != nil {
		return buildVersionResult{}, err
	}
	if served != baselineRevision {
		return buildVersionResult{}, errors.New("index build baseline revision changed")
	}
	changes, targetRevision, err := w.source.CommittedIndexChangesAfter(ctx, scope.SpaceID, scope.DomainID, baselineRevision)
	if err != nil {
		return buildVersionResult{}, err
	}
	if targetRevision > baselineRevision {
		if !contiguousIndexChanges(changes, baselineRevision, targetRevision) {
			// The journal window expired. Rebuild from one fresh exact snapshot
			// instead of accepting an unprovable incremental result.
			baselineRevision, err = w.source.IndexBuildCurrentRevision(ctx, scope.SpaceID, scope.DomainID)
			if err != nil {
				return buildVersionResult{}, err
			}
			targetRevision = baselineRevision
		}
		partitions, served, err = w.source.CaptureIndexMembership(ctx, version, targetRevision)
		if err != nil {
			return buildVersionResult{}, err
		}
		if served != targetRevision {
			return buildVersionResult{}, errors.New("index build catch-up revision changed")
		}
	}
	keys := make([]string, 0, len(partitions))
	partitionEntries := make(map[string]uint64, len(partitions))
	entryCount := uint64(0)
	for key, ids := range partitions {
		if len(ids) != 0 {
			keys = append(keys, key)
			partitionEntries[key] = uint64(len(ids))
			entryCount += uint64(len(ids))
		}
	}
	sort.Strings(keys)
	cpuUnits, memoryBytes, ioBytes := uint64(1), uint64(1<<20), uint64(1<<20)
	if permittedAlgorithm(version.VectorConfiguration.PermittedAlgorithms, indexmodel.AlgorithmHNSW) {
		cpuUnits = 2
		admittedEntries := entryCount
		if admittedEntries > uint64(w.config.HNSWSegmentEntries) {
			admittedEntries = uint64(w.config.HNSWSegmentEntries)
		}
		memoryBytes = estimateHNSWBuildMemory(admittedEntries, version.VectorConfiguration.Dimensions, hnswMaximumConnections(version))
		if memoryBytes < 1<<20 {
			memoryBytes = 1 << 20
		}
		if memoryBytes > maximumHNSWBuildWorkingMemoryBytes {
			memoryBytes = maximumHNSWBuildWorkingMemoryBytes
		}
		vectorBytesPerEntry := uint64(version.VectorConfiguration.Dimensions) * 4
		if vectorBytesPerEntry != 0 && entryCount > uint64(1<<30)/vectorBytesPerEntry {
			ioBytes = 1 << 30
		} else {
			ioBytes = entryCount * vectorBytesPerEntry
			if ioBytes < 1<<20 {
				ioBytes = 1 << 20
			}
		}
	}
	permit, err := w.scheduler.Acquire(ctx, maintenancescheduler.Request{Class: workClass, SpaceID: version.SpaceID, DomainID: version.DomainID, CPUUnits: cpuUnits, MemoryBytes: memoryBytes, IOBytes: ioBytes})
	if err != nil {
		return buildVersionResult{}, err
	}
	defer permit.Release()
	if err := w.storage.FenceCorruptActive(ctx); err != nil {
		return buildVersionResult{}, err
	}
	if err := w.deactivateEmptyPartitions(ctx, version, partitions, targetRevision, fencingEpoch); err != nil {
		return buildVersionResult{}, err
	}
	for _, key := range keys {
		if err := w.ensurePartition(ctx, version, key, partitions[key], baselineRevision, targetRevision, nodeID, fencingEpoch); err != nil {
			return buildVersionResult{targetRevision: targetRevision}, err
		}
	}
	return buildVersionResult{targetRevision: targetRevision, ready: true, partitionEntries: partitionEntries}, nil
}

func (w *BuildWorker) verifyBuildPostcondition(ctx context.Context, version indexmodel.Version, result buildVersionResult) error {
	generations, err := w.storage.Generations(ctx)
	if err != nil {
		return err
	}
	return validateBuildPostcondition(version, result.targetRevision, result.partitionEntries, generations)
}

func validateBuildPostcondition(version indexmodel.Version, targetRevision uint64, partitionEntries map[string]uint64, generations []indexmodel.Generation) error {
	if len(partitionEntries) == 0 {
		return nil
	}
	var expectedState indexmodel.GenerationState
	switch version.Lifecycle {
	case indexmodel.VersionLifecyclePreparing:
		expectedState = indexmodel.GenerationStateReady
	case indexmodel.VersionLifecycleActive:
		expectedState = indexmodel.GenerationStateServing
	default:
		return errors.New("index build postcondition version lifecycle is not buildable")
	}
	for partitionKey, entryCount := range partitionEntries {
		partitionID := indexmodel.StablePartitionID(version.ID, partitionKey)
		found := false
		for _, generation := range generations {
			if generation.IndexVersionID != version.ID || generation.PartitionID != partitionID || generation.State != expectedState {
				continue
			}
			if generation.EntryCount == entryCount && generation.AppliedRevision >= targetRevision && generation.DurableRevision >= targetRevision {
				found = true
				break
			}
		}
		if !found {
			return errors.New("index build postcondition is not satisfied")
		}
	}
	return nil
}

func (w *BuildWorker) ensurePartition(ctx context.Context, version indexmodel.Version, partitionKey string, embeddingIDs []string, baselineRevision, targetRevision, nodeID, fencingEpoch uint64) error {
	partitionID := indexmodel.StablePartitionID(version.ID, partitionKey)
	currentAlgorithm := indexmodel.Algorithm("")
	if handle, openErr := w.storage.OpenActive(ctx, version.ID, partitionID); openErr == nil {
		currentAlgorithm = handle.Manifest().Header.Algorithm
		_ = handle.Close()
	} else if !errors.Is(openErr, indexstorage.ErrGenerationNotFound) && !errors.Is(openErr, indexstorage.ErrCorruptArtifact) {
		return openErr
	}
	algorithm, err := selectGenerationAlgorithm(version, currentAlgorithm, uint64(len(embeddingIDs)), w.config.AdaptivePolicy)
	if err != nil {
		return err
	}
	definition, err := w.ensureDefinition(ctx, version, partitionKey, targetRevision, fencingEpoch)
	if err != nil {
		return err
	}
	if manifest, ok, err := w.usableActiveManifest(ctx, version, partitionID, algorithm, targetRevision, fencingEpoch); err != nil {
		return err
	} else if ok {
		return w.publishRecoveredManifest(ctx, version, definition, manifest, targetRevision)
	}
	expectedActive, hasActive := w.storage.ActiveGenerationID(version.ID, partitionID)
	buildEpoch, err := w.storage.NextBuildEpoch(ctx, version.ID, partitionID, nodeID)
	if err != nil {
		return err
	}
	generationID := indexmodel.StableGenerationID(version.ID, partitionKey, nodeID, buildEpoch, algorithm)
	now := time.Now().UTC()
	building := indexmodel.Generation{ID: generationID, IndexVersionID: version.ID, PartitionID: partitionID, PartitionKey: partitionKey, NodeID: nodeID, BuildEpoch: buildEpoch, Algorithm: algorithm, State: indexmodel.GenerationStateBuilding, BuildRevision: baselineRevision, AppliedRevision: baselineRevision, SecurityPopulation: version.SecurityPopulation, CreateTime: now, UpdateTime: now}
	hasPublishedStatus, err := w.hasReplicaStatus(ctx, definition, nodeID)
	if err != nil {
		return err
	}
	if !hasActive && !hasPublishedStatus {
		if err := w.publishGenerationStatus(ctx, definition, building, targetRevision, fencingEpoch); err != nil {
			return err
		}
	}
	if !hasActive && !hasPublishedStatus && targetRevision > baselineRevision {
		catchingUp := building
		catchingUp.State = indexmodel.GenerationStateCatchingUp
		catchingUp.AppliedRevision = targetRevision
		catchingUp.UpdateTime = time.Now().UTC()
		if err := w.publishGenerationStatus(ctx, definition, catchingUp, targetRevision, fencingEpoch); err != nil {
			return err
		}
	}
	header := indexstorage.GenerationHeader{GenerationID: generationID, IndexVersionID: version.ID, PartitionID: partitionID, PartitionKey: partitionKey, NodeID: nodeID, BuildEpoch: buildEpoch, Algorithm: algorithm, BuildRevision: baselineRevision, AppliedRevision: targetRevision, DurableRevision: targetRevision, EmbeddingTypeID: version.VectorConfiguration.EmbeddingTypeID, EmbeddingTypeFingerprint: version.VectorConfiguration.EmbeddingTypeFingerprint, ConfigurationFingerprint: version.StructuralFingerprint, SecurityPopulation: version.SecurityPopulation, EntryCount: uint64(len(embeddingIDs)), CreateTime: now}
	buildRequest := indexstorage.BuildRequest{Header: header, ExpectedActiveGenerationID: expectedActive, ProjectionID: definition.ID, Scope: definition.Scope, ConfigurationEpoch: definition.ConfigurationEpoch, FencingEpoch: fencingEpoch}
	if algorithm == indexmodel.AlgorithmHNSW {
		if version.VectorConfiguration.HNSW == nil {
			return errors.New("index build: HNSW configuration is unavailable")
		}
		embeddingIDs = append([]string(nil), embeddingIDs...)
		sort.Strings(embeddingIDs)
		segmentEntries := int(w.config.HNSWSegmentEntries)
		if segmentEntries <= 0 {
			return errors.New("index build: HNSW segment population is invalid")
		}
		admittedEntries := len(embeddingIDs)
		if admittedEntries > segmentEntries {
			admittedEntries = segmentEntries
		}
		if exceedsHNSWBuildMemory(uint64(admittedEntries), version.VectorConfiguration.Dimensions, version.VectorConfiguration.HNSW.MaximumConnections, maximumHNSWBuildWorkingMemoryBytes) {
			return errors.New("index build: HNSW segment working memory ceiling exceeded")
		}
		configuration := indexhnsw.Configuration{Dimensions: version.VectorConfiguration.Dimensions, Metric: version.VectorConfiguration.Metric, MaximumConnections: version.VectorConfiguration.HNSW.MaximumConnections, ConstructionEffort: version.VectorConfiguration.HNSW.ConstructionEffort}
		buildSegment := func(buildCtx context.Context, ordinal uint32) (*indexhnsw.Graph, error) {
			currentNode, currentFence, fenceErr := w.control.LocalIndexProjectionFence(buildCtx, version.SpaceID)
			if fenceErr != nil || currentNode != nodeID || currentFence != fencingEpoch {
				return nil, errors.Join(errIndexLeadershipChanged, fenceErr)
			}
			start := int(ordinal) * segmentEntries
			end := start + segmentEntries
			if start < 0 || start >= len(embeddingIDs) {
				return nil, errors.New("index build: HNSW segment ordinal is invalid")
			}
			if end > len(embeddingIDs) {
				end = len(embeddingIDs)
			}
			segmentIDs := embeddingIDs[start:end]
			vectors, servedRevision, captureErr := w.source.CaptureIndexVectors(buildCtx, version, segmentIDs, targetRevision)
			if captureErr != nil {
				return nil, captureErr
			}
			if servedRevision != targetRevision {
				return nil, errors.New("index build vector snapshot revision changed")
			}
			entries, decodeErr := hnswEntries(version, segmentIDs, vectors)
			if decodeErr != nil {
				return nil, decodeErr
			}
			vectors = nil
			return indexhnsw.BuildOwnedContext(buildCtx, entries, configuration)
		}
		if len(embeddingIDs) > segmentEntries {
			segmentCount := uint32((len(embeddingIDs) + segmentEntries - 1) / segmentEntries)
			buildRequest.HNSWSegmentCount = segmentCount
			buildRequest.BuildHNSWSegment = buildSegment
		} else {
			graph, buildErr := buildSegment(ctx, 0)
			if buildErr != nil {
				return buildErr
			}
			buildRequest.HNSWGraph = graph
		}
	} else {
		buildRequest.EmbeddingIDs = embeddingIDs
	}
	publication, err := w.storage.BeginBuild(ctx, buildRequest)
	if err != nil {
		return err
	}
	abort := true
	defer func() {
		if abort {
			_ = publication.Abort(context.Background())
		}
	}()
	currentNode, currentFence, err := w.control.LocalIndexProjectionFence(ctx, version.SpaceID)
	if err != nil || currentNode != nodeID || currentFence != fencingEpoch {
		return errIndexLeadershipChanged
	}
	currentVersion, _, err := w.manager.GetVersion(ctx, Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}, version.ID, 0)
	if err != nil || currentVersion.StructuralFingerprint != version.StructuralFingerprint || (currentVersion.Lifecycle != indexmodel.VersionLifecyclePreparing && currentVersion.Lifecycle != indexmodel.VersionLifecycleActive) {
		return errors.Join(errIndexLeadershipChanged, err)
	}
	snapshot, err := w.control.IndexProjectionSnapshot(ctx, version.SpaceID)
	if err != nil {
		return err
	}
	expected := checkpointExpectation(snapshot, definition.ID)
	checkpointPublisher := projection.CheckpointCASFunc(func(publishCtx context.Context, checkpoint projection.Checkpoint, expectation projection.CheckpointExpectation) error {
		record := projection.Record{Version: projection.RecordVersion, Type: projection.RecordTypeCheckpointPublish, Checkpoint: &checkpoint, Expected: &expectation}
		return w.control.PublishIndexProjectionRecord(publishCtx, version.SpaceID, record, ProjectionCommandID("checkpoint-"+string(generationID), definition, targetRevision, fencingEpoch))
	})
	if err := projection.PublishArtifact(ctx, projection.PublicationCandidate{Manifest: publication.Manifest(), State: projection.StateReady, Artifact: publication}, expected, checkpointPublisher); err != nil {
		return err
	}
	abort = false
	handle, err := w.storage.OpenActive(ctx, version.ID, partitionID)
	if err != nil {
		return err
	}
	manifest := handle.Manifest()
	_ = handle.Close()
	generationState := indexmodel.GenerationStateReady
	if version.Lifecycle == indexmodel.VersionLifecycleActive {
		generationState = indexmodel.GenerationStateServing
	}
	if err := w.storage.MarkGenerationState(ctx, version.ID, partitionID, generationID, generationState); err != nil {
		return err
	}
	generation, err := manifest.Generation(generationState)
	if err != nil {
		return err
	}
	if err := w.publishGenerationStatus(ctx, definition, generation, targetRevision, fencingEpoch); err != nil {
		return err
	}
	if expectedActive != "" && expectedActive != generationID {
		if retireErr := w.storage.Retire(ctx, expectedActive); retireErr != nil && !errors.Is(retireErr, indexstorage.ErrPinned) {
			return retireErr
		}
	}
	return nil
}

func (w *BuildWorker) ensureDefinition(ctx context.Context, version indexmodel.Version, partitionKey string, targetRevision, fencingEpoch uint64) (projection.Definition, error) {
	snapshot, err := w.control.IndexProjectionSnapshot(ctx, version.SpaceID)
	if err != nil {
		return projection.Definition{}, err
	}
	epoch := uint64(1)
	candidate, err := ProjectionDefinition(version, partitionKey, epoch)
	if err != nil {
		return projection.Definition{}, err
	}
	for _, observed := range snapshot.Definitions {
		if observed.ID != candidate.ID {
			continue
		}
		if observed.ConfigurationHash == version.StructuralFingerprint && observed.MaterializerVersion == indexstorage.MaterializerVersion {
			epoch = observed.ConfigurationEpoch
		} else {
			epoch = observed.ConfigurationEpoch + 1
		}
		break
	}
	definition, err := ProjectionDefinition(version, partitionKey, epoch)
	if err != nil {
		return projection.Definition{}, err
	}
	record, err := ProjectionDefinitionRecord(version, partitionKey, epoch)
	if err != nil {
		return projection.Definition{}, err
	}
	if err := w.control.PublishIndexProjectionRecord(ctx, version.SpaceID, record, ProjectionCommandID("definition", definition, targetRevision, fencingEpoch)); err != nil {
		return projection.Definition{}, err
	}
	frontier, err := ProjectionFrontierRecord(definition, targetRevision)
	if err != nil {
		return projection.Definition{}, err
	}
	if err := w.control.PublishIndexProjectionRecord(ctx, version.SpaceID, frontier, ProjectionCommandID("frontier", definition, targetRevision, fencingEpoch)); err != nil {
		return projection.Definition{}, err
	}
	return definition, nil
}

func (w *BuildWorker) usableActiveManifest(ctx context.Context, version indexmodel.Version, partitionID indexmodel.IndexPartitionID, algorithm indexmodel.Algorithm, targetRevision, fencingEpoch uint64) (indexstorage.Manifest, bool, error) {
	handle, err := w.storage.OpenActive(ctx, version.ID, partitionID)
	if err != nil {
		if errors.Is(err, indexstorage.ErrGenerationNotFound) {
			return indexstorage.Manifest{}, false, nil
		}
		if fenceErr := w.storage.FenceActive(ctx, version.ID, partitionID); fenceErr != nil {
			return indexstorage.Manifest{}, false, fenceErr
		}
		return indexstorage.Manifest{}, false, nil
	}
	defer handle.Close()
	manifest := handle.Manifest()
	header := manifest.Header
	compatible := manifest.MaterializerVersion == indexstorage.VectorMaterializerVersion && manifest.FencingEpoch == fencingEpoch && header.DurableRevision >= targetRevision && header.ConfigurationFingerprint == version.StructuralFingerprint && header.EmbeddingTypeID == version.VectorConfiguration.EmbeddingTypeID && strings.EqualFold(header.EmbeddingTypeFingerprint, version.VectorConfiguration.EmbeddingTypeFingerprint) && header.SecurityPopulation == version.SecurityPopulation && header.Algorithm == algorithm
	return manifest, compatible, nil
}

func (w *BuildWorker) publishRecoveredManifest(ctx context.Context, version indexmodel.Version, definition projection.Definition, manifest indexstorage.Manifest, targetRevision uint64) error {
	snapshot, err := w.control.IndexProjectionSnapshot(ctx, definition.Scope.SpaceID)
	if err != nil {
		return err
	}
	checkpoint, err := manifest.ArtifactManifest().Checkpoint(projection.StateReady)
	if err != nil {
		return err
	}
	expected := checkpointExpectation(snapshot, definition.ID)
	if !expected.Exists || expected.Published.Revision < checkpoint.Published.Revision {
		record := projection.Record{Version: projection.RecordVersion, Type: projection.RecordTypeCheckpointPublish, Checkpoint: &checkpoint, Expected: &expected}
		if err := w.control.PublishIndexProjectionRecord(ctx, definition.Scope.SpaceID, record, ProjectionCommandID("recover-checkpoint-"+checkpoint.ArtifactGeneration, definition, checkpoint.Published.Revision, checkpoint.FencingEpoch)); err != nil {
			return err
		}
	}
	generationState := indexmodel.GenerationStateReady
	if version.Lifecycle == indexmodel.VersionLifecycleActive {
		generationState = indexmodel.GenerationStateServing
	}
	if err := w.storage.MarkGenerationState(ctx, version.ID, manifest.Header.PartitionID, manifest.Header.GenerationID, generationState); err != nil {
		return err
	}
	generation, err := manifest.Generation(generationState)
	if err != nil {
		return err
	}
	return w.publishGenerationStatus(ctx, definition, generation, targetRevision, manifest.FencingEpoch)
}

func (w *BuildWorker) hasReplicaStatus(ctx context.Context, definition projection.Definition, nodeID uint64) (bool, error) {
	snapshot, err := w.control.IndexProjectionSnapshot(ctx, definition.Scope.SpaceID)
	if err != nil {
		return false, err
	}
	want := strconv.FormatUint(nodeID, 10)
	for _, status := range snapshot.Replicas {
		if status.ProjectionID == definition.ID && status.NodeID == want {
			return true, nil
		}
	}
	return false, nil
}

func (w *BuildWorker) publishGenerationStatus(ctx context.Context, definition projection.Definition, generation indexmodel.Generation, requiredRevision, fencingEpoch uint64) error {
	status, err := ProjectionReplicaStatus(definition, generation, strconv.FormatUint(generation.NodeID, 10), requiredRevision, fencingEpoch)
	if err != nil {
		return err
	}
	record, err := ProjectionReplicaStatusRecord(status)
	if err != nil {
		return err
	}
	operation := strings.ToLower(string(status.State)) + "-" + string(generation.ID)
	return w.control.PublishIndexProjectionRecord(ctx, definition.Scope.SpaceID, record, ProjectionCommandID(operation, definition, requiredRevision, fencingEpoch))
}

func (w *BuildWorker) deactivateEmptyPartitions(ctx context.Context, version indexmodel.Version, current map[string][]string, targetRevision, fencingEpoch uint64) error {
	active, err := w.storage.ActiveManifests(ctx)
	if err != nil {
		return err
	}
	for _, manifest := range active {
		if manifest.Header.IndexVersionID != version.ID {
			continue
		}
		if ids, ok := current[manifest.Header.PartitionKey]; ok && len(ids) > 0 {
			continue
		}
		definition, definitionErr := ProjectionDefinition(version, manifest.Header.PartitionKey, manifest.ConfigurationEpoch)
		if definitionErr != nil {
			return definitionErr
		}
		generation, generationErr := manifest.Generation(indexmodel.GenerationStateSuperseded)
		if generationErr != nil {
			return generationErr
		}
		if statusErr := w.publishGenerationStatus(ctx, definition, generation, targetRevision, fencingEpoch); statusErr != nil {
			return statusErr
		}
		generationID, err := w.storage.Deactivate(ctx, version.ID, manifest.Header.PartitionID)
		if err != nil {
			return err
		}
		if generationID != "" {
			if err := w.storage.Retire(ctx, generationID); err != nil && !errors.Is(err, indexstorage.ErrPinned) {
				return err
			}
		}
	}
	return nil
}

func (w *BuildWorker) reconcileGenerationStates(ctx context.Context, versions []indexmodel.Version) error {
	lifecycle := make(map[indexmodel.IndexVersionID]indexmodel.VersionLifecycle, len(versions))
	for _, version := range versions {
		lifecycle[version.ID] = version.Lifecycle
	}
	manifests, err := w.storage.ActiveManifests(ctx)
	if err != nil {
		return err
	}
	for _, manifest := range manifests {
		state := indexmodel.GenerationStateSuperseded
		switch lifecycle[manifest.Header.IndexVersionID] {
		case indexmodel.VersionLifecyclePreparing:
			state = indexmodel.GenerationStateReady
		case indexmodel.VersionLifecycleActive:
			state = indexmodel.GenerationStateServing
		}
		if err := w.storage.MarkGenerationState(ctx, manifest.Header.IndexVersionID, manifest.Header.PartitionID, manifest.Header.GenerationID, state); err != nil {
			return err
		}
	}
	return nil
}

func (w *BuildWorker) finishDestructiveOperation(ctx context.Context, scope Scope, operation indexmodel.OperationIntent) error {
	permit, err := w.scheduler.Acquire(ctx, maintenancescheduler.Request{Class: maintenancescheduler.WorkIndexValidation, SpaceID: scope.SpaceID, DomainID: scope.DomainID, CPUUnits: 1, MemoryBytes: 1 << 20, IOBytes: 1 << 20})
	if err != nil {
		return err
	}
	defer permit.Release()
	var versionIDs []indexmodel.IndexVersionID
	switch operation.Kind {
	case indexmodel.OperationRetireVersion:
		versionIDs = append(versionIDs, operation.TargetVersionID)
	case indexmodel.OperationDeleteIndex:
		versions, _, err := w.manager.ListVersions(ctx, scope, operation.TargetIndexID, nil, 0)
		if err != nil {
			return err
		}
		for _, version := range versions {
			versionIDs = append(versionIDs, version.ID)
		}
	default:
		return nil
	}
	for _, versionID := range versionIDs {
		manifests, err := w.storage.ManifestsForVersion(ctx, versionID)
		if err != nil {
			return err
		}
		for _, manifest := range manifests {
			_, _ = w.storage.Deactivate(ctx, versionID, manifest.Header.PartitionID)
			if err := w.storage.Retire(ctx, manifest.Header.GenerationID); err != nil {
				return err
			}
		}
	}
	_, err = w.manager.FinishOperation(ctx, FinishOperationInput{Scope: scope, OperationID: operation.ID, State: indexmodel.OperationSucceeded, IdempotencyKey: finishOperationIdentity(operation, operation.LogicalRevision, "succeeded")})
	return err
}

func selectGenerationAlgorithm(version indexmodel.Version, current indexmodel.Algorithm, entryCount uint64, policy *AdaptiveGenerationPolicy) (indexmodel.Algorithm, error) {
	permitted := version.VectorConfiguration.PermittedAlgorithms
	if policy != nil {
		return policy.Select(current, entryCount, permitted)
	}
	hasFlat := permittedAlgorithm(permitted, indexmodel.AlgorithmFlat)
	hasHNSW := permittedAlgorithm(permitted, indexmodel.AlgorithmHNSW)
	switch {
	case hasFlat && !hasHNSW:
		return indexmodel.AlgorithmFlat, nil
	case hasHNSW && !hasFlat:
		return indexmodel.AlgorithmHNSW, nil
	case hasFlat && hasHNSW:
		if current == indexmodel.AlgorithmFlat || current == indexmodel.AlgorithmHNSW {
			return current, nil
		}
		return indexmodel.AlgorithmFlat, nil
	default:
		return "", ErrUnsupportedAlgorithm
	}
}

func hnswMaximumConnections(version indexmodel.Version) uint32 {
	if version.VectorConfiguration.HNSW == nil || version.VectorConfiguration.HNSW.MaximumConnections == 0 {
		return indexmodel.HNSWDefaultMaximumConnections
	}
	return version.VectorConfiguration.HNSW.MaximumConnections
}

func estimateHNSWBuildMemory(entryCount uint64, dimensions, maximumConnections uint32) uint64 {
	if entryCount == 0 {
		return 0
	}
	perEntry := uint64(dimensions)*12 + uint64(maximumConnections)*32 + 256
	maximum := ^uint64(0)
	if perEntry == 0 || entryCount > maximum/perEntry {
		return maximum
	}
	return entryCount * perEntry
}

func exceedsHNSWBuildMemory(entryCount uint64, dimensions, maximumConnections uint32, limit uint64) bool {
	return estimateHNSWBuildMemory(entryCount, dimensions, maximumConnections) > limit
}

func hnswEntries(version indexmodel.Version, embeddingIDs []string, vectors map[string][]byte) ([]indexhnsw.Entry, error) {
	dimensions := int(version.VectorConfiguration.Dimensions)
	if dimensions == 0 || version.VectorConfiguration.HNSW == nil {
		return nil, errors.New("index build: HNSW vector configuration is incomplete")
	}
	entries := make([]indexhnsw.Entry, 0, len(embeddingIDs))
	for _, id := range embeddingIDs {
		raw, ok := vectors[id]
		if !ok {
			return nil, fmt.Errorf("index build: authoritative vector %s is unavailable", id)
		}
		if len(raw) != dimensions*4 {
			return nil, fmt.Errorf("index build: authoritative vector %s has %d bytes; expected %d", id, len(raw), dimensions*4)
		}
		vector := make([]float32, dimensions)
		for dimension := range vector {
			vector[dimension] = math.Float32frombits(binary.LittleEndian.Uint32(raw[dimension*4 : dimension*4+4]))
		}
		entries = append(entries, indexhnsw.Entry{ID: id, Vector: vector})
	}
	return entries, nil
}

func contiguousIndexChanges(changes []graphstorage.CommittedChangeBatch, baselineRevision, targetRevision uint64) bool {
	if targetRevision <= baselineRevision {
		return true
	}
	seen := make(map[uint64]struct{}, len(changes))
	for _, change := range changes {
		if change.Revision > baselineRevision && change.Revision <= targetRevision {
			seen[change.Revision] = struct{}{}
		}
	}
	for revision := baselineRevision + 1; revision <= targetRevision; revision++ {
		if _, ok := seen[revision]; !ok {
			return false
		}
	}
	return true
}

func checkpointExpectation(snapshot projection.Snapshot, id projection.ProjectionID) projection.CheckpointExpectation {
	for _, checkpoint := range snapshot.Checkpoints {
		if checkpoint.ProjectionID == id {
			return projection.CheckpointExpectation{ProjectionID: id, Exists: true, Published: checkpoint.Published, ConfigurationEpoch: checkpoint.ConfigurationEpoch, FencingEpoch: checkpoint.FencingEpoch, ArtifactGeneration: checkpoint.ArtifactGeneration}
		}
	}
	return projection.CheckpointExpectation{ProjectionID: id}
}

func finishOperationIdentity(operation indexmodel.OperationIntent, revision uint64, state string) string {
	return fmt.Sprintf("index-operation:%s:%s:%d", operation.ID, state, revision)
}
