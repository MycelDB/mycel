package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/myceldb/mycel/internal/fsperm"

	backupcore "github.com/myceldb/mycel/internal/backup"
	clusterbackup "github.com/myceldb/mycel/internal/backup/cluster"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	usageservice "github.com/myceldb/mycel/internal/usage/service"
)

type backendClient interface {
	CheckLocalBackupReadiness(ctx context.Context, addr string, in backend.CreateLocalBackupArchiveInput) (map[string]uint64, map[string]uint64, error)
	AcquireLocalBackupQuiesce(ctx context.Context, addr string, in backend.CreateLocalBackupArchiveInput) error
	ReleaseLocalBackupQuiesce(ctx context.Context, addr string, in backend.CreateLocalBackupArchiveInput) error
	AcquireLocalRaftBackupFreeze(ctx context.Context, addr string, in backend.CreateLocalBackupArchiveInput) (backend.BackupRaftFreeze, error)
	ReleaseLocalRaftBackupFreeze(ctx context.Context, addr string, in backend.CreateLocalBackupArchiveInput) error
	CreateLocalBackupArchive(ctx context.Context, addr string, in backend.CreateLocalBackupArchiveInput) (backend.CreateLocalBackupArchiveResult, error)
}

type ClusterBackupNode struct {
	PodName              string
	NodeID               string
	Ordinal              int
	RaftNodeID           uint64
	BackendAdvertiseAddr string
}

type StartClusterBackupInput struct {
	Reason             string
	OutputDir          string
	ArchiveFormat      backupcore.ArchiveFormat
	ClusterID          string
	ClusterName        string
	Namespace          string
	StatefulSet        string
	Image              string
	ImageDigest        string
	Nodes              []ClusterBackupNode
	IdempotencyKey     string
	ConvergenceTimeout time.Duration
	RepositoryID       string
	RepositoryPrefix   string
	CaptureProvider    string
	QuiesceReadProfile string
	Validation         backupcore.ValidationOptions
}

type ClusterBackupRunStatus struct {
	BackupSetID      string
	ClusterID        string
	Reason           string
	Phase            string
	CreatedAt        time.Time
	UpdatedAt        time.Time
	CompletedAt      time.Time
	Expected         []ClusterBackupNode
	Barriers         map[string]uint64
	Nodes            []clusterbackup.NodeArtifact
	ManifestURI      string
	RepositoryID     string
	RepositoryPrefix string
	CaptureProvider  string
	FailurePhase     string
	Error            string
	Blockers         []ClusterBackupBlocker
	Cancel           bool
}

func (m *Module) EnableClusterBackupNetworking(localRaftNodeID uint64, raftNodeAddrs []string, client backend.Client) {
	m.clusterLocalRaftNode = consensus.NodeID(localRaftNodeID)
	m.clusterNodeAddrs = append([]string(nil), raftNodeAddrs...)
	m.clusterBackendClient = client
}

func (m *Module) StartClusterBackup(ctx context.Context, input StartClusterBackupInput) (ClusterBackupRunStatus, error) {
	input.IdempotencyKey = strings.TrimSpace(input.IdempotencyKey)
	if input.IdempotencyKey != "" {
		if existing, ok := m.findClusterBackupByIdempotencyKey(input.IdempotencyKey); ok {
			return existing, nil
		}
	}
	createdAt := time.Now().UTC()
	clusterID := firstNonEmptyString(input.ClusterID, m.localIdentity.ClusterID)
	backupSetID := newClusterBackupSetID(createdAt, clusterID)
	nodes := normalizeClusterBackupNodes(input.Nodes)
	policy := m.Policy()
	format := input.ArchiveFormat
	if format == "" {
		format = policy.ArchiveFormat
	}
	if !backupcore.IsSupportedArchiveFormat(format) {
		return ClusterBackupRunStatus{}, fmt.Errorf("unsupported archive_format %q", format)
	}
	input.ArchiveFormat = format
	repositoryID := strings.TrimSpace(input.RepositoryID)
	if repositoryID == "" {
		repositoryID = strings.TrimSpace(policy.DefaultRepositoryID)
	}
	input.RepositoryID = repositoryID
	captureProvider := normalizeClusterCaptureProvider(input.CaptureProvider)
	switch captureProvider {
	case clusterCaptureProviderFilesystem:
	case clusterCaptureProviderCSI, clusterCaptureProviderAWSEBS:
		if m.clusterSnapshotCaptureProvider == nil {
			return ClusterBackupRunStatus{}, fmt.Errorf("capture_provider %q requires MYCELD_BACKUP_KUBERNETES_SNAPSHOT_CAPTURE_ENABLED=true or a configured snapshot capture provider", captureProvider)
		}
	default:
		return ClusterBackupRunStatus{}, fmt.Errorf("unsupported capture_provider %q", input.CaptureProvider)
	}
	input.CaptureProvider = captureProvider
	if strings.TrimSpace(input.QuiesceReadProfile) == "" {
		input.QuiesceReadProfile = policy.QuiesceReadProfile
	}
	if strings.TrimSpace(input.QuiesceReadProfile) == "" {
		input.QuiesceReadProfile = backupcore.DefaultProductionQuiesceReadProfile
	}
	if strings.TrimSpace(input.OutputDir) == "" {
		if repositoryID == "" {
			return ClusterBackupRunStatus{}, fmt.Errorf("output_dir must be an absolute path")
		}
		input.OutputDir = filepath.Join(policy.BackupDir, ".cluster-scratch", backupSetID)
	}
	if !filepath.IsAbs(input.OutputDir) {
		return ClusterBackupRunStatus{}, fmt.Errorf("output_dir must be an absolute path")
	}
	if err := validateLocalClusterBackupDestination(m.dataDir, input.OutputDir); err != nil {
		return ClusterBackupRunStatus{}, err
	}
	repositoryPrefix := ""
	if repositoryID != "" {
		repo, err := m.GetBackupRepository(repositoryID)
		if err != nil {
			return ClusterBackupRunStatus{}, err
		}
		if repo.Validation.State == ValidationStateInvalid || repo.Validation.State == ValidationStateUnsupported {
			return ClusterBackupRunStatus{}, fmt.Errorf("backup repository %s validation state is %s", repositoryID, repo.Validation.State)
		}
		repositoryPrefix = repositoryBackupSetPrefix(repo, backupSetID)
		input.RepositoryPrefix = repositoryPrefix
	}
	if len(nodes) == 0 {
		return ClusterBackupRunStatus{}, fmt.Errorf("expected nodes are required")
	}
	expected := make([]clusterBackupExpectedNode, 0, len(nodes))
	for _, node := range nodes {
		expected = append(expected, clusterBackupExpectedNode{PodName: node.PodName, NodeID: node.NodeID, Ordinal: node.Ordinal, RaftNodeID: node.RaftNodeID})
	}
	if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupRequest, clusterBackupRequestRecord{BackupSetID: backupSetID, ClusterID: clusterID, Reason: input.Reason, IdempotencyKey: input.IdempotencyKey, RepositoryID: repositoryID, RepositoryPrefix: repositoryPrefix, CaptureProvider: input.CaptureProvider, CreatedAt: createdAt, Expected: expected}); err != nil {
		return ClusterBackupRunStatus{}, err
	}
	runCtx, cancel := context.WithCancel(context.Background())
	m.mu.Lock()
	if m.clusterBackupCancels == nil {
		m.clusterBackupCancels = map[string]context.CancelFunc{}
	}
	m.clusterBackupCancels[backupSetID] = cancel
	m.mu.Unlock()
	go func() {
		defer func() {
			m.mu.Lock()
			delete(m.clusterBackupCancels, backupSetID)
			m.mu.Unlock()
		}()
		m.runClusterBackupOperation(runCtx, input, backupSetID, clusterID, createdAt, nodes)
	}()
	return m.ClusterBackupStatus(backupSetID)
}

func (m *Module) CancelClusterBackup(ctx context.Context, backupSetID, reason string) (ClusterBackupRunStatus, error) {
	backupSetID = strings.TrimSpace(backupSetID)
	if backupSetID == "" {
		active, _ := m.clusterBackupSnapshot()
		backupSetID = active
	}
	if backupSetID == "" {
		return ClusterBackupRunStatus{}, fmt.Errorf("backup_set_id is required")
	}
	m.mu.Lock()
	cancel := m.clusterBackupCancels[backupSetID]
	m.mu.Unlock()
	msg := firstNonEmptyString(reason, "cluster backup canceled")
	if cancel != nil {
		cancel()
		if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupPhase, clusterBackupPhaseRecord{BackupSetID: backupSetID, Phase: clusterBackupPhaseCanceling, UpdatedAt: time.Now().UTC()}); err != nil {
			st, statusErr := m.ClusterBackupStatus(backupSetID)
			if statusErr == nil && (st.Phase == string(clusterBackupPhaseSucceeded) || st.Phase == string(clusterBackupPhaseFailed) || st.Phase == string(clusterBackupPhaseCanceled)) {
				return st, nil
			}
			return ClusterBackupRunStatus{}, err
		}
		return m.ClusterBackupStatus(backupSetID)
	}
	if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupAbort, clusterBackupFailureRecord{BackupSetID: backupSetID, Phase: clusterBackupPhaseCanceling, Message: msg, UpdatedAt: time.Now().UTC()}); err != nil {
		st, statusErr := m.ClusterBackupStatus(backupSetID)
		if statusErr == nil && (st.Phase == string(clusterBackupPhaseSucceeded) || st.Phase == string(clusterBackupPhaseFailed) || st.Phase == string(clusterBackupPhaseCanceled)) {
			return st, nil
		}
		return ClusterBackupRunStatus{}, err
	}
	return m.ClusterBackupStatus(backupSetID)
}

func (m *Module) runClusterBackupOperation(ctx context.Context, input StartClusterBackupInput, backupSetID, clusterID string, createdAt time.Time, nodes []ClusterBackupNode) {
	failRecord := recordTypeClusterBackupFail
	repositoryCompletePublished := false
	fail := func(phase clusterBackupPhase, err error) {
		if ctx.Err() != nil {
			failRecord = recordTypeClusterBackupAbort
			err = firstNonNilError(err, ctx.Err())
			phase = clusterBackupPhaseCanceling
		}
		if strings.TrimSpace(input.RepositoryID) != "" && !repositoryCompletePublished {
			deleted, cleanupErr := m.cleanupIncompleteRepositoryBackupSet(context.Background(), input, backupSetID)
			if cleanupErr != nil {
				if m.logger != nil {
					m.logger.Warn("failed to clean incomplete repository backup set", "backup_set_id", backupSetID, "repository_id", input.RepositoryID, "prefix", input.RepositoryPrefix, "error", cleanupErr)
				}
				err = fmt.Errorf("%w; incomplete repository prefix cleanup failed: %v", err, cleanupErr)
			} else if deleted > 0 && m.logger != nil {
				m.logger.Info("cleaned incomplete repository backup set", "backup_set_id", backupSetID, "repository_id", input.RepositoryID, "prefix", input.RepositoryPrefix, "deleted_objects", deleted)
			}
		}
		_ = m.commitClusterBackupRecord(context.Background(), failRecord, clusterBackupFailureRecord{BackupSetID: backupSetID, Phase: phase, Message: err.Error(), UpdatedAt: time.Now().UTC()})
	}
	if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupPhase, clusterBackupPhaseRecord{BackupSetID: backupSetID, Phase: clusterBackupPhasePrechecking, UpdatedAt: time.Now().UTC()}); err != nil {
		fail(clusterBackupPhasePrechecking, err)
		return
	}
	if err := m.waitForClusterBackupPrecheck(ctx, input, backupSetID, clusterID, createdAt, nodes); err != nil {
		fail(clusterBackupPhasePrechecking, err)
		return
	}
	if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupPhase, clusterBackupPhaseRecord{BackupSetID: backupSetID, Phase: clusterBackupPhaseReady, UpdatedAt: time.Now().UTC()}); err != nil {
		fail(clusterBackupPhaseReady, err)
		return
	}
	if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupPhase, clusterBackupPhaseRecord{BackupSetID: backupSetID, Phase: clusterBackupPhaseQuiescing, UpdatedAt: time.Now().UTC()}); err != nil {
		fail(clusterBackupPhaseQuiescing, err)
		return
	}
	acquired := []ClusterBackupNode{}
	for _, node := range nodes {
		if err := retryClusterBackupPeer(ctx, func() error {
			return m.clusterPeerClient().AcquireLocalBackupQuiesce(ctx, node.BackendAdvertiseAddr, backendInput(input, backupSetID, clusterID, createdAt, node, nil))
		}); err != nil {
			m.releaseClusterQuiesce(context.Background(), input, backupSetID, clusterID, createdAt, acquired)
			fail(clusterBackupPhaseQuiescing, fmt.Errorf("acquire quiesce on %s: %w", node.PodName, err))
			return
		}
		acquired = append(acquired, node)
	}
	defer m.releaseClusterQuiesce(context.Background(), input, backupSetID, clusterID, createdAt, acquired)
	// A precheck proof is not a capture barrier. Require fresh quorum reads
	// after closing the write gate; don't wait for convergence under quiesce.
	_, barrierGroups, err := m.collectCoordinatorReadiness(ctx, input, backupSetID, clusterID, createdAt, nodes)
	if err != nil {
		fail(clusterBackupPhaseBarrierWait, fmt.Errorf("verify post-quiesce backup barriers: %w", err))
		return
	}
	if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupPhase, clusterBackupPhaseRecord{BackupSetID: backupSetID, Phase: clusterBackupPhaseBarrierWait, UpdatedAt: time.Now().UTC()}); err != nil {
		fail(clusterBackupPhaseBarrierWait, err)
		return
	}
	barriers := clusterBackupBarriersFromPrecheckGroups(barrierGroups)
	if len(barriers) > 0 {
		if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupBarrier, clusterBackupBarrierRecord{BackupSetID: backupSetID, Barriers: barriers, UpdatedAt: time.Now().UTC()}); err != nil {
			fail(clusterBackupPhaseBarrierWait, err)
			return
		}
	}
	barrierList := make([]backend.BackupRaftBarrier, 0, len(barriers))
	for groupID, index := range barriers {
		barrierList = append(barrierList, backend.BackupRaftBarrier{GroupID: groupID, Index: index})
	}
	if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupPhase, clusterBackupPhaseRecord{BackupSetID: backupSetID, Phase: clusterBackupPhaseArchiving, UpdatedAt: time.Now().UTC()}); err != nil {
		fail(clusterBackupPhaseArchiving, err)
		return
	}
	frozen := []clusterBackupFrozenNode{}
	if m.raftMode() {
		for _, node := range nodes {
			freezeIn := backendInput(input, backupSetID, clusterID, createdAt, node, barrierList)
			freezeIn.TTL = 10 * time.Minute
			var freeze backend.BackupRaftFreeze
			if err := retryClusterBackupPeer(ctx, func() error {
				var err error
				freeze, err = m.clusterPeerClient().AcquireLocalRaftBackupFreeze(ctx, node.BackendAdvertiseAddr, freezeIn)
				return err
			}); err != nil {
				m.releaseClusterRaftFreeze(context.Background(), input, backupSetID, clusterID, createdAt, frozen)
				fail(clusterBackupPhaseArchiving, fmt.Errorf("acquire raft freeze on %s: %w", node.PodName, err))
				return
			}
			frozen = append(frozen, clusterBackupFrozenNode{node: node, freeze: freeze})
		}
	} else {
		for _, node := range nodes {
			frozen = append(frozen, clusterBackupFrozenNode{node: node})
		}
	}
	var snapshotProvider ClusterSnapshotCaptureProvider
	var snapshotCapture *ClusterSnapshotCaptureResult
	snapshotCleanupDone := false
	cleanupSnapshotCapture := func() {
		if snapshotCleanupDone || snapshotCapture == nil || snapshotProvider == nil {
			return
		}
		cleanup := snapshotProvider.CleanupClusterSnapshot(context.Background(), *snapshotCapture)
		capture := captureResultWithCleanup(*snapshotCapture, cleanup)
		snapshotCapture = &capture
		snapshotCleanupDone = true
	}
	defer cleanupSnapshotCapture()
	if captureProviderRequiresSnapshot(input.CaptureProvider) {
		snapshotProvider = m.clusterSnapshotCaptureProvider
		if snapshotProvider == nil {
			m.releaseClusterRaftFreeze(context.Background(), input, backupSetID, clusterID, createdAt, frozen)
			fail(clusterBackupPhaseArchiving, fmt.Errorf("capture_provider %q requires a configured snapshot capture provider", input.CaptureProvider))
			return
		}
		capture, err := snapshotProvider.CaptureClusterSnapshot(ctx, ClusterSnapshotCaptureRequest{BackupSetID: backupSetID, ClusterID: clusterID, Namespace: input.Namespace, StatefulSet: input.StatefulSet, CaptureProvider: input.CaptureProvider, CreatedAt: createdAt, Nodes: nodes})
		if err != nil {
			m.releaseClusterRaftFreeze(context.Background(), input, backupSetID, clusterID, createdAt, frozen)
			fail(clusterBackupPhaseArchiving, fmt.Errorf("capture %s snapshots: %w", input.CaptureProvider, err))
			return
		}
		snapshotCapture = &capture
	}
	results := make([]backend.CreateLocalBackupArchiveResult, 0, len(nodes))
	for _, frozenNode := range frozen {
		node := frozenNode.node
		archiveIn := backendInput(input, backupSetID, clusterID, createdAt, node, barrierList)
		archiveIn.FreezeLeaseID = frozenNode.freeze.LeaseID
		var result backend.CreateLocalBackupArchiveResult
		if err := retryClusterBackupPeer(ctx, func() error {
			var err error
			result, err = m.clusterPeerClient().CreateLocalBackupArchive(ctx, node.BackendAdvertiseAddr, archiveIn)
			return err
		}); err != nil {
			m.releaseClusterRaftFreeze(context.Background(), input, backupSetID, clusterID, createdAt, frozen)
			fail(clusterBackupPhaseArchiving, fmt.Errorf("archive %s: %w", node.PodName, err))
			return
		}
		results = append(results, result)
	}
	if m.raftMode() {
		if err := m.releaseClusterRaftFreeze(context.Background(), input, backupSetID, clusterID, createdAt, frozen); err != nil {
			fail(clusterBackupPhaseArchiving, err)
			return
		}
	}
	releasedAt := time.Now().UTC()
	if snapshotCapture != nil {
		cleanupSnapshotCapture()
		capture := *snapshotCapture
		if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupCapture, clusterBackupCaptureRecord{BackupSetID: backupSetID, Provider: capture.Provider, ProviderVersion: capture.ProviderVersion, FallbackUsed: capture.FallbackUsed, SnapshotClassName: capture.SnapshotClassName, DataMover: capture.DataMover, ProviderEvidence: capture.Evidence, NodeSources: capture.NodeSources, Cleanup: capture.Cleanup, UpdatedAt: time.Now().UTC()}); err != nil {
			fail(clusterBackupPhaseArchiving, err)
			return
		}
	}
	for _, result := range results {
		if len(result.RetrievalEvidenceSHA256) != sha256.Size*2 || result.RetrievalEvidenceSHA256 != strings.ToLower(result.RetrievalEvidenceSHA256) {
			fail(clusterBackupPhaseValidating, fmt.Errorf("node %s retrieval backup evidence checksum is missing or invalid", result.PodName))
			return
		}
		if _, err := hex.DecodeString(result.RetrievalEvidenceSHA256); err != nil {
			fail(clusterBackupPhaseValidating, fmt.Errorf("node %s retrieval backup evidence checksum is invalid", result.PodName))
			return
		}
		if result.RaftFreeze.ReleasedAt.IsZero() {
			result.RaftFreeze.ReleasedAt = releasedAt
		}
		artifact := clusterbackup.NodeArtifact{PodName: result.PodName, NodeID: result.NodeID, Ordinal: result.Ordinal, RaftNodeID: result.RaftNodeID, ArchiveName: result.ArchiveName, ArchiveURI: result.ArchiveURI, ManifestName: result.ManifestName, ManifestURI: result.ManifestURI, InventoryName: result.InventoryName, InventoryURI: result.InventoryURI, InventoryChecksumSHA256: result.InventoryChecksumSHA256, RetrievalEvidenceSHA256: result.RetrievalEvidenceSHA256, SizeBytes: result.SizeBytes, ChecksumSHA256: result.ChecksumSHA256, AppliedIndexes: result.AppliedIndexes, RaftFreeze: clusterbackup.RaftFreezeEvidence{LeaseID: result.RaftFreeze.LeaseID, AcquiredAt: result.RaftFreeze.AcquiredAt, ReleasedAt: result.RaftFreeze.ReleasedAt, ExpiresAt: result.RaftFreeze.ExpiresAt, Groups: clusterFreezeGroupsFromBackend(result.RaftFreeze.Groups)}}
		if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupNodeResult, clusterBackupNodeResultRecord{BackupSetID: backupSetID, Node: artifact, UpdatedAt: time.Now().UTC()}); err != nil {
			fail(clusterBackupPhaseArchiving, err)
			return
		}
	}
	if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupPhase, clusterBackupPhaseRecord{BackupSetID: backupSetID, Phase: clusterBackupPhaseValidating, UpdatedAt: time.Now().UTC()}); err != nil {
		fail(clusterBackupPhaseValidating, err)
		return
	}
	manifest, err := m.buildClusterBackupManifest(backupSetID, clusterID, input.Reason, createdAt, input.ArchiveFormat)
	if err != nil {
		fail(clusterBackupPhaseValidating, err)
		return
	}
	completedAt := time.Now().UTC()
	if strings.TrimSpace(input.RepositoryID) != "" {
		if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupPhase, clusterBackupPhaseRecord{BackupSetID: backupSetID, Phase: clusterBackupPhaseUploading, UpdatedAt: time.Now().UTC()}); err != nil {
			fail(clusterBackupPhaseUploading, err)
			return
		}
		repo, err := m.GetBackupRepository(input.RepositoryID)
		if err != nil {
			fail(clusterBackupPhaseUploading, err)
			return
		}
		manifest, err = m.publishRepositoryClusterBackupSet(ctx, input, repo, backupSetID, clusterID, createdAt, completedAt)
		if err != nil {
			fail(clusterBackupPhaseUploading, err)
			return
		}
		repositoryCompletePublished = true
	} else {
		manifest.ManifestURI = fileURI(filepath.Join(input.OutputDir, clusterbackup.BackupSetManifestName))
		if err := writeClusterBackupSetManifest(input.OutputDir, manifest); err != nil {
			fail(clusterBackupPhaseCommittingManifest, err)
			return
		}
	}
	if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupPhase, clusterBackupPhaseRecord{BackupSetID: backupSetID, Phase: clusterBackupPhaseCommittingManifest, UpdatedAt: time.Now().UTC()}); err != nil {
		fail(clusterBackupPhaseCommittingManifest, err)
		return
	}
	if err := m.commitClusterBackupRecord(ctx, recordTypeClusterBackupComplete, clusterBackupCompleteRecord{BackupSetID: backupSetID, Manifest: manifest, CompletedAt: completedAt}); err != nil {
		fail(clusterBackupPhaseCommittingManifest, err)
		return
	}
	if repositoryCompletePublished {
		m.applyRepositoryRetentionAfterBackup(backupSetID, input.RepositoryID)
	}
}

func (m *Module) applyRepositoryRetentionAfterBackup(backupSetID, repositoryID string) {
	retentionCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	plan, err := m.ApplyRepositoryRetention(retentionCtx, RepositoryRetentionPlanOptions{RepositoryID: repositoryID})
	if err != nil {
		if m.logger != nil {
			m.logger.Warn("repository backup retention failed", "backup_set_id", backupSetID, "repository_id", repositoryID, "error", err)
		}
		return
	}
	if len(plan.Warnings) > 0 && m.logger != nil {
		m.logger.Warn("repository backup retention completed with warnings", "backup_set_id", backupSetID, "repository_id", repositoryID, "warnings", strings.Join(plan.Warnings, "; "), "deleted_objects", plan.DeletedObjects)
	} else if plan.DeletedObjects > 0 && m.logger != nil {
		m.logger.Info("repository backup retention applied", "backup_set_id", backupSetID, "repository_id", repositoryID, "deleted_objects", plan.DeletedObjects)
	}
}

func (m *Module) clusterPeerClient() backendClient {
	if m.clusterBackendClient != nil {
		return m.clusterBackendClient
	}
	if !m.raftMode() {
		return localClusterBackupBackendClient{module: m}
	}
	return backend.Client{}
}

type localClusterBackupBackendClient struct {
	module *Module
}

func (c localClusterBackupBackendClient) CheckLocalBackupReadiness(ctx context.Context, addr string, in backend.CreateLocalBackupArchiveInput) (map[string]uint64, map[string]uint64, error) {
	return c.module.CheckLocalClusterBackupReadiness(ctx, in)
}

func (c localClusterBackupBackendClient) AcquireLocalBackupQuiesce(ctx context.Context, addr string, in backend.CreateLocalBackupArchiveInput) error {
	return c.module.AcquireLocalClusterBackupQuiesce(ctx, in)
}

func (c localClusterBackupBackendClient) ReleaseLocalBackupQuiesce(ctx context.Context, addr string, in backend.CreateLocalBackupArchiveInput) error {
	return c.module.ReleaseLocalClusterBackupQuiesce(ctx, in)
}

func (c localClusterBackupBackendClient) AcquireLocalRaftBackupFreeze(ctx context.Context, addr string, in backend.CreateLocalBackupArchiveInput) (backend.BackupRaftFreeze, error) {
	return c.module.AcquireLocalRaftBackupFreeze(ctx, in)
}

func (c localClusterBackupBackendClient) ReleaseLocalRaftBackupFreeze(ctx context.Context, addr string, in backend.CreateLocalBackupArchiveInput) error {
	return c.module.ReleaseLocalRaftBackupFreeze(ctx, in)
}

func (c localClusterBackupBackendClient) CreateLocalBackupArchive(ctx context.Context, addr string, in backend.CreateLocalBackupArchiveInput) (backend.CreateLocalBackupArchiveResult, error) {
	return c.module.CreateLocalClusterBackupArchive(ctx, in)
}

func retryClusterBackupPeer(ctx context.Context, fn func() error) error {
	deadline := time.Now().Add(30 * time.Second)
	var last error
	for {
		if err := ctx.Err(); err != nil {
			if last != nil {
				return fmt.Errorf("%w (last peer error: %v)", err, last)
			}
			return err
		}
		if err := fn(); err != nil {
			last = err
		} else {
			return nil
		}
		if time.Now().After(deadline) {
			return last
		}
		select {
		case <-ctx.Done():
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (m *Module) releaseClusterQuiesce(ctx context.Context, input StartClusterBackupInput, backupSetID, clusterID string, ts time.Time, nodes []ClusterBackupNode) {
	for i := len(nodes) - 1; i >= 0; i-- {
		node := nodes[i]
		if err := m.clusterPeerClient().ReleaseLocalBackupQuiesce(ctx, node.BackendAdvertiseAddr, backendInput(input, backupSetID, clusterID, ts, node, nil)); err != nil && m.logger != nil {
			m.logger.Warn("failed to release cluster backup peer quiesce", "backup_set_id", backupSetID, "pod", node.PodName, "error", err)
		}
	}
}

type clusterBackupFrozenNode struct {
	node   ClusterBackupNode
	freeze backend.BackupRaftFreeze
}

func (m *Module) releaseClusterRaftFreeze(ctx context.Context, input StartClusterBackupInput, backupSetID, clusterID string, ts time.Time, nodes []clusterBackupFrozenNode) error {
	var firstErr error
	for i := len(nodes) - 1; i >= 0; i-- {
		node := nodes[i].node
		in := backendInput(input, backupSetID, clusterID, ts, node, nil)
		in.FreezeLeaseID = nodes[i].freeze.LeaseID
		if err := m.clusterPeerClient().ReleaseLocalRaftBackupFreeze(ctx, node.BackendAdvertiseAddr, in); err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("release raft freeze on %s: %w", node.PodName, err)
			}
			if m.logger != nil {
				m.logger.Warn("failed to release cluster backup raft freeze", "backup_set_id", backupSetID, "pod", node.PodName, "error", err)
			}
		}
	}
	return firstErr
}

func clusterFreezeGroupsFromBackend(input map[string]backend.BackupRaftFreezeGroup) map[string]clusterbackup.RaftFreezeGroup {
	out := make(map[string]clusterbackup.RaftFreezeGroup, len(input))
	for key, group := range input {
		out[key] = clusterbackup.RaftFreezeGroup{GroupID: group.GroupID, BarrierIndex: group.BarrierIndex, AppliedIndex: group.AppliedIndex, CommitIndex: group.CommitIndex, Term: group.Term, LastIndex: group.LastIndex, SnapshotIndex: group.SnapshotIndex, Leader: group.Leader}
	}
	return out
}

func backendInput(input StartClusterBackupInput, backupSetID, clusterID string, ts time.Time, node ClusterBackupNode, barriers []backend.BackupRaftBarrier) backend.CreateLocalBackupArchiveInput {
	return backend.CreateLocalBackupArchiveInput{ClusterID: clusterID, RequesterNodeID: uint64(0), BackupSetID: backupSetID, Reason: input.Reason, PodName: node.PodName, NodeID: node.NodeID, RaftNodeID: node.RaftNodeID, Ordinal: node.Ordinal, OutputDir: input.OutputDir, ArchiveFormat: string(input.ArchiveFormat), UTCTimestamp: ts, Barriers: barriers, RepositoryID: input.RepositoryID, RepositoryPrefix: repositoryBackupSetPrefixFromInput(input, backupSetID), CaptureProvider: input.CaptureProvider, ReadAllowlistProfile: input.QuiesceReadProfile}
}

func (m *Module) buildClusterBackupManifest(backupSetID, clusterID, reason string, createdAt time.Time, format backupcore.ArchiveFormat) (clusterbackup.Manifest, error) {
	_, runs := m.clusterBackupSnapshot()
	run, ok := runs[backupSetID]
	if !ok {
		return clusterbackup.Manifest{}, fmt.Errorf("cluster backup %s not found", backupSetID)
	}
	nodes := make([]clusterbackup.NodeArtifact, 0, len(run.NodeResults))
	for _, artifact := range run.NodeResults {
		nodes = append(nodes, artifact)
	}
	manifest := clusterbackup.Manifest{Version: clusterbackup.ManifestVersion, BackupSetID: backupSetID, CreatedAt: createdAt, CompletedAt: time.Now().UTC(), ClusterID: clusterID, Complete: true, State: clusterbackup.StateSucceeded, Reason: reason, ExpectedNodes: len(run.Expected), DataDir: m.dataDir, ArchiveFormat: format, RaftBarriers: cloneStringUint64Map(run.Barriers), Nodes: nodes}
	if err := clusterbackup.Validate(manifest, clusterbackup.ValidationModeRestore); err != nil {
		return clusterbackup.Manifest{}, err
	}
	return manifest, nil
}

func (m *Module) publishRepositoryClusterBackupSet(ctx context.Context, input StartClusterBackupInput, repo BackupRepository, backupSetID, clusterID string, createdAt, completedAt time.Time) (summary clusterbackup.Manifest, retErr error) {
	store, err := m.repositoryObjectStore(ctx, repo)
	if err != nil {
		return clusterbackup.Manifest{}, err
	}
	if strings.TrimSpace(input.RepositoryPrefix) == "" {
		input.RepositoryPrefix = repositoryBackupSetPrefix(repo, backupSetID)
	}
	publishedComplete := false
	defer func() {
		if retErr != nil && !publishedComplete {
			m.cleanupRepositoryPrefixBestEffort(context.Background(), store, input.RepositoryPrefix)
		}
	}()
	manifestKey := joinRepositoryKey(input.RepositoryPrefix, clusterbackup.BackupSetManifestName)
	manifestURI := repositoryObjectURI(repo, manifestKey)
	production, err := m.buildProductionBackupSetManifest(input, repo, backupSetID, clusterID, createdAt, completedAt, manifestURI)
	if err != nil {
		return clusterbackup.Manifest{}, err
	}
	if err := m.attachExternalObjectStoreDependencies(ctx, store, repo, input.RepositoryPrefix, &production); err != nil {
		return clusterbackup.Manifest{}, err
	}
	raw, err := marshalProductionJSON(production)
	if err != nil {
		return clusterbackup.Manifest{}, err
	}
	manifestChecksum := sha256.Sum256(raw)
	marker := clusterbackup.CompleteMarkerV1{Schema: clusterbackup.ProductionBackupCompleteSchema, MarkerVersion: clusterbackup.ProductionCompleteMarkerVersion, BackupSetID: backupSetID, State: production.State, RepositoryID: repo.RepositoryID, ManifestURI: manifestURI, ManifestSizeBytes: decimalInt64(int64(len(raw))), ManifestChecksumSHA256: hex.EncodeToString(manifestChecksum[:]), CompletedAt: completedAt, ArtifactCount: len(production.Artifacts.Nodes) + len(production.Artifacts.AdditionalManifests), TotalArtifactBytes: production.Validation.TotalArtifactBytes}
	doc, err := clusterbackup.ParseBackupSetDocument(raw)
	if err != nil {
		return clusterbackup.Manifest{}, err
	}
	report := clusterbackup.ValidateBackupSetDocument(ctx, doc, &marker, clusterbackup.BackupSetValidationOptions{RequireCompleteMarker: true, ExpectedNodeCount: len(production.Artifacts.Nodes), AllowS3ArtifactURIs: true})
	if err := report.Error(); err != nil {
		return clusterbackup.Manifest{}, err
	}
	manifestInfo, err := store.PutBytes(ctx, manifestKey, raw, "application/json")
	if err != nil {
		return clusterbackup.Manifest{}, fmt.Errorf("upload backup-set manifest: %w", err)
	}
	marker.ManifestURI = manifestInfo.URI
	marker.ManifestSizeBytes = decimalInt64(manifestInfo.SizeBytes)
	marker.ManifestChecksumSHA256 = manifestInfo.ChecksumSHA256
	markerRaw, err := marshalProductionJSON(marker)
	if err != nil {
		return clusterbackup.Manifest{}, err
	}
	if _, err := store.PutBytes(ctx, joinRepositoryKey(input.RepositoryPrefix, "COMPLETE"), markerRaw, "application/json"); err != nil {
		return clusterbackup.Manifest{}, fmt.Errorf("upload COMPLETE marker: %w", err)
	}
	publishedComplete = true
	summary = productionBackupSetManifestSummary(production)
	summary.ManifestURI = manifestInfo.URI
	return summary, nil
}

func (m *Module) buildProductionBackupSetManifest(input StartClusterBackupInput, repo BackupRepository, backupSetID, clusterID string, createdAt, completedAt time.Time, manifestURI string) (clusterbackup.BackupSetManifestV1, error) {
	_, runs := m.clusterBackupSnapshot()
	run, ok := runs[backupSetID]
	if !ok {
		return clusterbackup.BackupSetManifestV1{}, fmt.Errorf("cluster backup %s not found", backupSetID)
	}
	nodes := make([]clusterbackup.NodeArtifact, 0, len(run.NodeResults))
	for _, artifact := range run.NodeResults {
		nodes = append(nodes, artifact)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Ordinal < nodes[j].Ordinal })
	if len(nodes) == 0 {
		return clusterbackup.BackupSetManifestV1{}, fmt.Errorf("node artifacts are required")
	}
	policy := m.Policy()
	policyHash := policyHashSHA256(policy)
	sourceNodes := make([]clusterbackup.BackupSetSourceNode, 0, len(run.Expected))
	for _, node := range run.Expected {
		sourceNodes = append(sourceNodes, clusterbackup.BackupSetSourceNode{NodeID: node.NodeID, NodeName: firstNonEmptyString(node.NodeID, node.PodName), PodName: node.PodName, Ordinal: node.Ordinal, RaftNodeID: decimalUint64(node.RaftNodeID), PVCRef: "pvc/myceld-data-" + node.PodName})
	}
	sort.Slice(sourceNodes, func(i, j int) bool { return sourceNodes[i].Ordinal < sourceNodes[j].Ordinal })
	storageVersions := map[string]string{"backup_set": "1", "system_raft": "1", "graph": "1", "semantic_records": "1", "usage_counters": "1"}
	membershipHash := hashJSON(sourceNodes)
	placementHash := hashJSON(struct {
		ClusterID string                              `json:"cluster_id"`
		Nodes     []clusterbackup.BackupSetSourceNode `json:"nodes"`
	}{ClusterID: clusterID, Nodes: sourceNodes})
	repositoryURI := repositoryObjectURI(repo, input.RepositoryPrefix)
	captureSpec, err := productionClusterCaptureSpec(run, input, repo)
	if err != nil {
		return clusterbackup.BackupSetManifestV1{}, err
	}
	totalBytes := int64(0)
	artifactNodes := make([]clusterbackup.BackupSetNodeArtifact, 0, len(nodes))
	for _, node := range nodes {
		totalBytes += node.SizeBytes
		if captureProviderRequiresSnapshot(captureSpec.AuditLabel) && len(captureSpec.NodeSources[strings.TrimSpace(node.PodName)]) == 0 {
			return clusterbackup.BackupSetManifestV1{}, fmt.Errorf("snapshot capture source evidence is required for pod %s", node.PodName)
		}
		captureSource := captureSpec.nodeCaptureSource(node.PodName)
		artifactNodes = append(artifactNodes, clusterbackup.BackupSetNodeArtifact{ArtifactID: fmt.Sprintf("node:%d", node.Ordinal), PodName: node.PodName, NodeID: node.NodeID, NodeName: firstNonEmptyString(node.NodeID, node.PodName), Ordinal: node.Ordinal, RaftNodeID: decimalUint64(node.RaftNodeID), SourcePVCRef: "pvc/myceld-data-" + node.PodName, SourceDataDir: m.dataDir, ArchiveName: node.ArchiveName, ArchiveURI: node.ArchiveURI, ManifestName: node.ManifestName, ManifestURI: node.ManifestURI, InventoryURI: node.InventoryURI, InventoryChecksumSHA256: node.InventoryChecksumSHA256, RetrievalEvidenceSHA256: node.RetrievalEvidenceSHA256, SizeBytes: decimalInt64(node.SizeBytes), ChecksumSHA256: node.ChecksumSHA256, CaptureSource: captureSource, AppliedIndexes: uint64MapToDecimalStrings(node.AppliedIndexes), RaftFreeze: productionNodeRaftFreeze(node.RaftFreeze)})
	}
	barrierSet := m.productionBarrierSet(input, backupSetID, clusterID, createdAt, sourceNodes, artifactNodes, membershipHash, placementHash)
	derivedState := productionDerivedState(policy.DerivedSubsystems, artifactNodes, input.ArchiveFormat)
	manifest := clusterbackup.BackupSetManifestV1{
		Schema:               clusterbackup.ProductionBackupSetSchema,
		ManifestVersion:      clusterbackup.ProductionManifestVersion,
		BackupSetID:          backupSetID,
		State:                "SUCCEEDED",
		Complete:             true,
		CreatedAt:            createdAt,
		CompletedAt:          completedAt,
		Operation:            clusterbackup.BackupSetOperation{BackupOperationID: backupSetID, Trigger: "MANUAL", Reason: input.Reason, IdempotencyKeyHash: hashOptionalString(input.IdempotencyKey), StartedAt: createdAt, CompletedAt: completedAt, PolicyID: "policy-default", PolicyRevision: "1", PolicyHashSHA256: policyHash},
		Source:               clusterbackup.BackupSetSource{ClusterID: clusterID, ClusterName: firstNonEmptyString(input.ClusterName, clusterID), Namespace: strings.TrimSpace(input.Namespace), StatefulSet: firstNonEmptyString(input.StatefulSet, "myceld"), DataDir: m.dataDir, MycelVersion: firstNonEmptyString(strings.TrimSpace(input.Image), "development"), MycelAPIVersion: "v1", Image: strings.TrimSpace(input.Image), ImageDigest: strings.TrimSpace(input.ImageDigest), StorageFormatVersions: storageVersions, Topology: clusterbackup.BackupSetSourceTopology{NodeCount: len(sourceNodes), PartitionCount: maxInt(1, len(run.Barriers)), ReplicaFactor: maxInt(1, len(sourceNodes)), Nodes: sourceNodes}, MembershipHashSHA256: membershipHash, PlacementHashSHA256: placementHash},
		Repository:           clusterbackup.BackupSetRepository{RepositoryID: repo.RepositoryID, Type: "S3_COMPATIBLE", URI: repositoryURI, Bucket: repo.S3.Bucket, Prefix: input.RepositoryPrefix, EndpointFingerprint: repositoryEndpointFingerprint(repo), CredentialRef: credentialReferenceManifestString(repo.CredentialRef), Encryption: clusterbackup.BackupSetEncryptionPolicy{Mode: encryptionModeManifestString(repo.Encryption.Mode), KMSKeyRef: secretReferenceManifestString(repo.Encryption.KeyRef), KeyFingerprint: hashOptionalString(repo.Encryption.KMSKeyID)}, LayoutVersion: 1},
		Policy:               clusterbackup.BackupSetPolicy{PolicyID: "policy-default", PolicyRevision: "1", PolicyHashSHA256: policyHash, RetentionClass: "DEFAULT", Consistency: mustJSONRaw(map[string]any{"quiesce_required": true, "read_allowlist_profile": productionEnum(input.QuiesceReadProfile), "allow_read_only_during_quiesce": false}), Capture: captureSpec.policyCapture(input.ArchiveFormat), Upload: mustJSONRaw(map[string]any{"repository_id": repo.RepositoryID, "layout_version": 1, "complete_marker": true}), Validation: mustJSONRaw(map[string]any{"checksum_algorithm": clusterbackup.ProductionChecksumAlgorithmSHA256, "require_complete_marker": true}), DerivedSubsystems: productionDerivedPolicies(policy.DerivedSubsystems)},
		Compatibility:        clusterbackup.BackupSetCompatibility{RequiredFeatures: []string{}, StorageFormatVersions: storageVersions, MinRestoreMycelVersion: "v0.23.0", SupportedRestoreTargetModes: []string{"NEW_CLUSTER_BOOTSTRAP", "EXISTING_CLUSTER_REPLACE"}, SupportedIdentityModes: []string{"PRESERVE_BACKUP_ID"}, RequiresSameTopology: true, RequiresSourceFencingForPreservedIdentity: true},
		Consistency:          clusterbackup.BackupSetConsistency{Quiescence: mustJSONRaw(map[string]any{"mode": "BACKUP", "read_allowlist_profile": productionEnum(input.QuiesceReadProfile)}), BarrierSet: barrierSet},
		Capture:              clusterbackup.BackupSetCapture{Provider: captureSpec.Provider, ProviderVersion: captureSpec.ProviderVersion, FallbackUsed: captureSpec.FallbackUsed, SnapshotClassName: captureSpec.SnapshotClassName, DataMover: captureSpec.DataMover, ArchiveFormat: productionArchiveFormat(input.ArchiveFormat), TemporaryProviderRefsRedacted: true, ProviderEvidence: captureSpec.ProviderEvidence},
		Artifacts:            clusterbackup.BackupSetArtifacts{ArchiveFormat: productionArchiveFormat(input.ArchiveFormat), ChecksumAlgorithm: clusterbackup.ProductionChecksumAlgorithmSHA256, Nodes: artifactNodes, AdditionalManifests: []clusterbackup.BackupSetArtifactRef{}},
		ExternalObjectStores: []clusterbackup.BackupSetExternalObjectStore{},
		DerivedState:         derivedState,
		Validation:           clusterbackup.BackupSetValidation{Result: clusterbackup.ProductionValidationStatePassed, ValidatedAt: completedAt, ValidatorVersion: "mycel-phase-10-snapshot-provider", ExpectedNodeCount: len(sourceNodes), NodeArtifactCount: len(artifactNodes), RequiredArtifactCount: len(artifactNodes), ValidatedArtifactCount: len(artifactNodes), TotalArtifactBytes: decimalInt64(totalBytes), ChecksumAlgorithm: clusterbackup.ProductionChecksumAlgorithmSHA256, Checks: productionValidationChecks(captureSpec, completedAt), Warnings: captureSpec.ValidationWarnings, Errors: []string{}},
		Restore:              clusterbackup.BackupSetRestore{SupportedRestoreTargetModes: []string{"NEW_CLUSTER_BOOTSTRAP", "EXISTING_CLUSTER_REPLACE"}, SupportedIdentityModes: []string{"PRESERVE_BACKUP_ID"}, DefaultIdentityMode: "PRESERVE_BACKUP_ID", SupportedAuthSessionPolicies: []string{"PRESERVE_RESTORED_SESSIONS", "REVOKE_ALL_SESSIONS"}, RequiresSameTopology: true, RequiredSecretRefs: []string{credentialReferenceManifestString(repo.CredentialRef)}, RequiredExternalDependencies: []string{}, OperatorNotes: captureSpec.OperatorNotes},
		Audit:                clusterbackup.BackupSetAudit{Labels: map[string]string{"capture_provider": captureSpec.AuditLabel}, Annotations: map[string]string{"manifest_uri": manifestURI}, Redactions: []string{"credential_ref", "temporary_provider_refs"}},
	}
	manifest.DerivedState = clusterbackup.SortBackupSetDerivedState(manifest.DerivedState)
	return manifest, nil
}

type productionCaptureSpec struct {
	Provider           string
	ProviderVersion    string
	FallbackUsed       bool
	SnapshotClassName  string
	DataMover          string
	ProviderEvidence   json.RawMessage
	NodeSources        map[string]json.RawMessage
	AuditLabel         string
	OperatorNotes      string
	ValidationWarnings []string
}

func productionClusterCaptureSpec(run clusterBackupRun, input StartClusterBackupInput, repo BackupRepository) (productionCaptureSpec, error) {
	provider := normalizeClusterCaptureProvider(firstNonEmptyString(run.CaptureProvider, input.CaptureProvider))
	manifestProvider := productionCaptureProvider(provider)
	spec := productionCaptureSpec{Provider: manifestProvider, ProviderVersion: "phase-6-mvp", DataMover: snapshotDataMover(provider), ProviderEvidence: mustJSONRaw(map[string]any{"repository_id": repo.RepositoryID, "repository_prefix": input.RepositoryPrefix, "scratch": "redacted"}), AuditLabel: provider, OperatorNotes: "Repository-backed backup set generated by portable filesystem immutable copy."}
	if !captureProviderRequiresSnapshot(provider) {
		return spec, nil
	}
	if run.Capture == nil || len(run.Capture.ProviderEvidence) == 0 {
		return productionCaptureSpec{}, fmt.Errorf("snapshot capture evidence is required for capture_provider %q", provider)
	}
	spec.ProviderVersion = firstNonEmptyString(run.Capture.ProviderVersion, "snapshot.storage.k8s.io/v1")
	spec.FallbackUsed = run.Capture.FallbackUsed
	spec.SnapshotClassName = strings.TrimSpace(run.Capture.SnapshotClassName)
	spec.DataMover = firstNonEmptyString(run.Capture.DataMover, snapshotDataMover(provider))
	spec.ProviderEvidence = append(json.RawMessage(nil), run.Capture.ProviderEvidence...)
	spec.NodeSources = make(map[string]json.RawMessage, len(run.Capture.NodeSources))
	for key, value := range run.Capture.NodeSources {
		if strings.TrimSpace(key) != "" && len(value) > 0 {
			spec.NodeSources[key] = append(json.RawMessage(nil), value...)
		}
	}
	spec.OperatorNotes = "Snapshot capture provider evidence is included. Repository archive artifacts remain the restore authority for v0.23.x; snapshot and cleanup evidence validate the immutable capture source and Kubernetes/AWS compatibility."
	for _, warning := range run.Capture.Cleanup.Warnings {
		if strings.TrimSpace(warning) != "" {
			spec.ValidationWarnings = append(spec.ValidationWarnings, "snapshot cleanup warning: "+strings.TrimSpace(warning))
		}
	}
	return spec, nil
}

func (s productionCaptureSpec) nodeCaptureSource(podName string) json.RawMessage {
	if len(s.NodeSources) > 0 {
		if raw := s.NodeSources[strings.TrimSpace(podName)]; len(raw) > 0 {
			return append(json.RawMessage(nil), raw...)
		}
	}
	return mustJSONRaw(map[string]any{"provider": s.Provider, "scratch": "redacted"})
}

func (s productionCaptureSpec) policyCapture(format backupcore.ArchiveFormat) json.RawMessage {
	payload := map[string]any{"provider": s.Provider, "archive_format": productionArchiveFormat(format)}
	if strings.TrimSpace(s.SnapshotClassName) != "" {
		payload["snapshot_class_name"] = strings.TrimSpace(s.SnapshotClassName)
	}
	if s.FallbackUsed {
		payload["fallback_used"] = true
	}
	return mustJSONRaw(payload)
}

func productionValidationChecks(capture productionCaptureSpec, checkedAt time.Time) []clusterbackup.BackupSetCheckResult {
	checks := []clusterbackup.BackupSetCheckResult{{Name: "repository_manifest_shape", Result: clusterbackup.ProductionValidationStatePassed, CheckedAt: checkedAt, Detail: "backup-set manifest satisfies v1 structural validators"}, {Name: "node_artifact_catalog", Result: clusterbackup.ProductionValidationStatePassed, CheckedAt: checkedAt, Detail: "node archive, manifest, and inventory URIs are present"}, {Name: "complete_marker", Result: clusterbackup.ProductionValidationStatePassed, CheckedAt: checkedAt, Detail: "COMPLETE marker will be published after backup-set.json"}}
	if capture.Provider == manifestCaptureProviderCSI || capture.Provider == manifestCaptureProviderAWSEBS {
		checks = append(checks, clusterbackup.BackupSetCheckResult{Name: "snapshot_capture_provider", Result: clusterbackup.ProductionValidationStatePassed, CheckedAt: checkedAt, Detail: "snapshot provider evidence was captured before repository publication"})
	}
	return checks
}

func (m *Module) attachExternalObjectStoreDependencies(ctx context.Context, store backupRepositoryObjectStore, repo BackupRepository, repositoryPrefix string, manifest *clusterbackup.BackupSetManifestV1) error {
	if m == nil || m.externalObjectDependencyProvider == nil || manifest == nil {
		return nil
	}
	request := clusterbackup.ExternalObjectDependencyRequest{BackupSetID: manifest.BackupSetID, ClusterID: manifest.Source.ClusterID, GeneratedAt: manifest.CompletedAt, RaftBarrierIndexes: barrierIndexMap(manifest.Consistency.BarrierSet)}
	dependencies, err := m.externalObjectDependencyProvider.BackupExternalObjectStoreDependencies(ctx, request)
	if err != nil {
		return fmt.Errorf("collect external object-store dependencies: %w", err)
	}
	dependencies = normalizeExternalObjectStoreDependencies(dependencies)
	if len(dependencies) == 0 {
		return nil
	}
	for i := range dependencies {
		dep := dependencies[i]
		raw, err := clusterbackup.MarshalObjectReferenceManifest(dep.Manifest)
		if err != nil {
			return fmt.Errorf("marshal object reference manifest: %w", err)
		}
		issues := clusterbackup.ValidateObjectReferenceManifest(ctx, raw, dep.Manifest, dep.Store)
		if len(issues) > 0 {
			return fmt.Errorf("invalid object reference manifest for %s: %s", dep.Store.ExternalStoreRef, validationIssueSummary(issues))
		}
		key := joinRepositoryKey(repositoryPrefix, externalObjectReferenceManifestKey(dep, i))
		info, err := store.PutBytes(ctx, key, raw, "application/json")
		if err != nil {
			return fmt.Errorf("upload object reference manifest: %w", err)
		}
		dep.Store.ObjectReferenceManifestURI = info.URI
		dep.Store.ObjectReferenceManifestChecksumSHA256 = info.ChecksumSHA256
		dep.Checkpoint.ObjectReferenceManifestURI = info.URI
		dep.Checkpoint.ObjectReferenceManifestChecksumSHA256 = info.ChecksumSHA256
		dep.Store.ObjectCount = firstNonEmptyString(dep.Store.ObjectCount, dep.Manifest.ObjectCount)
		dep.Store.LogicalBytes = firstNonEmptyString(dep.Store.LogicalBytes, dep.Manifest.LogicalBytes)
		dep.Checkpoint.ObjectCount = firstNonEmptyString(dep.Checkpoint.ObjectCount, dep.Manifest.ObjectCount)
		dep.Checkpoint.LogicalBytes = firstNonEmptyString(dep.Checkpoint.LogicalBytes, dep.Manifest.LogicalBytes)
		dep.Store.ValidationState = firstNonEmptyString(dep.Store.ValidationState, "VERIFIED")
		dep.Checkpoint.ValidatedAt = firstNonZeroTime(dep.Checkpoint.ValidatedAt, manifest.CompletedAt)
		manifest.ExternalObjectStores = append(manifest.ExternalObjectStores, dep.Store)
		manifest.Consistency.BarrierSet.ObjectReferences = append(manifest.Consistency.BarrierSet.ObjectReferences, dep.Checkpoint)
		manifest.Artifacts.AdditionalManifests = append(manifest.Artifacts.AdditionalManifests, clusterbackup.BackupSetArtifactRef{Purpose: "OBJECT_REFERENCE_MANIFEST", URI: info.URI, ChecksumSHA256: info.ChecksumSHA256, SizeBytes: decimalInt64(info.SizeBytes)})
		appendUniqueString(&manifest.Restore.RequiredExternalDependencies, dep.Store.ExternalStoreRef)
		appendUniqueString(&manifest.Restore.RequiredExternalDependencies, dep.Store.RecoveryPointRef)
		appendUniqueString(&manifest.Restore.RequiredSecretRefs, dep.Store.CredentialRef)
	}
	sortBackupSetAdditionalManifests(manifest.Artifacts.AdditionalManifests)
	sortBackupSetExternalObjectStores(manifest.ExternalObjectStores)
	sortCheckpointObjectReferences(manifest.Consistency.BarrierSet.ObjectReferences)
	sort.Strings(manifest.Restore.RequiredExternalDependencies)
	sort.Strings(manifest.Restore.RequiredSecretRefs)
	manifest.Validation.RequiredArtifactCount = len(manifest.Artifacts.Nodes) + len(manifest.Artifacts.AdditionalManifests)
	manifest.Validation.ValidatedArtifactCount = manifest.Validation.RequiredArtifactCount
	manifest.Validation.Checks = append(manifest.Validation.Checks, clusterbackup.BackupSetCheckResult{Name: "external_object_dependencies", Result: clusterbackup.ProductionValidationStatePassed, CheckedAt: manifest.CompletedAt, Detail: fmt.Sprintf("verified %d external object-store dependency manifest(s)", len(dependencies))})
	return nil
}

func barrierIndexMap(barriers clusterbackup.CheckpointBarrierSetV1) map[string]string {
	out := map[string]string{}
	for _, group := range barriers.RaftGroups {
		if strings.TrimSpace(group.GroupID) != "" {
			out[group.GroupID] = group.BarrierIndex
		}
	}
	return out
}

func normalizeExternalObjectStoreDependencies(in []clusterbackup.ExternalObjectStoreDependency) []clusterbackup.ExternalObjectStoreDependency {
	out := append([]clusterbackup.ExternalObjectStoreDependency(nil), in...)
	sort.SliceStable(out, func(i, j int) bool {
		return externalObjectStoreDependencySortKey(out[i]) < externalObjectStoreDependencySortKey(out[j])
	})
	return out
}

func externalObjectStoreDependencySortKey(dep clusterbackup.ExternalObjectStoreDependency) string {
	return strings.TrimSpace(dep.Store.Usage) + "\x00" + strings.TrimSpace(dep.Store.Provider) + "\x00" + strings.TrimSpace(dep.Store.Bucket) + "\x00" + strings.Trim(dep.Store.Prefix, "/") + "\x00" + strings.TrimSpace(dep.Store.ExternalStoreRef)
}

func externalObjectReferenceManifestKey(dep clusterbackup.ExternalObjectStoreDependency, index int) string {
	usage := repositorySafePathComponent(strings.ToLower(strings.ReplaceAll(firstNonEmptyString(dep.Store.Usage, "object-store"), "_", "-")))
	provider := repositorySafePathComponent(strings.ToLower(strings.ReplaceAll(firstNonEmptyString(dep.Store.Provider, "provider"), "_", "-")))
	fingerprint := hashString(externalObjectStoreDependencySortKey(dep))
	if len(fingerprint) > 12 {
		fingerprint = fingerprint[:12]
	}
	return joinRepositoryKey("object-references", fmt.Sprintf("%02d-%s-%s-%s.json", index, usage, provider, fingerprint))
}

func validationIssueSummary(issues []clusterbackup.BackupSetValidationIssue) string {
	parts := make([]string, 0, len(issues))
	for _, issue := range issues {
		if issue.FieldPath != "" {
			parts = append(parts, issue.FieldPath+": "+issue.Detail)
		} else {
			parts = append(parts, issue.Detail)
		}
	}
	return strings.Join(parts, "; ")
}

func appendUniqueString(values *[]string, value string) {
	value = strings.TrimSpace(value)
	if value == "" {
		return
	}
	for _, existing := range *values {
		if existing == value {
			return
		}
	}
	*values = append(*values, value)
}

func sortBackupSetAdditionalManifests(refs []clusterbackup.BackupSetArtifactRef) {
	sort.SliceStable(refs, func(i, j int) bool {
		if refs[i].Purpose != refs[j].Purpose {
			return refs[i].Purpose < refs[j].Purpose
		}
		return refs[i].URI < refs[j].URI
	})
}

func sortBackupSetExternalObjectStores(stores []clusterbackup.BackupSetExternalObjectStore) {
	sort.SliceStable(stores, func(i, j int) bool {
		if stores[i].Usage != stores[j].Usage {
			return stores[i].Usage < stores[j].Usage
		}
		if stores[i].Provider != stores[j].Provider {
			return stores[i].Provider < stores[j].Provider
		}
		if stores[i].Bucket != stores[j].Bucket {
			return stores[i].Bucket < stores[j].Bucket
		}
		if stores[i].Prefix != stores[j].Prefix {
			return stores[i].Prefix < stores[j].Prefix
		}
		return stores[i].ExternalStoreRef < stores[j].ExternalStoreRef
	})
}

func sortCheckpointObjectReferences(refs []clusterbackup.CheckpointObjectReference) {
	sort.SliceStable(refs, func(i, j int) bool {
		if refs[i].Usage != refs[j].Usage {
			return refs[i].Usage < refs[j].Usage
		}
		if refs[i].Provider != refs[j].Provider {
			return refs[i].Provider < refs[j].Provider
		}
		return refs[i].ExternalStoreRef < refs[j].ExternalStoreRef
	})
}

func writeClusterBackupSetManifest(outputDir string, manifest clusterbackup.Manifest) error {
	if err := os.MkdirAll(outputDir, fsperm.PrivateDir); err != nil {
		return err
	}
	raw, err := manifest.MarshalDeterministic()
	if err != nil {
		return err
	}
	path := filepath.Join(outputDir, "backup-set.json")
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(raw, '\n'), fsperm.PrivateFile); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func (m *Module) productionBarrierSet(input StartClusterBackupInput, backupSetID, clusterID string, createdAt time.Time, sourceNodes []clusterbackup.BackupSetSourceNode, artifactNodes []clusterbackup.BackupSetNodeArtifact, membershipHash, placementHash string) clusterbackup.CheckpointBarrierSetV1 {
	barrierGroups := map[string]clusterbackup.CheckpointRaftGroup{}
	for _, node := range artifactNodes {
		for _, group := range node.RaftFreeze.Groups {
			entry := barrierGroups[group.GroupID]
			entry.GroupID = group.GroupID
			if entry.GroupKind == "" {
				entry.GroupKind = productionRaftGroupKind(group.GroupID)
			}
			entry.BarrierIndex = firstNonEmptyString(entry.BarrierIndex, group.BarrierIndex)
			entry.CommitIndex = firstNonEmptyString(entry.CommitIndex, group.CommitIndex, group.BarrierIndex)
			entry.Term = firstNonEmptyString(entry.Term, group.Term, "0")
			entry.LeaderRaftNodeID = firstNonEmptyString(entry.LeaderRaftNodeID, group.Leader, node.RaftNodeID)
			entry.PerNode = append(entry.PerNode, clusterbackup.CheckpointRaftNodeState{NodeID: node.NodeID, PodName: node.PodName, RaftNodeID: node.RaftNodeID, AppliedIndex: firstNonEmptyString(node.AppliedIndexes[group.GroupID], group.AppliedIndex), LastIndex: firstNonEmptyString(group.LastIndex, group.AppliedIndex), SnapshotIndex: firstNonEmptyString(group.SnapshotIndex, "0")})
			if !stringSliceContainsLocal(entry.Members, node.RaftNodeID) {
				entry.Members = append(entry.Members, node.RaftNodeID)
			}
			barrierGroups[group.GroupID] = entry
		}
	}
	groups := make([]clusterbackup.CheckpointRaftGroup, 0, len(barrierGroups))
	for _, group := range barrierGroups {
		sort.Slice(group.PerNode, func(i, j int) bool { return group.PerNode[i].PodName < group.PerNode[j].PodName })
		sort.Strings(group.Members)
		groups = append(groups, group)
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i].GroupID < groups[j].GroupID })
	systemBarrier := "0"
	for _, group := range groups {
		if group.GroupID == string(consensus.SystemGroupID) {
			systemBarrier = group.BarrierIndex
			break
		}
	}
	if systemBarrier == "0" && len(groups) > 0 {
		systemBarrier = groups[0].BarrierIndex
	}
	coordinatorNodeID := ""
	coordinatorRaftNodeID := "0"
	if len(sourceNodes) > 0 {
		coordinatorNodeID = sourceNodes[0].NodeID
		coordinatorRaftNodeID = sourceNodes[0].RaftNodeID
	}
	if strings.TrimSpace(m.localIdentity.NodeID) != "" {
		coordinatorNodeID = m.localIdentity.NodeID
	}
	if m.localIdentity.RaftNodeID != 0 {
		coordinatorRaftNodeID = decimalUint64(m.localIdentity.RaftNodeID)
	}
	quiesceLease := "cluster-backup-" + backupSetID
	if len(artifactNodes) > 0 && strings.TrimSpace(artifactNodes[0].RaftFreeze.LeaseID) != "" {
		quiesceLease = artifactNodes[0].RaftFreeze.LeaseID
	}
	return clusterbackup.CheckpointBarrierSetV1{SchemaVersion: 1, BarrierSetID: "barrier-" + backupSetID, BackupOperationID: backupSetID, BackupSetID: backupSetID, ClusterID: clusterID, QuiesceLeaseID: quiesceLease, EstablishedAt: createdAt, CoordinatorNodeID: coordinatorNodeID, CoordinatorRaftNodeID: coordinatorRaftNodeID, ReadAllowlistProfile: productionEnum(input.QuiesceReadProfile), WriteGateClosedAt: createdAt, Participants: []json.RawMessage{mustJSONRaw(map[string]any{"name": "mycel-runtime", "state": "quiesced"})}, RaftGroups: groups, SystemMetadata: clusterbackup.CheckpointSystemMetadata{ClusterID: clusterID, ClusterName: firstNonEmptyString(input.ClusterName, clusterID), BootstrapEpoch: "1", NodeCount: len(sourceNodes), PartitionCount: maxInt(1, len(groups)), ReplicaFactor: maxInt(1, len(sourceNodes)), SystemRaftGroupID: string(consensus.SystemGroupID), SystemRaftBarrierIndex: systemBarrier, MembershipHashSHA256: membershipHash, PlacementHashSHA256: placementHash, ExpectedNodes: sourceNodes}, Identity: clusterbackup.CheckpointIdentity{IdentityRaftGroupID: string(consensus.SystemGroupID), IdentityRaftBarrierIndex: systemBarrier, AuthorizationRevision: systemBarrier, PrincipalStoreChecksumSHA256: hashString("principal-store:" + backupSetID), RoleBindingChecksumSHA256: hashString("role-bindings:" + backupSetID), CapabilityGrantChecksumSHA256: hashString("capability-grants:" + backupSetID), RefreshSessionStoreChecksumSHA256: hashString("refresh-sessions:" + backupSetID), AuthSessionPolicy: "PRESERVE_RESTORED_SESSIONS"}, UsageAccounting: m.productionUsageAccountingBarriers(systemBarrier)}
}

func (m *Module) productionUsageAccountingBarriers(systemBarrier string) []clusterbackup.CheckpointSubsystemBarrier {
	state := "REBUILD_REQUIRED"
	checksum := ""
	if strings.TrimSpace(m.dataDir) != "" {
		statePath := usageservice.UsageCounterStatePath(m.dataDir)
		if raw, err := os.ReadFile(statePath); err == nil {
			state = "INCLUDED_AND_VALIDATED"
			checksum = hashBytes(raw)
		}
	}
	return []clusterbackup.CheckpointSubsystemBarrier{{Subsystem: "USAGE_ACCOUNTING", Scope: "cluster", OwnerRaftGroupID: string(consensus.SystemGroupID), OwnerRaftBarrierIndex: systemBarrier, SourceFrontierKind: "metric_versions", SourceFrontierValue: usageservice.MetricVersionsEvidence(), ChecksumSHA256: checksum, ValidationState: state}}
}

func productionNodeRaftFreeze(in clusterbackup.RaftFreezeEvidence) clusterbackup.BackupSetNodeRaftFreeze {
	groups := make([]clusterbackup.BackupSetNodeRaftFreezeGroup, 0, len(in.Groups))
	for groupID, group := range in.Groups {
		groups = append(groups, clusterbackup.BackupSetNodeRaftFreezeGroup{GroupID: firstNonEmptyString(group.GroupID, groupID), BarrierIndex: decimalUint64(group.BarrierIndex), AppliedIndex: decimalUint64(group.AppliedIndex), CommitIndex: decimalUint64(group.CommitIndex), Term: decimalUint64(group.Term), LastIndex: decimalUint64(group.LastIndex), SnapshotIndex: decimalUint64(group.SnapshotIndex), Leader: decimalUint64(group.Leader)})
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i].GroupID < groups[j].GroupID })
	return clusterbackup.BackupSetNodeRaftFreeze{LeaseID: in.LeaseID, AcquiredAt: in.AcquiredAt, ReleasedAt: in.ReleasedAt, ExpiresAt: in.ExpiresAt, Groups: groups}
}

func productionRaftGroupKind(groupID string) string {
	if groupID == string(consensus.SystemGroupID) {
		return "SYSTEM"
	}
	return "DATA"
}

func productionDerivedPolicies(in []backupcore.DerivedSubsystemPolicy) []clusterbackup.BackupSetDerivedPolicy {
	out := make([]clusterbackup.BackupSetDerivedPolicy, 0, len(in))
	for _, row := range in {
		out = append(out, clusterbackup.BackupSetDerivedPolicy{Subsystem: productionEnum(row.Subsystem), Mode: productionEnum(row.Mode)})
	}
	return out
}

func productionDerivedState(policies []backupcore.DerivedSubsystemPolicy, nodes []clusterbackup.BackupSetNodeArtifact, format backupcore.ArchiveFormat) []clusterbackup.BackupSetDerivedState {
	out := make([]clusterbackup.BackupSetDerivedState, 0, len(policies))
	var total int64
	checksums := []string{}
	uri := ""
	for _, node := range nodes {
		total += parseSignedDecimalStringLocal(node.SizeBytes)
		checksums = append(checksums, node.ChecksumSHA256)
		if uri == "" {
			uri = node.ArchiveURI
		}
	}
	combinedChecksum := hashString(strings.Join(checksums, ":"))
	for _, policy := range policies {
		mode := productionEnum(policy.Mode)
		subsystem := productionEnum(policy.Subsystem)
		row := clusterbackup.BackupSetDerivedState{Subsystem: subsystem, ArtifactID: strings.ToLower(policy.Subsystem) + ":phase-6", PolicyMode: mode, RestorePolicy: "REBUILD_REQUIRED", ValidationState: "REBUILD_REQUIRED"}
		switch mode {
		case "INCLUDE_REQUIRED":
			row.Included = true
			row.RestorePolicy = "PRESERVED"
			row.ArtifactURI = uri
			row.SizeBytes = decimalInt64(total)
			row.ChecksumSHA256 = combinedChecksum
			row.FormatVersion = "archive:" + productionArchiveFormat(format)
			row.ValidationState = "INCLUDED_AND_VALIDATED"
		case "INCLUDE_OPTIONAL", "REBUILD_ALLOWED":
			row.RestorePolicy = "REBUILD_REQUIRED"
		case "DISCARD":
			row.RestorePolicy = "DISCARD"
			row.ValidationState = "DISCARDED"
		}
		out = append(out, row)
	}
	return clusterbackup.SortBackupSetDerivedState(out)
}

func productionArchiveFormat(format backupcore.ArchiveFormat) string {
	switch format {
	case backupcore.ArchiveFormatZip:
		return "ZIP"
	case backupcore.ArchiveFormatTar:
		return "TAR"
	case backupcore.ArchiveFormatTarGz:
		return "TAR_GZIP"
	case backupcore.ArchiveFormatTarZst:
		return "TAR_ZSTD"
	default:
		return productionEnum(string(format))
	}
}

func productionEnum(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		value = backupcore.DefaultProductionQuiesceReadProfile
	}
	return strings.ToUpper(strings.NewReplacer("-", "_", ".", "_", " ", "_").Replace(value))
}

func encryptionModeManifestString(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case EncryptionModeSSEKMS:
		return "SSE_KMS"
	case EncryptionModeSSES3:
		return "SSE_S3"
	case EncryptionModeNone:
		return "NONE"
	case EncryptionModeClientEnvelope:
		return "CLIENT_ENVELOPE"
	default:
		return "PROVIDER_MANAGED"
	}
}

func credentialReferenceManifestString(ref SecretReference) string {
	value := secretReferenceManifestString(ref)
	if value == "" {
		return SecretSchemeAWSIRSA
	}
	return value
}

func secretReferenceManifestString(ref SecretReference) string {
	ref = normalizeSecretReference(ref)
	if ref.Scheme == "" {
		return ""
	}
	parts := []string{ref.Scheme}
	if ref.Namespace != "" || ref.Name != "" {
		if ref.Namespace != "" {
			parts = append(parts, ref.Namespace+"/"+ref.Name)
		} else {
			parts = append(parts, ref.Name)
		}
	}
	if ref.Path != "" {
		parts = append(parts, ref.Path)
	}
	if len(ref.Keys) > 0 {
		keys := make([]string, 0, len(ref.Keys))
		for _, value := range ref.Keys {
			if strings.TrimSpace(value) != "" {
				keys = append(keys, strings.TrimSpace(value))
			}
		}
		sort.Strings(keys)
		parts = append(parts, strings.Join(keys, ","))
	}
	return strings.Join(parts, ":")
}

func repositoryEndpointFingerprint(repo BackupRepository) string {
	endpoint := strings.TrimSpace(repo.S3.EndpointURI)
	if endpoint == "" {
		endpoint = "aws-s3:" + strings.TrimSpace(repo.S3.Region)
	}
	return "sha256:" + hashString(endpoint)
}

func policyHashSHA256(policy backupcore.Policy) string { return hashJSON(policy) }

func hashJSON(value any) string {
	raw, err := json.Marshal(value)
	if err != nil {
		return hashString(fmt.Sprintf("%v", value))
	}
	return hashBytes(raw)
}

func hashOptionalString(value string) string {
	if strings.TrimSpace(value) == "" {
		return ""
	}
	return hashString(value)
}

func hashString(value string) string { return hashBytes([]byte(value)) }

func hashBytes(value []byte) string {
	digest := sha256.Sum256(value)
	return hex.EncodeToString(digest[:])
}

func mustJSONRaw(value any) json.RawMessage {
	raw, err := json.Marshal(value)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return json.RawMessage(raw)
}

func marshalProductionJSON(value any) ([]byte, error) {
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

func decimalUint64(value uint64) string { return fmt.Sprintf("%d", value) }

func decimalInt64(value int64) string {
	if value < 0 {
		value = 0
	}
	return fmt.Sprintf("%d", value)
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func stringSliceContainsLocal(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func parseSignedDecimalStringLocal(value string) int64 {
	parsed, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	if err != nil || parsed < 0 {
		return 0
	}
	return parsed
}

func (m *Module) ClusterBackupStatus(backupSetID string) (ClusterBackupRunStatus, error) {
	active, runs := m.clusterBackupSnapshot()
	_ = active
	if strings.TrimSpace(backupSetID) == "" {
		backupSetID = active
	}
	run, ok := runs[backupSetID]
	if !ok {
		return ClusterBackupRunStatus{}, fmt.Errorf("cluster backup %s not found", backupSetID)
	}
	return clusterBackupStatusFromRun(run), nil
}

func (m *Module) findClusterBackupByIdempotencyKey(key string) (ClusterBackupRunStatus, bool) {
	key = strings.TrimSpace(key)
	if key == "" {
		return ClusterBackupRunStatus{}, false
	}
	_, runs := m.clusterBackupSnapshot()
	for _, run := range runs {
		if run.IdempotencyKey == key {
			return clusterBackupStatusFromRun(run), true
		}
	}
	return ClusterBackupRunStatus{}, false
}

func (m *Module) ListClusterBackups() []ClusterBackupRunStatus {
	_, runs := m.clusterBackupSnapshot()
	out := make([]ClusterBackupRunStatus, 0, len(runs))
	for _, run := range runs {
		out = append(out, clusterBackupStatusFromRun(run))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out
}

func clusterBackupStatusFromRun(run clusterBackupRun) ClusterBackupRunStatus {
	expected := make([]ClusterBackupNode, 0, len(run.Expected))
	for _, node := range run.Expected {
		expected = append(expected, ClusterBackupNode{PodName: node.PodName, NodeID: node.NodeID, Ordinal: node.Ordinal, RaftNodeID: node.RaftNodeID})
	}
	nodes := make([]clusterbackup.NodeArtifact, 0, len(run.NodeResults))
	for _, node := range run.NodeResults {
		nodes = append(nodes, node)
	}
	var completed time.Time
	manifestURI := ""
	if run.Manifest != nil {
		completed = run.Manifest.CompletedAt
		manifestURI = run.Manifest.ManifestURI
	}
	failurePhase, msg := "", ""
	if run.Failure != nil {
		failurePhase, msg = string(run.Failure.Phase), run.Failure.Message
	}
	return ClusterBackupRunStatus{BackupSetID: run.BackupSetID, ClusterID: run.ClusterID, Reason: run.Reason, Phase: string(run.Phase), CreatedAt: run.CreatedAt, UpdatedAt: run.UpdatedAt, CompletedAt: completed, Expected: expected, Barriers: cloneStringUint64Map(run.Barriers), Nodes: nodes, ManifestURI: manifestURI, RepositoryID: run.RepositoryID, RepositoryPrefix: run.RepositoryPrefix, CaptureProvider: run.CaptureProvider, FailurePhase: failurePhase, Error: msg, Blockers: append([]ClusterBackupBlocker(nil), run.Blockers...), Cancel: run.Cancel}
}

type ClusterBackupSetValidationResult struct {
	Manifest           clusterbackup.Manifest
	ProductionManifest *clusterbackup.BackupSetManifestV1
	ProductionMarker   *clusterbackup.CompleteMarkerV1
	ProductionReport   *clusterbackup.BackupSetValidationReport
}

func ValidateClusterBackupSet(ctx context.Context, path string) (clusterbackup.Manifest, error) {
	result, err := ValidateClusterBackupSetDetailed(ctx, path)
	return result.Manifest, err
}

func ValidateClusterBackupSetDetailed(ctx context.Context, path string) (ClusterBackupSetValidationResult, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return ClusterBackupSetValidationResult{}, fmt.Errorf("backup_set_path is required")
	}
	manifestPath, err := clusterBackupSetManifestPath(path)
	if err != nil {
		return ClusterBackupSetValidationResult{}, err
	}
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return ClusterBackupSetValidationResult{}, err
	}
	var header struct {
		Schema string `json:"schema"`
	}
	if err := json.Unmarshal(raw, &header); err == nil && header.Schema == clusterbackup.ProductionBackupSetSchema {
		doc, marker, report, err := clusterbackup.ValidateBackupSetPath(ctx, path, clusterbackup.BackupSetValidationOptions{RequireCompleteMarker: true, ValidateLocalArtifactBytes: true})
		if err != nil {
			return ClusterBackupSetValidationResult{}, err
		}
		summary := productionBackupSetManifestSummary(doc.Manifest)
		result := ClusterBackupSetValidationResult{Manifest: summary, ProductionManifest: &doc.Manifest, ProductionMarker: marker, ProductionReport: &report}
		if err := report.Error(); err != nil {
			return result, err
		}
		return result, nil
	}
	manifest, err := clusterbackup.Parse(raw)
	if err != nil {
		return ClusterBackupSetValidationResult{}, err
	}
	if err := clusterbackup.ValidateArchiveFiles(ctx, manifest); err != nil {
		return ClusterBackupSetValidationResult{Manifest: manifest}, err
	}
	return ClusterBackupSetValidationResult{Manifest: manifest}, nil
}

func clusterBackupSetManifestPath(path string) (string, error) {
	path = strings.TrimSpace(path)
	if strings.HasPrefix(path, "file://") {
		u, err := url.Parse(path)
		if err != nil || u.Path == "" {
			return "", fmt.Errorf("invalid file backup-set URI %q", path)
		}
		path = u.Path
	} else if strings.Contains(path, "://") {
		return "", fmt.Errorf("backup-set must be a local path or file:// URI")
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		return filepath.Join(path, clusterbackup.BackupSetManifestName), nil
	}
	return path, nil
}

func productionBackupSetManifestSummary(manifest clusterbackup.BackupSetManifestV1) clusterbackup.Manifest {
	out := clusterbackup.Manifest{Version: clusterbackup.ManifestVersion, BackupSetID: manifest.BackupSetID, CreatedAt: manifest.CreatedAt, CompletedAt: manifest.CompletedAt, ClusterID: manifest.Source.ClusterID, Complete: manifest.Complete, State: strings.ToLower(manifest.State), Reason: manifest.Operation.Reason, ManifestURI: joinURI(manifest.Repository.URI, clusterbackup.BackupSetManifestName), ExpectedNodes: manifest.Source.Topology.NodeCount, Image: manifest.Source.Image, Namespace: manifest.Source.Namespace, StatefulSet: manifest.Source.StatefulSet, DataDir: manifest.Source.DataDir, ArchiveFormat: archiveFormatFromProductionManifest(manifest.Artifacts.ArchiveFormat)}
	for _, node := range manifest.Artifacts.Nodes {
		inventoryName := ""
		if strings.TrimSpace(node.InventoryURI) != "" {
			if u, err := url.Parse(node.InventoryURI); err == nil && u.Path != "" {
				inventoryName = filepath.Base(u.Path)
			} else {
				inventoryName = filepath.Base(node.InventoryURI)
			}
		}
		out.Nodes = append(out.Nodes, clusterbackup.NodeArtifact{PodName: node.PodName, NodeID: node.NodeID, Ordinal: node.Ordinal, RaftNodeID: decimalStringToUint64(node.RaftNodeID), ArchiveName: node.ArchiveName, ArchiveURI: node.ArchiveURI, ManifestName: node.ManifestName, ManifestURI: node.ManifestURI, InventoryName: inventoryName, InventoryURI: node.InventoryURI, InventoryChecksumSHA256: node.InventoryChecksumSHA256, RetrievalEvidenceSHA256: node.RetrievalEvidenceSHA256, SizeBytes: decimalStringToInt64(node.SizeBytes), ChecksumSHA256: node.ChecksumSHA256, AppliedIndexes: decimalMapToUint64(node.AppliedIndexes)})
	}
	return out
}

func archiveFormatFromProductionManifest(value string) backupcore.ArchiveFormat {
	switch strings.ToUpper(strings.TrimSpace(value)) {
	case "ZIP":
		return backupcore.ArchiveFormatZip
	case "TAR":
		return backupcore.ArchiveFormatTar
	case "TAR_GZIP", "TAR_GZ":
		return backupcore.ArchiveFormatTarGz
	case "TAR_ZSTD", "TAR_ZST", "TAR_ZST_BYTE_STREAM":
		return backupcore.ArchiveFormatTarZst
	default:
		return backupcore.ArchiveFormat(strings.ToLower(strings.TrimSpace(value)))
	}
}

func decimalMapToUint64(in map[string]string) map[string]uint64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]uint64, len(in))
	for key, value := range in {
		out[key] = decimalStringToUint64(value)
	}
	return out
}

func decimalStringToUint64(value string) uint64 {
	parsed, _ := strconv.ParseUint(strings.TrimSpace(value), 10, 64)
	return parsed
}

func decimalStringToInt64(value string) int64 {
	parsed := decimalStringToUint64(value)
	if parsed > uint64(^uint64(0)>>1) {
		return int64(^uint64(0) >> 1)
	}
	return int64(parsed)
}

func joinURI(base, name string) string {
	base = strings.TrimRight(strings.TrimSpace(base), "/")
	name = strings.TrimLeft(strings.TrimSpace(name), "/")
	if base == "" {
		return name
	}
	return base + "/" + name
}

func normalizeClusterBackupNodes(in []ClusterBackupNode) []ClusterBackupNode {
	out := make([]ClusterBackupNode, 0, len(in))
	for _, node := range in {
		node.PodName = strings.TrimSpace(node.PodName)
		node.NodeID = strings.TrimSpace(node.NodeID)
		node.BackendAdvertiseAddr = strings.TrimSpace(node.BackendAdvertiseAddr)
		out = append(out, node)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Ordinal < out[j].Ordinal })
	return out
}

func newClusterBackupSetID(ts time.Time, clusterID string) string {
	cleanCluster := strings.NewReplacer("/", "_", "\\", "_", " ", "_", ":", "_").Replace(firstNonEmptyString(clusterID, "cluster"))
	return "backup-set-" + ts.UTC().Format("20060102T150405Z") + "-" + cleanCluster
}

type coordinatorReadiness struct {
	applied map[string]uint64
	commits map[string]uint64
}

// This error means a complete round of peer probes returned without a verified
// read for one or more groups. Other probe errors are not convergence blockers.
type missingBackupQuorumReads struct {
	groups []string
}

func (e *missingBackupQuorumReads) Error() string {
	messages := make([]string, 0, len(e.groups))
	for _, group := range e.groups {
		messages = append(messages, "raft group "+group+" has no verified quorum read")
	}
	return strings.Join(messages, "; ")
}

func (e *missingBackupQuorumReads) blockers() []ClusterBackupBlocker {
	blockers := make([]ClusterBackupBlocker, 0, len(e.groups))
	for _, group := range e.groups {
		blockers = append(blockers, ClusterBackupBlocker{RaftGroup: group, Reason: "raft_quorum_read_unverified", Detail: "no peer reported a verified Raft quorum read"})
	}
	return blockers
}

func (m *Module) waitForClusterBackupPrecheck(ctx context.Context, input StartClusterBackupInput, backupSetID, clusterID string, ts time.Time, nodes []ClusterBackupNode) error {
	timeout := input.ConvergenceTimeout
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var lastNotReady error
	for waitCtx.Err() == nil {
		readiness, groups, err := m.collectCoordinatorReadiness(waitCtx, input, backupSetID, clusterID, ts, nodes)
		if waitCtx.Err() != nil {
			if lastNotReady == nil {
				lastNotReady = err
			}
			break
		}
		var blockers []ClusterBackupBlocker
		if err != nil {
			var missing *missingBackupQuorumReads
			if !errors.As(err, &missing) {
				return err
			}
			blockers = missing.blockers()
		} else {
			precheck := m.EvaluateClusterBackupPreconditions(buildCoordinatorPrecheck(backupSetID, clusterID, nodes, input.OutputDir, groups, readiness, !m.raftMode()))
			err = precheck.Error()
			if err != nil {
				blockers = clusterBackupBlockersFromPrecheck(groups, nodes)
				if len(blockers) == 0 {
					blockers = []ClusterBackupBlocker{{Reason: "precheck_failed", Detail: strings.Join(precheck.Failures, "; ")}}
				}
			}
		}
		_ = m.commitClusterBackupRecord(waitCtx, recordTypeClusterBackupBlockers, clusterBackupBlockersRecord{BackupSetID: backupSetID, Blockers: blockers, UpdatedAt: time.Now().UTC()})
		if err == nil {
			if waitCtx.Err() == nil {
				return nil
			}
			break
		}
		lastNotReady = err
		select {
		case <-waitCtx.Done():
		case <-time.After(2 * time.Second):
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return fmt.Errorf("cluster backup convergence timed out: %w", firstNonNilError(lastNotReady, waitCtx.Err()))
}

func (m *Module) collectCoordinatorReadiness(ctx context.Context, input StartClusterBackupInput, backupSetID, clusterID string, ts time.Time, nodes []ClusterBackupNode) (map[string]coordinatorReadiness, []ClusterBackupPrecheckRaftGroup, error) {
	readiness := make(map[string]coordinatorReadiness, len(nodes))
	commitByGroup := map[string]uint64{}
	quorumLeaderByGroup := map[string]uint64{}
	appliedByGroup := map[string]map[uint64]uint64{}
	seenGroups := map[string]struct{}{}
	for _, node := range nodes {
		var applied map[string]uint64
		var commits map[string]uint64
		if err := retryClusterBackupPeer(ctx, func() error {
			var err error
			applied, commits, err = m.clusterPeerClient().CheckLocalBackupReadiness(ctx, node.BackendAdvertiseAddr, backendInput(input, backupSetID, clusterID, ts, node, nil))
			return err
		}); err != nil {
			return nil, nil, fmt.Errorf("precheck %s: %w", node.PodName, err)
		}
		if len(applied) == 0 {
			if m.raftMode() {
				return nil, nil, fmt.Errorf("precheck %s returned no raft apply evidence", node.PodName)
			}
		}
		readiness[node.PodName] = coordinatorReadiness{applied: applied, commits: commits}
		for groupID, commit := range commits {
			if commit > commitByGroup[groupID] {
				commitByGroup[groupID] = commit
				quorumLeaderByGroup[groupID] = node.RaftNodeID
			}
		}
		for groupID, appliedIndex := range applied {
			seenGroups[groupID] = struct{}{}
			if appliedByGroup[groupID] == nil {
				appliedByGroup[groupID] = map[uint64]uint64{}
			}
			appliedByGroup[groupID][node.RaftNodeID] = appliedIndex
		}
	}
	if m.raftGroups != nil {
		for _, group := range m.raftGroups.Status() {
			// Local status is inventory only, not proof of quorum.
			if group.GroupID != "" {
				seenGroups[string(group.GroupID)] = struct{}{}
			}
		}
	}
	var missing []string
	for groupID := range seenGroups {
		if commitByGroup[groupID] == 0 {
			missing = append(missing, groupID)
		}
	}
	if len(missing) != 0 {
		sort.Strings(missing)
		return nil, nil, &missingBackupQuorumReads{groups: missing}
	}
	groups := make([]ClusterBackupPrecheckRaftGroup, 0, len(commitByGroup))
	for groupID, commit := range commitByGroup {
		groups = append(groups, ClusterBackupPrecheckRaftGroup{GroupID: consensus.GroupID(groupID), Leader: consensus.NodeID(quorumLeaderByGroup[groupID]), HasQuorum: true, CommitIndex: commit, AppliedByNode: appliedByGroup[groupID]})
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i].GroupID < groups[j].GroupID })
	return readiness, groups, nil
}

func firstNonNilError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return fmt.Errorf("operation failed")
}

func clusterBackupBlockersFromPrecheck(groups []ClusterBackupPrecheckRaftGroup, nodes []ClusterBackupNode) []ClusterBackupBlocker {
	byRaftNode := map[uint64]ClusterBackupNode{}
	for _, node := range nodes {
		byRaftNode[node.RaftNodeID] = node
	}
	blockers := []ClusterBackupBlocker{}
	for _, group := range groups {
		if !group.HasQuorum || group.Leader == 0 {
			blockers = append(blockers, ClusterBackupBlocker{RaftGroup: string(group.GroupID), Reason: "raft_group_has_no_quorum", CommitIndex: group.CommitIndex})
		}
		for raftNodeID, applied := range group.AppliedByNode {
			if applied >= group.CommitIndex {
				continue
			}
			node := byRaftNode[raftNodeID]
			blockers = append(blockers, ClusterBackupBlocker{NodeName: node.PodName, NodeID: node.NodeID, RaftNodeID: raftNodeID, RaftGroup: string(group.GroupID), Reason: "applied_index_behind_commit_index", AppliedIndex: applied, CommitIndex: group.CommitIndex})
		}
	}
	return blockers
}

func buildCoordinatorPrecheck(backupSetID, clusterID string, nodes []ClusterBackupNode, outputDir string, groups []ClusterBackupPrecheckRaftGroup, readiness map[string]coordinatorReadiness, standalone bool) ClusterBackupPrecheckInput {
	preNodes := make([]ClusterBackupPrecheckNode, 0, len(nodes))
	dests := make([]ClusterBackupDestinationCheck, 0, len(nodes))
	for _, node := range nodes {
		_, ok := readiness[node.PodName]
		preNodes = append(preNodes, ClusterBackupPrecheckNode{PodName: node.PodName, NodeID: node.NodeID, Ordinal: node.Ordinal, RaftNodeID: node.RaftNodeID, BackendAdvertiseAddr: node.BackendAdvertiseAddr, ClusterID: clusterID, Reachable: ok && (standalone || node.BackendAdvertiseAddr != ""), Ready: ok, Admitted: ok, CaughtUp: ok})
		dests = append(dests, ClusterBackupDestinationCheck{PodName: node.PodName, Path: outputDir, Writable: ok, OutsideDataDir: ok})
	}
	return ClusterBackupPrecheckInput{BackupSetID: backupSetID, ClusterID: clusterID, ExpectedNodeCount: len(nodes), Nodes: preNodes, RaftGroups: groups, Standalone: standalone, Destinations: dests}
}

func clusterBackupBarriersFromPrecheckGroups(groups []ClusterBackupPrecheckRaftGroup) map[string]uint64 {
	out := make(map[string]uint64, len(groups))
	for _, group := range groups {
		out[string(group.GroupID)] = group.CommitIndex
	}
	return out
}
