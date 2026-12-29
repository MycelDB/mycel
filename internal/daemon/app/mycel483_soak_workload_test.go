package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/automation/model"
	automationstorage "github.com/myceldb/mycel/internal/automation/storage"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	semanticmodel "github.com/myceldb/mycel/internal/semantic/model"
	semanticservice "github.com/myceldb/mycel/internal/semantic/service"
	storesemantic "github.com/myceldb/mycel/internal/semantic/storage"
	spacemodel "github.com/myceldb/mycel/internal/space/model"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mycel483SpaceFixture struct {
	id       spacemodel.SpaceID
	domainID uuid.UUID
	profile  semanticmodel.IntelligenceProfile
}

type mycel483SoakConfig struct {
	Window                    time.Duration
	IdleWindow                time.Duration
	AutomationWindow          time.Duration
	SampleInterval            time.Duration
	MaintenanceInterval       time.Duration
	SemanticWorkInterval      time.Duration
	AutomationScanInterval    time.Duration
	AutomationHistoryPerSpace int
	SnapshotEntries           uint64
	SnapshotInterval          time.Duration
	SnapshotMaxLogBytes       int64
	SnapshotMinRetainEntries  uint64
}

func mycel483DefaultSoakConfig() mycel483SoakConfig {
	return mycel483SoakConfig{
		Window:                    time.Hour,
		IdleWindow:                10 * time.Minute,
		AutomationWindow:          10 * time.Minute,
		SampleInterval:            30 * time.Second,
		MaintenanceInterval:       5 * time.Second,
		SemanticWorkInterval:      5 * time.Minute,
		AutomationScanInterval:    5 * time.Second,
		AutomationHistoryPerSpace: 100,
		SnapshotEntries:           1000,
		SnapshotInterval:          10 * time.Minute,
		SnapshotMaxLogBytes:       1 << 20,
		SnapshotMinRetainEntries:  128,
	}
}

func mycel483SoakConfigFromEnv() (mycel483SoakConfig, error) {
	config := mycel483DefaultSoakConfig()
	for _, item := range []struct {
		name   string
		target *time.Duration
	}{
		{name: "MYCEL_483_SOAK_WINDOW", target: &config.Window},
		{name: "MYCEL_483_IDLE_WINDOW", target: &config.IdleWindow},
		{name: "MYCEL_483_AUTOMATION_WINDOW", target: &config.AutomationWindow},
		{name: "MYCEL_483_SAMPLE_INTERVAL", target: &config.SampleInterval},
		{name: "MYCEL_483_MAINTENANCE_INTERVAL", target: &config.MaintenanceInterval},
		{name: "MYCEL_483_SEMANTIC_WORK_INTERVAL", target: &config.SemanticWorkInterval},
		{name: "MYCEL_483_AUTOMATION_SCAN_INTERVAL", target: &config.AutomationScanInterval},
		{name: "MYCEL_483_SNAPSHOT_INTERVAL", target: &config.SnapshotInterval},
	} {
		value := strings.TrimSpace(os.Getenv(item.name))
		if value == "" {
			continue
		}
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed <= 0 {
			return mycel483SoakConfig{}, fmt.Errorf("%s must be a positive duration: %q", item.name, value)
		}
		*item.target = parsed
	}
	for _, item := range []struct {
		name   string
		target *uint64
	}{
		{name: "MYCEL_483_SNAPSHOT_ENTRIES", target: &config.SnapshotEntries},
		{name: "MYCEL_483_SNAPSHOT_MIN_RETAIN_ENTRIES", target: &config.SnapshotMinRetainEntries},
	} {
		value := strings.TrimSpace(os.Getenv(item.name))
		if value == "" {
			continue
		}
		parsed, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return mycel483SoakConfig{}, fmt.Errorf("%s must be a non-negative integer: %q", item.name, value)
		}
		*item.target = parsed
	}
	if value := strings.TrimSpace(os.Getenv("MYCEL_483_SNAPSHOT_MAX_LOG_BYTES")); value != "" {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil || parsed <= 0 {
			return mycel483SoakConfig{}, fmt.Errorf("MYCEL_483_SNAPSHOT_MAX_LOG_BYTES must be a positive integer: %q", value)
		}
		config.SnapshotMaxLogBytes = parsed
	}
	if value := strings.TrimSpace(os.Getenv("MYCEL_483_AUTOMATION_HISTORY_PER_SPACE")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return mycel483SoakConfig{}, fmt.Errorf("MYCEL_483_AUTOMATION_HISTORY_PER_SPACE must be a positive integer: %q", value)
		}
		config.AutomationHistoryPerSpace = parsed
	}
	if config.SnapshotEntries == 0 && config.SnapshotInterval == 0 {
		return mycel483SoakConfig{}, fmt.Errorf("automatic soak policy requires snapshot entries or interval")
	}
	if config.SnapshotMaxLogBytes <= 0 {
		return mycel483SoakConfig{}, fmt.Errorf("automatic soak policy requires a positive maximum log size")
	}
	if config.SnapshotEntries > 0 && config.SnapshotMinRetainEntries >= config.SnapshotEntries {
		return mycel483SoakConfig{}, fmt.Errorf("snapshot minimum retained entries must be below the snapshot entry threshold")
	}
	return config, nil
}

func (c mycel483SoakConfig) totalTimeout() time.Duration {
	return 2*c.Window + c.IdleWindow + c.AutomationWindow + 10*time.Minute
}

func mycel483StartLeaderMaintenance(t *testing.T, ctx context.Context, cluster *phaseDIntegrationCluster, spaceID string) consensus.NodeID {
	t.Helper()
	leader := cluster.leaderForSpace(ctx, t, spaceID)
	module := cluster.nodes[leader].semantic
	if err := module.Start(ctx); err != nil {
		t.Fatalf("start semantic maintenance on Raft leader %d: %v", leader, err)
	}
	var last string
	if err := consensus.WaitUntil(ctx, 25*time.Millisecond, func() bool {
		last = ""
		stats := module.MaintenanceStats()
		if !module.MaintenanceRunning() {
			last = fmt.Sprintf("Raft leader %d maintenance is stopped", leader)
			return false
		}
		if stats.AnalyzerRuns < 3 || stats.WorkerRuns < 3 {
			last = fmt.Sprintf("Raft leader %d analyzer/worker runs=%d/%d, want at least 3 each", leader, stats.AnalyzerRuns, stats.WorkerRuns)
			return false
		}
		if stats.LastAnalyzerError != "" || stats.LastWorkerError != "" {
			last = fmt.Sprintf("Raft leader %d analyzer_error=%q worker_error=%q", leader, stats.LastAnalyzerError, stats.LastWorkerError)
			return false
		}
		if stats.LastAnalyzerAt.IsZero() || stats.LastWorkerSuccessAt.IsZero() || time.Since(stats.LastAnalyzerAt) > 5*time.Second || time.Since(stats.LastWorkerSuccessAt) > 5*time.Second {
			last = fmt.Sprintf("Raft leader %d maintenance timestamps stale: analyzer=%s worker_success=%s", leader, stats.LastAnalyzerAt, stats.LastWorkerSuccessAt)
			return false
		}
		return true
	}); err != nil {
		t.Fatalf("semantic analyzer/worker on Raft leader %d did not reach healthy readiness: %v (%s)", leader, err, last)
	}
	return leader
}

func mycel483RunLongSoak(t *testing.T, ctx context.Context, cluster *phaseDIntegrationCluster, noCall *mycel483NoCallInvoker, fixtures []mycel483SpaceFixture, endpointID semanticmodel.ModelEndpointID, modelID semanticmodel.InferenceModelID, capabilityID semanticmodel.ModelEndpointCapabilityID, config mycel483SoakConfig) {
	t.Helper()
	artifactRoot, err := mycel483SoakArtifactRoot()
	if err != nil {
		t.Fatalf("prepare sanitized soak artifact root: %v", err)
	}
	samplesFile, err := os.OpenFile(filepath.Join(artifactRoot, "samples.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("create soak samples: %v", err)
	}
	defer samplesFile.Close()
	encoder := json.NewEncoder(samplesFile)
	cyclesFile, err := os.OpenFile(filepath.Join(artifactRoot, "workload-cycles.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("create semantic workload timing artifact: %v", err)
	}
	defer cyclesFile.Close()
	cycleEncoder := json.NewEncoder(cyclesFile)
	snapshotProfile := os.Getenv("MYCEL_483_SNAPSHOT_PROFILE") == "1"
	var explicitSnapshotIndex uint64
	history, err := mycel483SeedAutomationHistory(ctx, cluster, fixtures, config.AutomationHistoryPerSpace)
	if err != nil {
		t.Fatalf("seed isolated terminal automation history: %v", err)
	}
	if err := mycel483WriteHeapProfile(artifactRoot, "00-after-setup"); err != nil {
		t.Fatalf("capture post-setup heap profile: %v", err)
	}
	cycle := uint64(0)
	leader := cluster.leaderForSpace(ctx, t, fixtures[0].id.String())
	idleBefore := config.IdleWindow / 2
	idleAfter := config.IdleWindow - idleBefore
	if err := mycel483RunSemanticIdleWindow(ctx, "semantic-idle-before-work", idleBefore, config.SampleInterval, cluster, leader, fixtures, history, encoder); err != nil {
		t.Fatalf("semantic idle pre-work window: %v", err)
	}
	if err := mycel483RunSemanticWindow(ctx, "semantic-before-restart", config.Window, config.SampleInterval, config.SemanticWorkInterval, cluster, leader, fixtures, history, encoder, cycleEncoder, &cycle); err != nil {
		t.Fatalf("semantic pre-restart window: %v", err)
	}
	if err := mycel483WriteHeapProfile(artifactRoot, "01-after-semantic-before-restart"); err != nil {
		t.Fatalf("capture pre-restart active heap profile: %v", err)
	}
	if err := cluster.nodes[leader].semantic.Stop(ctx); err != nil {
		t.Fatalf("stop semantic maintenance before snapshot and isolated automation phase: %v", err)
	}
	if snapshotProfile {
		explicitSnapshotIndex, err = mycel483CreatePartitionSnapshots(ctx, cluster, consensus.PartitionGroupID(0))
		if err != nil {
			t.Fatalf("create explicit partition snapshots: %v", err)
		}
		if err := mycel483WriteHeapProfile(artifactRoot, "01a-after-explicit-snapshot"); err != nil {
			t.Fatalf("capture post-snapshot heap profile: %v", err)
		}
	}
	if mycel483SnapshotPolicyEnabled(cluster.snapshotPolicy) {
		if err := mycel483WaitForAutomaticSnapshots(ctx, cluster, cluster.snapshotPolicy); err != nil {
			t.Fatalf("automatic snapshots before restart: %v", err)
		}
	}
	preRestartSnapshots := mycel483CaptureSnapshotIndexes(cluster)
	preRestartCompactions := mycel483CompactionCounts(t, cluster)
	if err := mycel483RunAutomationWindow(ctx, "automation-history-before-restart", config.AutomationWindow/2, config.SampleInterval, config.AutomationScanInterval, cluster, fixtures, history, encoder); err != nil {
		t.Fatalf("automation-history pre-restart window: %v", err)
	}

	cluster.restart(ctx, t)
	for nodeID, node := range cluster.nodes {
		node.semantic.EnableExperimentalRaftNetworking(nodeID, nil, backend.Client{})
	}
	cluster.waitForLeaders(ctx, t)
	mycel483AssertFixtureReplicated(t, ctx, cluster, fixtures, endpointID, modelID, capabilityID)
	mycel483AssertCompactionJournalDurable(t, cluster, preRestartCompactions)
	if mycel483SnapshotPolicyEnabled(cluster.snapshotPolicy) {
		if err := mycel483AssertSnapshotIndexesNotRegressed(cluster, preRestartSnapshots); err != nil {
			t.Fatalf("automatic snapshots were not durable across restart: %v", err)
		}
	}
	if snapshotProfile {
		if err := mycel483AssertPartitionSnapshotIndexes(cluster, consensus.PartitionGroupID(0), explicitSnapshotIndex); err != nil {
			t.Fatalf("verify partition snapshot after restart: %v", err)
		}
		if err := mycel483WriteHeapProfile(artifactRoot, "01b-after-snapshot-restart"); err != nil {
			t.Fatalf("capture post-snapshot-restart heap profile: %v", err)
		}
	}
	leader = mycel483StartLeaderMaintenance(t, ctx, cluster, fixtures[0].id.String())
	postRestartFirst := config.Window / 2
	postRestartSecond := config.Window - postRestartFirst
	if err := mycel483RunSemanticWindow(ctx, "semantic-after-restart-before-failover", postRestartFirst, config.SampleInterval, config.SemanticWorkInterval, cluster, leader, fixtures, history, encoder, cycleEncoder, &cycle); err != nil {
		t.Fatalf("semantic post-restart/pre-failover window: %v", err)
	}
	if err := mycel483WriteHeapProfile(artifactRoot, "02-after-restart-before-failover"); err != nil {
		t.Fatalf("capture post-restart heap profile: %v", err)
	}
	preFailoverCompactions := mycel483CompactionCounts(t, cluster)
	if err := cluster.nodes[leader].semantic.Stop(ctx); err != nil {
		t.Fatalf("stop semantic maintenance before failover: %v", err)
	}
	target := leader%consensus.NodeID(len(cluster.peers)) + 1
	cluster.promoteGroup(ctx, t, consensus.PartitionGroupID(0), target)
	leader = cluster.leaderForSpace(ctx, t, fixtures[0].id.String())
	if leader != target {
		t.Fatalf("partition leader after failover=%d, want promoted node %d", leader, target)
	}
	mycel483AssertCompactionJournalDurable(t, cluster, preFailoverCompactions)
	leader = mycel483StartLeaderMaintenance(t, ctx, cluster, fixtures[0].id.String())
	if err := mycel483RunSemanticWindow(ctx, "semantic-after-failover", postRestartSecond, config.SampleInterval, config.SemanticWorkInterval, cluster, leader, fixtures, history, encoder, cycleEncoder, &cycle); err != nil {
		t.Fatalf("semantic post-failover window: %v", err)
	}
	if err := mycel483WriteHeapProfile(artifactRoot, "03-after-failover-active"); err != nil {
		t.Fatalf("capture post-failover active heap profile: %v", err)
	}
	if err := mycel483RunSemanticIdleWindow(ctx, "semantic-idle-after-failover", idleAfter, config.SampleInterval, cluster, leader, fixtures, history, encoder); err != nil {
		t.Fatalf("semantic idle post-failover window: %v", err)
	}
	if err := mycel483WriteHeapProfile(artifactRoot, "04-after-final-semantic-idle"); err != nil {
		t.Fatalf("capture final semantic idle heap profile: %v", err)
	}
	if err := cluster.nodes[leader].semantic.Stop(ctx); err != nil {
		t.Fatalf("stop semantic maintenance before final automation phase: %v", err)
	}
	if err := mycel483RunAutomationWindow(ctx, "automation-history-after-restart-failover", config.AutomationWindow-config.AutomationWindow/2, config.SampleInterval, config.AutomationScanInterval, cluster, fixtures, history, encoder); err != nil {
		t.Fatalf("automation-history post-restart window: %v", err)
	}
	if mycel483SnapshotPolicyEnabled(cluster.snapshotPolicy) {
		if err := mycel483WaitForAutomaticSnapshots(ctx, cluster, cluster.snapshotPolicy); err != nil {
			t.Fatalf("automatic snapshots after restart and failover: %v", err)
		}
	}
	if calls := noCall.calls.Load(); calls != 0 {
		t.Fatalf("long soak reached local no-call inference fixture %d times; want zero", calls)
	}
	if err := samplesFile.Sync(); err != nil {
		t.Fatalf("sync soak samples: %v", err)
	}
	if err := cyclesFile.Sync(); err != nil {
		t.Fatalf("sync semantic workload timing artifact: %v", err)
	}
	if err := mycel483WriteHeapProfile(artifactRoot, "05-final"); err != nil {
		t.Fatalf("capture final heap profile: %v", err)
	}
	summary := map[string]any{
		"window":                         config.Window.String(),
		"idle_window":                    config.IdleWindow.String(),
		"automation_window":              config.AutomationWindow.String(),
		"sample_interval":                config.SampleInterval.String(),
		"maintenance_interval":           config.MaintenanceInterval.String(),
		"semantic_work_interval":         config.SemanticWorkInterval.String(),
		"automation_scan_interval":       config.AutomationScanInterval.String(),
		"automation_history_per_space":   config.AutomationHistoryPerSpace,
		"automation_state_replicated":    false,
		"automation_phase_terminal_only": true,
		"provider_calls":                 noCall.calls.Load(),
		"semantic_leader_after_failover": leader,
		"explicit_snapshot_profile":      snapshotProfile,
		"explicit_snapshot_index":        explicitSnapshotIndex,
		"automatic_snapshot_policy":      cluster.snapshotPolicy,
	}
	summaryBytes, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		t.Fatalf("encode soak summary: %v", err)
	}
	if err := os.WriteFile(filepath.Join(artifactRoot, "summary.json"), append(summaryBytes, '\n'), 0o600); err != nil {
		t.Fatalf("write soak summary: %v", err)
	}
	t.Logf("sanitized local soak artifacts: %s", artifactRoot)
}

func mycel483CreatePartitionSnapshots(ctx context.Context, cluster *phaseDIntegrationCluster, groupID consensus.GroupID) (uint64, error) {
	var targetIndex uint64
	var targetTerm uint64
	var targetLeader consensus.NodeID
	if err := consensus.WaitUntil(ctx, 25*time.Millisecond, func() bool {
		targetIndex = 0
		targetTerm = 0
		targetLeader = 0
		for _, node := range cluster.nodes {
			if node == nil || node.groups == nil {
				return false
			}
			found := false
			for _, status := range node.groups.Status() {
				if status.GroupID != groupID {
					continue
				}
				found = true
				if status.ApplyFailure || status.Leader == 0 || status.CommitIndex == 0 || status.CommitIndex != status.AppliedIndex {
					return false
				}
				if targetIndex == 0 {
					targetIndex, targetTerm, targetLeader = status.AppliedIndex, status.Term, status.Leader
					continue
				}
				if status.AppliedIndex != targetIndex || status.Term != targetTerm || status.Leader != targetLeader {
					return false
				}
			}
			if !found {
				return false
			}
		}
		return targetIndex > 0
	}); err != nil {
		return 0, fmt.Errorf("wait for all replicas to apply the same snapshot boundary: %w", err)
	}
	for nodeID, node := range cluster.nodes {
		group, ok := node.groups.Group(groupID)
		if !ok || group == nil {
			return 0, fmt.Errorf("node %d has no Raft group %s", nodeID, groupID)
		}
		snapshotIndex, err := group.CreateSnapshot(targetIndex, true)
		if err != nil {
			return 0, fmt.Errorf("create local snapshot on node %d group %s: %w", nodeID, groupID, err)
		}
		if snapshotIndex != targetIndex {
			return 0, fmt.Errorf("node %d snapshot index=%d, want shared applied index %d", nodeID, snapshotIndex, targetIndex)
		}
	}
	if err := mycel483AssertPartitionSnapshotIndexes(cluster, groupID, targetIndex); err != nil {
		return 0, err
	}
	return targetIndex, nil
}

func mycel483AssertPartitionSnapshotIndexes(cluster *phaseDIntegrationCluster, groupID consensus.GroupID, want uint64) error {
	if want == 0 {
		return fmt.Errorf("expected snapshot index must be nonzero")
	}
	for nodeID, node := range cluster.nodes {
		if node == nil || node.groups == nil {
			return fmt.Errorf("node %d is not running", nodeID)
		}
		found := false
		for _, status := range node.groups.Status() {
			if status.GroupID != groupID {
				continue
			}
			found = true
			if status.SnapshotIndex < want {
				return fmt.Errorf("node %d group %s snapshot index=%d, want at least %d", nodeID, groupID, status.SnapshotIndex, want)
			}
		}
		if !found {
			return fmt.Errorf("node %d group %s not found", nodeID, groupID)
		}
	}
	return nil
}

func mycel483SnapshotPolicyEnabled(policy consensus.SnapshotPolicy) bool {
	return policy.SnapshotEntries > 0 || policy.SnapshotInterval > 0 || policy.MaxLogBytes > 0
}

func mycel483WaitForAutomaticSnapshots(ctx context.Context, cluster *phaseDIntegrationCluster, policy consensus.SnapshotPolicy) error {
	var last string
	err := consensus.WaitUntil(ctx, 25*time.Millisecond, func() bool {
		last = ""
		activeGroups := 0
		for nodeID, node := range cluster.nodes {
			if node == nil || node.groups == nil {
				last = fmt.Sprintf("node %d is not running", nodeID)
				return false
			}
			for _, status := range node.groups.Status() {
				if status.AppliedIndex == 0 {
					continue
				}
				activeGroups++
				if status.ApplyFailure {
					last = fmt.Sprintf("node %d group %s reports apply failure", nodeID, status.GroupID)
					return false
				}
				if status.SnapshotIndex == 0 {
					last = fmt.Sprintf("node %d group %s has applied index %d but no automatic snapshot", nodeID, status.GroupID, status.AppliedIndex)
					return false
				}
				if status.SnapshotIndex > status.AppliedIndex || status.SnapshotIndex > status.LastIndex {
					last = fmt.Sprintf("node %d group %s snapshot=%d applied=%d last=%d", nodeID, status.GroupID, status.SnapshotIndex, status.AppliedIndex, status.LastIndex)
					return false
				}
				if policy.SnapshotEntries > 0 && status.AppliedIndex-status.SnapshotIndex > 2*policy.SnapshotEntries {
					last = fmt.Sprintf("node %d group %s has %d applied entries after snapshot, threshold=%d", nodeID, status.GroupID, status.AppliedIndex-status.SnapshotIndex, policy.SnapshotEntries)
					return false
				}
				logBytes, err := mycel483RaftRetainedLogBytes(node.dataDir, status.GroupID)
				if err != nil {
					last = fmt.Sprintf("node %d group %s retained-log stat failed: %v", nodeID, status.GroupID, err)
					return false
				}
				if policy.MaxLogBytes > 0 && logBytes > 4*policy.MaxLogBytes {
					last = fmt.Sprintf("node %d group %s retained log is %d bytes, more than 4x trigger %d", nodeID, status.GroupID, logBytes, policy.MaxLogBytes)
					return false
				}
			}
		}
		return activeGroups > 0
	})
	if err != nil {
		if last == "" {
			last = "no active groups were observed"
		}
		return fmt.Errorf("wait for automatic snapshot progress: %w (%s)", err, last)
	}
	return nil
}

func mycel483CaptureSnapshotIndexes(cluster *phaseDIntegrationCluster) map[consensus.NodeID]map[consensus.GroupID]uint64 {
	out := make(map[consensus.NodeID]map[consensus.GroupID]uint64, len(cluster.nodes))
	for nodeID, node := range cluster.nodes {
		out[nodeID] = make(map[consensus.GroupID]uint64)
		if node == nil || node.groups == nil {
			continue
		}
		for _, status := range node.groups.Status() {
			out[nodeID][status.GroupID] = status.SnapshotIndex
		}
	}
	return out
}

func mycel483AssertSnapshotIndexesNotRegressed(cluster *phaseDIntegrationCluster, before map[consensus.NodeID]map[consensus.GroupID]uint64) error {
	current := mycel483CaptureSnapshotIndexes(cluster)
	for nodeID, groups := range before {
		for groupID, snapshotIndex := range groups {
			if snapshotIndex == 0 {
				continue
			}
			currentIndex, ok := current[nodeID][groupID]
			if !ok {
				return fmt.Errorf("node %d group %s disappeared after restart", nodeID, groupID)
			}
			if currentIndex < snapshotIndex {
				return fmt.Errorf("node %d group %s snapshot index regressed from %d to %d", nodeID, groupID, snapshotIndex, currentIndex)
			}
		}
	}
	return nil
}

func mycel483RaftRetainedLogBytes(dataDir string, groupID consensus.GroupID) (int64, error) {
	root := filepath.Join(dataDir, "meta", "raft", string(groupID))
	for _, name := range []string{"entries.log", "entries.pb"} {
		path := filepath.Join(root, name)
		info, err := os.Stat(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if info.IsDir() {
			return 0, fmt.Errorf("%s is a directory", path)
		}
		return info.Size(), nil
	}
	return 0, nil
}

func mycel483CompactionCounts(t *testing.T, cluster *phaseDIntegrationCluster) map[consensus.NodeID]int {
	t.Helper()
	counts := make(map[consensus.NodeID]int, len(cluster.nodes))
	for nodeID, node := range cluster.nodes {
		_, _, compactCommands, _, err := mycel483JournalStats(filepath.Join(node.dataDir, "meta", "semantic", "raft-applied-commands-000001.ksem"))
		if err != nil {
			t.Fatalf("read node %d semantic compaction journal: %v", nodeID, err)
		}
		if compactCommands == 0 {
			t.Fatalf("node %d has no committed history.compact journal records", nodeID)
		}
		counts[nodeID] = compactCommands
	}
	return counts
}

func mycel483AssertCompactionJournalDurable(t *testing.T, cluster *phaseDIntegrationCluster, before map[consensus.NodeID]int) {
	t.Helper()
	for nodeID, node := range cluster.nodes {
		_, _, after, _, err := mycel483JournalStats(filepath.Join(node.dataDir, "meta", "semantic", "raft-applied-commands-000001.ksem"))
		if err != nil {
			t.Fatalf("read node %d semantic compaction journal after restart/failover: %v", nodeID, err)
		}
		if after < before[nodeID] {
			t.Fatalf("node %d history.compact journal count after recovery=%d, below prior durable count %d", nodeID, after, before[nodeID])
		}
	}
}

func mycel483AssertFixtureReplicated(t *testing.T, ctx context.Context, cluster *phaseDIntegrationCluster, fixtures []mycel483SpaceFixture, endpointID semanticmodel.ModelEndpointID, modelID semanticmodel.InferenceModelID, capabilityID semanticmodel.ModelEndpointCapabilityID) {
	t.Helper()
	for _, node := range cluster.nodes {
		if err := mycel483CheckGlobalFixture(ctx, node.semantic, endpointID, modelID, capabilityID); err != nil {
			t.Fatalf("node %d global AI fixture after restart: %v", node.id, err)
		}
		for _, fixture := range fixtures {
			if err := mycel483CheckProfileFixture(ctx, node.dataDir, fixture.id, fixture.domainID, fixture.profile.ID, endpointID, modelID, capabilityID); err != nil {
				t.Fatalf("node %d space %s AI fixture after restart: %v", node.id, fixture.id, err)
			}
		}
	}
}

func mycel483RunSemanticIdleWindow(ctx context.Context, phase string, duration, sampleInterval time.Duration, cluster *phaseDIntegrationCluster, leader consensus.NodeID, fixtures []mycel483SpaceFixture, history *mycel483AutomationHistory, encoder *json.Encoder) error {
	if duration <= 0 {
		return nil
	}
	module := cluster.nodes[leader].semantic
	progress := mycel483NewMaintenanceProgress(sampleInterval)
	journalPath := filepath.Join(cluster.nodes[leader].dataDir, "meta", "semantic", "raft-applied-commands-000001.ksem")
	_, _, beforeCompactions, beforeWorkClaims, err := mycel483JournalStats(journalPath)
	if err != nil {
		return fmt.Errorf("read compaction/work-claim counts before idle phase: %w", err)
	}
	if err := progress.Assert(module, leader); err != nil {
		return err
	}
	if err := mycel483WriteSoakSample(phase, cluster, fixtures, history, encoder); err != nil {
		return err
	}
	deadline := time.NewTimer(duration)
	defer deadline.Stop()
	ticker := time.NewTicker(sampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			if err := progress.Assert(module, leader); err != nil {
				return err
			}
			_, _, afterCompactions, afterWorkClaims, err := mycel483JournalStats(journalPath)
			if err != nil {
				return fmt.Errorf("read compaction/work-claim counts after idle phase: %w", err)
			}
			if afterCompactions != beforeCompactions {
				return fmt.Errorf("idle phase added history.compact commands: before=%d after=%d", beforeCompactions, afterCompactions)
			}
			if afterWorkClaims != beforeWorkClaims {
				return fmt.Errorf("idle phase added empty work.claim commands: before=%d after=%d", beforeWorkClaims, afterWorkClaims)
			}
			return mycel483WriteSoakSample(phase, cluster, fixtures, history, encoder)
		case <-ticker.C:
			if err := progress.Assert(module, leader); err != nil {
				return err
			}
			if err := mycel483WriteSoakSample(phase, cluster, fixtures, history, encoder); err != nil {
				return err
			}
		}
	}
}

type mycel483SemanticMutationTiming struct {
	SpaceIndex        int     `json:"space_index"`
	Operation         string  `json:"operation"`
	Attempts          int     `json:"attempts"`
	LeaderNode        int     `json:"leader_node,omitempty"`
	LeaderWaitMillis  float64 `json:"leader_wait_ms"`
	ManagerOpenMillis float64 `json:"manager_open_ms"`
	MutationMillis    float64 `json:"mutation_ms"`
	TotalMillis       float64 `json:"total_ms"`
	Result            string  `json:"result"`
}

type mycel483SemanticCycleTiming struct {
	Cycle         uint64                           `json:"cycle"`
	StartedAt     time.Time                        `json:"started_at"`
	ElapsedMillis float64                          `json:"elapsed_ms"`
	Status        string                           `json:"status"`
	Operations    []mycel483SemanticMutationTiming `json:"operations"`
}

func mycel483RunSemanticWindow(ctx context.Context, phase string, duration, sampleInterval, workInterval time.Duration, cluster *phaseDIntegrationCluster, leader consensus.NodeID, fixtures []mycel483SpaceFixture, history *mycel483AutomationHistory, encoder, cycleEncoder *json.Encoder, cycle *uint64) error {
	if duration <= 0 {
		return nil
	}
	progress := mycel483NewMaintenanceProgress(sampleInterval)
	if err := mycel483WriteSoakSample(phase, cluster, fixtures, history, encoder); err != nil {
		return err
	}
	cycleTiming := mycel483SemanticCycleTiming{}
	cycleErr := mycel483RunSemanticWorkloadCycle(ctx, cluster, filepath.Join(cluster.nodes[leader].dataDir, "meta", "semantic", "raft-applied-commands-000001.ksem"), fixtures, cycle, &cycleTiming)
	if err := cycleEncoder.Encode(cycleTiming); err != nil {
		return fmt.Errorf("write semantic workload timing: %w", err)
	}
	if cycleErr != nil {
		return cycleErr
	}
	if err := progress.Assert(cluster.nodes[leader].semantic, leader); err != nil {
		return err
	}
	deadline := time.NewTimer(duration)
	defer deadline.Stop()
	sampleTicker := time.NewTicker(sampleInterval)
	defer sampleTicker.Stop()
	workTicker := time.NewTicker(workInterval)
	defer workTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			if err := progress.Assert(cluster.nodes[leader].semantic, leader); err != nil {
				return err
			}
			return mycel483WriteSoakSample(phase, cluster, fixtures, history, encoder)
		case <-sampleTicker.C:
			if err := progress.Assert(cluster.nodes[leader].semantic, leader); err != nil {
				return err
			}
			if err := mycel483WriteSoakSample(phase, cluster, fixtures, history, encoder); err != nil {
				return err
			}
		case <-workTicker.C:
			cycleTiming := mycel483SemanticCycleTiming{}
			cycleErr := mycel483RunSemanticWorkloadCycle(ctx, cluster, filepath.Join(cluster.nodes[leader].dataDir, "meta", "semantic", "raft-applied-commands-000001.ksem"), fixtures, cycle, &cycleTiming)
			if err := cycleEncoder.Encode(cycleTiming); err != nil {
				return fmt.Errorf("write semantic workload timing: %w", err)
			}
			if cycleErr != nil {
				return cycleErr
			}
			if err := progress.Assert(cluster.nodes[leader].semantic, leader); err != nil {
				return err
			}
		}
	}
}

func mycel483AssertMaintenanceHealthy(module *semanticservice.Module, leader consensus.NodeID) error {
	stats := module.MaintenanceStats()
	if !module.MaintenanceRunning() {
		return fmt.Errorf("semantic maintenance stopped on Raft leader %d", leader)
	}
	if stats.LastAnalyzerError != "" || stats.LastWorkerError != "" {
		return fmt.Errorf("semantic maintenance errors on Raft leader %d: analyzer=%q worker=%q", leader, stats.LastAnalyzerError, stats.LastWorkerError)
	}
	if stats.AnalyzerRuns == 0 || stats.WorkerRuns == 0 || stats.LastAnalyzerAt.IsZero() || stats.LastWorkerSuccessAt.IsZero() {
		return fmt.Errorf("semantic maintenance has not completed healthy analyzer/worker runs on Raft leader %d: analyzer_runs=%d worker_runs=%d last_analyzer=%s last_worker_success=%s", leader, stats.AnalyzerRuns, stats.WorkerRuns, stats.LastAnalyzerAt, stats.LastWorkerSuccessAt)
	}
	return nil
}

type mycel483MaintenanceProgress struct {
	staleAfter             time.Duration
	analyzerRuns           int
	workerRuns             int
	lastAnalyzerProgressAt time.Time
	lastWorkerProgressAt   time.Time
}

func mycel483NewMaintenanceProgress(sampleInterval time.Duration) *mycel483MaintenanceProgress {
	staleAfter := 2 * sampleInterval
	if staleAfter < 30*time.Second {
		staleAfter = 30 * time.Second
	}
	return &mycel483MaintenanceProgress{staleAfter: staleAfter}
}

func (p *mycel483MaintenanceProgress) Assert(module *semanticservice.Module, leader consensus.NodeID) error {
	if err := mycel483AssertMaintenanceHealthy(module, leader); err != nil {
		return err
	}
	stats := module.MaintenanceStats()
	now := time.Now()
	if p.analyzerRuns == 0 || stats.AnalyzerRuns != p.analyzerRuns {
		p.analyzerRuns = stats.AnalyzerRuns
		p.lastAnalyzerProgressAt = now
	}
	if p.workerRuns == 0 || stats.WorkerRuns != p.workerRuns {
		p.workerRuns = stats.WorkerRuns
		p.lastWorkerProgressAt = now
	}
	if now.Sub(p.lastAnalyzerProgressAt) > p.staleAfter || now.Sub(p.lastWorkerProgressAt) > p.staleAfter {
		return fmt.Errorf("semantic maintenance run counters stopped advancing on Raft leader %d: analyzer_runs=%d worker_runs=%d stale_after=%s", leader, stats.AnalyzerRuns, stats.WorkerRuns, p.staleAfter)
	}
	return nil
}

func mycel483RunSemanticWorkloadCycle(ctx context.Context, cluster *phaseDIntegrationCluster, journalPath string, fixtures []mycel483SpaceFixture, cycle *uint64, timing *mycel483SemanticCycleTiming) (err error) {
	started := time.Now()
	(*cycle)++
	timing.Cycle = *cycle
	timing.StartedAt = started.UTC()
	timing.Status = "running"
	timing.Operations = make([]mycel483SemanticMutationTiming, 0, len(fixtures)*4)
	defer func() {
		timing.ElapsedMillis = float64(time.Since(started).Microseconds()) / 1000
		if err != nil {
			timing.Status = status.Code(err).String()
		} else {
			timing.Status = "ok"
		}
	}()
	workCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	_, _, beforeCompactions, _, err := mycel483JournalStats(journalPath)
	if err != nil {
		return fmt.Errorf("read semantic compaction command count before workload: %w", err)
	}
	for fixtureIndex, fixture := range fixtures {
		domainID := graphmodel.DomainID(fixture.domainID)
		for offset := uint64(1); offset <= 2; offset++ {
			revision := *cycle*2 + offset
			event := semanticmodel.GraphDirtyEvent{TxnID: uuid.New(), SpaceID: fixture.id, DomainIDs: []graphmodel.DomainID{domainID}, GraphRevision: revision, CommittedAt: time.Now().UTC()}
			if err := mycel483WithSemanticLeader(workCtx, cluster, fixture.id, timing, fixtureIndex, fmt.Sprintf("append semantic event revision %d", revision), func(manager storesemantic.MaintenanceManager) error {
				_, err := manager.AppendGraphDirtyEvent(workCtx, event)
				return err
			}); err != nil {
				return fmt.Errorf("append semantic event for space %s revision %d: %w", fixture.id, revision, err)
			}
		}
		now := time.Now().UTC()
		completedAt := now
		item := semanticmodel.SemanticDirtyWorkItem{ID: uuid.New(), SpaceID: fixture.id, DomainID: domainID, SemanticRuleID: semanticmodel.SemanticRuleID(uuid.UUID(fixture.profile.ID)), EmbeddingBindingKey: "soak-no-call", TargetNodeID: graphmodel.NodeID(uuid.New()), Reason: "resource-growth-soak-terminal-work", Action: semanticmodel.SemanticDirtyWorkActionRefresh, Status: semanticmodel.SemanticDirtyWorkStatusComplete, CreatedAt: now, UpdatedAt: now, CompletedAt: &completedAt}
		if err := mycel483WithSemanticLeader(workCtx, cluster, fixture.id, timing, fixtureIndex, "append terminal semantic work", func(manager storesemantic.MaintenanceManager) error {
			_, err := manager.UpsertDirtyWorkItem(workCtx, item)
			return err
		}); err != nil {
			return fmt.Errorf("append terminal semantic work for space %s: %w", fixture.id, err)
		}
		if err := mycel483WithSemanticLeader(workCtx, cluster, fixture.id, timing, fixtureIndex, "compact semantic history", func(manager storesemantic.MaintenanceManager) error {
			return manager.CompactHistory(workCtx, storesemantic.CompactHistoryInput{MaxRetainedEvents: 16, MaxRetainedCompletedWork: 0})
		}); err != nil {
			return fmt.Errorf("compact semantic history for space %s: %w", fixture.id, err)
		}
	}
	_, _, afterCompactions, _, err := mycel483JournalStats(journalPath)
	if err != nil {
		return fmt.Errorf("read semantic compaction command count after workload: %w", err)
	}
	if afterCompactions <= beforeCompactions {
		return fmt.Errorf("semantic workload cycle committed no history.compact commands (before=%d after=%d)", beforeCompactions, afterCompactions)
	}
	return nil
}

// mycel483WithSemanticLeader waits for a stable partition leader and retries
// only the semantic service's explicit pre-proposal no-leader rejection. The
// mutation callback is invoked with the same stable IDs on each retry, so a
// future ambiguous-proposal error is not silently retried.
func mycel483WithSemanticLeader(ctx context.Context, cluster *phaseDIntegrationCluster, spaceID spacemodel.SpaceID, cycle *mycel483SemanticCycleTiming, spaceIndex int, operation string, mutate func(storesemantic.MaintenanceManager) error) error {
	started := time.Now()
	var leaderWait, managerOpen, mutation time.Duration
	var lastNoLeader error
	var lastLeader consensus.NodeID
	var attempts int
	record := func(result string) {
		cycle.Operations = append(cycle.Operations, mycel483SemanticMutationTiming{
			SpaceIndex:        spaceIndex,
			Operation:         operation,
			Attempts:          attempts,
			LeaderNode:        int(lastLeader),
			LeaderWaitMillis:  float64(leaderWait.Microseconds()) / 1000,
			ManagerOpenMillis: float64(managerOpen.Microseconds()) / 1000,
			MutationMillis:    float64(mutation.Microseconds()) / 1000,
			TotalMillis:       float64(time.Since(started).Microseconds()) / 1000,
			Result:            result,
		})
	}
	for attempt := 1; attempt <= 5; attempt++ {
		attempts = attempt
		waitStarted := time.Now()
		leader, err := mycel483WaitForStablePartitionLeader(ctx, cluster, 0)
		leaderWait += time.Since(waitStarted)
		if err != nil {
			record(status.Code(err).String())
			return fmt.Errorf("%s: %w", operation, err)
		}
		lastLeader = leader
		managerStarted := time.Now()
		manager, err := cluster.nodes[leader].semantic.MaintenanceManager(ctx, spaceID)
		managerOpen += time.Since(managerStarted)
		if err != nil {
			if mycel483IsNoLeaderPreProposal(err) {
				lastNoLeader = err
				continue
			}
			record(status.Code(err).String())
			return fmt.Errorf("%s on node %d: %w; raft=%s", operation, leader, err, mycel483RaftStatusSummary(cluster))
		}
		mutationStarted := time.Now()
		err = mutate(manager)
		mutation += time.Since(mutationStarted)
		if err != nil {
			if mycel483IsNoLeaderPreProposal(err) {
				lastNoLeader = err
				continue
			}
			record(status.Code(err).String())
			return fmt.Errorf("%s on node %d: %w; raft=%s", operation, leader, err, mycel483RaftStatusSummary(cluster))
		}
		record("ok")
		return nil
	}
	record("no_leader_after_5_safe_retries")
	return fmt.Errorf("%s: no leader after 5 safe pre-proposal retries: %w; raft=%s", operation, lastNoLeader, mycel483RaftStatusSummary(cluster))
}

func mycel483IsNoLeaderPreProposal(err error) bool {
	return status.Code(err) == codes.Unavailable && strings.Contains(status.Convert(err).Message(), "has no leader")
}

func mycel483WaitForStablePartitionLeader(ctx context.Context, cluster *phaseDIntegrationCluster, partitionID uint32) (consensus.NodeID, error) {
	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	var stableLeader consensus.NodeID
	var stableTerm uint64
	stableSamples := 0
	for {
		leader, term, ok := mycel483ObservedPartitionLeader(cluster, partitionID)
		if ok {
			if leader == stableLeader && term == stableTerm {
				stableSamples++
			} else {
				stableLeader, stableTerm, stableSamples = leader, term, 1
			}
			if stableSamples >= 3 {
				return leader, nil
			}
		} else {
			stableLeader, stableTerm, stableSamples = 0, 0, 0
		}
		select {
		case <-waitCtx.Done():
			return 0, fmt.Errorf("partition %d leader did not stabilize: %w; raft=%s", partitionID, waitCtx.Err(), mycel483RaftStatusSummary(cluster))
		case <-ticker.C:
		}
	}
}

func mycel483ObservedPartitionLeader(cluster *phaseDIntegrationCluster, partitionID uint32) (consensus.NodeID, uint64, bool) {
	var leader consensus.NodeID
	var term uint64
	for _, node := range cluster.nodes {
		if node.groups == nil {
			return 0, 0, false
		}
		group, ok := node.groups.Group(consensus.PartitionGroupID(partitionID))
		if !ok || group == nil {
			return 0, 0, false
		}
		currentLeader := group.Leader()
		currentTerm, _, _ := group.Progress()
		if currentLeader == 0 {
			return 0, 0, false
		}
		if leader == 0 {
			leader, term = currentLeader, currentTerm
			continue
		}
		if leader != currentLeader || term != currentTerm {
			return 0, 0, false
		}
	}
	return leader, term, leader != 0
}

func mycel483RaftStatusSummary(cluster *phaseDIntegrationCluster) string {
	statuses := make([]mycel483RaftGroupSample, 0)
	for _, node := range cluster.nodes {
		if node.groups == nil {
			continue
		}
		samples, err := mycel483RaftGroupSamples(node)
		if err != nil {
			return fmt.Sprintf("collect raft status: %v", err)
		}
		statuses = append(statuses, samples...)
	}
	sort.Slice(statuses, func(i, j int) bool {
		if statuses[i].NodeID != statuses[j].NodeID {
			return statuses[i].NodeID < statuses[j].NodeID
		}
		return statuses[i].GroupID < statuses[j].GroupID
	})
	encoded, err := json.Marshal(statuses)
	if err != nil {
		return fmt.Sprintf("encode raft status: %v", err)
	}
	return string(encoded)
}

type mycel483AutomationHistory struct {
	stores    map[consensus.NodeID]*automationstorage.FileStore
	roots     map[consensus.NodeID]string
	listCalls map[consensus.NodeID]uint64
}

func mycel483SeedAutomationHistory(ctx context.Context, cluster *phaseDIntegrationCluster, fixtures []mycel483SpaceFixture, perSpace int) (*mycel483AutomationHistory, error) {
	history := &mycel483AutomationHistory{stores: map[consensus.NodeID]*automationstorage.FileStore{}, roots: map[consensus.NodeID]string{}, listCalls: map[consensus.NodeID]uint64{}}
	for nodeID, node := range cluster.nodes {
		root := filepath.Join(node.dataDir, "automation-soak-local-history")
		store := automationstorage.NewFileStore(root)
		history.stores[nodeID] = store
		history.roots[nodeID] = root
		for _, fixture := range fixtures {
			for index := 0; index < perSpace; index++ {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				createdAt := time.Now().UTC().Add(-time.Duration(perSpace-index) * time.Minute)
				invocation := model.Invocation{ID: fmt.Sprintf("soak-%03d-%06d", index, nodeID), DomainID: graphmodel.DomainID(fixture.domainID), SpaceID: fixture.id.String(), AutomationID: "terminal-history-fixture", AutomationVersion: 1, EventID: fmt.Sprintf("terminal-event-%03d-%06d", index, nodeID), ChangedElementID: fmt.Sprintf("terminal-node-%03d", index), ChangedElementKind: "node", EventType: "node.updated", Status: "succeeded", CreatedAt: createdAt, UpdatedAt: createdAt}
				if err := mycel483WriteTerminalInvocation(root, invocation); err != nil {
					return nil, fmt.Errorf("seed node %d domain %s terminal invocation %d: %w", nodeID, fixture.domainID, index, err)
				}
			}
		}
	}
	return history, nil
}

func mycel483WriteTerminalInvocation(root string, invocation model.Invocation) error {
	day := invocation.CreatedAt.Format("2006-01-02")
	path := filepath.Join(root, "invocations", invocation.DomainID.String(), day, invocation.ID+".json")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	data, err := json.Marshal(invocation)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o600)
}

func mycel483RunAutomationWindow(ctx context.Context, phase string, duration, sampleInterval, scanInterval time.Duration, cluster *phaseDIntegrationCluster, fixtures []mycel483SpaceFixture, history *mycel483AutomationHistory, encoder *json.Encoder) error {
	if duration <= 0 {
		return nil
	}
	if err := mycel483ScanTerminalAutomationHistory(ctx, history, fixtures); err != nil {
		return err
	}
	if err := mycel483WriteSoakSample(phase, cluster, fixtures, history, encoder); err != nil {
		return err
	}
	deadline := time.NewTimer(duration)
	defer deadline.Stop()
	sampleTicker := time.NewTicker(sampleInterval)
	defer sampleTicker.Stop()
	scanTicker := time.NewTicker(scanInterval)
	defer scanTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return mycel483WriteSoakSample(phase, cluster, fixtures, history, encoder)
		case <-sampleTicker.C:
			if err := mycel483WriteSoakSample(phase, cluster, fixtures, history, encoder); err != nil {
				return err
			}
		case <-scanTicker.C:
			if err := mycel483ScanTerminalAutomationHistory(ctx, history, fixtures); err != nil {
				return err
			}
		}
	}
}

func mycel483ScanTerminalAutomationHistory(ctx context.Context, history *mycel483AutomationHistory, fixtures []mycel483SpaceFixture) error {
	for nodeID, store := range history.stores {
		for _, fixture := range fixtures {
			for _, status := range []string{"pending", "running", "retryable"} {
				if _, err := store.ListInvocations(ctx, graphmodel.DomainID(fixture.domainID), automationstorage.InvocationFilter{Status: status, Limit: 100}); err != nil {
					return fmt.Errorf("scan node %d terminal history for domain %s: %w", nodeID, fixture.domainID, err)
				}
				history.listCalls[nodeID]++
			}
		}
	}
	return nil
}

type mycel483SoakSample struct {
	At                  time.Time                `json:"at"`
	Phase               string                   `json:"phase"`
	HeapAllocAfterGC    uint64                   `json:"heap_alloc_after_gc_bytes"`
	Goroutines          int                      `json:"goroutines"`
	OpenFileDescriptors int                      `json:"open_file_descriptors"`
	CPUUserSeconds      float64                  `json:"cpu_user_seconds"`
	CPUTotalSeconds     float64                  `json:"cpu_total_seconds"`
	Nodes               []mycel483SoakNodeSample `json:"nodes"`
}

type mycel483SoakNodeSample struct {
	NodeID                      consensus.NodeID          `json:"node_id"`
	RaftGroups                  []mycel483RaftGroupSample `json:"raft_groups"`
	SemanticMaintenanceRunning  bool                      `json:"semantic_maintenance_running"`
	SemanticAnalyzerRuns        int                       `json:"semantic_analyzer_runs"`
	SemanticWorkerRuns          int                       `json:"semantic_worker_runs"`
	SemanticLastAnalyzerError   string                    `json:"semantic_last_analyzer_error,omitempty"`
	SemanticLastWorkerError     string                    `json:"semantic_last_worker_error,omitempty"`
	SemanticLastAnalyzerAt      time.Time                 `json:"semantic_last_analyzer_at,omitempty"`
	SemanticLastWorkerSuccessAt time.Time                 `json:"semantic_last_worker_success_at,omitempty"`
	SpaceFiles                  int                       `json:"space_files"`
	SpaceBytes                  int64                     `json:"space_bytes"`
	Spaces                      []mycel483SpaceSample     `json:"spaces"`
	AppliedCommandStateBytes    int64                     `json:"applied_command_state_bytes"`
	AppliedCommandStateRecords  int                       `json:"applied_command_state_records"`
	HistoryCompactCommands      int                       `json:"history_compact_commands"`
	WorkClaimCommands           int                       `json:"work_claim_commands"`
	AutomationInvocationFiles   int                       `json:"automation_invocation_files"`
	AutomationHistoryScanCalls  uint64                    `json:"automation_history_scan_calls"`
}

type mycel483SpaceSample struct {
	Index int   `json:"index"`
	Files int   `json:"files"`
	Bytes int64 `json:"bytes"`
}

type mycel483RaftGroupSample struct {
	NodeID           consensus.NodeID  `json:"node_id"`
	GroupID          consensus.GroupID `json:"group_id"`
	Leader           consensus.NodeID  `json:"leader"`
	Term             uint64            `json:"term"`
	CommitIndex      uint64            `json:"commit_index"`
	AppliedIndex     uint64            `json:"applied_index"`
	LastIndex        uint64            `json:"last_index"`
	SnapshotIndex    uint64            `json:"snapshot_index"`
	RetainedLogBytes int64             `json:"retained_log_bytes"`
	ApplyFailure     bool              `json:"apply_failure"`
}

func mycel483RaftGroupSamples(node *phaseDIntegrationNode) ([]mycel483RaftGroupSample, error) {
	if node == nil || node.groups == nil {
		return nil, nil
	}
	statuses := node.groups.Status()
	out := make([]mycel483RaftGroupSample, 0, len(statuses))
	for _, status := range statuses {
		logBytes, err := mycel483RaftRetainedLogBytes(node.dataDir, status.GroupID)
		if err != nil {
			return nil, fmt.Errorf("stat group %s retained log: %w", status.GroupID, err)
		}
		out = append(out, mycel483RaftGroupSample{NodeID: status.NodeID, GroupID: status.GroupID, Leader: status.Leader, Term: status.Term, CommitIndex: status.CommitIndex, AppliedIndex: status.AppliedIndex, LastIndex: status.LastIndex, SnapshotIndex: status.SnapshotIndex, RetainedLogBytes: logBytes, ApplyFailure: status.ApplyFailure})
	}
	return out, nil
}

func mycel483WriteHeapProfile(artifactRoot, label string) error {
	path := filepath.Join(artifactRoot, "heap-"+label+".pprof")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	runtime.GC()
	if err := pprof.WriteHeapProfile(file); err != nil {
		return err
	}
	return file.Sync()
}

func mycel483WriteSoakSample(phase string, cluster *phaseDIntegrationCluster, fixtures []mycel483SpaceFixture, history *mycel483AutomationHistory, encoder *json.Encoder) error {
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	cpuUser, cpuTotal := mycel483CPUSeconds()
	fdCount, err := mycel483OpenFileDescriptorCount()
	if err != nil {
		return err
	}
	sample := mycel483SoakSample{At: time.Now().UTC(), Phase: phase, HeapAllocAfterGC: mem.HeapAlloc, Goroutines: runtime.NumGoroutine(), OpenFileDescriptors: fdCount, CPUUserSeconds: cpuUser, CPUTotalSeconds: cpuTotal, Nodes: make([]mycel483SoakNodeSample, 0, len(cluster.nodes))}
	for nodeID, node := range cluster.nodes {
		raftGroups, err := mycel483RaftGroupSamples(node)
		if err != nil {
			return fmt.Errorf("collect node %d Raft group samples: %w", nodeID, err)
		}
		current := mycel483SoakNodeSample{NodeID: nodeID, RaftGroups: raftGroups, AutomationHistoryScanCalls: history.listCalls[nodeID], Spaces: make([]mycel483SpaceSample, 0, len(fixtures))}
		if node.semantic != nil {
			stats := node.semantic.MaintenanceStats()
			current.SemanticMaintenanceRunning = node.semantic.MaintenanceRunning()
			current.SemanticAnalyzerRuns = stats.AnalyzerRuns
			current.SemanticWorkerRuns = stats.WorkerRuns
			current.SemanticLastAnalyzerError = stats.LastAnalyzerError
			current.SemanticLastWorkerError = stats.LastWorkerError
			current.SemanticLastAnalyzerAt = stats.LastAnalyzerAt
			current.SemanticLastWorkerSuccessAt = stats.LastWorkerSuccessAt
		}
		for index, fixture := range fixtures {
			files, size, err := mycel483TreeStats(filepath.Join(node.dataDir, "graphs", fixture.id.String()))
			if err != nil {
				return fmt.Errorf("stat node %d space %s: %w", nodeID, fixture.id, err)
			}
			current.SpaceFiles += files
			current.SpaceBytes += size
			current.Spaces = append(current.Spaces, mycel483SpaceSample{Index: index, Files: files, Bytes: size})
		}
		journalPath := filepath.Join(node.dataDir, "meta", "semantic", "raft-applied-commands-000001.ksem")
		journalBytes, journalRecords, compactCommands, workClaimCommands, err := mycel483JournalStats(journalPath)
		if err != nil {
			return fmt.Errorf("stat node %d semantic applied-command journal: %w", nodeID, err)
		}
		current.AppliedCommandStateBytes = journalBytes
		current.AppliedCommandStateRecords = journalRecords
		current.HistoryCompactCommands = compactCommands
		current.WorkClaimCommands = workClaimCommands
		current.AutomationInvocationFiles, _, err = mycel483TreeStats(filepath.Join(history.roots[nodeID], "invocations"))
		if err != nil {
			return fmt.Errorf("stat node %d local automation history: %w", nodeID, err)
		}
		sample.Nodes = append(sample.Nodes, current)
	}
	return encoder.Encode(sample)
}

func mycel483CPUSeconds() (user, total float64) {
	samples := []metrics.Sample{{Name: "/cpu/classes/user:cpu-seconds"}, {Name: "/cpu/classes/total:cpu-seconds"}}
	metrics.Read(samples)
	if samples[0].Value.Kind() == metrics.KindFloat64 {
		user = samples[0].Value.Float64()
	}
	if samples[1].Value.Kind() == metrics.KindFloat64 {
		total = samples[1].Value.Float64()
	}
	return user, total
}

func mycel483OpenFileDescriptorCount() (int, error) {
	var limit unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &limit); err != nil {
		return 0, fmt.Errorf("read open-file limit: %w", err)
	}
	if limit.Cur > 1<<20 {
		return 0, fmt.Errorf("open-file limit %d is too high for bounded descriptor sampling", limit.Cur)
	}
	open := 0
	for fd := uintptr(0); fd < uintptr(limit.Cur); fd++ {
		if _, err := unix.FcntlInt(fd, unix.F_GETFD, 0); err == nil {
			open++
		} else if !errors.Is(err, unix.EBADF) {
			return 0, fmt.Errorf("inspect file descriptor %d: %w", fd, err)
		}
	}
	return open, nil
}

func mycel483TreeStats(root string) (int, int64, error) {
	files := 0
	var total int64
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			if os.IsNotExist(walkErr) {
				return nil
			}
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if os.IsNotExist(err) {
			// A live projection may atomically replace this file after WalkDir
			// reads the directory entry but before Info stats it.
			return nil
		}
		if err != nil {
			return err
		}
		files++
		total += info.Size()
		return nil
	})
	return files, total, err
}

func mycel483JournalStats(path string) (int64, int, int, int, error) {
	logData, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return 0, 0, 0, 0, err
	}
	snapshotPath := filepath.Join(filepath.Dir(path), "raft-applied-commands.json")
	snapshotData, snapshotErr := os.ReadFile(snapshotPath)
	if snapshotErr != nil && !os.IsNotExist(snapshotErr) {
		return 0, 0, 0, 0, snapshotErr
	}
	ids := make(map[string]struct{})
	if len(snapshotData) != 0 {
		var snapshotIDs []string
		if err := json.Unmarshal(snapshotData, &snapshotIDs); err != nil {
			return 0, 0, 0, 0, fmt.Errorf("decode applied-command snapshot: %w", err)
		}
		for _, id := range snapshotIDs {
			if id = strings.TrimSpace(id); id != "" {
				ids[id] = struct{}{}
			}
		}
	}
	lines := bytes.Split(logData, []byte{'\n'})
	for index, line := range lines {
		if index == len(lines)-1 && len(line) > 0 {
			break
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var record struct {
			CommandID string `json:"command_id"`
		}
		if err := json.Unmarshal(line, &record); err != nil {
			return 0, 0, 0, 0, fmt.Errorf("decode applied-command journal record: %w", err)
		}
		if record.CommandID != "" {
			ids[record.CommandID] = struct{}{}
		}
	}
	compact, workClaims := 0, 0
	for id := range ids {
		if strings.Contains(id, "history.compact") {
			compact++
		}
		if strings.Contains(id, "-work.claim-") {
			workClaims++
		}
	}
	return int64(len(logData) + len(snapshotData)), len(ids), compact, workClaims, nil
}

func mycel483SoakArtifactRoot() (string, error) {
	if configured := strings.TrimSpace(os.Getenv("MYCEL_483_SOAK_ARTIFACT_ROOT")); configured != "" {
		root, err := filepath.Abs(configured)
		if err != nil {
			return "", err
		}
		tempRoot, err := filepath.Abs(os.TempDir())
		if err != nil {
			return "", err
		}
		relative, err := filepath.Rel(tempRoot, root)
		if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
			return "", fmt.Errorf("artifact root must remain under the system temporary directory")
		}
		if err := os.Mkdir(root, 0o700); err != nil {
			return "", err
		}
		return root, nil
	}
	return os.MkdirTemp(os.TempDir(), "mycel-483-soak-")
}
