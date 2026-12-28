package config

import (
	"encoding/base64"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/encryption"
)

func TestLoadFromEnvDefaults(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", "")
	t.Setenv("MYCELD_MODE", "")
	t.Setenv("MYCELD_LOG_LEVEL", "")
	t.Setenv("MYCELD_LOG_FORMAT", "")
	t.Setenv("MYCELD_LOG_MAX_BYTES", "")
	t.Setenv("MYCELD_LOG_MAX_FILES", "")
	t.Setenv("MYCELD_GRPC_ADDR", "")
	t.Setenv("MYCELD_BOOTSTRAP_ADMIN_USERNAME", "")
	t.Setenv("MYCELD_BOOTSTRAP_ADMIN_PASSWORD", "")
	t.Setenv("MYCELD_TLS_CERT_FILE", "")
	t.Setenv("MYCELD_TLS_KEY_FILE", "")
	t.Setenv("MYCELD_TLS_CLIENT_CA_FILE", "")
	t.Setenv("MYCELD_TLS_REQUIRE_CLIENT_CERT", "")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if filepath.Base(cfg.DataDir) != "mycel_data" {
		t.Fatalf("expected default data dir to end in mycel_data, got %q", cfg.DataDir)
	}
	if cfg.Mode != DefaultMode || cfg.LogLevel != DefaultLogLevel || cfg.LogFormat != DefaultLogFormat || cfg.LogMaxBytes != DefaultLogMaxBytes || cfg.LogMaxFiles != DefaultLogMaxFiles || cfg.GRPCAddr != DefaultGRPCAddr {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if !cfg.SemanticMaintenance.Enabled || cfg.SemanticMaintenance.DirtyCooldown != DefaultSemanticDirtyCooldown || cfg.SemanticMaintenance.WorkerCount != DefaultSemanticWorkerCount || cfg.SemanticMaintenance.MaxBatchSize != DefaultSemanticMaxBatchSize {
		t.Fatalf("unexpected semantic maintenance defaults: %+v", cfg.SemanticMaintenance)
	}
	if cfg.Backup.Enabled || cfg.Backup.Interval != DefaultBackupInterval || cfg.Backup.RetentionCount != DefaultBackupRetentionCount || cfg.Backup.Compression != DefaultBackupCompression || cfg.Backup.QuiesceDrainTimeout != DefaultBackupQuiesceDrainTimeout || cfg.Backup.BackupTimeout != DefaultBackupTimeout || cfg.Backup.RetryAfter != DefaultBackupRetryAfter || cfg.Backup.StatusHistoryLimit != DefaultBackupStatusHistoryLimit || cfg.Backup.AllowReadsDuringBackup {
		t.Fatalf("unexpected backup defaults: %+v", cfg.Backup)
	}
	if cfg.Blob.Backend != DefaultBlobBackend || cfg.Blob.S3Bucket != "" || cfg.Blob.S3ForcePathStyle {
		t.Fatalf("unexpected blob defaults: %+v", cfg.Blob)
	}
	if cfg.AccessTokenTTL != DefaultAccessTokenTTL {
		t.Fatalf("unexpected access token TTL default: %s", cfg.AccessTokenTTL)
	}
	if cfg.AccessTokenSigningSecretB64 != "" {
		t.Fatalf("unexpected inline access token signing secret default")
	}
	if filepath.Base(cfg.AccessTokenSigningSecretFile) != DefaultAccessTokenSigningSecretFileName || filepath.Base(filepath.Dir(cfg.AccessTokenSigningSecretFile)) != "secrets" {
		t.Fatalf("unexpected access token signing secret file default: %q", cfg.AccessTokenSigningSecretFile)
	}
	if cfg.Cluster.RaftNodeCount != DefaultClusterRaftNodeCount || cfg.Cluster.RaftPartitionCount != DefaultClusterRaftPartitionCount || cfg.Cluster.RaftReplicaFactor != DefaultClusterRaftReplicaFactor || cfg.Cluster.RaftLocalNodeID != DefaultClusterRaftLocalNodeID {
		t.Fatalf("unexpected cluster raft defaults: %+v", cfg.Cluster)
	}
	if cfg.Cluster.RaftRuntimeConfigured() {
		t.Fatalf("default standalone cluster config must not enable the raft runtime: %+v", cfg.Cluster)
	}
	if cfg.Cluster.RaftElectionTick != DefaultClusterRaftElectionTick || cfg.Cluster.RaftHeartbeatTick != DefaultClusterRaftHeartbeatTick || cfg.Cluster.RaftSendTimeout != DefaultClusterRaftSendTimeout {
		t.Fatalf("unexpected cluster raft timing defaults: %+v", cfg.Cluster)
	}
	if cfg.Cluster.RaftEmptyStorageRejoinRecovery {
		t.Fatalf("unexpected empty-storage rejoin recovery default: %+v", cfg.Cluster)
	}
	if cfg.Cluster.RaftCompactionMode != DefaultClusterRaftCompactionMode || cfg.Cluster.RaftSnapshotEntries != DefaultClusterRaftSnapshotEntries || cfg.Cluster.RaftSnapshotInterval != DefaultClusterRaftSnapshotInterval || cfg.Cluster.RaftSnapshotMaxLogBytes != DefaultClusterRaftSnapshotMaxLogBytes || cfg.Cluster.RaftSnapshotMinRetainEntries != DefaultClusterRaftSnapshotMinRetainEntries {
		t.Fatalf("unexpected cluster raft compaction defaults: %+v", cfg.Cluster)
	}
	if cfg.GraphCheckpoint.AutoEnabled || cfg.GraphCheckpoint.AutoInterval != DefaultGraphCheckpointAutoInterval || cfg.GraphCheckpoint.AutoRevisions != DefaultGraphCheckpointAutoRevisions || cfg.GraphCheckpoint.AutoTimeout != DefaultGraphCheckpointAutoTimeout {
		t.Fatalf("unexpected graph checkpoint defaults: %+v", cfg.GraphCheckpoint)
	}
	if cfg.Search.HybridRRFK != DefaultSearchHybridRRFK {
		t.Fatalf("unexpected search defaults: %+v", cfg.Search)
	}
}

func TestClusterConfigRaftRuntimeConfigured(t *testing.T) {
	tests := []struct {
		name string
		cfg  ClusterConfig
		want bool
	}{
		{name: "default numeric settings remain inert", cfg: ClusterConfig{RaftNodeCount: DefaultClusterRaftNodeCount, RaftPartitionCount: DefaultClusterRaftPartitionCount, RaftReplicaFactor: DefaultClusterRaftReplicaFactor, RaftLocalNodeID: DefaultClusterRaftLocalNodeID}},
		{name: "explicit single node raft", cfg: ClusterConfig{RaftNodeCount: 1, RaftPartitionCount: 1, RaftReplicaFactor: 1, RaftLocalNodeID: 1}, want: true},
		{name: "multi node address map", cfg: ClusterConfig{RaftNodeCount: 3, RaftNodeAddrs: []string{"node-a:9091", "node-b:9091", "node-c:9091"}}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.cfg.RaftRuntimeConfigured(); got != tt.want {
				t.Fatalf("RaftRuntimeConfigured() = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestLoadFromEnvLogRotationOverrides(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_LOG_MAX_BYTES", "4096")
	t.Setenv("MYCELD_LOG_MAX_FILES", "9")
	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.LogMaxBytes != 4096 || cfg.LogMaxFiles != 9 {
		t.Fatalf("unexpected log rotation config: bytes=%d files=%d", cfg.LogMaxBytes, cfg.LogMaxFiles)
	}
}

func TestLoadFromEnvLogRotationValidation(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_LOG_MAX_BYTES", "0")
	if _, err := LoadFromEnv(); err == nil || !strings.Contains(err.Error(), "MYCELD_LOG_MAX_BYTES") {
		t.Fatalf("LoadFromEnv() error = %v, want max-bytes validation", err)
	}
	t.Setenv("MYCELD_LOG_MAX_BYTES", "100")
	t.Setenv("MYCELD_LOG_MAX_FILES", "0")
	if _, err := LoadFromEnv(); err == nil || !strings.Contains(err.Error(), "MYCELD_LOG_MAX_FILES") {
		t.Fatalf("LoadFromEnv() error = %v, want max-files validation", err)
	}
}

func TestLoadFromEnvSearchOverrides(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_SEARCH_HYBRID_RRF_K", "42.5")
	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.Search.HybridRRFK != 42.5 {
		t.Fatalf("HybridRRFK = %v, want 42.5", cfg.Search.HybridRRFK)
	}
}

func TestLoadFromEnvSearchValidation(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_SEARCH_HYBRID_RRF_K", "-1")
	if _, err := LoadFromEnv(); err == nil || !strings.Contains(err.Error(), "MYCELD_SEARCH_HYBRID_RRF_K") {
		t.Fatalf("LoadFromEnv() error = %v, want search k validation", err)
	}
}

func TestLoadFromEnvAccessTokenSigningSecretOverrides(t *testing.T) {
	secret := make([]byte, 32)
	for i := range secret {
		secret[i] = byte(i + 1)
	}
	secretB64 := base64.RawStdEncoding.EncodeToString(secret)
	secretFile := filepath.Join(t.TempDir(), "token-secret.b64")
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_ACCESS_TOKEN_SIGNING_SECRET_B64", secretB64)
	t.Setenv("MYCELD_ACCESS_TOKEN_SIGNING_SECRET_FILE", secretFile)

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.AccessTokenSigningSecretB64 != secretB64 || cfg.AccessTokenSigningSecretFile != secretFile {
		t.Fatalf("unexpected access token signing secret config: b64=%q file=%q", cfg.AccessTokenSigningSecretB64, cfg.AccessTokenSigningSecretFile)
	}
}

func TestLoadFromEnvAccessTokenSigningSecretValidation(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_ACCESS_TOKEN_SIGNING_SECRET_B64", base64.RawStdEncoding.EncodeToString([]byte("short")))
	if _, err := LoadFromEnv(); err == nil || !strings.Contains(err.Error(), "MYCELD_ACCESS_TOKEN_SIGNING_SECRET_B64") {
		t.Fatalf("LoadFromEnv() error = %v, want signing secret validation", err)
	}
}

func TestLoadFromEnvRejectsLegacyUserStoreEncryptionKey(t *testing.T) {
	t.Setenv("MYCELD_USER_STORE_ENCRYPTION_KEY_B64", "legacy")
	_, err := LoadFromEnv()
	if err == nil || !strings.Contains(err.Error(), "MYCELD_USER_STORE_ENCRYPTION_KEY_B64 is superseded") {
		t.Fatalf("LoadFromEnv() error = %v, want legacy key rejection", err)
	}
}

func TestLoadFromEnvRaftClusterOverrides(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_CLUSTER_RAFT_NODE_COUNT", "5")
	t.Setenv("MYCELD_CLUSTER_RAFT_PARTITION_COUNT", "128")
	t.Setenv("MYCELD_CLUSTER_RAFT_REPLICA_FACTOR", "3")
	t.Setenv("MYCELD_CLUSTER_RAFT_LOCAL_NODE_ID", "4")
	t.Setenv("MYCELD_CLUSTER_RAFT_NODE_ADDRS", "127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103,127.0.0.1:9104,127.0.0.1:9105")
	t.Setenv("MYCELD_CLUSTER_RAFT_ELECTION_TICK", "40")
	t.Setenv("MYCELD_CLUSTER_RAFT_HEARTBEAT_TICK", "2")
	t.Setenv("MYCELD_CLUSTER_RAFT_SEND_TIMEOUT", "750ms")
	t.Setenv("MYCELD_CLUSTER_RAFT_EMPTY_STORAGE_REJOIN_RECOVERY", "true")
	t.Setenv("MYCELD_CLUSTER_BACKEND_AUTH_TOKEN", "test-cluster-token")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.Cluster.RaftNodeCount != 5 || cfg.Cluster.RaftPartitionCount != 128 || cfg.Cluster.RaftReplicaFactor != 3 || cfg.Cluster.RaftLocalNodeID != 4 {
		t.Fatalf("unexpected raft cluster overrides: %+v", cfg.Cluster)
	}
	if len(cfg.Cluster.RaftNodeAddrs) != 5 || cfg.Cluster.RaftNodeAddrs[3] != "127.0.0.1:9104" {
		t.Fatalf("unexpected raft node addrs: %+v", cfg.Cluster.RaftNodeAddrs)
	}
	if cfg.Cluster.RaftElectionTick != 40 || cfg.Cluster.RaftHeartbeatTick != 2 || cfg.Cluster.RaftSendTimeout != 750*time.Millisecond {
		t.Fatalf("unexpected raft timing overrides: %+v", cfg.Cluster)
	}
	if !cfg.Cluster.RaftEmptyStorageRejoinRecovery {
		t.Fatalf("expected empty-storage rejoin recovery override: %+v", cfg.Cluster)
	}
}

func TestLoadFromEnvGraphCheckpointOverrides(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_GRAPH_CHECKPOINT_AUTO_ENABLED", "true")
	t.Setenv("MYCELD_GRAPH_CHECKPOINT_AUTO_INTERVAL", "2s")
	t.Setenv("MYCELD_GRAPH_CHECKPOINT_AUTO_REVISIONS", "42")
	t.Setenv("MYCELD_GRAPH_CHECKPOINT_AUTO_TIMEOUT", "750ms")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if !cfg.GraphCheckpoint.AutoEnabled || cfg.GraphCheckpoint.AutoInterval != 2*time.Second || cfg.GraphCheckpoint.AutoRevisions != 42 || cfg.GraphCheckpoint.AutoTimeout != 750*time.Millisecond {
		t.Fatalf("unexpected graph checkpoint overrides: %+v", cfg.GraphCheckpoint)
	}
}

func TestLoadFromEnvGraphCheckpointValidation(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_GRAPH_CHECKPOINT_AUTO_ENABLED", "true")
	t.Setenv("MYCELD_GRAPH_CHECKPOINT_AUTO_REVISIONS", "0")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected zero automatic graph checkpoint revision threshold to fail when enabled")
	}
}

func TestLoadFromEnvRaftCompactionOverrides(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_CLUSTER_RAFT_COMPACTION_MODE", "conservative")
	t.Setenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_ENTRIES", "1000")
	t.Setenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_INTERVAL", "10m")
	t.Setenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_MAX_LOG_BYTES", "1048576")
	t.Setenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_MIN_RETAIN_ENTRIES", "128")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.Cluster.RaftCompactionMode != "conservative" || cfg.Cluster.RaftSnapshotEntries != 1000 || cfg.Cluster.RaftSnapshotInterval != 10*time.Minute || cfg.Cluster.RaftSnapshotMaxLogBytes != 1048576 || cfg.Cluster.RaftSnapshotMinRetainEntries != 128 {
		t.Fatalf("unexpected raft compaction overrides: %+v", cfg.Cluster)
	}
}

func TestLoadFromEnvRaftCompactionModeValidation(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_CLUSTER_RAFT_COMPACTION_MODE", "auto")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected invalid raft compaction mode to fail")
	}
}

func TestLoadFromEnvRaftConservativePolicyRequiresTrigger(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_CLUSTER_RAFT_COMPACTION_MODE", "conservative")
	t.Setenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_ENTRIES", "0")
	t.Setenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_INTERVAL", "0s")
	t.Setenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_MAX_LOG_BYTES", "0")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected conservative raft snapshot policy without a trigger to fail")
	}
}

func TestLoadFromEnvRaftSnapshotMinRetainMustBeBelowEntryThreshold(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_ENTRIES", "128")
	t.Setenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_MIN_RETAIN_ENTRIES", "128")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected snapshot minimum retained entries to be below entry threshold")
	}
}

func TestLoadFromEnvRaftNodeAddrsValidation(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_CLUSTER_RAFT_NODE_COUNT", "3")
	t.Setenv("MYCELD_CLUSTER_RAFT_NODE_ADDRS", "127.0.0.1:9101,127.0.0.1:9102")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected raft node address count mismatch to fail")
	}
}

func TestLoadFromEnvRaftTimingValidation(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_CLUSTER_RAFT_ELECTION_TICK", "2")
	t.Setenv("MYCELD_CLUSTER_RAFT_HEARTBEAT_TICK", "2")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected raft heartbeat/election tick validation to fail")
	}
}

func TestLoadFromEnvRaftNodeAddrsRequireBackendAuthToken(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_CLUSTER_RAFT_NODE_COUNT", "3")
	t.Setenv("MYCELD_CLUSTER_RAFT_NODE_ADDRS", "127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected multi-node raft cluster without backend auth token to fail")
	}
}

func TestLoadFromEnvSingleNodeRaftAllowsEmptyBackendAuthToken(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_CLUSTER_RAFT_NODE_COUNT", "1")
	t.Setenv("MYCELD_CLUSTER_RAFT_REPLICA_FACTOR", "1")
	t.Setenv("MYCELD_CLUSTER_RAFT_NODE_ADDRS", "127.0.0.1:9101")
	if _, err := LoadFromEnv(); err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
}

func TestLoadFromEnvClusterPeerTLS(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		env        map[string]string
	}{
		{"non-tls-cluster", "", nil},
		{"tls-without-peer-trust", "multi-node Raft listener requires MYCELD_CLUSTER_PEER_TLS_CA_FILE", map[string]string{"MYCELD_TLS_CERT_FILE": "server.pem", "MYCELD_TLS_KEY_FILE": "server-key.pem"}},
		{"peer-trust-without-listener-tls", "requires TLS on the shared daemon listener", map[string]string{"MYCELD_CLUSTER_PEER_TLS_CA_FILE": "peers.pem"}},
		{"tls-with-peer-trust", "", map[string]string{"MYCELD_TLS_CERT_FILE": "server.pem", "MYCELD_TLS_KEY_FILE": "server-key.pem", "MYCELD_CLUSTER_PEER_TLS_CA_FILE": "peers.pem"}},
		{"partial-client-credentials", "must be set together", map[string]string{"MYCELD_CLUSTER_PEER_TLS_CERT_FILE": "client.pem"}},
		{"mtls-without-peer-client-cert", "required client certificates needs", map[string]string{"MYCELD_TLS_CERT_FILE": "server.pem", "MYCELD_TLS_KEY_FILE": "server-key.pem", "MYCELD_TLS_CLIENT_CA_FILE": "client-ca.pem", "MYCELD_TLS_REQUIRE_CLIENT_CERT": "true", "MYCELD_CLUSTER_PEER_TLS_CA_FILE": "peers.pem"}},
		{"mtls-with-peer-client-cert", "", map[string]string{"MYCELD_TLS_CERT_FILE": "server.pem", "MYCELD_TLS_KEY_FILE": "server-key.pem", "MYCELD_TLS_CLIENT_CA_FILE": "client-ca.pem", "MYCELD_TLS_REQUIRE_CLIENT_CERT": "true", "MYCELD_CLUSTER_PEER_TLS_CA_FILE": "peers.pem", "MYCELD_CLUSTER_PEER_TLS_CERT_FILE": "client.pem", "MYCELD_CLUSTER_PEER_TLS_KEY_FILE": "client-key.pem"}},
		{"single-voter-tls-without-peer-trust", "", map[string]string{"MYCELD_CLUSTER_RAFT_NODE_COUNT": "1", "MYCELD_CLUSTER_RAFT_REPLICA_FACTOR": "1", "MYCELD_CLUSTER_RAFT_NODE_ADDRS": "node1:9091", "MYCELD_TLS_CERT_FILE": "server.pem", "MYCELD_TLS_KEY_FILE": "server-key.pem"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("MYCELD_DATA_DIR", t.TempDir())
			t.Setenv("MYCELD_MODE", "mesh")
			t.Setenv("MYCELD_CLUSTER_RAFT_NODE_COUNT", "3")
			t.Setenv("MYCELD_CLUSTER_RAFT_REPLICA_FACTOR", "3")
			t.Setenv("MYCELD_CLUSTER_RAFT_NODE_ADDRS", "node1:9091,node2:9091,node3:9091")
			t.Setenv("MYCELD_CLUSTER_BACKEND_AUTH_TOKEN", "fixture")
			for _, key := range []string{"MYCELD_TLS_CERT_FILE", "MYCELD_TLS_KEY_FILE", "MYCELD_TLS_CLIENT_CA_FILE", "MYCELD_TLS_REQUIRE_CLIENT_CERT", "MYCELD_CLUSTER_PEER_TLS_CA_FILE", "MYCELD_CLUSTER_PEER_TLS_CERT_FILE", "MYCELD_CLUSTER_PEER_TLS_KEY_FILE"} {
				t.Setenv(key, "")
			}
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			cfg, err := LoadFromEnv()
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("LoadFromEnv() error = %v, want %q", err, tc.want)
				}
				return
			}
			if err != nil || cfg.Cluster.PeerTLSCAFile != tc.env["MYCELD_CLUSTER_PEER_TLS_CA_FILE"] ||
				cfg.Cluster.PeerTLSCertFile != tc.env["MYCELD_CLUSTER_PEER_TLS_CERT_FILE"] || cfg.Cluster.PeerTLSKeyFile != tc.env["MYCELD_CLUSTER_PEER_TLS_KEY_FILE"] {
				t.Fatalf("LoadFromEnv() did not accept peer TLS settings: %v", err)
			}
		})
	}
}

func TestLoadFromEnvAccessTokenTTLOverride(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_ACCESS_TOKEN_TTL", "750ms")
	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.AccessTokenTTL != 750*time.Millisecond {
		t.Fatalf("unexpected access token TTL: %s", cfg.AccessTokenTTL)
	}
}

func TestLoadFromEnvBootstrapAdminCredentials(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_BOOTSTRAP_ADMIN_USERNAME", "bootstrap-admin")
	t.Setenv("MYCELD_BOOTSTRAP_ADMIN_PASSWORD", "bootstrap-password")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.BootstrapAdminUsername != "bootstrap-admin" || cfg.BootstrapAdminPassword != "bootstrap-password" {
		t.Fatalf("unexpected bootstrap credentials in config: username=%q password=%q", cfg.BootstrapAdminUsername, cfg.BootstrapAdminPassword)
	}
}

func TestLoadFromEnvSemanticMaintenanceOverrides(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_SEMANTIC_MAINTENANCE_ENABLED", "false")
	t.Setenv("MYCELD_SEMANTIC_DIRTY_COOLDOWN", "2m")
	t.Setenv("MYCELD_SEMANTIC_ANALYZER_INTERVAL", "3s")
	t.Setenv("MYCELD_SEMANTIC_WORKER_INTERVAL", "4s")
	t.Setenv("MYCELD_SEMANTIC_WORKER_COUNT", "5")
	t.Setenv("MYCELD_SEMANTIC_MAX_BATCH_SIZE", "50")
	t.Setenv("MYCELD_SEMANTIC_CREDENTIAL_MAX_REQUESTS_PER_MINUTE", "12")
	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	sem := cfg.SemanticMaintenance
	if sem.Enabled || sem.DirtyCooldown != 2*time.Minute || sem.AnalyzerInterval != 3*time.Second || sem.WorkerInterval != 4*time.Second || sem.WorkerCount != 5 || sem.MaxBatchSize != 50 || sem.CredentialDefaults.MaxRequestsPerMinute != 12 {
		t.Fatalf("unexpected semantic overrides: %+v", sem)
	}
}

func TestLoadFromEnvBlobS3BackendRejected(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_BLOB_BACKEND", "s3")
	t.Setenv("MYCELD_BLOB_OBJECT_STORE_BUCKET", "mycel-blobs")
	_, err := LoadFromEnv()
	if err == nil || !strings.Contains(err.Error(), "MYCELD_BLOB_BACKEND=s3 is no longer supported") {
		t.Fatalf("LoadFromEnv() error = %v, want s3 backend rejection", err)
	}
}

func TestLoadFromEnvBlobObjectStoreOverrides(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_BLOB_BACKEND", "object_store")
	t.Setenv("MYCELD_BLOB_OBJECT_STORE_PROVIDER", "s3-compatible")
	t.Setenv("MYCELD_BLOB_OBJECT_STORE_BUCKET", "mycel-minio")
	t.Setenv("MYCELD_BLOB_OBJECT_STORE_PREFIX", "prod/a")
	t.Setenv("MYCELD_BLOB_OBJECT_STORE_REGION", "us-east-1")
	t.Setenv("MYCELD_BLOB_OBJECT_STORE_KMS_KEY_ID", "alias/mycel")
	t.Setenv("MYCELD_BLOB_OBJECT_STORE_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("MYCELD_BLOB_OBJECT_STORE_FORCE_PATH_STYLE", "true")
	t.Setenv("MYCELD_BLOB_OBJECT_STORE_CREDENTIAL_REF", "k8s-secret:mycel/blob-object-store#credentials")
	t.Setenv("MYCELD_BLOB_OBJECT_STORE_BACKUP_POLICY_REF", "aws-backup-plan:commonfolio-blobs")
	t.Setenv("MYCELD_BLOB_OBJECT_STORE_RECOVERY_POINT_REF", "aws-backup-recovery-point:rp-123")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.Blob.Backend != "object_store" || cfg.Blob.ObjectStoreProvider != "s3-compatible" || cfg.Blob.S3Bucket != "mycel-minio" || cfg.Blob.S3Prefix != "prod/a" || cfg.Blob.S3Region != "us-east-1" || cfg.Blob.S3KMSKeyID != "alias/mycel" || cfg.Blob.S3EndpointURL != "http://minio:9000" || !cfg.Blob.S3ForcePathStyle || cfg.Blob.ObjectStoreCredentialRef != "k8s-secret:mycel/blob-object-store#credentials" || cfg.Blob.ObjectStoreBackupPolicyRef != "aws-backup-plan:commonfolio-blobs" || cfg.Blob.ObjectStoreRecoveryPointRef != "aws-backup-recovery-point:rp-123" {
		t.Fatalf("unexpected blob config: %+v", cfg.Blob)
	}
}

func TestLoadFromEnvBlobLegacyS3VariablesIgnored(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_BLOB_S3_BUCKET", "legacy-bucket")
	t.Setenv("MYCELD_BLOB_S3_PREFIX", "legacy-prefix")
	t.Setenv("MYCELD_BLOB_S3_ENDPOINT_URL", "http://legacy:9000")
	t.Setenv("MYCELD_BLOB_S3_FORCE_PATH_STYLE", "true")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.Blob.S3Bucket != "" || cfg.Blob.S3Prefix != "" || cfg.Blob.S3EndpointURL != "" || cfg.Blob.S3ForcePathStyle {
		t.Fatalf("legacy MYCELD_BLOB_S3_* variables should be ignored: %+v", cfg.Blob)
	}
}

func TestLoadFromEnvBlobObjectStoreRequiresBucket(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_BLOB_BACKEND", "object_store")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected object_store backend without bucket to fail")
	}
}

func TestLoadFromEnvBlobObjectStoreRejectsUnsupportedProvider(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_BLOB_BACKEND", "object_store")
	t.Setenv("MYCELD_BLOB_OBJECT_STORE_PROVIDER", "gcs")
	t.Setenv("MYCELD_BLOB_OBJECT_STORE_BUCKET", "mycel-blobs")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected unsupported object store provider to fail")
	}
}

func TestLoadFromEnvBlobBackendValidation(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_BLOB_BACKEND", "gcs")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected invalid blob backend to fail")
	}
}

func TestLoadFromEnvBackupOverrides(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_BACKUP_ENABLED", "true")
	t.Setenv("MYCELD_BACKUP_DIR", "/tmp/mycel-backups")
	t.Setenv("MYCELD_BACKUP_INTERVAL", "2h")
	t.Setenv("MYCELD_BACKUP_RETENTION_COUNT", "9")
	t.Setenv("MYCELD_BACKUP_INCLUDE_LOGS", "true")
	t.Setenv("MYCELD_BACKUP_COMPRESSION", "zip")
	t.Setenv("MYCELD_BACKUP_QUIESCE_DRAIN_TIMEOUT", "3m")
	t.Setenv("MYCELD_BACKUP_TIMEOUT", "45m")
	t.Setenv("MYCELD_BACKUP_RETRY_AFTER", "7s")
	t.Setenv("MYCELD_BACKUP_STATUS_HISTORY_LIMIT", "12")
	t.Setenv("MYCELD_BACKUP_ALLOW_READS_DURING_BACKUP", "true")
	t.Setenv("MYCELD_BACKUP_KUBERNETES_RESTORE_HELPER_ENABLED", "true")
	t.Setenv("MYCELD_BACKUP_KUBERNETES_RESTORE_HELPER_IMAGE", "registry.example/mycel:restore")
	t.Setenv("MYCELD_BACKUP_KUBERNETES_RESTORE_HELPER_NAMESPACE", "restore-system")
	t.Setenv("MYCELD_BACKUP_KUBERNETES_RESTORE_HELPER_SERVICE_ACCOUNT", "mycel-restore")
	t.Setenv("MYCELD_BACKUP_KUBERNETES_RESTORE_STATEFULSET_SCALE_DOWN_ENABLED", "true")
	t.Setenv("MYCELD_BACKUP_KUBERNETES_RESTORE_PVC_PROVISIONING_ENABLED", "true")
	t.Setenv("MYCELD_BACKUP_KUBERNETES_RESTORE_PVC_REPLACEMENT_ENABLED", "true")
	t.Setenv("MYCELD_BACKUP_KUBERNETES_RESTORE_PVC_STORAGE_CLASS", "gp3")
	t.Setenv("MYCELD_BACKUP_KUBERNETES_RESTORE_PVC_STORAGE_REQUEST", "20Gi")
	t.Setenv("MYCELD_BACKUP_KUBERNETES_RESTORE_PVC_ACCESS_MODES", "ReadWriteOnce, ReadWriteMany")
	t.Setenv("MYCELD_BACKUP_KUBERNETES_SNAPSHOT_CAPTURE_ENABLED", "true")
	t.Setenv("MYCELD_BACKUP_KUBERNETES_SNAPSHOT_CLASS", "ebs-csi")
	t.Setenv("MYCELD_BACKUP_KUBERNETES_SNAPSHOT_SOURCE_PVC_TEMPLATE", "data-{pod}")
	t.Setenv("MYCELD_BACKUP_KUBERNETES_SNAPSHOT_DELETE_ON_COMPLETION", "false")
	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	backup := cfg.Backup
	if !backup.Enabled || backup.BackupDir != "/tmp/mycel-backups" || backup.Interval != 2*time.Hour || backup.RetentionCount != 9 || !backup.IncludeLogs || backup.Compression != "zip" || backup.QuiesceDrainTimeout != 3*time.Minute || backup.BackupTimeout != 45*time.Minute || backup.RetryAfter != 7*time.Second || backup.StatusHistoryLimit != 12 || !backup.AllowReadsDuringBackup || !backup.KubernetesRestoreHelperEnabled || backup.KubernetesRestoreHelperImage != "registry.example/mycel:restore" || backup.KubernetesRestoreHelperNamespace != "restore-system" || backup.KubernetesRestoreHelperServiceAccount != "mycel-restore" || !backup.KubernetesRestoreScaleDownStatefulSet || !backup.KubernetesRestoreProvisionPVCs || !backup.KubernetesRestoreReplaceExistingPVCs || backup.KubernetesRestorePVCStorageClassName != "gp3" || backup.KubernetesRestorePVCStorageRequest != "20Gi" || len(backup.KubernetesRestorePVCAccessModes) != 2 || backup.KubernetesRestorePVCAccessModes[0] != "ReadWriteOnce" || backup.KubernetesRestorePVCAccessModes[1] != "ReadWriteMany" || !backup.KubernetesSnapshotCaptureEnabled || backup.KubernetesSnapshotClassName != "ebs-csi" || backup.KubernetesSnapshotSourcePVCTemplate != "data-{pod}" || backup.KubernetesSnapshotDeleteOnCompletion {
		t.Fatalf("unexpected backup overrides: %+v", backup)
	}
}

func TestConfigValidateRejectsBadValues(t *testing.T) {
	cases := []Config{
		{DataDir: "", Mode: "standalone", LogLevel: "info", LogFormat: "text", GRPCAddr: DefaultGRPCAddr},
		{DataDir: "/tmp/mycel", Mode: "bad", LogLevel: "info", LogFormat: "text", GRPCAddr: DefaultGRPCAddr},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "noisy", LogFormat: "text", GRPCAddr: DefaultGRPCAddr},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "xml", GRPCAddr: DefaultGRPCAddr},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "text", GRPCAddr: ""},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "text", GRPCAddr: DefaultGRPCAddr, BootstrapAdminUsername: "admin"},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "text", LogMaxBytes: -1, GRPCAddr: DefaultGRPCAddr},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "text", LogMaxFiles: -1, GRPCAddr: DefaultGRPCAddr},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "text", GRPCAddr: DefaultGRPCAddr, TLSCertFile: "cert.pem"},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "text", GRPCAddr: DefaultGRPCAddr, TLSKeyFile: "key.pem"},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "text", GRPCAddr: DefaultGRPCAddr, TLSClientCAFile: "ca.pem"},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "text", GRPCAddr: DefaultGRPCAddr, TLSCertFile: "cert.pem", TLSKeyFile: "key.pem", TLSRequireClientCert: true},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "text", GRPCAddr: DefaultGRPCAddr, Backup: BackupConfig{Interval: -1}},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "text", GRPCAddr: DefaultGRPCAddr, Backup: BackupConfig{RetentionCount: -1}},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "text", GRPCAddr: DefaultGRPCAddr, Backup: BackupConfig{Compression: "tar.gz"}},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "text", GRPCAddr: DefaultGRPCAddr, Backup: BackupConfig{KubernetesRestoreHelperEnabled: true}},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "text", GRPCAddr: DefaultGRPCAddr, Backup: BackupConfig{KubernetesRestoreHelperEnabled: true, KubernetesRestoreHelperImage: "registry.example/mycel:restore", KubernetesRestoreReplaceExistingPVCs: true, KubernetesRestoreProvisionPVCs: false, KubernetesRestoreScaleDownStatefulSet: true}},
		{DataDir: "/tmp/mycel", Mode: "standalone", LogLevel: "info", LogFormat: "text", GRPCAddr: DefaultGRPCAddr, Backup: BackupConfig{KubernetesRestoreHelperEnabled: true, KubernetesRestoreHelperImage: "registry.example/mycel:restore", KubernetesRestoreReplaceExistingPVCs: true, KubernetesRestoreProvisionPVCs: true, KubernetesRestoreScaleDownStatefulSet: false}},
	}
	for _, tc := range cases {
		if err := tc.Validate(); err == nil {
			t.Fatalf("Validate(%+v) expected error", tc)
		}
	}
}

func TestLoadFromEnvEncryptionDefaultsDisabled(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.Encryption.NormalizedMode() != encryption.ModeDisabled || cfg.Encryption.Enabled() {
		t.Fatalf("unexpected encryption defaults: %+v", cfg.Encryption)
	}
}

func TestLoadFromEnvEncryptionStaticEnv(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_ENCRYPTION_AT_REST", "enabled")
	t.Setenv("MYCELD_ENCRYPTION_KEK_PROVIDER", "static-env")
	t.Setenv("MYCELD_ENCRYPTION_STATIC_KEY_B64", "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=")
	t.Setenv("MYCELD_ENCRYPTION_DEK_CACHE_TTL", "30s")
	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if !cfg.Encryption.Enabled() || cfg.Encryption.KEKProvider != encryption.ProviderStaticEnv || cfg.Encryption.DEKCacheTTL != 30*time.Second {
		t.Fatalf("unexpected encryption config: %+v", cfg.Encryption)
	}
}

func TestLoadFromEnvEncryptionEnabledRequiresProvider(t *testing.T) {
	t.Setenv("MYCELD_DATA_DIR", t.TempDir())
	t.Setenv("MYCELD_ENCRYPTION_AT_REST", "enabled")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected enabled encryption without provider to fail")
	}
}
