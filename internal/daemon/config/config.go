package config

import (
	"encoding/base64"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	daemonlogging "github.com/myceldb/mycel/internal/daemon/logging"
	"github.com/myceldb/mycel/internal/encryption"
)

const (
	DefaultMode                                = "standalone"
	DefaultLogLevel                            = "info"
	DefaultLogFormat                           = "text"
	DefaultLogMaxBytes                         = daemonlogging.DefaultMaxBytes
	DefaultLogMaxFiles                         = daemonlogging.DefaultMaxFiles
	DefaultGRPCAddr                            = "127.0.0.1:9091"
	DefaultBootstrapAdminUsername              = "admin"
	DefaultSemanticDirtyCooldown               = 120 * time.Second
	DefaultSemanticAnalyzerInterval            = 5 * time.Second
	DefaultSemanticWorkerInterval              = 5 * time.Second
	DefaultSemanticWorkerCount                 = 2
	DefaultSemanticMaxBatchSize                = 100
	DefaultSemanticMaxConcurrentProvider       = 4
	DefaultSemanticMaxRequestsPerMinute        = 60
	DefaultSemanticMaxTokensPerMinute          = 100000
	DefaultSemanticProviderConcurrent          = 2
	DefaultSemanticCredentialConcurrent        = 1
	DefaultSemanticCredentialRequestsPerMin    = 30
	DefaultSemanticCredentialTokensPerMin      = 50000
	DefaultSearchHybridRRFK                    = 60.0
	DefaultBackupInterval                      = 24 * time.Hour
	DefaultBackupRetentionCount                = 7
	DefaultBackupCompression                   = "zip"
	DefaultBackupQuiesceDrainTimeout           = 2 * time.Minute
	DefaultBackupTimeout                       = 30 * time.Minute
	DefaultBackupRetryAfter                    = 5 * time.Second
	DefaultBackupStatusHistoryLimit            = 20
	DefaultAccessTokenTTL                      = 15 * time.Minute
	DefaultAccessTokenSigningSecretFileName    = "access-token-signing-secret.b64"
	DefaultWALSegmentBytes                     = int64(64 * 1024 * 1024)
	DefaultWALSyncPolicy                       = "always"
	DefaultGraphCheckpointAutoInterval         = time.Minute
	DefaultGraphCheckpointAutoRevisions        = 10000
	DefaultGraphCheckpointAutoTimeout          = 30 * time.Second
	DefaultGraphTransactionMaxOperations       = 4096
	DefaultGraphTransactionMaxCommandBytes     = 8 * 1024 * 1024
	DefaultGraphTransactionMaxStagedBytes      = 16 * 1024 * 1024
	DefaultGraphTransactionMaxAge              = 10 * time.Minute
	DefaultEncryptionAtRest                    = encryption.ModeDisabled
	DefaultBlobBackend                         = "local"
	DefaultClusterDiscoveryInterval            = 5 * time.Second
	DefaultClusterRaftNodeCount                = 3
	DefaultClusterRaftPartitionCount           = 64
	DefaultClusterRaftReplicaFactor            = 3
	DefaultClusterRaftLocalNodeID              = 1
	DefaultClusterRaftElectionTick             = 25
	DefaultClusterRaftHeartbeatTick            = 1
	DefaultClusterRaftSendTimeout              = 500 * time.Millisecond
	DefaultClusterRaftCompactionMode           = "conservative"
	DefaultClusterRaftSnapshotEntries          = 1000
	DefaultClusterRaftSnapshotInterval         = 10 * time.Minute
	DefaultClusterRaftSnapshotMaxLogBytes      = 1 << 20
	DefaultClusterRaftSnapshotMinRetainEntries = 128
)

type SemanticThrottleConfig struct {
	MaxConcurrentCalls   int
	MaxRequestsPerMinute int
	MaxTokensPerMinute   int
}

type SemanticMaintenanceConfig struct {
	Enabled                    bool
	DirtyCooldown              time.Duration
	AnalyzerInterval           time.Duration
	WorkerInterval             time.Duration
	WorkerCount                int
	MaxBatchSize               int
	MaxConcurrentProviderCalls int
	MaxRequestsPerMinute       int
	MaxTokensPerMinute         int
	ProviderDefaults           SemanticThrottleConfig
	CredentialDefaults         SemanticThrottleConfig
}

type AutomationConfig struct {
	WorkerEnabled     bool
	WorkerInterval    time.Duration
	WorkerBatchSize   int
	MaxInputTokens    int64
	MaxOutputTokens   int64
	WorkerConcurrency int
}

type SearchConfig struct {
	HybridRRFK float64
}

type BackupConfig struct {
	Enabled                               bool
	BackupDir                             string
	Interval                              time.Duration
	RetentionCount                        int
	IncludeLogs                           bool
	Compression                           string
	QuiesceDrainTimeout                   time.Duration
	BackupTimeout                         time.Duration
	RetryAfter                            time.Duration
	StatusHistoryLimit                    int
	AllowReadsDuringBackup                bool
	KubernetesRestoreHelperEnabled        bool
	KubernetesRestoreHelperImage          string
	KubernetesRestoreHelperNamespace      string
	KubernetesRestoreHelperServiceAccount string
	KubernetesRestoreScaleDownStatefulSet bool
	KubernetesRestoreProvisionPVCs        bool
	KubernetesRestoreReplaceExistingPVCs  bool
	KubernetesRestorePVCStorageClassName  string
	KubernetesRestorePVCStorageRequest    string
	KubernetesRestorePVCAccessModes       []string
	KubernetesSnapshotCaptureEnabled      bool
	KubernetesSnapshotClassName           string
	KubernetesSnapshotSourcePVCTemplate   string
	KubernetesSnapshotDeleteOnCompletion  bool
}

type WALConfig struct {
	Enabled      bool
	Dir          string
	SegmentBytes int64
	SyncPolicy   string
}

type GraphCheckpointConfig struct {
	AutoEnabled   bool
	AutoInterval  time.Duration
	AutoRevisions int
	AutoTimeout   time.Duration
}

type GraphTransactionConfig struct {
	MaxOperations   int
	MaxCommandBytes int
	MaxStagedBytes  int
	MaxAge          time.Duration
}

type BlobConfig struct {
	Backend                     string
	ObjectStoreProvider         string
	S3Bucket                    string
	S3Prefix                    string
	S3Region                    string
	S3KMSKeyID                  string
	S3EndpointURL               string
	S3ForcePathStyle            bool
	ObjectStoreCredentialRef    string
	ObjectStoreBackupPolicyRef  string
	ObjectStoreRecoveryPointRef string
}

type ClusterConfig struct {
	Name                           string
	BackendAdvertiseAddr           string
	BackendAuthToken               string
	PeerTLSCAFile                  string
	PeerTLSCertFile                string
	PeerTLSKeyFile                 string
	DiscoveryInterval              time.Duration
	RaftNodeCount                  int
	RaftPartitionCount             int
	RaftReplicaFactor              int
	RaftLocalNodeID                int
	RaftNodeAddrs                  []string
	RaftElectionTick               int
	RaftHeartbeatTick              int
	RaftSendTimeout                time.Duration
	RaftEmptyStorageRejoinRecovery bool
	RaftCompactionMode             string
	RaftSnapshotEntries            int
	RaftSnapshotInterval           time.Duration
	RaftSnapshotMaxLogBytes        int64
	RaftSnapshotMinRetainEntries   int
}

// RaftRuntimeConfigured reports whether the daemon should start a Raft runtime.
// Default Raft sizing values are inert until an address map is configured;
// RaftNodeCount=1 remains an explicit single-node Raft configuration.
func (c ClusterConfig) RaftRuntimeConfigured() bool {
	return len(c.RaftNodeAddrs) > 0 || c.RaftNodeCount == 1
}

type Config struct {
	DataDir                      string
	Mode                         string
	LogLevel                     string
	LogFormat                    string
	LogMaxBytes                  int64
	LogMaxFiles                  int
	GRPCAddr                     string
	HealthAddr                   string
	NodeName                     string
	Encryption                   encryption.Config
	BootstrapAdminUsername       string
	BootstrapAdminPassword       string
	TLSCertFile                  string
	TLSKeyFile                   string
	TLSClientCAFile              string
	TLSRequireClientCert         bool
	AccessTokenTTL               time.Duration
	AccessTokenSigningSecretB64  string
	AccessTokenSigningSecretFile string
	SemanticMaintenance          SemanticMaintenanceConfig
	Automation                   AutomationConfig
	Search                       SearchConfig
	Backup                       BackupConfig
	WAL                          WALConfig
	GraphCheckpoint              GraphCheckpointConfig
	GraphTransaction             GraphTransactionConfig
	Blob                         BlobConfig
	Cluster                      ClusterConfig
}

func LoadFromEnv() (Config, error) {
	if strings.TrimSpace(os.Getenv("MYCELD_USER_STORE_ENCRYPTION_KEY_B64")) != "" {
		return Config{}, fmt.Errorf("MYCELD_USER_STORE_ENCRYPTION_KEY_B64 is superseded; use MYCELD_ENCRYPTION_* settings for encryption at rest")
	}
	dataDir := strings.TrimSpace(os.Getenv("MYCELD_DATA_DIR"))
	if dataDir == "" {
		var err error
		dataDir, err = DefaultDataDir()
		if err != nil {
			return Config{}, err
		}
	}
	cfg := Config{
		DataDir:     dataDir,
		Mode:        valueOrDefault(os.Getenv("MYCELD_MODE"), DefaultMode),
		LogLevel:    valueOrDefault(os.Getenv("MYCELD_LOG_LEVEL"), DefaultLogLevel),
		LogFormat:   valueOrDefault(os.Getenv("MYCELD_LOG_FORMAT"), DefaultLogFormat),
		LogMaxBytes: int64(parseIntEnv(os.Getenv("MYCELD_LOG_MAX_BYTES"), int(DefaultLogMaxBytes))),
		LogMaxFiles: parseIntEnv(os.Getenv("MYCELD_LOG_MAX_FILES"), DefaultLogMaxFiles),
		GRPCAddr:    valueOrDefault(os.Getenv("MYCELD_GRPC_ADDR"), DefaultGRPCAddr),
		HealthAddr:  strings.TrimSpace(os.Getenv("MYCELD_HEALTH_ADDR")),
		NodeName:    strings.TrimSpace(os.Getenv("MYCELD_NODE_NAME")),
		Encryption: encryption.Config{
			AtRest:        valueOrDefault(os.Getenv("MYCELD_ENCRYPTION_AT_REST"), DefaultEncryptionAtRest),
			KEKProvider:   strings.TrimSpace(os.Getenv("MYCELD_ENCRYPTION_KEK_PROVIDER")),
			StaticKeyB64:  strings.TrimSpace(os.Getenv("MYCELD_ENCRYPTION_STATIC_KEY_B64")),
			StaticKeyFile: strings.TrimSpace(os.Getenv("MYCELD_ENCRYPTION_STATIC_KEY_FILE")),
			DEKCacheTTL:   parseDurationEnv(os.Getenv("MYCELD_ENCRYPTION_DEK_CACHE_TTL"), 5*time.Minute),
		},
		BootstrapAdminUsername:       strings.TrimSpace(os.Getenv("MYCELD_BOOTSTRAP_ADMIN_USERNAME")),
		BootstrapAdminPassword:       os.Getenv("MYCELD_BOOTSTRAP_ADMIN_PASSWORD"),
		TLSCertFile:                  strings.TrimSpace(os.Getenv("MYCELD_TLS_CERT_FILE")),
		TLSKeyFile:                   strings.TrimSpace(os.Getenv("MYCELD_TLS_KEY_FILE")),
		TLSClientCAFile:              strings.TrimSpace(os.Getenv("MYCELD_TLS_CLIENT_CA_FILE")),
		TLSRequireClientCert:         parseBoolEnv(os.Getenv("MYCELD_TLS_REQUIRE_CLIENT_CERT")),
		AccessTokenTTL:               parseDurationEnv(os.Getenv("MYCELD_ACCESS_TOKEN_TTL"), DefaultAccessTokenTTL),
		AccessTokenSigningSecretB64:  strings.TrimSpace(os.Getenv("MYCELD_ACCESS_TOKEN_SIGNING_SECRET_B64")),
		AccessTokenSigningSecretFile: valueOrDefault(os.Getenv("MYCELD_ACCESS_TOKEN_SIGNING_SECRET_FILE"), DefaultAccessTokenSigningSecretFile(dataDir)),
		WAL: WALConfig{
			Enabled:      parseBoolEnvDefault(os.Getenv("MYCELD_WAL_ENABLED"), true),
			Dir:          strings.TrimSpace(os.Getenv("MYCELD_WAL_DIR")),
			SegmentBytes: int64(parseIntEnv(os.Getenv("MYCELD_WAL_SEGMENT_BYTES"), int(DefaultWALSegmentBytes))),
			SyncPolicy:   valueOrDefault(os.Getenv("MYCELD_WAL_SYNC_POLICY"), DefaultWALSyncPolicy),
		},
		GraphCheckpoint: GraphCheckpointConfig{
			AutoEnabled:   parseBoolEnvDefault(os.Getenv("MYCELD_GRAPH_CHECKPOINT_AUTO_ENABLED"), false),
			AutoInterval:  parseDurationEnv(os.Getenv("MYCELD_GRAPH_CHECKPOINT_AUTO_INTERVAL"), DefaultGraphCheckpointAutoInterval),
			AutoRevisions: parseIntEnv(os.Getenv("MYCELD_GRAPH_CHECKPOINT_AUTO_REVISIONS"), DefaultGraphCheckpointAutoRevisions),
			AutoTimeout:   parseDurationEnv(os.Getenv("MYCELD_GRAPH_CHECKPOINT_AUTO_TIMEOUT"), DefaultGraphCheckpointAutoTimeout),
		},
		GraphTransaction: GraphTransactionConfig{
			MaxOperations:   parseIntEnv(os.Getenv("MYCELD_GRAPH_TRANSACTION_MAX_OPERATIONS"), DefaultGraphTransactionMaxOperations),
			MaxCommandBytes: parseIntEnv(os.Getenv("MYCELD_GRAPH_TRANSACTION_MAX_COMMAND_BYTES"), DefaultGraphTransactionMaxCommandBytes),
			MaxStagedBytes:  parseIntEnv(os.Getenv("MYCELD_GRAPH_TRANSACTION_MAX_STAGED_BYTES"), DefaultGraphTransactionMaxStagedBytes),
			MaxAge:          parseDurationEnv(os.Getenv("MYCELD_GRAPH_TRANSACTION_MAX_AGE"), DefaultGraphTransactionMaxAge),
		},
		Blob: BlobConfig{
			Backend:                     valueOrDefault(os.Getenv("MYCELD_BLOB_BACKEND"), DefaultBlobBackend),
			ObjectStoreProvider:         strings.TrimSpace(os.Getenv("MYCELD_BLOB_OBJECT_STORE_PROVIDER")),
			S3Bucket:                    strings.TrimSpace(os.Getenv("MYCELD_BLOB_OBJECT_STORE_BUCKET")),
			S3Prefix:                    strings.TrimSpace(os.Getenv("MYCELD_BLOB_OBJECT_STORE_PREFIX")),
			S3Region:                    strings.TrimSpace(os.Getenv("MYCELD_BLOB_OBJECT_STORE_REGION")),
			S3KMSKeyID:                  strings.TrimSpace(os.Getenv("MYCELD_BLOB_OBJECT_STORE_KMS_KEY_ID")),
			S3EndpointURL:               strings.TrimSpace(os.Getenv("MYCELD_BLOB_OBJECT_STORE_ENDPOINT_URL")),
			S3ForcePathStyle:            parseBoolEnv(os.Getenv("MYCELD_BLOB_OBJECT_STORE_FORCE_PATH_STYLE")),
			ObjectStoreCredentialRef:    strings.TrimSpace(os.Getenv("MYCELD_BLOB_OBJECT_STORE_CREDENTIAL_REF")),
			ObjectStoreBackupPolicyRef:  strings.TrimSpace(os.Getenv("MYCELD_BLOB_OBJECT_STORE_BACKUP_POLICY_REF")),
			ObjectStoreRecoveryPointRef: strings.TrimSpace(os.Getenv("MYCELD_BLOB_OBJECT_STORE_RECOVERY_POINT_REF")),
		},
		Cluster: ClusterConfig{
			Name:                           strings.TrimSpace(os.Getenv("MYCELD_CLUSTER_NAME")),
			BackendAdvertiseAddr:           strings.TrimSpace(os.Getenv("MYCELD_CLUSTER_BACKEND_ADVERTISE_ADDR")),
			BackendAuthToken:               strings.TrimSpace(os.Getenv("MYCELD_CLUSTER_BACKEND_AUTH_TOKEN")),
			PeerTLSCAFile:                  strings.TrimSpace(os.Getenv("MYCELD_CLUSTER_PEER_TLS_CA_FILE")),
			PeerTLSCertFile:                strings.TrimSpace(os.Getenv("MYCELD_CLUSTER_PEER_TLS_CERT_FILE")),
			PeerTLSKeyFile:                 strings.TrimSpace(os.Getenv("MYCELD_CLUSTER_PEER_TLS_KEY_FILE")),
			DiscoveryInterval:              parseDurationEnv(os.Getenv("MYCELD_CLUSTER_DISCOVERY_INTERVAL"), DefaultClusterDiscoveryInterval),
			RaftNodeCount:                  parseIntEnv(os.Getenv("MYCELD_CLUSTER_RAFT_NODE_COUNT"), DefaultClusterRaftNodeCount),
			RaftPartitionCount:             parseIntEnv(os.Getenv("MYCELD_CLUSTER_RAFT_PARTITION_COUNT"), DefaultClusterRaftPartitionCount),
			RaftReplicaFactor:              parseIntEnv(os.Getenv("MYCELD_CLUSTER_RAFT_REPLICA_FACTOR"), DefaultClusterRaftReplicaFactor),
			RaftLocalNodeID:                parseIntEnv(os.Getenv("MYCELD_CLUSTER_RAFT_LOCAL_NODE_ID"), DefaultClusterRaftLocalNodeID),
			RaftNodeAddrs:                  parseCSVEnv(os.Getenv("MYCELD_CLUSTER_RAFT_NODE_ADDRS")),
			RaftElectionTick:               parseIntEnv(os.Getenv("MYCELD_CLUSTER_RAFT_ELECTION_TICK"), DefaultClusterRaftElectionTick),
			RaftHeartbeatTick:              parseIntEnv(os.Getenv("MYCELD_CLUSTER_RAFT_HEARTBEAT_TICK"), DefaultClusterRaftHeartbeatTick),
			RaftSendTimeout:                parseDurationEnv(os.Getenv("MYCELD_CLUSTER_RAFT_SEND_TIMEOUT"), DefaultClusterRaftSendTimeout),
			RaftEmptyStorageRejoinRecovery: parseBoolEnv(os.Getenv("MYCELD_CLUSTER_RAFT_EMPTY_STORAGE_REJOIN_RECOVERY")),
			RaftCompactionMode:             valueOrDefault(os.Getenv("MYCELD_CLUSTER_RAFT_COMPACTION_MODE"), DefaultClusterRaftCompactionMode),
			RaftSnapshotEntries:            parseIntEnv(os.Getenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_ENTRIES"), DefaultClusterRaftSnapshotEntries),
			RaftSnapshotInterval:           parseDurationEnv(os.Getenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_INTERVAL"), DefaultClusterRaftSnapshotInterval),
			RaftSnapshotMaxLogBytes:        int64(parseIntEnv(os.Getenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_MAX_LOG_BYTES"), DefaultClusterRaftSnapshotMaxLogBytes)),
			RaftSnapshotMinRetainEntries:   parseIntEnv(os.Getenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_MIN_RETAIN_ENTRIES"), DefaultClusterRaftSnapshotMinRetainEntries),
		},
		Automation: AutomationConfig{
			WorkerEnabled:     parseBoolEnvDefault(os.Getenv("MYCELD_AUTOMATION_WORKER_ENABLED"), true),
			WorkerInterval:    parseDurationEnv(os.Getenv("MYCELD_AUTOMATION_WORKER_INTERVAL"), time.Second),
			WorkerBatchSize:   parseIntEnv(os.Getenv("MYCELD_AUTOMATION_WORKER_BATCH_SIZE"), 25),
			MaxInputTokens:    int64(parseIntEnv(os.Getenv("MYCELD_AUTOMATION_MAX_INPUT_TOKENS"), 0)),
			MaxOutputTokens:   int64(parseIntEnv(os.Getenv("MYCELD_AUTOMATION_MAX_OUTPUT_TOKENS"), 0)),
			WorkerConcurrency: parseIntEnv(os.Getenv("MYCELD_AUTOMATION_WORKER_CONCURRENCY"), 1),
		},
		Search: SearchConfig{
			HybridRRFK: parseFloatEnv(os.Getenv("MYCELD_SEARCH_HYBRID_RRF_K"), DefaultSearchHybridRRFK),
		},
		Backup: BackupConfig{
			Enabled:                               parseBoolEnvDefault(os.Getenv("MYCELD_BACKUP_ENABLED"), false),
			BackupDir:                             strings.TrimSpace(os.Getenv("MYCELD_BACKUP_DIR")),
			Interval:                              parseDurationEnv(os.Getenv("MYCELD_BACKUP_INTERVAL"), DefaultBackupInterval),
			RetentionCount:                        parseIntEnv(os.Getenv("MYCELD_BACKUP_RETENTION_COUNT"), DefaultBackupRetentionCount),
			IncludeLogs:                           parseBoolEnvDefault(os.Getenv("MYCELD_BACKUP_INCLUDE_LOGS"), false),
			Compression:                           valueOrDefault(os.Getenv("MYCELD_BACKUP_COMPRESSION"), DefaultBackupCompression),
			QuiesceDrainTimeout:                   parseDurationEnv(os.Getenv("MYCELD_BACKUP_QUIESCE_DRAIN_TIMEOUT"), DefaultBackupQuiesceDrainTimeout),
			BackupTimeout:                         parseDurationEnv(os.Getenv("MYCELD_BACKUP_TIMEOUT"), DefaultBackupTimeout),
			RetryAfter:                            parseDurationEnv(os.Getenv("MYCELD_BACKUP_RETRY_AFTER"), DefaultBackupRetryAfter),
			StatusHistoryLimit:                    parseIntEnv(os.Getenv("MYCELD_BACKUP_STATUS_HISTORY_LIMIT"), DefaultBackupStatusHistoryLimit),
			AllowReadsDuringBackup:                parseBoolEnvDefault(os.Getenv("MYCELD_BACKUP_ALLOW_READS_DURING_BACKUP"), false),
			KubernetesRestoreHelperEnabled:        parseBoolEnvDefault(os.Getenv("MYCELD_BACKUP_KUBERNETES_RESTORE_HELPER_ENABLED"), false),
			KubernetesRestoreHelperImage:          strings.TrimSpace(os.Getenv("MYCELD_BACKUP_KUBERNETES_RESTORE_HELPER_IMAGE")),
			KubernetesRestoreHelperNamespace:      strings.TrimSpace(os.Getenv("MYCELD_BACKUP_KUBERNETES_RESTORE_HELPER_NAMESPACE")),
			KubernetesRestoreHelperServiceAccount: strings.TrimSpace(os.Getenv("MYCELD_BACKUP_KUBERNETES_RESTORE_HELPER_SERVICE_ACCOUNT")),
			KubernetesRestoreScaleDownStatefulSet: parseBoolEnvDefault(os.Getenv("MYCELD_BACKUP_KUBERNETES_RESTORE_STATEFULSET_SCALE_DOWN_ENABLED"), true),
			KubernetesRestoreProvisionPVCs:        parseBoolEnvDefault(os.Getenv("MYCELD_BACKUP_KUBERNETES_RESTORE_PVC_PROVISIONING_ENABLED"), true),
			KubernetesRestoreReplaceExistingPVCs:  parseBoolEnvDefault(os.Getenv("MYCELD_BACKUP_KUBERNETES_RESTORE_PVC_REPLACEMENT_ENABLED"), false),
			KubernetesRestorePVCStorageClassName:  strings.TrimSpace(os.Getenv("MYCELD_BACKUP_KUBERNETES_RESTORE_PVC_STORAGE_CLASS")),
			KubernetesRestorePVCStorageRequest:    strings.TrimSpace(os.Getenv("MYCELD_BACKUP_KUBERNETES_RESTORE_PVC_STORAGE_REQUEST")),
			KubernetesRestorePVCAccessModes:       parseCSVEnv(os.Getenv("MYCELD_BACKUP_KUBERNETES_RESTORE_PVC_ACCESS_MODES")),
			KubernetesSnapshotCaptureEnabled:      parseBoolEnvDefault(os.Getenv("MYCELD_BACKUP_KUBERNETES_SNAPSHOT_CAPTURE_ENABLED"), false),
			KubernetesSnapshotClassName:           strings.TrimSpace(os.Getenv("MYCELD_BACKUP_KUBERNETES_SNAPSHOT_CLASS")),
			KubernetesSnapshotSourcePVCTemplate:   strings.TrimSpace(os.Getenv("MYCELD_BACKUP_KUBERNETES_SNAPSHOT_SOURCE_PVC_TEMPLATE")),
			KubernetesSnapshotDeleteOnCompletion:  parseBoolEnvDefault(os.Getenv("MYCELD_BACKUP_KUBERNETES_SNAPSHOT_DELETE_ON_COMPLETION"), true),
		},
		SemanticMaintenance: SemanticMaintenanceConfig{
			Enabled:                    parseBoolEnvDefault(os.Getenv("MYCELD_SEMANTIC_MAINTENANCE_ENABLED"), true),
			DirtyCooldown:              parseDurationEnv(os.Getenv("MYCELD_SEMANTIC_DIRTY_COOLDOWN"), DefaultSemanticDirtyCooldown),
			AnalyzerInterval:           parseDurationEnv(os.Getenv("MYCELD_SEMANTIC_ANALYZER_INTERVAL"), DefaultSemanticAnalyzerInterval),
			WorkerInterval:             parseDurationEnv(os.Getenv("MYCELD_SEMANTIC_WORKER_INTERVAL"), DefaultSemanticWorkerInterval),
			WorkerCount:                parseIntEnv(os.Getenv("MYCELD_SEMANTIC_WORKER_COUNT"), DefaultSemanticWorkerCount),
			MaxBatchSize:               parseIntEnv(os.Getenv("MYCELD_SEMANTIC_MAX_BATCH_SIZE"), DefaultSemanticMaxBatchSize),
			MaxConcurrentProviderCalls: parseIntEnv(os.Getenv("MYCELD_SEMANTIC_MAX_CONCURRENT_PROVIDER_CALLS"), DefaultSemanticMaxConcurrentProvider),
			MaxRequestsPerMinute:       parseIntEnv(os.Getenv("MYCELD_SEMANTIC_MAX_REQUESTS_PER_MINUTE"), DefaultSemanticMaxRequestsPerMinute),
			MaxTokensPerMinute:         parseIntEnv(os.Getenv("MYCELD_SEMANTIC_MAX_TOKENS_PER_MINUTE"), DefaultSemanticMaxTokensPerMinute),
			ProviderDefaults: SemanticThrottleConfig{
				MaxConcurrentCalls:   parseIntEnv(os.Getenv("MYCELD_SEMANTIC_PROVIDER_MAX_CONCURRENT_CALLS"), DefaultSemanticProviderConcurrent),
				MaxRequestsPerMinute: parseIntEnv(os.Getenv("MYCELD_SEMANTIC_PROVIDER_MAX_REQUESTS_PER_MINUTE"), DefaultSemanticMaxRequestsPerMinute),
				MaxTokensPerMinute:   parseIntEnv(os.Getenv("MYCELD_SEMANTIC_PROVIDER_MAX_TOKENS_PER_MINUTE"), DefaultSemanticMaxTokensPerMinute),
			},
			CredentialDefaults: SemanticThrottleConfig{
				MaxConcurrentCalls:   parseIntEnv(os.Getenv("MYCELD_SEMANTIC_CREDENTIAL_MAX_CONCURRENT_CALLS"), DefaultSemanticCredentialConcurrent),
				MaxRequestsPerMinute: parseIntEnv(os.Getenv("MYCELD_SEMANTIC_CREDENTIAL_MAX_REQUESTS_PER_MINUTE"), DefaultSemanticCredentialRequestsPerMin),
				MaxTokensPerMinute:   parseIntEnv(os.Getenv("MYCELD_SEMANTIC_CREDENTIAL_MAX_TOKENS_PER_MINUTE"), DefaultSemanticCredentialTokensPerMin),
			},
		},
	}
	if strings.TrimSpace(os.Getenv("MYCELD_LOG_MAX_BYTES")) != "" && cfg.LogMaxBytes <= 0 {
		return Config{}, fmt.Errorf("MYCELD_LOG_MAX_BYTES must be positive")
	}
	if strings.TrimSpace(os.Getenv("MYCELD_LOG_MAX_FILES")) != "" && cfg.LogMaxFiles <= 0 {
		return Config{}, fmt.Errorf("MYCELD_LOG_MAX_FILES must be positive")
	}
	if strings.EqualFold(strings.TrimSpace(cfg.Cluster.RaftCompactionMode), "conservative") &&
		cfg.Cluster.RaftSnapshotEntries == 0 && cfg.Cluster.RaftSnapshotInterval == 0 && cfg.Cluster.RaftSnapshotMaxLogBytes == 0 &&
		strings.TrimSpace(os.Getenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_ENTRIES")) != "" &&
		strings.TrimSpace(os.Getenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_INTERVAL")) != "" &&
		strings.TrimSpace(os.Getenv("MYCELD_CLUSTER_RAFT_SNAPSHOT_MAX_LOG_BYTES")) != "" {
		return Config{}, fmt.Errorf("conservative Raft snapshot policy requires an entry, interval, or log-byte trigger")
	}
	return cfg, cfg.Validate()
}

func DefaultAccessTokenSigningSecretFile(dataDir string) string {
	return filepath.Join(strings.TrimSpace(dataDir), "secrets", DefaultAccessTokenSigningSecretFileName)
}

func DefaultDataDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return "", fmt.Errorf("could not resolve home directory for default MYCELD_DATA_DIR")
	}
	return filepath.Join(home, "mycel_data"), nil
}

func (c Config) Normalize() Config {
	c.DataDir = strings.TrimSpace(c.DataDir)
	if strings.TrimSpace(c.AccessTokenSigningSecretB64) == "" && strings.TrimSpace(c.AccessTokenSigningSecretFile) == "" && c.DataDir != "" {
		c.AccessTokenSigningSecretFile = DefaultAccessTokenSigningSecretFile(c.DataDir)
	}
	if c.LogMaxBytes == 0 {
		c.LogMaxBytes = DefaultLogMaxBytes
	}
	if c.LogMaxFiles == 0 {
		c.LogMaxFiles = DefaultLogMaxFiles
	}
	if c.Search.HybridRRFK == 0 {
		c.Search.HybridRRFK = DefaultSearchHybridRRFK
	}
	if c.GraphTransaction.MaxOperations == 0 {
		c.GraphTransaction.MaxOperations = DefaultGraphTransactionMaxOperations
	}
	if c.GraphTransaction.MaxCommandBytes == 0 {
		c.GraphTransaction.MaxCommandBytes = DefaultGraphTransactionMaxCommandBytes
	}
	if c.GraphTransaction.MaxStagedBytes == 0 {
		c.GraphTransaction.MaxStagedBytes = DefaultGraphTransactionMaxStagedBytes
	}
	if c.GraphTransaction.MaxAge == 0 {
		c.GraphTransaction.MaxAge = DefaultGraphTransactionMaxAge
	}
	compactionMode := strings.ToLower(strings.TrimSpace(c.Cluster.RaftCompactionMode))
	if compactionMode == "" {
		compactionMode = DefaultClusterRaftCompactionMode
	}
	if compactionMode == "conservative" && c.Cluster.RaftSnapshotEntries == 0 && c.Cluster.RaftSnapshotInterval == 0 && c.Cluster.RaftSnapshotMaxLogBytes == 0 {
		c.Cluster.RaftSnapshotEntries = DefaultClusterRaftSnapshotEntries
		c.Cluster.RaftSnapshotInterval = DefaultClusterRaftSnapshotInterval
		c.Cluster.RaftSnapshotMaxLogBytes = DefaultClusterRaftSnapshotMaxLogBytes
		if c.Cluster.RaftSnapshotMinRetainEntries == 0 {
			c.Cluster.RaftSnapshotMinRetainEntries = DefaultClusterRaftSnapshotMinRetainEntries
		}
	}
	return c
}

func (c Config) Validate() error {
	c = c.Normalize()
	if strings.TrimSpace(c.DataDir) == "" {
		return fmt.Errorf("MYCELD_DATA_DIR must not be empty")
	}
	switch strings.ToLower(strings.TrimSpace(c.Mode)) {
	case "standalone", "mesh":
	default:
		return fmt.Errorf("MYCELD_MODE must be standalone or mesh")
	}
	switch strings.ToLower(strings.TrimSpace(c.LogLevel)) {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("MYCELD_LOG_LEVEL must be debug, info, warn, or error")
	}
	switch strings.ToLower(strings.TrimSpace(c.LogFormat)) {
	case "text", "json":
	default:
		return fmt.Errorf("MYCELD_LOG_FORMAT must be text or json")
	}
	if c.LogMaxBytes <= 0 {
		return fmt.Errorf("MYCELD_LOG_MAX_BYTES must be positive")
	}
	if c.LogMaxFiles <= 0 {
		return fmt.Errorf("MYCELD_LOG_MAX_FILES must be positive")
	}
	if strings.TrimSpace(c.GRPCAddr) == "" {
		return fmt.Errorf("MYCELD_GRPC_ADDR must not be empty")
	}
	if err := ValidateHealthAddr(c.HealthAddr); err != nil {
		return err
	}
	if strings.TrimSpace(c.BootstrapAdminUsername) != "" && c.BootstrapAdminPassword == "" {
		return fmt.Errorf("MYCELD_BOOTSTRAP_ADMIN_PASSWORD must be set when MYCELD_BOOTSTRAP_ADMIN_USERNAME is set")
	}
	certSet := strings.TrimSpace(c.TLSCertFile) != ""
	keySet := strings.TrimSpace(c.TLSKeyFile) != ""
	if certSet != keySet {
		return fmt.Errorf("MYCELD_TLS_CERT_FILE and MYCELD_TLS_KEY_FILE must be set together")
	}
	if strings.TrimSpace(c.TLSClientCAFile) != "" && !certSet {
		return fmt.Errorf("MYCELD_TLS_CLIENT_CA_FILE requires MYCELD_TLS_CERT_FILE and MYCELD_TLS_KEY_FILE")
	}
	if c.TLSRequireClientCert && strings.TrimSpace(c.TLSClientCAFile) == "" {
		return fmt.Errorf("MYCELD_TLS_REQUIRE_CLIENT_CERT requires MYCELD_TLS_CLIENT_CA_FILE")
	}
	peerCASet := strings.TrimSpace(c.Cluster.PeerTLSCAFile) != ""
	peerCertSet := strings.TrimSpace(c.Cluster.PeerTLSCertFile) != ""
	peerKeySet := strings.TrimSpace(c.Cluster.PeerTLSKeyFile) != ""
	if peerCertSet != peerKeySet {
		return fmt.Errorf("MYCELD_CLUSTER_PEER_TLS_CERT_FILE and MYCELD_CLUSTER_PEER_TLS_KEY_FILE must be set together")
	}
	if peerCertSet && !peerCASet {
		return fmt.Errorf("peer TLS client credentials require MYCELD_CLUSTER_PEER_TLS_CA_FILE")
	}
	if peerCASet && !certSet {
		return fmt.Errorf("MYCELD_CLUSTER_PEER_TLS_CA_FILE requires TLS on the shared daemon listener")
	}
	if certSet && len(c.Cluster.RaftNodeAddrs) > 1 && !peerCASet {
		return fmt.Errorf("TLS on a multi-node Raft listener requires MYCELD_CLUSTER_PEER_TLS_CA_FILE")
	}
	if peerCASet && c.TLSRequireClientCert && !peerCertSet {
		return fmt.Errorf("peer TLS with required client certificates needs MYCELD_CLUSTER_PEER_TLS_CERT_FILE and MYCELD_CLUSTER_PEER_TLS_KEY_FILE")
	}
	if c.AccessTokenTTL < 0 {
		return fmt.Errorf("MYCELD_ACCESS_TOKEN_TTL must be positive")
	}
	if strings.TrimSpace(c.AccessTokenSigningSecretB64) != "" {
		decoded, err := base64.RawStdEncoding.DecodeString(strings.TrimSpace(c.AccessTokenSigningSecretB64))
		if err != nil {
			decoded, err = base64.StdEncoding.DecodeString(strings.TrimSpace(c.AccessTokenSigningSecretB64))
		}
		if err != nil {
			return fmt.Errorf("MYCELD_ACCESS_TOKEN_SIGNING_SECRET_B64 must be base64 encoded")
		}
		if len(decoded) < 32 {
			return fmt.Errorf("MYCELD_ACCESS_TOKEN_SIGNING_SECRET_B64 must decode to at least 32 bytes")
		}
	} else if strings.TrimSpace(c.AccessTokenSigningSecretFile) == "" {
		return fmt.Errorf("MYCELD_ACCESS_TOKEN_SIGNING_SECRET_FILE must not be empty when MYCELD_ACCESS_TOKEN_SIGNING_SECRET_B64 is not set")
	}
	if err := c.SemanticMaintenance.Validate(); err != nil {
		return err
	}
	if err := c.Search.Validate(); err != nil {
		return err
	}
	if err := c.Backup.Validate(); err != nil {
		return err
	}
	if err := c.WAL.Validate(); err != nil {
		return err
	}
	if err := c.GraphCheckpoint.Validate(); err != nil {
		return err
	}
	if err := c.GraphTransaction.Validate(); err != nil {
		return err
	}
	if err := c.Encryption.Validate(); err != nil {
		return err
	}
	if err := c.Blob.Validate(); err != nil {
		return err
	}
	if err := c.Cluster.Validate(); err != nil {
		return err
	}
	return nil
}

func (c SearchConfig) Validate() error {
	if c.HybridRRFK < 0 {
		return fmt.Errorf("MYCELD_SEARCH_HYBRID_RRF_K must be greater than zero when set")
	}
	return nil
}

func (c BlobConfig) Validate() error {
	backend := strings.ToLower(strings.TrimSpace(c.Backend))
	if backend == "" {
		backend = DefaultBlobBackend
	}
	switch backend {
	case "local":
		return nil
	case "object_store":
		provider := strings.ToLower(strings.TrimSpace(c.ObjectStoreProvider))
		if provider == "" {
			provider = "s3-compatible"
		}
		if provider != "s3-compatible" {
			return fmt.Errorf("MYCELD_BLOB_OBJECT_STORE_PROVIDER must be s3-compatible")
		}
		if strings.TrimSpace(c.S3Bucket) == "" {
			return fmt.Errorf("MYCELD_BLOB_OBJECT_STORE_BUCKET is required when MYCELD_BLOB_BACKEND=object_store")
		}
		return nil
	case "s3":
		return fmt.Errorf("MYCELD_BLOB_BACKEND=s3 is no longer supported; use MYCELD_BLOB_BACKEND=object_store with MYCELD_BLOB_OBJECT_STORE_PROVIDER=s3-compatible and MYCELD_BLOB_OBJECT_STORE_* settings")
	default:
		return fmt.Errorf("MYCELD_BLOB_BACKEND must be local or object_store")
	}
}

func (c ClusterConfig) Validate() error {
	if err := validateClusterAddr("MYCELD_CLUSTER_BACKEND_ADVERTISE_ADDR", c.BackendAdvertiseAddr); err != nil {
		return err
	}
	if c.DiscoveryInterval < 0 {
		return fmt.Errorf("MYCELD_CLUSTER_DISCOVERY_INTERVAL must be positive")
	}
	nodeCount := c.RaftNodeCount
	if nodeCount == 0 {
		nodeCount = DefaultClusterRaftNodeCount
	}
	partitionCount := c.RaftPartitionCount
	if partitionCount == 0 {
		partitionCount = DefaultClusterRaftPartitionCount
	}
	replicaFactor := c.RaftReplicaFactor
	if replicaFactor == 0 {
		replicaFactor = DefaultClusterRaftReplicaFactor
	}
	if nodeCount <= 0 {
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_NODE_COUNT must be positive")
	}
	if partitionCount <= 0 {
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_PARTITION_COUNT must be positive")
	}
	if replicaFactor <= 0 {
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_REPLICA_FACTOR must be positive")
	}
	if replicaFactor > nodeCount {
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_REPLICA_FACTOR must not exceed MYCELD_CLUSTER_RAFT_NODE_COUNT")
	}
	localNodeID := c.RaftLocalNodeID
	if localNodeID == 0 {
		localNodeID = DefaultClusterRaftLocalNodeID
	}
	if localNodeID <= 0 || localNodeID > nodeCount {
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_LOCAL_NODE_ID must be between 1 and MYCELD_CLUSTER_RAFT_NODE_COUNT")
	}
	electionTick := c.RaftElectionTick
	if electionTick == 0 {
		electionTick = DefaultClusterRaftElectionTick
	}
	heartbeatTick := c.RaftHeartbeatTick
	if heartbeatTick == 0 {
		heartbeatTick = DefaultClusterRaftHeartbeatTick
	}
	if electionTick <= 0 {
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_ELECTION_TICK must be positive")
	}
	if heartbeatTick <= 0 {
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_HEARTBEAT_TICK must be positive")
	}
	if heartbeatTick >= electionTick {
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_HEARTBEAT_TICK must be less than MYCELD_CLUSTER_RAFT_ELECTION_TICK")
	}
	if c.RaftSendTimeout < 0 {
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_SEND_TIMEOUT must be positive")
	}
	mode := strings.ToLower(strings.TrimSpace(c.RaftCompactionMode))
	if mode == "" {
		mode = DefaultClusterRaftCompactionMode
	}
	switch mode {
	case "off", "conservative":
	default:
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_COMPACTION_MODE must be off or conservative")
	}
	if c.RaftSnapshotEntries < 0 {
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_SNAPSHOT_ENTRIES must be positive")
	}
	if c.RaftSnapshotInterval < 0 {
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_SNAPSHOT_INTERVAL must be positive")
	}
	if c.RaftSnapshotMaxLogBytes < 0 {
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_SNAPSHOT_MAX_LOG_BYTES must be positive")
	}
	if c.RaftSnapshotMinRetainEntries < 0 {
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_SNAPSHOT_MIN_RETAIN_ENTRIES must be positive")
	}
	if mode == "conservative" && c.RaftSnapshotEntries == 0 && c.RaftSnapshotInterval == 0 && c.RaftSnapshotMaxLogBytes == 0 {
		return fmt.Errorf("conservative Raft snapshot policy requires an entry, interval, or log-byte trigger")
	}
	if mode == "conservative" && c.RaftSnapshotEntries > 0 && c.RaftSnapshotMinRetainEntries >= c.RaftSnapshotEntries {
		return fmt.Errorf("MYCELD_CLUSTER_RAFT_SNAPSHOT_MIN_RETAIN_ENTRIES must be lower than MYCELD_CLUSTER_RAFT_SNAPSHOT_ENTRIES")
	}
	if len(c.RaftNodeAddrs) > 0 {
		if len(c.RaftNodeAddrs) != nodeCount {
			return fmt.Errorf("MYCELD_CLUSTER_RAFT_NODE_ADDRS must contain one host:port per raft node")
		}
		for _, addr := range c.RaftNodeAddrs {
			if err := validateClusterAddr("MYCELD_CLUSTER_RAFT_NODE_ADDRS", addr); err != nil {
				return err
			}
		}
		if nodeCount > 1 && strings.TrimSpace(c.BackendAuthToken) == "" {
			return fmt.Errorf("MYCELD_CLUSTER_BACKEND_AUTH_TOKEN is required for multi-node raft clusters")
		}
	}
	return nil
}

// ValidateHealthAddr restricts the unauthenticated probe to loopback. An
// empty address disables the listener; port zero requests an ephemeral port.
func ValidateHealthAddr(addr string) error {
	if addr == "" {
		return nil
	}
	host, port, err := net.SplitHostPort(addr)
	if err == nil && net.ParseIP(host).IsLoopback() {
		if _, err := strconv.ParseUint(port, 10, 16); err == nil {
			return nil
		}
	}
	return fmt.Errorf("MYCELD_HEALTH_ADDR must be a numeric loopback address with a port")
}

func validateClusterAddr(name string, addr string) error {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return nil
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%s must be host:port", name)
	}
	if strings.TrimSpace(host) == "" || strings.TrimSpace(port) == "" {
		return fmt.Errorf("%s must include host and port", name)
	}
	p, err := strconv.Atoi(port)
	if err != nil || p <= 0 || p > 65535 {
		return fmt.Errorf("%s port must be valid", name)
	}
	host = strings.Trim(host, "[]")
	if host == "0.0.0.0" || host == "::" {
		return fmt.Errorf("%s must not use wildcard host", name)
	}
	return nil
}

func (c WALConfig) Validate() error {
	if c.SegmentBytes < 0 {
		return fmt.Errorf("MYCELD_WAL_SEGMENT_BYTES must be positive")
	}
	switch strings.ToLower(strings.TrimSpace(c.SyncPolicy)) {
	case "", "always":
		return nil
	default:
		return fmt.Errorf("MYCELD_WAL_SYNC_POLICY must be always")
	}
}

func (c GraphTransactionConfig) Validate() error {
	if c.MaxOperations <= 0 {
		return fmt.Errorf("MYCELD_GRAPH_TRANSACTION_MAX_OPERATIONS must be positive")
	}
	if c.MaxCommandBytes <= 0 {
		return fmt.Errorf("MYCELD_GRAPH_TRANSACTION_MAX_COMMAND_BYTES must be positive")
	}
	if c.MaxStagedBytes <= 0 {
		return fmt.Errorf("MYCELD_GRAPH_TRANSACTION_MAX_STAGED_BYTES must be positive")
	}
	if c.MaxAge <= 0 {
		return fmt.Errorf("MYCELD_GRAPH_TRANSACTION_MAX_AGE must be positive")
	}
	return nil
}

func (c GraphCheckpointConfig) Validate() error {
	if c.AutoInterval < 0 {
		return fmt.Errorf("MYCELD_GRAPH_CHECKPOINT_AUTO_INTERVAL must be positive")
	}
	if c.AutoRevisions < 0 {
		return fmt.Errorf("MYCELD_GRAPH_CHECKPOINT_AUTO_REVISIONS must be positive")
	}
	if c.AutoTimeout < 0 {
		return fmt.Errorf("MYCELD_GRAPH_CHECKPOINT_AUTO_TIMEOUT must be positive")
	}
	if c.AutoEnabled {
		if c.AutoInterval == 0 {
			return fmt.Errorf("MYCELD_GRAPH_CHECKPOINT_AUTO_INTERVAL must be greater than zero when automatic graph checkpoints are enabled")
		}
		if c.AutoRevisions == 0 {
			return fmt.Errorf("MYCELD_GRAPH_CHECKPOINT_AUTO_REVISIONS must be greater than zero when automatic graph checkpoints are enabled")
		}
		if c.AutoTimeout == 0 {
			return fmt.Errorf("MYCELD_GRAPH_CHECKPOINT_AUTO_TIMEOUT must be greater than zero when automatic graph checkpoints are enabled")
		}
	}
	return nil
}

func (c BackupConfig) Validate() error {
	if c.Interval < 0 {
		return fmt.Errorf("MYCELD_BACKUP_INTERVAL must be positive")
	}
	if c.RetentionCount < 0 {
		return fmt.Errorf("MYCELD_BACKUP_RETENTION_COUNT must be positive")
	}
	if c.QuiesceDrainTimeout < 0 {
		return fmt.Errorf("MYCELD_BACKUP_QUIESCE_DRAIN_TIMEOUT must be positive")
	}
	if c.BackupTimeout < 0 {
		return fmt.Errorf("MYCELD_BACKUP_TIMEOUT must be positive")
	}
	if c.RetryAfter < 0 {
		return fmt.Errorf("MYCELD_BACKUP_RETRY_AFTER must be positive")
	}
	if c.StatusHistoryLimit < 0 {
		return fmt.Errorf("MYCELD_BACKUP_STATUS_HISTORY_LIMIT must be positive")
	}
	if compression := strings.ToLower(strings.TrimSpace(c.Compression)); compression != "" && compression != "zip" {
		return fmt.Errorf("MYCELD_BACKUP_COMPRESSION must be zip")
	}
	if c.KubernetesRestoreHelperEnabled && strings.TrimSpace(c.KubernetesRestoreHelperImage) == "" {
		return fmt.Errorf("MYCELD_BACKUP_KUBERNETES_RESTORE_HELPER_IMAGE is required when MYCELD_BACKUP_KUBERNETES_RESTORE_HELPER_ENABLED=true")
	}
	if c.KubernetesRestoreHelperEnabled && len(c.KubernetesRestorePVCAccessModes) == 0 {
		c.KubernetesRestorePVCAccessModes = []string{"ReadWriteOnce"}
	}
	for _, mode := range c.KubernetesRestorePVCAccessModes {
		if strings.TrimSpace(mode) == "" {
			return fmt.Errorf("MYCELD_BACKUP_KUBERNETES_RESTORE_PVC_ACCESS_MODES must not contain empty values")
		}
	}
	if c.KubernetesRestoreReplaceExistingPVCs && !c.KubernetesRestoreProvisionPVCs {
		return fmt.Errorf("MYCELD_BACKUP_KUBERNETES_RESTORE_PVC_REPLACEMENT_ENABLED requires MYCELD_BACKUP_KUBERNETES_RESTORE_PVC_PROVISIONING_ENABLED=true")
	}
	if c.KubernetesRestoreReplaceExistingPVCs && !c.KubernetesRestoreScaleDownStatefulSet {
		return fmt.Errorf("MYCELD_BACKUP_KUBERNETES_RESTORE_PVC_REPLACEMENT_ENABLED requires MYCELD_BACKUP_KUBERNETES_RESTORE_STATEFULSET_SCALE_DOWN_ENABLED=true")
	}
	return nil
}

func (c SemanticMaintenanceConfig) Validate() error {
	if c.DirtyCooldown < 0 {
		return fmt.Errorf("MYCELD_SEMANTIC_DIRTY_COOLDOWN must be positive")
	}
	if c.AnalyzerInterval < 0 {
		return fmt.Errorf("MYCELD_SEMANTIC_ANALYZER_INTERVAL must be positive")
	}
	if c.WorkerInterval < 0 {
		return fmt.Errorf("MYCELD_SEMANTIC_WORKER_INTERVAL must be positive")
	}
	for name, value := range map[string]int{
		"MYCELD_SEMANTIC_WORKER_COUNT":                       c.WorkerCount,
		"MYCELD_SEMANTIC_MAX_BATCH_SIZE":                     c.MaxBatchSize,
		"MYCELD_SEMANTIC_MAX_CONCURRENT_PROVIDER_CALLS":      c.MaxConcurrentProviderCalls,
		"MYCELD_SEMANTIC_MAX_REQUESTS_PER_MINUTE":            c.MaxRequestsPerMinute,
		"MYCELD_SEMANTIC_MAX_TOKENS_PER_MINUTE":              c.MaxTokensPerMinute,
		"MYCELD_SEMANTIC_PROVIDER_MAX_CONCURRENT_CALLS":      c.ProviderDefaults.MaxConcurrentCalls,
		"MYCELD_SEMANTIC_PROVIDER_MAX_REQUESTS_PER_MINUTE":   c.ProviderDefaults.MaxRequestsPerMinute,
		"MYCELD_SEMANTIC_PROVIDER_MAX_TOKENS_PER_MINUTE":     c.ProviderDefaults.MaxTokensPerMinute,
		"MYCELD_SEMANTIC_CREDENTIAL_MAX_CONCURRENT_CALLS":    c.CredentialDefaults.MaxConcurrentCalls,
		"MYCELD_SEMANTIC_CREDENTIAL_MAX_REQUESTS_PER_MINUTE": c.CredentialDefaults.MaxRequestsPerMinute,
		"MYCELD_SEMANTIC_CREDENTIAL_MAX_TOKENS_PER_MINUTE":   c.CredentialDefaults.MaxTokensPerMinute,
	} {
		if value < 0 {
			return fmt.Errorf("%s must be positive", name)
		}
	}
	return nil
}

func parseBoolEnv(value string) bool {
	return parseBoolEnvDefault(value, false)
}

func parseBoolEnvDefault(value string, fallback bool) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "true", "yes", "y", "on":
		return true
	case "0", "false", "no", "n", "off":
		return false
	default:
		return fallback
	}
}

func parseDurationEnv(value string, fallback time.Duration) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return fallback
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return -1
	}
	return d
}

func parseIntEnv(value string, fallback int) int {
	value = strings.TrimSpace(value)
	if value == "" {
		return fallback
	}
	i, err := strconv.Atoi(value)
	if err != nil {
		return -1
	}
	return i
}

func parseFloatEnv(value string, fallback float64) float64 {
	value = strings.TrimSpace(value)
	if value == "" {
		return fallback
	}
	f, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return -1
	}
	return f
}

func parseCSVEnv(value string) []string {
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func valueOrDefault(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return strings.TrimSpace(value)
}
