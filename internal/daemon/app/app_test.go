package app

import (
	"archive/zip"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	backupcore "github.com/myceldb/mycel/internal/backup"
	"github.com/myceldb/mycel/internal/daemon/config"
	daemonruntime "github.com/myceldb/mycel/internal/daemon/runtime"
	"github.com/myceldb/mycel/internal/encryption"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	identityservice "github.com/myceldb/mycel/internal/identity/service"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gopkg.in/yaml.v3"
)

func TestRetryAuthoritativeBootstrapStepRetriesLeaderUnavailability(t *testing.T) {
	t.Parallel()
	attempts := 0
	err := retryAuthoritativeBootstrapStep(context.Background(), true, "bootstrap test", time.Second, 10*time.Millisecond, func(ctx context.Context) error {
		attempts++
		switch attempts {
		case 1:
			<-ctx.Done()
			return ctx.Err()
		case 2:
			return status.Error(codes.Unavailable, "leader unavailable")
		default:
			return nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
}

func TestRetryAuthoritativeBootstrapStepDoesNotRetryStandaloneFailure(t *testing.T) {
	t.Parallel()
	attempts := 0
	err := retryAuthoritativeBootstrapStep(context.Background(), false, "bootstrap test", time.Second, 10*time.Millisecond, func(context.Context) error {
		attempts++
		return status.Error(codes.Unavailable, "standalone failure")
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("error = %v, want unavailable", err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
}

func TestDockerPublicationPromotesAnAcceptedIndex(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	dockerfile := readFile(t, filepath.Join(root, "Dockerfile"))
	for _, required := range []string{
		`org.opencontainers.image.source="https://github.com/MycelDB/mycel"`,
		`org.opencontainers.image.revision="${SOURCE_REVISION}"`,
		`io.myceldb.source.dirty="${SOURCE_DIRTY}"`,
		`io.myceldb.build.context-digest="${BUILD_CONTEXT_DIGEST}"`,
		`io.myceldb.build.command="${BUILD_IDENTITY}"`,
	} {
		if !strings.Contains(dockerfile, required) {
			t.Fatalf("Dockerfile missing provenance label %q", required)
		}
	}
	var workflow struct {
		On map[string]struct {
			Inputs map[string]struct {
				Required bool `yaml:"required"`
			} `yaml:"inputs"`
		} `yaml:"on"`
		Jobs map[string]struct {
			If    string `yaml:"if"`
			Steps []struct {
				Run  string `yaml:"run"`
				Uses string `yaml:"uses"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(readFile(t, filepath.Join(root, ".github", "workflows", "dockerhub.yml"))), &workflow); err != nil {
		t.Fatal(err)
	}
	dispatch, ok := workflow.On["workflow_dispatch"]
	if !ok || len(workflow.On) != 1 {
		t.Fatal("publication must be explicitly dispatched, not triggered by a tag push")
	}
	for _, input := range []string{"release_ref", "accepted_image", "release_manifest_sha256"} {
		if !dispatch.Inputs[input].Required {
			t.Fatalf("publication must require %s", input)
		}
	}
	job := workflow.Jobs["dockerhub"]
	if job.If != "github.ref == 'refs/heads/main'" {
		t.Fatal("publication must dispatch from main")
	}
	var commands strings.Builder
	for _, workflowJob := range workflow.Jobs {
		for _, step := range workflowJob.Steps {
			if strings.Contains(step.Uses, "build-push-action") || strings.Contains(step.Run, "docker build") || strings.Contains(step.Run, "myceldb/mycel:latest") {
				t.Fatal("publication must not build a new image or move latest")
			}
		}
	}
	for _, step := range job.Steps {
		commands.WriteString(step.Run)
		commands.WriteByte('\n')
	}
	for _, required := range []string{
		`git merge-base --is-ancestor HEAD origin/main`,
		`.release/mycel-api-ref`,
		`bash mycel/scripts/promoteAcceptedDockerImage.sh "$RELEASE_REF" "$ACCEPTED_IMAGE" "$daemon_revision" "$context_digest"`,
	} {
		if !strings.Contains(commands.String(), required) {
			t.Fatalf("Docker workflow missing promotion guard %q", required)
		}
	}
}

func TestAutomationGraphConsumerProjectionPreservesAuthenticatedOrigin(t *testing.T) {
	spec := automationGraphConsumerSpec()
	if spec.ConsumerName != "automation" || !spec.Lossless {
		t.Fatalf("consumer spec=%+v", spec)
	}
	if !spec.Projection.IncludeRevision || !spec.Projection.IncludeOrigin || !spec.Projection.IncludeNewNodeSnapshot || !spec.Projection.IncludeOldNodeSnapshot {
		t.Fatalf("automation projection=%+v", spec.Projection)
	}
	if len(spec.Filter.EventTypes) != 2 {
		t.Fatalf("event types=%v", spec.Filter.EventTypes)
	}
	projected := (graphchange.CommittedEvent{Origin: graphchange.OriginMetadata{PrincipalID: "authenticated-writer"}}).ApplyProjection(spec.Projection)
	if projected.Origin.PrincipalID != "authenticated-writer" {
		t.Fatalf("projected origin=%+v", projected.Origin)
	}
}

func TestInitializeCreatesDataAndLogDirs(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "mycel-data")
	cfg := config.Config{DataDir: dataDir, Mode: "mesh", LogLevel: "debug", LogFormat: "text", GRPCAddr: "127.0.0.1:0"}

	rt, err := Initialize(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Initialize() error = %v", err)
	}
	if _, ok := rt.Service(identityservice.PrincipalModuleName); !ok {
		t.Fatalf("expected identity service to be registered, got services: %#v", rt.ServicesByName)
	}
	statuses := rt.ServiceStatuses(context.Background())
	if len(statuses) == 0 {
		t.Fatal("expected service statuses to be collected")
	}
	if !hasServiceStatus(statuses, "semantic") || !hasServiceStatus(statuses, "backup") {
		t.Fatalf("expected semantic and backup service statuses, got %#v", statuses)
	}
	if err := rt.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	assertDir(t, dataDir)
	assertDir(t, filepath.Join(dataDir, "log"))
	assertDir(t, filepath.Join(dataDir, "identity"))
	assertDir(t, filepath.Join(dataDir, "identity", "sessions"))
	assertFile(t, filepath.Join(dataDir, "log", LogFilename))
	assertFile(t, filepath.Join(dataDir, "identity", "store.json"))

	logContent := readFile(t, rt.LogPath)
	for _, want := range []string{"daemon startup begins", "data directory ready", "log directory ready", "initializing service", "daemon initialization complete"} {
		if !strings.Contains(logContent, want) {
			t.Fatalf("expected log %q, got:\n%s", want, logContent)
		}
	}
}

func TestInitializeClusteredDefersConsensusBootstrapUntilPeerServerStarts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := config.Config{
		DataDir:   t.TempDir(),
		Mode:      "mesh",
		LogLevel:  "debug",
		LogFormat: "text",
		NodeName:  "myceld-0",
		GRPCAddr:  "127.0.0.1:0",
		Cluster: config.ClusterConfig{
			Name:                 "startup-order-test",
			BackendAdvertiseAddr: "127.0.0.1:39091",
			BackendAuthToken:     "startup-order-token",
			RaftNodeCount:        3,
			RaftPartitionCount:   1,
			RaftReplicaFactor:    3,
			RaftLocalNodeID:      1,
			RaftNodeAddrs:        []string{"127.0.0.1:39091", "127.0.0.1:39092", "127.0.0.1:39093"},
		},
	}
	rt, err := Initialize(ctx, cfg)
	if err != nil {
		t.Fatalf("Initialize() should not wait for consensus-backed bootstrap before peer serving: %v", err)
	}
	defer rt.Close()
	principals, ok := daemonruntime.ServiceAs[*identityservice.PrincipalModule](rt, identityservice.PrincipalModuleName)
	if !ok {
		t.Fatal("principal service is not registered")
	}
	rows, err := principals.ListPrincipals(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row.Username == "admin" {
			t.Fatalf("bootstrap principal was created before peer serving: %+v", row)
		}
	}
}

func TestPhase8OfflineRestoreArchiveBootsDaemonAndListsResources(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "mycel-data")
	backupDir := filepath.Join(t.TempDir(), "backups")
	cfg := config.Config{DataDir: dataDir, Mode: "standalone", LogLevel: "debug", LogFormat: "text", GRPCAddr: "127.0.0.1:0"}
	rt, err := Initialize(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Initialize() error = %v", err)
	}
	mgr := backupcore.NewManager(backupcore.ManagerConfig{DataDir: dataDir, Policy: backupcore.Policy{BackupDir: backupDir, IncludeLogs: true}, Quiesce: rt.Quiesce})
	result, err := mgr.Trigger(context.Background(), backupcore.TriggerInput{Source: "restore-test"})
	if err != nil {
		_ = rt.Close()
		t.Fatalf("Trigger() error = %v", err)
	}
	if err := rt.Close(); err != nil {
		t.Fatalf("Close() original runtime error = %v", err)
	}

	restoredDir := filepath.Join(t.TempDir(), "restored")
	unzipArchive(t, result.ArchivePath, restoredDir)
	restored, err := Initialize(context.Background(), config.Config{DataDir: restoredDir, Mode: "standalone", LogLevel: "debug", LogFormat: "text", GRPCAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("Initialize(restored) error = %v", err)
	}
	defer restored.Close()
	identityService, ok := daemonruntime.ServiceAs[*identityservice.PrincipalModule](restored, identityservice.PrincipalModuleName)
	if !ok {
		t.Fatal("restored identity service is not registered")
	}
	principals, err := identityService.ListPrincipals(context.Background())
	if err != nil {
		t.Fatalf("ListPrincipals(restored) error = %v", err)
	}
	foundAdmin := false
	foundManagedGeneration := false
	for _, principal := range principals {
		foundAdmin = foundAdmin || principal.Username == "admin"
		foundManagedGeneration = foundManagedGeneration || principal.ID == principalservice.ServicePrincipalManagedGeneration
	}
	if !foundAdmin || !foundManagedGeneration {
		t.Fatalf("unexpected restored principals: %#v", principals)
	}
}

func TestInitializeWithWALEnabledOpensAndRecordsBootstrap(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "mycel-data")
	cfg := config.Config{DataDir: dataDir, Mode: "mesh", LogLevel: "debug", LogFormat: "text", GRPCAddr: "127.0.0.1:0", WAL: config.WALConfig{Enabled: true, SegmentBytes: 1024, SyncPolicy: "always"}}
	rt, err := Initialize(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Initialize() error = %v", err)
	}
	if rt.WAL == nil || rt.WALRegistry == nil || rt.WALRecovery == nil || rt.WALWaiter == nil {
		t.Fatalf("expected WAL runtime components to be initialized")
	}
	if got := rt.WAL.LastCommittedLSN(); got == 0 {
		t.Fatalf("LastCommittedLSN() = %v, want bootstrap WAL records", got)
	}
	if err := rt.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	assertDir(t, filepath.Join(dataDir, "wal"))
}

func TestInitializeWithWALBootstrapIsIdempotentAcrossRestart(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "mycel-data")
	cfg := config.Config{DataDir: dataDir, Mode: "standalone", LogLevel: "debug", LogFormat: "text", GRPCAddr: "127.0.0.1:0", WAL: config.WALConfig{Enabled: true, SegmentBytes: 1024, SyncPolicy: "always"}}
	rt, err := Initialize(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Initialize() error = %v", err)
	}
	firstLSN := rt.WAL.LastCommittedLSN()
	if err := rt.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	restarted, err := Initialize(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Initialize(restart) error = %v", err)
	}
	defer restarted.Close()
	if got := restarted.WAL.LastCommittedLSN(); got != firstLSN {
		t.Fatalf("LastCommittedLSN after restart = %v, want unchanged %v", got, firstLSN)
	}
}

func TestInitializeWithWALCorruptionFailsStartup(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "mycel-data")
	walDir := filepath.Join(dataDir, "wal")
	mgr, err := wal.Open(context.Background(), wal.Options{Dir: walDir, SegmentBytes: 1024})
	if err != nil {
		t.Fatal(err)
	}
	lsn, err := mgr.Append(context.Background(), wal.PendingRecord{Type: "unknown.v1", SchemaVersion: 1, Payload: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.Sync(context.Background(), lsn); err != nil {
		t.Fatal(err)
	}
	_ = mgr.Close()
	cfg := config.Config{DataDir: dataDir, Mode: "mesh", LogLevel: "debug", LogFormat: "text", GRPCAddr: "127.0.0.1:0", WAL: config.WALConfig{Enabled: true, SegmentBytes: 1024, SyncPolicy: "always"}}
	if _, err := Initialize(context.Background(), cfg); err == nil {
		t.Fatal("expected Initialize() to fail on unreplayable WAL record")
	}
}

func TestRunLogsStartupAndShutdown(t *testing.T) {
	dataDir := t.TempDir()
	cfg := config.Config{DataDir: dataDir, Mode: "mesh", LogLevel: "debug", LogFormat: "text", GRPCAddr: "127.0.0.1:0"}
	rt, err := Initialize(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Initialize() error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	rt.Logger.Info("daemon ready")
	logRuntimeConfiguration(rt.Logger, cfg, rt.LogPath, "127.0.0.1:12345")
	cancel()
	waitForShutdown(ctx, rt.Logger)
	rt.Logger.Info("daemon shutdown complete")
	if err := rt.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	logContent := readFile(t, filepath.Join(dataDir, "log", LogFilename))
	for _, want := range []string{"daemon startup begins", "daemon ready", "daemon runtime configuration", "data_dir=" + dataDir, "mode=mesh", "grpc_addr=127.0.0.1:12345", "log_path=" + filepath.Join(dataDir, "log", LogFilename), "log_level=debug", "log_format=text", "log_max_bytes=104857600", "log_max_files=7", "daemon shutdown begins", "daemon shutdown complete"} {
		if !strings.Contains(logContent, want) {
			t.Fatalf("expected log %q, got:\n%s", want, logContent)
		}
	}
}

func hasServiceStatus(statuses []daemonruntime.ServiceStatus, name string) bool {
	for _, status := range statuses {
		if status.Name == name {
			return true
		}
	}
	return false
}

func assertDir(t *testing.T, path string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat dir %s: %v", path, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", path)
	}
}

func assertFile(t *testing.T, path string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat file %s: %v", path, err)
	}
	if info.IsDir() {
		t.Fatalf("%s is a directory", path)
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file %s: %v", path, err)
	}
	return string(data)
}

func unzipArchive(t *testing.T, archivePath string, dst string) {
	t.Helper()
	reader, err := zip.OpenReader(archivePath)
	if err != nil {
		t.Fatalf("open archive %s: %v", archivePath, err)
	}
	defer reader.Close()
	for _, file := range reader.File {
		path := filepath.Join(dst, file.Name)
		if !strings.HasPrefix(filepath.Clean(path), filepath.Clean(dst)+string(filepath.Separator)) {
			t.Fatalf("archive entry escapes restore dir: %s", file.Name)
		}
		if file.FileInfo().IsDir() {
			if err := os.MkdirAll(path, file.Mode()); err != nil {
				t.Fatalf("mkdir restored dir %s: %v", path, err)
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatalf("mkdir restored parent %s: %v", path, err)
		}
		in, err := file.Open()
		if err != nil {
			t.Fatalf("open archive file %s: %v", file.Name, err)
		}
		out, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, file.Mode())
		if err != nil {
			_ = in.Close()
			t.Fatalf("create restored file %s: %v", path, err)
		}
		_, copyErr := io.Copy(out, in)
		closeInErr := in.Close()
		closeOutErr := out.Close()
		if copyErr != nil || closeInErr != nil || closeOutErr != nil {
			t.Fatalf("restore file %s failed: copy=%v closeIn=%v closeOut=%v", file.Name, copyErr, closeInErr, closeOutErr)
		}
	}
}

func TestInitializeEncryptionEnabledRejectsExistingPlaintextArtifactRoot(t *testing.T) {
	dataDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dataDir, "wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		DataDir:    dataDir,
		Mode:       "mesh",
		LogLevel:   "debug",
		LogFormat:  "text",
		GRPCAddr:   "127.0.0.1:0",
		Encryption: encryption.Config{AtRest: encryption.ModeEnabled, KEKProvider: encryption.ProviderStaticEnv, StaticKeyB64: "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="},
	}
	if _, err := Initialize(context.Background(), cfg); err == nil || !strings.Contains(err.Error(), "existing plaintext artifact path") {
		t.Fatalf("expected plaintext artifact rejection, got %v", err)
	}
}
