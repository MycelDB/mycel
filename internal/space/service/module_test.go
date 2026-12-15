package service

import (
	"context"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	config "github.com/myceldb/mycel/internal/runtime/runtimetest"
	daemonruntime "github.com/myceldb/mycel/internal/runtime/runtimetest"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestModuleAllowsStandaloneWrite(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	rt := &daemonruntime.Runtime{Config: config.Config{DataDir: dataDir}, LoggerValue: slog.Default()}
	m := NewModule()
	if result := m.Init(ctx, rt); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	if _, err := m.CreateSpaceWithResult(ctx, CreateSpaceInput{Name: "standalone", OwnerPrincipalID: testPrincipalID(t)}); err != nil {
		t.Fatalf("CreateSpaceWithResult() error = %v", err)
	}
}

func TestModuleWALCreateSpaceAppendsAndApplies(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	walManager, err := wal.Open(ctx, wal.Options{Dir: filepath.Join(dataDir, "wal"), SegmentBytes: 1024 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer walManager.Close()
	progress := wal.NewFileProgressStore(filepath.Join(dataDir, "meta", "wal", "progress.json"))
	waiter := wal.NewApplyWaiter()
	rt := &daemonruntime.Runtime{Config: config.Config{DataDir: dataDir}, LoggerValue: slog.Default(), WALValue: walManager, RegistryValue: wal.NewRegistry(), ProgressValue: progress, WaiterValue: waiter}
	m := NewModule()
	if result := m.Init(ctx, rt); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	owner := testPrincipalID(t)
	result, err := m.CreateSpaceWithResult(ctx, CreateSpaceInput{Name: "wal-space", OwnerPrincipalID: owner})
	if err != nil {
		t.Fatalf("CreateSpaceWithResult() error = %v", err)
	}
	sp, domain := result.Space, result.Domain
	if sp.SpaceID == uuid.Nil || domain.ID == uuid.Nil {
		t.Fatalf("expected resolved ids: %#v %#v", sp, domain)
	}
	if result.CommitLSN != 1 {
		t.Fatalf("CommitLSN = %v, want 1", result.CommitLSN)
	}
	if got := walManager.LastCommittedLSN(); got != 1 {
		t.Fatalf("LastCommittedLSN() = %v, want 1", got)
	}
	if applied, err := progress.AppliedLSN(ctx); err != nil || applied != result.CommitLSN {
		t.Fatalf("AppliedLSN() = %v, %v; want %v", applied, err, result.CommitLSN)
	}
	if err := waiter.WaitUntilApplied(ctx, result.CommitLSN); err != nil {
		t.Fatalf("WaitUntilApplied() error = %v", err)
	}
	spaces, err := m.ListSpaces(ctx, true)
	if err != nil || len(spaces) != 1 || spaces[0].SpaceID != sp.SpaceID {
		t.Fatalf("spaces=%#v err=%v", spaces, err)
	}
}

func TestModuleWALCreateDomainAppendsAndApplies(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	walManager, err := wal.Open(ctx, wal.Options{Dir: filepath.Join(dataDir, "wal"), SegmentBytes: 1024 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer walManager.Close()
	progress := wal.NewFileProgressStore(filepath.Join(dataDir, "meta", "wal", "progress.json"))
	rt := &daemonruntime.Runtime{Config: config.Config{DataDir: dataDir}, LoggerValue: slog.Default(), WALValue: walManager, RegistryValue: wal.NewRegistry(), ProgressValue: progress, WaiterValue: wal.NewApplyWaiter()}
	m := NewModule()
	if result := m.Init(ctx, rt); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	owner := testPrincipalID(t)
	sp, _, err := m.CreateSpace(ctx, CreateSpaceInput{Name: "wal-space", OwnerPrincipalID: owner})
	if err != nil {
		t.Fatalf("CreateSpace() error = %v", err)
	}
	domain, err := m.CreateDomain(ctx, string(owner), CreateDomainInput{SpaceID: sp.SpaceID.String(), Key: "docs", Name: "Docs"})
	if err != nil {
		t.Fatalf("CreateDomain() error = %v", err)
	}
	if domain.ID == uuid.Nil || domain.Key != "docs" {
		t.Fatalf("domain=%#v", domain)
	}
	if got := walManager.LastCommittedLSN(); got != 2 {
		t.Fatalf("LastCommittedLSN() = %v, want 2", got)
	}
	if applied, err := progress.AppliedLSN(ctx); err != nil || applied != 2 {
		t.Fatalf("AppliedLSN() = %v, %v; want 2", applied, err)
	}
}

func TestModuleWALUpdateDomainAppendsAndApplies(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	walManager, err := wal.Open(ctx, wal.Options{Dir: filepath.Join(dataDir, "wal"), SegmentBytes: 1024 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer walManager.Close()
	progress := wal.NewFileProgressStore(filepath.Join(dataDir, "meta", "wal", "progress.json"))
	rt := &daemonruntime.Runtime{Config: config.Config{DataDir: dataDir}, LoggerValue: slog.Default(), WALValue: walManager, RegistryValue: wal.NewRegistry(), ProgressValue: progress, WaiterValue: wal.NewApplyWaiter()}
	m := NewModule()
	if result := m.Init(ctx, rt); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	owner := testPrincipalID(t)
	sp, _, err := m.CreateSpace(ctx, CreateSpaceInput{Name: "wal-space", OwnerPrincipalID: owner})
	if err != nil {
		t.Fatalf("CreateSpace() error = %v", err)
	}
	domain, err := m.CreateDomain(ctx, string(owner), CreateDomainInput{SpaceID: sp.SpaceID.String(), Key: "docs", Name: "Docs"})
	if err != nil {
		t.Fatalf("CreateDomain() error = %v", err)
	}
	desc := "updated docs"
	updated, err := m.UpdateDomain(ctx, string(owner), UpdateDomainInput{SpaceID: sp.SpaceID.String(), DomainID: domain.ID.String(), Description: &desc})
	if err != nil {
		t.Fatalf("UpdateDomain() error = %v", err)
	}
	if sp.SecurityRevision != 1 || domain.SecurityRevision != 1 || updated.Description != desc || updated.SecurityRevision != 2 {
		t.Fatalf("space=%#v domain=%#v updated=%#v", sp, domain, updated)
	}
	if got := walManager.LastCommittedLSN(); got != 3 {
		t.Fatalf("LastCommittedLSN() = %v, want 3", got)
	}
	if applied, err := progress.AppliedLSN(ctx); err != nil || applied != 3 {
		t.Fatalf("AppliedLSN() = %v, %v; want 3", applied, err)
	}
}

func TestModuleWALDeleteDomainAppendsAndApplies(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	walManager, err := wal.Open(ctx, wal.Options{Dir: filepath.Join(dataDir, "wal"), SegmentBytes: 1024 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer walManager.Close()
	progress := wal.NewFileProgressStore(filepath.Join(dataDir, "meta", "wal", "progress.json"))
	rt := &daemonruntime.Runtime{Config: config.Config{DataDir: dataDir}, LoggerValue: slog.Default(), WALValue: walManager, RegistryValue: wal.NewRegistry(), ProgressValue: progress, WaiterValue: wal.NewApplyWaiter()}
	m := NewModule()
	if result := m.Init(ctx, rt); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	owner := testPrincipalID(t)
	sp, _, err := m.CreateSpace(ctx, CreateSpaceInput{Name: "wal-space", OwnerPrincipalID: owner})
	if err != nil {
		t.Fatalf("CreateSpace() error = %v", err)
	}
	domain, err := m.CreateDomain(ctx, string(owner), CreateDomainInput{SpaceID: sp.SpaceID.String(), Key: "docs", Name: "Docs"})
	if err != nil {
		t.Fatalf("CreateDomain() error = %v", err)
	}
	if err := m.DeleteDomain(ctx, string(owner), sp.SpaceID.String(), domain.ID.String()); err != nil {
		t.Fatalf("DeleteDomain() error = %v", err)
	}
	if got := walManager.LastCommittedLSN(); got != 3 {
		t.Fatalf("LastCommittedLSN() = %v, want 3", got)
	}
	if _, err := m.GetDomainByRef(ctx, sp.SpaceID.String(), domain.ID.String()); err == nil {
		t.Fatal("expected deleted domain lookup to fail")
	}
	if applied, err := progress.AppliedLSN(ctx); err != nil || applied != 3 {
		t.Fatalf("AppliedLSN() = %v, %v; want 3", applied, err)
	}
}

func TestModuleWALDeleteSpaceAppendsAndApplies(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	walManager, err := wal.Open(ctx, wal.Options{Dir: filepath.Join(dataDir, "wal"), SegmentBytes: 1024 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer walManager.Close()
	progress := wal.NewFileProgressStore(filepath.Join(dataDir, "meta", "wal", "progress.json"))
	rt := &daemonruntime.Runtime{Config: config.Config{DataDir: dataDir}, LoggerValue: slog.Default(), WALValue: walManager, RegistryValue: wal.NewRegistry(), ProgressValue: progress, WaiterValue: wal.NewApplyWaiter()}
	m := NewModule()
	if result := m.Init(ctx, rt); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	owner := testPrincipalID(t)
	sp, _, err := m.CreateSpace(ctx, CreateSpaceInput{Name: "wal-space", OwnerPrincipalID: owner})
	if err != nil {
		t.Fatalf("CreateSpace() error = %v", err)
	}
	if err := m.DeleteSpace(ctx, sp.SpaceID.String()); err != nil {
		t.Fatalf("DeleteSpace() error = %v", err)
	}
	if got := walManager.LastCommittedLSN(); got != 2 {
		t.Fatalf("LastCommittedLSN() = %v, want 2", got)
	}
	if _, err := m.GetSpace(ctx, sp.SpaceID.String()); err == nil {
		t.Fatal("expected deleted space lookup to fail")
	}
	if applied, err := progress.AppliedLSN(ctx); err != nil || applied != 2 {
		t.Fatalf("AppliedLSN() = %v, %v; want 2", applied, err)
	}
}

func TestModuleWALRecoveryAppliesCommittedCreateSpace(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	walDir := filepath.Join(dataDir, "wal")
	seed := NewModule()
	record := seed.buildCreateSpaceRecord(CreateSpaceInput{Name: "recovered", OwnerPrincipalID: testPrincipalID(t)})
	payload, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := wal.Open(ctx, wal.Options{Dir: walDir, SegmentBytes: 1024 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	lsn, err := writer.Append(ctx, wal.PendingRecord{Type: recordTypeCreateSpaceWithDefaultDomain, SchemaVersion: 1, Timestamp: record.Space.CreatedAt, Encoding: wal.PayloadEncodingJSON, Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Sync(ctx, lsn); err != nil {
		t.Fatal(err)
	}
	_ = writer.Close()

	walManager, err := wal.Open(ctx, wal.Options{Dir: walDir, SegmentBytes: 1024 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer walManager.Close()
	registry := wal.NewRegistry()
	rt := &daemonruntime.Runtime{Config: config.Config{DataDir: dataDir}, LoggerValue: slog.Default(), WALValue: walManager, RegistryValue: registry}
	m := NewModule()
	if result := m.Init(ctx, rt); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	recovery := wal.NewRecovery(walManager, registry, wal.NewFileProgressStore(filepath.Join(dataDir, "meta", "wal", "progress.json")))
	applied, err := recovery.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover() error = %v", err)
	}
	if applied != 1 {
		t.Fatalf("applied=%v want 1", applied)
	}
	sp, err := m.GetSpace(ctx, record.Space.SpaceID.String())
	if err != nil {
		t.Fatalf("GetSpace(recovered) error = %v", err)
	}
	if sp.Name != "recovered" {
		t.Fatalf("space=%#v", sp)
	}
	if _, _, err := m.applyCreateSpaceRecord(ctx, record); err != nil {
		t.Fatalf("reapply should be idempotent: %v", err)
	}
}

func TestModuleQuiesceRejectsCreateSpace(t *testing.T) {
	ctx := context.Background()
	m := NewModule()
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	lease, err := m.gate.Quiesce(ctx, quiesce.Request{Reason: "test backup", Source: "test"})
	if err != nil {
		t.Fatalf("Quiesce() error = %v", err)
	}
	defer lease.Release(ctx)
	_, _, err = m.CreateSpace(ctx, CreateSpaceInput{Name: "blocked", OwnerPrincipalID: testPrincipalID(t)})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("CreateSpace() code = %v, want %v (err=%v)", status.Code(err), codes.Unavailable, err)
	}
}

type fakeSpaceAuthorizer struct {
	caps map[string]map[string]bool
}

func (f fakeSpaceAuthorizer) Authorize(ctx context.Context, principalID string, capability string, scope principalservice.AccessScope) error {
	if f.caps[principalID][scope.SpaceID+":"+capability] {
		return nil
	}
	return status.Error(codes.PermissionDenied, "capability denied")
}

func (f fakeSpaceAuthorizer) EffectiveAccess(ctx context.Context, principalID string, scope principalservice.AccessScope) (principalservice.EffectiveAccess, error) {
	roles := []string{}
	capabilities := []string{}
	for key := range f.caps[principalID] {
		prefix := scope.SpaceID + ":"
		if strings.HasPrefix(key, prefix) {
			capabilities = append(capabilities, strings.TrimPrefix(key, prefix))
		}
	}
	if len(capabilities) > 0 {
		roles = append(roles, principalservice.RoleSpaceViewer)
	}
	return principalservice.EffectiveAccess{Roles: roles, Capabilities: capabilities}, nil
}

func TestOwnerCapabilitiesCoverReplacementRetrievalSurfaces(t *testing.T) {
	available := map[string]bool{}
	for _, capability := range ownerCapabilities() {
		available[principalservice.CanonicalCapability(capability)] = true
	}
	for _, capability := range []string{
		"index.read", "index.manage", "retrieval.execute", "retrieval.explain",
		"retrieval.maintenance.read", "retrieval.maintenance.manage",
		"retrieval.storage.inspect", "retrieval.storage.apply",
		"search.profile.read", "search.profile.manage", "search.profile.execute",
	} {
		if !available[capability] {
			t.Fatalf("owner capability %q is missing", capability)
		}
	}
}

func TestModuleIdentityScopedAccessControlsVisibility(t *testing.T) {
	ctx := context.Background()
	owner := testPrincipalID(t)
	viewer := testPrincipalID(t)
	stranger := testPrincipalID(t)
	authz := fakeSpaceAuthorizer{caps: map[string]map[string]bool{}}
	m := NewModule().WithPrincipalAuthorizer(authz)
	if result := m.Init(ctx, &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init failed: %v", result.Error)
	}
	sp, domain, err := m.CreateSpace(ctx, CreateSpaceInput{Name: "shared", OwnerPrincipalID: owner})
	if err != nil {
		t.Fatalf("CreateSpace() error = %v", err)
	}
	if spaces, err := m.ListVisibleSpaces(ctx, string(stranger), false); err != nil || len(spaces) != 0 {
		t.Fatalf("ListVisibleSpaces(stranger) = %+v, %v; want none", spaces, err)
	}
	authz.caps[string(viewer)] = map[string]bool{
		sp.SpaceID.String() + ":space.read":  true,
		sp.SpaceID.String() + ":domain.read": true,
	}
	spaces, err := m.ListVisibleSpaces(ctx, string(viewer), false)
	if err != nil {
		t.Fatalf("ListVisibleSpaces(viewer) error = %v", err)
	}
	if len(spaces) != 1 || spaces[0].SpaceID != sp.SpaceID {
		t.Fatalf("ListVisibleSpaces(viewer) = %+v, want shared space", spaces)
	}
	visibleDomain, err := m.GetVisibleDomain(ctx, string(viewer), sp.SpaceID.String(), domain.ID.String(), "")
	if err != nil {
		t.Fatalf("GetVisibleDomain(viewer) error = %v", err)
	}
	if visibleDomain.ID != domain.ID {
		t.Fatalf("GetVisibleDomain(viewer) = %s, want %s", visibleDomain.ID, domain.ID)
	}
	access, err := m.EffectiveAccess(ctx, string(viewer), sp)
	if err != nil {
		t.Fatalf("EffectiveAccess(viewer) error = %v", err)
	}
	if len(access.Capabilities) != 2 || len(access.Roles) != 1 || access.Roles[0] != principalservice.RoleSpaceViewer {
		t.Fatalf("EffectiveAccess(viewer) = %+v, want viewer role with capabilities", access)
	}
}
