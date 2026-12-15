package principal

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	domainauth "github.com/myceldb/mycel/internal/identity/auth"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newTestModule(t *testing.T) (*Module, context.Context) {
	t.Helper()
	ctx := context.Background()
	m := NewModule()
	host := runtimetest.New(runtimetest.Config{DataDir: filepath.Join(t.TempDir(), "data"), Mode: "standalone", BootstrapAdminUsername: "admin", BootstrapAdminPassword: "admin-pass"}, nil)
	if res := m.Init(ctx, host); !res.OK {
		t.Fatalf("Init() failed: %v", res.Error)
	}
	return m, ctx
}

func TestCreatePrincipalQuiesceReturnsStableBackupReason(t *testing.T) {
	m, ctx := newTestModule(t)
	lease, err := m.gate.Quiesce(ctx, quiesce.Request{Reason: "test backup", Mode: quiesce.ModeBackup, Source: "test"})
	if err != nil {
		t.Fatalf("Quiesce() error = %v", err)
	}
	defer lease.Release(ctx)
	_, err = m.CreatePrincipal(ctx, CreatePrincipalInput{Username: "blocked", Password: "blocked-pass", LoginEnabled: true})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("CreatePrincipal() code = %v, want %v (err=%v)", status.Code(err), codes.Unavailable, err)
	}
	if reason, ok := quiesce.ErrorInfoReason(err); !ok || reason != quiesce.ReasonClusterQuiesced {
		t.Fatalf("CreatePrincipal quiesce reason = %q, %v; want %q, true", reason, ok, quiesce.ReasonClusterQuiesced)
	}
}

func TestAuthorizationRevisionChangesWhenGrantStateChanges(t *testing.T) {
	m, ctx := newTestModule(t)
	admin, err := m.FindPrincipal(ctx, "admin", "")
	if err != nil {
		t.Fatal(err)
	}
	before, err := m.AuthorizationRevision(ctx, admin.ID)
	if err != nil {
		t.Fatal(err)
	}
	grant, _, err := m.GrantRole(ctx, admin.ID, RoleSpaceViewer, AccessScope{Type: "space", SpaceID: "00000000-0000-0000-0000-000000000001"}, "revision test", admin.ID)
	if err != nil {
		t.Fatal(err)
	}
	after, err := m.AuthorizationRevision(ctx, admin.ID)
	if err != nil {
		t.Fatal(err)
	}
	if before == 0 || after <= before {
		t.Fatalf("authorization revision did not advance monotonically: before=%d after=%d", before, after)
	}
	if _, err := m.RevokeRole(ctx, admin.ID, grant.ID, admin.ID); err != nil {
		t.Fatal(err)
	}
	final, err := m.AuthorizationRevision(ctx, admin.ID)
	if err != nil {
		t.Fatal(err)
	}
	if final <= after {
		t.Fatalf("authorization revision did not advance for revocation: after=%d final=%d", after, final)
	}
}

func TestStandaloneBootstrapCreatesSystemAdminPrincipal(t *testing.T) {
	m, ctx := newTestModule(t)
	principals, err := m.ListPrincipals(ctx)
	if err != nil {
		t.Fatalf("ListPrincipals() error = %v", err)
	}
	if len(principals) != 3 {
		t.Fatalf("expected admin, automation and managed-generation bootstrap principals, got %#v", principals)
	}
	admin, err := m.FindPrincipal(ctx, "admin", "")
	if err != nil {
		t.Fatalf("FindPrincipal(admin) error = %v", err)
	}
	automationPrincipal, err := m.GetPrincipal(ctx, ServicePrincipalAutomation)
	if err != nil {
		t.Fatalf("GetPrincipal(automation) error = %v", err)
	}
	if automationPrincipal.Kind != PrincipalKindService || automationPrincipal.State != PrincipalStateActive || automationPrincipal.LoginEnabled {
		t.Fatalf("unexpected automation service principal: %#v", automationPrincipal)
	}
	ok, err := m.HasCapability(ctx, automationPrincipal.ID, "automation.worker")
	if err != nil || !ok {
		t.Fatalf("automation service principal should have worker capability, ok=%v err=%v", ok, err)
	}
	managedGeneration, err := m.GetPrincipal(ctx, ServicePrincipalManagedGeneration)
	if err != nil {
		t.Fatalf("GetPrincipal(managed generation) error = %v", err)
	}
	if managedGeneration.Kind != PrincipalKindService || managedGeneration.State != PrincipalStateActive || managedGeneration.LoginEnabled {
		t.Fatalf("unexpected managed-generation service principal: %#v", managedGeneration)
	}
	ok, err = m.HasCapability(ctx, managedGeneration.ID, "managed-generation.worker")
	if err != nil || !ok {
		t.Fatalf("managed-generation service principal should have worker capability, ok=%v err=%v", ok, err)
	}
	if admin.Username != "admin" || admin.Kind != PrincipalKindHuman || admin.State != PrincipalStateActive || !admin.LoginEnabled {
		t.Fatalf("unexpected bootstrap principal: %#v", admin)
	}
	ok, err = m.HasCapability(ctx, admin.ID, "identity.principal.update")
	if err != nil || !ok {
		t.Fatalf("bootstrap principal should have system-admin capabilities, ok=%v err=%v", ok, err)
	}
	if _, err := m.AuthenticatePrincipal(ctx, "admin", "admin-pass"); err != nil {
		t.Fatalf("AuthenticatePrincipal(bootstrap) error = %v", err)
	}
}

func TestMeshBootstrapCreatesConfiguredSystemAdminPrincipal(t *testing.T) {
	ctx := context.Background()
	m := NewModule()
	host := runtimetest.New(runtimetest.Config{DataDir: filepath.Join(t.TempDir(), "data"), Mode: "mesh", BootstrapAdminUsername: "admin", BootstrapAdminPassword: "admin-pass"}, nil)
	if res := m.Init(ctx, host); !res.OK {
		t.Fatalf("Init() failed: %v", res.Error)
	}
	admin, err := m.FindPrincipal(ctx, "admin", "")
	if err != nil {
		t.Fatalf("FindPrincipal(admin) error = %v", err)
	}
	if admin.Username != "admin" || admin.Kind != PrincipalKindHuman || admin.State != PrincipalStateActive || !admin.LoginEnabled {
		t.Fatalf("unexpected bootstrap principal: %#v", admin)
	}
	if admin.ID != deterministicBootstrapAdminPrincipalID("admin") {
		t.Fatalf("bootstrap admin ID=%q, want deterministic ID %q", admin.ID, deterministicBootstrapAdminPrincipalID("admin"))
	}
	ok, err := m.HasCapability(ctx, admin.ID, "identity.principal.update")
	if err != nil || !ok {
		t.Fatalf("bootstrap principal should have system-admin capabilities, ok=%v err=%v", ok, err)
	}
	if _, err := m.AuthenticatePrincipal(ctx, "admin", "admin-pass"); err != nil {
		t.Fatalf("AuthenticatePrincipal(bootstrap) error = %v", err)
	}
}

func TestBootstrapAdminPrincipalIDIsStableAcrossNodes(t *testing.T) {
	ctx := context.Background()
	var firstID string
	for i := 0; i < 3; i++ {
		m := NewModule()
		host := runtimetest.New(runtimetest.Config{DataDir: filepath.Join(t.TempDir(), "data"), Mode: "standalone", BootstrapAdminUsername: "admin", BootstrapAdminPassword: "admin-pass"}, nil)
		if res := m.Init(ctx, host); !res.OK {
			t.Fatalf("Init(%d) failed: %v", i, res.Error)
		}
		admin, err := m.FindPrincipal(ctx, "admin", "")
		if err != nil {
			t.Fatalf("FindPrincipal(admin) on node %d error = %v", i, err)
		}
		if i == 0 {
			firstID = admin.ID
		} else if admin.ID != firstID {
			t.Fatalf("bootstrap admin ID diverged: node 0=%s node %d=%s", firstID, i, admin.ID)
		}
		if _, err := m.AuthenticatePrincipal(ctx, "admin", "admin-pass"); err != nil {
			t.Fatalf("AuthenticatePrincipal(node %d bootstrap) error = %v", i, err)
		}
	}
	if firstID != deterministicBootstrapAdminPrincipalID("admin") {
		t.Fatalf("stable bootstrap admin ID=%q, want %q", firstID, deterministicBootstrapAdminPrincipalID("admin"))
	}
}

func TestMeshBootstrapWithoutConfiguredCredentialsDoesNotCreateHumanAdmin(t *testing.T) {
	ctx := context.Background()
	m := NewModule()
	host := runtimetest.New(runtimetest.Config{DataDir: filepath.Join(t.TempDir(), "data"), Mode: "mesh"}, nil)
	if res := m.Init(ctx, host); !res.OK {
		t.Fatalf("Init() failed: %v", res.Error)
	}
	if _, err := m.FindPrincipal(ctx, "admin", ""); !errors.Is(err, ErrPrincipalNotFound) {
		t.Fatalf("FindPrincipal(admin) error = %v, want ErrPrincipalNotFound", err)
	}
}

func TestPrincipalCRUDGrantsSessionsAndLastAdminInvariant(t *testing.T) {
	m, ctx := newTestModule(t)
	admin, err := m.FindPrincipal(ctx, "admin", "")
	if err != nil {
		t.Fatalf("FindPrincipal(admin) error = %v", err)
	}
	alice, err := m.CreatePrincipal(ctx, CreatePrincipalInput{Username: "alice", Email: "alice@example.com", DisplayName: "Alice", Kind: PrincipalKindHuman, Password: "alice-pass", LoginEnabled: true, CreatedBy: admin.ID})
	if err != nil {
		t.Fatalf("CreatePrincipal(alice) error = %v", err)
	}
	if _, err := m.CreatePrincipal(ctx, CreatePrincipalInput{Username: "ALICE", Kind: PrincipalKindHuman}); !errors.Is(err, ErrDuplicatePrincipal) {
		t.Fatalf("expected duplicate username error, got %v", err)
	}
	role, _, err := m.GrantRole(ctx, alice.ID, RoleSpaceViewer, AccessScope{Type: "space", SpaceID: "space-1"}, "test", admin.ID)
	if err != nil {
		t.Fatalf("GrantRole() error = %v", err)
	}
	capGrant, _, err := m.GrantCapability(ctx, alice.ID, "CAPABILITY_QUERY_RUN", AccessScope{Type: "space", SpaceID: "space-1"}, "test", admin.ID)
	if err != nil {
		t.Fatalf("GrantCapability() error = %v", err)
	}
	access, err := m.EffectiveAccess(ctx, alice.ID, AccessScope{Type: "space", SpaceID: "space-1"})
	if err != nil {
		t.Fatalf("EffectiveAccess() error = %v", err)
	}
	if !containsString(access.Roles, RoleSpaceViewer) || !containsString(access.Capabilities, "query.run") {
		t.Fatalf("expected role/capability in effective access, got %#v", access)
	}
	if err := m.Authorize(ctx, alice.ID, "query.run", AccessScope{Type: "domain", DomainID: "domain-without-space"}); err == nil {
		t.Fatalf("space-scoped grant authorized domain request without matching space")
	}
	if _, err := m.RevokeCapability(ctx, alice.ID, capGrant.ID, admin.ID); err != nil {
		t.Fatalf("RevokeCapability() error = %v", err)
	}
	if _, err := m.RevokeRole(ctx, alice.ID, role.ID, admin.ID); err != nil {
		t.Fatalf("RevokeRole() error = %v", err)
	}
	refresh, rec, err := m.CreateAuthSession(ctx, alice, domainauth.RefreshSessionMetadata{}, 32, time.Hour, 24*time.Hour)
	if err != nil || refresh == "" || rec.ID.String() == "" {
		t.Fatalf("CreateAuthSession() refresh=%q rec=%#v err=%v", refresh, rec, err)
	}
	sessions, err := m.ListPrincipalSessions(ctx, alice.ID)
	if err != nil || len(sessions) != 1 {
		t.Fatalf("ListPrincipalSessions() sessions=%#v err=%v", sessions, err)
	}
	if err := m.RevokePrincipalSession(ctx, alice.ID, rec.ID.String()); err != nil {
		t.Fatalf("RevokePrincipalSession() error = %v", err)
	}
	if _, err := m.DisablePrincipal(ctx, admin.ID); !errors.Is(err, ErrLastSystemAdmin) {
		t.Fatalf("expected last system admin disable to fail, got %v", err)
	}
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
