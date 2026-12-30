package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	adminapi "github.com/myceldb/mycel/internal/daemon/api/admin"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	domainauth "github.com/myceldb/mycel/internal/identity/auth"
	"github.com/myceldb/mycel/internal/identity/model"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestValidateAuthSessionClassifiesInactiveSessions(t *testing.T) {
	ctx := context.Background()
	sessionID := uuid.MustParse("00000000-0000-0000-0000-000000000002")
	principal := daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: sessionID.String(), Username: "alice"}
	now := time.Now().UTC()
	active := domainauth.RefreshSession{ID: sessionID, PrincipalID: identity.PrincipalID("principal-1"), Status: domainauth.RefreshSessionStatusActive, CreatedAt: now.Add(-time.Minute), LastUsedAt: now.Add(-time.Minute), IdleExpiresAt: now.Add(time.Hour), AbsoluteExpiresAt: now.Add(24 * time.Hour)}

	if err := validateAuthSession(ctx, authSessionPrincipalManager{session: active}, principal); err != nil {
		t.Fatalf("active auth session rejected: %v", err)
	}

	tests := []struct {
		name    string
		session domainauth.RefreshSession
		reason  string
	}{
		{name: "revoked", session: withSessionStatus(active, domainauth.RefreshSessionStatusRevoked), reason: daemonauth.ReasonAuthSessionRevoked},
		{name: "expired_status", session: withSessionStatus(active, domainauth.RefreshSessionStatusExpired), reason: daemonauth.ReasonAuthSessionExpired},
		{name: "idle_expired", session: withIdleExpiry(active, now.Add(-time.Second)), reason: daemonauth.ReasonAuthSessionExpired},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateAuthSession(ctx, authSessionPrincipalManager{session: test.session}, principal)
			requireAuthReason(t, err, test.reason)
		})
	}

	err := validateAuthSession(ctx, authSessionPrincipalManager{}, principal)
	requireAuthSessionCause(t, err, authSessionCauseNotFound)

	invalidStatus := withSessionStatus(active, domainauth.RefreshSessionStatus("unknown"))
	requireAuthSessionCause(t, validateAuthSession(ctx, authSessionPrincipalManager{session: invalidStatus}, principal), authSessionCauseRecordInvalid)
}

func TestValidateAuthSessionWaitsForLinearizableReadBeforeListing(t *testing.T) {
	sessionID := uuid.MustParse("00000000-0000-0000-0000-000000000002")
	now := time.Now().UTC()
	principal := daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: sessionID.String()}
	session := domainauth.RefreshSession{ID: sessionID, PrincipalID: identity.PrincipalID(principal.PrincipalID), Status: domainauth.RefreshSessionStatusActive, IdleExpiresAt: now.Add(time.Hour), AbsoluteExpiresAt: now.Add(24 * time.Hour)}
	calls := []string{}
	manager := authSessionPrincipalManager{session: session, calls: &calls}
	if err := validateAuthSession(context.Background(), manager, principal); err != nil {
		t.Fatalf("active auth session rejected: %v", err)
	}
	if len(calls) != 2 || calls[0] != "barrier" || calls[1] != "list" {
		t.Fatalf("auth-session validation call order=%v, want [barrier list]", calls)
	}
}

func TestValidateAuthSessionFailsClosedWhenLinearizableReadUnavailable(t *testing.T) {
	sessionID := uuid.MustParse("00000000-0000-0000-0000-000000000002")
	principal := daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: sessionID.String()}
	calls := []string{}
	manager := authSessionPrincipalManager{barrierErr: errors.New("private raft detail"), listErr: errors.New("lookup should not run"), calls: &calls}
	err := validateAuthSession(context.Background(), manager, principal)
	st := status.Convert(err)
	if st.Code() != codes.Unavailable || st.Message() != "auth session validation is temporarily unavailable" {
		t.Fatalf("barrier failure status=%v, message=%q; want generic Unavailable", st.Code(), st.Message())
	}
	foundReason := false
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if ok && info.GetDomain() == daemonauth.ErrorInfoDomain && info.GetReason() == authSessionValidationUnavailableReason && len(info.GetMetadata()) == 0 {
			foundReason = true
		}
	}
	if !foundReason {
		t.Fatalf("barrier failure missing bounded ErrorInfo reason: %+v", st.Details())
	}
	if len(calls) != 1 || calls[0] != "barrier" {
		t.Fatalf("auth-session validation call order=%v, want barrier only", calls)
	}
}

func TestValidateAuthSessionPreservesContextDeadlineOnBarrierFailure(t *testing.T) {
	sessionID := uuid.MustParse("00000000-0000-0000-0000-000000000002")
	principal := daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: sessionID.String()}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := validateAuthSession(ctx, authSessionPrincipalManager{barrierErr: context.Canceled}, principal)
	if status.Code(err) != codes.Canceled {
		t.Fatalf("canceled barrier status=%v, want Canceled", status.Code(err))
	}
}

func TestValidateAuthSessionClassifiesLocalLookupFailures(t *testing.T) {
	ctx := context.Background()
	sessionID := uuid.MustParse("00000000-0000-0000-0000-000000000002")
	principal := daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: sessionID.String(), Username: "alice"}
	tests := []struct {
		name      string
		manager   adminapi.PrincipalManager
		principal daemonauth.Principal
		cause     string
	}{
		{name: "principal_claim_missing", principal: daemonauth.Principal{AuthSessionID: sessionID.String()}, cause: authSessionCauseClaimMissing},
		{name: "session_claim_missing", principal: daemonauth.Principal{PrincipalID: principal.PrincipalID}, cause: authSessionCauseClaimMissing},
		{name: "manager_unavailable", manager: nil, principal: principal, cause: authSessionCauseManagerUnavailable},
		{name: "local_lookup_failed", manager: authSessionPrincipalManager{listErr: errors.New("private lookup detail")}, principal: principal, cause: authSessionCauseLookupFailed},
		{name: "session_not_found", manager: authSessionPrincipalManager{}, principal: principal, cause: authSessionCauseNotFound},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			requireAuthSessionCause(t, validateAuthSession(ctx, test.manager, test.principal), test.cause)
		})
	}
}

type authSessionPrincipalManager struct {
	fakePrincipalManager
	session    domainauth.RefreshSession
	barrierErr error
	listErr    error
	calls      *[]string
}

func (m authSessionPrincipalManager) EnsureAuthSessionLinearizableRead(context.Context) error {
	if m.calls != nil {
		*m.calls = append(*m.calls, "barrier")
	}
	return m.barrierErr
}

func (m authSessionPrincipalManager) ListPrincipalSessions(context.Context, string) ([]domainauth.RefreshSession, error) {
	if m.calls != nil {
		*m.calls = append(*m.calls, "list")
	}
	if m.listErr != nil {
		return nil, m.listErr
	}
	if m.session.ID == uuid.Nil {
		return nil, nil
	}
	return []domainauth.RefreshSession{m.session}, nil
}

func withSessionStatus(session domainauth.RefreshSession, status domainauth.RefreshSessionStatus) domainauth.RefreshSession {
	session.Status = status
	return session
}

func withIdleExpiry(session domainauth.RefreshSession, expiresAt time.Time) domainauth.RefreshSession {
	session.IdleExpiresAt = expiresAt
	return session
}

func requireAuthSessionCause(t *testing.T, err error, want string) {
	t.Helper()
	requireAuthReason(t, err, daemonauth.ReasonAuthSessionInvalid)
	if got := status.Convert(err).Message(); got != "auth session is invalid" {
		t.Fatalf("auth session error message = %q, want generic message", got)
	}
	for _, detail := range status.Convert(err).Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok || info.GetDomain() != daemonauth.ErrorInfoDomain {
			continue
		}
		if got := info.GetMetadata()["auth_session_cause"]; got == want {
			return
		}
	}
	t.Fatalf("auth session cause not found; want %q", want)
}

func requireAuthReason(t *testing.T, err error, want string) {
	t.Helper()
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("status code = %s, want Unauthenticated (err=%v)", status.Code(err), err)
	}
	if reason, ok := daemonauth.ErrorInfoReason(err); !ok || reason != want {
		t.Fatalf("auth reason = %q, %v; want %q, true", reason, ok, want)
	}
}
