package server

import (
	"context"
	"strings"
	"time"

	adminapi "github.com/myceldb/mycel/internal/daemon/api/admin"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	domainauth "github.com/myceldb/mycel/internal/identity/auth"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// These bounded diagnostic causes refine auth_session_invalid without changing
// the stable ErrorInfo reason clients already consume.
const (
	authSessionCauseClaimMissing           = "claim_missing"
	authSessionCauseManagerUnavailable     = "manager_unavailable"
	authSessionCauseLookupFailed           = "lookup_failed"
	authSessionCauseNotFound               = "not_found"
	authSessionCauseRecordInvalid          = "record_invalid"
	authSessionValidationUnavailableReason = "auth_session_validation_unavailable"
)

func authSessionUnaryInterceptor(manager adminapi.PrincipalManager, publicMethods map[string]bool) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if publicMethods[info.FullMethod] {
			return handler(ctx, req)
		}
		principal, ok := daemonauth.PrincipalFromContext(ctx)
		if !ok || strings.TrimSpace(principal.PrincipalID) == "" {
			return nil, status.Error(codes.Unauthenticated, "principal authentication is required")
		}
		if err := validateAuthSession(ctx, manager, principal); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

func authSessionStreamInterceptor(manager adminapi.PrincipalManager, publicMethods map[string]bool) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if publicMethods[info.FullMethod] {
			return handler(srv, stream)
		}
		principal, ok := daemonauth.PrincipalFromContext(stream.Context())
		if !ok || strings.TrimSpace(principal.PrincipalID) == "" {
			return status.Error(codes.Unauthenticated, "principal authentication is required")
		}
		if err := validateAuthSession(stream.Context(), manager, principal); err != nil {
			return err
		}
		return handler(srv, stream)
	}
}

func validateAuthSession(ctx context.Context, manager adminapi.PrincipalManager, principal daemonauth.Principal) error {
	principalID := strings.TrimSpace(principal.PrincipalID)
	sessionID := strings.TrimSpace(principal.AuthSessionID)
	metadata := authSessionErrorMetadata(principalID, sessionID)
	if principalID == "" || sessionID == "" {
		return authSessionInvalidError(metadata, authSessionCauseClaimMissing)
	}
	if manager == nil {
		return authSessionInvalidError(metadata, authSessionCauseManagerUnavailable)
	}
	if err := manager.EnsureAuthSessionLinearizableRead(ctx); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return status.FromContextError(ctxErr).Err()
		}
		st, detailErr := status.New(codes.Unavailable, "auth session validation is temporarily unavailable").WithDetails(&errdetails.ErrorInfo{
			Reason: authSessionValidationUnavailableReason,
			Domain: daemonauth.ErrorInfoDomain,
		})
		if detailErr != nil {
			return status.Error(codes.Unavailable, "auth session validation is temporarily unavailable")
		}
		return st.Err()
	}
	sessions, err := manager.ListPrincipalSessions(ctx, principalID)
	if err != nil {
		return authSessionInvalidError(metadata, authSessionCauseLookupFailed)
	}
	for _, session := range sessions {
		if session.ID.String() == sessionID {
			return validateAuthSessionRecord(session, time.Now().UTC(), metadata)
		}
	}
	return authSessionInvalidError(metadata, authSessionCauseNotFound)
}

func authSessionInvalidError(metadata map[string]string, cause string) error {
	details := make(map[string]string, len(metadata)+1)
	for key, value := range metadata {
		details[key] = value
	}
	details["auth_session_cause"] = cause
	return daemonauth.UnauthenticatedError(daemonauth.ReasonAuthSessionInvalid, "auth session is invalid", details)
}

func validateAuthSessionRecord(session domainauth.RefreshSession, now time.Time, metadata map[string]string) error {
	if session.Status == domainauth.RefreshSessionStatusRevoked {
		return daemonauth.UnauthenticatedError(daemonauth.ReasonAuthSessionRevoked, "auth session is revoked", metadata)
	}
	if session.Status == domainauth.RefreshSessionStatusExpired || (!session.AbsoluteExpiresAt.IsZero() && !session.AbsoluteExpiresAt.After(now)) || (!session.IdleExpiresAt.IsZero() && !session.IdleExpiresAt.After(now)) {
		return daemonauth.UnauthenticatedError(daemonauth.ReasonAuthSessionExpired, "auth session is expired", metadata)
	}
	if session.Status != domainauth.RefreshSessionStatusActive {
		return authSessionInvalidError(metadata, authSessionCauseRecordInvalid)
	}
	return nil
}

func authSessionErrorMetadata(principalID, sessionID string) map[string]string {
	metadata := map[string]string{}
	if strings.TrimSpace(principalID) != "" {
		metadata["principal_id"] = strings.TrimSpace(principalID)
	}
	if strings.TrimSpace(sessionID) != "" {
		metadata["auth_session_id"] = strings.TrimSpace(sessionID)
	}
	if len(metadata) == 0 {
		return nil
	}
	return metadata
}
