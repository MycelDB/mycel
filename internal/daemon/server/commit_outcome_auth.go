package server

import (
	"context"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	clientapi "github.com/myceldb/mycel/internal/daemon/api/client"
	"github.com/myceldb/mycel/internal/daemon/auth"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func commitOutcomeCallerValidator(cfg Config) clientapi.CommitOutcomeCallerValidator {
	return func(ctx context.Context, p auth.Principal, authorizeScope func() error) error {
		var group *consensus.Group
		var view consensus.ReadinessState
		if cfg.RaftGroups != nil || cfg.ClusterConfig.RaftRuntimeConfigured() || (cfg.ClusteringManager != nil && cfg.ClusteringManager.RaftRuntimeConfigured()) {
			if cfg.RaftGroups == nil || cfg.ClusteringManager == nil || cfg.ClusteringManager.ClientForwardingClusterID() == "" {
				return status.Error(codes.Unavailable, "commit outcome cluster metadata is not ready")
			}
			var ok bool
			group, ok = cfg.RaftGroups.Group(consensus.SystemGroupID)
			if !ok || group == nil {
				return status.Error(codes.Unavailable, "commit outcome identity group is unavailable")
			}
			view = group.ReadinessState()
			if _, err := group.LinearizableReplicaRead(ctx); err != nil {
				if ctx.Err() != nil {
					return status.FromContextError(ctx.Err()).Err()
				}
				return status.Error(codes.Unavailable, "commit outcome identity quorum is unavailable")
			}
		}
		// The regular ingress interceptor validates the token and session, but
		// its local session view may predate the system ReadIndex above. Check
		// again before using any scoped capability or returning a receipt.
		if err := validateAuthSession(ctx, cfg.PrincipalManager, p); err != nil {
			return err
		}
		principal, err := cfg.PrincipalManager.GetPrincipal(ctx, p.PrincipalID)
		if err != nil {
			return status.Error(codes.Unavailable, "commit outcome principal state is unavailable")
		}
		if principal.State != principalservice.PrincipalStateActive || !principal.LoginEnabled {
			return status.Error(codes.Unauthenticated, "principal is not enabled")
		}
		if err := authorizeScope(); err != nil {
			return err
		}
		if group != nil && view != group.ReadinessState() {
			return status.Error(codes.Unavailable, "commit outcome identity view changed")
		}
		return ctx.Err()
	}
}
