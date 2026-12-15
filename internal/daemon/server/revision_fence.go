package server

import (
	"context"

	daegraph "github.com/myceldb/mycel/internal/graph/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	daemonspace "github.com/myceldb/mycel/internal/space/service"
)

type graphSecurityRevisionProvider interface {
	DomainSecurityRevision(ctx context.Context, spaceID string, domainID string) (uint64, error)
}

type revisionFenceDependencyValidator struct {
	spaces daemonspace.Manager
	graphs graphSecurityRevisionProvider
}

func (v revisionFenceDependencyValidator) ValidateRevisionFenceDependency(ctx context.Context, tx sessionmodel.GraphTransaction, dependency daegraph.RevisionDependency) error {
	if dependency.Kind == "domain_security_overlay" {
		if v.graphs == nil || dependency.ID != tx.DomainID {
			return daegraph.ErrInvalidInput
		}
		current, err := v.graphs.DomainSecurityRevision(ctx, tx.SpaceID, tx.DomainID)
		if err != nil {
			return err
		}
		if dependency.Revision != current {
			return daegraph.ErrRevisionFenceConflict
		}
		return nil
	}
	if provider, ok := v.spaces.(daemonspace.ReadSecurityRevisionProvider); ok {
		principalRevision, sessionRevision, spaceRevision, domainRevision, err := provider.ReadSecurityRevisions(ctx, tx.PrincipalID, tx.AuthSessionID, tx.SpaceID, tx.DomainID)
		if err != nil {
			return err
		}
		var expectedID string
		var current uint64
		switch dependency.Kind {
		case "authorization":
			expectedID, current = tx.PrincipalID, principalRevision
		case "auth_session":
			expectedID, current = tx.AuthSessionID, sessionRevision
		case "space_visibility":
			expectedID, current = tx.SpaceID, spaceRevision
		case "domain_visibility", "visibility":
			expectedID, current = tx.DomainID, domainRevision
		default:
			return daegraph.ErrInvalidInput
		}
		if dependency.ID != expectedID {
			return daegraph.ErrInvalidInput
		}
		if dependency.Revision != current {
			return daegraph.ErrRevisionFenceConflict
		}
		return nil
	}
	provider, ok := v.spaces.(daemonspace.ReadRevisionProvider)
	if !ok {
		return daegraph.ErrInvalidInput
	}
	authorizationRevision, visibilityRevision, err := provider.ReadVisibilityRevisions(ctx, tx.PrincipalID, tx.SpaceID, tx.DomainID)
	if err != nil {
		return err
	}
	switch dependency.Kind {
	case "authorization":
		if dependency.ID != tx.PrincipalID {
			return daegraph.ErrInvalidInput
		}
		if authorizationRevision != dependency.Revision {
			return daegraph.ErrRevisionFenceConflict
		}
	case "visibility":
		if dependency.ID != tx.DomainID {
			return daegraph.ErrInvalidInput
		}
		if visibilityRevision != dependency.Revision {
			return daegraph.ErrRevisionFenceConflict
		}
	default:
		return daegraph.ErrInvalidInput
	}
	return nil
}
