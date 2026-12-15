package service

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"
	storesemantic "github.com/myceldb/mycel/internal/semantic/storage"
	domainspace "github.com/myceldb/mycel/internal/space/model"
)

// GlobalAuthorizationRevision returns the persisted monotonic nonzero counter
// for authoritative global inference authorization state.
func (m *Module) GlobalAuthorizationRevision(ctx context.Context) (uint64, error) {
	if m == nil || m.globalBase == nil {
		return 0, fmt.Errorf("semantic global authorization state is unavailable")
	}
	provider, ok := m.globalBase.(storesemantic.AuthorizationRevisionManager)
	if !ok {
		return 0, fmt.Errorf("semantic global authorization revision counter is unavailable")
	}
	return provider.AuthorizationRevision(ctx)
}

// SpaceAuthorizationRevision returns the persisted monotonic nonzero counter
// for authoritative space inference authorization state.
func (m *Module) SpaceAuthorizationRevision(ctx context.Context, value string) (uint64, error) {
	parsed, err := uuid.Parse(strings.TrimSpace(value))
	if err != nil || parsed == uuid.Nil {
		return 0, fmt.Errorf("space_id must be a UUID")
	}
	spaceID := domainspace.SpaceID(parsed)
	manager, err := m.baseSpaceManager(ctx, spaceID)
	if err != nil {
		return 0, err
	}
	return spaceAuthorizationRevisionFromManager(ctx, manager)
}

func spaceAuthorizationRevisionFromManager(ctx context.Context, manager any) (uint64, error) {
	provider, ok := manager.(interface {
		AuthorizationRevision(context.Context) (uint64, error)
	})
	if !ok {
		return 0, fmt.Errorf("semantic space authorization revision counter is unavailable")
	}
	revision, err := provider.AuthorizationRevision(ctx)
	if err != nil {
		return 0, err
	}
	if revision == 0 {
		return 0, fmt.Errorf("semantic authorization revision must be nonzero")
	}
	return revision, nil
}
