package service

import (
	"context"

	"github.com/myceldb/mycel/internal/graph/model"
	"github.com/myceldb/mycel/internal/identity/model"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	domainspace "github.com/myceldb/mycel/internal/space/model"
	"github.com/myceldb/mycel/internal/wal"
)

const ModuleName = "space"

type Manager interface {
	ListVisibleSpaces(ctx context.Context, principalID string, includeArchived bool) ([]domainspace.Space, error)
	GetVisibleSpace(ctx context.Context, principalID string, spaceID string) (domainspace.Space, error)
	ListSpaces(ctx context.Context, includeArchived bool) ([]domainspace.Space, error)
	GetSpace(ctx context.Context, spaceID string) (domainspace.Space, error)
	CreateSpace(ctx context.Context, input CreateSpaceInput) (domainspace.Space, graph.Domain, error)
	DeleteSpace(ctx context.Context, spaceID string) error
	EffectiveAccess(ctx context.Context, principalID string, sp domainspace.Space) (EffectiveAccess, error)
	DomainEffectiveAccess(ctx context.Context, principalID string, spaceID string) (EffectiveAccess, error)
	ListDomains(ctx context.Context, spaceID string, includeSystem bool) ([]graph.Domain, error)
	GetDomain(ctx context.Context, domainID string) (graph.Domain, error)
	GetDomainByRef(ctx context.Context, spaceID string, domainRef string) (graph.Domain, error)
	ListVisibleDomains(ctx context.Context, principalID string, spaceID string, includeSystem bool) ([]graph.Domain, error)
	GetVisibleDomain(ctx context.Context, principalID string, spaceID string, domainID string, key string) (graph.Domain, error)
	CreateDomain(ctx context.Context, principalID string, input CreateDomainInput) (graph.Domain, error)
	UpdateDomain(ctx context.Context, principalID string, input UpdateDomainInput) (graph.Domain, error)
	DeleteDomain(ctx context.Context, principalID string, spaceID string, domainID string) error
}

type CreateSpaceInput struct {
	Name              string
	OwnerPrincipalID  identity.PrincipalID
	DefaultDomainKey  string
	DefaultDomainName string
	CommandID         string
}

type CreateSpaceResult struct {
	Space     domainspace.Space
	Domain    graph.Domain
	CommitLSN wal.LSN
}

type CreateDomainInput struct {
	SpaceID       string
	Key           string
	Name          string
	Description   string
	DiscoveryMode graph.DomainDiscoveryMode
	SearchMode    graph.DomainSearchMode
	SemanticMode  graph.DomainSemanticMode
	ReadOnly      bool
}

type UpdateDomainInput struct {
	SpaceID       string
	DomainID      string
	Name          *string
	Description   *string
	DiscoveryMode *graph.DomainDiscoveryMode
	SearchMode    *graph.DomainSearchMode
	SemanticMode  *graph.DomainSemanticMode
	ReadOnly      *bool
}

type PrincipalAccessAuthorizer interface {
	Authorize(ctx context.Context, principalID string, capability string, scope principalservice.AccessScope) error
	EffectiveAccess(ctx context.Context, principalID string, scope principalservice.AccessScope) (principalservice.EffectiveAccess, error)
}

type EffectiveAccess struct {
	Roles        []string
	Capabilities []string
}

// ReadRevisionProvider supplies opaque authorization and visibility revisions
// for a principal's graph read scope.
type ReadRevisionProvider interface {
	ReadVisibilityRevisions(ctx context.Context, principalID string, spaceID string, domainID string) (authorizationRevision uint64, visibilityRevision uint64, err error)
}

// ReadSecurityRevisionProvider exposes the monotonic scoped authorization tuple
// used for acquire/evaluate/re-read barriers and opaque security evidence.
type ReadSecurityRevisionProvider interface {
	ReadSecurityRevisions(ctx context.Context, principalID string, authSessionID string, spaceID string, domainID string) (principalRevision uint64, sessionRevision uint64, spaceRevision uint64, domainRevision uint64, err error)
}
