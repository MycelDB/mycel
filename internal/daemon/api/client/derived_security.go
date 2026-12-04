package client

import (
	"context"
	"fmt"

	graphservice "github.com/myceldb/mycel/internal/graph/service"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
)

type derivedSecurityGraph interface {
	DomainSecurityRevision(ctx context.Context, spaceID, domainID string) (uint64, error)
}

type DerivedSecurityBindingProvider struct {
	spaces spaceservice.Manager
	graphs graphservice.Manager
}

func NewDerivedSecurityBindingProvider(spaces spaceservice.Manager, graphs graphservice.Manager) *DerivedSecurityBindingProvider {
	return &DerivedSecurityBindingProvider{spaces: spaces, graphs: graphs}
}

func (p *DerivedSecurityBindingProvider) CurrentDerivedSecurityBinding(ctx context.Context, spaceID, domainID string) (string, error) {
	if p == nil || p.spaces == nil || p.graphs == nil {
		return "", fmt.Errorf("derived security binding dependencies are not configured")
	}
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return "", err
	}
	revisions, ok := p.spaces.(spaceservice.ReadSecurityRevisionProvider)
	if !ok {
		return "", fmt.Errorf("space security revisions are not configured")
	}
	principalRevision, sessionRevision, spaceRevision, domainRevision, err := revisions.ReadSecurityRevisions(ctx, principal.PrincipalID, principal.AuthSessionID, spaceID, domainID)
	if err != nil {
		return "", mapSpaceError(err, "read derived security revisions")
	}
	graphs, ok := p.graphs.(derivedSecurityGraph)
	if !ok {
		return "", fmt.Errorf("graph security revisions are not configured")
	}
	graphSecurityRevision, err := graphs.DomainSecurityRevision(ctx, spaceID, domainID)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("principal=%s:%d;session=%s:%d;space=%s:%d;domain=%s:%d;graph=%d", principal.PrincipalID, principalRevision, principal.AuthSessionID, sessionRevision, spaceID, spaceRevision, domainID, domainRevision, graphSecurityRevision), nil
}
