package app

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalsecurity "github.com/myceldb/mycel/internal/retrieval/security"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

type retrievalEntityAuthorizationGraph interface {
	ListNodes(context.Context, sessionmodel.GraphTransaction, int, string) ([]graphmodel.Node, string, error)
	ListEdges(context.Context, sessionmodel.GraphTransaction, int, string) ([]graphmodel.Edge, string, error)
	PinDomainRevision(context.Context, string, string, uint64) (func() error, error)
}

type retrievalEntityDomainAuthorizer interface {
	AuthorizeDomainCapability(context.Context, string, string, string, string) error
}

type retrievalEntityAuthorizer struct {
	graph   retrievalEntityAuthorizationGraph
	domains retrievalEntityDomainAuthorizer
}

func (a retrievalEntityAuthorizer) AuthorizeRetrievalEntities(ctx context.Context, scope retrievalsecurity.Scope, principalID string, request retrievalsecurity.EntityAuthorizationRequest) ([]retrievalmodel.EntityRef, error) {
	scope.SpaceID = strings.TrimSpace(scope.SpaceID)
	scope.DomainID = strings.TrimSpace(scope.DomainID)
	principalID = strings.TrimSpace(principalID)
	if a.graph == nil || a.domains == nil || scope.SpaceID == "" || scope.DomainID == "" || principalID == "" || request.Revision == 0 || request.MaximumEntities == 0 {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "authorize retrieval entities", "scope, principal, revision, and fallback population limit are required", nil)
	}
	// The current policy authority can prove all-entity access only at the
	// domain boundary. Finer policy scopes remain unsupported and fail closed.
	if err := a.domains.AuthorizeDomainCapability(ctx, principalID, scope.SpaceID, scope.DomainID, "graph.read"); err != nil {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonSecurityPopulationUnsupported, "authorize retrieval entities", "the principal does not have certifiable domain-wide graph access", err)
	}
	if len(request.EligibleEntities) != 0 {
		values := make(map[string]retrievalmodel.EntityRef, len(request.EligibleEntities))
		for _, entity := range request.EligibleEntities {
			entity = entity.Normalize()
			if err := entity.Validate(); err != nil {
				return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "authorize retrieval entities", "eligible entity identity is invalid", err)
			}
			values[entity.Key()] = entity
			if uint64(len(values)) > request.MaximumEntities {
				return nil, authorizedFallbackPopulationLimitError()
			}
		}
		return sortedRetrievalEntities(values), nil
	}
	kinds, err := retrievalAuthorizationKinds(request.EntityKinds)
	if err != nil {
		return nil, err
	}
	release, err := a.graph.PinDomainRevision(ctx, scope.SpaceID, scope.DomainID, request.Revision)
	if err != nil {
		return nil, err
	}
	defer release()
	now := time.Now().UTC()
	tx := sessionmodel.GraphTransaction{
		ID: "retrieval-authorization-" + uuid.NewString(), PrincipalID: principalID, SpaceID: scope.SpaceID, DomainID: scope.DomainID,
		Mode: sessionmodel.TransactionModeReadOnly, State: sessionmodel.TransactionStateActive, BaseRevision: int64(request.Revision),
		CreatedAt: now, LastSeen: now, ExpiresAt: now.Add(time.Minute),
	}
	values := make(map[string]retrievalmodel.EntityRef)
	appendEntity := func(value retrievalmodel.EntityRef) error {
		value = value.Normalize()
		values[value.Key()] = value
		if uint64(len(values)) > request.MaximumEntities {
			return authorizedFallbackPopulationLimitError()
		}
		return nil
	}
	if _, ok := kinds[derivedmodel.EntityKindNode]; ok {
		for token := ""; ; {
			page, next, err := a.graph.ListNodes(ctx, tx, 500, token)
			if err != nil {
				return nil, err
			}
			for _, node := range page {
				if err := appendEntity(retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: node.ID.String()}); err != nil {
					return nil, err
				}
			}
			if next == "" {
				break
			}
			token = next
		}
	}
	if _, ok := kinds[derivedmodel.EntityKindEdge]; ok {
		for token := ""; ; {
			page, next, err := a.graph.ListEdges(ctx, tx, 500, token)
			if err != nil {
				return nil, err
			}
			for _, edge := range page {
				if err := appendEntity(retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindEdge, ID: edge.ID.String()}); err != nil {
					return nil, err
				}
			}
			if next == "" {
				break
			}
			token = next
		}
	}
	return sortedRetrievalEntities(values), nil
}

func retrievalAuthorizationKinds(values []derivedmodel.EntityKind) (map[derivedmodel.EntityKind]struct{}, error) {
	if len(values) == 0 {
		return map[derivedmodel.EntityKind]struct{}{derivedmodel.EntityKindNode: {}, derivedmodel.EntityKindEdge: {}}, nil
	}
	out := make(map[derivedmodel.EntityKind]struct{}, len(values))
	for _, kind := range values {
		switch kind {
		case derivedmodel.EntityKindNode, derivedmodel.EntityKindEdge:
			out[kind] = struct{}{}
		default:
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "authorize retrieval entities", "eligible entity kind is invalid", nil)
		}
	}
	return out, nil
}

func sortedRetrievalEntities(values map[string]retrievalmodel.EntityRef) []retrievalmodel.EntityRef {
	out := make([]retrievalmodel.EntityRef, 0, len(values))
	for _, value := range values {
		out = append(out, value)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key() < out[j].Key() })
	return out
}

func authorizedFallbackPopulationLimitError() error {
	return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizedFallbackPopulationLimitExceeded, "authorize retrieval entities", "authorized entity population exceeds the effective fallback population limit", nil)
}

var _ retrievalsecurity.EntityAuthorizer = retrievalEntityAuthorizer{}
