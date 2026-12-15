// Package security defines the current-authorization fence used by retrieval
// read views. Concrete daemon/principal adapters are added with the public API.
package security

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"

	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
)

type Scope struct {
	SpaceID  string
	DomainID string
}

type CaptureRequest struct {
	Scope         Scope
	PrincipalID   string
	AuthSessionID string
	Expected      *retrievalmodel.SecurityBinding
}

type EntityAuthorizationRequest struct {
	Revision         uint64
	EligibleEntities []retrievalmodel.EntityRef
	EntityKinds      []derivedmodel.EntityKind
	MaximumEntities  uint64
}

type Controller interface {
	Capture(context.Context, CaptureRequest) (retrievalmodel.SecurityBinding, error)
	AuthorizeEntities(context.Context, retrievalmodel.SecurityBinding, EntityAuthorizationRequest) ([]retrievalmodel.EntityRef, error)
	Recheck(context.Context, retrievalmodel.SecurityBinding) error
}

// StaticController is a deterministic implementation for embedded deployments
// and tests. Public daemon wiring replaces it with the principal authority.
type StaticController struct {
	mu                 sync.RWMutex
	binding            retrievalmodel.SecurityBinding
	authorizedEntities map[string]retrievalmodel.EntityRef
}

func NewStaticController(binding retrievalmodel.SecurityBinding, authorizedEntities []retrievalmodel.EntityRef) (*StaticController, error) {
	if err := binding.Validate(); err != nil {
		return nil, err
	}
	values := make(map[string]retrievalmodel.EntityRef, len(authorizedEntities))
	for _, entity := range authorizedEntities {
		entity = entity.Normalize()
		if err := entity.Validate(); err != nil {
			return nil, err
		}
		values[entity.Key()] = entity
	}
	return &StaticController{binding: binding, authorizedEntities: values}, nil
}

func (c *StaticController) Capture(ctx context.Context, request CaptureRequest) (retrievalmodel.SecurityBinding, error) {
	if err := ctx.Err(); err != nil {
		return retrievalmodel.SecurityBinding{}, err
	}
	c.mu.RLock()
	binding := c.binding
	c.mu.RUnlock()
	if strings.TrimSpace(request.PrincipalID) == "" || strings.TrimSpace(request.PrincipalID) != strings.TrimSpace(binding.PrincipalID) {
		return retrievalmodel.SecurityBinding{}, errors.New("retrieval security: principal is not authorized")
	}
	if request.Expected != nil {
		expected := *request.Expected
		if expected.SecurityPopulationID != binding.SecurityPopulationID ||
			expected.SecurityPopulationVersionID != binding.SecurityPopulationVersionID ||
			expected.MembershipPolicyFingerprint != binding.MembershipPolicyFingerprint ||
			expected.Class != binding.Class {
			return retrievalmodel.SecurityBinding{}, errors.New("retrieval security: population binding changed")
		}
	}
	return binding, nil
}

func (c *StaticController) AuthorizeEntities(ctx context.Context, binding retrievalmodel.SecurityBinding, request EntityAuthorizationRequest) ([]retrievalmodel.EntityRef, error) {
	if err := c.Recheck(ctx, binding); err != nil {
		return nil, err
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	kinds := make(map[derivedmodel.EntityKind]struct{}, len(request.EntityKinds))
	for _, kind := range request.EntityKinds {
		kinds[kind] = struct{}{}
	}
	include := func(entity retrievalmodel.EntityRef) bool {
		_, ok := kinds[entity.Kind]
		return len(kinds) == 0 || ok
	}
	out := make([]retrievalmodel.EntityRef, 0)
	if len(request.EligibleEntities) == 0 {
		out = make([]retrievalmodel.EntityRef, 0, len(c.authorizedEntities))
		for _, entity := range c.authorizedEntities {
			if include(entity) {
				out = append(out, entity)
			}
		}
	} else {
		for _, entity := range request.EligibleEntities {
			entity = entity.Normalize()
			if _, ok := c.authorizedEntities[entity.Key()]; ok && include(entity) {
				out = append(out, entity)
			}
		}
	}
	if request.MaximumEntities != 0 && uint64(len(out)) > request.MaximumEntities {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonAuthorizedFallbackPopulationLimitExceeded, "authorize retrieval entities", "authorized entity population exceeds the effective fallback population limit", nil)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key() < out[j].Key() })
	return out, nil
}

func (c *StaticController) Recheck(ctx context.Context, captured retrievalmodel.SecurityBinding) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.RLock()
	current := c.binding
	c.mu.RUnlock()
	if !sameBinding(current, captured) {
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "recheck retrieval authorization", "authorization or security population changed", nil)
	}
	return nil
}

func (c *StaticController) SetAuthorizationRevision(revision string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.binding.AuthorizationRevision = revision
}

func sameBinding(left, right retrievalmodel.SecurityBinding) bool {
	return strings.TrimSpace(left.PrincipalID) == strings.TrimSpace(right.PrincipalID) &&
		strings.TrimSpace(left.AuthSessionID) == strings.TrimSpace(right.AuthSessionID) &&
		strings.TrimSpace(left.SpaceID) == strings.TrimSpace(right.SpaceID) &&
		strings.TrimSpace(left.DomainID) == strings.TrimSpace(right.DomainID) &&
		left.AuthorizationRevision == right.AuthorizationRevision &&
		left.SecurityPopulationID == right.SecurityPopulationID &&
		left.SecurityPopulationVersionID == right.SecurityPopulationVersionID &&
		left.MembershipPolicyFingerprint == right.MembershipPolicyFingerprint &&
		left.Class == right.Class
}
