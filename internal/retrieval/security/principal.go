package security

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"strings"

	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
)

type PrincipalPopulationAuthority interface {
	ClassifyDomainAccessPopulation(context.Context, string, string) (principalservice.DomainAccessPopulation, error)
}

type DomainCapabilityAuthorizer interface {
	AuthorizeDomainCapability(context.Context, string, string, string, string) error
}

type ScopedSecurityRevisionSource interface {
	ReadSecurityRevisions(context.Context, string, string, string, string) (principalRevision uint64, sessionRevision uint64, spaceRevision uint64, domainRevision uint64, err error)
}

type GraphSecurityRevisionSource interface {
	DomainSecurityRevision(context.Context, string, string) (uint64, error)
}

// EntityAuthorizer is optional. Deployments that classify a population as
// mixed or fine-grained must provide authorized-ID-first enumeration; otherwise
// retrieval fails closed before any embedding is fetched or scored.
type EntityAuthorizer interface {
	AuthorizeRetrievalEntities(context.Context, Scope, string, EntityAuthorizationRequest) ([]retrievalmodel.EntityRef, error)
}

type PrincipalController struct {
	populations PrincipalPopulationAuthority
	domains     DomainCapabilityAuthorizer
	revisions   ScopedSecurityRevisionSource
	graph       GraphSecurityRevisionSource
	entities    EntityAuthorizer
}

func NewPrincipalController(populations PrincipalPopulationAuthority, domains DomainCapabilityAuthorizer, revisions ScopedSecurityRevisionSource, graph GraphSecurityRevisionSource, entities EntityAuthorizer) (*PrincipalController, error) {
	if populations == nil || domains == nil || revisions == nil || graph == nil {
		return nil, errors.New("retrieval security: principal population, domain authorization, scoped revisions, and graph security are required")
	}
	return &PrincipalController{populations: populations, domains: domains, revisions: revisions, graph: graph, entities: entities}, nil
}

func (c *PrincipalController) Capture(ctx context.Context, request CaptureRequest) (retrievalmodel.SecurityBinding, error) {
	request.Scope.SpaceID = strings.TrimSpace(request.Scope.SpaceID)
	request.Scope.DomainID = strings.TrimSpace(request.Scope.DomainID)
	request.PrincipalID = strings.TrimSpace(request.PrincipalID)
	request.AuthSessionID = strings.TrimSpace(request.AuthSessionID)
	if request.Scope.SpaceID == "" || request.Scope.DomainID == "" || request.PrincipalID == "" {
		return retrievalmodel.SecurityBinding{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "capture retrieval authorization", "space, domain, and principal are required", nil)
	}
	if err := c.domains.AuthorizeDomainCapability(ctx, request.PrincipalID, request.Scope.SpaceID, request.Scope.DomainID, "retrieval.execute"); err != nil {
		return retrievalmodel.SecurityBinding{}, retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "capture retrieval authorization", "retrieval execution is not authorized", err)
	}
	population, err := c.populations.ClassifyDomainAccessPopulation(ctx, request.Scope.SpaceID, request.Scope.DomainID)
	if err != nil {
		return retrievalmodel.SecurityBinding{}, err
	}
	class, err := principalPopulationClass(population.Class)
	if err != nil {
		return retrievalmodel.SecurityBinding{}, err
	}
	principalRevision, sessionRevision, spaceRevision, domainRevision, err := c.revisions.ReadSecurityRevisions(ctx, request.PrincipalID, request.AuthSessionID, request.Scope.SpaceID, request.Scope.DomainID)
	if err != nil {
		return retrievalmodel.SecurityBinding{}, err
	}
	graphRevision, err := c.graph.DomainSecurityRevision(ctx, request.Scope.SpaceID, request.Scope.DomainID)
	if err != nil {
		return retrievalmodel.SecurityBinding{}, err
	}
	authorizationRevision, err := retrievalAuthorizationDigest(request, population.AuthorizationRevision, principalRevision, sessionRevision, spaceRevision, domainRevision, graphRevision)
	if err != nil {
		return retrievalmodel.SecurityBinding{}, err
	}
	populationID := indexmodel.StableSecurityPopulationID(request.Scope.SpaceID, request.Scope.DomainID)
	populationVersionID := indexmodel.StableSecurityPopulationVersionID(populationID, 1, population.MembershipPolicyFingerprint)
	if request.Expected != nil {
		expected := *request.Expected
		if expected.SecurityPopulationID != populationID || expected.MembershipPolicyFingerprint != population.MembershipPolicyFingerprint || expected.Class != class {
			return retrievalmodel.SecurityBinding{}, retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "capture retrieval authorization", "security population binding changed", nil)
		}
		populationVersionID = expected.SecurityPopulationVersionID
	}
	binding := retrievalmodel.SecurityBinding{
		PrincipalID: request.PrincipalID, AuthSessionID: request.AuthSessionID, SpaceID: request.Scope.SpaceID, DomainID: request.Scope.DomainID,
		AuthorizationRevision: authorizationRevision,
		SecurityPopulationID:  populationID, SecurityPopulationVersionID: populationVersionID,
		MembershipPolicyFingerprint: population.MembershipPolicyFingerprint, Class: class,
	}
	if err := binding.Validate(); err != nil {
		return retrievalmodel.SecurityBinding{}, retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "capture retrieval authorization", "security authority returned incomplete evidence", err)
	}
	return binding, nil
}

func (c *PrincipalController) AuthorizeEntities(ctx context.Context, binding retrievalmodel.SecurityBinding, request EntityAuthorizationRequest) ([]retrievalmodel.EntityRef, error) {
	if err := c.Recheck(ctx, binding); err != nil {
		return nil, err
	}
	requested, err := normalizedEntities(request.EligibleEntities)
	if err != nil {
		return nil, err
	}
	request.EligibleEntities = requested
	if binding.Class == indexmodel.SecurityPopulationHomogeneous {
		if request.MaximumEntities != 0 && uint64(len(requested)) > request.MaximumEntities {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonAuthorizedFallbackPopulationLimitExceeded, "authorize retrieval entities", "eligible entity population exceeds the effective fallback population limit", nil)
		}
		return requested, nil
	}
	if c.entities == nil {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonSecurityPopulationUnsupported, "authorize retrieval entities", "authorized-ID-first enumeration is unavailable for this security population", nil)
	}
	values, err := c.entities.AuthorizeRetrievalEntities(ctx, Scope{SpaceID: binding.SpaceID, DomainID: binding.DomainID}, binding.PrincipalID, request)
	if err != nil {
		return nil, err
	}
	values, err = normalizedEntities(values)
	if err != nil {
		return nil, err
	}
	if request.MaximumEntities != 0 && uint64(len(values)) > request.MaximumEntities {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonAuthorizedFallbackPopulationLimitExceeded, "authorize retrieval entities", "authorized entity population exceeds the effective fallback population limit", nil)
	}
	return values, nil
}

func (c *PrincipalController) Recheck(ctx context.Context, captured retrievalmodel.SecurityBinding) error {
	if err := captured.Validate(); err != nil || strings.TrimSpace(captured.SpaceID) == "" || strings.TrimSpace(captured.DomainID) == "" {
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "recheck retrieval authorization", "captured authorization evidence is invalid", err)
	}
	current, err := c.Capture(ctx, CaptureRequest{
		Scope: Scope{SpaceID: captured.SpaceID, DomainID: captured.DomainID}, PrincipalID: captured.PrincipalID,
		AuthSessionID: captured.AuthSessionID, Expected: &captured,
	})
	if err != nil {
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "recheck retrieval authorization", "authorization changed during execution", err)
	}
	if !sameBinding(current, captured) {
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "recheck retrieval authorization", "authorization changed during execution", nil)
	}
	return nil
}

func principalPopulationClass(value principalservice.DomainAccessPopulationClass) (indexmodel.SecurityPopulationClass, error) {
	switch value {
	case principalservice.DomainAccessPopulationHomogeneous:
		return indexmodel.SecurityPopulationHomogeneous, nil
	case principalservice.DomainAccessPopulationFineGrained:
		return indexmodel.SecurityPopulationFineGrained, nil
	default:
		return "", retrievalmodel.NewError(retrievalmodel.ReasonSecurityPopulationUnsupported, "classify retrieval security", "security population class is unsupported", nil)
	}
}

func retrievalAuthorizationDigest(request CaptureRequest, populationRevision string, principalRevision, sessionRevision, spaceRevision, domainRevision, graphRevision uint64) (string, error) {
	material := struct {
		Version            string `json:"version"`
		PrincipalID        string `json:"principal_id"`
		AuthSessionID      string `json:"auth_session_id,omitempty"`
		SpaceID            string `json:"space_id"`
		DomainID           string `json:"domain_id"`
		PopulationRevision string `json:"population_revision"`
		PrincipalRevision  uint64 `json:"principal_revision"`
		SessionRevision    uint64 `json:"session_revision"`
		SpaceRevision      uint64 `json:"space_revision"`
		DomainRevision     uint64 `json:"domain_revision"`
		GraphRevision      uint64 `json:"graph_revision"`
	}{"retrieval-authorization.v1", request.PrincipalID, request.AuthSessionID, request.Scope.SpaceID, request.Scope.DomainID, populationRevision, principalRevision, sessionRevision, spaceRevision, domainRevision, graphRevision}
	raw, err := json.Marshal(material)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func normalizedEntities(values []retrievalmodel.EntityRef) ([]retrievalmodel.EntityRef, error) {
	seen := make(map[string]retrievalmodel.EntityRef, len(values))
	for _, value := range values {
		value = value.Normalize()
		if err := value.Validate(); err != nil {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "authorize retrieval entities", "eligible entity is invalid", err)
		}
		seen[value.Key()] = value
	}
	out := make([]retrievalmodel.EntityRef, 0, len(seen))
	for _, value := range seen {
		out = append(out, value)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key() < out[j].Key() })
	return out, nil
}
