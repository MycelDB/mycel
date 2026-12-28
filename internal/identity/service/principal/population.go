package principal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

type DomainAccessPopulationClass string

const (
	DomainAccessPopulationHomogeneous DomainAccessPopulationClass = "HOMOGENEOUS"
	DomainAccessPopulationFineGrained DomainAccessPopulationClass = "FINE_GRAINED"
)

type DomainAccessPopulation struct {
	Class                       DomainAccessPopulationClass
	MembershipPolicyFingerprint string
	AuthorizationRevision       string
}

// ClassifyDomainAccessPopulation proves whether graph-read authorization for a
// domain is all-or-none at the domain boundary. The current principal policy
// model has only system, space and domain grants; any graph-read grant using an
// unknown or finer scope fails closed as FINE_GRAINED.
func (m *Module) ClassifyDomainAccessPopulation(ctx context.Context, spaceID, domainID string) (DomainAccessPopulation, error) {
	spaceID = strings.TrimSpace(spaceID)
	domainID = strings.TrimSpace(domainID)
	if spaceID == "" || domainID == "" {
		return DomainAccessPopulation{}, fmt.Errorf("space_id and domain_id are required")
	}
	if forwarder := m.populationReadForwarderForReplica(); forwarder != nil {
		return forwarder.ForwardDomainAccessPopulationRead(ctx, spaceID, domainID)
	}
	if err := m.EnsureLinearizableRead(ctx); err != nil {
		return DomainAccessPopulation{}, err
	}
	principals, err := m.store.ListPrincipals(ctx)
	if err != nil {
		return DomainAccessPopulation{}, err
	}
	roles, err := m.store.ListRoleBindings(ctx, "")
	if err != nil {
		return DomainAccessPopulation{}, err
	}
	grants, err := m.store.ListCapabilityGrants(ctx, "")
	if err != nil {
		return DomainAccessPopulation{}, err
	}
	active := make(map[string]Principal, len(principals))
	for _, value := range principals {
		value = value.normalized()
		if value.State == PrincipalStateActive {
			active[value.ID] = value
		}
	}
	type policyEntry struct {
		Kind        string `json:"kind"`
		PrincipalID string `json:"principal_id"`
		Permission  string `json:"permission"`
		ScopeType   string `json:"scope_type"`
		SpaceID     string `json:"space_id,omitempty"`
		DomainID    string `json:"domain_id,omitempty"`
	}
	entries := make([]policyEntry, 0, len(roles)+len(grants))
	fineGrained := false
	for _, binding := range roles {
		if binding.State != GrantStateActive || !roleGrantsGraphRead(binding.Role) {
			continue
		}
		if _, ok := active[binding.PrincipalID]; !ok || !scopePotentiallyTargetsDomain(binding.Scope, spaceID, domainID) {
			continue
		}
		if !coarsePopulationScope(binding.Scope) {
			fineGrained = true
		}
		entries = append(entries, policyEntry{Kind: "role", PrincipalID: binding.PrincipalID, Permission: canonicalRole(binding.Role), ScopeType: binding.Scope.Type, SpaceID: binding.Scope.SpaceID, DomainID: binding.Scope.DomainID})
	}
	for _, grant := range grants {
		if grant.State != GrantStateActive || !capabilityMatches(grant.Capability, "graph.read") {
			continue
		}
		if _, ok := active[grant.PrincipalID]; !ok || !scopePotentiallyTargetsDomain(grant.Scope, spaceID, domainID) {
			continue
		}
		if !coarsePopulationScope(grant.Scope) {
			fineGrained = true
		}
		entries = append(entries, policyEntry{Kind: "capability", PrincipalID: grant.PrincipalID, Permission: canonicalCapability(grant.Capability), ScopeType: grant.Scope.Type, SpaceID: grant.Scope.SpaceID, DomainID: grant.Scope.DomainID})
	}
	sort.Slice(entries, func(i, j int) bool {
		left, right := entries[i], entries[j]
		if left.PrincipalID != right.PrincipalID {
			return left.PrincipalID < right.PrincipalID
		}
		if left.Kind != right.Kind {
			return left.Kind < right.Kind
		}
		if left.Permission != right.Permission {
			return left.Permission < right.Permission
		}
		if left.ScopeType != right.ScopeType {
			return left.ScopeType < right.ScopeType
		}
		if left.SpaceID != right.SpaceID {
			return left.SpaceID < right.SpaceID
		}
		return left.DomainID < right.DomainID
	})
	class := DomainAccessPopulationHomogeneous
	if fineGrained {
		class = DomainAccessPopulationFineGrained
	}
	membershipFingerprint, err := populationDigest(struct {
		Version  string                      `json:"version"`
		Class    DomainAccessPopulationClass `json:"class"`
		SpaceID  string                      `json:"space_id"`
		DomainID string                      `json:"domain_id"`
	}{"domain-access-population.v1", class, spaceID, domainID})
	if err != nil {
		return DomainAccessPopulation{}, err
	}
	authorizationRevision, err := populationDigest(struct {
		Version  string        `json:"version"`
		SpaceID  string        `json:"space_id"`
		DomainID string        `json:"domain_id"`
		Entries  []policyEntry `json:"entries"`
	}{"domain-access-authorization.v1", spaceID, domainID, entries})
	if err != nil {
		return DomainAccessPopulation{}, err
	}
	return DomainAccessPopulation{Class: class, MembershipPolicyFingerprint: membershipFingerprint, AuthorizationRevision: authorizationRevision}, nil
}

func roleGrantsGraphRead(role string) bool {
	for _, capability := range roleCapabilities(role) {
		if capabilityMatches(capability, "graph.read") {
			return true
		}
	}
	return false
}

func coarsePopulationScope(scope AccessScope) bool {
	switch normalizeScope(scope).Type {
	case "system", "space", "domain":
		return true
	default:
		return false
	}
}

func scopePotentiallyTargetsDomain(scope AccessScope, spaceID, domainID string) bool {
	scope = normalizeScope(scope)
	if scope.SpaceID != "" && scope.SpaceID != spaceID {
		return false
	}
	if scope.DomainID != "" && scope.DomainID != domainID {
		return false
	}
	return true
}

func populationDigest(value any) (string, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}
