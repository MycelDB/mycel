// Package model contains transport-neutral retrieval identities, policies,
// candidates, evidence and structured failures.
package model

import (
	"fmt"
	"strings"

	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

type IdentityDomain string

const (
	IdentityDomainEmbedding IdentityDomain = "EMBEDDING"
	IdentityDomainEntity    IdentityDomain = "ENTITY"
)

type EntityRef struct {
	Kind derivedmodel.EntityKind `json:"kind"`
	ID   string                  `json:"id"`
}

func (r EntityRef) Normalize() EntityRef {
	r.ID = strings.TrimSpace(r.ID)
	return r
}

func (r EntityRef) Key() string {
	r = r.Normalize()
	return string(r.Kind) + "\x00" + r.ID
}

func (r EntityRef) Validate() error {
	r = r.Normalize()
	if r.ID == "" {
		return fmt.Errorf("entity id is required")
	}
	switch r.Kind {
	case derivedmodel.EntityKindNode, derivedmodel.EntityKindEdge:
		return nil
	default:
		return fmt.Errorf("entity kind is unsupported")
	}
}

func (r EntityRef) DataRef() derivedmodel.DataRef {
	return derivedmodel.DataRef{EntityKind: r.Kind, EntityID: strings.TrimSpace(r.ID), Kind: derivedmodel.DataKindEntity}
}

type SecurityBinding struct {
	PrincipalID                 string
	AuthSessionID               string
	SpaceID                     string
	DomainID                    string
	AuthorizationRevision       string
	SecurityPopulationID        indexmodel.SecurityPopulationID
	SecurityPopulationVersionID indexmodel.SecurityPopulationVersionID
	MembershipPolicyFingerprint string
	Class                       indexmodel.SecurityPopulationClass
}

func (b SecurityBinding) Validate() error {
	if strings.TrimSpace(b.PrincipalID) == "" || strings.TrimSpace(b.AuthorizationRevision) == "" {
		return fmt.Errorf("principal and authorization revision are required")
	}
	if b.SecurityPopulationID == "" || b.SecurityPopulationVersionID == "" || strings.TrimSpace(b.MembershipPolicyFingerprint) == "" {
		return fmt.Errorf("security population binding is incomplete")
	}
	switch b.Class {
	case indexmodel.SecurityPopulationHomogeneous, indexmodel.SecurityPopulationMixed, indexmodel.SecurityPopulationFineGrained:
		return nil
	default:
		return fmt.Errorf("security population class is unsupported")
	}
}

type CandidateBinding struct {
	DataRevision   uint64
	IdentityDomain IdentityDomain
	Security       SecurityBinding
}

func (b CandidateBinding) Validate() error {
	if b.DataRevision == 0 {
		return fmt.Errorf("candidate data revision is required")
	}
	if b.IdentityDomain != IdentityDomainEmbedding && b.IdentityDomain != IdentityDomainEntity {
		return fmt.Errorf("candidate identity domain is unsupported")
	}
	return b.Security.Validate()
}

func (b CandidateBinding) Compatible(other CandidateBinding) bool {
	return b.DataRevision == other.DataRevision &&
		b.IdentityDomain == other.IdentityDomain &&
		strings.TrimSpace(b.Security.PrincipalID) == strings.TrimSpace(other.Security.PrincipalID) &&
		strings.TrimSpace(b.Security.AuthSessionID) == strings.TrimSpace(other.Security.AuthSessionID) &&
		strings.TrimSpace(b.Security.SpaceID) == strings.TrimSpace(other.Security.SpaceID) &&
		strings.TrimSpace(b.Security.DomainID) == strings.TrimSpace(other.Security.DomainID) &&
		b.Security.AuthorizationRevision == other.Security.AuthorizationRevision &&
		b.Security.SecurityPopulationID == other.Security.SecurityPopulationID &&
		b.Security.SecurityPopulationVersionID == other.Security.SecurityPopulationVersionID &&
		b.Security.MembershipPolicyFingerprint == other.Security.MembershipPolicyFingerprint &&
		b.Security.Class == other.Security.Class
}

type EmbeddingReference struct {
	EmbeddingID         string
	SetID               string
	DefinitionVersionID string
	Entity              EntityRef
	PartitionKey        string
	Freshness           derivedmodel.Freshness
}
