package service

import (
	"context"
	"fmt"

	principal "github.com/myceldb/mycel/internal/identity/service/principal"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

type PrincipalPopulationSource interface {
	ClassifyDomainAccessPopulation(context.Context, string, string) (principal.DomainAccessPopulation, error)
}

type PrincipalPopulationClassifier struct {
	source PrincipalPopulationSource
}

func NewPrincipalPopulationClassifier(source PrincipalPopulationSource) (*PrincipalPopulationClassifier, error) {
	if source == nil {
		return nil, fmt.Errorf("%w: principal population source is required", ErrInvalidArgument)
	}
	return &PrincipalPopulationClassifier{source: source}, nil
}

func (c *PrincipalPopulationClassifier) ClassifyDomainPopulation(ctx context.Context, scope Scope) (PopulationClassification, error) {
	classification, err := c.source.ClassifyDomainAccessPopulation(ctx, scope.SpaceID, scope.DomainID)
	if err != nil {
		return PopulationClassification{}, err
	}
	class := indexmodel.SecurityPopulationFineGrained
	switch classification.Class {
	case principal.DomainAccessPopulationHomogeneous:
		class = indexmodel.SecurityPopulationHomogeneous
	case principal.DomainAccessPopulationFineGrained:
	default:
		return PopulationClassification{}, fmt.Errorf("%w: unknown principal population class %q", ErrInvalidArgument, classification.Class)
	}
	return PopulationClassification{
		Class: class, MembershipPolicyFingerprint: classification.MembershipPolicyFingerprint,
		AuthorizationRevision: classification.AuthorizationRevision,
	}, nil
}
