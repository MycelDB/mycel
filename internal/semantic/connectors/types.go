package connectors

import (
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	graph "github.com/myceldb/mycel/internal/graph/model"
	identity "github.com/myceldb/mycel/internal/identity/model"
	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
	domainspace "github.com/myceldb/mycel/internal/space/model"
)

type EmbedInput struct {
	ModelEndpointID           domainsemantic.ModelEndpointID
	ModelID                   domainsemantic.InferenceModelID
	ModelEndpointCapabilityID domainsemantic.ModelEndpointCapabilityID
	CredentialID              domainsemantic.InferenceCredentialID
	CredentialGrantID         domainsemantic.CredentialGrantID
	PolicyDecisionID          domainsemantic.PolicyDecisionID
	InferenceProfile          string
	InferenceProfileID        uuid.UUID
	SpaceID                   domainspace.SpaceID
	DomainID                  graph.DomainID
	SemanticRuleID            domainsemantic.SemanticRuleID
	EmbeddingBindingKey       string
	SemanticIndexID           domainsemantic.SemanticIndexID
	TargetNodeID              graph.NodeID
	ActorPrincipalID          identity.PrincipalID
	EffectivePrincipalID      identity.PrincipalID
	OnBehalfOfPrincipalID     identity.PrincipalID
	Input                     string
	Reason                    string
	QueryEmbedding            bool
	ProviderBudgetRequired    bool
	ProviderBudgetRequestID   string
	ProviderBudgetRetry       bool
	ProviderBudgetRetryIndex  int64
}

type EmbeddingFailure struct {
	Category   string
	Retryable  bool
	RetryAfter time.Duration
}

func (e EmbeddingFailure) Error() string {
	category := strings.TrimSpace(e.Category)
	if category == "" {
		category = "provider_error"
	}
	return fmt.Sprintf("semantic embedding failed (%s)", category)
}

type EmbeddingResponse struct {
	Vector            []float64
	InputTokens       int
	OutputTokens      int
	TotalTokens       int
	TokenCountSource  string
	ProviderRequestID string
	PolicyDecisionID  domainsemantic.PolicyDecisionID
	CredentialID      domainsemantic.InferenceCredentialID
	CredentialGrantID domainsemantic.CredentialGrantID
	EndpointID        domainsemantic.ModelEndpointID
	ModelID           domainsemantic.InferenceModelID
	CapabilityID      domainsemantic.ModelEndpointCapabilityID
}
