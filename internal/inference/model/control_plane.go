package inference

import (
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
)

type CatalogResourceKind string

const (
	CatalogResourceEndpoint        CatalogResourceKind = "ENDPOINT"
	CatalogResourceModel           CatalogResourceKind = "MODEL"
	CatalogResourceCapability      CatalogResourceKind = "CAPABILITY"
	CatalogResourcePriceDefinition CatalogResourceKind = "PRICE_DEFINITION"
)

type ResourceScope struct {
	SpaceID  string `json:"space_id,omitempty"`
	DomainID string `json:"domain_id,omitempty"`
}

type ParameterDefinition struct {
	Name          string                        `json:"name"`
	DisplayName   string                        `json:"display_name,omitempty"`
	Description   string                        `json:"description,omitempty"`
	ValueType     string                        `json:"value_type"`
	Required      bool                          `json:"required,omitempty"`
	Sensitive     bool                          `json:"sensitive,omitempty"`
	DefaultValue  *catalogmodel.ParameterValue  `json:"default_value,omitempty"`
	AllowedValues []catalogmodel.ParameterValue `json:"allowed_values,omitempty"`
	MinimumNumber float64                       `json:"minimum_number,omitempty"`
	MaximumNumber float64                       `json:"maximum_number,omitempty"`
	MaximumLength uint32                        `json:"maximum_length,omitempty"`
}

type PreprocessingContract struct {
	ContractID            string                                 `json:"contract_id"`
	ContractVersion       uint32                                 `json:"contract_version"`
	OrderedSteps          []string                               `json:"ordered_steps,omitempty"`
	Parameters            map[string]catalogmodel.ParameterValue `json:"parameters,omitempty"`
	StructuralFingerprint string                                 `json:"structural_fingerprint"`
}

type OutputContract struct {
	EmbeddingTypeID          string `json:"embedding_type_id,omitempty"`
	EmbeddingTypeFingerprint string `json:"embedding_type_fingerprint,omitempty"`
	OutputSchemaID           string `json:"output_schema_id,omitempty"`
	StructuralFingerprint    string `json:"structural_fingerprint"`
}

type EndpointVersionContract struct {
	ConnectorType        string                                 `json:"connector_type"`
	EndpointURL          string                                 `json:"endpoint_url"`
	NetworkClass         string                                 `json:"network_class"`
	PrivacyClass         string                                 `json:"privacy_class"`
	CredentialAuthTypes  []string                               `json:"credential_auth_types,omitempty"`
	ParameterDefinitions []ParameterDefinition                  `json:"parameter_definitions,omitempty"`
	ResolvedParameters   map[string]catalogmodel.ParameterValue `json:"resolved_parameters,omitempty"`
}

type ModelVersionContract struct {
	Kind                     string                `json:"kind"`
	ProviderModelName        string                `json:"provider_model_name"`
	InputModalities          []string              `json:"input_modalities,omitempty"`
	OutputModalities         []string              `json:"output_modalities,omitempty"`
	ContextTokens            uint32                `json:"context_tokens,omitempty"`
	MaximumOutputTokens      uint32                `json:"maximum_output_tokens,omitempty"`
	EmbeddingTypeID          string                `json:"embedding_type_id,omitempty"`
	EmbeddingTypeFingerprint string                `json:"embedding_type_fingerprint,omitempty"`
	Preprocessing            PreprocessingContract `json:"preprocessing_contract"`
	Output                   OutputContract        `json:"output_contract"`
}

type CapabilityVersionContract struct {
	EndpointVersionID    string                                 `json:"endpoint_version_id"`
	ModelVersionID       string                                 `json:"model_version_id"`
	Operation            string                                 `json:"operation"`
	SupportsJSONMode     bool                                   `json:"supports_json_mode,omitempty"`
	SupportsToolCalls    bool                                   `json:"supports_tool_calls,omitempty"`
	BatchingMode         string                                 `json:"batching_mode"`
	MaximumBatchItems    uint32                                 `json:"maximum_batch_items,omitempty"`
	MaximumInputTokens   uint32                                 `json:"maximum_input_tokens,omitempty"`
	MaximumOutputTokens  uint32                                 `json:"maximum_output_tokens,omitempty"`
	ParameterDefinitions []ParameterDefinition                  `json:"parameter_definitions,omitempty"`
	DefaultParameters    map[string]catalogmodel.ParameterValue `json:"default_parameters,omitempty"`
}

type PriceDefinitionVersionContract struct {
	Currency                     string   `json:"currency"`
	CapabilityVersionIDs         []string `json:"capability_version_ids"`
	FixedRequestMicros           int64    `json:"fixed_request_micros,omitempty"`
	BatchItemMicros              int64    `json:"batch_item_micros,omitempty"`
	InputMicrosPerMillionTokens  int64    `json:"input_micros_per_million_tokens,omitempty"`
	OutputMicrosPerMillionTokens int64    `json:"output_micros_per_million_tokens,omitempty"`
}

type InferenceCatalogResource struct {
	ID              string              `json:"id"`
	Kind            CatalogResourceKind `json:"kind"`
	Scope           ResourceScope       `json:"scope"`
	Key             string              `json:"key"`
	DisplayName     string              `json:"display_name"`
	Description     string              `json:"description,omitempty"`
	ActiveVersionID string              `json:"active_version_id,omitempty"`
	ETag            string              `json:"etag"`
	Labels          map[string]string   `json:"labels,omitempty"`
	CreateRevision  uint64              `json:"create_revision,omitempty"`
	UpdateRevision  uint64              `json:"update_revision,omitempty"`
	CreateTime      time.Time           `json:"create_time"`
	UpdateTime      time.Time           `json:"update_time"`
}

type InferenceCatalogVersion struct {
	ID                    string                              `json:"id"`
	Kind                  CatalogResourceKind                 `json:"kind"`
	ResourceID            string                              `json:"resource_id"`
	Version               uint64                              `json:"version"`
	Scope                 ResourceScope                       `json:"scope"`
	Endpoint              *EndpointVersionContract            `json:"endpoint,omitempty"`
	Model                 *ModelVersionContract               `json:"model,omitempty"`
	Capability            *CapabilityVersionContract          `json:"capability,omitempty"`
	PriceDefinition       *PriceDefinitionVersionContract     `json:"price_definition,omitempty"`
	ResolvedDependencies  []catalogmodel.ResolvedDependency   `json:"resolved_dependencies,omitempty"`
	StructuralFingerprint string                              `json:"structural_fingerprint"`
	Lifecycle             catalogmodel.Lifecycle              `json:"lifecycle"`
	Readiness             catalogmodel.Readiness              `json:"readiness"`
	Diagnostics           []catalogmodel.ValidationDiagnostic `json:"diagnostics,omitempty"`
	ETag                  string                              `json:"etag"`
	CreateRevision        uint64                              `json:"create_revision,omitempty"`
	UpdateRevision        uint64                              `json:"update_revision,omitempty"`
	CreateTime            time.Time                           `json:"create_time"`
	UpdateTime            time.Time                           `json:"update_time"`
}
