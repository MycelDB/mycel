package definition

import (
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
)

type ID string
type VersionID string

type GenerationMode string

const (
	GenerationMycelManaged GenerationMode = "MYCEL_MANAGED"
	GenerationExternal     GenerationMode = "EXTERNAL"
	GenerationEither       GenerationMode = "EITHER"
)

type SourceCardinality string

const (
	SourceSingle   SourceCardinality = "SINGLE"
	SourceMultiple SourceCardinality = "MULTIPLE"
)

type SourceValueKind string

const (
	SourceNodeProperty SourceValueKind = "NODE_PROPERTY"
	SourceEdgeProperty SourceValueKind = "EDGE_PROPERTY"
	SourceEdgePayload  SourceValueKind = "EDGE_PAYLOAD"
	SourceEdgeMeta     SourceValueKind = "EDGE_META"
	SourceDynamicPath  SourceValueKind = "DYNAMIC_PATH"
)

type SourceSelector struct {
	ValueKind    SourceValueKind   `json:"value_kind"`
	EntityTypeID string            `json:"entity_type_id,omitempty"`
	FieldID      string            `json:"field_id,omitempty"`
	DynamicPath  string            `json:"dynamic_path,omitempty"`
	Subpath      string            `json:"subpath,omitempty"`
	Cardinality  SourceCardinality `json:"cardinality"`
	Required     bool              `json:"required"`
}

type FieldBinding struct {
	BindingID  string         `json:"binding_id"`
	OutputName string         `json:"output_name"`
	Source     SourceSelector `json:"source"`
	Order      uint32         `json:"order"`
}

type Definition struct {
	ID              ID                `json:"id"`
	SpaceID         string            `json:"space_id"`
	DomainID        string            `json:"domain_id"`
	Key             string            `json:"key"`
	DisplayName     string            `json:"display_name"`
	Description     string            `json:"description,omitempty"`
	ActiveVersionID VersionID         `json:"active_version_id,omitempty"`
	ETag            string            `json:"etag"`
	Labels          map[string]string `json:"labels,omitempty"`
	CreateRevision  uint64            `json:"create_revision,omitempty"`
	UpdateRevision  uint64            `json:"update_revision,omitempty"`
	CreateTime      time.Time         `json:"create_time"`
	UpdateTime      time.Time         `json:"update_time"`
	DeleteTime      time.Time         `json:"delete_time,omitempty"`
}

type Version struct {
	ID                                VersionID                              `json:"id"`
	DefinitionID                      ID                                     `json:"definition_id"`
	Version                           uint64                                 `json:"version"`
	SpaceID                           string                                 `json:"space_id"`
	DomainID                          string                                 `json:"domain_id"`
	EmbeddingTypeID                   string                                 `json:"embedding_type_id"`
	EmbeddingTypeFingerprint          string                                 `json:"embedding_type_fingerprint"`
	EmbeddingTypeUsageClaimID         string                                 `json:"embedding_type_usage_claim_id"`
	ClaimBindingState                 catalogmodel.LocalClaimBindingState    `json:"claim_binding_state"`
	GenerationMode                    GenerationMode                         `json:"generation_mode"`
	FieldBindings                     []FieldBinding                         `json:"field_bindings"`
	ManagedGenerationProfileVersionID string                                 `json:"managed_generation_profile_version_id,omitempty"`
	QueryInferenceProfileVersionID    string                                 `json:"query_inference_profile_version_id,omitempty"`
	BudgetPolicyVersionID             string                                 `json:"budget_policy_version_id,omitempty"`
	ResolvedDependencies              []catalogmodel.ResolvedDependency      `json:"resolved_dependencies,omitempty"`
	ResolvedParameters                map[string]catalogmodel.ParameterValue `json:"resolved_parameters,omitempty"`
	StructuralFingerprint             string                                 `json:"structural_fingerprint"`
	Lifecycle                         catalogmodel.Lifecycle                 `json:"lifecycle"`
	Readiness                         catalogmodel.Readiness                 `json:"readiness"`
	Diagnostics                       []catalogmodel.ValidationDiagnostic    `json:"diagnostics,omitempty"`
	ETag                              string                                 `json:"etag"`
	CreateRevision                    uint64                                 `json:"create_revision,omitempty"`
	UpdateRevision                    uint64                                 `json:"update_revision,omitempty"`
	CreateTime                        time.Time                              `json:"create_time"`
	UpdateTime                        time.Time                              `json:"update_time"`
}
