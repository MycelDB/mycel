package catalog

import (
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
)

type ID string
type VersionID string

type ComponentKind string

const (
	ComponentCharacterFilter ComponentKind = "CHARACTER_FILTER"
	ComponentTokenizer       ComponentKind = "TOKENIZER"
	ComponentTokenFilter     ComponentKind = "TOKEN_FILTER"
)

type Component struct {
	ComponentID    string                                 `json:"component_id"`
	Kind           ComponentKind                          `json:"kind"`
	Implementation string                                 `json:"implementation"`
	Parameters     map[string]catalogmodel.ParameterValue `json:"parameters,omitempty"`
}

type Pipeline struct {
	CharacterFilters []Component `json:"character_filters,omitempty"`
	Tokenizer        Component   `json:"tokenizer"`
	TokenFilters     []Component `json:"token_filters,omitempty"`
	EmitPositions    bool        `json:"emit_positions"`
	EmitOffsets      bool        `json:"emit_offsets"`
	OffsetUnit       string      `json:"offset_unit"`
}

type Analyzer struct {
	ID              ID                `json:"id"`
	SpaceID         string            `json:"space_id"`
	DomainID        string            `json:"domain_id"`
	Key             string            `json:"key"`
	DisplayName     string            `json:"display_name"`
	Description     string            `json:"description,omitempty"`
	ActiveVersionID VersionID         `json:"active_version_id,omitempty"`
	BuiltIn         bool              `json:"built_in"`
	ETag            string            `json:"etag"`
	Labels          map[string]string `json:"labels,omitempty"`
	CreateRevision  uint64            `json:"create_revision,omitempty"`
	UpdateRevision  uint64            `json:"update_revision,omitempty"`
	CreateTime      time.Time         `json:"create_time"`
	UpdateTime      time.Time         `json:"update_time"`
	DeleteTime      time.Time         `json:"delete_time,omitempty"`
}

type Version struct {
	ID                    VersionID                           `json:"id"`
	AnalyzerID            ID                                  `json:"analyzer_id"`
	Version               uint64                              `json:"version"`
	SpaceID               string                              `json:"space_id"`
	DomainID              string                              `json:"domain_id"`
	IndexPipeline         Pipeline                            `json:"index_pipeline"`
	SearchPipeline        Pipeline                            `json:"search_pipeline"`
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
