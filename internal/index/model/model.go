package model

import (
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
)

type (
	IndexID                     string
	IndexVersionID              string
	IndexPartitionID            string
	IndexGenerationID           string
	SecurityPopulationID        string
	SecurityPopulationVersionID string
	OperationID                 string
)

type Kind string

const (
	KindVector  Kind = "VECTOR"
	KindLexical Kind = "LEXICAL"
)

type VersionLifecycle string

const (
	VersionLifecyclePreparing  VersionLifecycle = "PREPARING"
	VersionLifecycleActive     VersionLifecycle = "ACTIVE"
	VersionLifecycleDeprecated VersionLifecycle = "DEPRECATED"
	VersionLifecycleRetired    VersionLifecycle = "RETIRED"
	VersionLifecycleDeleted    VersionLifecycle = "DELETED"
)

type Algorithm string

const (
	AlgorithmFlat          Algorithm = "FLAT"
	AlgorithmHNSW          Algorithm = "HNSW"
	AlgorithmLexicalNative Algorithm = "LEXICAL_NATIVE"

	HNSWMinimumMaximumConnections = uint32(4)
	HNSWMaximumMaximumConnections = uint32(64)
	HNSWDefaultMaximumConnections = uint32(16)
	HNSWMinimumConstructionEffort = uint32(16)
	HNSWMaximumConstructionEffort = uint32(4096)
	HNSWDefaultConstructionEffort = uint32(200)
)

type GenerationState string

const (
	GenerationStateBuilding   GenerationState = "BUILDING"
	GenerationStateCatchingUp GenerationState = "CATCHING_UP"
	GenerationStateReady      GenerationState = "READY"
	GenerationStateServing    GenerationState = "SERVING"
	GenerationStateSuperseded GenerationState = "SUPERSEDED"
	GenerationStateFailed     GenerationState = "FAILED"
)

type PartitionMode string

const (
	PartitionModeSingle PartitionMode = "SINGLE"
	PartitionModeField  PartitionMode = "FIELD"
)

type MissingPartitionValuePolicy string

const (
	MissingPartitionValueReject  MissingPartitionValuePolicy = "REJECT"
	MissingPartitionValueDefault MissingPartitionValuePolicy = "DEFAULT_PARTITION"
)

type Metric string

const (
	MetricCosine       Metric = "COSINE"
	MetricInnerProduct Metric = "INNER_PRODUCT"
	MetricSquaredL2    Metric = "SQUARED_L2"
)

type SecurityPopulationClass string

const (
	SecurityPopulationHomogeneous SecurityPopulationClass = "HOMOGENEOUS"
	SecurityPopulationMixed       SecurityPopulationClass = "MIXED"
	SecurityPopulationFineGrained SecurityPopulationClass = "FINE_GRAINED"
)

type OperationKind string

const (
	OperationBuildVersion  OperationKind = "BUILD_VERSION"
	OperationRetireVersion OperationKind = "RETIRE_VERSION"
	OperationDeleteIndex   OperationKind = "DELETE_INDEX"
)

type OperationState string

const (
	OperationPending   OperationState = "PENDING"
	OperationSucceeded OperationState = "SUCCEEDED"
	OperationFailed    OperationState = "FAILED"
	OperationCancelled OperationState = "CANCELLED"
)

type MaintenanceOperationState string

const (
	MaintenanceOperationRunning   MaintenanceOperationState = "RUNNING"
	MaintenanceOperationSucceeded MaintenanceOperationState = "SUCCEEDED"
	MaintenanceOperationFailed    MaintenanceOperationState = "FAILED"
	MaintenanceOperationCancelled MaintenanceOperationState = "CANCELLED"
)

type MembershipDefinition struct {
	EmbeddingDefinitionVersionIDs []string                    `json:"embedding_definition_version_ids"`
	LexicalProjections            []LexicalDocumentProjection `json:"lexical_projections,omitempty"`
}

type LexicalDocumentProjection struct {
	ProjectionID string                      `json:"projection_id"`
	EntityKind   derivedmodel.EntityKind     `json:"entity_kind"`
	Fields       []LexicalFieldConfiguration `json:"fields"`
}

type LexicalFieldConfiguration struct {
	LexicalFieldID          string `json:"lexical_field_id"`
	SourceFieldID           string `json:"source_field_id"`
	IndexAnalyzerVersionID  string `json:"index_analyzer_version_id"`
	SearchAnalyzerVersionID string `json:"search_analyzer_version_id"`
	EmitPositions           bool   `json:"emit_positions"`
	EmitOffsets             bool   `json:"emit_offsets"`
}

type LexicalRankingAlgorithm string

const (
	LexicalRankingBM25  LexicalRankingAlgorithm = "BM25"
	LexicalRankingBM25F LexicalRankingAlgorithm = "BM25F"

	LexicalDefaultK1 = 1.2
	LexicalDefaultB  = 0.75
)

type LexicalFieldRanking struct {
	LexicalFieldID string   `json:"lexical_field_id"`
	Weight         float64  `json:"weight"`
	B              *float64 `json:"b,omitempty"`
}

type LexicalRankingConfiguration struct {
	Algorithm LexicalRankingAlgorithm `json:"algorithm"`
	K1        *float64                `json:"k1,omitempty"`
	B         *float64                `json:"b,omitempty"`
	Fields    []LexicalFieldRanking   `json:"fields,omitempty"`
}

type LexicalConfiguration struct {
	DefaultRanking LexicalRankingConfiguration `json:"default_ranking"`
}

type PartitionDefinition struct {
	Mode                PartitionMode               `json:"mode"`
	FieldID             string                      `json:"field_id,omitempty"`
	MissingValuePolicy  MissingPartitionValuePolicy `json:"missing_value_policy"`
	DefaultPartitionKey string                      `json:"default_partition_key,omitempty"`
}

type HNSWConstructionConfiguration struct {
	MaximumConnections uint32 `json:"maximum_connections"`
	ConstructionEffort uint32 `json:"construction_effort"`
}

type VectorConfiguration struct {
	EmbeddingTypeID          string                         `json:"embedding_type_id"`
	EmbeddingTypeFingerprint string                         `json:"embedding_type_fingerprint"`
	Metric                   Metric                         `json:"metric"`
	PermittedAlgorithms      []Algorithm                    `json:"permitted_algorithms"`
	Dimensions               uint32                         `json:"dimensions,omitempty"`
	HNSW                     *HNSWConstructionConfiguration `json:"hnsw,omitempty"`
}

type SecurityPopulationBinding struct {
	SecurityPopulationID        SecurityPopulationID        `json:"security_population_id"`
	SecurityPopulationVersionID SecurityPopulationVersionID `json:"security_population_version_id"`
	MembershipPolicyFingerprint string                      `json:"membership_policy_fingerprint"`
}

type Index struct {
	ID              IndexID           `json:"id"`
	SpaceID         string            `json:"space_id"`
	DomainID        string            `json:"domain_id"`
	Key             string            `json:"key"`
	DisplayName     string            `json:"display_name"`
	Description     string            `json:"description,omitempty"`
	Kind            Kind              `json:"kind"`
	ActiveVersionID IndexVersionID    `json:"active_version_id,omitempty"`
	ETag            string            `json:"etag"`
	Labels          map[string]string `json:"labels,omitempty"`
	Revision        uint64            `json:"revision"`
	CreateTime      time.Time         `json:"create_time"`
	UpdateTime      time.Time         `json:"update_time"`
	DeleteTime      time.Time         `json:"delete_time,omitempty"`
}

type Version struct {
	ID                    IndexVersionID                      `json:"id"`
	IndexID               IndexID                             `json:"index_id"`
	Version               uint64                              `json:"version"`
	SpaceID               string                              `json:"space_id"`
	DomainID              string                              `json:"domain_id"`
	Kind                  Kind                                `json:"kind"`
	Membership            MembershipDefinition                `json:"membership"`
	Partitioning          PartitionDefinition                 `json:"partitioning"`
	VectorConfiguration   VectorConfiguration                 `json:"vector_configuration"`
	LexicalConfiguration  *LexicalConfiguration               `json:"lexical_configuration,omitempty"`
	SecurityPopulation    SecurityPopulationBinding           `json:"security_population"`
	ResolvedDependencies  []catalogmodel.ResolvedDependency   `json:"resolved_dependencies,omitempty"`
	StructuralFingerprint string                              `json:"structural_fingerprint"`
	Lifecycle             VersionLifecycle                    `json:"lifecycle"`
	Readiness             catalogmodel.Readiness              `json:"readiness"`
	Diagnostics           []catalogmodel.ValidationDiagnostic `json:"diagnostics,omitempty"`
	ActivationRevision    uint64                              `json:"activation_revision,omitempty"`
	ETag                  string                              `json:"etag"`
	Revision              uint64                              `json:"revision"`
	CreateTime            time.Time                           `json:"create_time"`
	UpdateTime            time.Time                           `json:"update_time"`
}

type SecurityPopulation struct {
	ID               SecurityPopulationID        `json:"id"`
	SpaceID          string                      `json:"space_id"`
	DomainID         string                      `json:"domain_id"`
	CurrentVersionID SecurityPopulationVersionID `json:"current_version_id"`
	Revision         uint64                      `json:"revision"`
	CreateTime       time.Time                   `json:"create_time"`
	UpdateTime       time.Time                   `json:"update_time"`
}

type SecurityPopulationVersion struct {
	ID                          SecurityPopulationVersionID `json:"id"`
	SecurityPopulationID        SecurityPopulationID        `json:"security_population_id"`
	Version                     uint64                      `json:"version"`
	SpaceID                     string                      `json:"space_id"`
	DomainID                    string                      `json:"domain_id"`
	Class                       SecurityPopulationClass     `json:"class"`
	MembershipPolicyFingerprint string                      `json:"membership_policy_fingerprint"`
	Revision                    uint64                      `json:"revision"`
	CreateTime                  time.Time                   `json:"create_time"`
}

type OperationIntent struct {
	ID              OperationID    `json:"id"`
	Kind            OperationKind  `json:"kind"`
	State           OperationState `json:"state"`
	TargetIndexID   IndexID        `json:"target_index_id,omitempty"`
	TargetVersionID IndexVersionID `json:"target_version_id,omitempty"`
	LogicalRevision uint64         `json:"logical_revision"`
	Diagnostic      string         `json:"diagnostic,omitempty"`
	CreateTime      time.Time      `json:"create_time"`
	UpdateTime      time.Time      `json:"update_time"`
}

type MaintenanceOperationTarget struct {
	IndexID                      IndexID           `json:"index_id,omitempty"`
	IndexVersionID               IndexVersionID    `json:"index_version_id,omitempty"`
	IndexGenerationID            IndexGenerationID `json:"index_generation_id,omitempty"`
	PartitionKey                 string            `json:"partition_key,omitempty"`
	NodeID                       uint64            `json:"node_id,omitempty"`
	EmbeddingDefinitionVersionID string            `json:"embedding_definition_version_id,omitempty"`
}

type MaintenanceOperation struct {
	ID                            OperationID                `json:"id"`
	Kind                          string                     `json:"kind"`
	Target                        MaintenanceOperationTarget `json:"target"`
	RequestDigest                 string                     `json:"request_digest"`
	State                         MaintenanceOperationState  `json:"state"`
	Cancellable                   bool                       `json:"cancellable"`
	TerminalErrorReason           string                     `json:"terminal_error_reason,omitempty"`
	TerminalErrorRetryDisposition string                     `json:"terminal_error_retry_disposition,omitempty"`
	TerminalErrorMetadata         map[string]string          `json:"terminal_error_metadata,omitempty"`
	Attempt                       uint64                     `json:"attempt"`
	LogicalRevision               uint64                     `json:"logical_revision"`
	OwnerNodeID                   uint64                     `json:"owner_node_id,omitempty"`
	OwnerTerm                     uint64                     `json:"owner_term,omitempty"`
	OwnerEpoch                    string                     `json:"owner_epoch"`
	CreateTime                    time.Time                  `json:"create_time"`
	UpdateTime                    time.Time                  `json:"update_time"`
}

type IdempotencyRecord struct {
	PrincipalID       string `json:"principal_id"`
	Key               string `json:"key"`
	RequestDigest     string `json:"request_digest"`
	CommandID         string `json:"command_id"`
	CommittedRevision uint64 `json:"committed_revision"`
	ResultKind        string `json:"result_kind"`
	ResultID          string `json:"result_id"`
	SecondaryResultID string `json:"secondary_result_id,omitempty"`
}

type Generation struct {
	ID                 IndexGenerationID                   `json:"id"`
	IndexVersionID     IndexVersionID                      `json:"index_version_id"`
	PartitionID        IndexPartitionID                    `json:"partition_id"`
	PartitionKey       string                              `json:"partition_key"`
	NodeID             uint64                              `json:"node_id"`
	BuildEpoch         uint64                              `json:"build_epoch"`
	Algorithm          Algorithm                           `json:"algorithm"`
	State              GenerationState                     `json:"state"`
	BuildRevision      uint64                              `json:"build_revision"`
	AppliedRevision    uint64                              `json:"applied_revision"`
	DurableRevision    uint64                              `json:"durable_revision"`
	EntryCount         uint64                              `json:"entry_count"`
	StorageBytes       uint64                              `json:"storage_bytes"`
	ManifestDigest     string                              `json:"manifest_digest"`
	SecurityPopulation SecurityPopulationBinding           `json:"security_population"`
	Diagnostics        []catalogmodel.ValidationDiagnostic `json:"diagnostics,omitempty"`
	CreateTime         time.Time                           `json:"create_time"`
	UpdateTime         time.Time                           `json:"update_time"`
}
