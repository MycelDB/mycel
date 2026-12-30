package model

import "time"

type EmbeddingTypeID string
type UsageClaimID string
type CatalogOperationID string

type ComponentFormat string

const ComponentFloat32 ComponentFormat = "FLOAT32"

type Metric string

const (
	MetricCosine       Metric = "COSINE"
	MetricInnerProduct Metric = "INNER_PRODUCT"
	MetricSquaredL2    Metric = "SQUARED_L2"
)

type Normalization string

const (
	NormalizationNone   Normalization = "NONE"
	NormalizationUnitL2 Normalization = "UNIT_L2"
)

type Lifecycle string

const (
	LifecycleActive     Lifecycle = "ACTIVE"
	LifecycleDeprecated Lifecycle = "DEPRECATED"
	LifecycleRetired    Lifecycle = "RETIRED"
	LifecycleDeleted    Lifecycle = "DELETED"
)

type NumericalContract struct {
	ComponentFormat          ComponentFormat `json:"component_format"`
	Metric                   Metric          `json:"metric"`
	Normalization            Normalization   `json:"normalization"`
	PreserveFiniteSubnormals bool            `json:"preserve_finite_subnormals"`
	PreserveSignedZeroBytes  bool            `json:"preserve_signed_zero_bytes"`
	UnitL2Tolerance          float64         `json:"unit_l2_tolerance"`
}

// EmbeddingType describes a reusable vector-space contract. SpaceID identifies
// the immutable vector-space namespace (for example, a provider/model), not a
// tenant resource scope.
type EmbeddingType struct {
	ID                    EmbeddingTypeID   `json:"id"`
	Key                   string            `json:"key"`
	DisplayName           string            `json:"display_name"`
	Description           string            `json:"description,omitempty"`
	SpaceID               string            `json:"space_id"`
	Dimensions            uint32            `json:"dimensions"`
	NumericalContract     NumericalContract `json:"numerical_contract"`
	StructuralFingerprint string            `json:"structural_fingerprint"`
	Lifecycle             Lifecycle         `json:"lifecycle"`
	ETag                  string            `json:"etag"`
	Labels                map[string]string `json:"labels,omitempty"`
	CreatedAt             time.Time         `json:"created_at"`
	UpdatedAt             time.Time         `json:"updated_at"`
	DeletedAt             time.Time         `json:"deleted_at,omitempty"`
}

type ClaimState string

const (
	ClaimReserved   ClaimState = "RESERVED"
	ClaimBound      ClaimState = "BOUND"
	ClaimReleased   ClaimState = "RELEASED"
	ClaimUnresolved ClaimState = "UNRESOLVED"
)

type ClaimRootClass string

const (
	ClaimRootDefinitionVersion       ClaimRootClass = "DEFINITION_VERSION"
	ClaimRootIndexVersion            ClaimRootClass = "INDEX_VERSION"
	ClaimRootInferenceProfileVersion ClaimRootClass = "INFERENCE_PROFILE_VERSION"
	ClaimRootStandaloneCollection    ClaimRootClass = "STANDALONE_COLLECTION_VERSION"
)

type ResourceIdentity struct {
	ResourceType string `json:"resource_type"`
	ResourceID   string `json:"resource_id"`
	VersionID    string `json:"version_id,omitempty"`
	SpaceID      string `json:"space_id,omitempty"`
	DomainID     string `json:"domain_id,omitempty"`
}

type CatalogOperationState string

const (
	CatalogOperationPending                CatalogOperationState = "PENDING"
	CatalogOperationWaitingForConfirmation CatalogOperationState = "WAITING_FOR_CONFIRMATION"
	CatalogOperationSucceeded              CatalogOperationState = "SUCCEEDED"
	CatalogOperationFailed                 CatalogOperationState = "FAILED"
)

type CatalogOperation struct {
	ID                    CatalogOperationID    `json:"id"`
	OperationType         string                `json:"operation_type"`
	Target                ResourceIdentity      `json:"target"`
	State                 CatalogOperationState `json:"state"`
	LogicalIntentRevision uint64                `json:"logical_intent_revision"`
	LastUpdateRevision    uint64                `json:"last_update_revision"`
	EventSequence         uint64                `json:"event_sequence"`
	Diagnostic            string                `json:"diagnostic,omitempty"`
	CreateTime            time.Time             `json:"create_time"`
	UpdateTime            time.Time             `json:"update_time"`
}

type UsageClaim struct {
	ID                       UsageClaimID     `json:"id"`
	EmbeddingTypeID          EmbeddingTypeID  `json:"embedding_type_id"`
	EmbeddingTypeFingerprint string           `json:"embedding_type_fingerprint"`
	OwnerPartitionID         string           `json:"owner_partition_id"`
	Root                     ResourceIdentity `json:"root"`
	RootClass                ClaimRootClass   `json:"root_class"`
	State                    ClaimState       `json:"state"`
	OperationIdentity        string           `json:"operation_identity"`
	PartitionFence           uint64           `json:"partition_fence,omitempty"`
	RetirementAcknowledged   bool             `json:"retirement_acknowledged,omitempty"`
	Diagnostic               string           `json:"diagnostic,omitempty"`
	CreatedAt                time.Time        `json:"created_at"`
	BoundAt                  time.Time        `json:"bound_at,omitempty"`
	ReleasedAt               time.Time        `json:"released_at,omitempty"`
	UpdatedAt                time.Time        `json:"updated_at"`
}
