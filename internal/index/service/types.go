package service

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
)

var (
	ErrInvalidArgument               = errors.New("index service: invalid argument")
	ErrNotFound                      = errors.New("index service: not found")
	ErrAlreadyExists                 = errors.New("index service: already exists")
	ErrPreconditionChanged           = errors.New("index service: precondition changed")
	ErrIdempotencyConflict           = errors.New("index service: idempotency conflict")
	ErrUnsupportedIndexKind          = errors.New("index service: unsupported index kind")
	ErrUnsupportedAlgorithm          = errors.New("index service: unsupported index algorithm")
	ErrSecurityPopulationUnsupported = errors.New("index service: security population is not homogeneous")
	ErrActivationNotReady            = errors.New("index service: compatible local generation is not ready")
	ErrInUse                         = errors.New("index service: resource is in use")
)

type Scope struct {
	SpaceID  string
	DomainID string
}

type Authority interface {
	ReadDomainSchemaTransaction(context.Context, string, uuid.UUID) (schemamodel.DomainSchema, uint64, uint64, error)
	ReadDomainSchemaAtTransaction(context.Context, string, uuid.UUID, uint64) (schemamodel.DomainSchema, uint64, error)
	CommitDomainSchemaTransaction(context.Context, string, schemamodel.DomainSchema, bool, uint64, *uint64, string) (uint64, error)
	CommitDomainSchemaTransactionWithChangeBatch(context.Context, string, schemamodel.DomainSchema, bool, uint64, *uint64, string, string, []byte) (uint64, error)
}

type VectorContract struct {
	EmbeddingTypeID          string
	EmbeddingTypeFingerprint string
	Dimensions               uint32
	Metric                   indexmodel.Metric
	Dependencies             []catalogmodel.ResolvedDependency
}

type LexicalContract struct {
	Dependencies []catalogmodel.ResolvedDependency
}

type ContractResolver interface {
	ResolveVectorContract(context.Context, Scope, []string, string) (VectorContract, error)
	ResolveLexicalContract(context.Context, Scope, []indexmodel.LexicalDocumentProjection) (LexicalContract, error)
}

type PopulationClassification struct {
	Class                       indexmodel.SecurityPopulationClass
	MembershipPolicyFingerprint string
	AuthorizationRevision       string
}

type PopulationClassifier interface {
	ClassifyDomainPopulation(context.Context, Scope) (PopulationClassification, error)
}

type ActivationReadiness interface {
	ReadyForActivation(context.Context, Scope, indexmodel.Version) (bool, error)
}

type Clock interface {
	Now() time.Time
}

type CreateIndexInput struct {
	Scope          Scope
	PrincipalID    string
	IndexID        indexmodel.IndexID
	Key            string
	DisplayName    string
	Description    string
	Kind           indexmodel.Kind
	Labels         map[string]string
	IdempotencyKey string
}

type CreateVersionInput struct {
	Scope                Scope
	PrincipalID          string
	IndexID              indexmodel.IndexID
	VersionID            indexmodel.IndexVersionID
	Membership           indexmodel.MembershipDefinition
	Partitioning         indexmodel.PartitionDefinition
	EmbeddingTypeID      string
	LexicalConfiguration *indexmodel.LexicalConfiguration
	PermittedAlgorithms  []indexmodel.Algorithm
	HNSW                 *indexmodel.HNSWConstructionConfiguration
	IndexETag            string
	IdempotencyKey       string
}

type MutateVersionInput struct {
	Scope          Scope
	PrincipalID    string
	VersionID      indexmodel.IndexVersionID
	ETag           string
	Reason         string
	IdempotencyKey string
}

type DeleteIndexInput struct {
	Scope          Scope
	PrincipalID    string
	IndexID        indexmodel.IndexID
	ETag           string
	IdempotencyKey string
}

type FinishOperationInput struct {
	Scope          Scope
	OperationID    indexmodel.OperationID
	State          indexmodel.OperationState
	Diagnostic     string
	IdempotencyKey string
}

type CreateMaintenanceOperationInput struct {
	Scope          Scope
	PrincipalID    string
	IdempotencyKey string
	Operation      indexmodel.MaintenanceOperation
}

type TransitionMaintenanceOperationInput struct {
	Scope                         Scope
	OperationID                   indexmodel.OperationID
	ExpectedLogicalRevision       uint64
	ExpectedAttempt               uint64
	ExpectedOwnerNodeID           uint64
	ExpectedOwnerTerm             uint64
	ExpectedOwnerEpoch            string
	State                         indexmodel.MaintenanceOperationState
	TerminalErrorReason           string
	TerminalErrorRetryDisposition string
	TerminalErrorMetadata         map[string]string
}

type RetryMaintenanceOperationInput struct {
	Scope                   Scope
	OperationID             indexmodel.OperationID
	ExpectedLogicalRevision uint64
	ExpectedAttempt         uint64
	OwnerNodeID             uint64
	OwnerTerm               uint64
	OwnerEpoch              string
}

type CreateVersionResult struct {
	Version   indexmodel.Version
	Operation indexmodel.OperationIntent
	Revision  uint64
}

type ActivationResult struct {
	Index                indexmodel.Index
	Version              indexmodel.Version
	PredecessorVersionID indexmodel.IndexVersionID
	Revision             uint64
}

type OperationResult struct {
	Operation indexmodel.OperationIntent
	Revision  uint64
}
