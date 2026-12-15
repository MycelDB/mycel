package service

import (
	"context"
	"errors"
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
)

const ModuleName = "embedding"

const (
	ReasonBuildingSetLimitExceeded = "BUILDING_SET_LIMIT_EXCEEDED"
	ReasonVectorDimensionInvalid   = "VECTOR_DIMENSION_INVALID"
	ReasonVectorValueNonFinite     = "VECTOR_VALUE_NON_FINITE"
	ReasonVectorNormalization      = "VECTOR_NORMALIZATION_INVALID"
	ReasonEmbeddingTypeMismatch    = "EMBEDDING_TYPE_INCOMPATIBLE"
	ReasonObsoletePublication      = "OBSOLETE_PUBLICATION"
	ReasonSourcePrecondition       = "SOURCE_PRECONDITION_FAILED"
)

var (
	ErrInvalidPrecondition = errors.New("embedding set precondition is invalid")
	ErrInvalidToken        = errors.New("embedding opaque token is invalid")
)

// Authority is the authoritative graph-domain transaction and retained-read
// surface required by embedding lifecycle operations.
type Authority interface {
	EnsureLinearizableEmbeddingRead(ctx context.Context, spaceID string) error
	EmbeddingCommandRevision(ctx context.Context, spaceID, domainID, commandID string) (uint64, bool, error)
	ReadEmbeddingSetTransaction(ctx context.Context, spaceID, domainID string, setID embeddingmodel.SetID, revision uint64) (embeddingmodel.Set, embeddingstorage.TypeDescriptor, uint64, error)
	ReadEmbeddingBatchProgressTransaction(ctx context.Context, spaceID, domainID string, setID embeddingmodel.SetID, batchID embeddingmodel.BatchID) (embeddingmodel.BatchProgress, error)
	ListEmbeddingSetsTransaction(ctx context.Context, spaceID, domainID string, revision uint64) ([]embeddingmodel.Set, uint64, error)
	ListEmbeddingInstancesTransaction(ctx context.Context, spaceID, domainID string, setID embeddingmodel.SetID, revision uint64) ([]embeddingmodel.Instance, uint64, error)
	ReadEmbeddingSourceRevision(ctx context.Context, spaceID, domainID string, ref derivedmodel.DataRef, revision uint64) (derivedmodel.DomainRevision, bool, error)
	EmbeddingSetSecurityVisible(ctx context.Context, spaceID, domainID string, set embeddingmodel.Set) (bool, error)
	CommitEmbeddingSetTransaction(ctx context.Context, value embeddingmodel.Set, descriptor embeddingstorage.TypeDescriptor, expectedDomainRevision uint64, commandID string) (uint64, error)
	CommitEmbeddingSetTransactions(ctx context.Context, mutations []graphstorage.EmbeddingSetMutation, expectedDomainRevision uint64, commandID string) (uint64, error)
	CommitEmbeddingBatchTransaction(ctx context.Context, spaceID, domainID string, batch embeddingmodel.Batch, descriptor embeddingstorage.TypeDescriptor, instances []embeddingmodel.Instance, expectedDomainRevision uint64, commandID string) (embeddingmodel.BatchProgress, error)
	CommitEmbeddingReplacementTransaction(ctx context.Context, mutations []graphstorage.EmbeddingSetMutation, batch embeddingmodel.Batch, descriptor embeddingstorage.TypeDescriptor, instance embeddingmodel.Instance, expectedDomainRevision uint64, commandID string) (uint64, error)
}

type DefinitionResolver interface {
	ResolveEmbeddingDefinitionVersion(ctx context.Context, spaceID, domainID string, id definitionmodel.VersionID) (definitionmodel.Version, error)
}

type TypeResolver interface {
	GetEmbeddingType(ctx context.Context, id catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error)
}

// SourceSnapshotTokenValidator validates opaque evidence returned by the
// derived-data source snapshot path. Implementations must never expose or log
// token contents.
type SourceSnapshotTokenValidator interface {
	ValidateSourceSnapshotToken(ctx context.Context, token []byte, set embeddingmodel.Set) error
}

type DeletionReferenceChecker interface {
	CheckEmbeddingSetDeletion(ctx context.Context, set embeddingmodel.Set) error
}

type deletionSafetyAuthority interface {
	EmbeddingSetDeletionBlocked(ctx context.Context, spaceID, domainID string, set embeddingmodel.Set) (bool, error)
}

type SetView struct {
	Set              embeddingmodel.Set
	RevisionToken    []byte
	PublicationToken []byte
}

type PublicationResult struct {
	Set             SetView
	SupersededSetID embeddingmodel.SetID
	Revision        uint64
}

type DeleteResult struct {
	SetID      embeddingmodel.SetID
	Revision   uint64
	DeleteTime time.Time
}

type ReplaceInput struct {
	SpaceID             string
	DomainID            string
	Owner               embeddingmodel.Owner
	DefinitionVersionID definitionmodel.VersionID
	Origin              embeddingmodel.SetOrigin
	Sources             []derivedmodel.SourceSnapshot
	SourcePreconditions []derivedmodel.SourcePrecondition
	WorkEpochID         embeddingmodel.WorkEpochID
	Instance            embeddingmodel.Instance
	SourceSnapshotToken []byte
	IdempotencyKey      string
	CommitFence         func(context.Context) error
}

type CreateSetInput struct {
	SpaceID             string
	DomainID            string
	SetID               embeddingmodel.SetID
	Owner               embeddingmodel.Owner
	DefinitionVersionID definitionmodel.VersionID
	Origin              embeddingmodel.SetOrigin
	Sources             []derivedmodel.SourceSnapshot
	SourcePreconditions []derivedmodel.SourcePrecondition
	WorkEpochID         embeddingmodel.WorkEpochID
	ExpectedCount       *uint64
	MaximumVectorBytes  *uint64
	IdempotencyKey      string
	CommitFence         func(context.Context) error
}

type PutBatchInput struct {
	SpaceID        string
	DomainID       string
	SetID          embeddingmodel.SetID
	Precondition   []byte
	BatchID        embeddingmodel.BatchID
	ContentDigest  [32]byte
	Instances      []embeddingmodel.Instance
	IdempotencyKey string
	CommitFence    func(context.Context) error
}

type FinalizeSetInput struct {
	SpaceID           string
	DomainID          string
	SetID             embeddingmodel.SetID
	Precondition      []byte
	ExpectedCount     *uint64
	ExpectedSetDigest [32]byte
	IdempotencyKey    string
	CommitFence       func(context.Context) error
}

type PublishSetInput struct {
	SpaceID             string
	DomainID            string
	SetID               embeddingmodel.SetID
	Precondition        []byte
	PublicationToken    []byte
	SourceSnapshotToken []byte
	IdempotencyKey      string
	CommitFence         func(context.Context) error
}

type AbortSetInput struct {
	SpaceID        string
	DomainID       string
	SetID          embeddingmodel.SetID
	Precondition   []byte
	Reason         string
	IdempotencyKey string
	CommitFence    func(context.Context) error
}

type DeleteSetInput struct {
	SpaceID        string
	DomainID       string
	SetID          embeddingmodel.SetID
	Precondition   []byte
	IdempotencyKey string
	CommitFence    func(context.Context) error
}

type ListSetsFilter struct {
	Owner               *embeddingmodel.Owner
	DefinitionVersionID definitionmodel.VersionID
	States              map[embeddingmodel.SetState]bool
	IncludeDeleted      bool
}

type ListSetsResult struct {
	Sets          []SetView
	Revision      uint64
	NextPageToken string
}

type ExportResult struct {
	Set       SetView
	Instances []embeddingmodel.Instance
	Revision  uint64
}
