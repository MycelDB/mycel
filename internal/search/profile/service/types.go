package service

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
)

var (
	ErrInvalidArgument     = errors.New("search profile service: invalid argument")
	ErrNotFound            = errors.New("search profile service: not found")
	ErrAlreadyExists       = errors.New("search profile service: already exists")
	ErrPreconditionChanged = errors.New("search profile service: precondition changed")
	ErrIdempotencyConflict = errors.New("search profile service: idempotency conflict")
	ErrValidationStale     = errors.New("search profile service: validation plan is stale")
	ErrVersionIncompatible = errors.New("search profile service: version is incompatible")
	ErrDependencyChanged   = errors.New("search profile service: dependency changed")
	ErrInUse               = errors.New("search profile service: resource is in use")
)

type Scope struct {
	SpaceID  string
	DomainID string
}

type Authority interface {
	ReadDomainSchemaTransaction(context.Context, string, uuid.UUID) (schemamodel.DomainSchema, uint64, uint64, error)
	ReadDomainSchemaAtTransaction(context.Context, string, uuid.UUID, uint64) (schemamodel.DomainSchema, uint64, error)
	CommitDomainSchemaTransactionWithChangeBatch(context.Context, string, schemamodel.DomainSchema, bool, uint64, *uint64, string, string, []byte) (uint64, error)
}

// ExternalDependencyResolver resolves immutable system/space inference and
// provider-budget dependencies. It performs no provider invocation.
type ExternalDependencyResolver interface {
	ResolveProfileDependencies(context.Context, Scope, profilemodel.Version) ([]catalogmodel.ResolvedDependency, error)
}

type Clock interface{ Now() time.Time }

type CreateProfileInput struct {
	Scope          Scope
	PrincipalID    string
	ProfileID      profilemodel.ProfileID
	Key            string
	DisplayName    string
	Description    string
	Labels         map[string]string
	IdempotencyKey string
}

// Version carries all immutable profile structure; service-owned identity,
// scope, lifecycle, readiness, revisions, fingerprints, etags, and timestamps
// are overwritten during creation.
type CreateVersionRequest struct {
	Scope          Scope
	PrincipalID    string
	ProfileID      profilemodel.ProfileID
	VersionID      profilemodel.VersionID
	Version        profilemodel.Version
	ProfileETag    string
	IdempotencyKey string
}

type MutateVersionInput struct {
	Scope            Scope
	PrincipalID      string
	VersionID        profilemodel.VersionID
	ETag             string
	Reason           string
	ValidationPlanID profilemodel.ValidationPlanID
	ValidationDigest string
	IdempotencyKey   string
}

type DeleteProfileInput struct {
	Scope          Scope
	PrincipalID    string
	ProfileID      profilemodel.ProfileID
	ETag           string
	IdempotencyKey string
}

type ActivationResult struct {
	Profile              profilemodel.Profile
	Version              profilemodel.Version
	PredecessorVersionID profilemodel.VersionID
	Revision             uint64
}
