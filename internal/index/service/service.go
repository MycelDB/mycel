package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Module struct {
	authority           Authority
	contracts           ContractResolver
	populations         PopulationClassifier
	activationReadiness ActivationReadiness
	clock               Clock
	mutationLocks       [64]sync.Mutex
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }

func New(authority Authority, contracts ContractResolver, populations PopulationClassifier, readiness ActivationReadiness, clock Clock) (*Module, error) {
	if authority == nil || contracts == nil || populations == nil {
		return nil, fmt.Errorf("%w: authority, index contracts, and population classifier are required", ErrInvalidArgument)
	}
	if clock == nil {
		clock = systemClock{}
	}
	return &Module{authority: authority, contracts: contracts, populations: populations, activationReadiness: readiness, clock: clock}, nil
}

func (m *Module) CreateIndex(ctx context.Context, input CreateIndexInput) (indexmodel.Index, uint64, error) {
	scope, domainID, err := validateMutationIdentity(input.Scope, input.PrincipalID, input.IdempotencyKey)
	if err != nil {
		return indexmodel.Index{}, 0, err
	}
	input.Scope = scope
	input.Key = strings.TrimSpace(input.Key)
	input.DisplayName = strings.TrimSpace(input.DisplayName)
	input.Description = strings.TrimSpace(input.Description)
	if input.Key == "" || input.DisplayName == "" {
		return indexmodel.Index{}, 0, fmt.Errorf("%w: index key and display name are required", ErrInvalidArgument)
	}
	if input.Kind != indexmodel.KindVector && input.Kind != indexmodel.KindLexical {
		return indexmodel.Index{}, 0, ErrUnsupportedIndexKind
	}
	commandID := commandIdentity(scope, input.PrincipalID, input.IdempotencyKey)
	if input.IndexID == "" {
		input.IndexID = indexmodel.StableIndexID(commandID)
	}
	if _, err := uuid.Parse(string(input.IndexID)); err != nil {
		return indexmodel.Index{}, 0, fmt.Errorf("%w: index_id must be a UUID", ErrInvalidArgument)
	}
	digest, err := indexmodel.RequestDigest(input)
	if err != nil {
		return indexmodel.Index{}, 0, err
	}
	result, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: input.PrincipalID, idempotencyKey: input.IdempotencyKey,
		operation: "CREATE_INDEX", requestDigest: digest, commandID: commandID, resultKind: "INDEX", resultID: string(input.IndexID),
		apply: func(schema *schemamodel.DomainSchema, nextRevision uint64, now time.Time) error {
			catalog := &schema.Catalog
			if _, exists := catalog.Indexes[input.IndexID]; exists {
				return ErrAlreadyExists
			}
			for _, existing := range catalog.Indexes {
				if existing.DeleteTime.IsZero() && strings.EqualFold(existing.Key, input.Key) {
					return ErrAlreadyExists
				}
			}
			value := indexmodel.Index{
				ID: input.IndexID, SpaceID: scope.SpaceID, DomainID: scope.DomainID, Key: input.Key,
				DisplayName: input.DisplayName, Description: input.Description, Kind: input.Kind,
				Labels: cloneLabels(input.Labels), Revision: nextRevision, CreateTime: now, UpdateTime: now,
			}
			value.ETag, err = indexmodel.IndexETag(value)
			if err != nil {
				return err
			}
			catalog.Indexes[value.ID] = value
			return nil
		},
	})
	if err != nil {
		return indexmodel.Index{}, 0, err
	}
	value, ok := result.Catalog.Indexes[input.IndexID]
	if !ok {
		return indexmodel.Index{}, 0, fmt.Errorf("index service: committed index result is missing")
	}
	return value, revision, nil
}

func (m *Module) GetIndex(ctx context.Context, scope Scope, id indexmodel.IndexID, revision uint64) (indexmodel.Index, uint64, error) {
	schema, servedRevision, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return indexmodel.Index{}, 0, err
	}
	value, ok := schema.Catalog.Indexes[id]
	if !ok {
		return indexmodel.Index{}, 0, ErrNotFound
	}
	return value, servedRevision, nil
}

func (m *Module) ListIndexes(ctx context.Context, scope Scope, includeDeleted bool, kinds []indexmodel.Kind, revision uint64) ([]indexmodel.Index, uint64, error) {
	schema, servedRevision, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return nil, 0, err
	}
	filter := map[indexmodel.Kind]struct{}{}
	for _, kind := range kinds {
		filter[kind] = struct{}{}
	}
	values := make([]indexmodel.Index, 0, len(schema.Catalog.Indexes))
	for _, value := range schema.Catalog.Indexes {
		if !includeDeleted && !value.DeleteTime.IsZero() {
			continue
		}
		if len(filter) != 0 {
			if _, ok := filter[value.Kind]; !ok {
				continue
			}
		}
		values = append(values, value)
	}
	sort.Slice(values, func(i, j int) bool {
		if values[i].Key != values[j].Key {
			return values[i].Key < values[j].Key
		}
		return values[i].ID < values[j].ID
	})
	return values, servedRevision, nil
}

func (m *Module) CreateVersion(ctx context.Context, input CreateVersionInput) (CreateVersionResult, error) {
	scope, domainID, err := validateMutationIdentity(input.Scope, input.PrincipalID, input.IdempotencyKey)
	if err != nil {
		return CreateVersionResult{}, err
	}
	input.Scope = scope
	if _, err := uuid.Parse(string(input.IndexID)); err != nil || strings.TrimSpace(input.IndexETag) == "" {
		return CreateVersionResult{}, fmt.Errorf("%w: index_id and index etag are required", ErrInvalidArgument)
	}
	if input.VersionID == "" {
		input.VersionID = indexmodel.StableIndexVersionID(commandIdentity(scope, input.PrincipalID, input.IdempotencyKey))
	}
	if _, err := uuid.Parse(string(input.VersionID)); err != nil {
		return CreateVersionResult{}, fmt.Errorf("%w: index_version_id must be a UUID", ErrInvalidArgument)
	}
	lexicalInput := input.LexicalConfiguration != nil || len(input.Membership.LexicalProjections) != 0
	if lexicalInput {
		if strings.TrimSpace(input.EmbeddingTypeID) != "" || len(input.PermittedAlgorithms) != 0 || input.HNSW != nil {
			return CreateVersionResult{}, fmt.Errorf("%w: lexical index version cannot contain vector configuration", ErrInvalidArgument)
		}
		normalized := (indexmodel.Version{Membership: input.Membership, LexicalConfiguration: input.LexicalConfiguration}).Normalized()
		input.Membership = normalized.Membership
		input.LexicalConfiguration = normalized.LexicalConfiguration
	} else {
		input.PermittedAlgorithms, input.HNSW, err = resolveVectorAlgorithms(input.PermittedAlgorithms, input.HNSW)
		if err != nil {
			return CreateVersionResult{}, err
		}
	}
	digest, err := indexmodel.RequestDigest(input)
	if err != nil {
		return CreateVersionResult{}, err
	}
	commandID := commandIdentity(scope, input.PrincipalID, input.IdempotencyKey)
	operationID := indexmodel.StableOperationID(commandID, indexmodel.OperationBuildVersion)
	if replay, revision, ok, err := m.replay(ctx, scope, domainID, input.PrincipalID, input.IdempotencyKey, digest); err != nil {
		return CreateVersionResult{}, err
	} else if ok {
		version, versionOK := replay.Catalog.IndexVersions[input.VersionID]
		operation, operationOK := replay.Catalog.IndexOperations[operationID]
		if !versionOK || !operationOK {
			return CreateVersionResult{}, fmt.Errorf("index service: committed create-version replay is incomplete")
		}
		return CreateVersionResult{Version: version, Operation: operation, Revision: revision}, nil
	}
	index, _, err := m.GetIndex(ctx, scope, input.IndexID, 0)
	if err != nil {
		return CreateVersionResult{}, err
	}
	if index.ETag != input.IndexETag {
		return CreateVersionResult{}, ErrPreconditionChanged
	}
	var vectorConfiguration indexmodel.VectorConfiguration
	var lexicalConfiguration *indexmodel.LexicalConfiguration
	var dependencies []catalogmodel.ResolvedDependency
	switch index.Kind {
	case indexmodel.KindVector:
		if lexicalInput {
			return CreateVersionResult{}, fmt.Errorf("%w: vector index requires vector configuration", ErrInvalidArgument)
		}
		contract, err := m.contracts.ResolveVectorContract(ctx, scope, input.Membership.EmbeddingDefinitionVersionIDs, strings.TrimSpace(input.EmbeddingTypeID))
		if err != nil {
			return CreateVersionResult{}, err
		}
		vectorConfiguration = indexmodel.VectorConfiguration{
			EmbeddingTypeID: contract.EmbeddingTypeID, EmbeddingTypeFingerprint: contract.EmbeddingTypeFingerprint, Dimensions: contract.Dimensions,
			Metric: contract.Metric, PermittedAlgorithms: append([]indexmodel.Algorithm(nil), input.PermittedAlgorithms...), HNSW: cloneHNSWConfiguration(input.HNSW),
		}
		dependencies = cloneDependencies(contract.Dependencies)
	case indexmodel.KindLexical:
		if !lexicalInput {
			return CreateVersionResult{}, fmt.Errorf("%w: lexical index requires lexical configuration", ErrInvalidArgument)
		}
		contract, err := m.contracts.ResolveLexicalContract(ctx, scope, input.Membership.LexicalProjections)
		if err != nil {
			return CreateVersionResult{}, err
		}
		lexicalConfiguration = cloneLexicalConfiguration(input.LexicalConfiguration)
		dependencies = cloneDependencies(contract.Dependencies)
	default:
		return CreateVersionResult{}, ErrUnsupportedIndexKind
	}
	classification, err := m.populations.ClassifyDomainPopulation(ctx, scope)
	if err != nil {
		return CreateVersionResult{}, err
	}
	if classification.Class != indexmodel.SecurityPopulationHomogeneous {
		return CreateVersionResult{}, ErrSecurityPopulationUnsupported
	}
	if !isDigest(classification.MembershipPolicyFingerprint) || strings.TrimSpace(classification.AuthorizationRevision) == "" {
		return CreateVersionResult{}, fmt.Errorf("%w: population classifier returned incomplete evidence", ErrInvalidArgument)
	}
	result, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: input.PrincipalID, idempotencyKey: input.IdempotencyKey,
		operation: "CREATE_INDEX_VERSION", requestDigest: digest, commandID: commandID, resultKind: "INDEX_VERSION", resultID: string(input.VersionID), secondaryResultID: string(operationID),
		apply: func(schema *schemamodel.DomainSchema, nextRevision uint64, now time.Time) error {
			catalog := &schema.Catalog
			index, ok := catalog.Indexes[input.IndexID]
			if !ok || !index.DeleteTime.IsZero() {
				return ErrNotFound
			}
			if index.ETag != input.IndexETag {
				return ErrPreconditionChanged
			}
			if _, exists := catalog.IndexVersions[input.VersionID]; exists {
				return ErrAlreadyExists
			}
			if err := validatePartitionDefinition(*schema, input.Partitioning); err != nil {
				return err
			}
			population, populationVersion, err := ensurePopulation(catalog, scope, classification, nextRevision, now)
			if err != nil {
				return err
			}
			versionNumber := uint64(1)
			for _, existing := range catalog.IndexVersions {
				if existing.IndexID == index.ID && existing.Version >= versionNumber {
					versionNumber = existing.Version + 1
				}
			}
			version := indexmodel.Version{
				ID: input.VersionID, IndexID: index.ID, Version: versionNumber, SpaceID: scope.SpaceID, DomainID: scope.DomainID,
				Kind: index.Kind, Membership: input.Membership, Partitioning: input.Partitioning,
				VectorConfiguration: vectorConfiguration, LexicalConfiguration: lexicalConfiguration,
				SecurityPopulation: indexmodel.SecurityPopulationBinding{
					SecurityPopulationID: population.ID, SecurityPopulationVersionID: populationVersion.ID,
					MembershipPolicyFingerprint: populationVersion.MembershipPolicyFingerprint,
				},
				ResolvedDependencies: cloneDependencies(dependencies), Lifecycle: indexmodel.VersionLifecyclePreparing,
				Readiness: catalogmodel.ReadinessPending, Revision: nextRevision, CreateTime: now, UpdateTime: now,
			}
			version = version.Normalized()
			version.StructuralFingerprint, err = indexmodel.StructuralFingerprint(version)
			if err != nil {
				return err
			}
			version.ETag, err = indexmodel.VersionETag(version)
			if err != nil {
				return err
			}
			if err := version.Validate(); err != nil {
				return err
			}
			catalog.IndexVersions[version.ID] = version
			operation := indexmodel.OperationIntent{
				ID: operationID, Kind: indexmodel.OperationBuildVersion, State: indexmodel.OperationPending,
				TargetIndexID: index.ID, TargetVersionID: version.ID, LogicalRevision: nextRevision,
				CreateTime: now, UpdateTime: now,
			}
			catalog.IndexOperations[operation.ID] = operation
			addDependencyUsage(catalog, version, now)
			return nil
		},
	})
	if err != nil {
		return CreateVersionResult{}, err
	}
	version, ok := result.Catalog.IndexVersions[input.VersionID]
	if !ok {
		return CreateVersionResult{}, fmt.Errorf("index service: committed index version result is missing")
	}
	operation, ok := result.Catalog.IndexOperations[operationID]
	if !ok {
		return CreateVersionResult{}, fmt.Errorf("index service: committed build operation is missing")
	}
	return CreateVersionResult{Version: version, Operation: operation, Revision: revision}, nil
}

func (m *Module) GetVersion(ctx context.Context, scope Scope, id indexmodel.IndexVersionID, revision uint64) (indexmodel.Version, uint64, error) {
	schema, servedRevision, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return indexmodel.Version{}, 0, err
	}
	value, ok := schema.Catalog.IndexVersions[id]
	if !ok {
		return indexmodel.Version{}, 0, ErrNotFound
	}
	return value, servedRevision, nil
}

// GetSecurityPopulationVersion returns retained security-population evidence at
// the same authoritative catalog revision used to resolve an index version.
func (m *Module) GetSecurityPopulationVersion(ctx context.Context, scope Scope, id indexmodel.SecurityPopulationVersionID, revision uint64) (indexmodel.SecurityPopulationVersion, uint64, error) {
	schema, servedRevision, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return indexmodel.SecurityPopulationVersion{}, 0, err
	}
	value, ok := schema.Catalog.SecurityPopulationVersions[id]
	if !ok {
		return indexmodel.SecurityPopulationVersion{}, 0, ErrNotFound
	}
	return value, servedRevision, nil
}

func (m *Module) ListVersions(ctx context.Context, scope Scope, indexID indexmodel.IndexID, lifecycles []indexmodel.VersionLifecycle, revision uint64) ([]indexmodel.Version, uint64, error) {
	schema, servedRevision, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return nil, 0, err
	}
	filter := map[indexmodel.VersionLifecycle]struct{}{}
	for _, lifecycle := range lifecycles {
		filter[lifecycle] = struct{}{}
	}
	values := make([]indexmodel.Version, 0)
	for _, value := range schema.Catalog.IndexVersions {
		if indexID != "" && value.IndexID != indexID {
			continue
		}
		if len(filter) != 0 {
			if _, ok := filter[value.Lifecycle]; !ok {
				continue
			}
		}
		values = append(values, value)
	}
	sort.Slice(values, func(i, j int) bool {
		if values[i].IndexID != values[j].IndexID {
			return values[i].IndexID < values[j].IndexID
		}
		return values[i].Version < values[j].Version
	})
	return values, servedRevision, nil
}

// ReadyForActivation exposes the same fail-closed readiness fence used by
// ActivateVersion so maintenance inspection cannot report convergence while
// the physical projection is still catching up.
func (m *Module) ReadyForActivation(ctx context.Context, scope Scope, versionID indexmodel.IndexVersionID) (bool, error) {
	version, _, err := m.GetVersion(ctx, scope, versionID, 0)
	if err != nil {
		return false, err
	}
	if m.activationReadiness == nil {
		return false, ErrActivationNotReady
	}
	return m.activationReadiness.ReadyForActivation(ctx, scope, version)
}

func (m *Module) ActivateVersion(ctx context.Context, input MutateVersionInput) (ActivationResult, error) {
	return m.activate(ctx, input, false)
}

func (m *Module) ReactivateVersion(ctx context.Context, input MutateVersionInput) (ActivationResult, error) {
	return m.activate(ctx, input, true)
}

func (m *Module) activate(ctx context.Context, input MutateVersionInput, reactivation bool) (ActivationResult, error) {
	scope, domainID, err := validateMutationIdentity(input.Scope, input.PrincipalID, input.IdempotencyKey)
	if err != nil {
		return ActivationResult{}, err
	}
	input.Scope = scope
	if _, err := uuid.Parse(string(input.VersionID)); err != nil || strings.TrimSpace(input.ETag) == "" {
		return ActivationResult{}, fmt.Errorf("%w: index version and etag are required", ErrInvalidArgument)
	}
	digest, err := indexmodel.RequestDigest(struct {
		Input        MutateVersionInput
		Reactivation bool
	}{input, reactivation})
	if err != nil {
		return ActivationResult{}, err
	}
	if replay, revision, ok, err := m.replay(ctx, scope, domainID, input.PrincipalID, input.IdempotencyKey, digest); err != nil {
		return ActivationResult{}, err
	} else if ok {
		version, versionOK := replay.Catalog.IndexVersions[input.VersionID]
		index, indexOK := replay.Catalog.Indexes[version.IndexID]
		if !versionOK || !indexOK {
			return ActivationResult{}, fmt.Errorf("index service: committed activation replay is incomplete")
		}
		var predecessor indexmodel.IndexVersionID
		for _, candidate := range replay.Catalog.IndexVersions {
			if candidate.ID != version.ID && candidate.IndexID == version.IndexID && candidate.Lifecycle == indexmodel.VersionLifecycleDeprecated && candidate.Revision == revision {
				predecessor = candidate.ID
				break
			}
		}
		return ActivationResult{Index: index, Version: version, PredecessorVersionID: predecessor, Revision: revision}, nil
	}
	current, _, err := m.GetVersion(ctx, scope, input.VersionID, 0)
	if err != nil {
		return ActivationResult{}, err
	}
	if current.ETag != input.ETag {
		return ActivationResult{}, ErrPreconditionChanged
	}
	if reactivation && current.Lifecycle != indexmodel.VersionLifecycleDeprecated {
		return ActivationResult{}, indexmodel.ErrLifecycleTransition
	}
	if !reactivation && current.Lifecycle != indexmodel.VersionLifecyclePreparing {
		return ActivationResult{}, indexmodel.ErrLifecycleTransition
	}
	if m.activationReadiness == nil {
		return ActivationResult{}, ErrActivationNotReady
	}
	ready, err := m.activationReadiness.ReadyForActivation(ctx, scope, current)
	if err != nil {
		return ActivationResult{}, err
	}
	if !ready {
		return ActivationResult{}, ErrActivationNotReady
	}
	commandID := commandIdentity(scope, input.PrincipalID, input.IdempotencyKey)
	var predecessor indexmodel.IndexVersionID
	result, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: input.PrincipalID, idempotencyKey: input.IdempotencyKey,
		operation: map[bool]string{false: "ACTIVATE_INDEX_VERSION", true: "REACTIVATE_INDEX_VERSION"}[reactivation], requestDigest: digest, commandID: commandID, resultKind: "ACTIVATION", resultID: string(input.VersionID),
		apply: func(schema *schemamodel.DomainSchema, nextRevision uint64, now time.Time) error {
			catalog := &schema.Catalog
			version, ok := catalog.IndexVersions[input.VersionID]
			if !ok {
				return ErrNotFound
			}
			if version.ETag != input.ETag || version.StructuralFingerprint != current.StructuralFingerprint {
				return ErrPreconditionChanged
			}
			wantLifecycle := indexmodel.VersionLifecyclePreparing
			if reactivation {
				wantLifecycle = indexmodel.VersionLifecycleDeprecated
			}
			if version.Lifecycle != wantLifecycle {
				return indexmodel.ErrLifecycleTransition
			}
			index, ok := catalog.Indexes[version.IndexID]
			if !ok || !index.DeleteTime.IsZero() {
				return ErrNotFound
			}
			predecessor = index.ActiveVersionID
			if predecessor != "" && predecessor != version.ID {
				previous := catalog.IndexVersions[predecessor]
				if err := indexmodel.ValidateLifecycleTransition(previous.Lifecycle, indexmodel.VersionLifecycleDeprecated); err != nil {
					return err
				}
				previous.Lifecycle = indexmodel.VersionLifecycleDeprecated
				previous.Readiness = catalogmodel.ReadinessReady
				previous.Revision = nextRevision
				previous.UpdateTime = now
				previous.ETag, err = indexmodel.VersionETag(previous)
				if err != nil {
					return err
				}
				catalog.IndexVersions[previous.ID] = previous
			}
			if err := indexmodel.ValidateLifecycleTransition(version.Lifecycle, indexmodel.VersionLifecycleActive); err != nil {
				return err
			}
			version.Lifecycle = indexmodel.VersionLifecycleActive
			version.Readiness = catalogmodel.ReadinessReady
			version.ActivationRevision = nextRevision
			version.Revision = nextRevision
			version.UpdateTime = now
			version.ETag, err = indexmodel.VersionETag(version)
			if err != nil {
				return err
			}
			catalog.IndexVersions[version.ID] = version
			index.ActiveVersionID = version.ID
			index.Revision = nextRevision
			index.UpdateTime = now
			index.ETag, err = indexmodel.IndexETag(index)
			if err != nil {
				return err
			}
			catalog.Indexes[index.ID] = index
			return nil
		},
	})
	if err != nil {
		return ActivationResult{}, err
	}
	version := result.Catalog.IndexVersions[input.VersionID]
	index := result.Catalog.Indexes[version.IndexID]
	if predecessor == "" {
		for _, candidate := range result.Catalog.IndexVersions {
			if candidate.ID != version.ID && candidate.IndexID == version.IndexID && candidate.Lifecycle == indexmodel.VersionLifecycleDeprecated && candidate.Revision == revision {
				predecessor = candidate.ID
				break
			}
		}
	}
	return ActivationResult{Index: index, Version: version, PredecessorVersionID: predecessor, Revision: revision}, nil
}

func (m *Module) DeprecateVersion(ctx context.Context, input MutateVersionInput) (indexmodel.Version, uint64, error) {
	return m.transitionVersion(ctx, input, indexmodel.VersionLifecycleActive, indexmodel.VersionLifecycleDeprecated)
}

func (m *Module) transitionVersion(ctx context.Context, input MutateVersionInput, from, to indexmodel.VersionLifecycle) (indexmodel.Version, uint64, error) {
	scope, domainID, err := validateMutationIdentity(input.Scope, input.PrincipalID, input.IdempotencyKey)
	if err != nil {
		return indexmodel.Version{}, 0, err
	}
	input.Scope = scope
	if _, err := uuid.Parse(string(input.VersionID)); err != nil || strings.TrimSpace(input.ETag) == "" || len([]rune(input.Reason)) > 512 {
		return indexmodel.Version{}, 0, fmt.Errorf("%w: version, etag, and bounded reason are required", ErrInvalidArgument)
	}
	digest, err := indexmodel.RequestDigest(struct {
		Input MutateVersionInput
		From  indexmodel.VersionLifecycle
		To    indexmodel.VersionLifecycle
	}{input, from, to})
	if err != nil {
		return indexmodel.Version{}, 0, err
	}
	commandID := commandIdentity(scope, input.PrincipalID, input.IdempotencyKey)
	result, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: input.PrincipalID, idempotencyKey: input.IdempotencyKey,
		operation: "DEPRECATE_INDEX_VERSION", requestDigest: digest, commandID: commandID, resultKind: "INDEX_VERSION", resultID: string(input.VersionID),
		apply: func(schema *schemamodel.DomainSchema, nextRevision uint64, now time.Time) error {
			catalog := &schema.Catalog
			version, ok := catalog.IndexVersions[input.VersionID]
			if !ok {
				return ErrNotFound
			}
			if version.ETag != input.ETag {
				return ErrPreconditionChanged
			}
			if version.Lifecycle != from {
				return indexmodel.ErrLifecycleTransition
			}
			if err := indexmodel.ValidateLifecycleTransition(from, to); err != nil {
				return err
			}
			version.Lifecycle = to
			version.Revision = nextRevision
			version.UpdateTime = now
			if strings.TrimSpace(input.Reason) != "" {
				version.Diagnostics = append(version.Diagnostics, catalogmodel.ValidationDiagnostic{Code: "OPERATOR_REASON", Severity: catalogmodel.DiagnosticInfo, Message: strings.TrimSpace(input.Reason)})
			}
			version.ETag, err = indexmodel.VersionETag(version)
			if err != nil {
				return err
			}
			catalog.IndexVersions[version.ID] = version
			index := catalog.Indexes[version.IndexID]
			if index.ActiveVersionID == version.ID {
				index.ActiveVersionID = ""
				index.Revision = nextRevision
				index.UpdateTime = now
				index.ETag, err = indexmodel.IndexETag(index)
				if err != nil {
					return err
				}
				catalog.Indexes[index.ID] = index
			}
			return nil
		},
	})
	if err != nil {
		return indexmodel.Version{}, 0, err
	}
	return result.Catalog.IndexVersions[input.VersionID], revision, nil
}

func (m *Module) RetireVersion(ctx context.Context, input MutateVersionInput) (OperationResult, error) {
	scope, domainID, err := validateMutationIdentity(input.Scope, input.PrincipalID, input.IdempotencyKey)
	if err != nil {
		return OperationResult{}, err
	}
	input.Scope = scope
	if _, err := uuid.Parse(string(input.VersionID)); err != nil || strings.TrimSpace(input.ETag) == "" {
		return OperationResult{}, fmt.Errorf("%w: version and etag are required", ErrInvalidArgument)
	}
	digest, err := indexmodel.RequestDigest(input)
	if err != nil {
		return OperationResult{}, err
	}
	commandID := commandIdentity(scope, input.PrincipalID, input.IdempotencyKey)
	operationID := indexmodel.StableOperationID(commandID, indexmodel.OperationRetireVersion)
	result, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: input.PrincipalID, idempotencyKey: input.IdempotencyKey,
		operation: "RETIRE_INDEX_VERSION", requestDigest: digest, commandID: commandID, resultKind: "OPERATION", resultID: string(operationID), secondaryResultID: string(input.VersionID),
		apply: func(schema *schemamodel.DomainSchema, nextRevision uint64, now time.Time) error {
			catalog := &schema.Catalog
			version, ok := catalog.IndexVersions[input.VersionID]
			if !ok {
				return ErrNotFound
			}
			if version.ETag != input.ETag {
				return ErrPreconditionChanged
			}
			if len(indexDependents(catalog, version.IndexID, version.ID, version.SpaceID, version.DomainID)) != 0 {
				return ErrInUse
			}
			if err := indexmodel.ValidateLifecycleTransition(version.Lifecycle, indexmodel.VersionLifecycleRetired); err != nil {
				return err
			}
			version.Lifecycle = indexmodel.VersionLifecycleRetired
			version.Revision = nextRevision
			version.UpdateTime = now
			version.ETag, err = indexmodel.VersionETag(version)
			if err != nil {
				return err
			}
			catalog.IndexVersions[version.ID] = version
			operation := indexmodel.OperationIntent{ID: operationID, Kind: indexmodel.OperationRetireVersion, State: indexmodel.OperationPending, TargetIndexID: version.IndexID, TargetVersionID: version.ID, LogicalRevision: nextRevision, CreateTime: now, UpdateTime: now}
			catalog.IndexOperations[operation.ID] = operation
			return nil
		},
	})
	if err != nil {
		return OperationResult{}, err
	}
	return OperationResult{Operation: result.Catalog.IndexOperations[operationID], Revision: revision}, nil
}

func (m *Module) DeleteIndex(ctx context.Context, input DeleteIndexInput) (OperationResult, error) {
	scope, domainID, err := validateMutationIdentity(input.Scope, input.PrincipalID, input.IdempotencyKey)
	if err != nil {
		return OperationResult{}, err
	}
	input.Scope = scope
	if _, err := uuid.Parse(string(input.IndexID)); err != nil || strings.TrimSpace(input.ETag) == "" {
		return OperationResult{}, fmt.Errorf("%w: index and etag are required", ErrInvalidArgument)
	}
	digest, err := indexmodel.RequestDigest(input)
	if err != nil {
		return OperationResult{}, err
	}
	commandID := commandIdentity(scope, input.PrincipalID, input.IdempotencyKey)
	operationID := indexmodel.StableOperationID(commandID, indexmodel.OperationDeleteIndex)
	result, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: input.PrincipalID, idempotencyKey: input.IdempotencyKey,
		operation: "DELETE_INDEX", requestDigest: digest, commandID: commandID, resultKind: "OPERATION", resultID: string(operationID), secondaryResultID: string(input.IndexID),
		apply: func(schema *schemamodel.DomainSchema, nextRevision uint64, now time.Time) error {
			catalog := &schema.Catalog
			index, ok := catalog.Indexes[input.IndexID]
			if !ok {
				return ErrNotFound
			}
			if index.ETag != input.ETag {
				return ErrPreconditionChanged
			}
			if !index.DeleteTime.IsZero() {
				return ErrAlreadyExists
			}
			if index.ActiveVersionID != "" || len(indexDependents(catalog, index.ID, "", index.SpaceID, index.DomainID)) != 0 {
				return ErrInUse
			}
			for id, version := range catalog.IndexVersions {
				if version.IndexID != index.ID {
					continue
				}
				if version.Lifecycle != indexmodel.VersionLifecycleRetired && version.Lifecycle != indexmodel.VersionLifecycleDeleted {
					return ErrInUse
				}
				if len(indexDependents(catalog, version.IndexID, version.ID, version.SpaceID, version.DomainID)) != 0 {
					return ErrInUse
				}
				if version.Lifecycle == indexmodel.VersionLifecycleRetired {
					removeDependencyUsage(catalog, version)
					version.Lifecycle = indexmodel.VersionLifecycleDeleted
					version.Revision = nextRevision
					version.UpdateTime = now
					version.ETag, err = indexmodel.VersionETag(version)
					if err != nil {
						return err
					}
					catalog.IndexVersions[id] = version
				}
			}
			index.DeleteTime = now
			index.Revision = nextRevision
			index.UpdateTime = now
			index.ETag, err = indexmodel.IndexETag(index)
			if err != nil {
				return err
			}
			catalog.Indexes[index.ID] = index
			operation := indexmodel.OperationIntent{ID: operationID, Kind: indexmodel.OperationDeleteIndex, State: indexmodel.OperationPending, TargetIndexID: index.ID, LogicalRevision: nextRevision, CreateTime: now, UpdateTime: now}
			catalog.IndexOperations[operation.ID] = operation
			return nil
		},
	})
	if err != nil {
		return OperationResult{}, err
	}
	return OperationResult{Operation: result.Catalog.IndexOperations[operationID], Revision: revision}, nil
}

func (m *Module) ListUsage(ctx context.Context, scope Scope, indexID indexmodel.IndexID, versionID indexmodel.IndexVersionID, revision uint64) ([]catalogmodel.UsageReference, uint64, error) {
	schema, servedRevision, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return nil, 0, err
	}
	if indexID == "" && versionID == "" {
		return nil, 0, fmt.Errorf("%w: index_id or index_version_id is required", ErrInvalidArgument)
	}
	targets := make(map[string]struct{})
	if versionID != "" {
		version, ok := schema.Catalog.IndexVersions[versionID]
		if !ok || (indexID != "" && version.IndexID != indexID) {
			return nil, 0, ErrNotFound
		}
		targets[resourceIdentityKey(catalogmodel.ResourceIdentity{ResourceType: "index", ResourceID: string(version.IndexID), VersionID: string(version.ID), SpaceID: version.SpaceID, DomainID: version.DomainID})] = struct{}{}
	} else {
		index, ok := schema.Catalog.Indexes[indexID]
		if !ok {
			return nil, 0, ErrNotFound
		}
		targets[resourceIdentityKey(catalogmodel.ResourceIdentity{ResourceType: "index", ResourceID: string(index.ID), SpaceID: index.SpaceID, DomainID: index.DomainID})] = struct{}{}
		for _, version := range schema.Catalog.IndexVersions {
			if version.IndexID == indexID {
				targets[resourceIdentityKey(catalogmodel.ResourceIdentity{ResourceType: "index", ResourceID: string(indexID), VersionID: string(version.ID), SpaceID: version.SpaceID, DomainID: version.DomainID})] = struct{}{}
			}
		}
	}
	owners := make(map[string]struct{})
	for target := range targets {
		for _, owner := range schema.Catalog.ReverseDependencies[target] {
			owners[resourceIdentityKey(owner)] = struct{}{}
		}
	}
	out := make([]catalogmodel.UsageReference, 0, len(owners))
	for _, usage := range schema.Catalog.Usage {
		if _, ok := owners[resourceIdentityKey(usage.Owner)]; ok {
			out = append(out, usage)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		left, right := resourceIdentityKey(out[i].Owner), resourceIdentityKey(out[j].Owner)
		if left != right {
			return left < right
		}
		if out[i].UsageKind != out[j].UsageKind {
			return out[i].UsageKind < out[j].UsageKind
		}
		return out[i].OwnerRevision < out[j].OwnerRevision
	})
	return out, servedRevision, nil
}

func (m *Module) GetOperation(ctx context.Context, scope Scope, id indexmodel.OperationID, revision uint64) (indexmodel.OperationIntent, uint64, error) {
	schema, servedRevision, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return indexmodel.OperationIntent{}, 0, err
	}
	value, ok := schema.Catalog.IndexOperations[id]
	if !ok {
		return indexmodel.OperationIntent{}, 0, ErrNotFound
	}
	return value, servedRevision, nil
}

func (m *Module) ListOperations(ctx context.Context, scope Scope, states []indexmodel.OperationState, revision uint64) ([]indexmodel.OperationIntent, uint64, error) {
	schema, servedRevision, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return nil, 0, err
	}
	filter := map[indexmodel.OperationState]struct{}{}
	for _, state := range states {
		filter[state] = struct{}{}
	}
	out := make([]indexmodel.OperationIntent, 0, len(schema.Catalog.IndexOperations))
	for _, operation := range schema.Catalog.IndexOperations {
		if len(filter) > 0 {
			if _, ok := filter[operation.State]; !ok {
				continue
			}
		}
		out = append(out, operation)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].LogicalRevision != out[j].LogicalRevision {
			return out[i].LogicalRevision < out[j].LogicalRevision
		}
		return out[i].ID < out[j].ID
	})
	return out, servedRevision, nil
}

func (m *Module) CreateMaintenanceOperation(ctx context.Context, input CreateMaintenanceOperationInput) (indexmodel.MaintenanceOperation, uint64, error) {
	scope, domainID, err := validateMutationIdentity(input.Scope, input.PrincipalID, input.IdempotencyKey)
	if err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	operation := input.Operation
	if _, parseErr := uuid.Parse(string(operation.ID)); operation.ID == "" || parseErr != nil || operation.RequestDigest == "" {
		return indexmodel.MaintenanceOperation{}, 0, fmt.Errorf("%w: maintenance operation identity and digest are required", ErrInvalidArgument)
	}
	if operation.State != indexmodel.MaintenanceOperationRunning && operation.State != indexmodel.MaintenanceOperationSucceeded && operation.State != indexmodel.MaintenanceOperationFailed && operation.State != indexmodel.MaintenanceOperationCancelled {
		return indexmodel.MaintenanceOperation{}, 0, fmt.Errorf("%w: maintenance operation state is invalid", ErrInvalidArgument)
	}
	if operation.Attempt == 0 {
		operation.Attempt = 1
	}
	if operation.State == indexmodel.MaintenanceOperationRunning {
		operation.Cancellable = true
	} else {
		operation.Cancellable = false
	}
	operation.LogicalRevision = 1
	operation.CreateTime = m.clock.Now().UTC()
	operation.UpdateTime = operation.CreateTime
	if err := operation.Validate(); err != nil {
		return indexmodel.MaintenanceOperation{}, 0, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	if current, revision, err := m.GetMaintenanceOperation(ctx, scope, operation.ID, 0); err == nil {
		if current.RequestDigest != operation.RequestDigest || current.Kind != operation.Kind || current.Target != operation.Target {
			return indexmodel.MaintenanceOperation{}, 0, ErrIdempotencyConflict
		}
		return current, revision, nil
	} else if !errors.Is(err, ErrNotFound) {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	requestDigest := operation.RequestDigest
	commandID := commandIdentity(scope, input.PrincipalID, input.IdempotencyKey)
	_, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: input.PrincipalID, idempotencyKey: input.IdempotencyKey,
		operation: "CREATE_MAINTENANCE_OPERATION", requestDigest: requestDigest, commandID: commandID,
		resultKind: "MAINTENANCE_OPERATION", resultID: string(operation.ID),
		apply: func(schema *schemamodel.DomainSchema, nextRevision uint64, now time.Time) error {
			if existing, ok := schema.Catalog.MaintenanceOperations[operation.ID]; ok {
				if existing.RequestDigest != operation.RequestDigest || existing.Kind != operation.Kind || existing.Target != operation.Target {
					return ErrIdempotencyConflict
				}
				return ErrAlreadyExists
			}
			operation.LogicalRevision = nextRevision
			operation.CreateTime = now
			operation.UpdateTime = now
			if err := operation.Validate(); err != nil {
				return fmt.Errorf("%w: %v", ErrInvalidArgument, err)
			}
			schema.Catalog.MaintenanceOperations[operation.ID] = operation
			return nil
		},
	})
	if err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	current, currentRevision, err := m.GetMaintenanceOperation(ctx, scope, operation.ID, 0)
	if err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	if current.RequestDigest != requestDigest {
		return indexmodel.MaintenanceOperation{}, 0, ErrIdempotencyConflict
	}
	if currentRevision < revision {
		return indexmodel.MaintenanceOperation{}, 0, ErrPreconditionChanged
	}
	return current, currentRevision, nil
}

func (m *Module) GetMaintenanceOperation(ctx context.Context, scope Scope, id indexmodel.OperationID, revision uint64) (indexmodel.MaintenanceOperation, uint64, error) {
	schema, servedRevision, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	value, ok := schema.Catalog.MaintenanceOperations[id]
	if !ok {
		return indexmodel.MaintenanceOperation{}, 0, ErrNotFound
	}
	return value, servedRevision, nil
}

func (m *Module) ListMaintenanceOperations(ctx context.Context, scope Scope, revision uint64) ([]indexmodel.MaintenanceOperation, uint64, error) {
	schema, servedRevision, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return nil, 0, err
	}
	out := make([]indexmodel.MaintenanceOperation, 0, len(schema.Catalog.MaintenanceOperations))
	for _, operation := range schema.Catalog.MaintenanceOperations {
		out = append(out, operation)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].LogicalRevision != out[j].LogicalRevision {
			return out[i].LogicalRevision < out[j].LogicalRevision
		}
		return out[i].ID < out[j].ID
	})
	return out, servedRevision, nil
}

func (m *Module) TransitionMaintenanceOperation(ctx context.Context, input TransitionMaintenanceOperationInput) (indexmodel.MaintenanceOperation, uint64, error) {
	scope, domainID, err := validateScope(input.Scope)
	if err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	if input.OperationID == "" || input.ExpectedLogicalRevision == 0 || input.ExpectedAttempt == 0 || input.ExpectedOwnerEpoch == "" {
		return indexmodel.MaintenanceOperation{}, 0, fmt.Errorf("%w: maintenance operation transition identity is incomplete", ErrInvalidArgument)
	}
	if input.State != indexmodel.MaintenanceOperationSucceeded && input.State != indexmodel.MaintenanceOperationFailed && input.State != indexmodel.MaintenanceOperationCancelled {
		return indexmodel.MaintenanceOperation{}, 0, fmt.Errorf("%w: maintenance operation terminal state is invalid", ErrInvalidArgument)
	}
	current, _, err := m.GetMaintenanceOperation(ctx, scope, input.OperationID, 0)
	if err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	if current.State == input.State && maintenanceOperationGenerationMatches(current, input.ExpectedAttempt, input.ExpectedOwnerNodeID, input.ExpectedOwnerTerm, input.ExpectedOwnerEpoch) && current.TerminalErrorReason == input.TerminalErrorReason && current.TerminalErrorRetryDisposition == input.TerminalErrorRetryDisposition && maintenanceMetadataEqual(current.TerminalErrorMetadata, input.TerminalErrorMetadata) {
		return current, current.LogicalRevision, nil
	}
	if !maintenanceOperationOwnerMatches(current, input.ExpectedLogicalRevision, input.ExpectedAttempt, input.ExpectedOwnerNodeID, input.ExpectedOwnerTerm, input.ExpectedOwnerEpoch) {
		return indexmodel.MaintenanceOperation{}, 0, ErrPreconditionChanged
	}
	if current.State != indexmodel.MaintenanceOperationRunning {
		return indexmodel.MaintenanceOperation{}, 0, ErrPreconditionChanged
	}
	metadata := cloneMaintenanceMetadata(input.TerminalErrorMetadata)
	requestMaterial := struct {
		OperationID indexmodel.OperationID
		Revision    uint64
		Attempt     uint64
		State       indexmodel.MaintenanceOperationState
		Reason      string
		Disposition string
		Metadata    map[string]string
	}{input.OperationID, input.ExpectedLogicalRevision, input.ExpectedAttempt, input.State, input.TerminalErrorReason, input.TerminalErrorRetryDisposition, metadata}
	digest, err := indexmodel.RequestDigest(requestMaterial)
	if err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	idempotencyKey := fmt.Sprintf("maintenance-transition:%s:%d:%d:%s", input.OperationID, input.ExpectedAttempt, input.ExpectedLogicalRevision, input.State)
	const principalID = "system:retrieval-maintenance"
	_, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: principalID, idempotencyKey: idempotencyKey,
		operation: "TRANSITION_MAINTENANCE_OPERATION", requestDigest: digest,
		commandID: commandIdentity(scope, principalID, idempotencyKey), resultKind: "MAINTENANCE_OPERATION", resultID: string(input.OperationID),
		apply: func(schema *schemamodel.DomainSchema, nextRevision uint64, now time.Time) error {
			operation, ok := schema.Catalog.MaintenanceOperations[input.OperationID]
			if !ok || !maintenanceOperationOwnerMatches(operation, input.ExpectedLogicalRevision, input.ExpectedAttempt, input.ExpectedOwnerNodeID, input.ExpectedOwnerTerm, input.ExpectedOwnerEpoch) || operation.State != indexmodel.MaintenanceOperationRunning {
				return ErrPreconditionChanged
			}
			operation.State = input.State
			operation.Cancellable = false
			operation.TerminalErrorReason = input.TerminalErrorReason
			operation.TerminalErrorRetryDisposition = input.TerminalErrorRetryDisposition
			operation.TerminalErrorMetadata = metadata
			return storeMaintenanceOperation(schema, operation, nextRevision, now)
		},
	})
	if err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	current, currentRevision, err := m.GetMaintenanceOperation(ctx, scope, input.OperationID, 0)
	if err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	if currentRevision < revision {
		return indexmodel.MaintenanceOperation{}, 0, ErrPreconditionChanged
	}
	return current, currentRevision, nil
}

func (m *Module) RetryMaintenanceOperation(ctx context.Context, input RetryMaintenanceOperationInput) (indexmodel.MaintenanceOperation, uint64, error) {
	scope, domainID, err := validateScope(input.Scope)
	if err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	if input.OperationID == "" || input.ExpectedLogicalRevision == 0 || input.ExpectedAttempt == 0 || input.OwnerEpoch == "" {
		return indexmodel.MaintenanceOperation{}, 0, fmt.Errorf("%w: maintenance operation retry identity is incomplete", ErrInvalidArgument)
	}
	current, _, err := m.GetMaintenanceOperation(ctx, scope, input.OperationID, 0)
	if err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	if current.Attempt == input.ExpectedAttempt+1 && maintenanceOperationGenerationMatches(current, input.ExpectedAttempt+1, input.OwnerNodeID, input.OwnerTerm, input.OwnerEpoch) {
		return current, current.LogicalRevision, nil
	}
	if current.LogicalRevision != input.ExpectedLogicalRevision || current.Attempt != input.ExpectedAttempt || (current.State != indexmodel.MaintenanceOperationFailed && current.State != indexmodel.MaintenanceOperationCancelled) || current.TerminalErrorRetryDisposition == "NO_RETRY" {
		return indexmodel.MaintenanceOperation{}, 0, ErrPreconditionChanged
	}
	requestMaterial := struct {
		OperationID indexmodel.OperationID
		Revision    uint64
		Attempt     uint64
		OwnerNodeID uint64
		OwnerTerm   uint64
		OwnerEpoch  string
	}{input.OperationID, input.ExpectedLogicalRevision, input.ExpectedAttempt, input.OwnerNodeID, input.OwnerTerm, input.OwnerEpoch}
	digest, err := indexmodel.RequestDigest(requestMaterial)
	if err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	idempotencyKey := fmt.Sprintf("maintenance-retry:%s:%d:%d", input.OperationID, input.ExpectedAttempt, input.ExpectedLogicalRevision)
	const principalID = "system:retrieval-maintenance"
	_, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: principalID, idempotencyKey: idempotencyKey,
		operation: "RETRY_MAINTENANCE_OPERATION", requestDigest: digest,
		commandID: commandIdentity(scope, principalID, idempotencyKey), resultKind: "MAINTENANCE_OPERATION", resultID: string(input.OperationID),
		apply: func(schema *schemamodel.DomainSchema, nextRevision uint64, now time.Time) error {
			operation, ok := schema.Catalog.MaintenanceOperations[input.OperationID]
			if !ok || operation.LogicalRevision != input.ExpectedLogicalRevision || operation.Attempt != input.ExpectedAttempt || (operation.State != indexmodel.MaintenanceOperationFailed && operation.State != indexmodel.MaintenanceOperationCancelled) {
				return ErrPreconditionChanged
			}
			operation.State = indexmodel.MaintenanceOperationRunning
			operation.Cancellable = true
			operation.TerminalErrorReason = ""
			operation.TerminalErrorRetryDisposition = ""
			operation.TerminalErrorMetadata = nil
			operation.Attempt++
			operation.OwnerNodeID = input.OwnerNodeID
			operation.OwnerTerm = input.OwnerTerm
			operation.OwnerEpoch = input.OwnerEpoch
			return storeMaintenanceOperation(schema, operation, nextRevision, now)
		},
	})
	if err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	current, currentRevision, err := m.GetMaintenanceOperation(ctx, scope, input.OperationID, 0)
	if err != nil {
		return indexmodel.MaintenanceOperation{}, 0, err
	}
	if currentRevision < revision {
		return indexmodel.MaintenanceOperation{}, 0, ErrPreconditionChanged
	}
	return current, currentRevision, nil
}

func storeMaintenanceOperation(schema *schemamodel.DomainSchema, operation indexmodel.MaintenanceOperation, nextRevision uint64, now time.Time) error {
	operation.LogicalRevision = nextRevision
	operation.UpdateTime = now
	if err := operation.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	schema.Catalog.MaintenanceOperations[operation.ID] = operation
	return nil
}

func maintenanceOperationOwnerMatches(operation indexmodel.MaintenanceOperation, logicalRevision, attempt, ownerNodeID, ownerTerm uint64, ownerEpoch string) bool {
	return operation.LogicalRevision == logicalRevision && maintenanceOperationGenerationMatches(operation, attempt, ownerNodeID, ownerTerm, ownerEpoch)
}

func maintenanceOperationGenerationMatches(operation indexmodel.MaintenanceOperation, attempt, ownerNodeID, ownerTerm uint64, ownerEpoch string) bool {
	return operation.Attempt == attempt && operation.OwnerNodeID == ownerNodeID && operation.OwnerTerm == ownerTerm && operation.OwnerEpoch == ownerEpoch
}

func maintenanceMetadataEqual(left, right map[string]string) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		if right[key] != value {
			return false
		}
	}
	return true
}

func cloneMaintenanceMetadata(value map[string]string) map[string]string {
	if len(value) == 0 {
		return nil
	}
	out := make(map[string]string, len(value))
	for key, item := range value {
		out[key] = item
	}
	return out
}

func (m *Module) FinishOperation(ctx context.Context, input FinishOperationInput) (OperationResult, error) {
	scope, domainID, err := validateScope(input.Scope)
	if err != nil {
		return OperationResult{}, err
	}
	if input.OperationID == "" || strings.TrimSpace(input.IdempotencyKey) == "" {
		return OperationResult{}, fmt.Errorf("%w: operation id and idempotency key are required", ErrInvalidArgument)
	}
	if input.State != indexmodel.OperationSucceeded && input.State != indexmodel.OperationFailed {
		return OperationResult{}, fmt.Errorf("%w: operation completion state is invalid", ErrInvalidArgument)
	}
	input.Scope = scope
	input.Diagnostic = strings.TrimSpace(input.Diagnostic)
	if len(input.Diagnostic) > 4096 {
		input.Diagnostic = input.Diagnostic[:4096]
	}
	const principalID = "system:index-maintenance"
	digest, err := indexmodel.RequestDigest(input)
	if err != nil {
		return OperationResult{}, err
	}
	commandID := commandIdentity(scope, principalID, input.IdempotencyKey)
	if replayed, revision, ok, err := m.replay(ctx, scope, domainID, principalID, input.IdempotencyKey, digest); err != nil {
		return OperationResult{}, err
	} else if ok {
		operation, exists := replayed.Catalog.IndexOperations[input.OperationID]
		if !exists {
			return OperationResult{}, errors.New("index service: committed operation replay is incomplete")
		}
		return OperationResult{Operation: operation, Revision: revision}, nil
	}
	current, _, err := m.GetOperation(ctx, scope, input.OperationID, 0)
	if err != nil {
		return OperationResult{}, err
	}
	if current.State == input.State {
		return OperationResult{Operation: current, Revision: current.LogicalRevision}, nil
	}
	if current.State != indexmodel.OperationPending {
		return OperationResult{}, ErrPreconditionChanged
	}
	result, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: principalID, idempotencyKey: input.IdempotencyKey,
		operation: "FINISH_INDEX_OPERATION", requestDigest: digest, commandID: commandID, resultKind: "OPERATION", resultID: string(input.OperationID),
		apply: func(schema *schemamodel.DomainSchema, nextRevision uint64, now time.Time) error {
			operation, ok := schema.Catalog.IndexOperations[input.OperationID]
			if !ok {
				return ErrNotFound
			}
			if operation.State != indexmodel.OperationPending && operation.State != input.State {
				return ErrPreconditionChanged
			}
			operation.State = input.State
			operation.Diagnostic = input.Diagnostic
			operation.LogicalRevision = nextRevision
			operation.UpdateTime = now
			schema.Catalog.IndexOperations[input.OperationID] = operation
			if operation.Kind == indexmodel.OperationBuildVersion {
				version, ok := schema.Catalog.IndexVersions[operation.TargetVersionID]
				if !ok {
					return ErrNotFound
				}
				if input.State == indexmodel.OperationSucceeded {
					version.Readiness = catalogmodel.ReadinessReady
				} else {
					version.Readiness = catalogmodel.ReadinessFailed
					message := input.Diagnostic
					if message == "" {
						message = "index generation build failed"
					}
					version.Diagnostics = append(version.Diagnostics, catalogmodel.ValidationDiagnostic{Code: "INDEX_BUILD_FAILED", Severity: catalogmodel.DiagnosticError, Message: message})
				}
				version.Revision = nextRevision
				version.UpdateTime = now
				version.ETag, err = indexmodel.VersionETag(version)
				if err != nil {
					return err
				}
				schema.Catalog.IndexVersions[version.ID] = version
			}
			return nil
		},
	})
	if err != nil {
		return OperationResult{}, err
	}
	return OperationResult{Operation: result.Catalog.IndexOperations[input.OperationID], Revision: revision}, nil
}

func (m *Module) replay(ctx context.Context, scope Scope, domainID uuid.UUID, principalID, key, digest string) (schemamodel.DomainSchema, uint64, bool, error) {
	schema, _, _, err := m.authority.ReadDomainSchemaTransaction(ctx, scope.SpaceID, domainID)
	if err != nil {
		return schemamodel.DomainSchema{}, 0, false, err
	}
	schema = schema.Normalize()
	record, ok := schema.Catalog.IndexIdempotency[idempotencyMapKey(principalID, key)]
	if !ok {
		return schemamodel.DomainSchema{}, 0, false, nil
	}
	if record.RequestDigest != digest {
		return schemamodel.DomainSchema{}, 0, false, ErrIdempotencyConflict
	}
	historical, _, err := m.authority.ReadDomainSchemaAtTransaction(ctx, scope.SpaceID, domainID, record.CommittedRevision)
	if err != nil {
		return schemamodel.DomainSchema{}, 0, false, err
	}
	return historical.Normalize(), record.CommittedRevision, true, nil
}

type mutationRequest struct {
	scope             Scope
	operation         string
	principalID       string
	idempotencyKey    string
	requestDigest     string
	commandID         string
	resultKind        string
	resultID          string
	secondaryResultID string
	apply             func(*schemamodel.DomainSchema, uint64, time.Time) error
}

func (m *Module) mutate(ctx context.Context, domainID uuid.UUID, request mutationRequest) (schemamodel.DomainSchema, uint64, error) {
	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(request.commandID))
	lock := &m.mutationLocks[hasher.Sum32()%uint32(len(m.mutationLocks))]
	lock.Lock()
	defer lock.Unlock()

	schema, domainRevision, catalogRevision, err := m.authority.ReadDomainSchemaTransaction(ctx, request.scope.SpaceID, domainID)
	if err != nil {
		return schemamodel.DomainSchema{}, 0, err
	}
	schema = cloneSchema(schema).Normalize()
	idempotencyKey := idempotencyMapKey(request.principalID, request.idempotencyKey)
	if record, ok := schema.Catalog.IndexIdempotency[idempotencyKey]; ok {
		if record.RequestDigest != request.requestDigest {
			return schemamodel.DomainSchema{}, 0, ErrIdempotencyConflict
		}
		historical, _, err := m.authority.ReadDomainSchemaAtTransaction(ctx, request.scope.SpaceID, domainID, record.CommittedRevision)
		if err != nil {
			return schemamodel.DomainSchema{}, 0, err
		}
		return historical.Normalize(), record.CommittedRevision, nil
	}
	nextRevision := domainRevision + 1
	if err := request.apply(&schema, nextRevision, m.clock.Now().UTC()); err != nil {
		return schemamodel.DomainSchema{}, 0, err
	}
	schema.Catalog.Revision = nextRevision
	schema.Catalog.IndexIdempotency[idempotencyKey] = indexmodel.IdempotencyRecord{
		PrincipalID: request.principalID, Key: request.idempotencyKey, RequestDigest: request.requestDigest,
		CommandID: request.commandID, CommittedRevision: nextRevision, ResultKind: request.resultKind,
		ResultID: request.resultID, SecondaryResultID: request.secondaryResultID,
	}
	if err := schemamodel.Validate(schema); err != nil {
		return schemamodel.DomainSchema{}, 0, err
	}
	changeBatchPayload, err := graphstorage.EncodeIndexCatalogChangeBatch(graphstorage.IndexCatalogChangeBatch{
		Version: 1, Operation: request.operation, Revision: nextRevision, ResultKind: request.resultKind,
		ResultID: request.resultID, SecondaryResultID: request.secondaryResultID,
	})
	if err != nil {
		return schemamodel.DomainSchema{}, 0, err
	}
	expectedCatalogRevision := catalogRevision
	committedRevision, err := m.authority.CommitDomainSchemaTransactionWithChangeBatch(ctx, request.scope.SpaceID, schema, false, domainRevision, &expectedCatalogRevision, request.commandID, graphstorage.ChangeBatchKindIndexCatalog, changeBatchPayload)
	if err != nil {
		return schemamodel.DomainSchema{}, 0, mapCommitError(err)
	}
	committed, _, err := m.authority.ReadDomainSchemaAtTransaction(ctx, request.scope.SpaceID, domainID, committedRevision)
	if err != nil {
		return schemamodel.DomainSchema{}, 0, err
	}
	committed = committed.Normalize()
	committedRecord, ok := committed.Catalog.IndexIdempotency[idempotencyKey]
	if !ok || committedRecord.RequestDigest != request.requestDigest {
		return schemamodel.DomainSchema{}, 0, ErrIdempotencyConflict
	}
	return committed, committedRevision, nil
}

func (m *Module) readSchema(ctx context.Context, scope Scope, revision uint64) (schemamodel.DomainSchema, uint64, error) {
	scope, domainID, err := validateScope(scope)
	if err != nil {
		return schemamodel.DomainSchema{}, 0, err
	}
	if revision != 0 {
		schema, _, err := m.authority.ReadDomainSchemaAtTransaction(ctx, scope.SpaceID, domainID, revision)
		if err != nil {
			return schemamodel.DomainSchema{}, 0, err
		}
		return schema.Normalize(), revision, nil
	}
	schema, domainRevision, _, err := m.authority.ReadDomainSchemaTransaction(ctx, scope.SpaceID, domainID)
	if err != nil {
		return schemamodel.DomainSchema{}, 0, fmt.Errorf("read index catalog schema authority=%T: %w", m.authority, err)
	}
	return schema.Normalize(), domainRevision, nil
}

func validateMutationIdentity(scope Scope, principalID, idempotencyKey string) (Scope, uuid.UUID, error) {
	scope, domainID, err := validateScope(scope)
	if err != nil {
		return Scope{}, uuid.Nil, err
	}
	if strings.TrimSpace(principalID) == "" || strings.TrimSpace(idempotencyKey) == "" {
		return Scope{}, uuid.Nil, fmt.Errorf("%w: principal and idempotency key are required", ErrInvalidArgument)
	}
	return scope, domainID, nil
}

func validateScope(scope Scope) (Scope, uuid.UUID, error) {
	scope.SpaceID = strings.TrimSpace(scope.SpaceID)
	scope.DomainID = strings.TrimSpace(scope.DomainID)
	domainID, err := uuid.Parse(scope.DomainID)
	if scope.SpaceID == "" || err != nil || domainID == uuid.Nil {
		return Scope{}, uuid.Nil, fmt.Errorf("%w: space and domain scope are required", ErrInvalidArgument)
	}
	return scope, domainID, nil
}

func validatePartitionDefinition(schema schemamodel.DomainSchema, partition indexmodel.PartitionDefinition) error {
	if partition.Mode != indexmodel.PartitionModeField {
		return nil
	}
	fieldID, err := uuid.Parse(strings.TrimSpace(partition.FieldID))
	if err != nil {
		return fmt.Errorf("%w: partition field id must be a UUID", ErrInvalidArgument)
	}
	for _, nodeType := range schema.NodeTypes {
		if partitionFieldEligible(fieldID, nodeType.Properties) || partitionFieldEligible(fieldID, nodeType.Payload) || partitionFieldEligible(fieldID, nodeType.Meta) {
			return nil
		}
	}
	for _, edgeType := range schema.EdgeTypes {
		if partitionFieldEligible(fieldID, edgeType.Properties) || partitionFieldEligible(fieldID, edgeType.Payload) || partitionFieldEligible(fieldID, edgeType.Meta) {
			return nil
		}
	}
	return fmt.Errorf("%w: partition field does not resolve to an eligible stable schema field", ErrInvalidArgument)
}

func partitionFieldEligible(id uuid.UUID, fields []schemamodel.FieldSpec) bool {
	for _, field := range fields {
		if field.ID != id || field.Repeated {
			continue
		}
		switch field.Type {
		case schemamodel.FieldTypeString, schemamodel.FieldTypeInt, schemamodel.FieldTypeFloat, schemamodel.FieldTypeBool, schemamodel.FieldTypeDateTime, schemamodel.FieldTypeDate, schemamodel.FieldTypeEnum:
			return true
		}
	}
	return false
}

func ensurePopulation(catalog *schemamodel.DomainCatalog, scope Scope, classification PopulationClassification, revision uint64, now time.Time) (indexmodel.SecurityPopulation, indexmodel.SecurityPopulationVersion, error) {
	populationID := indexmodel.StableSecurityPopulationID(scope.SpaceID, scope.DomainID)
	if existing, ok := catalog.SecurityPopulations[populationID]; ok {
		current := catalog.SecurityPopulationVersions[existing.CurrentVersionID]
		if current.Class == classification.Class && current.MembershipPolicyFingerprint == classification.MembershipPolicyFingerprint {
			return existing, current, nil
		}
	}
	versionNumber := uint64(1)
	var population indexmodel.SecurityPopulation
	if existing, ok := catalog.SecurityPopulations[populationID]; ok {
		population = existing
		for _, version := range catalog.SecurityPopulationVersions {
			if version.SecurityPopulationID == populationID && version.Version >= versionNumber {
				versionNumber = version.Version + 1
			}
		}
	} else {
		population = indexmodel.SecurityPopulation{ID: populationID, SpaceID: scope.SpaceID, DomainID: scope.DomainID, CreateTime: now}
	}
	versionID := indexmodel.StableSecurityPopulationVersionID(populationID, versionNumber, classification.MembershipPolicyFingerprint)
	version := indexmodel.SecurityPopulationVersion{
		ID: versionID, SecurityPopulationID: populationID, Version: versionNumber, SpaceID: scope.SpaceID, DomainID: scope.DomainID,
		Class: classification.Class, MembershipPolicyFingerprint: classification.MembershipPolicyFingerprint,
		Revision: revision, CreateTime: now,
	}
	population.CurrentVersionID = version.ID
	population.Revision = revision
	population.UpdateTime = now
	if err := version.Validate(); err != nil {
		return indexmodel.SecurityPopulation{}, indexmodel.SecurityPopulationVersion{}, err
	}
	if err := population.Validate(); err != nil {
		return indexmodel.SecurityPopulation{}, indexmodel.SecurityPopulationVersion{}, err
	}
	catalog.SecurityPopulationVersions[version.ID] = version
	catalog.SecurityPopulations[population.ID] = population
	return population, version, nil
}

func addDependencyUsage(catalog *schemamodel.DomainCatalog, version indexmodel.Version, now time.Time) {
	owner := catalogmodel.ResourceIdentity{ResourceType: "index", ResourceID: string(version.IndexID), VersionID: string(version.ID), SpaceID: version.SpaceID, DomainID: version.DomainID}
	for _, dependency := range version.ResolvedDependencies {
		key := resourceIdentityKey(dependency.Identity)
		catalog.ReverseDependencies[key] = append(catalog.ReverseDependencies[key], owner)
		catalog.Usage = append(catalog.Usage, catalogmodel.UsageReference{Owner: owner, UsageKind: dependency.DependencyKind, OwnerRevision: version.Revision, CreateTime: now})
	}
}

func indexDependents(catalog *schemamodel.DomainCatalog, indexID indexmodel.IndexID, versionID indexmodel.IndexVersionID, spaceID, domainID string) []catalogmodel.ResourceIdentity {
	identity := catalogmodel.ResourceIdentity{ResourceType: "index", ResourceID: string(indexID), VersionID: string(versionID), SpaceID: spaceID, DomainID: domainID}
	return catalog.ReverseDependencies[resourceIdentityKey(identity)]
}

func removeDependencyUsage(catalog *schemamodel.DomainCatalog, version indexmodel.Version) {
	owner := catalogmodel.ResourceIdentity{ResourceType: "index", ResourceID: string(version.IndexID), VersionID: string(version.ID), SpaceID: version.SpaceID, DomainID: version.DomainID}
	ownerKey := resourceIdentityKey(owner)
	usage := catalog.Usage[:0]
	for _, reference := range catalog.Usage {
		if resourceIdentityKey(reference.Owner) != ownerKey {
			usage = append(usage, reference)
		}
	}
	catalog.Usage = usage
	for _, dependency := range version.ResolvedDependencies {
		key := resourceIdentityKey(dependency.Identity)
		owners := catalog.ReverseDependencies[key]
		filtered := owners[:0]
		for _, candidate := range owners {
			if resourceIdentityKey(candidate) != ownerKey {
				filtered = append(filtered, candidate)
			}
		}
		if len(filtered) == 0 {
			delete(catalog.ReverseDependencies, key)
		} else {
			catalog.ReverseDependencies[key] = filtered
		}
	}
}

func resourceIdentityKey(identity catalogmodel.ResourceIdentity) string {
	return strings.Join([]string{identity.ResourceType, identity.SpaceID, identity.DomainID, identity.ResourceID, identity.VersionID}, "\x00")
}

func commandIdentity(scope Scope, principalID, idempotencyKey string) string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte(strings.Join([]string{"mycel:index-command:v1", scope.SpaceID, scope.DomainID, strings.TrimSpace(principalID), strings.TrimSpace(idempotencyKey)}, ":"))).String()
}

func idempotencyMapKey(principalID, key string) string {
	return strings.TrimSpace(principalID) + "\x00" + strings.TrimSpace(key)
}

func cloneSchema(value schemamodel.DomainSchema) schemamodel.DomainSchema {
	payload, err := json.Marshal(value)
	if err != nil {
		return value
	}
	var cloned schemamodel.DomainSchema
	if err := json.Unmarshal(payload, &cloned); err != nil {
		return value
	}
	return cloned
}

func cloneLabels(values map[string]string) map[string]string {
	if len(values) == 0 {
		return nil
	}
	out := make(map[string]string, len(values))
	for key, value := range values {
		out[strings.TrimSpace(key)] = strings.TrimSpace(value)
	}
	return out
}

func cloneDependencies(values []catalogmodel.ResolvedDependency) []catalogmodel.ResolvedDependency {
	return append([]catalogmodel.ResolvedDependency(nil), values...)
}

func resolveVectorAlgorithms(values []indexmodel.Algorithm, hnsw *indexmodel.HNSWConstructionConfiguration) ([]indexmodel.Algorithm, *indexmodel.HNSWConstructionConfiguration, error) {
	if len(values) == 0 {
		values = []indexmodel.Algorithm{indexmodel.AlgorithmFlat}
	}
	seen := make(map[indexmodel.Algorithm]struct{}, len(values))
	algorithms := make([]indexmodel.Algorithm, 0, len(values))
	hnswPermitted := false
	for _, algorithm := range values {
		if algorithm != indexmodel.AlgorithmFlat && algorithm != indexmodel.AlgorithmHNSW {
			return nil, nil, ErrUnsupportedAlgorithm
		}
		if _, duplicate := seen[algorithm]; duplicate {
			continue
		}
		seen[algorithm] = struct{}{}
		algorithms = append(algorithms, algorithm)
		hnswPermitted = hnswPermitted || algorithm == indexmodel.AlgorithmHNSW
	}
	sort.Slice(algorithms, func(left, right int) bool { return algorithms[left] < algorithms[right] })
	if !hnswPermitted {
		if hnsw != nil {
			return nil, nil, fmt.Errorf("%w: HNSW construction requires HNSW to be permitted", ErrInvalidArgument)
		}
		return algorithms, nil, nil
	}
	configuration := indexmodel.HNSWConstructionConfiguration{MaximumConnections: indexmodel.HNSWDefaultMaximumConnections, ConstructionEffort: indexmodel.HNSWDefaultConstructionEffort}
	if hnsw != nil {
		configuration = *hnsw
		if configuration.MaximumConnections == 0 {
			configuration.MaximumConnections = indexmodel.HNSWDefaultMaximumConnections
		}
		if configuration.ConstructionEffort == 0 {
			configuration.ConstructionEffort = indexmodel.HNSWDefaultConstructionEffort
		}
	}
	if configuration.MaximumConnections < indexmodel.HNSWMinimumMaximumConnections || configuration.MaximumConnections > indexmodel.HNSWMaximumMaximumConnections || configuration.ConstructionEffort < indexmodel.HNSWMinimumConstructionEffort || configuration.ConstructionEffort > indexmodel.HNSWMaximumConstructionEffort || configuration.ConstructionEffort < configuration.MaximumConnections {
		return nil, nil, fmt.Errorf("%w: HNSW construction configuration is outside accepted bounds", ErrInvalidArgument)
	}
	return algorithms, &configuration, nil
}

func cloneLexicalConfiguration(value *indexmodel.LexicalConfiguration) *indexmodel.LexicalConfiguration {
	if value == nil {
		return nil
	}
	cloned := *value
	cloned.DefaultRanking.Fields = append([]indexmodel.LexicalFieldRanking(nil), value.DefaultRanking.Fields...)
	if value.DefaultRanking.K1 != nil {
		k1 := *value.DefaultRanking.K1
		cloned.DefaultRanking.K1 = &k1
	}
	if value.DefaultRanking.B != nil {
		b := *value.DefaultRanking.B
		cloned.DefaultRanking.B = &b
	}
	for index := range cloned.DefaultRanking.Fields {
		if value.DefaultRanking.Fields[index].B != nil {
			b := *value.DefaultRanking.Fields[index].B
			cloned.DefaultRanking.Fields[index].B = &b
		}
	}
	return &cloned
}

func cloneHNSWConfiguration(value *indexmodel.HNSWConstructionConfiguration) *indexmodel.HNSWConstructionConfiguration {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func isDigest(value string) bool {
	if len(strings.TrimSpace(value)) != 64 {
		return false
	}
	for _, char := range strings.ToLower(value) {
		if !strings.ContainsRune("0123456789abcdef", char) {
			return false
		}
	}
	return true
}

func mapCommitError(err error) error {
	if errors.Is(err, ErrPreconditionChanged) || status.Code(err) == codes.Aborted {
		return fmt.Errorf("%w: %v", ErrPreconditionChanged, err)
	}
	return err
}
