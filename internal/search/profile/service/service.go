package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
)

const (
	validationPlanTTL      = 15 * time.Minute
	maximumValidationPlans = 4096
)

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }

type Module struct {
	authority Authority
	external  ExternalDependencyResolver
	clock     Clock
	planMu    sync.Mutex
	plans     map[profilemodel.ValidationPlanID]profilemodel.ValidationPlan
}

func New(authority Authority, external ExternalDependencyResolver, clock Clock) (*Module, error) {
	if authority == nil {
		return nil, fmt.Errorf("%w: authority is required", ErrInvalidArgument)
	}
	if clock == nil {
		clock = systemClock{}
	}
	return &Module{authority: authority, external: external, clock: clock, plans: map[profilemodel.ValidationPlanID]profilemodel.ValidationPlan{}}, nil
}

func (m *Module) CreateProfile(ctx context.Context, input CreateProfileInput) (profilemodel.Profile, uint64, error) {
	scope, domainID, err := validateMutationIdentity(input.Scope, input.PrincipalID, input.IdempotencyKey)
	if err != nil {
		return profilemodel.Profile{}, 0, err
	}
	input.Scope = scope
	input.Key, input.DisplayName, input.Description = strings.TrimSpace(input.Key), strings.TrimSpace(input.DisplayName), strings.TrimSpace(input.Description)
	if input.Key == "" || input.DisplayName == "" {
		return profilemodel.Profile{}, 0, fmt.Errorf("%w: key and display name are required", ErrInvalidArgument)
	}
	commandID := commandIdentity(scope, input.PrincipalID, input.IdempotencyKey)
	if input.ProfileID == "" {
		input.ProfileID = profilemodel.StableProfileID(commandID)
	}
	if _, err := uuid.Parse(string(input.ProfileID)); err != nil {
		return profilemodel.Profile{}, 0, fmt.Errorf("%w: search_profile_id must be a UUID", ErrInvalidArgument)
	}
	digest, err := profilemodel.RequestDigest(input)
	if err != nil {
		return profilemodel.Profile{}, 0, err
	}
	result, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: input.PrincipalID, idempotencyKey: input.IdempotencyKey, operation: "CREATE_SEARCH_PROFILE", requestDigest: digest,
		commandID: commandID, resultKind: "SEARCH_PROFILE", resultID: string(input.ProfileID),
		apply: func(schema *schemamodel.DomainSchema, next uint64, now time.Time) error {
			catalog := &schema.Catalog
			if _, ok := catalog.SearchProfiles[input.ProfileID]; ok {
				return ErrAlreadyExists
			}
			for _, existing := range catalog.SearchProfiles {
				if existing.DeleteTime.IsZero() && strings.EqualFold(existing.Key, input.Key) {
					return ErrAlreadyExists
				}
			}
			value := profilemodel.Profile{ID: input.ProfileID, SpaceID: scope.SpaceID, DomainID: scope.DomainID, Key: input.Key, DisplayName: input.DisplayName, Description: input.Description, Labels: cloneLabels(input.Labels), Revision: next, CreateTime: now, UpdateTime: now}
			if err := value.Validate(); err != nil {
				return err
			}
			value.ETag, err = profilemodel.ProfileETag(value)
			if err != nil {
				return err
			}
			catalog.SearchProfiles[value.ID] = value
			return nil
		},
	})
	if err != nil {
		return profilemodel.Profile{}, 0, err
	}
	return result.Catalog.SearchProfiles[input.ProfileID], revision, nil
}

func (m *Module) GetProfile(ctx context.Context, scope Scope, id profilemodel.ProfileID, revision uint64) (profilemodel.Profile, uint64, error) {
	schema, served, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return profilemodel.Profile{}, 0, err
	}
	value, ok := schema.Catalog.SearchProfiles[id]
	if !ok {
		return profilemodel.Profile{}, 0, ErrNotFound
	}
	return value, served, nil
}

func (m *Module) ListProfiles(ctx context.Context, scope Scope, includeDeleted bool, revision uint64) ([]profilemodel.Profile, uint64, error) {
	schema, served, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return nil, 0, err
	}
	values := make([]profilemodel.Profile, 0, len(schema.Catalog.SearchProfiles))
	for _, value := range schema.Catalog.SearchProfiles {
		if !includeDeleted && !value.DeleteTime.IsZero() {
			continue
		}
		values = append(values, value)
	}
	sort.Slice(values, func(i, j int) bool {
		if values[i].Key != values[j].Key {
			return values[i].Key < values[j].Key
		}
		return values[i].ID < values[j].ID
	})
	return values, served, nil
}

func (m *Module) CreateVersion(ctx context.Context, input CreateVersionRequest) (profilemodel.Version, uint64, error) {
	scope, domainID, err := validateMutationIdentity(input.Scope, input.PrincipalID, input.IdempotencyKey)
	if err != nil {
		return profilemodel.Version{}, 0, err
	}
	input.Scope = scope
	if _, err := uuid.Parse(string(input.ProfileID)); err != nil || strings.TrimSpace(input.ProfileETag) == "" {
		return profilemodel.Version{}, 0, fmt.Errorf("%w: profile id and etag are required", ErrInvalidArgument)
	}
	commandID := commandIdentity(scope, input.PrincipalID, input.IdempotencyKey)
	if input.VersionID == "" {
		input.VersionID = profilemodel.StableVersionID(commandID)
	}
	if _, err := uuid.Parse(string(input.VersionID)); err != nil {
		return profilemodel.Version{}, 0, fmt.Errorf("%w: profile version id must be a UUID", ErrInvalidArgument)
	}
	currentSchema, currentRevision, err := m.readSchema(ctx, scope, 0)
	if err != nil {
		return profilemodel.Version{}, 0, err
	}
	profile, ok := currentSchema.Catalog.SearchProfiles[input.ProfileID]
	if !ok || !profile.DeleteTime.IsZero() {
		return profilemodel.Version{}, 0, ErrNotFound
	}
	if profile.ETag != input.ProfileETag {
		return profilemodel.Version{}, 0, ErrPreconditionChanged
	}
	candidate := input.Version
	candidate.ID, candidate.ProfileID, candidate.SpaceID, candidate.DomainID = input.VersionID, input.ProfileID, scope.SpaceID, scope.DomainID
	candidate.Version = nextVersionNumber(currentSchema.Catalog.SearchProfileVersions, input.ProfileID)
	candidate.Lifecycle, candidate.Readiness = profilemodel.VersionLifecyclePreparing, catalogmodel.ReadinessPending
	candidate.ActivationRevision, candidate.ETag, candidate.StructuralFingerprint = 0, "", ""
	candidate.Revision, candidate.CreateTime, candidate.UpdateTime = currentRevision+1, time.Time{}, time.Time{}
	candidate, err = resolveGraphBindings(currentSchema, candidate)
	if err != nil {
		return profilemodel.Version{}, 0, err
	}
	candidate = candidate.Normalized()
	dependencies, err := m.resolveDependencies(ctx, scope, currentSchema, candidate)
	if err != nil {
		return profilemodel.Version{}, 0, err
	}
	candidate.ResolvedDependencies = dependencies
	candidate = candidate.Normalized()
	candidate.StructuralFingerprint, err = profilemodel.StructuralFingerprint(candidate)
	if err != nil {
		return profilemodel.Version{}, 0, err
	}
	if err := candidate.Validate(); err != nil {
		return profilemodel.Version{}, 0, err
	}
	digest, err := profilemodel.RequestDigest(struct {
		Input       CreateVersionRequest
		Fingerprint string
	}{input, candidate.StructuralFingerprint})
	if err != nil {
		return profilemodel.Version{}, 0, err
	}
	result, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: input.PrincipalID, idempotencyKey: input.IdempotencyKey, operation: "CREATE_SEARCH_PROFILE_VERSION", requestDigest: digest,
		commandID: commandID, resultKind: "SEARCH_PROFILE_VERSION", resultID: string(input.VersionID),
		apply: func(schema *schemamodel.DomainSchema, next uint64, now time.Time) error {
			catalog := &schema.Catalog
			root, ok := catalog.SearchProfiles[input.ProfileID]
			if !ok || !root.DeleteTime.IsZero() {
				return ErrNotFound
			}
			if root.ETag != input.ProfileETag {
				return ErrPreconditionChanged
			}
			if _, exists := catalog.SearchProfileVersions[input.VersionID]; exists {
				return ErrAlreadyExists
			}
			currentCandidate, err := resolveGraphBindings(*schema, candidate)
			if err != nil {
				return err
			}
			if !graphBindingsEqual(candidate.GraphTraversals, currentCandidate.GraphTraversals) {
				return ErrDependencyChanged
			}
			resolved, err := m.resolveInternalDependencies(*schema, candidate)
			if err != nil {
				return err
			}
			if !dependenciesContain(candidate.ResolvedDependencies, resolved) {
				return ErrDependencyChanged
			}
			value := candidate
			value.Version = nextVersionNumber(catalog.SearchProfileVersions, input.ProfileID)
			value.Revision, value.CreateTime, value.UpdateTime = next, now, now
			value.StructuralFingerprint, err = profilemodel.StructuralFingerprint(value)
			if err != nil {
				return err
			}
			value.ETag, err = profilemodel.VersionETag(value)
			if err != nil {
				return err
			}
			if err := value.Validate(); err != nil {
				return err
			}
			catalog.SearchProfileVersions[value.ID] = value
			addDependencyUsage(catalog, value, now)
			return nil
		},
	})
	if err != nil {
		return profilemodel.Version{}, 0, err
	}
	return result.Catalog.SearchProfileVersions[input.VersionID], revision, nil
}

func (m *Module) GetVersion(ctx context.Context, scope Scope, id profilemodel.VersionID, revision uint64) (profilemodel.Version, uint64, error) {
	schema, served, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return profilemodel.Version{}, 0, err
	}
	value, ok := schema.Catalog.SearchProfileVersions[id]
	if !ok {
		return profilemodel.Version{}, 0, ErrNotFound
	}
	return value, served, nil
}

func (m *Module) ListVersions(ctx context.Context, scope Scope, profileID profilemodel.ProfileID, lifecycles []profilemodel.VersionLifecycle, revision uint64) ([]profilemodel.Version, uint64, error) {
	schema, served, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return nil, 0, err
	}
	filter := map[profilemodel.VersionLifecycle]struct{}{}
	for _, lifecycle := range lifecycles {
		filter[lifecycle] = struct{}{}
	}
	values := []profilemodel.Version{}
	for _, value := range schema.Catalog.SearchProfileVersions {
		if profileID != "" && value.ProfileID != profileID {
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
		if values[i].ProfileID != values[j].ProfileID {
			return values[i].ProfileID < values[j].ProfileID
		}
		return values[i].Version < values[j].Version
	})
	return values, served, nil
}

func (m *Module) ValidateVersion(ctx context.Context, scope Scope, id profilemodel.VersionID, etag string) (profilemodel.ValidationPlan, error) {
	schema, revision, err := m.readSchema(ctx, scope, 0)
	if err != nil {
		return profilemodel.ValidationPlan{}, err
	}
	version, ok := schema.Catalog.SearchProfileVersions[id]
	if !ok {
		return profilemodel.ValidationPlan{}, ErrNotFound
	}
	if etag == "" || version.ETag != etag {
		return profilemodel.ValidationPlan{}, ErrPreconditionChanged
	}
	if version.Lifecycle != profilemodel.VersionLifecyclePreparing && version.Lifecycle != profilemodel.VersionLifecycleDeprecated {
		return profilemodel.ValidationPlan{}, profilemodel.ErrInvalidLifecycleTransition
	}
	dependencies, resolveErr := m.resolveDependencies(ctx, scope, schema, version)
	diagnostics := []catalogmodel.ValidationDiagnostic{}
	valid := resolveErr == nil && dependenciesEqual(version.ResolvedDependencies, dependencies)
	if resolveErr != nil {
		diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: "DEPENDENCY_UNAVAILABLE", Severity: catalogmodel.DiagnosticError, Message: resolveErr.Error()})
	}
	if resolveErr == nil && !dependenciesEqual(version.ResolvedDependencies, dependencies) {
		diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: "DEPENDENCY_CHANGED", Severity: catalogmodel.DiagnosticError, Message: "resolved dependency fingerprints changed"})
	}
	now := m.clock.Now().UTC()
	identity, _ := profilemodel.RequestDigest(struct {
		VersionID    profilemodel.VersionID
		Revision     uint64
		Fingerprint  string
		Dependencies []catalogmodel.ResolvedDependency
	}{id, revision, version.StructuralFingerprint, dependencies})
	plan := profilemodel.ValidationPlan{ID: profilemodel.StableValidationPlanID(identity), VersionID: id, SpaceID: scope.SpaceID, DomainID: scope.DomainID, BaseRevision: revision, StructuralFingerprint: version.StructuralFingerprint, ResolvedDependencies: dependencies, Diagnostics: diagnostics, Valid: valid, ExpireTime: now.Add(validationPlanTTL)}
	plan.Digest, err = profilemodel.ValidationDigest(plan)
	if err != nil {
		return profilemodel.ValidationPlan{}, err
	}
	m.retainPlan(plan, now)
	return plan, nil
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
	plan, ok := m.validationPlan(input.ValidationPlanID, input.ValidationDigest, input.VersionID, m.clock.Now().UTC())
	if !ok || !plan.Valid {
		return ActivationResult{}, ErrValidationStale
	}
	digest, err := profilemodel.RequestDigest(struct {
		Input        MutateVersionInput
		Reactivation bool
	}{input, reactivation})
	if err != nil {
		return ActivationResult{}, err
	}
	commandID := commandIdentity(scope, input.PrincipalID, input.IdempotencyKey)
	var predecessor profilemodel.VersionID
	result, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: input.PrincipalID, idempotencyKey: input.IdempotencyKey, operation: map[bool]string{false: "ACTIVATE_SEARCH_PROFILE_VERSION", true: "REACTIVATE_SEARCH_PROFILE_VERSION"}[reactivation], requestDigest: digest,
		commandID: commandID, resultKind: "SEARCH_PROFILE_ACTIVATION", resultID: string(input.VersionID),
		apply: func(schema *schemamodel.DomainSchema, next uint64, now time.Time) error {
			if plan.BaseRevision != next-1 {
				return ErrValidationStale
			}
			catalog := &schema.Catalog
			version, ok := catalog.SearchProfileVersions[input.VersionID]
			if !ok {
				return ErrNotFound
			}
			want := profilemodel.VersionLifecyclePreparing
			if reactivation {
				want = profilemodel.VersionLifecycleDeprecated
			}
			if version.ETag != input.ETag || version.Lifecycle != want || version.StructuralFingerprint != plan.StructuralFingerprint || !dependenciesEqual(version.ResolvedDependencies, plan.ResolvedDependencies) {
				return ErrValidationStale
			}
			root, ok := catalog.SearchProfiles[version.ProfileID]
			if !ok || !root.DeleteTime.IsZero() {
				return ErrNotFound
			}
			predecessor = root.ActiveVersionID
			if predecessor != "" && predecessor != version.ID {
				previous := catalog.SearchProfileVersions[predecessor]
				if err := profilemodel.ValidateLifecycleTransition(previous.Lifecycle, profilemodel.VersionLifecycleDeprecated); err != nil {
					return err
				}
				previous.Lifecycle, previous.Readiness, previous.Revision, previous.UpdateTime = profilemodel.VersionLifecycleDeprecated, catalogmodel.ReadinessReady, next, now
				previous.ETag, err = profilemodel.VersionETag(previous)
				if err != nil {
					return err
				}
				catalog.SearchProfileVersions[previous.ID] = previous
			}
			if err := profilemodel.ValidateLifecycleTransition(version.Lifecycle, profilemodel.VersionLifecycleActive); err != nil {
				return err
			}
			version.Lifecycle, version.Readiness, version.ActivationRevision, version.Revision, version.UpdateTime = profilemodel.VersionLifecycleActive, catalogmodel.ReadinessReady, next, next, now
			version.ETag, err = profilemodel.VersionETag(version)
			if err != nil {
				return err
			}
			catalog.SearchProfileVersions[version.ID] = version
			root.ActiveVersionID, root.Revision, root.UpdateTime = version.ID, next, now
			root.ETag, err = profilemodel.ProfileETag(root)
			if err != nil {
				return err
			}
			catalog.SearchProfiles[root.ID] = root
			return nil
		},
	})
	if err != nil {
		return ActivationResult{}, err
	}
	m.deletePlan(plan.ID)
	version := result.Catalog.SearchProfileVersions[input.VersionID]
	return ActivationResult{Profile: result.Catalog.SearchProfiles[version.ProfileID], Version: version, PredecessorVersionID: predecessor, Revision: revision}, nil
}

func (m *Module) DeprecateVersion(ctx context.Context, input MutateVersionInput) (profilemodel.Version, uint64, error) {
	return m.transition(ctx, input, profilemodel.VersionLifecycleDeprecated, "DEPRECATE_SEARCH_PROFILE_VERSION")
}
func (m *Module) RetireVersion(ctx context.Context, input MutateVersionInput) (profilemodel.Version, uint64, error) {
	return m.transition(ctx, input, profilemodel.VersionLifecycleRetired, "RETIRE_SEARCH_PROFILE_VERSION")
}

func (m *Module) transition(ctx context.Context, input MutateVersionInput, target profilemodel.VersionLifecycle, operation string) (profilemodel.Version, uint64, error) {
	scope, domainID, err := validateMutationIdentity(input.Scope, input.PrincipalID, input.IdempotencyKey)
	if err != nil {
		return profilemodel.Version{}, 0, err
	}
	input.Scope = scope
	digest, err := profilemodel.RequestDigest(struct {
		Input  MutateVersionInput
		Target profilemodel.VersionLifecycle
	}{input, target})
	if err != nil {
		return profilemodel.Version{}, 0, err
	}
	result, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: input.PrincipalID, idempotencyKey: input.IdempotencyKey, operation: operation, requestDigest: digest, commandID: commandIdentity(scope, input.PrincipalID, input.IdempotencyKey), resultKind: "SEARCH_PROFILE_VERSION", resultID: string(input.VersionID),
		apply: func(schema *schemamodel.DomainSchema, next uint64, now time.Time) error {
			catalog := &schema.Catalog
			version, ok := catalog.SearchProfileVersions[input.VersionID]
			if !ok {
				return ErrNotFound
			}
			if version.ETag != input.ETag {
				return ErrPreconditionChanged
			}
			if err := profilemodel.ValidateLifecycleTransition(version.Lifecycle, target); err != nil {
				return err
			}
			if target == profilemodel.VersionLifecycleRetired && len(profileDependents(catalog, version)) != 0 {
				return ErrInUse
			}
			version.Lifecycle, version.Revision, version.UpdateTime = target, next, now
			if target == profilemodel.VersionLifecycleRetired {
				version.Readiness = catalogmodel.ReadinessBlocked
				removeDependencyUsage(catalog, version)
			}
			version.ETag, err = profilemodel.VersionETag(version)
			if err != nil {
				return err
			}
			catalog.SearchProfileVersions[version.ID] = version
			root := catalog.SearchProfiles[version.ProfileID]
			if root.ActiveVersionID == version.ID {
				root.ActiveVersionID = ""
				root.Revision, root.UpdateTime = next, now
				root.ETag, err = profilemodel.ProfileETag(root)
				if err != nil {
					return err
				}
				catalog.SearchProfiles[root.ID] = root
			}
			return nil
		},
	})
	if err != nil {
		return profilemodel.Version{}, 0, err
	}
	return result.Catalog.SearchProfileVersions[input.VersionID], revision, nil
}

func (m *Module) DeleteProfile(ctx context.Context, input DeleteProfileInput) (profilemodel.Profile, uint64, error) {
	scope, domainID, err := validateMutationIdentity(input.Scope, input.PrincipalID, input.IdempotencyKey)
	if err != nil {
		return profilemodel.Profile{}, 0, err
	}
	input.Scope = scope
	digest, err := profilemodel.RequestDigest(input)
	if err != nil {
		return profilemodel.Profile{}, 0, err
	}
	result, revision, err := m.mutate(ctx, domainID, mutationRequest{
		scope: scope, principalID: input.PrincipalID, idempotencyKey: input.IdempotencyKey, operation: "DELETE_SEARCH_PROFILE", requestDigest: digest, commandID: commandIdentity(scope, input.PrincipalID, input.IdempotencyKey), resultKind: "SEARCH_PROFILE", resultID: string(input.ProfileID),
		apply: func(schema *schemamodel.DomainSchema, next uint64, now time.Time) error {
			catalog := &schema.Catalog
			root, ok := catalog.SearchProfiles[input.ProfileID]
			if !ok {
				return ErrNotFound
			}
			if root.ETag != input.ETag {
				return ErrPreconditionChanged
			}
			if root.ActiveVersionID != "" {
				return ErrInUse
			}
			for _, version := range catalog.SearchProfileVersions {
				if version.ProfileID == root.ID && version.Lifecycle != profilemodel.VersionLifecycleRetired && version.Lifecycle != profilemodel.VersionLifecycleDeleted {
					return ErrInUse
				}
			}
			if len(profileRootDependents(catalog, root)) != 0 {
				return ErrInUse
			}
			root.DeleteTime, root.Revision, root.UpdateTime = now, next, now
			root.ETag, err = profilemodel.ProfileETag(root)
			if err != nil {
				return err
			}
			catalog.SearchProfiles[root.ID] = root
			return nil
		},
	})
	if err != nil {
		return profilemodel.Profile{}, 0, err
	}
	return result.Catalog.SearchProfiles[input.ProfileID], revision, nil
}

func (m *Module) ListUsage(ctx context.Context, scope Scope, profileID profilemodel.ProfileID, versionID profilemodel.VersionID, revision uint64) ([]catalogmodel.UsageReference, uint64, error) {
	schema, served, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return nil, 0, err
	}
	if profileID == "" && versionID == "" {
		return nil, 0, fmt.Errorf("%w: profile id or version id is required", ErrInvalidArgument)
	}
	targets := map[string]struct{}{}
	if versionID != "" {
		version, ok := schema.Catalog.SearchProfileVersions[versionID]
		if !ok || profileID != "" && version.ProfileID != profileID {
			return nil, 0, ErrNotFound
		}
		targets[resourceIdentityKey(profileIdentity(version))] = struct{}{}
	} else {
		root, ok := schema.Catalog.SearchProfiles[profileID]
		if !ok {
			return nil, 0, ErrNotFound
		}
		targets[resourceIdentityKey(catalogmodel.ResourceIdentity{ResourceType: "search_profile", ResourceID: string(root.ID), SpaceID: root.SpaceID, DomainID: root.DomainID})] = struct{}{}
		for _, version := range schema.Catalog.SearchProfileVersions {
			if version.ProfileID == root.ID {
				targets[resourceIdentityKey(profileIdentity(version))] = struct{}{}
			}
		}
	}
	owners := map[string]struct{}{}
	for target := range targets {
		for _, owner := range schema.Catalog.ReverseDependencies[target] {
			owners[resourceIdentityKey(owner)] = struct{}{}
		}
	}
	out := []catalogmodel.UsageReference{}
	for _, usage := range schema.Catalog.Usage {
		if _, ok := owners[resourceIdentityKey(usage.Owner)]; ok {
			out = append(out, usage)
		}
	}
	sort.Slice(out, func(i, j int) bool { return resourceIdentityKey(out[i].Owner) < resourceIdentityKey(out[j].Owner) })
	return out, served, nil
}

func (m *Module) ResolveActiveVersion(ctx context.Context, scope Scope, profileID profilemodel.ProfileID, versionID profilemodel.VersionID, revision uint64) (profilemodel.Profile, profilemodel.Version, uint64, error) {
	schema, served, err := m.readSchema(ctx, scope, revision)
	if err != nil {
		return profilemodel.Profile{}, profilemodel.Version{}, 0, err
	}
	root, ok := schema.Catalog.SearchProfiles[profileID]
	if !ok || !root.DeleteTime.IsZero() {
		return profilemodel.Profile{}, profilemodel.Version{}, 0, ErrNotFound
	}
	if versionID == "" {
		versionID = root.ActiveVersionID
	}
	version, ok := schema.Catalog.SearchProfileVersions[versionID]
	if !ok || version.ProfileID != root.ID || version.Lifecycle != profilemodel.VersionLifecycleActive || version.Readiness != catalogmodel.ReadinessReady {
		return profilemodel.Profile{}, profilemodel.Version{}, 0, ErrVersionIncompatible
	}
	return root, version, served, nil
}

func (m *Module) resolveDependencies(ctx context.Context, scope Scope, schema schemamodel.DomainSchema, version profilemodel.Version) ([]catalogmodel.ResolvedDependency, error) {
	internal, err := m.resolveInternalDependencies(schema, version)
	if err != nil {
		return nil, err
	}
	if needsExternalDependencies(version) {
		if m.external == nil {
			return nil, fmt.Errorf("%w: inference dependency resolver is unavailable", ErrVersionIncompatible)
		}
		external, err := m.external.ResolveProfileDependencies(ctx, scope, version)
		if err != nil {
			return nil, err
		}
		internal = append(internal, external...)
	}
	return normalizeDependencies(internal), nil
}

func (m *Module) resolveInternalDependencies(schema schemamodel.DomainSchema, version profilemodel.Version) ([]catalogmodel.ResolvedDependency, error) {
	dependencies := []catalogmodel.ResolvedDependency{}
	for _, path := range version.RetrievalPaths {
		var indexID indexmodel.IndexID
		var versionID indexmodel.IndexVersionID
		wantKind := indexmodel.KindLexical
		if path.Lexical != nil {
			indexID, versionID = path.Lexical.IndexID, path.Lexical.IndexVersionID
		} else {
			indexID, versionID, wantKind = path.Vector.IndexID, path.Vector.IndexVersionID, indexmodel.KindVector
		}
		root, ok := schema.Catalog.Indexes[indexID]
		if !ok || !root.DeleteTime.IsZero() {
			return nil, fmt.Errorf("%w: path %q index is missing", ErrVersionIncompatible, path.ID)
		}
		indexVersion, ok := schema.Catalog.IndexVersions[versionID]
		if !ok || indexVersion.IndexID != root.ID || indexVersion.Kind != wantKind || indexVersion.Lifecycle != indexmodel.VersionLifecycleActive || indexVersion.Readiness != catalogmodel.ReadinessReady || root.ActiveVersionID != indexVersion.ID {
			return nil, fmt.Errorf("%w: path %q index version is not active and ready", ErrVersionIncompatible, path.ID)
		}
		if path.Vector != nil && (path.Vector.EmbeddingTypeID != indexVersion.VectorConfiguration.EmbeddingTypeID || path.Vector.EmbeddingTypeFingerprint != indexVersion.VectorConfiguration.EmbeddingTypeFingerprint) {
			return nil, fmt.Errorf("%w: path %q embedding type does not match index", ErrVersionIncompatible, path.ID)
		}
		dependencies = append(dependencies, catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "index", ResourceID: string(root.ID), VersionID: string(indexVersion.ID), SpaceID: root.SpaceID, DomainID: root.DomainID}, StructuralFingerprint: indexVersion.StructuralFingerprint, DependencyKind: "SEARCH_PROFILE_PATH_INDEX"})
		if path.Vector != nil && path.Vector.QueryTextParameter != "" {
			if !containsString(indexVersion.Membership.EmbeddingDefinitionVersionIDs, path.Vector.EmbeddingDefinitionVersionID) {
				return nil, fmt.Errorf("%w: path %q embedding definition is not an index member", ErrVersionIncompatible, path.ID)
			}
			definition, ok := schema.Catalog.EmbeddingDefinitionVersions[definitionmodel.VersionID(path.Vector.EmbeddingDefinitionVersionID)]
			if !ok || definition.EmbeddingTypeID != path.Vector.EmbeddingTypeID || definition.EmbeddingTypeFingerprint != path.Vector.EmbeddingTypeFingerprint || definition.QueryInferenceProfileVersionID != path.Vector.InferenceProfileVersionID || definition.Lifecycle != catalogmodel.LifecycleActive || definition.Readiness != catalogmodel.ReadinessReady {
				return nil, fmt.Errorf("%w: path %q embedding definition is incompatible", ErrVersionIncompatible, path.ID)
			}
			dependencies = append(dependencies, catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "embedding_definition", ResourceID: string(definition.DefinitionID), VersionID: string(definition.ID), SpaceID: definition.SpaceID, DomainID: definition.DomainID}, StructuralFingerprint: definition.StructuralFingerprint, DependencyKind: "SEARCH_PROFILE_QUERY_DEFINITION"})
		}
	}
	if err := validateGraphBindings(schema, version.GraphTraversals); err != nil {
		return nil, err
	}
	if len(version.GraphTraversals) != 0 {
		fingerprint := schema.SourceHash
		if fingerprint == "" {
			fingerprint = fmt.Sprintf("domain-schema:%s", schema.Version)
		}
		dependencies = append(dependencies, catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "domain_schema", ResourceID: schema.DomainID.String(), VersionID: schema.Version, DomainID: schema.DomainID.String()}, StructuralFingerprint: fingerprint, DependencyKind: "SEARCH_PROFILE_GRAPH_SCHEMA"})
	}
	return normalizeDependencies(dependencies), nil
}

func resolveGraphBindings(schema schemamodel.DomainSchema, version profilemodel.Version) (profilemodel.Version, error) {
	edges := map[string]schemamodel.EdgeType{}
	nodes := map[string]schemamodel.NodeType{}
	for _, edge := range schema.EdgeTypes {
		if edge.ID != uuid.Nil {
			edges[edge.ID.String()] = edge
		}
	}
	for _, node := range schema.NodeTypes {
		if node.ID != uuid.Nil {
			nodes[node.ID.String()] = node
		}
	}
	for index := range version.GraphTraversals {
		traversal := &version.GraphTraversals[index]
		edge, ok := edges[traversal.EdgeTypeID]
		if !ok {
			return profilemodel.Version{}, fmt.Errorf("%w: graph traversal %q edge type is missing", ErrVersionIncompatible, traversal.ID)
		}
		traversal.ResolvedEdgeLabels = append([]string(nil), edge.Labels...)
		if len(traversal.ResolvedEdgeLabels) == 0 && strings.TrimSpace(edge.Name) != "" {
			traversal.ResolvedEdgeLabels = []string{strings.TrimSpace(edge.Name)}
		}
		if traversal.TargetNodeTypeID != "" {
			node, ok := nodes[traversal.TargetNodeTypeID]
			if !ok {
				return profilemodel.Version{}, fmt.Errorf("%w: graph traversal %q target type is missing", ErrVersionIncompatible, traversal.ID)
			}
			traversal.ResolvedTargetNodeLabels = append([]string(nil), node.Labels...)
			if len(traversal.ResolvedTargetNodeLabels) == 0 && strings.TrimSpace(node.Name) != "" {
				traversal.ResolvedTargetNodeLabels = []string{strings.TrimSpace(node.Name)}
			}
		}
	}
	return version.Normalized(), nil
}

func graphBindingsEqual(a, b []profilemodel.GraphTraversal) bool {
	rawA, _ := json.Marshal(a)
	rawB, _ := json.Marshal(b)
	return string(rawA) == string(rawB)
}

func validateGraphBindings(schema schemamodel.DomainSchema, traversals []profilemodel.GraphTraversal) error {
	if len(traversals) == 0 {
		return nil
	}
	edges, nodes := map[string]struct{}{}, map[string]struct{}{}
	for _, edge := range schema.EdgeTypes {
		if edge.ID != uuid.Nil {
			edges[edge.ID.String()] = struct{}{}
		}
	}
	for _, node := range schema.NodeTypes {
		if node.ID != uuid.Nil {
			nodes[node.ID.String()] = struct{}{}
		}
	}
	for _, traversal := range traversals {
		if _, ok := edges[traversal.EdgeTypeID]; !ok {
			return fmt.Errorf("%w: graph traversal %q edge type is missing", ErrVersionIncompatible, traversal.ID)
		}
		if traversal.TargetNodeTypeID != "" {
			if _, ok := nodes[traversal.TargetNodeTypeID]; !ok {
				return fmt.Errorf("%w: graph traversal %q target type is missing", ErrVersionIncompatible, traversal.ID)
			}
		}
	}
	return nil
}

func needsExternalDependencies(version profilemodel.Version) bool {
	if version.InferenceBudgetPolicyVersionID != "" {
		return true
	}
	for _, path := range version.RetrievalPaths {
		if path.Vector != nil && path.Vector.QueryTextParameter != "" {
			return true
		}
	}
	return false
}

func (m *Module) retainPlan(plan profilemodel.ValidationPlan, now time.Time) {
	m.planMu.Lock()
	defer m.planMu.Unlock()
	for id, existing := range m.plans {
		if !existing.ExpireTime.After(now) {
			delete(m.plans, id)
		}
	}
	if len(m.plans) >= maximumValidationPlans {
		var oldest profilemodel.ValidationPlanID
		var expiry time.Time
		for id, existing := range m.plans {
			if oldest == "" || existing.ExpireTime.Before(expiry) {
				oldest, expiry = id, existing.ExpireTime
			}
		}
		delete(m.plans, oldest)
	}
	m.plans[plan.ID] = plan
}
func (m *Module) validationPlan(id profilemodel.ValidationPlanID, digest string, versionID profilemodel.VersionID, now time.Time) (profilemodel.ValidationPlan, bool) {
	m.planMu.Lock()
	defer m.planMu.Unlock()
	plan, ok := m.plans[id]
	if !ok || !plan.ExpireTime.After(now) || plan.Digest != digest || plan.VersionID != versionID {
		if ok && !plan.ExpireTime.After(now) {
			delete(m.plans, id)
		}
		return profilemodel.ValidationPlan{}, false
	}
	return plan, true
}
func (m *Module) deletePlan(id profilemodel.ValidationPlanID) {
	m.planMu.Lock()
	delete(m.plans, id)
	m.planMu.Unlock()
}

type mutationRequest struct {
	scope                                                                                                     Scope
	operation, principalID, idempotencyKey, requestDigest, commandID, resultKind, resultID, secondaryResultID string
	apply                                                                                                     func(*schemamodel.DomainSchema, uint64, time.Time) error
}

func (m *Module) mutate(ctx context.Context, domainID uuid.UUID, request mutationRequest) (schemamodel.DomainSchema, uint64, error) {
	schema, domainRevision, catalogRevision, err := m.authority.ReadDomainSchemaTransaction(ctx, request.scope.SpaceID, domainID)
	if err != nil {
		return schemamodel.DomainSchema{}, 0, err
	}
	schema, err = cloneSchema(schema)
	if err != nil {
		return schemamodel.DomainSchema{}, 0, err
	}
	schema = schema.Normalize()
	key := idempotencyMapKey(request.principalID, request.idempotencyKey)
	if record, ok := schema.Catalog.SearchProfileIdempotency[key]; ok {
		if record.RequestDigest != request.requestDigest {
			return schemamodel.DomainSchema{}, 0, ErrIdempotencyConflict
		}
		historical, _, err := m.authority.ReadDomainSchemaAtTransaction(ctx, request.scope.SpaceID, domainID, record.CommittedRevision)
		return historical.Normalize(), record.CommittedRevision, err
	}
	next := domainRevision + 1
	if err := request.apply(&schema, next, m.clock.Now().UTC()); err != nil {
		return schemamodel.DomainSchema{}, 0, err
	}
	schema.Catalog.Revision = next
	schema.Catalog.SearchProfileIdempotency[key] = profilemodel.IdempotencyRecord{PrincipalID: request.principalID, Key: request.idempotencyKey, RequestDigest: request.requestDigest, CommandID: request.commandID, CommittedRevision: next, ResultKind: request.resultKind, ResultID: request.resultID, SecondaryResultID: request.secondaryResultID}
	if err := schemamodel.Validate(schema); err != nil {
		return schemamodel.DomainSchema{}, 0, err
	}
	payload, err := graphstorage.EncodeSearchProfileCatalogChangeBatch(graphstorage.SearchProfileCatalogChangeBatch{Version: 1, Operation: request.operation, Revision: next, ResultKind: request.resultKind, ResultID: request.resultID, SecondaryResultID: request.secondaryResultID})
	if err != nil {
		return schemamodel.DomainSchema{}, 0, err
	}
	expectedCatalogRevision := catalogRevision
	committedRevision, err := m.authority.CommitDomainSchemaTransactionWithChangeBatch(ctx, request.scope.SpaceID, schema, false, domainRevision, &expectedCatalogRevision, request.commandID, graphstorage.ChangeBatchKindSearchProfileCatalog, payload)
	if err != nil {
		return schemamodel.DomainSchema{}, 0, mapCommitError(err)
	}
	committed, _, err := m.authority.ReadDomainSchemaAtTransaction(ctx, request.scope.SpaceID, domainID, committedRevision)
	if err != nil {
		return schemamodel.DomainSchema{}, 0, err
	}
	committed = committed.Normalize()
	record, ok := committed.Catalog.SearchProfileIdempotency[key]
	if !ok || record.RequestDigest != request.requestDigest {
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
		return schema.Normalize(), revision, err
	}
	schema, domainRevision, _, err := m.authority.ReadDomainSchemaTransaction(ctx, scope.SpaceID, domainID)
	return schema.Normalize(), domainRevision, err
}

func validateMutationIdentity(scope Scope, principalID, key string) (Scope, uuid.UUID, error) {
	scope, id, err := validateScope(scope)
	if err != nil {
		return Scope{}, uuid.Nil, err
	}
	if strings.TrimSpace(principalID) == "" || strings.TrimSpace(key) == "" {
		return Scope{}, uuid.Nil, fmt.Errorf("%w: principal and idempotency key are required", ErrInvalidArgument)
	}
	return scope, id, nil
}
func validateScope(scope Scope) (Scope, uuid.UUID, error) {
	scope.SpaceID, scope.DomainID = strings.TrimSpace(scope.SpaceID), strings.TrimSpace(scope.DomainID)
	id, err := uuid.Parse(scope.DomainID)
	if scope.SpaceID == "" || err != nil || id == uuid.Nil {
		return Scope{}, uuid.Nil, fmt.Errorf("%w: space and domain scope are required", ErrInvalidArgument)
	}
	return scope, id, nil
}
func commandIdentity(scope Scope, principalID, key string) string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte(strings.Join([]string{"mycel:search-profile-command:v1", scope.SpaceID, scope.DomainID, strings.TrimSpace(principalID), strings.TrimSpace(key)}, ":"))).String()
}
func idempotencyMapKey(principalID, key string) string {
	return strings.TrimSpace(principalID) + "\x00" + strings.TrimSpace(key)
}
func nextVersionNumber(values map[profilemodel.VersionID]profilemodel.Version, id profilemodel.ProfileID) uint64 {
	n := uint64(1)
	for _, v := range values {
		if v.ProfileID == id && v.Version >= n {
			n = v.Version + 1
		}
	}
	return n
}
func cloneSchema(value schemamodel.DomainSchema) (schemamodel.DomainSchema, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return schemamodel.DomainSchema{}, err
	}
	var out schemamodel.DomainSchema
	if err := json.Unmarshal(raw, &out); err != nil {
		return schemamodel.DomainSchema{}, err
	}
	return out.Normalize(), nil
}
func cloneLabels(values map[string]string) map[string]string {
	if len(values) == 0 {
		return nil
	}
	out := make(map[string]string, len(values))
	for k, v := range values {
		out[k] = v
	}
	return out
}
func mapCommitError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return err
}
func normalizeDependencies(values []catalogmodel.ResolvedDependency) []catalogmodel.ResolvedDependency {
	by := map[string]catalogmodel.ResolvedDependency{}
	for _, v := range values {
		by[resourceIdentityKey(v.Identity)] = v
	}
	out := make([]catalogmodel.ResolvedDependency, 0, len(by))
	for _, v := range by {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool {
		return resourceIdentityKey(out[i].Identity) < resourceIdentityKey(out[j].Identity)
	})
	return out
}
func dependenciesEqual(a, b []catalogmodel.ResolvedDependency) bool {
	a, b = normalizeDependencies(a), normalizeDependencies(b)
	rawA, _ := json.Marshal(a)
	rawB, _ := json.Marshal(b)
	return string(rawA) == string(rawB)
}
func dependenciesContain(all, required []catalogmodel.ResolvedDependency) bool {
	by := map[string]catalogmodel.ResolvedDependency{}
	for _, v := range all {
		by[resourceIdentityKey(v.Identity)] = v
	}
	for _, v := range required {
		got, ok := by[resourceIdentityKey(v.Identity)]
		if !ok || got.StructuralFingerprint != v.StructuralFingerprint || got.DependencyKind != v.DependencyKind {
			return false
		}
	}
	return true
}
func profileIdentity(v profilemodel.Version) catalogmodel.ResourceIdentity {
	return catalogmodel.ResourceIdentity{ResourceType: "search_profile", ResourceID: string(v.ProfileID), VersionID: string(v.ID), SpaceID: v.SpaceID, DomainID: v.DomainID}
}
func resourceIdentityKey(v catalogmodel.ResourceIdentity) string {
	return strings.Join([]string{v.ResourceType, v.SpaceID, v.DomainID, v.ResourceID, v.VersionID}, "\x00")
}
func addDependencyUsage(c *schemamodel.DomainCatalog, v profilemodel.Version, now time.Time) {
	owner := profileIdentity(v)
	for _, d := range v.ResolvedDependencies {
		k := resourceIdentityKey(d.Identity)
		c.ReverseDependencies[k] = append(c.ReverseDependencies[k], owner)
		c.Usage = append(c.Usage, catalogmodel.UsageReference{Owner: owner, UsageKind: d.DependencyKind, OwnerRevision: v.Revision, CreateTime: now})
	}
}
func removeDependencyUsage(c *schemamodel.DomainCatalog, v profilemodel.Version) {
	owner := profileIdentity(v)
	ownerKey := resourceIdentityKey(owner)
	usage := c.Usage[:0]
	for _, u := range c.Usage {
		if resourceIdentityKey(u.Owner) != ownerKey {
			usage = append(usage, u)
		}
	}
	c.Usage = usage
	for _, d := range v.ResolvedDependencies {
		k := resourceIdentityKey(d.Identity)
		owners := c.ReverseDependencies[k]
		filtered := owners[:0]
		for _, candidate := range owners {
			if resourceIdentityKey(candidate) != ownerKey {
				filtered = append(filtered, candidate)
			}
		}
		if len(filtered) == 0 {
			delete(c.ReverseDependencies, k)
		} else {
			c.ReverseDependencies[k] = filtered
		}
	}
}
func profileDependents(c *schemamodel.DomainCatalog, v profilemodel.Version) []catalogmodel.ResourceIdentity {
	return c.ReverseDependencies[resourceIdentityKey(profileIdentity(v))]
}
func profileRootDependents(c *schemamodel.DomainCatalog, p profilemodel.Profile) []catalogmodel.ResourceIdentity {
	return c.ReverseDependencies[resourceIdentityKey(catalogmodel.ResourceIdentity{ResourceType: "search_profile", ResourceID: string(p.ID), SpaceID: p.SpaceID, DomainID: p.DomainID})]
}
