package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	graph "github.com/myceldb/mycel/internal/graph/model"
	schemacompile "github.com/myceldb/mycel/internal/schema/compile"
	schema "github.com/myceldb/mycel/internal/schema/model"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	definitionNamespace        = uuid.MustParse("15dabfbf-7062-5066-b8f9-86ac01b4f8b2")
	definitionVersionNamespace = uuid.MustParse("72b1f164-bd14-56ae-a442-c78b0fda5045")
	analyzerNamespace          = uuid.MustParse("b169e55a-b8cc-58c0-b4cc-d7efe11a2fd5")
	analyzerVersionNamespace   = uuid.MustParse("a806d73a-0b73-5dad-8795-9ff8960a866c")
)

type DomainCatalogScope struct {
	SpaceID  string
	DomainID graph.DomainID
}

type CreateEmbeddingDefinitionInput struct {
	Scope          DomainCatalogScope
	ID             definition.ID
	Key            string
	DisplayName    string
	Description    string
	Labels         map[string]string
	IdempotencyKey string
}

type CreateEmbeddingDefinitionVersionInput struct {
	Scope                             DomainCatalogScope
	DefinitionID                      definition.ID
	ID                                definition.VersionID
	EmbeddingTypeID                   string
	EmbeddingTypeFingerprint          string
	EmbeddingTypeUsageClaimID         string
	GenerationMode                    definition.GenerationMode
	FieldBindings                     []definition.FieldBinding
	ManagedGenerationProfileVersionID string
	QueryInferenceProfileVersionID    string
	BudgetPolicyVersionID             string
	ResolvedParameters                map[string]catalogmodel.ParameterValue
	DefinitionExpectedETag            string
	IdempotencyKey                    string
}

type CreateAnalyzerInput struct {
	Scope          DomainCatalogScope
	ID             analyzercatalog.ID
	Key            string
	DisplayName    string
	Description    string
	Labels         map[string]string
	BuiltIn        bool
	IdempotencyKey string
}

type CreateAnalyzerVersionInput struct {
	Scope                DomainCatalogScope
	AnalyzerID           analyzercatalog.ID
	ID                   analyzercatalog.VersionID
	IndexPipeline        analyzercatalog.Pipeline
	SearchPipeline       analyzercatalog.Pipeline
	AnalyzerExpectedETag string
	IdempotencyKey       string
}

func (m *SchemaManager) CreateEmbeddingDefinition(ctx context.Context, input CreateEmbeddingDefinitionInput) (definition.Definition, error) {
	if err := validateDomainCatalogScope(input.Scope); err != nil {
		return definition.Definition{}, err
	}
	input.Key = strings.TrimSpace(input.Key)
	input.DisplayName = strings.TrimSpace(input.DisplayName)
	if input.Key == "" || input.DisplayName == "" {
		return definition.Definition{}, status.Error(codes.InvalidArgument, "embedding definition key and display name are required")
	}
	if input.ID == "" {
		input.ID = definition.ID(deterministicOrRandomID(definitionNamespace, input.IdempotencyKey, input.Scope.DomainID.String()+"\x00"+input.Key))
	}
	if _, err := uuid.Parse(string(input.ID)); err != nil {
		return definition.Definition{}, status.Error(codes.InvalidArgument, "embedding_definition_id must be a UUID")
	}
	commandID := catalogCommandID("embedding_definition.create", input.IdempotencyKey)
	digest := catalogDigest(struct {
		Scope       DomainCatalogScope
		ID          definition.ID
		Key         string
		DisplayName string
		Description string
		Labels      map[string]string
	}{input.Scope, input.ID, input.Key, input.DisplayName, strings.TrimSpace(input.Description), cloneStringMap(input.Labels)})
	err := m.mutateDomainCatalog(ctx, input.Scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		catalog := &value.Catalog
		if _, ok := catalog.EmbeddingDefinitions[input.ID]; ok {
			return status.Error(codes.AlreadyExists, "embedding definition already exists")
		}
		for _, existing := range catalog.EmbeddingDefinitions {
			if existing.DeleteTime.IsZero() && normalizeCatalogKey(existing.Key) == normalizeCatalogKey(input.Key) {
				return status.Error(codes.AlreadyExists, "embedding definition key already exists")
			}
		}
		item := definition.Definition{ID: input.ID, SpaceID: strings.TrimSpace(input.Scope.SpaceID), DomainID: input.Scope.DomainID.String(), Key: input.Key, DisplayName: input.DisplayName, Description: strings.TrimSpace(input.Description), Labels: cloneStringMap(input.Labels), CreateRevision: revision, UpdateRevision: revision, CreateTime: now, UpdateTime: now}
		item.ETag = definitionETag(item)
		catalog.EmbeddingDefinitions[item.ID] = item
		_ = revision
		return nil
	})
	if err != nil {
		return definition.Definition{}, err
	}
	return m.GetEmbeddingDefinition(ctx, input.Scope, input.ID)
}

func (m *SchemaManager) GetEmbeddingDefinition(ctx context.Context, scope DomainCatalogScope, id definition.ID) (definition.Definition, error) {
	value, err := m.domainCatalogSchema(ctx, scope)
	if err != nil {
		return definition.Definition{}, err
	}
	item, ok := value.Catalog.EmbeddingDefinitions[id]
	if !ok {
		return definition.Definition{}, status.Error(codes.NotFound, "embedding definition not found")
	}
	return cloneDefinition(item), nil
}

func (m *SchemaManager) ListEmbeddingDefinitions(ctx context.Context, scope DomainCatalogScope, includeDeleted bool) ([]definition.Definition, error) {
	value, err := m.domainCatalogSchema(ctx, scope)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	items := make([]definition.Definition, 0, len(value.Catalog.EmbeddingDefinitions))
	for _, item := range value.Catalog.EmbeddingDefinitions {
		if !includeDeleted && !item.DeleteTime.IsZero() {
			continue
		}
		items = append(items, cloneDefinition(item))
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return items, nil
}

func ValidateEmbeddingDefinitionVersionInput(input CreateEmbeddingDefinitionVersionInput) error {
	if err := validateDomainCatalogScope(input.Scope); err != nil {
		return err
	}
	if input.DefinitionID == "" || input.EmbeddingTypeID == "" || input.EmbeddingTypeFingerprint == "" || input.EmbeddingTypeUsageClaimID == "" {
		return status.Error(codes.InvalidArgument, "definition, embedding type, fingerprint and usage claim identities are required")
	}
	switch input.GenerationMode {
	case definition.GenerationMycelManaged, definition.GenerationExternal, definition.GenerationEither:
	default:
		return status.Error(codes.InvalidArgument, "embedding generation mode is required")
	}
	if input.GenerationMode == definition.GenerationMycelManaged && strings.TrimSpace(input.ManagedGenerationProfileVersionID) == "" {
		return status.Error(codes.InvalidArgument, "MYCEL_MANAGED definitions require a managed generation profile version")
	}
	if len(input.FieldBindings) == 0 {
		return status.Error(codes.InvalidArgument, "at least one embedding field binding is required")
	}
	outputs := map[string]bool{}
	orders := map[uint32]bool{}
	for index, binding := range input.FieldBindings {
		if strings.TrimSpace(binding.OutputName) == "" {
			return status.Errorf(codes.InvalidArgument, "field binding %d output_name is required", index)
		}
		if outputs[binding.OutputName] || orders[binding.Order] {
			return status.Error(codes.InvalidArgument, "embedding field binding output names and order values must be unique")
		}
		outputs[binding.OutputName] = true
		orders[binding.Order] = true
		switch binding.Source.ValueKind {
		case definition.SourceDynamicPath:
			if strings.TrimSpace(binding.Source.DynamicPath) == "" {
				return status.Errorf(codes.InvalidArgument, "field binding %d dynamic_path is required", index)
			}
		case definition.SourceNodeProperty, definition.SourceEdgeProperty, definition.SourceEdgePayload, definition.SourceEdgeMeta:
			if _, err := uuid.Parse(strings.TrimSpace(binding.Source.EntityTypeID)); err != nil {
				return status.Errorf(codes.InvalidArgument, "field binding %d entity_type_id must be a UUID", index)
			}
			if _, err := uuid.Parse(strings.TrimSpace(binding.Source.FieldID)); err != nil {
				return status.Errorf(codes.InvalidArgument, "field binding %d field_id must be a UUID", index)
			}
		default:
			return status.Errorf(codes.InvalidArgument, "field binding %d source value kind is required", index)
		}
		switch binding.Source.Cardinality {
		case definition.SourceSingle, definition.SourceMultiple:
		default:
			return status.Errorf(codes.InvalidArgument, "field binding %d source cardinality is required", index)
		}
	}
	return nil
}

func (m *SchemaManager) CreateEmbeddingDefinitionVersion(ctx context.Context, input CreateEmbeddingDefinitionVersionInput) (definition.Version, error) {
	if err := ValidateEmbeddingDefinitionVersionInput(input); err != nil {
		return definition.Version{}, err
	}
	if input.ID == "" {
		input.ID = definition.VersionID(deterministicOrRandomID(definitionVersionNamespace, input.IdempotencyKey, string(input.DefinitionID)+"\x00"+input.EmbeddingTypeUsageClaimID))
	}
	if _, err := uuid.Parse(string(input.ID)); err != nil {
		return definition.Version{}, status.Error(codes.InvalidArgument, "embedding_definition_version_id must be a UUID")
	}
	bindings := cloneFieldBindings(input.FieldBindings)
	for index := range bindings {
		if strings.TrimSpace(bindings[index].BindingID) == "" {
			bindings[index].BindingID = uuid.NewSHA1(definitionVersionNamespace, []byte(string(input.ID)+fmt.Sprintf("\x00binding\x00%d", index))).String()
		}
	}
	commandID := catalogCommandID("embedding_definition_version.create", input.IdempotencyKey)
	digest := catalogDigest(struct {
		Scope        DomainCatalogScope
		Definition   definition.ID
		ID           definition.VersionID
		TypeID       string
		Fingerprint  string
		ClaimID      string
		Mode         definition.GenerationMode
		Bindings     []definition.FieldBinding
		Managed      string
		Query        string
		Budget       string
		Parameters   map[string]catalogmodel.ParameterValue
		Precondition string
	}{input.Scope, input.DefinitionID, input.ID, input.EmbeddingTypeID, input.EmbeddingTypeFingerprint, input.EmbeddingTypeUsageClaimID, input.GenerationMode, bindings, strings.TrimSpace(input.ManagedGenerationProfileVersionID), strings.TrimSpace(input.QueryInferenceProfileVersionID), strings.TrimSpace(input.BudgetPolicyVersionID), cloneParameters(input.ResolvedParameters), input.DefinitionExpectedETag})
	err := m.mutateDomainCatalog(ctx, input.Scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		catalog := &value.Catalog
		parent, ok := catalog.EmbeddingDefinitions[input.DefinitionID]
		if !ok || !parent.DeleteTime.IsZero() {
			return status.Error(codes.NotFound, "embedding definition not found")
		}
		if input.DefinitionExpectedETag != "" && parent.ETag != input.DefinitionExpectedETag {
			return status.Error(codes.Aborted, "embedding definition etag precondition changed")
		}
		if _, ok := catalog.EmbeddingDefinitionVersions[input.ID]; ok {
			return status.Error(codes.AlreadyExists, "embedding definition version already exists")
		}
		resolvedFieldDependencies, err := resolveDefinitionBindingDependencies(*value, bindings)
		if err != nil {
			return err
		}
		versionNumber := uint64(1)
		for _, existing := range catalog.EmbeddingDefinitionVersions {
			if existing.DefinitionID == input.DefinitionID && existing.Version >= versionNumber {
				versionNumber = existing.Version + 1
			}
		}
		item := definition.Version{ID: input.ID, DefinitionID: input.DefinitionID, Version: versionNumber, SpaceID: strings.TrimSpace(input.Scope.SpaceID), DomainID: input.Scope.DomainID.String(), EmbeddingTypeID: strings.TrimSpace(input.EmbeddingTypeID), EmbeddingTypeFingerprint: strings.TrimSpace(input.EmbeddingTypeFingerprint), EmbeddingTypeUsageClaimID: strings.TrimSpace(input.EmbeddingTypeUsageClaimID), ClaimBindingState: catalogmodel.LocalClaimBound, GenerationMode: input.GenerationMode, FieldBindings: bindings, ManagedGenerationProfileVersionID: strings.TrimSpace(input.ManagedGenerationProfileVersionID), QueryInferenceProfileVersionID: strings.TrimSpace(input.QueryInferenceProfileVersionID), BudgetPolicyVersionID: strings.TrimSpace(input.BudgetPolicyVersionID), ResolvedParameters: cloneParameters(input.ResolvedParameters), Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady, CreateRevision: revision, UpdateRevision: revision, CreateTime: now, UpdateTime: now}
		item.ResolvedDependencies = append([]catalogmodel.ResolvedDependency{{Identity: catalogmodel.ResourceIdentity{ResourceType: "embedding_type", ResourceID: item.EmbeddingTypeID}, StructuralFingerprint: item.EmbeddingTypeFingerprint, DependencyKind: "embedding_type"}}, resolvedFieldDependencies...)
		item.StructuralFingerprint = definitionVersionFingerprint(item)
		item.ETag = definitionVersionETag(item)
		catalog.EmbeddingDefinitionVersions[item.ID] = item
		catalog.ClaimTombstones[item.EmbeddingTypeUsageClaimID] = catalogmodel.LocalClaimTombstone{UsageClaimID: item.EmbeddingTypeUsageClaimID, EmbeddingTypeID: item.EmbeddingTypeID, EmbeddingTypeFingerprint: item.EmbeddingTypeFingerprint, Root: catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: string(item.DefinitionID), VersionID: string(item.ID), SpaceID: item.SpaceID, DomainID: item.DomainID}, State: catalogmodel.LocalClaimBound, CreateTime: now, UpdateTime: now}
		return nil
	})
	if err != nil {
		return definition.Version{}, err
	}
	return m.GetEmbeddingDefinitionVersion(ctx, input.Scope, input.ID)
}

func (m *SchemaManager) GetEmbeddingDefinitionVersion(ctx context.Context, scope DomainCatalogScope, id definition.VersionID) (definition.Version, error) {
	value, err := m.domainCatalogSchema(ctx, scope)
	if err != nil {
		return definition.Version{}, err
	}
	item, ok := value.Catalog.EmbeddingDefinitionVersions[id]
	if !ok {
		return definition.Version{}, status.Error(codes.NotFound, "embedding definition version not found")
	}
	return cloneDefinitionVersion(item), nil
}

func (m *SchemaManager) ListEmbeddingDefinitionVersions(ctx context.Context, scope DomainCatalogScope, definitionID definition.ID) ([]definition.Version, error) {
	value, err := m.domainCatalogSchema(ctx, scope)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	items := make([]definition.Version, 0)
	for _, item := range value.Catalog.EmbeddingDefinitionVersions {
		if definitionID != "" && item.DefinitionID != definitionID {
			continue
		}
		items = append(items, cloneDefinitionVersion(item))
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].DefinitionID == items[j].DefinitionID {
			return items[i].Version < items[j].Version
		}
		return items[i].DefinitionID < items[j].DefinitionID
	})
	return items, nil
}

func (m *SchemaManager) ActivateEmbeddingDefinitionVersion(ctx context.Context, scope DomainCatalogScope, id definition.VersionID, expectedETag, idempotencyKey string) (definition.Definition, definition.Version, error) {
	commandID := catalogCommandID("embedding_definition_version.activate", idempotencyKey)
	digest := catalogDigest([]string{scope.SpaceID, scope.DomainID.String(), string(id), expectedETag})
	err := m.mutateDomainCatalog(ctx, scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		item, ok := value.Catalog.EmbeddingDefinitionVersions[id]
		if !ok {
			return status.Error(codes.NotFound, "embedding definition version not found")
		}
		if expectedETag != "" && item.ETag != expectedETag {
			return status.Error(codes.Aborted, "embedding definition version etag precondition changed")
		}
		if item.Lifecycle != catalogmodel.LifecycleActive || item.Readiness != catalogmodel.ReadinessReady || item.ClaimBindingState != catalogmodel.LocalClaimBound {
			return status.Error(codes.FailedPrecondition, "embedding definition version is not ready for activation")
		}
		parent, ok := value.Catalog.EmbeddingDefinitions[item.DefinitionID]
		if !ok || !parent.DeleteTime.IsZero() {
			return status.Error(codes.FailedPrecondition, "embedding definition is unavailable")
		}
		removeReverseDependencyTarget(value.Catalog.ReverseDependencies, "embedding_definition_version", string(item.DefinitionID))
		target := catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: string(item.DefinitionID), VersionID: string(item.ID), SpaceID: item.SpaceID, DomainID: item.DomainID}
		for _, binding := range item.FieldBindings {
			key := definitionBindingDependencyKey(binding.Source)
			value.Catalog.ReverseDependencies[key] = append(value.Catalog.ReverseDependencies[key], target)
		}
		parent.ActiveVersionID = item.ID
		parent.UpdateRevision = revision
		parent.UpdateTime = now
		parent.ETag = definitionETag(parent)
		value.Catalog.EmbeddingDefinitions[parent.ID] = parent
		_ = revision
		return nil
	})
	if err != nil {
		return definition.Definition{}, definition.Version{}, err
	}
	version, err := m.GetEmbeddingDefinitionVersion(ctx, scope, id)
	if err != nil {
		return definition.Definition{}, definition.Version{}, err
	}
	parent, err := m.GetEmbeddingDefinition(ctx, scope, version.DefinitionID)
	return parent, version, err
}

func (m *SchemaManager) SetEmbeddingDefinitionVersionLifecycle(ctx context.Context, scope DomainCatalogScope, id definition.VersionID, target catalogmodel.Lifecycle, expectedETag, idempotencyKey string) (definition.Version, error) {
	commandID := catalogCommandID("embedding_definition_version."+strings.ToLower(string(target)), idempotencyKey)
	digest := catalogDigest([]string{scope.SpaceID, scope.DomainID.String(), string(id), string(target), expectedETag})
	err := m.mutateDomainCatalog(ctx, scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		item, ok := value.Catalog.EmbeddingDefinitionVersions[id]
		if !ok {
			return status.Error(codes.NotFound, "embedding definition version not found")
		}
		if expectedETag != "" && item.ETag != expectedETag {
			return status.Error(codes.Aborted, "embedding definition version etag precondition changed")
		}
		if !validLifecycleTransition(item.Lifecycle, target) {
			return status.Errorf(codes.FailedPrecondition, "embedding definition version cannot transition from %s to %s", item.Lifecycle, target)
		}
		parent := value.Catalog.EmbeddingDefinitions[item.DefinitionID]
		if target == catalogmodel.LifecycleRetired && parent.ActiveVersionID == item.ID {
			removeReverseDependencyTarget(value.Catalog.ReverseDependencies, "embedding_definition_version", string(item.DefinitionID))
			parent.ActiveVersionID = ""
			parent.UpdateRevision = revision
			parent.UpdateTime = now
			parent.ETag = definitionETag(parent)
			value.Catalog.EmbeddingDefinitions[parent.ID] = parent
		}
		if target == catalogmodel.LifecycleRetired && hasCatalogUsage(value.Catalog.Usage, "embedding_definition_version", string(item.DefinitionID), string(item.ID)) {
			return status.Error(codes.FailedPrecondition, "embedding definition version is still in use")
		}
		item.Lifecycle = target
		item.UpdateRevision = revision
		item.UpdateTime = now
		item.ETag = definitionVersionETag(item)
		value.Catalog.EmbeddingDefinitionVersions[id] = item
		_ = revision
		return nil
	})
	if err != nil {
		return definition.Version{}, err
	}
	return m.GetEmbeddingDefinitionVersion(ctx, scope, id)
}

func (m *SchemaManager) DeleteEmbeddingDefinition(ctx context.Context, scope DomainCatalogScope, id definition.ID, expectedETag, idempotencyKey string) (definition.Definition, []catalogmodel.LocalClaimTombstone, error) {
	commandID := catalogCommandID("embedding_definition.delete", idempotencyKey)
	digest := catalogDigest([]string{scope.SpaceID, scope.DomainID.String(), string(id), expectedETag})
	err := m.mutateDomainCatalog(ctx, scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		item, ok := value.Catalog.EmbeddingDefinitions[id]
		if !ok {
			return status.Error(codes.NotFound, "embedding definition not found")
		}
		if expectedETag != "" && item.ETag != expectedETag {
			return status.Error(codes.Aborted, "embedding definition etag precondition changed")
		}
		if !item.DeleteTime.IsZero() {
			return nil
		}
		if item.ActiveVersionID != "" {
			return status.Error(codes.FailedPrecondition, "embedding definition active version must be cleared before deletion")
		}
		for versionID, version := range value.Catalog.EmbeddingDefinitionVersions {
			if version.DefinitionID != id {
				continue
			}
			if version.Lifecycle != catalogmodel.LifecycleRetired && version.Lifecycle != catalogmodel.LifecycleDeleted {
				return status.Error(codes.FailedPrecondition, "all embedding definition versions must be retired before deletion")
			}
			if hasCatalogUsage(value.Catalog.Usage, "embedding_definition_version", string(id), string(version.ID)) {
				return status.Error(codes.FailedPrecondition, "embedding definition version is still in use")
			}
			version.Lifecycle = catalogmodel.LifecycleDeleted
			version.ClaimBindingState = catalogmodel.LocalClaimDeleted
			version.UpdateRevision = revision
			version.UpdateTime = now
			version.ETag = definitionVersionETag(version)
			value.Catalog.EmbeddingDefinitionVersions[versionID] = version
			tombstone := value.Catalog.ClaimTombstones[version.EmbeddingTypeUsageClaimID]
			tombstone.State = catalogmodel.LocalClaimDeleted
			tombstone.UpdateTime = now
			value.Catalog.ClaimTombstones[version.EmbeddingTypeUsageClaimID] = tombstone
		}
		removeReverseDependencyTarget(value.Catalog.ReverseDependencies, "embedding_definition_version", string(id))
		item.DeleteTime = now
		item.UpdateRevision = revision
		item.UpdateTime = now
		item.ETag = definitionETag(item)
		value.Catalog.EmbeddingDefinitions[id] = item
		_ = revision
		return nil
	})
	if err != nil {
		return definition.Definition{}, nil, err
	}
	item, err := m.GetEmbeddingDefinition(ctx, scope, id)
	if err != nil {
		return definition.Definition{}, nil, err
	}
	value, err := m.domainCatalogSchema(ctx, scope)
	if err != nil {
		return definition.Definition{}, nil, err
	}
	var tombstones []catalogmodel.LocalClaimTombstone
	for _, tombstone := range value.Catalog.ClaimTombstones {
		if tombstone.Root.ResourceID == string(id) && tombstone.State == catalogmodel.LocalClaimDeleted {
			tombstones = append(tombstones, tombstone)
		}
	}
	sort.Slice(tombstones, func(i, j int) bool { return tombstones[i].UsageClaimID < tombstones[j].UsageClaimID })
	return item, tombstones, nil
}

func (m *SchemaManager) ClearEmbeddingDefinitionActiveVersion(ctx context.Context, scope DomainCatalogScope, id definition.ID, expectedETag, idempotencyKey string) (definition.Definition, error) {
	commandID := catalogCommandID("embedding_definition.clear_active", idempotencyKey)
	digest := catalogDigest([]string{scope.SpaceID, scope.DomainID.String(), string(id), expectedETag})
	err := m.mutateDomainCatalog(ctx, scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		item, ok := value.Catalog.EmbeddingDefinitions[id]
		if !ok {
			return status.Error(codes.NotFound, "embedding definition not found")
		}
		if expectedETag != "" && item.ETag != expectedETag {
			return status.Error(codes.Aborted, "embedding definition etag precondition changed")
		}
		item.ActiveVersionID = ""
		item.UpdateRevision = revision
		item.UpdateTime = now
		item.ETag = definitionETag(item)
		value.Catalog.EmbeddingDefinitions[id] = item
		_ = revision
		return nil
	})
	if err != nil {
		return definition.Definition{}, err
	}
	return m.GetEmbeddingDefinition(ctx, scope, id)
}

func (m *SchemaManager) GetEmbeddingDefinitionClaim(ctx context.Context, scope DomainCatalogScope, claimID string) (catalogmodel.LocalClaimTombstone, error) {
	if err := validateDomainCatalogScope(scope); err != nil {
		return catalogmodel.LocalClaimTombstone{}, err
	}
	claimID = strings.TrimSpace(claimID)
	if claimID == "" {
		return catalogmodel.LocalClaimTombstone{}, status.Error(codes.InvalidArgument, "usage claim id is required")
	}
	if err := m.EnsureLinearizableRead(ctx, scope.DomainID); err != nil {
		return catalogmodel.LocalClaimTombstone{}, err
	}
	value, _, _, err := m.readDomainSchemaState(ctx, scope.SpaceID, scope.DomainID)
	if errors.Is(err, schema.ErrNotFound) {
		return catalogmodel.LocalClaimTombstone{}, status.Error(codes.NotFound, "embedding definition usage claim root not found")
	}
	if err != nil {
		return catalogmodel.LocalClaimTombstone{}, err
	}
	if tombstone, ok := value.Catalog.ClaimTombstones[claimID]; ok {
		if tombstone.Root.SpaceID != strings.TrimSpace(scope.SpaceID) || tombstone.Root.DomainID != scope.DomainID.String() {
			return catalogmodel.LocalClaimTombstone{}, status.Error(codes.NotFound, "embedding definition usage claim root not found")
		}
		return tombstone, nil
	}
	for _, version := range value.Catalog.EmbeddingDefinitionVersions {
		if version.EmbeddingTypeUsageClaimID != claimID || version.SpaceID != strings.TrimSpace(scope.SpaceID) || version.DomainID != scope.DomainID.String() {
			continue
		}
		return catalogmodel.LocalClaimTombstone{UsageClaimID: claimID, EmbeddingTypeID: version.EmbeddingTypeID, EmbeddingTypeFingerprint: version.EmbeddingTypeFingerprint, Root: catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: string(version.DefinitionID), VersionID: string(version.ID), SpaceID: version.SpaceID, DomainID: version.DomainID}, State: version.ClaimBindingState, CreateTime: version.CreateTime, UpdateTime: version.UpdateTime}, nil
	}
	return catalogmodel.LocalClaimTombstone{}, status.Error(codes.NotFound, "embedding definition usage claim root not found")
}

func (m *SchemaManager) RecordAbandonedEmbeddingDefinitionClaim(ctx context.Context, scope DomainCatalogScope, tombstone catalogmodel.LocalClaimTombstone, idempotencyKey string) error {
	if strings.TrimSpace(tombstone.UsageClaimID) == "" || strings.TrimSpace(tombstone.EmbeddingTypeID) == "" || strings.TrimSpace(tombstone.EmbeddingTypeFingerprint) == "" {
		return status.Error(codes.InvalidArgument, "abandoned claim tombstone identities are required")
	}
	commandID := catalogCommandID("embedding_definition_claim.abandon", idempotencyKey)
	digest := catalogDigest(tombstone)
	return m.mutateDomainCatalog(ctx, scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		if existing, ok := value.Catalog.ClaimTombstones[tombstone.UsageClaimID]; ok && existing.State == catalogmodel.LocalClaimBound {
			return status.Error(codes.FailedPrecondition, "bound claim cannot be abandoned")
		}
		tombstone.State = catalogmodel.LocalClaimAbandoned
		if tombstone.CreateTime.IsZero() {
			tombstone.CreateTime = now
		}
		tombstone.UpdateTime = now
		value.Catalog.ClaimTombstones[tombstone.UsageClaimID] = tombstone
		_ = revision
		return nil
	})
}

func (m *SchemaManager) CatalogOwnerPartitionID(domainID graph.DomainID) string {
	if m.raftPartitionCount > 0 {
		if partitionID, err := schemaPartition(domainID, m.raftPartitionCount); err == nil {
			return fmt.Sprintf("space-partition-%d", partitionID)
		}
	}
	return "domain:" + domainID.String()
}

func (m *SchemaManager) ListEmbeddingDefinitionUsage(ctx context.Context, scope DomainCatalogScope, definitionID definition.ID, versionID definition.VersionID) ([]catalogmodel.UsageReference, error) {
	value, err := m.domainCatalogSchema(ctx, scope)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	return filterCatalogUsage(value.Catalog.Usage, "embedding_definition_version", string(definitionID), string(versionID)), nil
}

func (m *SchemaManager) CreateAnalyzer(ctx context.Context, input CreateAnalyzerInput) (analyzercatalog.Analyzer, error) {
	if err := validateDomainCatalogScope(input.Scope); err != nil {
		return analyzercatalog.Analyzer{}, err
	}
	input.Key = strings.TrimSpace(input.Key)
	input.DisplayName = strings.TrimSpace(input.DisplayName)
	if input.Key == "" || input.DisplayName == "" {
		return analyzercatalog.Analyzer{}, status.Error(codes.InvalidArgument, "analyzer key and display name are required")
	}
	if input.ID == "" {
		input.ID = analyzercatalog.ID(deterministicOrRandomID(analyzerNamespace, input.IdempotencyKey, input.Scope.DomainID.String()+"\x00"+input.Key))
	}
	if _, err := uuid.Parse(string(input.ID)); err != nil {
		return analyzercatalog.Analyzer{}, status.Error(codes.InvalidArgument, "analyzer_id must be a UUID")
	}
	commandID := catalogCommandID("analyzer.create", input.IdempotencyKey)
	digest := catalogDigest(struct {
		Scope       DomainCatalogScope
		ID          analyzercatalog.ID
		Key         string
		DisplayName string
		Description string
		Labels      map[string]string
		BuiltIn     bool
	}{input.Scope, input.ID, input.Key, input.DisplayName, strings.TrimSpace(input.Description), cloneStringMap(input.Labels), input.BuiltIn})
	err := m.mutateDomainCatalog(ctx, input.Scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		if _, ok := value.Catalog.Analyzers[input.ID]; ok {
			return status.Error(codes.AlreadyExists, "analyzer already exists")
		}
		for _, existing := range value.Catalog.Analyzers {
			if existing.DeleteTime.IsZero() && normalizeCatalogKey(existing.Key) == normalizeCatalogKey(input.Key) {
				return status.Error(codes.AlreadyExists, "analyzer key already exists")
			}
		}
		item := analyzercatalog.Analyzer{ID: input.ID, SpaceID: strings.TrimSpace(input.Scope.SpaceID), DomainID: input.Scope.DomainID.String(), Key: input.Key, DisplayName: input.DisplayName, Description: strings.TrimSpace(input.Description), BuiltIn: input.BuiltIn, Labels: cloneStringMap(input.Labels), CreateRevision: revision, UpdateRevision: revision, CreateTime: now, UpdateTime: now}
		item.ETag = analyzerETag(item)
		value.Catalog.Analyzers[item.ID] = item
		_ = revision
		return nil
	})
	if err != nil {
		return analyzercatalog.Analyzer{}, err
	}
	return m.GetAnalyzer(ctx, input.Scope, input.ID)
}

func (m *SchemaManager) GetAnalyzer(ctx context.Context, scope DomainCatalogScope, id analyzercatalog.ID) (analyzercatalog.Analyzer, error) {
	value, err := m.domainCatalogSchema(ctx, scope)
	if err != nil {
		return analyzercatalog.Analyzer{}, err
	}
	item, ok := value.Catalog.Analyzers[id]
	if !ok {
		return analyzercatalog.Analyzer{}, status.Error(codes.NotFound, "analyzer not found")
	}
	return cloneAnalyzer(item), nil
}

func (m *SchemaManager) ListAnalyzers(ctx context.Context, scope DomainCatalogScope, includeDeleted bool) ([]analyzercatalog.Analyzer, error) {
	value, err := m.domainCatalogSchema(ctx, scope)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	items := make([]analyzercatalog.Analyzer, 0, len(value.Catalog.Analyzers))
	for _, item := range value.Catalog.Analyzers {
		if !includeDeleted && !item.DeleteTime.IsZero() {
			continue
		}
		items = append(items, cloneAnalyzer(item))
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return items, nil
}

func ValidateAnalyzerVersionInput(input CreateAnalyzerVersionInput) error {
	if err := validateDomainCatalogScope(input.Scope); err != nil {
		return err
	}
	if input.AnalyzerID == "" {
		return status.Error(codes.InvalidArgument, "analyzer_id is required")
	}
	if err := validateAnalyzerPipeline(input.IndexPipeline, "index_pipeline"); err != nil {
		return err
	}
	if err := validateAnalyzerPipeline(input.SearchPipeline, "search_pipeline"); err != nil {
		return err
	}
	return nil
}

func (m *SchemaManager) CreateAnalyzerVersion(ctx context.Context, input CreateAnalyzerVersionInput) (analyzercatalog.Version, error) {
	if err := ValidateAnalyzerVersionInput(input); err != nil {
		return analyzercatalog.Version{}, err
	}
	if input.ID == "" {
		input.ID = analyzercatalog.VersionID(deterministicOrRandomID(analyzerVersionNamespace, input.IdempotencyKey, string(input.AnalyzerID)+"\x00version"))
	}
	if _, err := uuid.Parse(string(input.ID)); err != nil {
		return analyzercatalog.Version{}, status.Error(codes.InvalidArgument, "analyzer_version_id must be a UUID")
	}
	indexPipeline := cloneAnalyzerPipeline(input.IndexPipeline)
	searchPipeline := cloneAnalyzerPipeline(input.SearchPipeline)
	normalizeAnalyzerComponentIDs(input.ID, &indexPipeline, "index")
	normalizeAnalyzerComponentIDs(input.ID, &searchPipeline, "search")
	commandID := catalogCommandID("analyzer_version.create", input.IdempotencyKey)
	digest := catalogDigest(struct {
		Scope        DomainCatalogScope
		Analyzer     analyzercatalog.ID
		ID           analyzercatalog.VersionID
		Index        analyzercatalog.Pipeline
		Search       analyzercatalog.Pipeline
		Precondition string
	}{input.Scope, input.AnalyzerID, input.ID, indexPipeline, searchPipeline, input.AnalyzerExpectedETag})
	err := m.mutateDomainCatalog(ctx, input.Scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		parent, ok := value.Catalog.Analyzers[input.AnalyzerID]
		if !ok || !parent.DeleteTime.IsZero() {
			return status.Error(codes.NotFound, "analyzer not found")
		}
		if input.AnalyzerExpectedETag != "" && parent.ETag != input.AnalyzerExpectedETag {
			return status.Error(codes.Aborted, "analyzer etag precondition changed")
		}
		if _, ok := value.Catalog.AnalyzerVersions[input.ID]; ok {
			return status.Error(codes.AlreadyExists, "analyzer version already exists")
		}
		versionNumber := uint64(1)
		for _, existing := range value.Catalog.AnalyzerVersions {
			if existing.AnalyzerID == input.AnalyzerID && existing.Version >= versionNumber {
				versionNumber = existing.Version + 1
			}
		}
		item := analyzercatalog.Version{ID: input.ID, AnalyzerID: input.AnalyzerID, Version: versionNumber, SpaceID: strings.TrimSpace(input.Scope.SpaceID), DomainID: input.Scope.DomainID.String(), IndexPipeline: indexPipeline, SearchPipeline: searchPipeline, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady, CreateRevision: revision, UpdateRevision: revision, CreateTime: now, UpdateTime: now}
		item.StructuralFingerprint = analyzerVersionFingerprint(item)
		item.ETag = analyzerVersionETag(item)
		value.Catalog.AnalyzerVersions[item.ID] = item
		return nil
	})
	if err != nil {
		return analyzercatalog.Version{}, err
	}
	return m.GetAnalyzerVersion(ctx, input.Scope, input.ID)
}

func (m *SchemaManager) GetAnalyzerVersion(ctx context.Context, scope DomainCatalogScope, id analyzercatalog.VersionID) (analyzercatalog.Version, error) {
	value, err := m.domainCatalogSchema(ctx, scope)
	if err != nil {
		return analyzercatalog.Version{}, err
	}
	item, ok := value.Catalog.AnalyzerVersions[id]
	if !ok {
		return analyzercatalog.Version{}, status.Error(codes.NotFound, "analyzer version not found")
	}
	return cloneAnalyzerVersion(item), nil
}

func (m *SchemaManager) ListAnalyzerVersions(ctx context.Context, scope DomainCatalogScope, analyzerID analyzercatalog.ID) ([]analyzercatalog.Version, error) {
	value, err := m.domainCatalogSchema(ctx, scope)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	items := make([]analyzercatalog.Version, 0)
	for _, item := range value.Catalog.AnalyzerVersions {
		if analyzerID != "" && item.AnalyzerID != analyzerID {
			continue
		}
		items = append(items, cloneAnalyzerVersion(item))
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].AnalyzerID == items[j].AnalyzerID {
			return items[i].Version < items[j].Version
		}
		return items[i].AnalyzerID < items[j].AnalyzerID
	})
	return items, nil
}

func (m *SchemaManager) ActivateAnalyzerVersion(ctx context.Context, scope DomainCatalogScope, id analyzercatalog.VersionID, expectedETag, idempotencyKey string) (analyzercatalog.Analyzer, analyzercatalog.Version, error) {
	commandID := catalogCommandID("analyzer_version.activate", idempotencyKey)
	digest := catalogDigest([]string{scope.SpaceID, scope.DomainID.String(), string(id), expectedETag})
	err := m.mutateDomainCatalog(ctx, scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		item, ok := value.Catalog.AnalyzerVersions[id]
		if !ok {
			return status.Error(codes.NotFound, "analyzer version not found")
		}
		if expectedETag != "" && item.ETag != expectedETag {
			return status.Error(codes.Aborted, "analyzer version etag precondition changed")
		}
		if item.Lifecycle != catalogmodel.LifecycleActive || item.Readiness != catalogmodel.ReadinessReady {
			return status.Error(codes.FailedPrecondition, "analyzer version is not ready for activation")
		}
		parent, ok := value.Catalog.Analyzers[item.AnalyzerID]
		if !ok || !parent.DeleteTime.IsZero() {
			return status.Error(codes.FailedPrecondition, "analyzer is unavailable")
		}
		parent.ActiveVersionID = item.ID
		parent.UpdateRevision = revision
		parent.UpdateTime = now
		parent.ETag = analyzerETag(parent)
		value.Catalog.Analyzers[parent.ID] = parent
		_ = revision
		return nil
	})
	if err != nil {
		return analyzercatalog.Analyzer{}, analyzercatalog.Version{}, err
	}
	version, err := m.GetAnalyzerVersion(ctx, scope, id)
	if err != nil {
		return analyzercatalog.Analyzer{}, analyzercatalog.Version{}, err
	}
	parent, err := m.GetAnalyzer(ctx, scope, version.AnalyzerID)
	return parent, version, err
}

func (m *SchemaManager) SetAnalyzerVersionLifecycle(ctx context.Context, scope DomainCatalogScope, id analyzercatalog.VersionID, target catalogmodel.Lifecycle, expectedETag, idempotencyKey string) (analyzercatalog.Version, error) {
	commandID := catalogCommandID("analyzer_version."+strings.ToLower(string(target)), idempotencyKey)
	digest := catalogDigest([]string{scope.SpaceID, scope.DomainID.String(), string(id), string(target), expectedETag})
	err := m.mutateDomainCatalog(ctx, scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		item, ok := value.Catalog.AnalyzerVersions[id]
		if !ok {
			return status.Error(codes.NotFound, "analyzer version not found")
		}
		if expectedETag != "" && item.ETag != expectedETag {
			return status.Error(codes.Aborted, "analyzer version etag precondition changed")
		}
		if !validLifecycleTransition(item.Lifecycle, target) {
			return status.Errorf(codes.FailedPrecondition, "analyzer version cannot transition from %s to %s", item.Lifecycle, target)
		}
		parent := value.Catalog.Analyzers[item.AnalyzerID]
		if target == catalogmodel.LifecycleRetired && parent.ActiveVersionID == item.ID {
			parent.ActiveVersionID = ""
			parent.UpdateRevision = revision
			parent.UpdateTime = now
			parent.ETag = analyzerETag(parent)
			value.Catalog.Analyzers[parent.ID] = parent
		}
		if target == catalogmodel.LifecycleRetired && hasCatalogUsage(value.Catalog.Usage, "analyzer_version", string(item.AnalyzerID), string(item.ID)) {
			return status.Error(codes.FailedPrecondition, "analyzer version is still in use")
		}
		item.Lifecycle = target
		item.UpdateRevision = revision
		item.UpdateTime = now
		item.ETag = analyzerVersionETag(item)
		value.Catalog.AnalyzerVersions[id] = item
		_ = revision
		return nil
	})
	if err != nil {
		return analyzercatalog.Version{}, err
	}
	return m.GetAnalyzerVersion(ctx, scope, id)
}

func (m *SchemaManager) DeleteAnalyzer(ctx context.Context, scope DomainCatalogScope, id analyzercatalog.ID, expectedETag, idempotencyKey string) (analyzercatalog.Analyzer, error) {
	commandID := catalogCommandID("analyzer.delete", idempotencyKey)
	digest := catalogDigest([]string{scope.SpaceID, scope.DomainID.String(), string(id), expectedETag})
	err := m.mutateDomainCatalog(ctx, scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		item, ok := value.Catalog.Analyzers[id]
		if !ok {
			return status.Error(codes.NotFound, "analyzer not found")
		}
		if expectedETag != "" && item.ETag != expectedETag {
			return status.Error(codes.Aborted, "analyzer etag precondition changed")
		}
		if item.BuiltIn {
			return status.Error(codes.FailedPrecondition, "built-in analyzers cannot be deleted")
		}
		if !item.DeleteTime.IsZero() {
			return nil
		}
		if item.ActiveVersionID != "" {
			return status.Error(codes.FailedPrecondition, "analyzer active version must be cleared before deletion")
		}
		for versionID, version := range value.Catalog.AnalyzerVersions {
			if version.AnalyzerID != id {
				continue
			}
			if version.Lifecycle != catalogmodel.LifecycleRetired && version.Lifecycle != catalogmodel.LifecycleDeleted {
				return status.Error(codes.FailedPrecondition, "all analyzer versions must be retired before deletion")
			}
			if hasCatalogUsage(value.Catalog.Usage, "analyzer_version", string(id), string(version.ID)) {
				return status.Error(codes.FailedPrecondition, "analyzer version is still in use")
			}
			version.Lifecycle = catalogmodel.LifecycleDeleted
			version.UpdateRevision = revision
			version.UpdateTime = now
			version.ETag = analyzerVersionETag(version)
			value.Catalog.AnalyzerVersions[versionID] = version
		}
		item.DeleteTime = now
		item.UpdateRevision = revision
		item.UpdateTime = now
		item.ETag = analyzerETag(item)
		value.Catalog.Analyzers[id] = item
		_ = revision
		return nil
	})
	if err != nil {
		return analyzercatalog.Analyzer{}, err
	}
	return m.GetAnalyzer(ctx, scope, id)
}

func (m *SchemaManager) ClearAnalyzerActiveVersion(ctx context.Context, scope DomainCatalogScope, id analyzercatalog.ID, expectedETag, idempotencyKey string) (analyzercatalog.Analyzer, error) {
	commandID := catalogCommandID("analyzer.clear_active", idempotencyKey)
	digest := catalogDigest([]string{scope.SpaceID, scope.DomainID.String(), string(id), expectedETag})
	err := m.mutateDomainCatalog(ctx, scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		item, ok := value.Catalog.Analyzers[id]
		if !ok {
			return status.Error(codes.NotFound, "analyzer not found")
		}
		if expectedETag != "" && item.ETag != expectedETag {
			return status.Error(codes.Aborted, "analyzer etag precondition changed")
		}
		item.ActiveVersionID = ""
		item.UpdateRevision = revision
		item.UpdateTime = now
		item.ETag = analyzerETag(item)
		value.Catalog.Analyzers[id] = item
		_ = revision
		return nil
	})
	if err != nil {
		return analyzercatalog.Analyzer{}, err
	}
	return m.GetAnalyzer(ctx, scope, id)
}

func (m *SchemaManager) ListAnalyzerUsage(ctx context.Context, scope DomainCatalogScope, analyzerID analyzercatalog.ID, versionID analyzercatalog.VersionID) ([]catalogmodel.UsageReference, error) {
	value, err := m.domainCatalogSchema(ctx, scope)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	return filterCatalogUsage(value.Catalog.Usage, "analyzer_version", string(analyzerID), string(versionID)), nil
}

func (m *SchemaManager) SeedAnalyzerBuiltins(ctx context.Context, scope DomainCatalogScope) error {
	builtins := []struct {
		key      string
		display  string
		pipeline analyzercatalog.Pipeline
	}{
		{"standard", "Standard", standardAnalyzerPipeline("standard")},
		{"keyword", "Keyword", standardAnalyzerPipeline("keyword")},
		{"english", "English", languageAnalyzerPipeline("english")},
		{"french", "French", languageAnalyzerPipeline("french")},
		{"technical", "Technical", standardAnalyzerPipeline("technical")},
	}
	for _, builtin := range builtins {
		key := "myceldb." + builtin.key + ".v1"
		id := analyzercatalog.ID(uuid.NewSHA1(analyzerNamespace, []byte(scope.DomainID.String()+"\x00"+key)).String())
		item, err := m.CreateAnalyzer(ctx, CreateAnalyzerInput{Scope: scope, ID: id, Key: key, DisplayName: builtin.display, BuiltIn: true, Labels: map[string]string{"myceldb.io/seed": "analyzer-catalog-v1"}, IdempotencyKey: "seed:" + scope.DomainID.String() + ":" + key})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			return err
		}
		if err != nil {
			item, err = m.GetAnalyzer(ctx, scope, id)
			if err != nil {
				return err
			}
		}
		versionID := analyzercatalog.VersionID(uuid.NewSHA1(analyzerVersionNamespace, []byte(string(id)+"\x00v1")).String())
		version, err := m.CreateAnalyzerVersion(ctx, CreateAnalyzerVersionInput{Scope: scope, AnalyzerID: id, ID: versionID, IndexPipeline: builtin.pipeline, SearchPipeline: builtin.pipeline, AnalyzerExpectedETag: item.ETag, IdempotencyKey: "seed-version:" + scope.DomainID.String() + ":" + key})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			return err
		}
		if err != nil {
			version, err = m.GetAnalyzerVersion(ctx, scope, versionID)
			if err != nil {
				return err
			}
		}
		if item.ActiveVersionID == "" {
			if _, _, err := m.ActivateAnalyzerVersion(ctx, scope, version.ID, version.ETag, "seed-activate:"+scope.DomainID.String()+":"+key); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *SchemaManager) mutateDomainCatalog(ctx context.Context, scope DomainCatalogScope, commandID, digest string, mutate func(*schema.DomainSchema, uint64, time.Time) error) error {
	if err := validateDomainCatalogScope(scope); err != nil {
		return err
	}
	m.catalogMu.Lock()
	defer m.catalogMu.Unlock()
	value, domainRevision, _, err := m.readDomainSchemaState(ctx, scope.SpaceID, scope.DomainID)
	var previous *schema.DomainSchema
	if err != nil {
		if !errors.Is(err, schema.ErrNotFound) {
			return err
		}
		value = schema.DomainSchema{DomainID: scope.DomainID, Mode: schema.SchemaModePermissive}
	} else {
		cloned := value
		previous = &cloned
	}
	value = value.Normalize()
	if prior, ok := value.Catalog.Idempotency[commandID]; ok {
		if prior != digest {
			return status.Error(codes.AlreadyExists, "catalog idempotency key was reused with different input")
		}
		return nil
	}
	expectedCatalogRevision := value.Catalog.Revision
	nextRevision := expectedCatalogRevision + 1
	if m.domainAuthority != nil {
		nextRevision = domainRevision + 1
	}
	now := m.now()
	if err := mutate(&value, nextRevision, now); err != nil {
		return err
	}
	value.Catalog.Revision = nextRevision
	value.Catalog.Idempotency[commandID] = digest
	value.ID = uuid.New()
	if value.CreatedAt.IsZero() {
		value.CreatedAt = now
	}
	value.UpdatedAt = now
	value, err = schemacompile.AssignStableIDs(value, previous)
	if err != nil {
		return err
	}
	compiled, err := schemacompile.Compile(value)
	if err != nil {
		return err
	}
	_, err = m.commitDomainSchemaExpectedAt(ctx, scope.SpaceID, compiled.Schema, &expectedCatalogRevision, domainRevision, "domain-catalog:"+commandID)
	return err
}

func (m *SchemaManager) domainCatalogSchema(ctx context.Context, scope DomainCatalogScope) (schema.DomainSchema, error) {
	if err := validateDomainCatalogScope(scope); err != nil {
		return schema.DomainSchema{}, err
	}
	if err := m.EnsureLinearizableRead(ctx, scope.DomainID); err != nil {
		return schema.DomainSchema{}, err
	}
	value, _, _, err := m.readDomainSchemaState(ctx, scope.SpaceID, scope.DomainID)
	if err != nil {
		if errors.Is(err, schema.ErrNotFound) {
			return schema.DomainSchema{}, status.Error(codes.NotFound, "domain catalog not found")
		}
		return schema.DomainSchema{}, err
	}
	return value.Normalize(), nil
}

func validateDomainCatalogScope(scope DomainCatalogScope) error {
	if scope.DomainID == uuid.Nil || strings.TrimSpace(scope.SpaceID) == "" {
		return status.Error(codes.InvalidArgument, "resource scope space_id and domain_id are required")
	}
	if _, err := uuid.Parse(strings.TrimSpace(scope.SpaceID)); err != nil {
		return status.Error(codes.InvalidArgument, "resource scope space_id must be a UUID")
	}
	return nil
}

func resolveDefinitionBindingDependencies(value schema.DomainSchema, bindings []definition.FieldBinding) ([]catalogmodel.ResolvedDependency, error) {
	dependencies := make([]catalogmodel.ResolvedDependency, 0, len(bindings))
	for index, binding := range bindings {
		if binding.Source.ValueKind == definition.SourceDynamicPath {
			dependencies = append(dependencies, catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "dynamic_schema_path", ResourceID: binding.Source.DynamicPath, VersionID: binding.Source.Subpath, DomainID: value.DomainID.String()}, StructuralFingerprint: catalogDigest(binding.Source), DependencyKind: "source_field"})
			continue
		}
		entityID, err := uuid.Parse(binding.Source.EntityTypeID)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "field binding %d entity_type_id must be a UUID", index)
		}
		fieldID, err := uuid.Parse(binding.Source.FieldID)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "field binding %d field_id must be a UUID", index)
		}
		var fields []schema.FieldSpec
		switch binding.Source.ValueKind {
		case definition.SourceNodeProperty:
			for _, entity := range value.NodeTypes {
				if entity.ID == entityID {
					fields = entity.Properties
					break
				}
			}
		case definition.SourceEdgeProperty, definition.SourceEdgePayload, definition.SourceEdgeMeta:
			for _, entity := range value.EdgeTypes {
				if entity.ID != entityID {
					continue
				}
				switch binding.Source.ValueKind {
				case definition.SourceEdgeProperty:
					fields = entity.Properties
				case definition.SourceEdgePayload:
					fields = entity.Payload
				case definition.SourceEdgeMeta:
					fields = entity.Meta
				}
				break
			}
		}
		var matched *schema.FieldSpec
		for fieldIndex := range fields {
			if fields[fieldIndex].ID == fieldID {
				matched = &fields[fieldIndex]
				break
			}
		}
		if matched == nil {
			return nil, status.Errorf(codes.FailedPrecondition, "field binding %d does not resolve to a declared stable field", index)
		}
		sourceField := *matched
		sourceField.AnalyzerVersionID = ""
		sourceField.PromotedDynamicPath = ""
		sourceField.PromotionBackfill = false
		sourceField.Embedding = nil
		fingerprint := catalogDigest(struct {
			EntityID uuid.UUID
			Field    schema.FieldSpec
		}{entityID, sourceField})
		dependencies = append(dependencies, catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "schema_field", ResourceID: entityID.String(), VersionID: fieldID.String(), DomainID: value.DomainID.String()}, StructuralFingerprint: fingerprint, DependencyKind: "source_field"})
	}
	return dependencies, nil
}

func definitionBindingDependencyKey(source definition.SourceSelector) string {
	if source.ValueKind == definition.SourceDynamicPath {
		return "dynamic:" + strings.TrimSpace(source.DynamicPath) + ":" + strings.TrimSpace(source.Subpath)
	}
	return strings.Join([]string{string(source.ValueKind), strings.TrimSpace(source.EntityTypeID), strings.TrimSpace(source.FieldID), strings.TrimSpace(source.Subpath)}, ":")
}

func removeReverseDependencyTarget(index map[string][]catalogmodel.ResourceIdentity, resourceType, resourceID string) {
	for key, identities := range index {
		filtered := identities[:0]
		for _, identity := range identities {
			if identity.ResourceType == resourceType && identity.ResourceID == resourceID {
				continue
			}
			filtered = append(filtered, identity)
		}
		if len(filtered) == 0 {
			delete(index, key)
		} else {
			index[key] = filtered
		}
	}
}

func validLifecycleTransition(current, target catalogmodel.Lifecycle) bool {
	switch {
	case current == catalogmodel.LifecycleActive && target == catalogmodel.LifecycleDeprecated:
		return true
	case current == catalogmodel.LifecycleDeprecated && target == catalogmodel.LifecycleActive:
		return true
	case current == catalogmodel.LifecycleDeprecated && target == catalogmodel.LifecycleRetired:
		return true
	default:
		return false
	}
}

func validateAnalyzerPipeline(pipeline analyzercatalog.Pipeline, path string) error {
	if pipeline.Tokenizer.Implementation == "" || pipeline.Tokenizer.Kind != analyzercatalog.ComponentTokenizer {
		return status.Errorf(codes.InvalidArgument, "%s tokenizer is required", path)
	}
	if !supportedAnalyzerImplementation(pipeline.Tokenizer.Kind, pipeline.Tokenizer.Implementation) {
		return status.Errorf(codes.InvalidArgument, "%s tokenizer implementation %q is unsupported", path, pipeline.Tokenizer.Implementation)
	}
	seen := map[string]bool{}
	validate := func(component analyzercatalog.Component, expected analyzercatalog.ComponentKind, componentPath string) error {
		if component.Kind != expected || strings.TrimSpace(component.Implementation) == "" {
			return status.Errorf(codes.InvalidArgument, "%s has invalid component kind or implementation", componentPath)
		}
		if !supportedAnalyzerImplementation(component.Kind, component.Implementation) {
			return status.Errorf(codes.InvalidArgument, "%s implementation %q is unsupported", componentPath, component.Implementation)
		}
		if component.ComponentID != "" {
			if seen[component.ComponentID] {
				return status.Errorf(codes.InvalidArgument, "%s component_id is duplicated", componentPath)
			}
			seen[component.ComponentID] = true
		}
		return nil
	}
	for index, component := range pipeline.CharacterFilters {
		if err := validate(component, analyzercatalog.ComponentCharacterFilter, fmt.Sprintf("%s.character_filters[%d]", path, index)); err != nil {
			return err
		}
	}
	if err := validate(pipeline.Tokenizer, analyzercatalog.ComponentTokenizer, path+".tokenizer"); err != nil {
		return err
	}
	for index, component := range pipeline.TokenFilters {
		if err := validate(component, analyzercatalog.ComponentTokenFilter, fmt.Sprintf("%s.token_filters[%d]", path, index)); err != nil {
			return err
		}
	}
	if pipeline.EmitOffsets && strings.TrimSpace(pipeline.OffsetUnit) != "UTF8_BYTES" {
		return status.Errorf(codes.InvalidArgument, "%s offset_unit must be UTF8_BYTES when offsets are enabled", path)
	}
	return nil
}

func supportedAnalyzerImplementation(kind analyzercatalog.ComponentKind, implementation string) bool {
	implementation = strings.ToLower(strings.TrimSpace(implementation))
	switch kind {
	case analyzercatalog.ComponentCharacterFilter:
		return implementation == "html_strip" || implementation == "mapping"
	case analyzercatalog.ComponentTokenizer:
		return implementation == "standard" || implementation == "keyword" || implementation == "technical"
	case analyzercatalog.ComponentTokenFilter:
		return implementation == "lowercase" || implementation == "stop" || implementation == "stemmer" || implementation == "asciifolding"
	default:
		return false
	}
}

func normalizeAnalyzerComponentIDs(versionID analyzercatalog.VersionID, pipeline *analyzercatalog.Pipeline, prefix string) {
	for index := range pipeline.CharacterFilters {
		if pipeline.CharacterFilters[index].ComponentID == "" {
			pipeline.CharacterFilters[index].ComponentID = uuid.NewSHA1(analyzerVersionNamespace, []byte(fmt.Sprintf("%s\x00%s\x00char\x00%d", versionID, prefix, index))).String()
		}
	}
	if pipeline.Tokenizer.ComponentID == "" {
		pipeline.Tokenizer.ComponentID = uuid.NewSHA1(analyzerVersionNamespace, []byte(fmt.Sprintf("%s\x00%s\x00tokenizer", versionID, prefix))).String()
	}
	for index := range pipeline.TokenFilters {
		if pipeline.TokenFilters[index].ComponentID == "" {
			pipeline.TokenFilters[index].ComponentID = uuid.NewSHA1(analyzerVersionNamespace, []byte(fmt.Sprintf("%s\x00%s\x00filter\x00%d", versionID, prefix, index))).String()
		}
	}
}

func standardAnalyzerPipeline(tokenizer string) analyzercatalog.Pipeline {
	return analyzercatalog.Pipeline{Tokenizer: analyzercatalog.Component{Kind: analyzercatalog.ComponentTokenizer, Implementation: tokenizer}, TokenFilters: []analyzercatalog.Component{{Kind: analyzercatalog.ComponentTokenFilter, Implementation: "lowercase"}}, EmitPositions: true, EmitOffsets: true, OffsetUnit: "UTF8_BYTES"}
}

func languageAnalyzerPipeline(language string) analyzercatalog.Pipeline {
	return analyzercatalog.Pipeline{Tokenizer: analyzercatalog.Component{Kind: analyzercatalog.ComponentTokenizer, Implementation: "standard"}, TokenFilters: []analyzercatalog.Component{{Kind: analyzercatalog.ComponentTokenFilter, Implementation: "lowercase"}, {Kind: analyzercatalog.ComponentTokenFilter, Implementation: "stop", Parameters: map[string]catalogmodel.ParameterValue{"language": {Kind: catalogmodel.ParameterString, String: language}}}, {Kind: analyzercatalog.ComponentTokenFilter, Implementation: "stemmer", Parameters: map[string]catalogmodel.ParameterValue{"language": {Kind: catalogmodel.ParameterString, String: language}}}}, EmitPositions: true, EmitOffsets: true, OffsetUnit: "UTF8_BYTES"}
}

func deterministicOrRandomID(namespace uuid.UUID, idempotencyKey, fallback string) string {
	if value := strings.TrimSpace(idempotencyKey); value != "" {
		return uuid.NewSHA1(namespace, []byte(value)).String()
	}
	if strings.TrimSpace(fallback) != "" {
		return uuid.NewSHA1(namespace, []byte(fallback+"\x00"+uuid.NewString())).String()
	}
	return uuid.NewString()
}

func catalogCommandID(kind, idempotencyKey string) string {
	if key := strings.TrimSpace(idempotencyKey); key != "" {
		return kind + ":" + key
	}
	return kind + ":" + uuid.NewString()
}

func catalogDigest(value any) string {
	raw, _ := json.Marshal(value)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func definitionETag(item definition.Definition) string {
	copy := cloneDefinition(item)
	copy.ETag = ""
	return catalogDigest(copy)
}

func definitionVersionFingerprint(item definition.Version) string {
	return catalogDigest(struct {
		DefinitionID                      definition.ID
		EmbeddingTypeID                   string
		EmbeddingTypeFingerprint          string
		GenerationMode                    definition.GenerationMode
		FieldBindings                     []definition.FieldBinding
		ManagedGenerationProfileVersionID string
		QueryInferenceProfileVersionID    string
		BudgetPolicyVersionID             string
		ResolvedDependencies              []catalogmodel.ResolvedDependency
		ResolvedParameters                map[string]catalogmodel.ParameterValue
	}{item.DefinitionID, item.EmbeddingTypeID, item.EmbeddingTypeFingerprint, item.GenerationMode, item.FieldBindings, item.ManagedGenerationProfileVersionID, item.QueryInferenceProfileVersionID, item.BudgetPolicyVersionID, item.ResolvedDependencies, item.ResolvedParameters})
}

func definitionVersionETag(item definition.Version) string {
	copy := cloneDefinitionVersion(item)
	copy.ETag = ""
	return catalogDigest(copy)
}

func analyzerETag(item analyzercatalog.Analyzer) string {
	copy := cloneAnalyzer(item)
	copy.ETag = ""
	return catalogDigest(copy)
}

func analyzerVersionFingerprint(item analyzercatalog.Version) string {
	return catalogDigest(struct {
		AnalyzerID     analyzercatalog.ID
		IndexPipeline  analyzercatalog.Pipeline
		SearchPipeline analyzercatalog.Pipeline
	}{item.AnalyzerID, item.IndexPipeline, item.SearchPipeline})
}

func analyzerVersionETag(item analyzercatalog.Version) string {
	copy := cloneAnalyzerVersion(item)
	copy.ETag = ""
	return catalogDigest(copy)
}

func cloneDefinition(item definition.Definition) definition.Definition {
	item.Labels = cloneStringMap(item.Labels)
	return item
}

func cloneDefinitionVersion(item definition.Version) definition.Version {
	item.FieldBindings = cloneFieldBindings(item.FieldBindings)
	item.ResolvedDependencies = append([]catalogmodel.ResolvedDependency(nil), item.ResolvedDependencies...)
	item.ResolvedParameters = cloneParameters(item.ResolvedParameters)
	item.Diagnostics = append([]catalogmodel.ValidationDiagnostic(nil), item.Diagnostics...)
	return item
}

func cloneAnalyzer(item analyzercatalog.Analyzer) analyzercatalog.Analyzer {
	item.Labels = cloneStringMap(item.Labels)
	return item
}

func cloneAnalyzerVersion(item analyzercatalog.Version) analyzercatalog.Version {
	item.IndexPipeline = cloneAnalyzerPipeline(item.IndexPipeline)
	item.SearchPipeline = cloneAnalyzerPipeline(item.SearchPipeline)
	item.ResolvedDependencies = append([]catalogmodel.ResolvedDependency(nil), item.ResolvedDependencies...)
	item.Diagnostics = append([]catalogmodel.ValidationDiagnostic(nil), item.Diagnostics...)
	return item
}

func cloneFieldBindings(input []definition.FieldBinding) []definition.FieldBinding {
	return append([]definition.FieldBinding(nil), input...)
}

func cloneAnalyzerPipeline(input analyzercatalog.Pipeline) analyzercatalog.Pipeline {
	out := input
	out.CharacterFilters = append([]analyzercatalog.Component(nil), input.CharacterFilters...)
	out.TokenFilters = append([]analyzercatalog.Component(nil), input.TokenFilters...)
	for index := range out.CharacterFilters {
		out.CharacterFilters[index].Parameters = cloneParameters(out.CharacterFilters[index].Parameters)
	}
	out.Tokenizer.Parameters = cloneParameters(out.Tokenizer.Parameters)
	for index := range out.TokenFilters {
		out.TokenFilters[index].Parameters = cloneParameters(out.TokenFilters[index].Parameters)
	}
	return out
}

func cloneParameters(input map[string]catalogmodel.ParameterValue) map[string]catalogmodel.ParameterValue {
	if len(input) == 0 {
		return nil
	}
	out := make(map[string]catalogmodel.ParameterValue, len(input))
	for key, value := range input {
		value.StringList = append([]string(nil), value.StringList...)
		out[strings.TrimSpace(key)] = value
	}
	return out
}

func cloneStringMap(input map[string]string) map[string]string {
	if len(input) == 0 {
		return nil
	}
	out := make(map[string]string, len(input))
	for key, value := range input {
		out[strings.TrimSpace(key)] = strings.TrimSpace(value)
	}
	return out
}

func normalizeCatalogKey(value string) string { return strings.ToLower(strings.TrimSpace(value)) }

func hasCatalogUsage(usage []catalogmodel.UsageReference, resourceType, resourceID, versionID string) bool {
	for _, item := range usage {
		if item.Owner.ResourceType == resourceType && item.Owner.ResourceID == resourceID && item.Owner.VersionID == versionID {
			return true
		}
	}
	return false
}

func filterCatalogUsage(usage []catalogmodel.UsageReference, resourceType, resourceID, versionID string) []catalogmodel.UsageReference {
	items := make([]catalogmodel.UsageReference, 0)
	for _, item := range usage {
		if item.Owner.ResourceType != resourceType || (resourceID != "" && item.Owner.ResourceID != resourceID) || (versionID != "" && item.Owner.VersionID != versionID) {
			continue
		}
		items = append(items, item)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Owner.ResourceID == items[j].Owner.ResourceID {
			return items[i].Owner.VersionID < items[j].Owner.VersionID
		}
		return items[i].Owner.ResourceID < items[j].Owner.ResourceID
	})
	return items
}
