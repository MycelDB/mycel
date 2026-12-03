package service

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	graph "github.com/myceldb/mycel/internal/graph/model"
	schema "github.com/myceldb/mycel/internal/schema/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	schemaDefinitionBindingNamespace = uuid.MustParse("979790fb-059a-5924-92c4-34ec74b4c94c")
	schemaUsageClaimNamespace        = uuid.MustParse("97ed2bb1-544d-581d-886a-ad24032cc0cc")
)

// SchemaUsageClaimInput is the cross-authority reservation intent. The daemon
// adapter converts it to the global catalog command without exposing catalog
// service implementation types here.
type SchemaUsageClaimInput struct {
	ID                catalogmodel.UsageClaimID
	EmbeddingTypeID   catalogmodel.EmbeddingTypeID
	OwnerPartitionID  string
	Root              catalogmodel.ResourceIdentity
	RootClass         catalogmodel.ClaimRootClass
	OperationIdentity string
}

type SchemaClaimAuthority interface {
	ReserveSchemaUsageClaim(context.Context, SchemaUsageClaimInput) (catalogmodel.UsageClaim, error)
	BindSchemaUsageClaim(context.Context, catalogmodel.UsageClaimID, string) (catalogmodel.UsageClaim, error)
	ReleaseSchemaUsageClaim(context.Context, catalogmodel.UsageClaimID, string) (catalogmodel.UsageClaim, error)
}

func (m *SchemaManager) SetSchemaClaimAuthority(authority SchemaClaimAuthority) {
	m.schemaClaims = authority
}

type schemaEmbeddingField struct {
	path      string
	entityID  uuid.UUID
	field     schema.FieldSpec
	valueKind definition.SourceValueKind
}

func schemaEmbeddingFields(value schema.DomainSchema) ([]schemaEmbeddingField, []catalogmodel.ValidationDiagnostic) {
	out := make([]schemaEmbeddingField, 0)
	diagnostics := make([]catalogmodel.ValidationDiagnostic, 0)
	appendFields := func(kind, name string, entityID uuid.UUID, namespace string, fields []schema.FieldSpec, valueKind definition.SourceValueKind) {
		for _, field := range fields {
			if field.Embedding == nil || !field.Embedding.Enabled {
				continue
			}
			path := strings.Join([]string{kind, name, namespace, field.Name}, ".")
			if valueKind == "" {
				diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_EMBEDDING_SOURCE_UNSUPPORTED", Severity: catalogmodel.DiagnosticError, Path: path, Message: "embedding directives are not supported for this field namespace"})
				continue
			}
			out = append(out, schemaEmbeddingField{path: path, entityID: entityID, field: field, valueKind: valueKind})
		}
	}
	for _, entity := range value.NodeTypes {
		appendFields("node", entity.Name, entity.ID, "properties", entity.Properties, definition.SourceNodeProperty)
		appendFields("node", entity.Name, entity.ID, "payload", entity.Payload, "")
		appendFields("node", entity.Name, entity.ID, "meta", entity.Meta, "")
	}
	for _, entity := range value.EdgeTypes {
		appendFields("edge", entity.Name, entity.ID, "properties", entity.Properties, definition.SourceEdgeProperty)
		appendFields("edge", entity.Name, entity.ID, "payload", entity.Payload, definition.SourceEdgePayload)
		appendFields("edge", entity.Name, entity.ID, "meta", entity.Meta, definition.SourceEdgeMeta)
	}
	return out, diagnostics
}

func (m *SchemaManager) planSchemaDefinitions(ctx context.Context, spaceID string, value schema.DomainSchema, resolvedDependencies []catalogmodel.ResolvedDependency) ([]SchemaDefinitionIntent, []SchemaPlanAction, []catalogmodel.ResolvedDependency, []catalogmodel.ValidationDiagnostic) {
	fields, diagnostics := schemaEmbeddingFields(value)
	if len(fields) == 0 {
		return nil, nil, nil, diagnostics
	}
	if m.embeddingTypes == nil {
		for _, field := range fields {
			diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_DEFAULT_AUTHORITY_UNAVAILABLE", Severity: catalogmodel.DiagnosticError, Path: field.path + ".embedding_type", Message: "embedding type authority is not configured"})
		}
		return nil, nil, nil, diagnostics
	}
	parentsByKey := map[string][]definition.Definition{}
	for _, parent := range value.Catalog.EmbeddingDefinitions {
		parentsByKey[normalizeCatalogKey(parent.Key)] = append(parentsByKey[normalizeCatalogKey(parent.Key)], parent)
	}
	intents := make([]SchemaDefinitionIntent, 0)
	actions := make([]SchemaPlanAction, 0)
	dependencies := make([]catalogmodel.ResolvedDependency, 0)
	plannedKeys := map[string]string{}
	for _, source := range fields {
		embedding := source.field.Embedding
		key := normalizeCatalogKey(embedding.Key)
		if previousPath, ok := plannedKeys[key]; ok && previousPath != source.path {
			diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_EMBEDDING_DEFINITION_AMBIGUOUS", Severity: catalogmodel.DiagnosticError, Path: source.path, Message: "embedding definition key is declared by multiple schema fields", Metadata: map[string]string{"previous_path": previousPath}})
			continue
		}
		plannedKeys[key] = source.path
		matches := parentsByKey[key]
		if len(matches) > 1 {
			diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_EMBEDDING_DEFINITION_AMBIGUOUS", Severity: catalogmodel.DiagnosticError, Path: source.path, Message: "embedding definition key resolves to multiple catalog resources"})
			continue
		}
		parent := definition.Definition{}
		createParent := len(matches) == 0
		if createParent {
			parent.ID = definition.ID(uuid.NewSHA1(definitionNamespace, []byte(value.DomainID.String()+"\x00"+key)).String())
			parent.SpaceID = spaceID
			parent.DomainID = value.DomainID.String()
			parent.Key = key
			parent.DisplayName = strings.TrimSpace(embedding.Key)
			parent.Labels = map[string]string{"mycel.schema_managed": "true", "mycel.schema_field_id": source.field.ID.String()}
		} else {
			parent = matches[0]
			if !parent.DeleteTime.IsZero() {
				diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_EMBEDDING_DEFINITION_DELETED", Severity: catalogmodel.DiagnosticError, Path: source.path, Message: "embedding definition key resolves to a deleted resource"})
				continue
			}
		}
		typeItem, err := m.embeddingTypes.GetEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(embedding.EmbeddingTypeID))
		if err != nil {
			diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_DEFAULT_NOT_FOUND", Severity: catalogmodel.DiagnosticError, Path: source.path + ".embedding_type", Message: sanitizedDefaultResolutionError(err, "embedding type is unavailable")})
			continue
		}
		if typeItem.Lifecycle != catalogmodel.LifecycleActive {
			diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_DEFAULT_NOT_READY", Severity: catalogmodel.DiagnosticError, Path: source.path + ".embedding_type", Message: "embedding type is not active"})
			continue
		}
		binding := definition.FieldBinding{
			BindingID:  uuid.NewSHA1(schemaDefinitionBindingNamespace, []byte(string(parent.ID)+"\x00"+source.field.ID.String())).String(),
			OutputName: source.field.Name,
			Order:      0,
			Source: definition.SourceSelector{
				ValueKind:    source.valueKind,
				EntityTypeID: source.entityID.String(),
				FieldID:      source.field.ID.String(),
				Cardinality:  embedding.Cardinality,
				Required:     source.field.Required,
			},
		}
		fieldDependencies, err := resolveDefinitionBindingDependencies(value, []definition.FieldBinding{binding})
		if err != nil {
			diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_DEPENDENCY_MISSING", Severity: catalogmodel.DiagnosticError, Path: source.path, Message: err.Error()})
			continue
		}
		version := definition.Version{
			DefinitionID:                      parent.ID,
			SpaceID:                           spaceID,
			DomainID:                          value.DomainID.String(),
			EmbeddingTypeID:                   string(typeItem.ID),
			EmbeddingTypeFingerprint:          typeItem.StructuralFingerprint,
			GenerationMode:                    embedding.GenerationMode,
			FieldBindings:                     []definition.FieldBinding{binding},
			ManagedGenerationProfileVersionID: embedding.ManagedGenerationProfileVersionID,
			QueryInferenceProfileVersionID:    embedding.QueryInferenceProfileVersionID,
			BudgetPolicyVersionID:             embedding.BudgetPolicyVersionID,
			Lifecycle:                         catalogmodel.LifecycleActive,
			Readiness:                         catalogmodel.ReadinessReady,
		}
		version.ResolvedDependencies = append(version.ResolvedDependencies, catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "embedding_type", ResourceID: string(typeItem.ID)}, StructuralFingerprint: typeItem.StructuralFingerprint, DependencyKind: "embedding_type"})
		version.ResolvedDependencies = append(version.ResolvedDependencies, fieldDependencies...)
		for _, dependency := range resolvedDependencies {
			if schemaDefinitionUsesDependency(version, dependency.Identity) {
				version.ResolvedDependencies = append(version.ResolvedDependencies, dependency)
			}
		}
		version.ResolvedDependencies = mergeResolvedDependencies(version.ResolvedDependencies)
		version.StructuralFingerprint = definitionVersionFingerprint(version)
		version.ID = definition.VersionID(uuid.NewSHA1(definitionVersionNamespace, []byte(string(parent.ID)+"\x00"+version.StructuralFingerprint)).String())
		if existing, ok := value.Catalog.EmbeddingDefinitionVersions[version.ID]; ok {
			if existing.StructuralFingerprint == version.StructuralFingerprint && existing.Lifecycle == catalogmodel.LifecycleActive && existing.ClaimBindingState == catalogmodel.LocalClaimBound {
				existingRoot := catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: string(parent.ID), VersionID: string(existing.ID), SpaceID: spaceID, DomainID: value.DomainID.String()}
				dependencies = append(dependencies, catalogmodel.ResolvedDependency{Identity: existingRoot, StructuralFingerprint: existing.StructuralFingerprint, DependencyKind: "schema_embedding"})
				if embedding.Backfill && !hasSchemaDefinitionBackfill(value.Catalog, existingRoot) {
					actions = append(actions, SchemaPlanAction{Kind: SchemaActionBackfill, Path: source.path + ".embedding_backfill", Target: existingRoot})
				}
				continue
			}
			diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_EMBEDDING_VERSION_CONFLICT", Severity: catalogmodel.DiagnosticError, Path: source.path, Message: "deterministic embedding definition version identity already exists with incompatible lifecycle or claim state"})
			continue
		}
		intent := SchemaDefinitionIntent{
			Definition:        parent,
			Version:           version,
			CreateDefinition:  createParent,
			OperationIdentity: strings.Join([]string{"schema-definition-version", value.DomainID.String(), fmt.Sprintf("%d", value.Catalog.Revision-1), string(version.ID)}, ":"),
			Root:              catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: string(parent.ID), VersionID: string(version.ID), SpaceID: spaceID, DomainID: value.DomainID.String()},
		}
		if parent.ActiveVersionID != "" && parent.ActiveVersionID != version.ID {
			intent.DeprecatePreviousVersionID = parent.ActiveVersionID
		}
		intents = append(intents, intent)
		if createParent {
			actions = append(actions, SchemaPlanAction{Kind: SchemaActionCreate, Path: source.path + ".embedding_definition", Target: catalogmodel.ResourceIdentity{ResourceType: "embedding_definition", ResourceID: string(parent.ID), SpaceID: spaceID, DomainID: value.DomainID.String()}, NextName: parent.Key})
		}
		actions = append(actions, SchemaPlanAction{Kind: SchemaActionCreate, Path: source.path + ".embedding_definition_version", Target: intent.Root, NextName: string(version.ID)})
		if embedding.Backfill {
			actions = append(actions, SchemaPlanAction{Kind: SchemaActionBackfill, Path: source.path + ".embedding_backfill", Target: intent.Root})
		}
		dependencies = append(dependencies, catalogmodel.ResolvedDependency{Identity: intent.Root, StructuralFingerprint: version.StructuralFingerprint, DependencyKind: "schema_embedding"})
	}
	sort.Slice(intents, func(i, j int) bool { return intents[i].OperationIdentity < intents[j].OperationIdentity })
	sort.Slice(actions, func(i, j int) bool {
		if actions[i].Path != actions[j].Path {
			return actions[i].Path < actions[j].Path
		}
		return actions[i].Kind < actions[j].Kind
	})
	sort.Slice(diagnostics, func(i, j int) bool {
		if diagnostics[i].Path != diagnostics[j].Path {
			return diagnostics[i].Path < diagnostics[j].Path
		}
		return diagnostics[i].Code < diagnostics[j].Code
	})
	return intents, actions, mergeResolvedDependencies(dependencies), diagnostics
}

func hasSchemaDefinitionBackfill(catalog schema.DomainCatalog, root catalogmodel.ResourceIdentity) bool {
	for _, action := range catalog.BackfillActions {
		if action.Kind == schema.SchemaBackfillEmbedding && action.Target == root && action.State != schema.SchemaBackfillCancelled {
			return true
		}
	}
	return false
}

func schemaDefinitionUsesDependency(version definition.Version, identity catalogmodel.ResourceIdentity) bool {
	switch identity.ResourceType {
	case "inference_profile_version":
		return identity.VersionID == version.ManagedGenerationProfileVersionID || identity.VersionID == version.QueryInferenceProfileVersionID
	case "inference_budget_policy_version":
		return identity.VersionID == version.BudgetPolicyVersionID
	default:
		return false
	}
}

type reservedSchemaClaim struct {
	intent SchemaDefinitionIntent
	claim  catalogmodel.UsageClaim
}

func (m *SchemaManager) reserveSchemaDefinitionClaims(ctx context.Context, intents []SchemaDefinitionIntent) ([]reservedSchemaClaim, error) {
	if len(intents) == 0 {
		return nil, nil
	}
	if m.schemaClaims == nil {
		return nil, status.Error(codes.FailedPrecondition, "schema embedding claim authority is not configured")
	}
	reserved := make([]reservedSchemaClaim, 0, len(intents))
	for _, intent := range intents {
		claimID := catalogmodel.UsageClaimID(uuid.NewSHA1(schemaUsageClaimNamespace, []byte(intent.OperationIdentity)).String())
		claim, err := m.schemaClaims.ReserveSchemaUsageClaim(ctx, SchemaUsageClaimInput{ID: claimID, EmbeddingTypeID: catalogmodel.EmbeddingTypeID(intent.Version.EmbeddingTypeID), OwnerPartitionID: m.CatalogOwnerPartitionID(mustDomainID(intent.Version.DomainID)), Root: intent.Root, RootClass: catalogmodel.ClaimRootDefinitionVersion, OperationIdentity: intent.OperationIdentity})
		if err != nil {
			if ambiguousClaimCoordinationFailure(err) {
				reserved = append(reserved, reservedSchemaClaim{intent: intent, claim: catalogmodel.UsageClaim{ID: claimID, EmbeddingTypeID: catalogmodel.EmbeddingTypeID(intent.Version.EmbeddingTypeID), EmbeddingTypeFingerprint: intent.Version.EmbeddingTypeFingerprint, Root: intent.Root, RootClass: catalogmodel.ClaimRootDefinitionVersion, State: catalogmodel.ClaimReserved, OperationIdentity: intent.OperationIdentity}})
			}
			return reserved, err
		}
		reserved = append(reserved, reservedSchemaClaim{intent: intent, claim: claim})
		if claim.EmbeddingTypeFingerprint != intent.Version.EmbeddingTypeFingerprint || claim.Root != intent.Root || claim.State != catalogmodel.ClaimReserved {
			return reserved, status.Error(codes.FailedPrecondition, "reserved embedding type claim does not match the planned schema definition")
		}
	}
	return reserved, nil
}

func mustDomainID(value string) graph.DomainID {
	return graph.DomainID(uuid.MustParse(value))
}

func materializeSchemaDefinitions(planned *schema.DomainSchema, reserved []reservedSchemaClaim, revision uint64, now time.Time) {
	if planned == nil {
		return
	}
	planned.Catalog = planned.Catalog.Normalize()
	for _, item := range reserved {
		intent := item.intent
		parent := intent.Definition
		if intent.CreateDefinition {
			parent.CreateRevision = revision
			parent.CreateTime = now
		}
		parent.ActiveVersionID = intent.Version.ID
		parent.UpdateRevision = revision
		parent.UpdateTime = now
		parent.ETag = definitionETag(parent)
		planned.Catalog.EmbeddingDefinitions[parent.ID] = parent

		if intent.DeprecatePreviousVersionID != "" {
			previous := planned.Catalog.EmbeddingDefinitionVersions[intent.DeprecatePreviousVersionID]
			if previous.ID != "" && previous.Lifecycle == catalogmodel.LifecycleActive {
				previous.Lifecycle = catalogmodel.LifecycleDeprecated
				previous.UpdateRevision = revision
				previous.UpdateTime = now
				previous.ETag = definitionVersionETag(previous)
				planned.Catalog.EmbeddingDefinitionVersions[previous.ID] = previous
			}
		}
		version := intent.Version
		version.Version = nextDefinitionVersion(planned.Catalog, version.DefinitionID)
		version.EmbeddingTypeUsageClaimID = string(item.claim.ID)
		version.ClaimBindingState = catalogmodel.LocalClaimBound
		version.CreateRevision = revision
		version.UpdateRevision = revision
		version.CreateTime = now
		version.UpdateTime = now
		version.ETag = definitionVersionETag(version)
		planned.Catalog.EmbeddingDefinitionVersions[version.ID] = version
		planned.Catalog.ClaimTombstones[string(item.claim.ID)] = catalogmodel.LocalClaimTombstone{UsageClaimID: string(item.claim.ID), EmbeddingTypeID: version.EmbeddingTypeID, EmbeddingTypeFingerprint: version.EmbeddingTypeFingerprint, Root: intent.Root, State: catalogmodel.LocalClaimBound, CreateTime: now, UpdateTime: now}
		removeReverseDependencyTarget(planned.Catalog.ReverseDependencies, "embedding_definition_version", string(parent.ID))
		for _, binding := range version.FieldBindings {
			key := definitionBindingDependencyKey(binding.Source)
			planned.Catalog.ReverseDependencies[key] = append(planned.Catalog.ReverseDependencies[key], intent.Root)
		}
	}
}

func nextDefinitionVersion(catalog schema.DomainCatalog, definitionID definition.ID) uint64 {
	next := uint64(1)
	for _, existing := range catalog.EmbeddingDefinitionVersions {
		if existing.DefinitionID == definitionID && existing.Version >= next {
			next = existing.Version + 1
		}
	}
	return next
}

func (m *SchemaManager) bindSchemaDefinitionClaims(ctx context.Context, reserved []reservedSchemaClaim) error {
	for _, item := range reserved {
		if _, err := m.schemaClaims.BindSchemaUsageClaim(ctx, item.claim.ID, "bind:"+item.intent.OperationIdentity); err != nil {
			return err
		}
	}
	return nil
}

func (m *SchemaManager) abandonSchemaDefinitionClaims(ctx context.Context, scope DomainCatalogScope, reserved []reservedSchemaClaim, reason string) error {
	if len(reserved) == 0 {
		return nil
	}
	commandID := "schema-claims-abandon:" + catalogDigest(struct {
		Claims []reservedSchemaClaim
		Reason string
	}{reserved, reason})
	digest := catalogDigest([]string{scope.SpaceID, scope.DomainID.String(), commandID})
	if err := m.mutateDomainCatalog(ctx, scope, commandID, digest, func(value *schema.DomainSchema, _ uint64, now time.Time) error {
		for _, item := range reserved {
			if existing, ok := value.Catalog.EmbeddingDefinitionVersions[item.intent.Version.ID]; ok && existing.EmbeddingTypeUsageClaimID == string(item.claim.ID) {
				return status.Error(codes.FailedPrecondition, "schema definition claim is already bound to a local resource")
			}
			if existing, ok := value.Catalog.ClaimTombstones[string(item.claim.ID)]; ok && existing.State == catalogmodel.LocalClaimBound {
				return status.Error(codes.FailedPrecondition, "schema definition claim is already locally bound")
			}
			value.Catalog.ClaimTombstones[string(item.claim.ID)] = catalogmodel.LocalClaimTombstone{UsageClaimID: string(item.claim.ID), EmbeddingTypeID: item.intent.Version.EmbeddingTypeID, EmbeddingTypeFingerprint: item.intent.Version.EmbeddingTypeFingerprint, Root: item.intent.Root, State: catalogmodel.LocalClaimAbandoned, Diagnostic: reason, CreateTime: now, UpdateTime: now}
		}
		return nil
	}); err != nil {
		return err
	}
	for _, item := range reserved {
		if _, err := m.schemaClaims.ReleaseSchemaUsageClaim(ctx, item.claim.ID, "release-abandoned:"+item.intent.OperationIdentity); err != nil && status.Code(err) != codes.NotFound {
			return err
		}
	}
	return nil
}

func schemaClaimCleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
}

func ambiguousClaimCoordinationFailure(err error) bool {
	switch status.Code(err) {
	case codes.Canceled, codes.DeadlineExceeded, codes.Unknown, codes.Internal, codes.Unavailable, codes.DataLoss:
		return true
	default:
		return false
	}
}

func definitiveSchemaApplyRejection(err error) bool {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.Aborted, codes.FailedPrecondition, codes.ResourceExhausted:
		return true
	default:
		return false
	}
}

func validateSchemaDefinitionIntents(intents []SchemaDefinitionIntent) error {
	seen := map[definition.VersionID]struct{}{}
	for _, intent := range intents {
		if intent.Version.ID == "" || intent.Version.DefinitionID == "" || intent.OperationIdentity == "" {
			return fmt.Errorf("schema definition intent is incomplete")
		}
		if _, ok := seen[intent.Version.ID]; ok {
			return fmt.Errorf("schema definition version %s is duplicated", intent.Version.ID)
		}
		seen[intent.Version.ID] = struct{}{}
	}
	return nil
}
