package service

import (
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	graph "github.com/myceldb/mycel/internal/graph/model"
	schemacompile "github.com/myceldb/mycel/internal/schema/compile"
	"github.com/myceldb/mycel/internal/schema/dsl"
	schema "github.com/myceldb/mycel/internal/schema/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	schemaPlanTTL                 = 15 * time.Minute
	defaultSchemaPlanCacheEntries = 256
	defaultSchemaPlanCacheBytes   = 16 << 20
)

type schemaPlanCacheEntry struct {
	plan          SchemaPlan
	retainedBytes int64
}

type schemaPlanCache struct {
	maxEntries    int
	maxBytes      int64
	retainedBytes int64
	entries       map[string]*list.Element
	lru           *list.List
}

func newSchemaPlanCache(maxEntries int, maxBytes int64) *schemaPlanCache {
	return &schemaPlanCache{maxEntries: maxEntries, maxBytes: maxBytes, entries: map[string]*list.Element{}, lru: list.New()}
}

func (c *schemaPlanCache) put(plan SchemaPlan) {
	if c == nil {
		return
	}
	if existing := c.entries[plan.ID]; existing != nil {
		c.removeElement(existing)
	}
	encoded, _ := json.Marshal(plan)
	entry := schemaPlanCacheEntry{plan: plan, retainedBytes: int64(len(encoded))}
	element := c.lru.PushFront(entry)
	c.entries[plan.ID] = element
	c.retainedBytes += entry.retainedBytes
	for (c.maxEntries > 0 && c.lru.Len() > c.maxEntries) || (c.maxBytes > 0 && c.retainedBytes > c.maxBytes) {
		c.removeElement(c.lru.Back())
	}
}

func (c *schemaPlanCache) get(planID string) (SchemaPlan, bool) {
	if c == nil {
		return SchemaPlan{}, false
	}
	element := c.entries[planID]
	if element == nil {
		return SchemaPlan{}, false
	}
	c.lru.MoveToFront(element)
	return element.Value.(schemaPlanCacheEntry).plan, true
}

func (c *schemaPlanCache) remove(planID string) {
	if c == nil {
		return
	}
	c.removeElement(c.entries[planID])
}

func (c *schemaPlanCache) removeElement(element *list.Element) {
	if c == nil || element == nil {
		return
	}
	entry := element.Value.(schemaPlanCacheEntry)
	delete(c.entries, entry.plan.ID)
	c.retainedBytes -= entry.retainedBytes
	c.lru.Remove(element)
}

var schemaPlanNamespace = uuid.MustParse("f7cd78ff-3fde-58f1-9626-b43c50dc5e21")

type SchemaPlanEntityKind string

const (
	SchemaPlanNode SchemaPlanEntityKind = "NODE"
	SchemaPlanEdge SchemaPlanEntityKind = "EDGE"
)

type SchemaPlanActionKind string

const (
	SchemaActionCreate    SchemaPlanActionKind = "CREATE"
	SchemaActionUpdate    SchemaPlanActionKind = "UPDATE"
	SchemaActionRename    SchemaPlanActionKind = "RENAME"
	SchemaActionDeprecate SchemaPlanActionKind = "DEPRECATE"
	SchemaActionDelete    SchemaPlanActionKind = "DELETE"
)

type PlannedSchemaField struct {
	ID                    uuid.UUID
	Namespace             string
	Name                  string
	PreviousNames         []string
	ValueType             string
	Required              bool
	DynamicFieldPromotion bool
	PromotedDynamicPath   string
	StructuralFingerprint string
}

type PlannedSchemaEntity struct {
	ID                    uuid.UUID
	Kind                  SchemaPlanEntityKind
	Namespace             string
	Name                  string
	PreviousNames         []string
	Fields                []PlannedSchemaField
	StructuralFingerprint string
}

type SchemaPlanAction struct {
	Kind         SchemaPlanActionKind
	Path         string
	Target       catalogmodel.ResourceIdentity
	PreviousName string
	NextName     string
	DynamicPath  string
	Destructive  bool
	Diagnostics  []catalogmodel.ValidationDiagnostic
}

type SchemaPlan struct {
	ID                           string
	DomainID                     graph.DomainID
	BaseRevision                 uint64
	InputFingerprint             string
	StructuralFingerprint        string
	Entities                     []PlannedSchemaEntity
	ResolvedDefaults             []SchemaResolvedDefault
	ResolvedDependencies         []catalogmodel.ResolvedDependency
	Actions                      []SchemaPlanAction
	DependencyDiagnostics        []catalogmodel.ValidationDiagnostic
	AmbiguityDiagnostics         []catalogmodel.ValidationDiagnostic
	DestructiveChangeDiagnostics []catalogmodel.ValidationDiagnostic
	Applicable                   bool
	CreateTime                   time.Time
	ExpireTime                   time.Time
	PlannedSchema                schema.DomainSchema
}

type SchemaResolvedDefault struct {
	Path                  string
	Resource              catalogmodel.ResourceIdentity
	StructuralFingerprint string
}

type ApplySchemaPlanResult struct {
	PlanID                  string
	DomainID                graph.DomainID
	Revision                uint64
	ActiveSchemaFingerprint string
	CreatedResources        []catalogmodel.ResourceIdentity
	ResolvedDependencies    []catalogmodel.ResolvedDependency
}

func (m *SchemaManager) ValidateSchemaPlan(ctx context.Context, domainID graph.DomainID, source string, expectedBaseRevision *uint64) (SchemaPlan, error) {
	return m.buildSchemaPlan(ctx, domainID, source, expectedBaseRevision, false)
}

func (m *SchemaManager) PlanSchema(ctx context.Context, domainID graph.DomainID, source string, expectedBaseRevision *uint64) (SchemaPlan, error) {
	return m.buildSchemaPlan(ctx, domainID, source, expectedBaseRevision, true)
}

func (m *SchemaManager) buildSchemaPlan(ctx context.Context, domainID graph.DomainID, source string, expectedBaseRevision *uint64, retain bool) (SchemaPlan, error) {
	if domainID == uuid.Nil {
		return SchemaPlan{}, status.Error(codes.InvalidArgument, "domain_id is required")
	}
	if err := ctx.Err(); err != nil {
		return SchemaPlan{}, err
	}
	if err := m.EnsureLinearizableRead(ctx, domainID); err != nil {
		return SchemaPlan{}, err
	}
	current, domainRevision, _, err := m.readDomainSchemaState(ctx, "", domainID)
	if errors.Is(err, schema.ErrNotFound) {
		current = schema.DomainSchema{DomainID: domainID, Mode: schema.SchemaModePermissive}.Normalize()
	} else if err != nil {
		return SchemaPlan{}, err
	}
	baseRevision := current.Catalog.Revision
	if m.domainAuthority != nil {
		baseRevision = domainRevision
	}
	if expectedBaseRevision != nil && *expectedBaseRevision != baseRevision {
		return SchemaPlan{}, status.Error(codes.Aborted, "schema plan base revision changed")
	}
	now := m.now()
	plan := SchemaPlan{DomainID: domainID, BaseRevision: baseRevision, InputFingerprint: schemacompile.SourceHash(source), CreateTime: now, ExpireTime: now.Add(schemaPlanTTL)}
	parsed, parseErr := dsl.Parse(source)
	if parseErr != nil {
		plan.AmbiguityDiagnostics = append(plan.AmbiguityDiagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_PARSE_ERROR", Severity: catalogmodel.DiagnosticError, Path: "gwl", Message: parseErr.Error()})
		plan.StructuralFingerprint = catalogDigest(struct {
			DomainID graph.DomainID
			Base     uint64
			Input    string
		}{domainID, baseRevision, plan.InputFingerprint})
		plan.ID = uuid.NewSHA1(schemaPlanNamespace, []byte(plan.StructuralFingerprint+"\x00"+uuid.NewString())).String()
		if retain {
			m.retainSchemaPlan(plan)
		}
		return plan, nil
	}
	if parsed.DomainID != uuid.Nil && parsed.DomainID != domainID {
		plan.AmbiguityDiagnostics = append(plan.AmbiguityDiagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_DOMAIN_MISMATCH", Severity: catalogmodel.DiagnosticError, Path: "domain_id", Message: "GWL domain identity does not match the requested domain"})
		plan.StructuralFingerprint = catalogDigest(struct {
			DomainID graph.DomainID
			Base     uint64
			Input    string
		}{domainID, baseRevision, plan.InputFingerprint})
		plan.ID = uuid.NewSHA1(schemaPlanNamespace, []byte(plan.StructuralFingerprint+"\x00"+uuid.NewString())).String()
		if retain {
			m.retainSchemaPlan(plan)
		}
		return cloneSchemaPlan(plan), nil
	}
	parsed.DomainID = domainID
	parsed.SourceGWL = source
	parsed.SourceHash = plan.InputFingerprint
	planned, identityErr := schemacompile.AssignStableIDs(parsed.Normalize(), &current)
	if identityErr != nil {
		plan.AmbiguityDiagnostics = append(plan.AmbiguityDiagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_IDENTITY_AMBIGUOUS", Severity: catalogmodel.DiagnosticError, Path: "schema", Message: identityErr.Error()})
	} else {
		planned.ID = uuid.NewSHA1(schemaPlanNamespace, []byte(domainID.String()+"\x00"+fmt.Sprintf("%d", baseRevision)+"\x00"+plan.InputFingerprint))
		planned.Catalog = current.Catalog
		planned.Catalog.Revision = baseRevision + 1
		planned.CreatedAt = current.CreatedAt
		if planned.CreatedAt.IsZero() {
			planned.CreatedAt = now
		}
		planned.UpdatedAt = now
		compiled, compileErr := schemacompile.Compile(planned)
		if compileErr != nil {
			plan.DependencyDiagnostics = append(plan.DependencyDiagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_VALIDATION_ERROR", Severity: catalogmodel.DiagnosticError, Path: "schema", Message: compileErr.Error()})
		} else {
			plan.PlannedSchema = compiled.Schema
			plan.Entities = buildPlannedSchemaEntities(compiled.Schema)
			plan.Actions, plan.DestructiveChangeDiagnostics = buildSchemaActions(current, compiled.Schema)
			plan.ResolvedDependencies, plan.DependencyDiagnostics = resolveSchemaPlanDependencies(current, compiled.Schema)
		}
	}
	plan.Applicable = len(plan.DependencyDiagnostics) == 0 && len(plan.AmbiguityDiagnostics) == 0 && len(plan.DestructiveChangeDiagnostics) == 0 && plan.PlannedSchema.DomainID != uuid.Nil
	plan.StructuralFingerprint = catalogDigest(struct {
		DomainID     graph.DomainID
		Base         uint64
		Input        string
		Schema       string
		Entities     []PlannedSchemaEntity
		Defaults     []SchemaResolvedDefault
		Dependencies []catalogmodel.ResolvedDependency
		Actions      []SchemaPlanAction
	}{domainID, baseRevision, plan.InputFingerprint, activeSchemaFingerprint(plan.PlannedSchema), plan.Entities, plan.ResolvedDefaults, plan.ResolvedDependencies, plan.Actions})
	plan.ID = uuid.NewSHA1(schemaPlanNamespace, []byte(plan.StructuralFingerprint+"\x00"+uuid.NewString())).String()
	if retain {
		m.retainSchemaPlan(plan)
	}
	return cloneSchemaPlan(plan), nil
}

func (m *SchemaManager) ApplySchemaPlan(ctx context.Context, expectedDomainID graph.DomainID, planID, expectedFingerprint string, expectedBaseRevision uint64, idempotencyKey string) (ApplySchemaPlanResult, error) {
	planID = strings.TrimSpace(planID)
	idempotencyKey = strings.TrimSpace(idempotencyKey)
	if planID == "" || expectedFingerprint == "" || idempotencyKey == "" {
		return ApplySchemaPlanResult{}, status.Error(codes.InvalidArgument, "schema_plan_id, expected_plan_fingerprint and idempotency_key are required")
	}
	m.planMu.Lock()
	defer m.planMu.Unlock()
	plan, retained := m.planCache.get(planID)
	domainID := expectedDomainID
	if retained && plan.DomainID != expectedDomainID {
		return ApplySchemaPlanResult{}, status.Error(codes.FailedPrecondition, "schema plan belongs to another domain")
	}
	if !retained {
		item, _, _, err := m.readDomainSchemaState(ctx, "", expectedDomainID)
		if err == nil {
			if applied, ok := item.Catalog.AppliedSchemaPlans[planID]; ok {
				return replayAppliedSchemaPlan(applied, item.DomainID, expectedFingerprint, expectedBaseRevision, idempotencyKey)
			}
		} else if !errors.Is(err, schema.ErrNotFound) {
			return ApplySchemaPlanResult{}, err
		}
		return ApplySchemaPlanResult{}, status.Error(codes.FailedPrecondition, "schema plan is unavailable or expired")
	}
	current, domainRevision, _, err := m.readDomainSchemaState(ctx, "", domainID)
	if err != nil {
		if errors.Is(err, schema.ErrNotFound) {
			current = schema.DomainSchema{DomainID: domainID, Mode: schema.SchemaModePermissive}.Normalize()
		} else {
			return ApplySchemaPlanResult{}, err
		}
	}
	if applied, ok := current.Catalog.AppliedSchemaPlans[planID]; ok {
		return replayAppliedSchemaPlan(applied, domainID, expectedFingerprint, expectedBaseRevision, idempotencyKey)
	}
	if m.now().After(plan.ExpireTime) {
		m.planCache.remove(planID)
		return ApplySchemaPlanResult{}, status.Error(codes.FailedPrecondition, "schema plan expired")
	}
	if expectedFingerprint != plan.StructuralFingerprint {
		return ApplySchemaPlanResult{}, status.Error(codes.Aborted, "schema plan fingerprint changed")
	}
	currentBaseRevision := current.Catalog.Revision
	if m.domainAuthority != nil {
		currentBaseRevision = domainRevision
	}
	if expectedBaseRevision != plan.BaseRevision || currentBaseRevision != plan.BaseRevision {
		return ApplySchemaPlanResult{}, status.Error(codes.Aborted, "schema plan base revision changed")
	}
	if !plan.Applicable {
		return ApplySchemaPlanResult{}, status.Error(codes.FailedPrecondition, "schema plan has blocking diagnostics")
	}
	planned := plan.PlannedSchema
	planned.Catalog = current.Catalog.Normalize()
	planned.Catalog.Revision = plan.BaseRevision + 1
	planned.CreatedAt = current.CreatedAt
	if planned.CreatedAt.IsZero() {
		planned.CreatedAt = m.now()
	}
	planned.UpdatedAt = m.now()
	created := createdSchemaResources(plan.Actions, domainID)
	idempotencyDigest := catalogDigest([]string{planID, expectedFingerprint, fmt.Sprintf("%d", expectedBaseRevision), idempotencyKey})
	applied := schema.AppliedSchemaPlan{PlanID: planID, BaseRevision: plan.BaseRevision, AppliedRevision: planned.Catalog.Revision, PlanFingerprint: plan.StructuralFingerprint, ActiveSchemaFingerprint: activeSchemaFingerprint(planned), IdempotencyDigest: idempotencyDigest, CreatedResources: created, ResolvedDependencies: append([]catalogmodel.ResolvedDependency(nil), plan.ResolvedDependencies...), ApplyTime: planned.UpdatedAt}
	planned.Catalog.AppliedSchemaPlans[planID] = applied
	expectedCatalogRevision := current.Catalog.Revision
	commandID := "schema-plan-apply:" + planID + ":" + idempotencyDigest
	committedRevision, err := m.commitDomainSchemaExpectedAt(ctx, "", planned, &expectedCatalogRevision, plan.BaseRevision, commandID)
	if err != nil {
		return ApplySchemaPlanResult{}, err
	}
	if committedRevision != applied.AppliedRevision {
		return ApplySchemaPlanResult{}, status.Error(codes.FailedPrecondition, "schema plan committed at an unexpected domain revision")
	}
	m.planCache.remove(planID)
	return applyResultFromRecord(applied, domainID), nil
}

func (m *SchemaManager) retainSchemaPlan(plan SchemaPlan) {
	m.planMu.Lock()
	defer m.planMu.Unlock()
	if m.planCache == nil {
		m.planCache = newSchemaPlanCache(defaultSchemaPlanCacheEntries, defaultSchemaPlanCacheBytes)
	}
	m.planCache.put(cloneSchemaPlan(plan))
}

func replayAppliedSchemaPlan(applied schema.AppliedSchemaPlan, domainID graph.DomainID, expectedFingerprint string, expectedBaseRevision uint64, idempotencyKey string) (ApplySchemaPlanResult, error) {
	idempotencyDigest := catalogDigest([]string{applied.PlanID, expectedFingerprint, fmt.Sprintf("%d", expectedBaseRevision), strings.TrimSpace(idempotencyKey)})
	if applied.PlanFingerprint != expectedFingerprint || applied.BaseRevision != expectedBaseRevision || applied.IdempotencyDigest != idempotencyDigest {
		return ApplySchemaPlanResult{}, status.Error(codes.AlreadyExists, "schema apply idempotency identity was reused with different input")
	}
	return applyResultFromRecord(applied, domainID), nil
}

func applyResultFromRecord(applied schema.AppliedSchemaPlan, domainID graph.DomainID) ApplySchemaPlanResult {
	return ApplySchemaPlanResult{PlanID: applied.PlanID, DomainID: domainID, Revision: applied.AppliedRevision, ActiveSchemaFingerprint: applied.ActiveSchemaFingerprint, CreatedResources: append([]catalogmodel.ResourceIdentity(nil), applied.CreatedResources...), ResolvedDependencies: append([]catalogmodel.ResolvedDependency(nil), applied.ResolvedDependencies...)}
}

func buildPlannedSchemaEntities(value schema.DomainSchema) []PlannedSchemaEntity {
	entities := make([]PlannedSchemaEntity, 0, len(value.NodeTypes)+len(value.EdgeTypes))
	for _, entity := range value.NodeTypes {
		fields := plannedSchemaFields(entity.Properties, "properties")
		fields = append(fields, plannedSchemaFields(entity.Payload, "payload")...)
		fields = append(fields, plannedSchemaFields(entity.Meta, "meta")...)
		item := PlannedSchemaEntity{ID: entity.ID, Kind: SchemaPlanNode, Namespace: "node", Name: entity.Name, PreviousNames: append([]string(nil), entity.PreviousNames...), Fields: fields}
		item.StructuralFingerprint = catalogDigest(item)
		entities = append(entities, item)
	}
	for _, entity := range value.EdgeTypes {
		fields := plannedSchemaFields(entity.Properties, "properties")
		fields = append(fields, plannedSchemaFields(entity.Payload, "payload")...)
		fields = append(fields, plannedSchemaFields(entity.Meta, "meta")...)
		item := PlannedSchemaEntity{ID: entity.ID, Kind: SchemaPlanEdge, Namespace: "edge", Name: entity.Name, PreviousNames: append([]string(nil), entity.PreviousNames...), Fields: fields}
		item.StructuralFingerprint = catalogDigest(item)
		entities = append(entities, item)
	}
	sort.Slice(entities, func(i, j int) bool { return entities[i].ID.String() < entities[j].ID.String() })
	return entities
}

func plannedSchemaFields(fields []schema.FieldSpec, namespace string) []PlannedSchemaField {
	out := make([]PlannedSchemaField, 0, len(fields))
	for _, field := range fields {
		item := PlannedSchemaField{ID: field.ID, Namespace: namespace, Name: field.Name, PreviousNames: append([]string(nil), field.PreviousNames...), ValueType: string(field.Type), Required: field.Required}
		item.StructuralFingerprint = catalogDigest(item)
		out = append(out, item)
	}
	return out
}

func resolveSchemaPlanDependencies(current, planned schema.DomainSchema) ([]catalogmodel.ResolvedDependency, []catalogmodel.ValidationDiagnostic) {
	dependencies := make([]catalogmodel.ResolvedDependency, 0)
	diagnostics := make([]catalogmodel.ValidationDiagnostic, 0)
	seen := map[string]struct{}{}
	for _, parent := range current.Catalog.EmbeddingDefinitions {
		if parent.ActiveVersionID == "" || !parent.DeleteTime.IsZero() {
			continue
		}
		version, ok := current.Catalog.EmbeddingDefinitionVersions[parent.ActiveVersionID]
		if !ok {
			diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_DEPENDENCY_MISSING", Severity: catalogmodel.DiagnosticError, Path: "embedding_definition." + parent.Key, Message: "active embedding definition version is missing"})
			continue
		}
		resolved, err := resolveDefinitionBindingDependencies(planned, version.FieldBindings)
		if err != nil {
			diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_DEPENDENCY_MISSING", Severity: catalogmodel.DiagnosticError, Path: "embedding_definition." + parent.Key, Message: err.Error(), Metadata: map[string]string{"embedding_definition_id": string(parent.ID), "embedding_definition_version_id": string(version.ID)}})
			continue
		}
		previous := map[string]string{}
		for _, dependency := range version.ResolvedDependencies {
			if dependency.DependencyKind == "source_field" {
				previous[schemaDependencyIdentityKey(dependency.Identity)] = dependency.StructuralFingerprint
			}
		}
		for _, dependency := range resolved {
			key := schemaDependencyIdentityKey(dependency.Identity)
			if fingerprint, ok := previous[key]; ok && fingerprint != dependency.StructuralFingerprint {
				diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: "SCHEMA_DEPENDENCY_FINGERPRINT_CHANGED", Severity: catalogmodel.DiagnosticError, Path: "embedding_definition." + parent.Key, Message: "schema field structural contract changed for an active embedding definition", Metadata: map[string]string{"embedding_definition_id": string(parent.ID), "embedding_definition_version_id": string(version.ID), "resource_id": dependency.Identity.ResourceID, "version_id": dependency.Identity.VersionID}})
			}
			if _, ok := seen[key]; !ok {
				seen[key] = struct{}{}
				dependencies = append(dependencies, dependency)
			}
		}
	}
	sort.Slice(dependencies, func(i, j int) bool {
		return schemaDependencyIdentityKey(dependencies[i].Identity) < schemaDependencyIdentityKey(dependencies[j].Identity)
	})
	sort.Slice(diagnostics, func(i, j int) bool {
		if diagnostics[i].Path != diagnostics[j].Path {
			return diagnostics[i].Path < diagnostics[j].Path
		}
		return diagnostics[i].Code < diagnostics[j].Code
	})
	return dependencies, diagnostics
}

func schemaDependencyIdentityKey(identity catalogmodel.ResourceIdentity) string {
	return strings.Join([]string{identity.ResourceType, identity.SpaceID, identity.DomainID, identity.ResourceID, identity.VersionID}, "\x00")
}

func buildSchemaActions(current, planned schema.DomainSchema) ([]SchemaPlanAction, []catalogmodel.ValidationDiagnostic) {
	var actions []SchemaPlanAction
	var destructive []catalogmodel.ValidationDiagnostic
	currentEntities := map[uuid.UUID]PlannedSchemaEntity{}
	for _, entity := range buildPlannedSchemaEntities(current) {
		currentEntities[entity.ID] = entity
	}
	plannedEntities := map[uuid.UUID]PlannedSchemaEntity{}
	for _, entity := range buildPlannedSchemaEntities(planned) {
		plannedEntities[entity.ID] = entity
		previous, ok := currentEntities[entity.ID]
		target := catalogmodel.ResourceIdentity{ResourceType: "schema_entity_type", ResourceID: entity.ID.String(), DomainID: planned.DomainID.String()}
		if !ok {
			actions = append(actions, SchemaPlanAction{Kind: SchemaActionCreate, Path: entity.Namespace + "." + entity.Name, Target: target, NextName: entity.Name})
			for _, field := range entity.Fields {
				path := entity.Namespace + "." + entity.Name + "." + field.Namespace + "." + field.Name
				actions = append(actions, SchemaPlanAction{Kind: SchemaActionCreate, Path: path, Target: catalogmodel.ResourceIdentity{ResourceType: "schema_field", ResourceID: entity.ID.String(), VersionID: field.ID.String(), DomainID: planned.DomainID.String()}, NextName: field.Name})
			}
			continue
		}
		if previous.Name != entity.Name {
			actions = append(actions, SchemaPlanAction{Kind: SchemaActionRename, Path: entity.Namespace + "." + entity.Name, Target: target, PreviousName: previous.Name, NextName: entity.Name})
		} else if previous.StructuralFingerprint != entity.StructuralFingerprint {
			actions = append(actions, SchemaPlanAction{Kind: SchemaActionUpdate, Path: entity.Namespace + "." + entity.Name, Target: target})
		}
		currentFields := map[uuid.UUID]PlannedSchemaField{}
		for _, field := range previous.Fields {
			currentFields[field.ID] = field
		}
		plannedFields := map[uuid.UUID]PlannedSchemaField{}
		for _, field := range entity.Fields {
			plannedFields[field.ID] = field
			prior, found := currentFields[field.ID]
			fieldTarget := catalogmodel.ResourceIdentity{ResourceType: "schema_field", ResourceID: entity.ID.String(), VersionID: field.ID.String(), DomainID: planned.DomainID.String()}
			path := entity.Namespace + "." + entity.Name + "." + field.Namespace + "." + field.Name
			if !found {
				actions = append(actions, SchemaPlanAction{Kind: SchemaActionCreate, Path: path, Target: fieldTarget, NextName: field.Name})
			} else if prior.Name != field.Name {
				actions = append(actions, SchemaPlanAction{Kind: SchemaActionRename, Path: path, Target: fieldTarget, PreviousName: prior.Name, NextName: field.Name})
			} else if prior.StructuralFingerprint != field.StructuralFingerprint {
				actions = append(actions, SchemaPlanAction{Kind: SchemaActionUpdate, Path: path, Target: fieldTarget})
			}
		}
		for id, field := range currentFields {
			if _, ok := plannedFields[id]; ok {
				continue
			}
			path := entity.Namespace + "." + previous.Name + "." + field.Namespace + "." + field.Name
			diagnostic := catalogmodel.ValidationDiagnostic{Code: "SCHEMA_DESTRUCTIVE_FIELD_REMOVAL", Severity: catalogmodel.DiagnosticError, Path: path, Message: "declared field removal requires an explicit migration"}
			destructive = append(destructive, diagnostic)
			actions = append(actions, SchemaPlanAction{Kind: SchemaActionDelete, Path: path, Target: catalogmodel.ResourceIdentity{ResourceType: "schema_field", ResourceID: entity.ID.String(), VersionID: id.String(), DomainID: planned.DomainID.String()}, Destructive: true, Diagnostics: []catalogmodel.ValidationDiagnostic{diagnostic}})
		}
	}
	for id, entity := range currentEntities {
		if _, ok := plannedEntities[id]; ok {
			continue
		}
		path := entity.Namespace + "." + entity.Name
		diagnostic := catalogmodel.ValidationDiagnostic{Code: "SCHEMA_DESTRUCTIVE_ENTITY_REMOVAL", Severity: catalogmodel.DiagnosticError, Path: path, Message: "entity type removal requires an explicit migration"}
		destructive = append(destructive, diagnostic)
		actions = append(actions, SchemaPlanAction{Kind: SchemaActionDelete, Path: path, Target: catalogmodel.ResourceIdentity{ResourceType: "schema_entity_type", ResourceID: id.String(), DomainID: planned.DomainID.String()}, Destructive: true, Diagnostics: []catalogmodel.ValidationDiagnostic{diagnostic}})
	}
	sort.Slice(actions, func(i, j int) bool {
		if actions[i].Path == actions[j].Path {
			return actions[i].Kind < actions[j].Kind
		}
		return actions[i].Path < actions[j].Path
	})
	return actions, destructive
}

func createdSchemaResources(actions []SchemaPlanAction, domainID graph.DomainID) []catalogmodel.ResourceIdentity {
	out := make([]catalogmodel.ResourceIdentity, 0)
	for _, action := range actions {
		if action.Kind != SchemaActionCreate {
			continue
		}
		identity := action.Target
		identity.DomainID = domainID.String()
		out = append(out, identity)
	}
	return out
}

func activeSchemaFingerprint(value schema.DomainSchema) string {
	if value.DomainID == uuid.Nil {
		return ""
	}
	return catalogDigest(struct {
		DomainID  graph.DomainID
		Name      string
		Version   string
		Mode      schema.SchemaMode
		NodeTypes []schema.NodeType
		EdgeTypes []schema.EdgeType
		Indexes   []schema.IndexDefinition
		Policies  schema.SchemaPolicies
	}{value.DomainID, value.Name, value.Version, value.Mode, value.NodeTypes, value.EdgeTypes, value.Indexes, value.Policies})
}

func cloneSchemaPlan(input SchemaPlan) SchemaPlan {
	out := input
	out.Entities = append([]PlannedSchemaEntity(nil), input.Entities...)
	for index := range out.Entities {
		out.Entities[index].PreviousNames = append([]string(nil), out.Entities[index].PreviousNames...)
		out.Entities[index].Fields = append([]PlannedSchemaField(nil), out.Entities[index].Fields...)
	}
	out.ResolvedDefaults = append([]SchemaResolvedDefault(nil), input.ResolvedDefaults...)
	out.ResolvedDependencies = append([]catalogmodel.ResolvedDependency(nil), input.ResolvedDependencies...)
	out.Actions = append([]SchemaPlanAction(nil), input.Actions...)
	out.DependencyDiagnostics = append([]catalogmodel.ValidationDiagnostic(nil), input.DependencyDiagnostics...)
	out.AmbiguityDiagnostics = append([]catalogmodel.ValidationDiagnostic(nil), input.AmbiguityDiagnostics...)
	out.DestructiveChangeDiagnostics = append([]catalogmodel.ValidationDiagnostic(nil), input.DestructiveChangeDiagnostics...)
	return out
}
