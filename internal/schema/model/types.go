package model

import (
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	graph "github.com/myceldb/mycel/internal/graph/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
)

// SchemaID identifies a domain schema version.
type SchemaID = uuid.UUID

// EntityTypeID and FieldID are durable schema identities. Names and labels are
// mutable presentation metadata and are never used as persisted identity after
// bootstrap.
type EntityTypeID = uuid.UUID
type FieldID = uuid.UUID

// SchemaMode controls how schema misses are handled.
type SchemaMode string

const (
	SchemaModePermissive SchemaMode = "permissive"
	SchemaModeWarn       SchemaMode = "warn"
	SchemaModeStrict     SchemaMode = "strict"
)

// FieldType is a scalar schema field type.
type FieldType string

const (
	FieldTypeString   FieldType = "string"
	FieldTypeInt      FieldType = "int"
	FieldTypeFloat    FieldType = "float"
	FieldTypeBool     FieldType = "bool"
	FieldTypeDateTime FieldType = "datetime"
	FieldTypeDate     FieldType = "date"
	FieldTypeObject   FieldType = "object"
	FieldTypeMap      FieldType = "map"
	FieldTypeJSON     FieldType = "json"
	FieldTypeEnum     FieldType = "enum"
)

// DomainSchema is the active graph schema for a domain.
type DomainSchema struct {
	ID         SchemaID
	DomainID   graph.DomainID
	Name       string
	Version    string
	Mode       SchemaMode
	NodeTypes  []NodeType
	EdgeTypes  []EdgeType
	Indexes    []IndexDefinition
	Policies   SchemaPolicies
	Defaults   SchemaDefaults
	Catalog    DomainCatalog
	SourceGWL  string
	SourceHash string
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

type DomainCatalog struct {
	Revision                    uint64
	EmbeddingDefinitions        map[definition.ID]definition.Definition
	EmbeddingDefinitionVersions map[definition.VersionID]definition.Version
	Analyzers                   map[analyzercatalog.ID]analyzercatalog.Analyzer
	AnalyzerVersions            map[analyzercatalog.VersionID]analyzercatalog.Version
	Usage                       []catalogmodel.UsageReference
	ReverseDependencies         map[string][]catalogmodel.ResourceIdentity
	AffectedIndexes             map[string][]catalogmodel.ResourceIdentity
	AppliedSchemaPlans          map[string]AppliedSchemaPlan
	BackfillActions             map[string]SchemaBackfillAction
	ClaimTombstones             map[string]catalogmodel.LocalClaimTombstone
	Indexes                     map[indexmodel.IndexID]indexmodel.Index
	IndexVersions               map[indexmodel.IndexVersionID]indexmodel.Version
	SecurityPopulations         map[indexmodel.SecurityPopulationID]indexmodel.SecurityPopulation
	SecurityPopulationVersions  map[indexmodel.SecurityPopulationVersionID]indexmodel.SecurityPopulationVersion
	IndexOperations             map[indexmodel.OperationID]indexmodel.OperationIntent
	MaintenanceOperations       map[indexmodel.OperationID]indexmodel.MaintenanceOperation
	IndexIdempotency            map[string]indexmodel.IdempotencyRecord
	SearchProfiles              map[profilemodel.ProfileID]profilemodel.Profile
	SearchProfileVersions       map[profilemodel.VersionID]profilemodel.Version
	SearchProfileIdempotency    map[string]profilemodel.IdempotencyRecord
	Idempotency                 map[string]string
}

func (c DomainCatalog) Empty() bool {
	return len(c.EmbeddingDefinitions) == 0 && len(c.EmbeddingDefinitionVersions) == 0 && len(c.Analyzers) == 0 && len(c.AnalyzerVersions) == 0 && len(c.Usage) == 0 && len(c.ReverseDependencies) == 0 && len(c.AffectedIndexes) == 0 && len(c.AppliedSchemaPlans) == 0 && len(c.BackfillActions) == 0 && len(c.ClaimTombstones) == 0 && len(c.Indexes) == 0 && len(c.IndexVersions) == 0 && len(c.SecurityPopulations) == 0 && len(c.SecurityPopulationVersions) == 0 && len(c.IndexOperations) == 0 && len(c.MaintenanceOperations) == 0 && len(c.IndexIdempotency) == 0 && len(c.SearchProfiles) == 0 && len(c.SearchProfileVersions) == 0 && len(c.SearchProfileIdempotency) == 0 && len(c.Idempotency) == 0
}

func (c DomainCatalog) Normalize() DomainCatalog {
	if c.EmbeddingDefinitions == nil {
		c.EmbeddingDefinitions = map[definition.ID]definition.Definition{}
	}
	if c.EmbeddingDefinitionVersions == nil {
		c.EmbeddingDefinitionVersions = map[definition.VersionID]definition.Version{}
	}
	if c.Analyzers == nil {
		c.Analyzers = map[analyzercatalog.ID]analyzercatalog.Analyzer{}
	}
	if c.AnalyzerVersions == nil {
		c.AnalyzerVersions = map[analyzercatalog.VersionID]analyzercatalog.Version{}
	}
	if c.ReverseDependencies == nil {
		c.ReverseDependencies = map[string][]catalogmodel.ResourceIdentity{}
	}
	if c.AffectedIndexes == nil {
		c.AffectedIndexes = map[string][]catalogmodel.ResourceIdentity{}
	}
	if c.AppliedSchemaPlans == nil {
		c.AppliedSchemaPlans = map[string]AppliedSchemaPlan{}
	}
	if c.BackfillActions == nil {
		c.BackfillActions = map[string]SchemaBackfillAction{}
	}
	for id, action := range c.BackfillActions {
		// Backfill actions persisted before bounded leases existed represented
		// RUNNING with no owner/generation/expiry. Deterministically make only
		// that exact legacy shape reclaimable; partial/corrupt lease shapes still
		// fail validation closed.
		if action.State == SchemaBackfillRunning && action.LeaseOwner == "" && action.LeaseGeneration == 0 && action.LeaseExpireTime.IsZero() {
			action.State = SchemaBackfillFailed
			action.Diagnostic = "legacy running backfill requires lease reacquisition"
			action.NextAttemptTime = time.Time{}
			c.BackfillActions[id] = action
		}
	}
	if c.ClaimTombstones == nil {
		c.ClaimTombstones = map[string]catalogmodel.LocalClaimTombstone{}
	}
	if c.Indexes == nil {
		c.Indexes = map[indexmodel.IndexID]indexmodel.Index{}
	}
	if c.IndexVersions == nil {
		c.IndexVersions = map[indexmodel.IndexVersionID]indexmodel.Version{}
	}
	if c.SecurityPopulations == nil {
		c.SecurityPopulations = map[indexmodel.SecurityPopulationID]indexmodel.SecurityPopulation{}
	}
	if c.SecurityPopulationVersions == nil {
		c.SecurityPopulationVersions = map[indexmodel.SecurityPopulationVersionID]indexmodel.SecurityPopulationVersion{}
	}
	if c.IndexOperations == nil {
		c.IndexOperations = map[indexmodel.OperationID]indexmodel.OperationIntent{}
	}
	if c.MaintenanceOperations == nil {
		c.MaintenanceOperations = map[indexmodel.OperationID]indexmodel.MaintenanceOperation{}
	}
	if c.IndexIdempotency == nil {
		c.IndexIdempotency = map[string]indexmodel.IdempotencyRecord{}
	}
	if c.SearchProfiles == nil {
		c.SearchProfiles = map[profilemodel.ProfileID]profilemodel.Profile{}
	}
	if c.SearchProfileVersions == nil {
		c.SearchProfileVersions = map[profilemodel.VersionID]profilemodel.Version{}
	}
	if c.SearchProfileIdempotency == nil {
		c.SearchProfileIdempotency = map[string]profilemodel.IdempotencyRecord{}
	}
	if c.Idempotency == nil {
		c.Idempotency = map[string]string{}
	}
	return c
}

type AppliedSchemaPlan struct {
	PlanID                  string
	BaseRevision            uint64
	AppliedRevision         uint64
	PlanFingerprint         string
	ActiveSchemaFingerprint string
	IdempotencyDigest       string
	CreatedResources        []catalogmodel.ResourceIdentity
	ResolvedDependencies    []catalogmodel.ResolvedDependency
	BackfillActionIDs       []string
	ApplyTime               time.Time
}

type SchemaBackfillKind string

const (
	SchemaBackfillDynamicField SchemaBackfillKind = "DYNAMIC_FIELD"
	SchemaBackfillEmbedding    SchemaBackfillKind = "EMBEDDING"
)

type SchemaBackfillState string

const (
	SchemaBackfillPending   SchemaBackfillState = "PENDING"
	SchemaBackfillRunning   SchemaBackfillState = "RUNNING"
	SchemaBackfillComplete  SchemaBackfillState = "COMPLETE"
	SchemaBackfillFailed    SchemaBackfillState = "FAILED"
	SchemaBackfillCancelled SchemaBackfillState = "CANCELLED"
)

type SchemaBackfillAction struct {
	ID                  string
	PlanID              string
	Kind                SchemaBackfillKind
	Target              catalogmodel.ResourceIdentity
	DynamicPath         string
	DefinitionVersionID string
	State               SchemaBackfillState
	Checkpoint          string
	ProcessedCount      uint64
	FailedCount         uint64
	AttemptCount        uint32
	Diagnostic          string
	LeaseOwner          string
	LeaseGeneration     uint64
	LeaseExpireTime     time.Time
	NextAttemptTime     time.Time
	CreateRevision      uint64
	UpdateRevision      uint64
	CreateTime          time.Time
	UpdateTime          time.Time
}

type SchemaDefaults struct {
	EmbeddingTypeID                   string
	EmbeddingDefinitionVersionID      string
	AnalyzerVersionID                 string
	ManagedGenerationProfileVersionID string
	QueryInferenceProfileVersionID    string
	BudgetPolicyVersionID             string
}

type NodeType struct {
	ID            EntityTypeID
	Name          string
	PreviousNames []string
	Labels        []string
	Properties    []FieldSpec
	Payload       []FieldSpec
	Meta          []FieldSpec
	Indexing      IndexPolicy
	UI            UIHints
	Reserved      bool
}

type EdgeType struct {
	ID            EntityTypeID
	Name          string
	PreviousNames []string
	Labels        []string
	From          EndpointSpec
	To            EndpointSpec
	Properties    []FieldSpec
	Payload       []FieldSpec
	Meta          []FieldSpec
	Indexing      IndexPolicy
	Hierarchy     *HierarchyPolicy
	UI            UIHints
	Reserved      bool
}

type FieldSpec struct {
	ID                  FieldID
	Name                string
	PreviousNames       []string
	Type                FieldType
	Required            bool
	Repeated            bool
	EnumValues          []string
	Description         string
	AnalyzerVersionID   string
	PromotedDynamicPath string
	PromotionBackfill   bool
	Embedding           *FieldEmbedding
}

type FieldEmbedding struct {
	Enabled                           bool
	Key                               string
	EmbeddingTypeID                   string
	GenerationMode                    definition.GenerationMode
	Cardinality                       definition.SourceCardinality
	ManagedGenerationProfileVersionID string
	QueryInferenceProfileVersionID    string
	BudgetPolicyVersionID             string
	Backfill                          bool
}

type IndexTargetKind string

const (
	IndexTargetNode IndexTargetKind = "node"
	IndexTargetEdge IndexTargetKind = "edge"
)

type IndexKind string

const (
	IndexKindEquality IndexKind = "equality"
	IndexKindOrdered  IndexKind = "ordered"
)

type IndexSortDirection string

const (
	IndexSortDirectionAsc  IndexSortDirection = "asc"
	IndexSortDirectionDesc IndexSortDirection = "desc"
)

type FieldPath struct {
	Namespace string
	Name      string
}

type IndexDefinition struct {
	Name       string
	TargetKind IndexTargetKind
	TargetType string
	Labels     []string
	Field      FieldPath
	Kind       IndexKind
	Direction  IndexSortDirection
	Unique     bool
	Required   bool
}

type EndpointSpec struct {
	NodeTypes []string
	Labels    []string
}

type IndexPolicy struct {
	Enabled               bool
	Fields                []string
	FullText              bool
	Semantic              bool
	SemanticDirtyCooldown time.Duration
}

type HierarchyPolicy struct {
	Enabled      bool
	Acyclic      bool
	SingleParent bool
	SameDomain   bool
}

type SchemaPolicies struct {
	DefaultIndexing IndexPolicy
}

type UIHints struct {
	Icon        string
	Color       string
	DisplayName string
}

// Normalize fills defaults and trims type/label/field names.
func (s DomainSchema) Normalize() DomainSchema {
	s.Catalog = s.Catalog.Normalize()
	s.Defaults.EmbeddingTypeID = strings.TrimSpace(s.Defaults.EmbeddingTypeID)
	s.Defaults.EmbeddingDefinitionVersionID = strings.TrimSpace(s.Defaults.EmbeddingDefinitionVersionID)
	s.Defaults.AnalyzerVersionID = strings.TrimSpace(s.Defaults.AnalyzerVersionID)
	s.Defaults.ManagedGenerationProfileVersionID = strings.TrimSpace(s.Defaults.ManagedGenerationProfileVersionID)
	s.Defaults.QueryInferenceProfileVersionID = strings.TrimSpace(s.Defaults.QueryInferenceProfileVersionID)
	s.Defaults.BudgetPolicyVersionID = strings.TrimSpace(s.Defaults.BudgetPolicyVersionID)
	if s.Mode == "" {
		s.Mode = SchemaModePermissive
	}
	for i := range s.NodeTypes {
		s.NodeTypes[i].Name = strings.TrimSpace(s.NodeTypes[i].Name)
		s.NodeTypes[i].Labels = trimStrings(s.NodeTypes[i].Labels)
		s.NodeTypes[i].PreviousNames = trimStrings(s.NodeTypes[i].PreviousNames)
		normalizeFields(s.NodeTypes[i].Properties)
		normalizeFields(s.NodeTypes[i].Payload)
		normalizeFields(s.NodeTypes[i].Meta)
	}
	for i := range s.EdgeTypes {
		s.EdgeTypes[i].Name = strings.TrimSpace(s.EdgeTypes[i].Name)
		s.EdgeTypes[i].Labels = trimStrings(s.EdgeTypes[i].Labels)
		s.EdgeTypes[i].PreviousNames = trimStrings(s.EdgeTypes[i].PreviousNames)
		s.EdgeTypes[i].From.NodeTypes = trimStrings(s.EdgeTypes[i].From.NodeTypes)
		s.EdgeTypes[i].From.Labels = trimStrings(s.EdgeTypes[i].From.Labels)
		s.EdgeTypes[i].To.NodeTypes = trimStrings(s.EdgeTypes[i].To.NodeTypes)
		s.EdgeTypes[i].To.Labels = trimStrings(s.EdgeTypes[i].To.Labels)
		normalizeFields(s.EdgeTypes[i].Properties)
		normalizeFields(s.EdgeTypes[i].Payload)
		normalizeFields(s.EdgeTypes[i].Meta)
	}
	nodeLabels := map[string][]string{}
	for _, nt := range s.NodeTypes {
		nodeLabels[nt.Name] = append([]string(nil), nt.Labels...)
	}
	edgeLabels := map[string][]string{}
	for _, et := range s.EdgeTypes {
		edgeLabels[et.Name] = append([]string(nil), et.Labels...)
	}
	for i := range s.Indexes {
		idx := &s.Indexes[i]
		idx.Name = strings.TrimSpace(idx.Name)
		idx.TargetType = strings.TrimSpace(idx.TargetType)
		idx.Field.Namespace = strings.ToLower(strings.TrimSpace(idx.Field.Namespace))
		idx.Field.Name = strings.TrimSpace(idx.Field.Name)
		idx.TargetKind = IndexTargetKind(strings.ToLower(strings.TrimSpace(string(idx.TargetKind))))
		idx.Kind = IndexKind(strings.ToLower(strings.TrimSpace(string(idx.Kind))))
		idx.Direction = IndexSortDirection(strings.ToLower(strings.TrimSpace(string(idx.Direction))))
		if idx.Kind == "" {
			idx.Kind = IndexKindEquality
		}
		if idx.Kind == IndexKindOrdered && idx.Direction == "" {
			idx.Direction = IndexSortDirectionAsc
		}
		switch idx.TargetKind {
		case IndexTargetNode:
			idx.Labels = append([]string(nil), nodeLabels[idx.TargetType]...)
		case IndexTargetEdge:
			idx.Labels = append([]string(nil), edgeLabels[idx.TargetType]...)
		default:
			idx.Labels = trimStrings(idx.Labels)
		}
	}
	return s
}

func trimStrings(values []string) []string {
	out := values[:0]
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func normalizeFields(fields []FieldSpec) {
	for i := range fields {
		fields[i].Name = strings.TrimSpace(fields[i].Name)
		fields[i].PreviousNames = trimStrings(fields[i].PreviousNames)
		fields[i].AnalyzerVersionID = strings.TrimSpace(fields[i].AnalyzerVersionID)
		fields[i].PromotedDynamicPath = strings.TrimSpace(fields[i].PromotedDynamicPath)
		if fields[i].Embedding != nil {
			fields[i].Embedding.Key = strings.TrimSpace(fields[i].Embedding.Key)
			fields[i].Embedding.EmbeddingTypeID = strings.TrimSpace(fields[i].Embedding.EmbeddingTypeID)
			fields[i].Embedding.ManagedGenerationProfileVersionID = strings.TrimSpace(fields[i].Embedding.ManagedGenerationProfileVersionID)
			fields[i].Embedding.QueryInferenceProfileVersionID = strings.TrimSpace(fields[i].Embedding.QueryInferenceProfileVersionID)
			fields[i].Embedding.BudgetPolicyVersionID = strings.TrimSpace(fields[i].Embedding.BudgetPolicyVersionID)
			if fields[i].Embedding.Cardinality == "" {
				fields[i].Embedding.Cardinality = definition.SourceSingle
			}
			if fields[i].Embedding.GenerationMode == "" {
				fields[i].Embedding.GenerationMode = definition.GenerationExternal
			}
		}
	}
}
