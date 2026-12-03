package storage

import (
	"context"
	"sync"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	graph "github.com/myceldb/mycel/internal/graph/model"
	schema "github.com/myceldb/mycel/internal/schema/model"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
)

// Store persists active domain schemas.
type Store interface {
	GetDomainSchema(ctx context.Context, domainID graph.DomainID) (schema.DomainSchema, error)
	PutDomainSchema(ctx context.Context, schema schema.DomainSchema) error
	DeleteDomainSchema(ctx context.Context, domainID graph.DomainID) error
	ListDomainSchemas(ctx context.Context) ([]schema.DomainSchema, error)
}

// MemoryStore is an in-memory schema store suitable for daemon tests and the
// initial subsystem skeleton. Durable storage can implement Store later.
type MemoryStore struct {
	mu      sync.RWMutex
	schemas map[graph.DomainID]schema.DomainSchema
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{schemas: map[graph.DomainID]schema.DomainSchema{}}
}

func (s *MemoryStore) GetDomainSchema(ctx context.Context, domainID graph.DomainID) (schema.DomainSchema, error) {
	if err := ctx.Err(); err != nil {
		return schema.DomainSchema{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	value, ok := s.schemas[domainID]
	if !ok {
		return schema.DomainSchema{}, schema.ErrNotFound
	}
	return cloneSchema(value), nil
}

func (s *MemoryStore) ListDomainSchemas(ctx context.Context) ([]schema.DomainSchema, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]schema.DomainSchema, 0, len(s.schemas))
	for _, value := range s.schemas {
		out = append(out, cloneSchema(value))
	}
	return out, nil
}

func (s *MemoryStore) PutDomainSchema(ctx context.Context, value schema.DomainSchema) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.schemas == nil {
		s.schemas = map[graph.DomainID]schema.DomainSchema{}
	}
	s.schemas[value.DomainID] = cloneSchema(value)
	return nil
}

func (s *MemoryStore) DeleteDomainSchema(ctx context.Context, domainID graph.DomainID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.schemas[domainID]; !ok {
		return schema.ErrNotFound
	}
	delete(s.schemas, domainID)
	return nil
}

func cloneSchema(value schema.DomainSchema) schema.DomainSchema {
	value.NodeTypes = append([]schema.NodeType(nil), value.NodeTypes...)
	for i := range value.NodeTypes {
		value.NodeTypes[i].Labels = append([]string(nil), value.NodeTypes[i].Labels...)
		value.NodeTypes[i].Properties = cloneFields(value.NodeTypes[i].Properties)
		value.NodeTypes[i].Payload = cloneFields(value.NodeTypes[i].Payload)
		value.NodeTypes[i].Meta = cloneFields(value.NodeTypes[i].Meta)
	}
	value.Indexes = append([]schema.IndexDefinition(nil), value.Indexes...)
	for i := range value.Indexes {
		value.Indexes[i].Labels = append([]string(nil), value.Indexes[i].Labels...)
	}
	value.Catalog = cloneDomainCatalog(value.Catalog)
	value.EdgeTypes = append([]schema.EdgeType(nil), value.EdgeTypes...)
	for i := range value.EdgeTypes {
		value.EdgeTypes[i].Labels = append([]string(nil), value.EdgeTypes[i].Labels...)
		value.EdgeTypes[i].From.NodeTypes = append([]string(nil), value.EdgeTypes[i].From.NodeTypes...)
		value.EdgeTypes[i].From.Labels = append([]string(nil), value.EdgeTypes[i].From.Labels...)
		value.EdgeTypes[i].To.NodeTypes = append([]string(nil), value.EdgeTypes[i].To.NodeTypes...)
		value.EdgeTypes[i].To.Labels = append([]string(nil), value.EdgeTypes[i].To.Labels...)
		value.EdgeTypes[i].Properties = cloneFields(value.EdgeTypes[i].Properties)
		value.EdgeTypes[i].Payload = cloneFields(value.EdgeTypes[i].Payload)
		value.EdgeTypes[i].Meta = cloneFields(value.EdgeTypes[i].Meta)
		if value.EdgeTypes[i].Hierarchy != nil {
			copy := *value.EdgeTypes[i].Hierarchy
			value.EdgeTypes[i].Hierarchy = &copy
		}
	}
	return value
}

func cloneFields(input []schema.FieldSpec) []schema.FieldSpec {
	out := append([]schema.FieldSpec(nil), input...)
	for index := range out {
		out[index].PreviousNames = append([]string(nil), input[index].PreviousNames...)
		out[index].EnumValues = append([]string(nil), input[index].EnumValues...)
		if input[index].Embedding != nil {
			copy := *input[index].Embedding
			out[index].Embedding = &copy
		}
	}
	return out
}

func cloneDomainCatalog(input schema.DomainCatalog) schema.DomainCatalog {
	out := schema.DomainCatalog{Revision: input.Revision, EmbeddingDefinitions: make(map[definition.ID]definition.Definition, len(input.EmbeddingDefinitions)), EmbeddingDefinitionVersions: make(map[definition.VersionID]definition.Version, len(input.EmbeddingDefinitionVersions)), Analyzers: make(map[analyzercatalog.ID]analyzercatalog.Analyzer, len(input.Analyzers)), AnalyzerVersions: make(map[analyzercatalog.VersionID]analyzercatalog.Version, len(input.AnalyzerVersions)), Usage: append([]catalogmodel.UsageReference(nil), input.Usage...), ReverseDependencies: make(map[string][]catalogmodel.ResourceIdentity, len(input.ReverseDependencies)), AffectedIndexes: make(map[string][]catalogmodel.ResourceIdentity, len(input.AffectedIndexes)), AppliedSchemaPlans: make(map[string]schema.AppliedSchemaPlan, len(input.AppliedSchemaPlans)), BackfillActions: make(map[string]schema.SchemaBackfillAction, len(input.BackfillActions)), ClaimTombstones: make(map[string]catalogmodel.LocalClaimTombstone, len(input.ClaimTombstones)), Idempotency: make(map[string]string, len(input.Idempotency))}
	for id, item := range input.EmbeddingDefinitions {
		item.Labels = cloneCatalogStrings(item.Labels)
		out.EmbeddingDefinitions[id] = item
	}
	for id, item := range input.EmbeddingDefinitionVersions {
		item.FieldBindings = append([]definition.FieldBinding(nil), item.FieldBindings...)
		item.ResolvedDependencies = append([]catalogmodel.ResolvedDependency(nil), item.ResolvedDependencies...)
		item.ResolvedParameters = cloneCatalogParameters(item.ResolvedParameters)
		item.Diagnostics = cloneCatalogDiagnostics(item.Diagnostics)
		out.EmbeddingDefinitionVersions[id] = item
	}
	for id, item := range input.Analyzers {
		item.Labels = cloneCatalogStrings(item.Labels)
		out.Analyzers[id] = item
	}
	for id, item := range input.AnalyzerVersions {
		item.IndexPipeline = cloneCatalogPipeline(item.IndexPipeline)
		item.SearchPipeline = cloneCatalogPipeline(item.SearchPipeline)
		item.ResolvedDependencies = append([]catalogmodel.ResolvedDependency(nil), item.ResolvedDependencies...)
		item.Diagnostics = cloneCatalogDiagnostics(item.Diagnostics)
		out.AnalyzerVersions[id] = item
	}
	for key, identities := range input.ReverseDependencies {
		out.ReverseDependencies[key] = append([]catalogmodel.ResourceIdentity(nil), identities...)
	}
	for key, identities := range input.AffectedIndexes {
		out.AffectedIndexes[key] = append([]catalogmodel.ResourceIdentity(nil), identities...)
	}
	for id, item := range input.AppliedSchemaPlans {
		item.CreatedResources = append([]catalogmodel.ResourceIdentity(nil), item.CreatedResources...)
		item.ResolvedDependencies = append([]catalogmodel.ResolvedDependency(nil), item.ResolvedDependencies...)
		item.BackfillActionIDs = append([]string(nil), item.BackfillActionIDs...)
		out.AppliedSchemaPlans[id] = item
	}
	for id, item := range input.BackfillActions {
		out.BackfillActions[id] = item
	}
	for id, item := range input.ClaimTombstones {
		out.ClaimTombstones[id] = item
	}
	for id, digest := range input.Idempotency {
		out.Idempotency[id] = digest
	}
	return out
}

func cloneCatalogPipeline(input analyzercatalog.Pipeline) analyzercatalog.Pipeline {
	out := input
	out.CharacterFilters = append([]analyzercatalog.Component(nil), input.CharacterFilters...)
	out.TokenFilters = append([]analyzercatalog.Component(nil), input.TokenFilters...)
	for index := range out.CharacterFilters {
		out.CharacterFilters[index].Parameters = cloneCatalogParameters(out.CharacterFilters[index].Parameters)
	}
	out.Tokenizer.Parameters = cloneCatalogParameters(out.Tokenizer.Parameters)
	for index := range out.TokenFilters {
		out.TokenFilters[index].Parameters = cloneCatalogParameters(out.TokenFilters[index].Parameters)
	}
	return out
}

func cloneCatalogParameters(input map[string]catalogmodel.ParameterValue) map[string]catalogmodel.ParameterValue {
	if input == nil {
		return nil
	}
	out := make(map[string]catalogmodel.ParameterValue, len(input))
	for key, value := range input {
		value.StringList = append([]string(nil), value.StringList...)
		out[key] = value
	}
	return out
}

func cloneCatalogDiagnostics(input []catalogmodel.ValidationDiagnostic) []catalogmodel.ValidationDiagnostic {
	out := append([]catalogmodel.ValidationDiagnostic(nil), input...)
	for index := range out {
		out[index].Metadata = cloneCatalogStrings(out[index].Metadata)
	}
	return out
}

func cloneCatalogStrings(input map[string]string) map[string]string {
	if input == nil {
		return nil
	}
	out := make(map[string]string, len(input))
	for key, value := range input {
		out[key] = value
	}
	return out
}
