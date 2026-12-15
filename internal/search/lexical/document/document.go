// Package document compiles immutable lexical index membership into stable,
// analyzed logical documents. It is isolated from the legacy path-based serving
// document and never falls back to legacy graph Content or Props fields.
package document

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
)

var (
	ErrInvalidPlan     = errors.New("lexical document: invalid plan")
	ErrInvalidDocument = errors.New("lexical document: invalid document")

	logicalDocumentNamespace = uuid.MustParse("4d74a29b-8f9c-5f80-a629-5988138ae51e")
	permissiveFieldNamespace = uuid.MustParse("cc20ed4d-2768-5b4a-bdb8-eb4a825cf8e6")
)

type Plan struct {
	DomainID                 string
	IndexVersionID           indexmodel.IndexVersionID
	CompatibilityFingerprint string
	projections              []compiledProjection
}

type compiledProjection struct {
	projectionID string
	entityKind   derivedmodel.EntityKind
	fields       []compiledField
}

type compiledField struct {
	configuration  indexmodel.LexicalFieldConfiguration
	source         schemamodel.FieldSpec
	wildcard       bool
	indexAnalyzer  lexicalanalyzer.CompiledVersion
	searchAnalyzer lexicalanalyzer.CompiledVersion
}

type Document struct {
	ID             string                  `json:"id"`
	ProjectionID   string                  `json:"projection_id"`
	OwnerKind      derivedmodel.EntityKind `json:"owner_kind"`
	OwnerID        string                  `json:"owner_id"`
	DomainID       string                  `json:"domain_id"`
	SourceRevision uint64                  `json:"source_revision"`
	Fields         []Field                 `json:"fields"`
}

type Field struct {
	LexicalFieldID                         string          `json:"lexical_field_id"`
	SourceFieldID                          string          `json:"source_field_id"`
	IndexAnalyzerVersionID                 string          `json:"index_analyzer_version_id"`
	SearchAnalyzerVersionID                string          `json:"search_analyzer_version_id"`
	IndexAnalyzerCompatibilityFingerprint  string          `json:"index_analyzer_compatibility_fingerprint"`
	SearchAnalyzerCompatibilityFingerprint string          `json:"search_analyzer_compatibility_fingerprint"`
	EmitPositions                          bool            `json:"emit_positions"`
	EmitOffsets                            bool            `json:"emit_offsets"`
	Length                                 uint32          `json:"length"`
	Values                                 []AnalyzedValue `json:"values,omitempty"`
}

type AnalyzedValue struct {
	Ordinal        uint32                          `json:"ordinal"`
	SourceRevision uint64                          `json:"source_revision"`
	Tokens         []lexicalanalyzer.PipelineToken `json:"tokens,omitempty"`
}

type sourceValue struct {
	value    string
	revision uint64
}

func PermissiveWildcardFieldID(domainID string, kind derivedmodel.EntityKind) (string, error) {
	domain, err := uuid.Parse(strings.TrimSpace(domainID))
	if err != nil || domain == uuid.Nil || (kind != derivedmodel.EntityKindNode && kind != derivedmodel.EntityKindEdge) {
		return "", fmt.Errorf("%w: domain UUID and entity kind are required", ErrInvalidPlan)
	}
	return uuid.NewSHA1(permissiveFieldNamespace, []byte(domain.String()+"\x00"+string(kind)+"\x00permissive-wildcard-v1")).String(), nil
}

func IsPermissiveWildcardFieldID(domainID string, kind derivedmodel.EntityKind, fieldID string) bool {
	wildcard, err := PermissiveWildcardFieldID(domainID, kind)
	return err == nil && wildcard == strings.TrimSpace(fieldID)
}

func LogicalDocumentID(projectionID string, kind derivedmodel.EntityKind, ownerID string) (string, error) {
	projection, err := uuid.Parse(strings.TrimSpace(projectionID))
	if err != nil || projection == uuid.Nil {
		return "", fmt.Errorf("%w: projection_id must be a UUID", ErrInvalidDocument)
	}
	owner, err := uuid.Parse(strings.TrimSpace(ownerID))
	if err != nil || owner == uuid.Nil || (kind != derivedmodel.EntityKindNode && kind != derivedmodel.EntityKindEdge) {
		return "", fmt.Errorf("%w: owner UUID and entity kind are required", ErrInvalidDocument)
	}
	return uuid.NewSHA1(logicalDocumentNamespace, []byte(projection.String()+"\x00"+string(kind)+"\x00"+owner.String())).String(), nil
}

func Compile(schema schemamodel.DomainSchema, version indexmodel.Version) (*Plan, error) {
	schema = schema.Normalize()
	version = version.Normalized()
	if schema.DomainID == uuid.Nil || strings.TrimSpace(version.DomainID) != schema.DomainID.String() || version.Kind != indexmodel.KindLexical || len(version.Membership.LexicalProjections) == 0 {
		return nil, fmt.Errorf("%w: lexical version and matching domain schema are required", ErrInvalidPlan)
	}
	versionID, err := uuid.Parse(strings.TrimSpace(string(version.ID)))
	if err != nil || versionID == uuid.Nil || strings.TrimSpace(version.SpaceID) == "" {
		return nil, fmt.Errorf("%w: index version identity and space scope are required", ErrInvalidPlan)
	}

	sources, err := compileSourceFields(schema)
	if err != nil {
		return nil, err
	}
	analyzers := make(map[analyzercatalog.VersionID]lexicalanalyzer.CompiledVersion)
	compileAnalyzer := func(id string) (lexicalanalyzer.CompiledVersion, error) {
		versionID := analyzercatalog.VersionID(strings.TrimSpace(id))
		if compiled, ok := analyzers[versionID]; ok {
			return compiled, nil
		}
		catalogVersion, ok := schema.Catalog.AnalyzerVersions[versionID]
		if !ok || catalogVersion.SpaceID != version.SpaceID || catalogVersion.DomainID != version.DomainID {
			return lexicalanalyzer.CompiledVersion{}, fmt.Errorf("%w: analyzer version %s is unavailable in the index scope", ErrInvalidPlan, id)
		}
		compiled, err := lexicalanalyzer.CompileVersion(catalogVersion)
		if err != nil {
			return lexicalanalyzer.CompiledVersion{}, fmt.Errorf("%w: analyzer version %s: %v", ErrInvalidPlan, id, err)
		}
		analyzers[versionID] = compiled
		return compiled, nil
	}

	plan := &Plan{DomainID: schema.DomainID.String(), IndexVersionID: version.ID}
	projectionIDs := make(map[string]struct{}, len(version.Membership.LexicalProjections))
	lexicalFieldIDs := make(map[string]struct{})
	for _, projection := range version.Membership.LexicalProjections {
		projectionID, err := uuid.Parse(projection.ProjectionID)
		if err != nil || projectionID == uuid.Nil || (projection.EntityKind != derivedmodel.EntityKindNode && projection.EntityKind != derivedmodel.EntityKindEdge) || len(projection.Fields) == 0 {
			return nil, fmt.Errorf("%w: projection identity, entity kind and fields are required", ErrInvalidPlan)
		}
		if _, duplicate := projectionIDs[projection.ProjectionID]; duplicate {
			return nil, fmt.Errorf("%w: projection_id %s is duplicated", ErrInvalidPlan, projection.ProjectionID)
		}
		projectionIDs[projection.ProjectionID] = struct{}{}
		compiledProjection := compiledProjection{projectionID: projection.ProjectionID, entityKind: projection.EntityKind}
		for _, field := range projection.Fields {
			identities := []struct {
				name  string
				value string
			}{
				{"lexical_field_id", field.LexicalFieldID},
				{"source_field_id", field.SourceFieldID},
				{"index_analyzer_version_id", field.IndexAnalyzerVersionID},
				{"search_analyzer_version_id", field.SearchAnalyzerVersionID},
			}
			for _, identity := range identities {
				id, err := uuid.Parse(identity.value)
				if err != nil || id == uuid.Nil {
					return nil, fmt.Errorf("%w: %s must be a non-nil UUID", ErrInvalidPlan, identity.name)
				}
			}
			if _, duplicate := lexicalFieldIDs[field.LexicalFieldID]; duplicate {
				return nil, fmt.Errorf("%w: lexical_field_id %s is duplicated", ErrInvalidPlan, field.LexicalFieldID)
			}
			lexicalFieldIDs[field.LexicalFieldID] = struct{}{}
			if len(lexicalFieldIDs) > int(lexicalsegment.MaximumLexicalFields) {
				return nil, fmt.Errorf("%w: lexical field count exceeds %d", ErrInvalidPlan, lexicalsegment.MaximumLexicalFields)
			}
			key := sourceKey(projection.EntityKind, field.SourceFieldID)
			source, ok := sources[key]
			wildcard := false
			if !ok && IsPermissiveWildcardFieldID(schema.DomainID.String(), projection.EntityKind, field.SourceFieldID) {
				if schema.Mode != schemamodel.SchemaModePermissive {
					return nil, fmt.Errorf("%w: permissive wildcard source requires a permissive schema", ErrInvalidPlan)
				}
				source = schemamodel.FieldSpec{ID: uuid.MustParse(field.SourceFieldID), Type: schemamodel.FieldTypeString, Repeated: true}
				wildcard = true
				ok = true
			}
			if !ok || source.Type != schemamodel.FieldTypeString {
				return nil, fmt.Errorf("%w: lexical source field %s must resolve to a string field", ErrInvalidPlan, field.SourceFieldID)
			}
			indexAnalyzer, err := compileAnalyzer(field.IndexAnalyzerVersionID)
			if err != nil {
				return nil, err
			}
			searchAnalyzer, err := compileAnalyzer(field.SearchAnalyzerVersionID)
			if err != nil {
				return nil, err
			}
			if field.EmitPositions && !indexAnalyzer.Index.EmitsPositions() || field.EmitOffsets && !indexAnalyzer.Index.EmitsOffsets() || field.EmitPositions && !searchAnalyzer.Search.EmitsPositions() || field.EmitOffsets && !searchAnalyzer.Search.EmitsOffsets() {
				return nil, fmt.Errorf("%w: analyzer bindings do not emit required positions or offsets", ErrInvalidPlan)
			}
			compiledProjection.fields = append(compiledProjection.fields, compiledField{configuration: field, source: source, wildcard: wildcard, indexAnalyzer: indexAnalyzer, searchAnalyzer: searchAnalyzer})
		}
		plan.projections = append(plan.projections, compiledProjection)
	}
	fingerprint, err := planFingerprint(*plan)
	if err != nil {
		return nil, err
	}
	plan.CompatibilityFingerprint = fingerprint
	return plan, nil
}

func (p *Plan) BuildNode(node graphmodel.Node) ([]Document, error) {
	return p.build(derivedmodel.EntityKindNode, node.ID.String(), node.DomainID.String(), node.EntityRevision, node.DataRevisions, node.CanonicalFields)
}

func (p *Plan) BuildEdge(edge graphmodel.Edge) ([]Document, error) {
	return p.build(derivedmodel.EntityKindEdge, edge.ID.String(), edge.DomainID.String(), edge.EntityRevision, edge.DataRevisions, edge.CanonicalFields)
}

func (p *Plan) build(kind derivedmodel.EntityKind, ownerID, domainID string, sourceRevision uint64, revisions map[string]uint64, canonical map[string]any) ([]Document, error) {
	if p == nil || strings.TrimSpace(domainID) != p.DomainID || sourceRevision == 0 {
		return nil, fmt.Errorf("%w: entity scope and source revision must match the plan", ErrInvalidDocument)
	}
	owner, err := uuid.Parse(ownerID)
	if err != nil || owner == uuid.Nil {
		return nil, fmt.Errorf("%w: owner_id must be a non-nil UUID", ErrInvalidDocument)
	}
	out := make([]Document, 0, len(p.projections))
	for _, projection := range p.projections {
		if projection.entityKind != kind {
			continue
		}
		documentID, err := LogicalDocumentID(projection.projectionID, kind, ownerID)
		if err != nil {
			return nil, err
		}
		document := Document{ID: documentID, ProjectionID: projection.projectionID, OwnerKind: kind, OwnerID: ownerID, DomainID: domainID, SourceRevision: sourceRevision}
		var admittedBytes uint64
		var tokenCount uint64
		for _, compiled := range projection.fields {
			field := Field{
				LexicalFieldID:                         compiled.configuration.LexicalFieldID,
				SourceFieldID:                          compiled.configuration.SourceFieldID,
				IndexAnalyzerVersionID:                 compiled.configuration.IndexAnalyzerVersionID,
				SearchAnalyzerVersionID:                compiled.configuration.SearchAnalyzerVersionID,
				IndexAnalyzerCompatibilityFingerprint:  compiled.indexAnalyzer.CompatibilityFingerprint,
				SearchAnalyzerCompatibilityFingerprint: compiled.searchAnalyzer.CompatibilityFingerprint,
				EmitPositions:                          compiled.configuration.EmitPositions,
				EmitOffsets:                            compiled.configuration.EmitOffsets,
			}
			values, err := collectSourceValues(kind, ownerID, sourceRevision, compiled, revisions, canonical)
			if err != nil {
				return nil, err
			}
			if len(values) > int(lexicalsegment.MaximumValuesPerField) {
				return nil, fmt.Errorf("%w: field value count exceeds %d", ErrInvalidDocument, lexicalsegment.MaximumValuesPerField)
			}
			for ordinal, value := range values {
				admittedBytes += uint64(len(value.value))
				if admittedBytes > lexicalsegment.MaximumMutableDocumentBytes {
					return nil, fmt.Errorf("%w: admitted source bytes exceed %d", ErrInvalidDocument, lexicalsegment.MaximumMutableDocumentBytes)
				}
				tokens, err := compiled.indexAnalyzer.Index.Analyze(value.value)
				if err != nil {
					return nil, fmt.Errorf("%w: analyze lexical field %s: %v", ErrInvalidDocument, compiled.configuration.LexicalFieldID, err)
				}
				for index := range tokens {
					if !compiled.configuration.EmitPositions {
						tokens[index].Position = 0
						tokens[index].PositionIncrement = 0
					}
					if !compiled.configuration.EmitOffsets {
						tokens[index].StartByte = 0
						tokens[index].EndByte = 0
					}
					admittedBytes += uint64(len(tokens[index].Term)) + 32
				}
				tokenCount += uint64(len(tokens))
				if tokenCount > uint64(lexicalsegment.MaximumTokensPerDocument) || admittedBytes > lexicalsegment.MaximumMutableDocumentBytes {
					return nil, fmt.Errorf("%w: analyzed document exceeds the token or memory bound", ErrInvalidDocument)
				}
				field.Length += uint32(len(tokens))
				field.Values = append(field.Values, AnalyzedValue{Ordinal: uint32(ordinal), SourceRevision: value.revision, Tokens: tokens})
			}
			document.Fields = append(document.Fields, field)
		}
		if len(document.Fields) > int(lexicalsegment.MaximumFieldsPerDocument) {
			return nil, fmt.Errorf("%w: field count exceeds %d", ErrInvalidDocument, lexicalsegment.MaximumFieldsPerDocument)
		}
		out = append(out, document)
	}
	return out, nil
}

func Digest(value Document) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:]), nil
}

func compileSourceFields(schema schemamodel.DomainSchema) (map[string]schemamodel.FieldSpec, error) {
	out := make(map[string]schemamodel.FieldSpec)
	add := func(kind derivedmodel.EntityKind, fields ...[]schemamodel.FieldSpec) error {
		for _, group := range fields {
			for _, field := range group {
				key := sourceKey(kind, field.ID.String())
				if _, duplicate := out[key]; duplicate {
					return fmt.Errorf("%w: stable source field %s is duplicated", ErrInvalidPlan, field.ID)
				}
				out[key] = field
			}
		}
		return nil
	}
	for _, entity := range schema.NodeTypes {
		if err := add(derivedmodel.EntityKindNode, entity.Properties, entity.Payload, entity.Meta); err != nil {
			return nil, err
		}
	}
	for _, entity := range schema.EdgeTypes {
		if err := add(derivedmodel.EntityKindEdge, entity.Properties, entity.Payload, entity.Meta); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func collectSourceValues(kind derivedmodel.EntityKind, ownerID string, fallbackRevision uint64, field compiledField, revisions map[string]uint64, canonical map[string]any) ([]sourceValue, error) {
	if len(canonical) > int(lexicalsegment.MaximumValuesPerField) {
		return nil, fmt.Errorf("%w: canonical field count exceeds %d", ErrInvalidDocument, lexicalsegment.MaximumValuesPerField)
	}
	keys := make([]string, 0, len(canonical))
	for key := range canonical {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var out []sourceValue
	var admittedBytes uint64
	appendValue := func(value string, revision uint64) error {
		if len(out) >= int(lexicalsegment.MaximumValuesPerField) {
			return fmt.Errorf("%w: field value count exceeds %d", ErrInvalidDocument, lexicalsegment.MaximumValuesPerField)
		}
		if len(value) > int(lexicalsegment.MaximumSourceValueBytes) {
			return fmt.Errorf("%w: source value exceeds %d bytes", ErrInvalidDocument, lexicalsegment.MaximumSourceValueBytes)
		}
		admittedBytes += uint64(len(value))
		if admittedBytes > lexicalsegment.MaximumMutableDocumentBytes {
			return fmt.Errorf("%w: source values exceed %d admitted bytes", ErrInvalidDocument, lexicalsegment.MaximumMutableDocumentBytes)
		}
		out = append(out, sourceValue{value: value, revision: revision})
		return nil
	}
	for _, key := range keys {
		ref, err := derivedmodel.ParseDataRefKey(key)
		if err != nil || ref.EntityKind != kind || ref.EntityID != ownerID {
			continue
		}
		if field.wildcard {
			if ref.DynamicPath == "" || (ref.Kind != derivedmodel.DataKindProperty && ref.Kind != derivedmodel.DataKindPayload) {
				continue
			}
			revision := fieldSourceRevision(revisions, key, fallbackRevision)
			if err := walkDynamicStrings(canonical[key], func(value string) error { return appendValue(value, revision) }); err != nil {
				return nil, err
			}
			continue
		}
		if ref.FieldID != field.configuration.SourceFieldID {
			continue
		}
		values, err := declaredStrings(canonical[key], field.source.Repeated)
		if err != nil {
			return nil, fmt.Errorf("%w: source field %s value does not match schema cardinality", ErrInvalidDocument, field.configuration.SourceFieldID)
		}
		revision := fieldSourceRevision(revisions, key, fallbackRevision)
		for _, value := range values {
			if err := appendValue(value, revision); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

func declaredStrings(value any, repeated bool) ([]string, error) {
	if value == nil {
		return nil, nil
	}
	if !repeated {
		text, ok := value.(string)
		if !ok {
			return nil, ErrInvalidDocument
		}
		return []string{text}, nil
	}
	switch values := value.(type) {
	case []string:
		if len(values) > int(lexicalsegment.MaximumValuesPerField) {
			return nil, ErrInvalidDocument
		}
		return values, nil
	case []any:
		if len(values) > int(lexicalsegment.MaximumValuesPerField) {
			return nil, ErrInvalidDocument
		}
		out := make([]string, 0, len(values))
		for _, value := range values {
			text, ok := value.(string)
			if !ok {
				return nil, ErrInvalidDocument
			}
			out = append(out, text)
		}
		return out, nil
	default:
		return nil, ErrInvalidDocument
	}
}

func walkDynamicStrings(value any, visit func(string) error) error {
	switch value := value.(type) {
	case string:
		return visit(value)
	case []string:
		for _, item := range value {
			if err := visit(item); err != nil {
				return err
			}
		}
	case []any:
		for _, item := range value {
			if err := walkDynamicStrings(item, visit); err != nil {
				return err
			}
		}
	case map[string]any:
		if len(value) > int(lexicalsegment.MaximumValuesPerField) {
			return fmt.Errorf("%w: dynamic map exceeds the accepted entry bound", ErrInvalidDocument)
		}
		keys := make([]string, 0, len(value))
		for key := range value {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			if err := walkDynamicStrings(value[key], visit); err != nil {
				return err
			}
		}
	}
	return nil
}

func fieldSourceRevision(revisions map[string]uint64, key string, fallback uint64) uint64 {
	if revision := revisions[key]; revision != 0 {
		return revision
	}
	return fallback
}

func sourceKey(kind derivedmodel.EntityKind, fieldID string) string {
	return string(kind) + "\x00" + strings.TrimSpace(fieldID)
}

func planFingerprint(plan Plan) (string, error) {
	type fingerprintField struct {
		Configuration  indexmodel.LexicalFieldConfiguration `json:"configuration"`
		SourceType     schemamodel.FieldType                `json:"source_type"`
		Repeated       bool                                 `json:"repeated"`
		Wildcard       bool                                 `json:"wildcard"`
		IndexAnalyzer  string                               `json:"index_analyzer"`
		SearchAnalyzer string                               `json:"search_analyzer"`
	}
	type fingerprintProjection struct {
		ProjectionID string                  `json:"projection_id"`
		EntityKind   derivedmodel.EntityKind `json:"entity_kind"`
		Fields       []fingerprintField      `json:"fields"`
	}
	payload := struct {
		Runtime        string                    `json:"runtime"`
		DomainID       string                    `json:"domain_id"`
		IndexVersionID indexmodel.IndexVersionID `json:"index_version_id"`
		Projections    []fingerprintProjection   `json:"projections"`
	}{Runtime: lexicalanalyzer.PipelineRuntimeVersion, DomainID: plan.DomainID, IndexVersionID: plan.IndexVersionID}
	for _, projection := range plan.projections {
		value := fingerprintProjection{ProjectionID: projection.projectionID, EntityKind: projection.entityKind}
		for _, field := range projection.fields {
			value.Fields = append(value.Fields, fingerprintField{Configuration: field.configuration, SourceType: field.source.Type, Repeated: field.source.Repeated, Wildcard: field.wildcard, IndexAnalyzer: field.indexAnalyzer.CompatibilityFingerprint, SearchAnalyzer: field.searchAnalyzer.CompatibilityFingerprint})
		}
		payload.Projections = append(payload.Projections, value)
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:]), nil
}
