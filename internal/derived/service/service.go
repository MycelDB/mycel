package service

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
)

type Authority interface {
	EnsureLinearizableEmbeddingRead(ctx context.Context, spaceID string) error
	CommittedGraphEventsAfter(ctx context.Context, spaceID, domainID string, afterRevision uint64) ([]graphchange.CommittedEvent, error)
	ReadDerivedDomainSnapshot(ctx context.Context, spaceID, domainID string, revision uint64) ([]graphmodel.Node, []graphmodel.Edge, uint64, error)
	ReadDomainSchemaAtTransaction(ctx context.Context, spaceID string, domainID graphmodel.DomainID, revision uint64) (schemamodel.DomainSchema, uint64, error)
	ListEmbeddingSetsTransaction(ctx context.Context, spaceID, domainID string, revision uint64) ([]embeddingmodel.Set, uint64, error)
	EmbeddingSetSecurityVisible(ctx context.Context, spaceID, domainID string, set embeddingmodel.Set) (bool, error)
}

type SourceValue struct {
	Ref         derivedmodel.DataRef
	Revision    derivedmodel.DomainRevision
	Fingerprint []byte
	Value       any
}

type Invalidation struct {
	Work           WorkEvidence
	ChangedSources []derivedmodel.DataRef
	Revision       uint64
	Reason         string
	InvalidateTime time.Time
}

type WorkFilter struct {
	DefinitionVersionID definitionmodel.VersionID
	GenerationModes     map[definitionmodel.GenerationMode]bool
	Freshness           map[derivedmodel.Freshness]bool
	Owner               *embeddingmodel.Owner
}

type Module struct {
	authority Authority
	tokens    *TokenManager
}

func NewModule(authority Authority, tokens *TokenManager) (*Module, error) {
	if authority == nil || tokens == nil {
		return nil, errors.New("derived data authority and token manager are required")
	}
	return &Module{authority: authority, tokens: tokens}, nil
}

func (m *Module) EnsureLinearizableRead(ctx context.Context, spaceID string) error {
	return m.authority.EnsureLinearizableEmbeddingRead(ctx, spaceID)
}

func (m *Module) CurrentRevision(ctx context.Context, spaceID, domainID string) (uint64, error) {
	_, revision, err := m.authority.ListEmbeddingSetsTransaction(ctx, spaceID, domainID, 0)
	return revision, err
}

func (m *Module) ListWork(ctx context.Context, spaceID, domainID string, revision uint64, filter WorkFilter) ([]WorkEvidence, error) {
	spaceID = strings.TrimSpace(spaceID)
	domainID = strings.TrimSpace(domainID)
	parsedDomain, err := uuid.Parse(domainID)
	if err != nil || spaceID == "" || revision == 0 {
		return nil, errors.New("space_id, domain_id, and revision are required")
	}
	nodes, edges, servedRevision, err := m.authority.ReadDerivedDomainSnapshot(ctx, spaceID, domainID, revision)
	if err != nil {
		return nil, err
	}
	if servedRevision != revision {
		return nil, errors.New("derived data snapshot revision changed")
	}
	schema, _, err := m.authority.ReadDomainSchemaAtTransaction(ctx, spaceID, graphmodel.DomainID(parsedDomain), revision)
	if err != nil {
		if errors.Is(err, schemamodel.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	sets, setRevision, err := m.authority.ListEmbeddingSetsTransaction(ctx, spaceID, domainID, revision)
	if err != nil {
		return nil, err
	}
	if setRevision != revision {
		return nil, errors.New("embedding set snapshot revision changed")
	}
	published, err := publishedSetsByIdentity(sets)
	if err != nil {
		return nil, err
	}
	highestGenerations := highestSetGenerationsByIdentity(sets)
	versions := activeDefinitionVersions(schema, filter.DefinitionVersionID)
	slog.Warn("diagnostic derived list work", "space_id", spaceID, "domain_id", domainID, "revision", revision, "nodes", len(nodes), "edges", len(edges), "sets", len(sets), "versions", len(versions), "definition_version_id", filter.DefinitionVersionID)
	work := make([]WorkEvidence, 0)
	for _, version := range versions {
		if len(filter.GenerationModes) != 0 && !filter.GenerationModes[version.GenerationMode] {
			continue
		}
		candidates := definitionCandidates(schema, version, nodes, edges)
		for _, candidate := range candidates {
			if filter.Owner != nil && *filter.Owner != candidate.owner {
				continue
			}
			sources, _, invalid, err := sourcesForCandidate(domainID, version, candidate)
			if err != nil {
				return nil, err
			}
			key := publicationKey(candidate.owner, version.ID)
			current := published[key]
			freshness := derivedmodel.FreshnessMissing
			if invalid {
				freshness = derivedmodel.FreshnessInvalid
			} else if current.ID != "" {
				if current.EmbeddingTypeID != catalogmodel.EmbeddingTypeID(version.EmbeddingTypeID) || current.EmbeddingTypeFingerprint != version.EmbeddingTypeFingerprint {
					freshness = derivedmodel.FreshnessInvalid
				} else if sameSourceSnapshot(current.Sources, sources) {
					freshness = derivedmodel.FreshnessCurrent
				} else {
					freshness = derivedmodel.FreshnessStale
				}
			}
			if freshness == derivedmodel.FreshnessCurrent || (len(filter.Freshness) != 0 && !filter.Freshness[freshness]) {
				continue
			}
			generation := highestGenerations[key] + 1
			cardinality, required := definitionRequirements(version)
			var expected *uint64
			if cardinality == definitionmodel.SourceSingle {
				one := uint64(1)
				expected = &one
			}
			createTime, updateTime := candidate.times()
			work = append(work, WorkEvidence{SpaceID: spaceID, DomainID: domainID, Owner: candidate.owner, DefinitionVersionID: version.ID, EmbeddingTypeID: version.EmbeddingTypeID, EmbeddingTypeFingerprint: version.EmbeddingTypeFingerprint, GenerationMode: version.GenerationMode, Cardinality: cardinality, Required: required, Freshness: freshness, Sources: sources, CurrentEmbeddingSetID: current.ID, NextGeneration: generation, ExpectedCount: expected, WorkRevision: revision, CreateTime: createTime, UpdateTime: updateTime})
		}
	}
	sort.Slice(work, func(i, j int) bool {
		if work[i].DefinitionVersionID != work[j].DefinitionVersionID {
			return work[i].DefinitionVersionID < work[j].DefinitionVersionID
		}
		if work[i].Owner.EntityKind != work[j].Owner.EntityKind {
			return work[i].Owner.EntityKind < work[j].Owner.EntityKind
		}
		return work[i].Owner.EntityID < work[j].Owner.EntityID
	})
	return work, nil
}

func (m *Module) IssueInvalidationCursor(ctx context.Context, spaceID, domainID string, afterRevision uint64, afterKey string, sequence uint64, filterDigest string) ([]byte, time.Time, error) {
	return m.tokens.IssueInvalidationCursor(ctx, spaceID, domainID, afterRevision, afterKey, sequence, filterDigest)
}

func (m *Module) ParseInvalidationCursor(ctx context.Context, raw []byte, spaceID, domainID, filterDigest string) (InvalidationCursorEvidence, error) {
	return m.tokens.ParseInvalidationCursor(ctx, raw, spaceID, domainID, filterDigest)
}

func (m *Module) InvalidationsAfter(ctx context.Context, spaceID, domainID string, afterRevision uint64, filter WorkFilter) ([]Invalidation, error) {
	events, err := m.authority.CommittedGraphEventsAfter(ctx, spaceID, domainID, afterRevision)
	if err != nil {
		return nil, err
	}
	out := make([]Invalidation, 0)
	for _, event := range events {
		changed := append([]derivedmodel.DataRef(nil), event.ChangedDataRefs...)
		changed = append(changed, event.InvalidatedDataRefs...)
		contractChanged := len(changed) == 0
		work, err := m.ListWork(ctx, spaceID, domainID, event.Revision, filter)
		if err != nil {
			return nil, err
		}
		seen := make(map[string]bool)
		for _, value := range work {
			matched := intersectSourceRefs(value.Sources, changed)
			if !contractChanged && len(matched) == 0 {
				continue
			}
			reason := "SOURCE_CHANGED"
			if contractChanged {
				reason = "DOMAIN_CONTRACT_CHANGED"
			} else if len(event.InvalidatedDataRefs) != 0 {
				reason = "SOURCE_INVALIDATED"
			}
			seen[publicationKey(value.Owner, value.DefinitionVersionID)] = true
			out = append(out, Invalidation{Work: value, ChangedSources: matched, Revision: event.Revision, Reason: reason, InvalidateTime: event.CommittedAt})
		}
		fallback, err := m.invalidationsForUnavailableOwners(ctx, spaceID, domainID, event, filter, changed, contractChanged, seen)
		if err != nil {
			return nil, err
		}
		out = append(out, fallback...)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Revision != out[j].Revision {
			return out[i].Revision < out[j].Revision
		}
		left := publicationKey(out[i].Work.Owner, out[i].Work.DefinitionVersionID)
		right := publicationKey(out[j].Work.Owner, out[j].Work.DefinitionVersionID)
		return left < right
	})
	return out, nil
}

func (m *Module) invalidationsForUnavailableOwners(ctx context.Context, spaceID, domainID string, event graphchange.CommittedEvent, filter WorkFilter, changed []derivedmodel.DataRef, contractChanged bool, seen map[string]bool) ([]Invalidation, error) {
	sets, _, err := m.authority.ListEmbeddingSetsTransaction(ctx, spaceID, domainID, event.Revision)
	if err != nil {
		return nil, err
	}
	if len(sets) == 0 {
		return nil, nil
	}
	parsedDomain, err := uuid.Parse(domainID)
	if err != nil {
		return nil, err
	}
	schema, _, err := m.authority.ReadDomainSchemaAtTransaction(ctx, spaceID, graphmodel.DomainID(parsedDomain), event.Revision)
	if err != nil {
		return nil, err
	}
	catalog := schema.Catalog.Normalize()
	highestGenerations := highestSetGenerationsByIdentity(sets)
	out := make([]Invalidation, 0)
	for _, set := range sets {
		key := publicationKey(set.Owner, set.DefinitionVersionID)
		if set.State != embeddingmodel.SetStatePublished || seen[key] || (filter.DefinitionVersionID != "" && filter.DefinitionVersionID != set.DefinitionVersionID) || (filter.Owner != nil && *filter.Owner != set.Owner) {
			continue
		}
		visible, err := m.authority.EmbeddingSetSecurityVisible(ctx, spaceID, domainID, set)
		if err != nil {
			return nil, err
		}
		if !visible {
			continue
		}
		matched := intersectSourceRefs(set.Sources, changed)
		ownerRef := derivedmodel.DataRef{EntityKind: set.Owner.EntityKind, EntityID: set.Owner.EntityID, Kind: derivedmodel.DataKindEntity}
		ownerChanged := containsDataRef(changed, ownerRef)
		if !contractChanged && len(matched) == 0 && !ownerChanged {
			continue
		}
		version, ok := catalog.EmbeddingDefinitionVersions[set.DefinitionVersionID]
		if !ok {
			continue
		}
		if contractChanged {
			parent, parentOK := catalog.EmbeddingDefinitions[version.DefinitionID]
			if parentOK && parent.DeleteTime.IsZero() && parent.ActiveVersionID == set.DefinitionVersionID && version.Lifecycle == catalogmodel.LifecycleActive && version.Readiness == catalogmodel.ReadinessReady {
				continue
			}
		}
		if len(filter.GenerationModes) != 0 && !filter.GenerationModes[version.GenerationMode] {
			continue
		}
		if len(filter.Freshness) != 0 && !filter.Freshness[derivedmodel.FreshnessInvalid] {
			continue
		}
		cardinality, required := definitionRequirements(version)
		work := WorkEvidence{SpaceID: spaceID, DomainID: domainID, Owner: set.Owner, DefinitionVersionID: set.DefinitionVersionID, EmbeddingTypeID: string(set.EmbeddingTypeID), EmbeddingTypeFingerprint: set.EmbeddingTypeFingerprint, GenerationMode: version.GenerationMode, Cardinality: cardinality, Required: required, Freshness: derivedmodel.FreshnessInvalid, Sources: cloneSources(set.Sources), CurrentEmbeddingSetID: set.ID, NextGeneration: highestGenerations[key] + 1, ExpectedCount: cloneUint64(set.ExpectedCount), WorkRevision: event.Revision, CreateTime: set.CreateTime, UpdateTime: event.CommittedAt}
		reason := "OWNER_UNAVAILABLE"
		if contractChanged {
			reason = "DOMAIN_CONTRACT_CHANGED"
		} else if len(event.InvalidatedDataRefs) != 0 {
			reason = "SOURCE_INVALIDATED"
		}
		out = append(out, Invalidation{Work: work, ChangedSources: matched, Revision: event.Revision, Reason: reason, InvalidateTime: event.CommittedAt})
	}
	return out, nil
}

func (m *Module) IssueWorkPageToken(ctx context.Context, spaceID, domainID string, revision uint64, filterDigest, afterKey string) (string, error) {
	return m.tokens.IssueWorkPageToken(ctx, spaceID, domainID, revision, filterDigest, afterKey)
}

func (m *Module) ParseWorkPageToken(ctx context.Context, raw, spaceID, domainID, filterDigest string) (WorkPageEvidence, error) {
	return m.tokens.ParseWorkPageToken(ctx, raw, spaceID, domainID, filterDigest)
}

func (m *Module) ParseWorkEpoch(ctx context.Context, raw, spaceID, domainID string) (WorkEvidence, time.Time, error) {
	return m.tokens.ParseWorkEpoch(ctx, raw, spaceID, domainID)
}

func (m *Module) IssueWorkEpoch(ctx context.Context, value WorkEvidence) (string, time.Time, error) {
	return m.tokens.IssueWorkEpoch(ctx, value)
}

// IssueSourceSnapshotToken binds a server-owned work identity to one fixed
// source snapshot. It is used by managed workers when provider execution lasts
// beyond the short-lived work-discovery token; source revisions and current
// security are still revalidated by embedding publication.
func (m *Module) IssueSourceSnapshotToken(ctx context.Context, workEpochID string, value WorkEvidence) ([]byte, time.Time, error) {
	return m.tokens.IssueSourceSnapshotToken(ctx, workEpochID, value)
}

func (m *Module) GetSourceSnapshot(ctx context.Context, workEpochID, spaceID, domainID string) (WorkEvidence, []SourceValue, []byte, time.Time, error) {
	work, _, err := m.tokens.ParseWorkEpoch(ctx, workEpochID, spaceID, domainID)
	if err != nil {
		return WorkEvidence{}, nil, nil, time.Time{}, err
	}
	nodes, edges, revision, err := m.authority.ReadDerivedDomainSnapshot(ctx, work.SpaceID, work.DomainID, work.WorkRevision)
	if err != nil {
		return WorkEvidence{}, nil, nil, time.Time{}, err
	}
	if revision != work.WorkRevision {
		return WorkEvidence{}, nil, nil, time.Time{}, ErrInvalidEvidence
	}
	candidate, ok := candidateByOwner(work.Owner, nodes, edges)
	if !ok {
		return WorkEvidence{}, nil, nil, time.Time{}, ErrInvalidEvidence
	}
	values := make([]SourceValue, 0, len(work.Sources))
	for _, source := range work.Sources {
		value, found := candidate.value(source.Ref)
		if !found {
			return WorkEvidence{}, nil, nil, time.Time{}, ErrInvalidEvidence
		}
		revision, found := candidate.revision(source.Ref)
		if !found || revision != source.Revision.Revision {
			return WorkEvidence{}, nil, nil, time.Time{}, ErrInvalidEvidence
		}
		fingerprint, err := valueFingerprint(value)
		if err != nil || !equalBytes(fingerprint, source.Fingerprint) {
			return WorkEvidence{}, nil, nil, time.Time{}, ErrInvalidEvidence
		}
		values = append(values, SourceValue{Ref: source.Ref, Revision: source.Revision, Fingerprint: append([]byte(nil), source.Fingerprint...), Value: value})
	}
	token, expireAt, err := m.tokens.IssueSourceSnapshotToken(ctx, workEpochID, work)
	if err != nil {
		return WorkEvidence{}, nil, nil, time.Time{}, err
	}
	return work, values, token, expireAt, nil
}

type entityCandidate struct {
	owner embeddingmodel.Owner
	node  *graphmodel.Node
	edge  *graphmodel.Edge
}

func (c entityCandidate) times() (time.Time, time.Time) {
	if c.node != nil {
		return c.node.CreatedAt, c.node.UpdatedAt
	}
	return c.edge.CreatedAt, c.edge.UpdatedAt
}

func (c entityCandidate) fields() map[string]any {
	if c.node != nil {
		return c.node.CanonicalFields
	}
	return c.edge.CanonicalFields
}

func (c entityCandidate) revisions() map[string]uint64 {
	if c.node != nil {
		return c.node.DataRevisions
	}
	return c.edge.DataRevisions
}

func (c entityCandidate) value(ref derivedmodel.DataRef) (any, bool) {
	base := ref
	base.Subpath = ""
	value, ok := c.fields()[base.Key()]
	if !ok {
		return nil, false
	}
	if ref.Subpath == "" {
		return value, true
	}
	return selectSubpath(value, ref.Subpath)
}

func (c entityCandidate) revision(ref derivedmodel.DataRef) (uint64, bool) {
	base := ref
	base.Subpath = ""
	value, ok := c.revisions()[base.Key()]
	return value, ok
}

func activeDefinitionVersions(schema schemamodel.DomainSchema, requested definitionmodel.VersionID) []definitionmodel.Version {
	catalog := schema.Catalog.Normalize()
	values := make([]definitionmodel.Version, 0)
	for _, parent := range catalog.EmbeddingDefinitions {
		if parent.DeleteTime.IsZero() && parent.ActiveVersionID != "" {
			version, ok := catalog.EmbeddingDefinitionVersions[parent.ActiveVersionID]
			if ok && (requested == "" || version.ID == requested) && version.Lifecycle == catalogmodel.LifecycleActive && version.Readiness == catalogmodel.ReadinessReady && version.ClaimBindingState == catalogmodel.LocalClaimBound {
				values = append(values, version)
			}
		}
	}
	sort.Slice(values, func(i, j int) bool { return values[i].ID < values[j].ID })
	return values
}

func definitionCandidates(schema schemamodel.DomainSchema, version definitionmodel.Version, nodes []graphmodel.Node, edges []graphmodel.Edge) []entityCandidate {
	targetID := ""
	for _, binding := range version.FieldBindings {
		if binding.Source.EntityTypeID != "" {
			if targetID != "" && targetID != binding.Source.EntityTypeID {
				return nil
			}
			targetID = binding.Source.EntityTypeID
		}
	}
	out := make([]entityCandidate, 0)
	if targetID == "" {
		for index := range nodes {
			out = append(out, entityCandidate{owner: embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: nodes[index].ID.String()}, node: &nodes[index]})
		}
		for index := range edges {
			out = append(out, entityCandidate{owner: embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindEdge, EntityID: edges[index].ID.String()}, edge: &edges[index]})
		}
		return out
	}
	for _, nodeType := range schema.NodeTypes {
		if nodeType.ID.String() != targetID {
			continue
		}
		for index := range nodes {
			if graphmodel.HasLabels(nodes[index], nodeType.Labels) {
				out = append(out, entityCandidate{owner: embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: nodes[index].ID.String()}, node: &nodes[index]})
			}
		}
		return out
	}
	for _, edgeType := range schema.EdgeTypes {
		if edgeType.ID.String() != targetID {
			continue
		}
		for index := range edges {
			if graphmodel.EdgeHasLabels(edges[index], edgeType.Labels) {
				out = append(out, entityCandidate{owner: embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindEdge, EntityID: edges[index].ID.String()}, edge: &edges[index]})
			}
		}
		return out
	}
	return nil
}

func candidateByOwner(owner embeddingmodel.Owner, nodes []graphmodel.Node, edges []graphmodel.Edge) (entityCandidate, bool) {
	if owner.EntityKind == derivedmodel.EntityKindNode {
		for index := range nodes {
			if nodes[index].ID.String() == owner.EntityID {
				return entityCandidate{owner: owner, node: &nodes[index]}, true
			}
		}
	} else {
		for index := range edges {
			if edges[index].ID.String() == owner.EntityID {
				return entityCandidate{owner: owner, edge: &edges[index]}, true
			}
		}
	}
	return entityCandidate{}, false
}

func sourcesForCandidate(domainID string, version definitionmodel.Version, candidate entityCandidate) ([]derivedmodel.SourceSnapshot, []SourceValue, bool, error) {
	bindings := append([]definitionmodel.FieldBinding(nil), version.FieldBindings...)
	sort.Slice(bindings, func(i, j int) bool {
		if bindings[i].Order != bindings[j].Order {
			return bindings[i].Order < bindings[j].Order
		}
		return bindings[i].BindingID < bindings[j].BindingID
	})
	sources := make([]derivedmodel.SourceSnapshot, 0, len(bindings))
	values := make([]SourceValue, 0, len(bindings))
	invalid := false
	for _, binding := range bindings {
		ref, err := sourceRef(candidate.owner, binding.Source)
		if err != nil {
			return nil, nil, false, err
		}
		value, found := candidate.value(ref)
		revision, revisionFound := candidate.revision(ref)
		if !found || !revisionFound {
			if binding.Source.Required {
				invalid = true
			}
			continue
		}
		fingerprint, err := valueFingerprint(value)
		if err != nil {
			return nil, nil, false, err
		}
		snapshot := derivedmodel.SourceSnapshot{Ref: ref, Revision: derivedmodel.DomainRevision{ConsistencyDomainID: domainID, Revision: revision}, Fingerprint: fingerprint}
		sources = append(sources, snapshot)
		values = append(values, SourceValue{Ref: ref, Revision: snapshot.Revision, Fingerprint: append([]byte(nil), fingerprint...), Value: value})
	}
	return sources, values, invalid, nil
}

func sourceRef(owner embeddingmodel.Owner, selector definitionmodel.SourceSelector) (derivedmodel.DataRef, error) {
	ref := derivedmodel.DataRef{EntityKind: owner.EntityKind, EntityID: owner.EntityID, FieldID: strings.TrimSpace(selector.FieldID), Subpath: strings.TrimSpace(selector.Subpath)}
	switch selector.ValueKind {
	case definitionmodel.SourceNodeProperty, definitionmodel.SourceEdgeProperty:
		ref.Kind = derivedmodel.DataKindProperty
	case definitionmodel.SourceEdgePayload:
		ref.Kind = derivedmodel.DataKindPayload
	case definitionmodel.SourceEdgeMeta:
		ref.Kind = derivedmodel.DataKindMeta
	case definitionmodel.SourceDynamicPath:
		parts := strings.Split(strings.TrimSpace(selector.DynamicPath), ".")
		if len(parts) < 2 {
			return derivedmodel.DataRef{}, errors.New("dynamic embedding source path must select a bucket and field")
		}
		switch parts[0] {
		case "properties":
			ref.Kind = derivedmodel.DataKindProperty
		case "payload":
			ref.Kind = derivedmodel.DataKindPayload
		case "meta":
			ref.Kind = derivedmodel.DataKindMeta
		default:
			return derivedmodel.DataRef{}, fmt.Errorf("unsupported dynamic embedding source bucket %q", parts[0])
		}
		ref.FieldID = ""
		ref.DynamicPath = parts[1]
		pathTail := strings.Join(parts[2:], ".")
		if ref.Subpath == "" {
			ref.Subpath = pathTail
		} else if pathTail != "" {
			ref.Subpath = pathTail + "." + ref.Subpath
		}
	default:
		return derivedmodel.DataRef{}, errors.New("unsupported embedding source value kind")
	}
	if err := ref.Validate(); err != nil {
		return derivedmodel.DataRef{}, err
	}
	return ref, nil
}

func definitionRequirements(version definitionmodel.Version) (definitionmodel.SourceCardinality, bool) {
	cardinality := definitionmodel.SourceSingle
	required := false
	for _, binding := range version.FieldBindings {
		if binding.Source.Cardinality == definitionmodel.SourceMultiple {
			cardinality = definitionmodel.SourceMultiple
		}
		required = required || binding.Source.Required
	}
	return cardinality, required
}

func highestSetGenerationsByIdentity(values []embeddingmodel.Set) map[string]uint64 {
	out := make(map[string]uint64)
	for _, value := range values {
		key := publicationKey(value.Owner, value.DefinitionVersionID)
		if value.Generation > out[key] {
			out[key] = value.Generation
		}
	}
	return out
}

func publishedSetsByIdentity(values []embeddingmodel.Set) (map[string]embeddingmodel.Set, error) {
	out := make(map[string]embeddingmodel.Set)
	for _, value := range values {
		if value.State != embeddingmodel.SetStatePublished {
			continue
		}
		key := publicationKey(value.Owner, value.DefinitionVersionID)
		if current := out[key]; current.ID != "" {
			return nil, errors.New("multiple published embedding sets exist for one publication identity")
		}
		out[key] = value
	}
	return out, nil
}

func publicationKey(owner embeddingmodel.Owner, definitionID definitionmodel.VersionID) string {
	return string(owner.EntityKind) + "\x00" + owner.EntityID + "\x00" + string(definitionID)
}

func sameSourceSnapshot(left, right []derivedmodel.SourceSnapshot) bool {
	leftFingerprint, err := sourceFingerprint(left)
	if err != nil {
		return false
	}
	rightFingerprint, err := sourceFingerprint(right)
	return err == nil && leftFingerprint == rightFingerprint
}

func valueFingerprint(value any) ([]byte, error) {
	text, err := derivedmodel.CanonicalFingerprint(value)
	if err != nil {
		return nil, err
	}
	return hex.DecodeString(text)
}

func selectSubpath(value any, path string) (any, bool) {
	current := value
	for _, part := range strings.Split(path, ".") {
		values, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		current, ok = values[part]
		if !ok {
			return nil, false
		}
	}
	return current, true
}

func containsDataRef(values []derivedmodel.DataRef, target derivedmodel.DataRef) bool {
	targetKey := target.Normalize().Key()
	for _, value := range values {
		if value.Normalize().Key() == targetKey {
			return true
		}
	}
	return false
}

func intersectSourceRefs(sources []derivedmodel.SourceSnapshot, changed []derivedmodel.DataRef) []derivedmodel.DataRef {
	changedKeys := make(map[string]derivedmodel.DataRef, len(changed))
	for _, ref := range changed {
		changedKeys[ref.Normalize().Key()] = ref.Normalize()
	}
	out := make([]derivedmodel.DataRef, 0)
	for _, source := range sources {
		if ref, ok := changedKeys[source.Ref.Normalize().Key()]; ok {
			out = append(out, ref)
		}
	}
	return out
}

func equalBytes(left, right []byte) bool {
	if len(left) != len(right) {
		return false
	}
	var different byte
	for index := range left {
		different |= left[index] ^ right[index]
	}
	return different == 0
}
