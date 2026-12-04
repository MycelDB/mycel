package graphstorage

import (
	"context"
	"fmt"
	"sort"

	"github.com/google/uuid"
	derived "github.com/myceldb/mycel/internal/derived/model"
	graph "github.com/myceldb/mycel/internal/graph/model"
)

// DataPatch describes one field-level merge from a staged entity into the
// latest committed entity. Name is the current public adapter name; Ref is the
// durable declared-field or dynamic-path identity.
type DataPatch struct {
	Ref              derived.DataRef `json:"ref"`
	Name             string          `json:"name,omitempty"`
	Present          bool            `json:"present,omitempty"`
	ExpectedRevision uint64          `json:"expected_revision"`
}

// DataRevisionFence protects one logical data reference rather than an entire
// graph entity, allowing independent-field updates to commit concurrently.
type DataRevisionFence struct {
	Ref      derived.DataRef `json:"ref"`
	Revision uint64          `json:"revision"`
}

func (s *LocalStore) PreviewNodePatch(ctx context.Context, staged graph.Node, patches []DataPatch) (graph.Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return graph.Node{}, err
	}
	if err := ctx.Err(); err != nil {
		return graph.Node{}, err
	}
	current, ok := s.nodeRecords[staged.ID]
	if !ok {
		return graph.Node{}, ErrConflict
	}
	return mergeNodePatch(current, staged, patches)
}

func mergeNodePatch(current, staged graph.Node, patches []DataPatch) (graph.Node, error) {
	merged := cloneNode(current)
	if merged.CanonicalFields == nil {
		merged.CanonicalFields = canonicalNodeFields(merged)
	}
	stagedCanonicalFields := canonicalNodeFields(staged)
	for _, patch := range patches {
		canonicalPatch := false
		switch patch.Ref.Kind {
		case derived.DataKindLabels:
			merged.Labels = append([]string(nil), staged.Labels...)
		case derived.DataKindProperty:
			canonicalPatch = true
			applyMapPatch(&merged.Properties, staged.Properties, patch)
			applyMapPatch(&merged.Props, staged.Props, patch)
		case derived.DataKindPayload:
			canonicalPatch = true
			applyMapPatch(&merged.Payload, staged.Payload, patch)
			if patch.Name == "text" {
				if value, ok := staged.Payload[patch.Name].(string); ok && patch.Present {
					merged.Content = value
				} else if !patch.Present {
					merged.Content = ""
				}
			}
		case derived.DataKindMeta:
			canonicalPatch = true
			applyMapPatch(&merged.Meta, staged.Meta, patch)
		default:
			return graph.Node{}, fmt.Errorf("%w: unsupported node patch kind %s", ErrUnsupported, patch.Ref.Kind)
		}
		if !canonicalPatch {
			continue
		}
		if patch.Present {
			value, ok := stagedCanonicalFields[patch.Ref.Key()]
			if !ok {
				keys := make([]string, 0, len(stagedCanonicalFields))
				for key := range stagedCanonicalFields {
					keys = append(keys, key)
				}
				sort.Strings(keys)
				return graph.Node{}, fmt.Errorf("%w: node patch canonical value is missing for %s (available: %v)", ErrInvalidRecord, patch.Ref.Key(), keys)
			}
			merged.CanonicalFields[patch.Ref.Key()] = value
		} else {
			delete(merged.CanonicalFields, patch.Ref.Key())
		}
	}
	merged.UpdatedAt = staged.UpdatedAt
	return merged, nil
}

func applyMapPatch(target *map[string]any, source map[string]any, patch DataPatch) {
	if *target == nil {
		*target = map[string]any{}
	}
	if patch.Present {
		(*target)[patch.Name] = source[patch.Name]
	} else {
		delete(*target, patch.Name)
	}
}

func (s *LocalStore) PreviewChangedDataRefs(ctx context.Context, nodePuts []graph.Node, nodeDeletes []graph.NodeID, edgePuts []graph.Edge, edgeDeletes []graph.EdgeID) ([]derived.DataRef, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	revision := s.revision + 1
	changed := make([]derived.DataRef, 0)
	for _, node := range nodePuts {
		previous, ok := s.nodeRecords[node.ID]
		var previousPtr *graph.Node
		if ok {
			previousPtr = &previous
		}
		_, refs := prepareNodeDataRevisions(previousPtr, node, revision)
		changed = append(changed, refs...)
	}
	for _, id := range nodeDeletes {
		if previous, ok := s.nodeRecords[id]; ok {
			changed = append(changed, nodeDeletionDataRefs(previous)...)
		}
	}
	for _, edge := range edgePuts {
		previous, ok := s.edgeRecords[edge.ID]
		var previousPtr *graph.Edge
		if ok {
			previousPtr = &previous
		}
		_, refs := prepareEdgeDataRevisions(previousPtr, edge, revision)
		changed = append(changed, refs...)
	}
	for _, id := range edgeDeletes {
		if previous, ok := s.edgeRecords[id]; ok {
			changed = append(changed, edgeDeletionDataRefs(previous)...)
		}
	}
	return uniqueDataRefs(changed), nil
}

func (s *LocalStore) DataRevision(ctx context.Context, ref derived.DataRef) (uint64, bool, error) {
	if err := ref.Validate(); err != nil {
		return 0, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return 0, false, err
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	revision, ok := s.dataModRev[ref.Normalize().Key()]
	return revision, ok, nil
}

func (s *LocalStore) DataRevisionAt(ctx context.Context, ref derived.DataRef, revision uint64) (uint64, bool, error) {
	if err := ref.Validate(); err != nil {
		return 0, false, err
	}
	id, err := uuid.Parse(ref.EntityID)
	if err != nil {
		return 0, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return 0, false, err
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if err := s.snapshotRevisionErrorLocked(revision); err != nil {
		return 0, false, err
	}
	switch ref.EntityKind {
	case derived.EntityKindNode:
		if s.nodeSecurityDeniedLocked(graph.NodeID(id)) {
			return 0, false, nil
		}
		node, ok := nodeAtRevision(s.nodeHistory[graph.NodeID(id)], revision)
		if !ok {
			return 0, false, nil
		}
		return nodeDataRevision(node, ref)
	case derived.EntityKindEdge:
		edge, ok := edgeAtRevision(s.edgeHistory[graph.EdgeID(id)], revision)
		if ok && s.edgeSecurityDeniedLocked(edge) {
			return 0, false, nil
		}
		if !ok {
			return 0, false, nil
		}
		return edgeDataRevision(edge, ref)
	default:
		return 0, false, fmt.Errorf("%w: unsupported data reference entity kind", ErrUnsupported)
	}
}

func derivedNodeEntityRef(id graph.NodeID) derived.DataRef {
	return derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: id.String(), Kind: derived.DataKindEntity}
}

func derivedEdgeEntityRef(id graph.EdgeID) derived.DataRef {
	return derived.DataRef{EntityKind: derived.EntityKindEdge, EntityID: id.String(), Kind: derived.DataKindEntity}
}

func nodeDataRevision(node graph.Node, ref derived.DataRef) (uint64, bool, error) {
	if ref.Kind == derived.DataKindEntity {
		return node.EntityRevision, node.EntityRevision != 0, nil
	}
	ref = ref.Normalize()
	revision, ok := node.DataRevisions[ref.Key()]
	if !ok && ref.Subpath != "" {
		ref.Subpath = ""
		revision, ok = node.DataRevisions[ref.Key()]
	}
	return revision, ok, nil
}

func edgeDataRevision(edge graph.Edge, ref derived.DataRef) (uint64, bool, error) {
	if ref.Kind == derived.DataKindEntity {
		return edge.EntityRevision, edge.EntityRevision != 0, nil
	}
	ref = ref.Normalize()
	revision, ok := edge.DataRevisions[ref.Key()]
	if !ok && ref.Subpath != "" {
		ref.Subpath = ""
		revision, ok = edge.DataRevisions[ref.Key()]
	}
	return revision, ok, nil
}

func prepareNodeDataRevisions(previous *graph.Node, incoming graph.Node, revision uint64) (graph.Node, []derived.DataRef) {
	incoming = cloneNode(incoming)
	incoming.CanonicalFields = canonicalNodeFields(incoming)
	incoming.DataRevisions = map[string]uint64{}
	if previous != nil {
		incoming.DataRevisions = cloneRevisions(previous.DataRevisions)
	}
	changed := make([]derived.DataRef, 0)
	entityRef := derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: incoming.ID.String(), Kind: derived.DataKindEntity}
	if previous == nil || !nodeLogicalEqual(*previous, incoming) {
		incoming.EntityRevision = revision
		changed = append(changed, entityRef)
	} else {
		incoming.EntityRevision = previous.EntityRevision
	}
	labelsRef := derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: incoming.ID.String(), Kind: derived.DataKindLabels}
	if previous == nil || !derived.CanonicalEqual(previous.Labels, incoming.Labels) {
		incoming.DataRevisions[labelsRef.Key()] = revision
		changed = append(changed, labelsRef)
	}
	previousFields := map[string]any{}
	if previous != nil {
		previousFields = canonicalNodeFields(*previous)
	}
	for _, key := range unionCanonicalKeys(previousFields, incoming.CanonicalFields) {
		if derived.CanonicalEqual(previousFields[key], incoming.CanonicalFields[key]) && mapHasKey(previousFields, key) == mapHasKey(incoming.CanonicalFields, key) {
			continue
		}
		incoming.DataRevisions[key] = revision
		if ref, err := derived.ParseDataRefKey(key); err == nil {
			changed = append(changed, ref)
		}
	}
	return incoming, uniqueDataRefs(changed)
}

func prepareEdgeDataRevisions(previous *graph.Edge, incoming graph.Edge, revision uint64) (graph.Edge, []derived.DataRef) {
	incoming = cloneEdge(incoming)
	incoming.CanonicalFields = canonicalEdgeFields(incoming)
	incoming.DataRevisions = map[string]uint64{}
	if previous != nil {
		incoming.DataRevisions = cloneRevisions(previous.DataRevisions)
	}
	changed := make([]derived.DataRef, 0)
	entityRef := derived.DataRef{EntityKind: derived.EntityKindEdge, EntityID: incoming.ID.String(), Kind: derived.DataKindEntity}
	if previous == nil || !edgeLogicalEqual(*previous, incoming) {
		incoming.EntityRevision = revision
		changed = append(changed, entityRef)
	} else {
		incoming.EntityRevision = previous.EntityRevision
	}
	labelsRef := derived.DataRef{EntityKind: derived.EntityKindEdge, EntityID: incoming.ID.String(), Kind: derived.DataKindLabels}
	if previous == nil || !derived.CanonicalEqual(previous.Labels, incoming.Labels) {
		incoming.DataRevisions[labelsRef.Key()] = revision
		changed = append(changed, labelsRef)
	}
	endpointsRef := derived.DataRef{EntityKind: derived.EntityKindEdge, EntityID: incoming.ID.String(), Kind: derived.DataKindEndpoints}
	if previous == nil || previous.FromID != incoming.FromID || previous.ToID != incoming.ToID {
		incoming.DataRevisions[endpointsRef.Key()] = revision
		changed = append(changed, endpointsRef)
	}
	previousFields := map[string]any{}
	if previous != nil {
		previousFields = canonicalEdgeFields(*previous)
	}
	for _, key := range unionCanonicalKeys(previousFields, incoming.CanonicalFields) {
		if derived.CanonicalEqual(previousFields[key], incoming.CanonicalFields[key]) && mapHasKey(previousFields, key) == mapHasKey(incoming.CanonicalFields, key) {
			continue
		}
		incoming.DataRevisions[key] = revision
		if ref, err := derived.ParseDataRefKey(key); err == nil {
			changed = append(changed, ref)
		}
	}
	return incoming, uniqueDataRefs(changed)
}

func canonicalNodeFields(node graph.Node) map[string]any {
	if len(node.CanonicalFields) > 0 {
		return cloneProps(node.CanonicalFields)
	}
	return dynamicCanonicalFields(derived.EntityKindNode, node.ID.String(), node.Properties, node.Payload, node.Meta)
}

func canonicalEdgeFields(edge graph.Edge) map[string]any {
	if len(edge.CanonicalFields) > 0 {
		return cloneProps(edge.CanonicalFields)
	}
	return dynamicCanonicalFields(derived.EntityKindEdge, edge.ID.String(), edge.Properties, edge.Payload, edge.Meta)
}

func dynamicCanonicalFields(kind derived.EntityKind, entityID string, buckets ...map[string]any) map[string]any {
	out := map[string]any{}
	dataKinds := []derived.DataKind{derived.DataKindProperty, derived.DataKindPayload, derived.DataKindMeta}
	for i, bucket := range buckets {
		for name, value := range bucket {
			ref := derived.DataRef{EntityKind: kind, EntityID: entityID, Kind: dataKinds[i], DynamicPath: name}
			out[ref.Key()] = value
		}
	}
	return out
}

func nodeLogicalEqual(left, right graph.Node) bool {
	return derived.CanonicalEqual(left.Labels, right.Labels) && derived.CanonicalEqual(left.Properties, right.Properties) && derived.CanonicalEqual(left.Payload, right.Payload) && derived.CanonicalEqual(left.Meta, right.Meta) && derived.CanonicalEqual(left.Props, right.Props) && left.Content == right.Content && equalBlobRef(left.BlobRef, right.BlobRef)
}

func edgeLogicalEqual(left, right graph.Edge) bool {
	return left.FromID == right.FromID && left.ToID == right.ToID && derived.CanonicalEqual(left.Labels, right.Labels) && derived.CanonicalEqual(left.Properties, right.Properties) && derived.CanonicalEqual(left.Payload, right.Payload) && derived.CanonicalEqual(left.Meta, right.Meta)
}

func equalBlobRef(left, right *graph.BlobID) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

func unionCanonicalKeys(left, right map[string]any) []string {
	seen := make(map[string]bool, len(left)+len(right))
	for key := range left {
		seen[key] = true
	}
	for key := range right {
		seen[key] = true
	}
	keys := make([]string, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func mapHasKey(values map[string]any, key string) bool {
	_, ok := values[key]
	return ok
}

func nodeDeletionDataRefs(node graph.Node) []derived.DataRef {
	refs := []derived.DataRef{
		derivedNodeEntityRef(node.ID),
		{EntityKind: derived.EntityKindNode, EntityID: node.ID.String(), Kind: derived.DataKindLabels},
	}
	for key := range canonicalNodeFields(node) {
		if ref, err := derived.ParseDataRefKey(key); err == nil {
			refs = append(refs, ref)
		}
	}
	return uniqueDataRefs(refs)
}

func edgeDeletionDataRefs(edge graph.Edge) []derived.DataRef {
	refs := []derived.DataRef{
		derivedEdgeEntityRef(edge.ID),
		{EntityKind: derived.EntityKindEdge, EntityID: edge.ID.String(), Kind: derived.DataKindLabels},
		{EntityKind: derived.EntityKindEdge, EntityID: edge.ID.String(), Kind: derived.DataKindEndpoints},
	}
	for key := range canonicalEdgeFields(edge) {
		if ref, err := derived.ParseDataRefKey(key); err == nil {
			refs = append(refs, ref)
		}
	}
	return uniqueDataRefs(refs)
}

func uniqueDataRefs(values []derived.DataRef) []derived.DataRef {
	seen := map[string]derived.DataRef{}
	for _, value := range values {
		seen[value.Key()] = value
	}
	keys := make([]string, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]derived.DataRef, 0, len(keys))
	for _, key := range keys {
		out = append(out, seen[key])
	}
	return out
}

func updateDataRevisionIndex(index map[string]uint64, revisions map[string]uint64, entityRef derived.DataRef, entityRevision uint64) {
	if entityRevision != 0 {
		index[entityRef.Key()] = entityRevision
	}
	for key, revision := range revisions {
		if revision != 0 {
			index[key] = revision
		}
	}
}
