package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	derived "github.com/myceldb/mycel/internal/derived/model"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graph "github.com/myceldb/mycel/internal/graph/model"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	schemacompile "github.com/myceldb/mycel/internal/schema/compile"
	schema "github.com/myceldb/mycel/internal/schema/model"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	session "github.com/myceldb/mycel/internal/session/model"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
)

type schemaBackfillScopeLister struct {
	spaces *spaceservice.Module
}

func (l schemaBackfillScopeLister) ListSchemaBackfillScopes(ctx context.Context) ([]schemaservice.DomainCatalogScope, error) {
	spaces, err := l.spaces.ListSpaces(ctx, false)
	if err != nil {
		return nil, err
	}
	out := make([]schemaservice.DomainCatalogScope, 0)
	for _, space := range spaces {
		domains, err := l.spaces.ListDomains(ctx, space.SpaceID.String(), false)
		if err != nil {
			return nil, err
		}
		for _, domain := range domains {
			out = append(out, schemaservice.DomainCatalogScope{SpaceID: space.SpaceID.String(), DomainID: domain.ID})
		}
	}
	return out, nil
}

type schemaBackfillLeaderGate struct {
	graph *graphservice.Module
}

func (g schemaBackfillLeaderGate) RequireSchemaBackfillLeader(ctx context.Context, scope schemaservice.DomainCatalogScope) error {
	return g.graph.RequireLocalGraphWriteLeader(ctx, scope.SpaceID)
}

type schemaBackfillGraphExecutor struct {
	graph *graphservice.Module
}

const schemaBackfillSnapshotLease = 2 * time.Minute

type schemaBackfillCheckpoint struct {
	EntityKind        string    `json:"entity_kind"`
	Transaction       string    `json:"transaction"`
	BaseRevision      int64     `json:"base_revision"`
	SnapshotCreatedAt time.Time `json:"snapshot_create_at"`
	PageToken         string    `json:"page_token,omitempty"`
}

func (e schemaBackfillGraphExecutor) CanExecuteSchemaBackfill(action schema.SchemaBackfillAction) bool {
	// Replacement embedding-set/vector execution starts in Phase 4. Phase 3
	// executes only canonical graph-field promotion through the existing graph
	// transaction path; embedding actions remain durable PENDING intent.
	return action.Kind == schema.SchemaBackfillDynamicField
}

func (e schemaBackfillGraphExecutor) ExecuteSchemaBackfill(ctx context.Context, input schemaservice.SchemaBackfillExecutionInput) (schemaservice.SchemaBackfillExecutionResult, error) {
	if e.graph == nil {
		return schemaservice.SchemaBackfillExecutionResult{}, errors.New("schema backfill graph executor is unavailable")
	}
	compiled, err := schemacompile.Compile(input.Schema)
	if err != nil {
		return schemaservice.SchemaBackfillExecutionResult{}, err
	}
	entityID, err := uuid.Parse(strings.TrimSpace(input.Action.Target.ResourceID))
	if err != nil {
		return schemaservice.SchemaBackfillExecutionResult{}, fmt.Errorf("schema backfill target entity identity is invalid")
	}
	fieldID, err := uuid.Parse(strings.TrimSpace(input.Action.Target.VersionID))
	if err != nil {
		return schemaservice.SchemaBackfillExecutionResult{}, fmt.Errorf("schema backfill target field identity is invalid")
	}
	binding, ok := compiled.FieldsByID[fieldID]
	if !ok || binding.EntityTypeID != entityID {
		return schemaservice.SchemaBackfillExecutionResult{}, fmt.Errorf("schema backfill target field is unavailable")
	}
	entityKind := ""
	if compiled.NodeTypesByID[entityID] != nil {
		entityKind = "node"
	} else if compiled.EdgeTypesByID[entityID] != nil {
		entityKind = "edge"
	} else {
		return schemaservice.SchemaBackfillExecutionResult{}, fmt.Errorf("schema backfill target entity is unavailable")
	}
	sourceNamespace, sourceName, err := splitSchemaDynamicPath(input.Action.DynamicPath)
	if err != nil {
		return schemaservice.SchemaBackfillExecutionResult{}, err
	}
	checkpoint, err := e.decodeCheckpoint(ctx, input.Scope, input.Action.Checkpoint, entityKind)
	if err != nil {
		return schemaservice.SchemaBackfillExecutionResult{Checkpoint: input.Action.Checkpoint, Diagnostic: "schema backfill checkpoint is invalid"}, err
	}
	pageSize := input.BatchSize
	if pageSize <= 0 {
		pageSize = 100
	}
	readTx := schemaBackfillTransaction(input.Scope, checkpoint.Transaction, session.TransactionModeReadOnly, checkpoint.BaseRevision, checkpoint.SnapshotCreatedAt, input.Action.ID, "schema_backfill_scan")
	if entityKind == "node" {
		nodes, next, listErr := e.graph.ListNodes(ctx, readTx, pageSize, checkpoint.PageToken)
		if errors.Is(listErr, graphservice.ErrSnapshotExpired) {
			checkpoint, listErr = e.newCheckpoint(ctx, input.Scope, entityKind)
			if listErr == nil {
				readTx = schemaBackfillTransaction(input.Scope, checkpoint.Transaction, session.TransactionModeReadOnly, checkpoint.BaseRevision, checkpoint.SnapshotCreatedAt, input.Action.ID, "schema_backfill_scan")
				nodes, next, listErr = e.graph.ListNodes(ctx, readTx, pageSize, "")
			}
		}
		if listErr != nil {
			return schemaservice.SchemaBackfillExecutionResult{}, listErr
		}
		candidateIDs := make([]string, 0, len(nodes))
		for _, node := range nodes {
			if schemaBackfillNodeCandidate(compiled, entityID, binding, sourceNamespace, sourceName, node) {
				candidateIDs = append(candidateIDs, node.ID.String())
			}
		}
		processed, err := e.promoteNodes(ctx, input, compiled, entityID, binding, sourceNamespace, sourceName, candidateIDs)
		if err != nil {
			encoded, encodeErr := encodeSchemaBackfillCheckpoint(checkpoint)
			if encodeErr != nil {
				return schemaservice.SchemaBackfillExecutionResult{}, encodeErr
			}
			return schemaservice.SchemaBackfillExecutionResult{Checkpoint: encoded, ProcessedDelta: uint64(processed)}, err
		}
		checkpoint.PageToken = next
		encoded, encodeErr := encodeSchemaBackfillCheckpoint(checkpoint)
		if encodeErr != nil {
			return schemaservice.SchemaBackfillExecutionResult{}, encodeErr
		}
		return schemaservice.SchemaBackfillExecutionResult{Checkpoint: encoded, ProcessedDelta: uint64(processed), Complete: next == ""}, nil
	}

	edges, next, listErr := e.graph.ListEdges(ctx, readTx, pageSize, checkpoint.PageToken)
	if errors.Is(listErr, graphservice.ErrSnapshotExpired) {
		checkpoint, listErr = e.newCheckpoint(ctx, input.Scope, entityKind)
		if listErr == nil {
			readTx = schemaBackfillTransaction(input.Scope, checkpoint.Transaction, session.TransactionModeReadOnly, checkpoint.BaseRevision, checkpoint.SnapshotCreatedAt, input.Action.ID, "schema_backfill_scan")
			edges, next, listErr = e.graph.ListEdges(ctx, readTx, pageSize, "")
		}
	}
	if listErr != nil {
		return schemaservice.SchemaBackfillExecutionResult{}, listErr
	}
	candidateIDs := make([]string, 0, len(edges))
	for _, edge := range edges {
		if schemaBackfillEdgeCandidate(compiled, entityID, binding, sourceNamespace, sourceName, edge) {
			candidateIDs = append(candidateIDs, edge.ID.String())
		}
	}
	processed, err := e.promoteEdges(ctx, input, compiled, entityID, binding, sourceNamespace, sourceName, candidateIDs)
	if err != nil {
		encoded, encodeErr := encodeSchemaBackfillCheckpoint(checkpoint)
		if encodeErr != nil {
			return schemaservice.SchemaBackfillExecutionResult{}, encodeErr
		}
		return schemaservice.SchemaBackfillExecutionResult{Checkpoint: encoded, ProcessedDelta: uint64(processed)}, err
	}
	checkpoint.PageToken = next
	encoded, encodeErr := encodeSchemaBackfillCheckpoint(checkpoint)
	if encodeErr != nil {
		return schemaservice.SchemaBackfillExecutionResult{}, encodeErr
	}
	return schemaservice.SchemaBackfillExecutionResult{Checkpoint: encoded, ProcessedDelta: uint64(processed), Complete: next == ""}, nil
}

func (e schemaBackfillGraphExecutor) decodeCheckpoint(ctx context.Context, scope schemaservice.DomainCatalogScope, raw, entityKind string) (schemaBackfillCheckpoint, error) {
	if strings.TrimSpace(raw) == "" {
		return e.newCheckpoint(ctx, scope, entityKind)
	}
	var checkpoint schemaBackfillCheckpoint
	if err := json.Unmarshal([]byte(raw), &checkpoint); err != nil {
		return schemaBackfillCheckpoint{}, fmt.Errorf("schema backfill checkpoint is invalid")
	}
	if checkpoint.EntityKind != entityKind || checkpoint.Transaction == "" || checkpoint.BaseRevision < 0 || checkpoint.SnapshotCreatedAt.IsZero() {
		return schemaBackfillCheckpoint{}, fmt.Errorf("schema backfill checkpoint contract is invalid")
	}
	if !time.Now().UTC().Before(checkpoint.SnapshotCreatedAt.Add(schemaBackfillSnapshotLease)) {
		return e.newCheckpoint(ctx, scope, entityKind)
	}
	return checkpoint, nil
}

func (e schemaBackfillGraphExecutor) newCheckpoint(ctx context.Context, scope schemaservice.DomainCatalogScope, entityKind string) (schemaBackfillCheckpoint, error) {
	revision, err := e.graph.CurrentDomainRevision(ctx, scope.SpaceID, scope.DomainID.String())
	if err != nil {
		return schemaBackfillCheckpoint{}, err
	}
	return schemaBackfillCheckpoint{EntityKind: entityKind, Transaction: uuid.NewString(), BaseRevision: revision, SnapshotCreatedAt: time.Now().UTC()}, nil
}

func (e schemaBackfillGraphExecutor) promoteNodes(ctx context.Context, input schemaservice.SchemaBackfillExecutionInput, compiled *schemacompile.CompiledSchema, entityID uuid.UUID, binding schemacompile.FieldBinding, sourceNamespace, sourceName string, candidateIDs []string) (int, error) {
	if len(candidateIDs) == 0 {
		return 0, nil
	}
	revision, err := e.graph.CurrentDomainRevision(ctx, input.Scope.SpaceID, input.Scope.DomainID.String())
	if err != nil {
		return 0, err
	}
	tx := schemaBackfillTransaction(input.Scope, uuid.NewString(), session.TransactionModeReadWrite, revision, time.Now().UTC(), input.Action.ID, "schema_backfill_promote")
	processed := 0
	for _, id := range candidateIDs {
		node, err := e.graph.GetNode(ctx, tx, id)
		if err != nil {
			_ = e.graph.DiscardTransactionGraph(ctx, tx.ID)
			return 0, err
		}
		if !schemaBackfillNodeCandidate(compiled, entityID, binding, sourceNamespace, sourceName, node) {
			continue
		}
		if sourceNamespace == binding.Namespace && sourceName == binding.Name {
			if _, err := e.graph.RecanonicalizeNodeFields(ctx, tx, id); err != nil {
				_ = e.graph.DiscardTransactionGraph(ctx, tx.ID)
				return 0, err
			}
		} else {
			properties, payload, meta, err := promoteSchemaValue(node.Properties, node.Payload, node.Meta, sourceNamespace, sourceName, binding.Namespace, binding.Name)
			if err != nil {
				_ = e.graph.DiscardTransactionGraph(ctx, tx.ID)
				return 0, err
			}
			updateMask := []string{sourceNamespace + "." + sourceName, binding.Namespace + "." + binding.Name}
			if _, err := e.graph.UpdateNode(ctx, tx, graph.UpdateNodeInput{NodeID: id, Properties: properties, Payload: payload, Meta: meta, UpdateMask: updateMask}); err != nil {
				_ = e.graph.DiscardTransactionGraph(ctx, tx.ID)
				return 0, err
			}
		}
		processed++
	}
	if processed == 0 {
		return 0, nil
	}
	if _, err := e.graph.CommitTransactionGraph(ctx, tx); err != nil {
		_ = e.graph.DiscardTransactionGraph(ctx, tx.ID)
		return 0, err
	}
	return processed, nil
}

func (e schemaBackfillGraphExecutor) promoteEdges(ctx context.Context, input schemaservice.SchemaBackfillExecutionInput, compiled *schemacompile.CompiledSchema, entityID uuid.UUID, binding schemacompile.FieldBinding, sourceNamespace, sourceName string, candidateIDs []string) (int, error) {
	if len(candidateIDs) == 0 {
		return 0, nil
	}
	revision, err := e.graph.CurrentDomainRevision(ctx, input.Scope.SpaceID, input.Scope.DomainID.String())
	if err != nil {
		return 0, err
	}
	tx := schemaBackfillTransaction(input.Scope, uuid.NewString(), session.TransactionModeReadWrite, revision, time.Now().UTC(), input.Action.ID, "schema_backfill_promote")
	processed := 0
	for _, id := range candidateIDs {
		edge, err := e.graph.GetEdge(ctx, tx, id)
		if err != nil {
			_ = e.graph.DiscardTransactionGraph(ctx, tx.ID)
			return 0, err
		}
		if !schemaBackfillEdgeCandidate(compiled, entityID, binding, sourceNamespace, sourceName, edge) {
			continue
		}
		if sourceNamespace == binding.Namespace && sourceName == binding.Name {
			if _, err := e.graph.RecanonicalizeEdgeFields(ctx, tx, id); err != nil {
				_ = e.graph.DiscardTransactionGraph(ctx, tx.ID)
				return 0, err
			}
		} else {
			properties, payload, meta, err := promoteSchemaValue(edge.Properties, edge.Payload, edge.Meta, sourceNamespace, sourceName, binding.Namespace, binding.Name)
			if err != nil {
				_ = e.graph.DiscardTransactionGraph(ctx, tx.ID)
				return 0, err
			}
			if _, err := e.graph.UpdateEdge(ctx, tx, graph.UpdateEdgeInput{EdgeID: id, Properties: properties, Payload: payload, Meta: meta, UpdateMask: []string{"properties", "payload", "meta"}}); err != nil {
				_ = e.graph.DiscardTransactionGraph(ctx, tx.ID)
				return 0, err
			}
		}
		processed++
	}
	if processed == 0 {
		return 0, nil
	}
	if _, err := e.graph.CommitTransactionGraph(ctx, tx); err != nil {
		_ = e.graph.DiscardTransactionGraph(ctx, tx.ID)
		return 0, err
	}
	return processed, nil
}

func schemaBackfillNodeCandidate(compiled *schemacompile.CompiledSchema, entityID uuid.UUID, binding schemacompile.FieldBinding, sourceNamespace, sourceName string, node graph.Node) bool {
	matched := false
	for _, item := range schemacompile.NodeTypesFor(compiled, node) {
		if item.ID == entityID {
			matched = true
			break
		}
	}
	if !matched || !schemaBucketHas(node.Properties, node.Payload, node.Meta, sourceNamespace, sourceName) {
		return false
	}
	ref := derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: node.ID.String(), Kind: schemaDataKind(binding.Namespace), FieldID: binding.FieldID.String()}
	_, stable := node.CanonicalFields[ref.Key()]
	return !stable
}

func schemaBackfillEdgeCandidate(compiled *schemacompile.CompiledSchema, entityID uuid.UUID, binding schemacompile.FieldBinding, sourceNamespace, sourceName string, edge graph.Edge) bool {
	matched := false
	for _, label := range edge.Labels {
		for _, item := range compiled.EdgeTypesByLabel[label] {
			if item.ID == entityID {
				matched = true
				break
			}
		}
	}
	if !matched || !schemaBucketHas(edge.Properties, edge.Payload, edge.Meta, sourceNamespace, sourceName) {
		return false
	}
	ref := derived.DataRef{EntityKind: derived.EntityKindEdge, EntityID: edge.ID.String(), Kind: schemaDataKind(binding.Namespace), FieldID: binding.FieldID.String()}
	_, stable := edge.CanonicalFields[ref.Key()]
	return !stable
}

func schemaBackfillTransaction(scope schemaservice.DomainCatalogScope, id string, mode session.TransactionMode, revision int64, createdAt time.Time, actionID, label string) session.GraphTransaction {
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	return session.GraphTransaction{ID: id, SpaceID: scope.SpaceID, DomainID: scope.DomainID.String(), Mode: mode, State: session.TransactionStateActive, BaseRevision: revision, Origin: graphchange.OriginMetadata{ClientID: "schema-backfill-worker", OperationID: actionID, Label: label}, CreatedAt: createdAt, LastSeen: createdAt, ExpiresAt: createdAt.Add(schemaBackfillSnapshotLease)}
}

func splitSchemaDynamicPath(value string) (string, string, error) {
	parts := strings.SplitN(strings.TrimSpace(value), ".", 2)
	if len(parts) != 2 || (parts[0] != "properties" && parts[0] != "payload" && parts[0] != "meta") || strings.TrimSpace(parts[1]) == "" {
		return "", "", fmt.Errorf("schema backfill dynamic path is invalid")
	}
	return parts[0], strings.TrimSpace(parts[1]), nil
}

func schemaDataKind(namespace string) derived.DataKind {
	switch namespace {
	case "payload":
		return derived.DataKindPayload
	case "meta":
		return derived.DataKindMeta
	default:
		return derived.DataKindProperty
	}
}

func schemaBucketHas(properties, payload, meta map[string]any, namespace, name string) bool {
	var values map[string]any
	switch namespace {
	case "properties":
		values = properties
	case "payload":
		values = payload
	case "meta":
		values = meta
	}
	_, ok := values[name]
	return ok
}

func promoteSchemaValue(properties, payload, meta map[string]any, sourceNamespace, sourceName, targetNamespace, targetName string) (map[string]any, map[string]any, map[string]any, error) {
	properties = cloneSchemaBackfillMap(properties)
	payload = cloneSchemaBackfillMap(payload)
	meta = cloneSchemaBackfillMap(meta)
	buckets := map[string]map[string]any{"properties": properties, "payload": payload, "meta": meta}
	value, ok := buckets[sourceNamespace][sourceName]
	if !ok {
		return nil, nil, nil, graphservice.ErrNotFound
	}
	delete(buckets[sourceNamespace], sourceName)
	buckets[targetNamespace][targetName] = value
	return properties, payload, meta, nil
}

func cloneSchemaBackfillMap(input map[string]any) map[string]any {
	out := make(map[string]any, len(input))
	for key, value := range input {
		out[key] = value
	}
	return out
}

func encodeSchemaBackfillCheckpoint(checkpoint schemaBackfillCheckpoint) (string, error) {
	raw, err := json.Marshal(checkpoint)
	if err != nil {
		return "", err
	}
	if len(raw) > 4096 {
		return "", fmt.Errorf("schema backfill checkpoint is too large")
	}
	return string(raw), nil
}
