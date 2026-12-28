package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/partitioning"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	"github.com/myceldb/mycel/internal/projection"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
)

// IndexBuildCurrentRevision returns a linearizable domain revision before
// replica-local index work begins. The barrier is deliberately outside Raft
// apply and graph publication-critical sections.
func (m *Module) IndexBuildCurrentRevision(ctx context.Context, spaceID, domainID string) (uint64, error) {
	if _, err := m.strongGraphRead(ctx, spaceID); err != nil {
		return 0, err
	}
	store, err := m.store(ctx, spaceID, domainID)
	if err != nil {
		return 0, err
	}
	return store.Revision(), nil
}

// CaptureIndexMembership enumerates the exact published embedding identities
// eligible for an immutable index version at one retained domain revision. It
// never reads or copies authoritative vector bytes.
func (m *Module) CaptureIndexMembership(ctx context.Context, version indexmodel.Version, revision uint64) (map[string][]string, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	version = version.Normalized()
	if err := version.Validate(); err != nil {
		return nil, 0, err
	}
	references, served, _, err := m.CaptureEmbeddingPopulation(ctx, version.SpaceID, version.DomainID, EmbeddingPopulationSelector{
		DefinitionVersionIDs:     version.Membership.EmbeddingDefinitionVersionIDs,
		EmbeddingTypeID:          version.VectorConfiguration.EmbeddingTypeID,
		EmbeddingTypeFingerprint: version.VectorConfiguration.EmbeddingTypeFingerprint,
		Partitioning:             version.Partitioning,
	}, revision)
	if err != nil {
		return nil, served, fmt.Errorf("capture index membership: %w", err)
	}
	partitions := map[string][]string{}
	for _, reference := range references {
		partitions[reference.PartitionKey] = append(partitions[reference.PartitionKey], string(reference.EmbeddingID))
	}
	for key := range partitions {
		sort.Strings(partitions[key])
	}
	return partitions, served, nil
}

// CaptureIndexVectors copies authoritative Float32 bytes for one already
// captured index membership at the same retained revision. Physical index work
// remains outside Raft apply and graph publication-critical sections.
func (m *Module) CaptureIndexVectors(ctx context.Context, version indexmodel.Version, embeddingIDs []string, revision uint64) (map[string][]byte, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	version = version.Normalized()
	if err := version.Validate(); err != nil {
		return nil, 0, err
	}
	handle, err := m.NewEmbeddingReadHandleAt(ctx, version.SpaceID, version.DomainID, revision)
	if err != nil {
		return nil, 0, err
	}
	defer handle.Close()
	ids := make([]embeddingmodel.EmbeddingID, len(embeddingIDs))
	for index, value := range embeddingIDs {
		id, parseErr := uuid.Parse(strings.TrimSpace(value))
		if parseErr != nil || id == uuid.Nil {
			return nil, handle.Revision(), errors.New("index build: embedding identity is invalid")
		}
		ids[index] = embeddingmodel.EmbeddingID(id.String())
	}
	records, err := handle.GetBatch(ids)
	if err != nil {
		return nil, handle.Revision(), err
	}
	vectors := make(map[string][]byte, len(records))
	for _, record := range records {
		id := string(record.EmbeddingID)
		if _, duplicate := vectors[id]; duplicate {
			return nil, handle.Revision(), errors.New("index build: duplicate authoritative vector identity")
		}
		vectors[id] = append([]byte(nil), record.Bytes...)
	}
	return vectors, handle.Revision(), nil
}

func (m *Module) CommittedIndexChangesAfter(ctx context.Context, spaceID, domainID string, afterRevision uint64) ([]graphstorage.CommittedChangeBatch, uint64, error) {
	store, err := m.store(ctx, spaceID, domainID)
	if err != nil {
		return nil, 0, err
	}
	batches, err := store.CommittedChangeBatches(ctx, afterRevision)
	return batches, store.Revision(), err
}

// LocalIndexProjectionFence proves this node still owns the source partition
// before it publishes a physical generation checkpoint.
func (m *Module) LocalIndexProjectionFence(_ context.Context, spaceID string) (uint64, uint64, error) {
	m.mu.Lock()
	groups := m.raftGroups
	local := m.raftLocalNode
	m.mu.Unlock()
	if groups == nil {
		return 1, 1, nil
	}
	leader, routeLocal, group, _, err := m.raftGraphGroupRoute(spaceID)
	if err != nil {
		return 0, 0, err
	}
	if group == nil || leader == 0 || leader != routeLocal || leader != local {
		return 0, 0, raftGraphUnavailable("index maintenance requires the local source-partition leader")
	}
	term, _, _ := group.Progress()
	if term == 0 {
		return 0, 0, raftGraphUnavailable("index maintenance source-partition fence is unavailable")
	}
	return uint64(local), term, nil
}

func (m *Module) IndexProjectionSnapshot(ctx context.Context, spaceID string) (projection.Snapshot, error) {
	if _, err := m.strongGraphRead(ctx, spaceID); err != nil {
		return projection.Snapshot{}, err
	}
	m.mu.Lock()
	manager := m.projectionRegistries
	local := m.localProjectionRegistry
	partitionCount := m.raftPartitionCount
	m.mu.Unlock()
	if manager == nil {
		if local == nil {
			return projection.Snapshot{}, errors.New("index projection registry is unavailable")
		}
		return local.Snapshot(), nil
	}
	partition, err := partitioning.PartitionForSpace(spaceID, partitionCount)
	if err != nil {
		return projection.Snapshot{}, err
	}
	reader, ok := manager.Reader(partition.Uint32())
	if !ok {
		return projection.Snapshot{}, errors.New("index projection registry reader is unavailable")
	}
	return reader.Snapshot(), nil
}

func (m *Module) PublishIndexProjectionRecord(ctx context.Context, spaceID string, record projection.Record, commandID string) error {
	if strings.TrimSpace(commandID) == "" {
		return errors.New("index projection command id is required")
	}
	m.mu.Lock()
	groups := m.raftGroups
	local := m.localProjectionRegistry
	partitionCount := m.raftPartitionCount
	m.mu.Unlock()
	if groups == nil {
		payload, err := json.Marshal(record)
		if err != nil {
			return err
		}
		digest := sha256.Sum256(payload)
		return local.Apply(ctx, commandID, digest[:], record)
	}
	spaceUUID, err := uuid.Parse(spaceID)
	if err != nil {
		return err
	}
	_, err = projection.ProposePartitionRecord(ctx, groups, spaceUUID, partitionCount, record, commandID)
	return err
}

func findIndexPartitionField(schema schemamodel.DomainSchema, fieldID string) (schemamodel.FieldSpec, bool) {
	if fieldID == "" {
		return schemamodel.FieldSpec{}, false
	}
	for _, nodeType := range schema.NodeTypes {
		for _, fields := range [][]schemamodel.FieldSpec{nodeType.Properties, nodeType.Payload, nodeType.Meta} {
			for _, field := range fields {
				if field.ID.String() == fieldID {
					return field, true
				}
			}
		}
	}
	for _, edgeType := range schema.EdgeTypes {
		for _, fields := range [][]schemamodel.FieldSpec{edgeType.Properties, edgeType.Payload, edgeType.Meta} {
			for _, field := range fields {
				if field.ID.String() == fieldID {
					return field, true
				}
			}
		}
	}
	return schemamodel.FieldSpec{}, false
}

var errIndexOwnerUnavailable = errors.New("index build: embedding owner is unavailable")

func indexPartitionKey(ctx context.Context, store *graphstorage.LocalStore, set embeddingmodel.Set, revision uint64, partitioningModel indexmodel.PartitionDefinition, field schemamodel.FieldSpec) (string, error) {
	var canonical map[string]any
	var buckets []map[string]any
	switch set.Owner.EntityKind {
	case derivedmodel.EntityKindNode:
		id, err := uuid.Parse(set.Owner.EntityID)
		if err != nil {
			return "", errors.New("index build: embedding owner identity is invalid")
		}
		node, err := store.GetNodeAt(ctx, graphmodel.NodeID(id), revision)
		if errors.Is(err, graphstorage.ErrNotFound) {
			return "", errIndexOwnerUnavailable
		}
		if err != nil {
			return "", err
		}
		canonical = node.CanonicalFields
		buckets = []map[string]any{node.Properties, node.Payload, node.Meta}
	case derivedmodel.EntityKindEdge:
		id, err := uuid.Parse(set.Owner.EntityID)
		if err != nil {
			return "", errors.New("index build: embedding owner identity is invalid")
		}
		edge, err := store.GetEdgeAt(ctx, graphmodel.EdgeID(id), revision)
		if errors.Is(err, graphstorage.ErrNotFound) {
			return "", errIndexOwnerUnavailable
		}
		if err != nil {
			return "", err
		}
		canonical = edge.CanonicalFields
		buckets = []map[string]any{edge.Properties, edge.Payload, edge.Meta}
	default:
		return "", errors.New("index build: embedding owner kind is unsupported")
	}
	if partitioningModel.Mode == indexmodel.PartitionModeSingle {
		return indexmodel.SinglePartitionKey, nil
	}
	value, ok := canonical[partitioningModel.FieldID]
	if !ok {
		names := append([]string{field.Name}, field.PreviousNames...)
		for _, bucket := range buckets {
			for _, name := range names {
				if candidate, exists := bucket[name]; exists {
					value, ok = candidate, true
					break
				}
			}
			if ok {
				break
			}
		}
	}
	if !ok || value == nil {
		if partitioningModel.MissingValuePolicy == indexmodel.MissingPartitionValueDefault {
			return digestPartitionKey("default", partitioningModel.DefaultPartitionKey), nil
		}
		return "", errors.New("index build: required partition field value is unavailable")
	}
	kind, canonicalValue, err := canonicalIndexPartitionValue(value)
	if err != nil {
		return "", err
	}
	return digestPartitionKey(kind, canonicalValue), nil
}

func canonicalIndexPartitionValue(value any) (string, string, error) {
	switch typed := value.(type) {
	case string:
		return "string", typed, nil
	case bool:
		return "bool", strconv.FormatBool(typed), nil
	case int:
		return "integer", strconv.FormatInt(int64(typed), 10), nil
	case int8:
		return "integer", strconv.FormatInt(int64(typed), 10), nil
	case int16:
		return "integer", strconv.FormatInt(int64(typed), 10), nil
	case int32:
		return "integer", strconv.FormatInt(int64(typed), 10), nil
	case int64:
		return "integer", strconv.FormatInt(typed, 10), nil
	case uint:
		return "unsigned", strconv.FormatUint(uint64(typed), 10), nil
	case uint8:
		return "unsigned", strconv.FormatUint(uint64(typed), 10), nil
	case uint16:
		return "unsigned", strconv.FormatUint(uint64(typed), 10), nil
	case uint32:
		return "unsigned", strconv.FormatUint(uint64(typed), 10), nil
	case uint64:
		return "unsigned", strconv.FormatUint(typed, 10), nil
	case float32:
		if math.IsNaN(float64(typed)) || math.IsInf(float64(typed), 0) {
			return "", "", errors.New("index build: partition field value is not finite")
		}
		return "number", strconv.FormatFloat(float64(typed), 'g', -1, 32), nil
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) {
			return "", "", errors.New("index build: partition field value is not finite")
		}
		return "number", strconv.FormatFloat(typed, 'g', -1, 64), nil
	case json.Number:
		return "number", typed.String(), nil
	case time.Time:
		return "time", typed.UTC().Format(time.RFC3339Nano), nil
	default:
		return "", "", errors.New("index build: partition field value type is unsupported")
	}
}

func digestPartitionKey(kind, value string) string {
	digest := sha256.Sum256([]byte(kind + "\x00" + value))
	return "partition:" + hex.EncodeToString(digest[:])
}
