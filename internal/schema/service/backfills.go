package service

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	schema "github.com/myceldb/mycel/internal/schema/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultSchemaBackfillLease = 30 * time.Second
	minSchemaBackfillLease     = 5 * time.Second
	maxSchemaBackfillLease     = 5 * time.Minute
	defaultSchemaBackfillRetry = 30 * time.Second
	maxSchemaBackfillRetry     = 24 * time.Hour
)

type AcquireSchemaBackfillInput struct {
	Scope          DomainCatalogScope
	ID             string
	WorkerID       string
	LeaseDuration  time.Duration
	IdempotencyKey string
}

type HeartbeatSchemaBackfillInput struct {
	Scope                   DomainCatalogScope
	ID                      string
	WorkerID                string
	ExpectedLeaseGeneration uint64
	LeaseDuration           time.Duration
	IdempotencyKey          string
}

type CheckpointSchemaBackfillInput struct {
	Scope                   DomainCatalogScope
	ID                      string
	WorkerID                string
	ExpectedLeaseGeneration uint64
	LeaseDuration           time.Duration
	Checkpoint              string
	ProcessedCount          uint64
	FailedCount             uint64
	Diagnostic              string
	IdempotencyKey          string
}

type FinishSchemaBackfillInput struct {
	Scope                   DomainCatalogScope
	ID                      string
	WorkerID                string
	ExpectedLeaseGeneration uint64
	Checkpoint              string
	ProcessedCount          uint64
	FailedCount             uint64
	Diagnostic              string
	RetryDelay              time.Duration
	IdempotencyKey          string
}

func (m *SchemaManager) ListSchemaBackfillActions(ctx context.Context, scope DomainCatalogScope, states ...schema.SchemaBackfillState) ([]schema.SchemaBackfillAction, error) {
	value, err := m.domainCatalogSchema(ctx, scope)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	filter := map[schema.SchemaBackfillState]struct{}{}
	for _, state := range states {
		filter[state] = struct{}{}
	}
	out := make([]schema.SchemaBackfillAction, 0, len(value.Catalog.BackfillActions))
	for _, item := range value.Catalog.BackfillActions {
		if len(filter) > 0 {
			if _, ok := filter[item.State]; !ok {
				continue
			}
		}
		out = append(out, item)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreateRevision != out[j].CreateRevision {
			return out[i].CreateRevision < out[j].CreateRevision
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// EnsureEmbeddingBackfillAction creates a fresh embedding backfill action when
// no non-terminal action exists for the definition version. Completed actions
// represent a historical snapshot and must not prevent later graph revisions
// from being reconciled.
func (m *SchemaManager) EnsureEmbeddingBackfillAction(ctx context.Context, scope DomainCatalogScope, definitionVersionID, commandID string) (schema.SchemaBackfillAction, error) {
	definitionVersionID = strings.TrimSpace(definitionVersionID)
	commandID = strings.TrimSpace(commandID)
	if definitionVersionID == "" || commandID == "" {
		return schema.SchemaBackfillAction{}, status.Error(codes.InvalidArgument, "definition_version_id and command_id are required")
	}
	active, err := m.ListSchemaBackfillActions(ctx, scope, schema.SchemaBackfillPending, schema.SchemaBackfillFailed, schema.SchemaBackfillRunning)
	if err != nil {
		return schema.SchemaBackfillAction{}, err
	}
	for _, item := range active {
		if strings.TrimSpace(item.DefinitionVersionID) == definitionVersionID {
			return item, nil
		}
	}
	var ensured schema.SchemaBackfillAction
	digest := strings.Join([]string{"embedding-backfill-reconcile", scope.SpaceID, scope.DomainID.String(), definitionVersionID, commandID}, "\x00")
	if err := m.mutateDomainCatalog(ctx, scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		var versionFound bool
		var definitionID string
		for _, version := range value.Catalog.EmbeddingDefinitionVersions {
			if string(version.ID) == definitionVersionID {
				versionFound = true
				definitionID = string(version.DefinitionID)
				break
			}
		}
		if !versionFound {
			return status.Error(codes.NotFound, "embedding definition version not found")
		}
		actionID := uuid.NewSHA1(schemaBackfillNamespace, []byte(strings.Join([]string{commandID, definitionID, definitionVersionID, "embedding"}, "\x00"))).String()
		ensured = schema.SchemaBackfillAction{ID: actionID, PlanID: commandID, Kind: schema.SchemaBackfillEmbedding, Target: catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: definitionID, VersionID: definitionVersionID, SpaceID: scope.SpaceID, DomainID: scope.DomainID.String()}, DefinitionVersionID: definitionVersionID, State: schema.SchemaBackfillPending, CreateRevision: revision, UpdateRevision: revision, CreateTime: now, UpdateTime: now}
		if existing, ok := value.Catalog.BackfillActions[actionID]; ok {
			ensured = existing
			return nil
		}
		value.Catalog.BackfillActions[actionID] = ensured
		return nil
	}); err != nil {
		return schema.SchemaBackfillAction{}, err
	}
	return ensured, nil
}

func (m *SchemaManager) GetSchemaBackfillAction(ctx context.Context, scope DomainCatalogScope, id string) (schema.SchemaBackfillAction, error) {
	value, err := m.domainCatalogSchema(ctx, scope)
	if err != nil {
		return schema.SchemaBackfillAction{}, err
	}
	item, ok := value.Catalog.BackfillActions[strings.TrimSpace(id)]
	if !ok {
		return schema.SchemaBackfillAction{}, status.Error(codes.NotFound, "schema backfill action not found")
	}
	return item, nil
}

// AcquireSchemaBackfillAction claims pending/failed work or reclaims a RUNNING
// action whose bounded lease expired. It persists only coordination state; no
// graph scan, provider call, or physical index work runs inside Raft apply.
func (m *SchemaManager) AcquireSchemaBackfillAction(ctx context.Context, input AcquireSchemaBackfillInput) (schema.SchemaBackfillAction, error) {
	input.ID = strings.TrimSpace(input.ID)
	input.WorkerID = strings.TrimSpace(input.WorkerID)
	input.IdempotencyKey = strings.TrimSpace(input.IdempotencyKey)
	input.LeaseDuration = normalizeSchemaBackfillLease(input.LeaseDuration)
	if input.ID == "" || input.WorkerID == "" || input.IdempotencyKey == "" {
		return schema.SchemaBackfillAction{}, status.Error(codes.InvalidArgument, "id, worker_id and idempotency_key are required")
	}
	commandID := catalogCommandID("schema_backfill.acquire", input.IdempotencyKey)
	digest := catalogDigest(input)
	err := m.mutateDomainCatalog(ctx, input.Scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		item, ok := value.Catalog.BackfillActions[input.ID]
		if !ok {
			return status.Error(codes.NotFound, "schema backfill action not found")
		}
		switch item.State {
		case schema.SchemaBackfillPending:
		case schema.SchemaBackfillFailed:
			if !item.NextAttemptTime.IsZero() && now.Before(item.NextAttemptTime) {
				return status.Error(codes.FailedPrecondition, "schema backfill retry is not due")
			}
		case schema.SchemaBackfillRunning:
			if item.LeaseExpireTime.IsZero() || now.Before(item.LeaseExpireTime) {
				return status.Error(codes.Aborted, "schema backfill lease is held by another worker")
			}
		default:
			return status.Error(codes.FailedPrecondition, "schema backfill action is terminal")
		}
		item.State = schema.SchemaBackfillRunning
		item.LeaseOwner = input.WorkerID
		item.LeaseGeneration++
		item.LeaseExpireTime = now.Add(input.LeaseDuration)
		item.NextAttemptTime = time.Time{}
		item.AttemptCount++
		item.Diagnostic = ""
		item.UpdateRevision = revision
		item.UpdateTime = now
		value.Catalog.BackfillActions[item.ID] = item
		return nil
	})
	if err != nil {
		return schema.SchemaBackfillAction{}, err
	}
	return m.GetSchemaBackfillAction(ctx, input.Scope, input.ID)
}

func (m *SchemaManager) HeartbeatSchemaBackfillAction(ctx context.Context, input HeartbeatSchemaBackfillInput) (schema.SchemaBackfillAction, error) {
	input.ID = strings.TrimSpace(input.ID)
	input.WorkerID = strings.TrimSpace(input.WorkerID)
	input.IdempotencyKey = strings.TrimSpace(input.IdempotencyKey)
	input.LeaseDuration = normalizeSchemaBackfillLease(input.LeaseDuration)
	if input.ID == "" || input.WorkerID == "" || input.ExpectedLeaseGeneration == 0 || input.IdempotencyKey == "" {
		return schema.SchemaBackfillAction{}, status.Error(codes.InvalidArgument, "id, worker_id, expected_lease_generation and idempotency_key are required")
	}
	commandID := catalogCommandID("schema_backfill.heartbeat", input.IdempotencyKey)
	digest := catalogDigest(input)
	err := m.mutateDomainCatalog(ctx, input.Scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		item, ok := value.Catalog.BackfillActions[input.ID]
		if !ok {
			return status.Error(codes.NotFound, "schema backfill action not found")
		}
		if err := validateSchemaBackfillLease(item, input.WorkerID, input.ExpectedLeaseGeneration, now); err != nil {
			return err
		}
		item.LeaseExpireTime = now.Add(input.LeaseDuration)
		item.UpdateRevision = revision
		item.UpdateTime = now
		value.Catalog.BackfillActions[item.ID] = item
		return nil
	})
	if err != nil {
		return schema.SchemaBackfillAction{}, err
	}
	return m.GetSchemaBackfillAction(ctx, input.Scope, input.ID)
}

// CheckpointSchemaBackfillAction atomically advances resumable progress and
// renews the caller's exact lease generation.
func (m *SchemaManager) CheckpointSchemaBackfillAction(ctx context.Context, input CheckpointSchemaBackfillInput) (schema.SchemaBackfillAction, error) {
	input.ID = strings.TrimSpace(input.ID)
	input.WorkerID = strings.TrimSpace(input.WorkerID)
	input.Checkpoint = strings.TrimSpace(input.Checkpoint)
	input.Diagnostic = strings.TrimSpace(input.Diagnostic)
	input.IdempotencyKey = strings.TrimSpace(input.IdempotencyKey)
	input.LeaseDuration = normalizeSchemaBackfillLease(input.LeaseDuration)
	if input.ID == "" || input.WorkerID == "" || input.ExpectedLeaseGeneration == 0 || input.IdempotencyKey == "" {
		return schema.SchemaBackfillAction{}, status.Error(codes.InvalidArgument, "id, worker_id, expected_lease_generation and idempotency_key are required")
	}
	if err := validateSchemaBackfillProgress(input.Checkpoint, input.Diagnostic); err != nil {
		return schema.SchemaBackfillAction{}, err
	}
	commandID := catalogCommandID("schema_backfill.checkpoint", input.IdempotencyKey)
	digest := catalogDigest(input)
	err := m.mutateDomainCatalog(ctx, input.Scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		item, ok := value.Catalog.BackfillActions[input.ID]
		if !ok {
			return status.Error(codes.NotFound, "schema backfill action not found")
		}
		if err := validateSchemaBackfillLease(item, input.WorkerID, input.ExpectedLeaseGeneration, now); err != nil {
			return err
		}
		if input.ProcessedCount < item.ProcessedCount || input.FailedCount < item.FailedCount {
			return status.Error(codes.FailedPrecondition, "schema backfill progress cannot move backward")
		}
		item.Checkpoint = input.Checkpoint
		item.ProcessedCount = input.ProcessedCount
		item.FailedCount = input.FailedCount
		item.Diagnostic = input.Diagnostic
		item.LeaseExpireTime = now.Add(input.LeaseDuration)
		item.UpdateRevision = revision
		item.UpdateTime = now
		value.Catalog.BackfillActions[item.ID] = item
		return nil
	})
	if err != nil {
		return schema.SchemaBackfillAction{}, err
	}
	return m.GetSchemaBackfillAction(ctx, input.Scope, input.ID)
}

func (m *SchemaManager) CompleteSchemaBackfillAction(ctx context.Context, input FinishSchemaBackfillInput) (schema.SchemaBackfillAction, error) {
	return m.finishSchemaBackfillAction(ctx, input, schema.SchemaBackfillComplete)
}

func (m *SchemaManager) FailSchemaBackfillAction(ctx context.Context, input FinishSchemaBackfillInput) (schema.SchemaBackfillAction, error) {
	if input.RetryDelay <= 0 {
		input.RetryDelay = defaultSchemaBackfillRetry
	}
	if input.RetryDelay > maxSchemaBackfillRetry {
		input.RetryDelay = maxSchemaBackfillRetry
	}
	return m.finishSchemaBackfillAction(ctx, input, schema.SchemaBackfillFailed)
}

func (m *SchemaManager) finishSchemaBackfillAction(ctx context.Context, input FinishSchemaBackfillInput, target schema.SchemaBackfillState) (schema.SchemaBackfillAction, error) {
	input.ID = strings.TrimSpace(input.ID)
	input.WorkerID = strings.TrimSpace(input.WorkerID)
	input.Checkpoint = strings.TrimSpace(input.Checkpoint)
	input.Diagnostic = strings.TrimSpace(input.Diagnostic)
	input.IdempotencyKey = strings.TrimSpace(input.IdempotencyKey)
	if input.ID == "" || input.WorkerID == "" || input.ExpectedLeaseGeneration == 0 || input.IdempotencyKey == "" {
		return schema.SchemaBackfillAction{}, status.Error(codes.InvalidArgument, "id, worker_id, expected_lease_generation and idempotency_key are required")
	}
	if err := validateSchemaBackfillProgress(input.Checkpoint, input.Diagnostic); err != nil {
		return schema.SchemaBackfillAction{}, err
	}
	commandID := catalogCommandID("schema_backfill."+strings.ToLower(string(target)), input.IdempotencyKey)
	digest := catalogDigest(input)
	err := m.mutateDomainCatalog(ctx, input.Scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		item, ok := value.Catalog.BackfillActions[input.ID]
		if !ok {
			return status.Error(codes.NotFound, "schema backfill action not found")
		}
		if err := validateSchemaBackfillLease(item, input.WorkerID, input.ExpectedLeaseGeneration, now); err != nil {
			return err
		}
		if input.ProcessedCount < item.ProcessedCount || input.FailedCount < item.FailedCount {
			return status.Error(codes.FailedPrecondition, "schema backfill progress cannot move backward")
		}
		item.State = target
		item.Checkpoint = input.Checkpoint
		item.ProcessedCount = input.ProcessedCount
		item.FailedCount = input.FailedCount
		item.Diagnostic = input.Diagnostic
		item.LeaseOwner = ""
		item.LeaseExpireTime = time.Time{}
		if target == schema.SchemaBackfillFailed {
			item.NextAttemptTime = now.Add(input.RetryDelay)
		} else {
			item.NextAttemptTime = time.Time{}
		}
		item.UpdateRevision = revision
		item.UpdateTime = now
		value.Catalog.BackfillActions[item.ID] = item
		return nil
	})
	if err != nil {
		return schema.SchemaBackfillAction{}, err
	}
	return m.GetSchemaBackfillAction(ctx, input.Scope, input.ID)
}

func normalizeSchemaBackfillLease(value time.Duration) time.Duration {
	if value <= 0 {
		return defaultSchemaBackfillLease
	}
	if value < minSchemaBackfillLease {
		return minSchemaBackfillLease
	}
	if value > maxSchemaBackfillLease {
		return maxSchemaBackfillLease
	}
	return value
}

func validateSchemaBackfillProgress(checkpoint, diagnostic string) error {
	if len(checkpoint) > 4096 || len(diagnostic) > 4096 {
		return status.Error(codes.InvalidArgument, "schema backfill checkpoint or diagnostic is too large")
	}
	return nil
}

func validateSchemaBackfillLease(item schema.SchemaBackfillAction, workerID string, generation uint64, now time.Time) error {
	if item.State != schema.SchemaBackfillRunning || item.LeaseOwner != workerID || item.LeaseGeneration != generation {
		return status.Error(codes.Aborted, "schema backfill lease precondition changed")
	}
	if item.LeaseExpireTime.IsZero() || !now.Before(item.LeaseExpireTime) {
		return status.Error(codes.FailedPrecondition, "schema backfill lease expired")
	}
	return nil
}
