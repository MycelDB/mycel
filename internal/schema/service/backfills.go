package service

import (
	"context"
	"sort"
	"strings"
	"time"

	schema "github.com/myceldb/mycel/internal/schema/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type UpdateSchemaBackfillInput struct {
	Scope          DomainCatalogScope
	ID             string
	ExpectedState  schema.SchemaBackfillState
	TargetState    schema.SchemaBackfillState
	Checkpoint     string
	ProcessedCount uint64
	FailedCount    uint64
	Diagnostic     string
	IdempotencyKey string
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

// UpdateSchemaBackfillAction persists only resumable progress and state. The
// actual graph scan, provider call, or index work must run outside this method
// and outside deterministic Raft apply.
func (m *SchemaManager) UpdateSchemaBackfillAction(ctx context.Context, input UpdateSchemaBackfillInput) (schema.SchemaBackfillAction, error) {
	input.ID = strings.TrimSpace(input.ID)
	input.Checkpoint = strings.TrimSpace(input.Checkpoint)
	input.Diagnostic = strings.TrimSpace(input.Diagnostic)
	input.IdempotencyKey = strings.TrimSpace(input.IdempotencyKey)
	if input.ID == "" || input.ExpectedState == "" || input.TargetState == "" || input.IdempotencyKey == "" {
		return schema.SchemaBackfillAction{}, status.Error(codes.InvalidArgument, "id, expected_state, target_state and idempotency_key are required")
	}
	if len(input.Checkpoint) > 4096 || len(input.Diagnostic) > 4096 {
		return schema.SchemaBackfillAction{}, status.Error(codes.InvalidArgument, "schema backfill checkpoint or diagnostic is too large")
	}
	if !validSchemaBackfillTransition(input.ExpectedState, input.TargetState) {
		return schema.SchemaBackfillAction{}, status.Error(codes.FailedPrecondition, "invalid schema backfill state transition")
	}
	commandID := catalogCommandID("schema_backfill."+strings.ToLower(string(input.TargetState)), input.IdempotencyKey)
	digest := catalogDigest(input)
	err := m.mutateDomainCatalog(ctx, input.Scope, commandID, digest, func(value *schema.DomainSchema, revision uint64, now time.Time) error {
		item, ok := value.Catalog.BackfillActions[input.ID]
		if !ok {
			return status.Error(codes.NotFound, "schema backfill action not found")
		}
		if item.State != input.ExpectedState {
			return status.Error(codes.Aborted, "schema backfill state precondition changed")
		}
		if input.ProcessedCount < item.ProcessedCount || input.FailedCount < item.FailedCount {
			return status.Error(codes.FailedPrecondition, "schema backfill progress cannot move backward")
		}
		if input.TargetState == schema.SchemaBackfillRunning && item.State != schema.SchemaBackfillRunning {
			item.AttemptCount++
		}
		item.State = input.TargetState
		item.Checkpoint = input.Checkpoint
		item.ProcessedCount = input.ProcessedCount
		item.FailedCount = input.FailedCount
		item.Diagnostic = input.Diagnostic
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

func validSchemaBackfillTransition(from, to schema.SchemaBackfillState) bool {
	switch from {
	case schema.SchemaBackfillPending:
		return to == schema.SchemaBackfillRunning || to == schema.SchemaBackfillCancelled
	case schema.SchemaBackfillRunning:
		return to == schema.SchemaBackfillRunning || to == schema.SchemaBackfillComplete || to == schema.SchemaBackfillFailed || to == schema.SchemaBackfillCancelled
	case schema.SchemaBackfillFailed:
		return to == schema.SchemaBackfillRunning || to == schema.SchemaBackfillCancelled
	default:
		return false
	}
}
