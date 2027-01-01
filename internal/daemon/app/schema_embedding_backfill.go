package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	derivedservice "github.com/myceldb/mycel/internal/derived/service"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingnumerical "github.com/myceldb/mycel/internal/embedding/numerical"
	embeddingservice "github.com/myceldb/mycel/internal/embedding/service"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	inference "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	inferenceservice "github.com/myceldb/mycel/internal/inference/service"
	schema "github.com/myceldb/mycel/internal/schema/model"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	space "github.com/myceldb/mycel/internal/space/model"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	schemaBackfillWorkEpochNamespace = uuid.MustParse("649a0342-f64f-53bd-8cc8-97899636dfb4")
	schemaBackfillAttemptNamespace   = uuid.MustParse("28560c25-4ef5-52f1-9cf2-0a5896045985")
	schemaBackfillRequestNamespace   = uuid.MustParse("bc08b1e7-1492-529d-b3f8-908addf81486")
	schemaBackfillBatchNamespace     = uuid.MustParse("0da9988d-7fd8-53e2-9a68-f249a8c8dddc")
	schemaBackfillEmbeddingNamespace = uuid.MustParse("8491777d-0c3e-507f-9752-09a4372e04ba")
)

type schemaBackfillExecutor struct {
	graph     schemaBackfillGraphExecutor
	embedding *schemaBackfillEmbeddingExecutor
}

func (e schemaBackfillExecutor) CanExecuteSchemaBackfill(action schema.SchemaBackfillAction) bool {
	switch action.Kind {
	case schema.SchemaBackfillDynamicField:
		return e.graph.CanExecuteSchemaBackfill(action)
	case schema.SchemaBackfillEmbedding:
		return e.embedding != nil && e.embedding.CanExecuteSchemaBackfill(action)
	default:
		return false
	}
}

func (e schemaBackfillExecutor) ReconcileEmbeddingBackfills(ctx context.Context, scope schemaservice.DomainCatalogScope, value schema.DomainSchema, definitionVersionID string) error {
	if e.embedding == nil {
		return nil
	}
	return e.embedding.ReconcileEmbeddingBackfills(ctx, scope, value, definitionVersionID)
}

func (e schemaBackfillExecutor) ExecuteSchemaBackfill(ctx context.Context, input schemaservice.SchemaBackfillExecutionInput) (schemaservice.SchemaBackfillExecutionResult, error) {
	if input.Action.Kind == schema.SchemaBackfillEmbedding {
		if e.embedding == nil {
			return schemaservice.SchemaBackfillExecutionResult{}, errors.New("schema embedding backfill executor is unavailable")
		}
		return e.embedding.ExecuteSchemaBackfill(ctx, input)
	}
	return e.graph.ExecuteSchemaBackfill(ctx, input)
}

type schemaBackfillDerivedManager interface {
	EnsureLinearizableRead(context.Context, string) error
	CurrentRevision(context.Context, string, string) (uint64, error)
	ListWork(context.Context, string, string, uint64, derivedservice.WorkFilter) ([]derivedservice.WorkEvidence, error)
	IssueWorkEpoch(context.Context, derivedservice.WorkEvidence) (string, time.Time, error)
	GetSourceSnapshot(context.Context, string, string, string) (derivedservice.WorkEvidence, []derivedservice.SourceValue, []byte, time.Time, error)
	IssueSourceSnapshotToken(context.Context, string, derivedservice.WorkEvidence) ([]byte, time.Time, error)
}

type schemaBackfillEmbeddingManager interface {
	CreateEmbeddingSet(context.Context, embeddingservice.CreateSetInput) (embeddingservice.SetView, error)
	GetEmbeddingSet(context.Context, string, string, embeddingmodel.SetID, uint64) (embeddingservice.SetView, uint64, error)
	PutEmbeddingBatch(context.Context, embeddingservice.PutBatchInput) (embeddingservice.SetView, embeddingmodel.BatchProgress, error)
	FinalizeEmbeddingSet(context.Context, embeddingservice.FinalizeSetInput) (embeddingservice.SetView, error)
	PublishEmbeddingSet(context.Context, embeddingservice.PublishSetInput) (embeddingservice.PublicationResult, error)
	AbortEmbeddingSet(context.Context, embeddingservice.AbortSetInput) (embeddingservice.SetView, uint64, error)
}

type schemaBackfillInferenceManager interface {
	Invoke(context.Context, inferenceruntime.InvokeRequest) (inferenceruntime.InvokeResponse, error)
	GetInferenceAttempt(context.Context, inference.ResourceScope, string) (inference.InferenceAttempt, error)
}

type schemaBackfillActionManager interface {
	GetSchemaBackfillAction(context.Context, schemaservice.DomainCatalogScope, string) (schema.SchemaBackfillAction, error)
	EnsureEmbeddingBackfillAction(context.Context, schemaservice.DomainCatalogScope, string, string) (schema.SchemaBackfillAction, error)
	CheckpointSchemaBackfillAction(context.Context, schemaservice.CheckpointSchemaBackfillInput) (schema.SchemaBackfillAction, error)
}

type schemaBackfillSpaceManager interface {
	GetSpace(context.Context, string) (space.Space, error)
	ListSpaces(context.Context, bool) ([]space.Space, error)
}

type schemaBackfillEmbeddingExecutor struct {
	derived    schemaBackfillDerivedManager
	embeddings schemaBackfillEmbeddingManager
	inference  schemaBackfillInferenceManager
	actions    schemaBackfillActionManager
	spaces     schemaBackfillSpaceManager
	leaders    schemaservice.SchemaBackfillLeaderGate
}

type schemaEmbeddingBackfillCheckpoint struct {
	Version             int    `json:"version"`
	DefinitionVersionID string `json:"definition_version_id"`
	WorkDigest          string `json:"work_digest,omitempty"`
	AttemptIndex        uint32 `json:"attempt_index,omitempty"`
	AttemptID           string `json:"attempt_id,omitempty"`
	SetID               string `json:"set_id,omitempty"`
	ObservedRevision    uint64 `json:"observed_revision,omitempty"`
	WaitingExternal     bool   `json:"waiting_external,omitempty"`
}

func (e *schemaBackfillEmbeddingExecutor) CanExecuteSchemaBackfill(action schema.SchemaBackfillAction) bool {
	return e != nil && action.Kind == schema.SchemaBackfillEmbedding
}

func (e *schemaBackfillEmbeddingExecutor) ReconcileEmbeddingBackfills(ctx context.Context, scope schemaservice.DomainCatalogScope, value schema.DomainSchema, definitionVersionID string) error {
	if e == nil || e.derived == nil || e.actions == nil {
		return errors.New("schema embedding backfill reconciliation dependencies are incomplete")
	}
	for versionID, version := range value.Catalog.Normalize().EmbeddingDefinitionVersions {
		if definitionVersionID != "" && string(versionID) != strings.TrimSpace(definitionVersionID) {
			continue
		}
		if version.Lifecycle != catalogmodel.LifecycleActive || version.Readiness != catalogmodel.ReadinessReady || version.ClaimBindingState != catalogmodel.LocalClaimBound || version.GenerationMode != definitionmodel.GenerationMycelManaged {
			continue
		}
		revision, err := e.derived.CurrentRevision(ctx, scope.SpaceID, scope.DomainID.String())
		if err != nil {
			return err
		}
		if revision == 0 {
			continue
		}
		work, err := e.derived.ListWork(ctx, scope.SpaceID, scope.DomainID.String(), revision, managedSchemaBackfillFilter(version.ID))
		if err != nil {
			return err
		}
		if len(work) == 0 {
			continue
		}
		commandID := strings.Join([]string{"managed-embedding-reconcile", string(version.ID), fmt.Sprintf("%d", revision)}, ":")
		if _, err := e.actions.EnsureEmbeddingBackfillAction(ctx, scope, string(version.ID), commandID); err != nil {
			return err
		}
	}
	return nil
}

func (e *schemaBackfillEmbeddingExecutor) ExecuteSchemaBackfill(ctx context.Context, input schemaservice.SchemaBackfillExecutionInput) (schemaservice.SchemaBackfillExecutionResult, error) {
	if e == nil || e.derived == nil || e.embeddings == nil || e.inference == nil || e.actions == nil || e.spaces == nil || e.leaders == nil {
		return schemaservice.SchemaBackfillExecutionResult{}, errors.New("schema embedding backfill dependencies are incomplete")
	}
	caller, hasPrincipal := daemonauth.PrincipalFromContext(ctx)
	authenticatedCaller := hasPrincipal && strings.TrimSpace(caller.AuthSessionID) != ""
	if !hasPrincipal {
		ctx = daemonauth.ContextWithPrincipal(ctx, daemonauth.Principal{Kind: daemonauth.PrincipalKindService, PrincipalID: principalservice.ServicePrincipalManagedGeneration, Username: "managed-generation"})
	}
	versionID := definitionmodel.VersionID(strings.TrimSpace(input.Action.DefinitionVersionID))
	version, ok := input.Schema.Catalog.Normalize().EmbeddingDefinitionVersions[versionID]
	if !ok || version.ID == "" || string(version.ID) != input.Action.Target.VersionID || version.SpaceID != input.Scope.SpaceID || version.DomainID != input.Scope.DomainID.String() {
		return schemaservice.SchemaBackfillExecutionResult{}, status.Error(codes.FailedPrecondition, "schema embedding backfill definition version is unavailable")
	}
	if version.Lifecycle != catalogmodel.LifecycleActive || version.Readiness != catalogmodel.ReadinessReady || version.ClaimBindingState != catalogmodel.LocalClaimBound {
		return schemaservice.SchemaBackfillExecutionResult{}, status.Error(codes.FailedPrecondition, "schema embedding backfill definition version is not ready")
	}
	if err := e.fence(ctx, input); err != nil {
		return schemaservice.SchemaBackfillExecutionResult{}, err
	}
	if err := e.derived.EnsureLinearizableRead(ctx, input.Scope.SpaceID); err != nil {
		return schemaservice.SchemaBackfillExecutionResult{}, fmt.Errorf("schema embedding backfill linearizable read: %w", err)
	}
	revision, err := e.derived.CurrentRevision(ctx, input.Scope.SpaceID, input.Scope.DomainID.String())
	if err != nil {
		return schemaservice.SchemaBackfillExecutionResult{}, fmt.Errorf("schema embedding backfill current revision: %w", err)
	}
	if version.GenerationMode == definitionmodel.GenerationExternal {
		return e.waitForExternalPublication(ctx, input, version, revision)
	}
	if version.GenerationMode != definitionmodel.GenerationMycelManaged && version.GenerationMode != definitionmodel.GenerationEither {
		return schemaservice.SchemaBackfillExecutionResult{}, status.Error(codes.FailedPrecondition, "schema embedding backfill generation mode is invalid")
	}
	if strings.TrimSpace(version.ManagedGenerationProfileVersionID) == "" {
		return schemaservice.SchemaBackfillExecutionResult{}, status.Error(codes.FailedPrecondition, "schema embedding backfill managed inference profile is unavailable")
	}
	spaceValue, err := e.spaces.GetSpace(ctx, input.Scope.SpaceID)
	if err != nil {
		var listed bool
		var spaces []space.Space
		var listErr error
		if errors.Is(err, spaceservice.ErrSpaceNotFound) || status.Code(err) == codes.NotFound {
			spaces, listErr = e.spaces.ListSpaces(ctx, false)
			if listErr == nil {
				for _, candidate := range spaces {
					if candidate.SpaceID.String() == input.Scope.SpaceID {
						spaceValue = candidate
						listed = true
						break
					}
				}
			}
		}
		if !listed {
			return schemaservice.SchemaBackfillExecutionResult{}, fmt.Errorf("schema embedding backfill space: %w (fallback_count=%d fallback_error=%v)", err, len(spaces), listErr)
		}
	}
	onBehalfOfPrincipalID := strings.TrimSpace(spaceValue.OwnerID.String())
	if _, err := uuid.Parse(onBehalfOfPrincipalID); err != nil {
		return schemaservice.SchemaBackfillExecutionResult{}, status.Error(codes.FailedPrecondition, "schema embedding backfill on-behalf-of principal is unavailable")
	}
	if !authenticatedCaller {
		ctx = daemonauth.ContextWithPrincipal(ctx, daemonauth.Principal{Kind: daemonauth.PrincipalKindHuman, PrincipalID: onBehalfOfPrincipalID})
	}
	ctx = inferenceruntime.WithManagedQueryContext(ctx)
	actorID := principalservice.ServicePrincipalManagedGeneration
	work, err := e.derived.ListWork(ctx, input.Scope.SpaceID, input.Scope.DomainID.String(), revision, managedSchemaBackfillFilter(version.ID))
	if err != nil {
		return schemaservice.SchemaBackfillExecutionResult{}, fmt.Errorf("schema embedding backfill list work: %w", err)
	}
	if len(work) == 0 {
		checkpoint, err := encodeSchemaEmbeddingBackfillCheckpoint(schemaEmbeddingBackfillCheckpoint{Version: 1, DefinitionVersionID: string(version.ID), ObservedRevision: revision})
		return schemaservice.SchemaBackfillExecutionResult{Checkpoint: checkpoint, Complete: true}, err
	}
	limit := input.BatchSize
	if limit <= 0 || limit > len(work) {
		limit = len(work)
	}
	checkpoint, err := decodeSchemaEmbeddingBackfillCheckpoint(input.Action.Checkpoint, version.ID)
	if err != nil {
		return schemaservice.SchemaBackfillExecutionResult{Checkpoint: input.Action.Checkpoint, Diagnostic: "schema embedding backfill checkpoint is invalid"}, err
	}
	processed := uint64(0)
	failed := uint64(0)
	for _, item := range work[:limit] {
		if err := e.fence(ctx, input); err != nil {
			return schemaservice.SchemaBackfillExecutionResult{Checkpoint: mustEncodeSchemaEmbeddingBackfillCheckpoint(checkpoint), ProcessedDelta: processed, FailedDelta: failed}, err
		}
		next, itemErr := e.processWork(ctx, input, version, actorID, onBehalfOfPrincipalID, item, checkpoint, processed)
		checkpoint = next
		if itemErr != nil {
			failed++
			return schemaservice.SchemaBackfillExecutionResult{Checkpoint: mustEncodeSchemaEmbeddingBackfillCheckpoint(checkpoint), ProcessedDelta: processed, FailedDelta: failed}, fmt.Errorf("schema embedding backfill process work: %w", itemErr)
		}
		processed++
		checkpoint = schemaEmbeddingBackfillCheckpoint{Version: 1, DefinitionVersionID: string(version.ID), ObservedRevision: item.WorkRevision}
		if err := e.persistCheckpoint(ctx, input, checkpoint, processed, failed); err != nil {
			return schemaservice.SchemaBackfillExecutionResult{Checkpoint: mustEncodeSchemaEmbeddingBackfillCheckpoint(checkpoint), ProcessedDelta: processed, FailedDelta: failed}, err
		}
	}
	currentRevision, err := e.derived.CurrentRevision(ctx, input.Scope.SpaceID, input.Scope.DomainID.String())
	if err != nil {
		return schemaservice.SchemaBackfillExecutionResult{Checkpoint: mustEncodeSchemaEmbeddingBackfillCheckpoint(checkpoint), ProcessedDelta: processed, FailedDelta: failed}, err
	}
	remaining, err := e.derived.ListWork(ctx, input.Scope.SpaceID, input.Scope.DomainID.String(), currentRevision, managedSchemaBackfillFilter(version.ID))
	if err != nil {
		return schemaservice.SchemaBackfillExecutionResult{Checkpoint: mustEncodeSchemaEmbeddingBackfillCheckpoint(checkpoint), ProcessedDelta: processed, FailedDelta: failed}, err
	}
	checkpoint.ObservedRevision = currentRevision
	return schemaservice.SchemaBackfillExecutionResult{Checkpoint: mustEncodeSchemaEmbeddingBackfillCheckpoint(checkpoint), ProcessedDelta: processed, FailedDelta: failed, Complete: len(remaining) == 0}, nil
}

func (e *schemaBackfillEmbeddingExecutor) waitForExternalPublication(ctx context.Context, input schemaservice.SchemaBackfillExecutionInput, version definitionmodel.Version, revision uint64) (schemaservice.SchemaBackfillExecutionResult, error) {
	work, err := e.derived.ListWork(ctx, input.Scope.SpaceID, input.Scope.DomainID.String(), revision, derivedservice.WorkFilter{DefinitionVersionID: version.ID, GenerationModes: map[definitionmodel.GenerationMode]bool{definitionmodel.GenerationExternal: true}, Freshness: schemaBackfillFreshnessFilter()})
	if err != nil {
		return schemaservice.SchemaBackfillExecutionResult{}, err
	}
	checkpoint, err := encodeSchemaEmbeddingBackfillCheckpoint(schemaEmbeddingBackfillCheckpoint{Version: 1, DefinitionVersionID: string(version.ID), ObservedRevision: revision, WaitingExternal: len(work) != 0})
	if err != nil {
		return schemaservice.SchemaBackfillExecutionResult{}, err
	}
	if len(work) == 0 {
		return schemaservice.SchemaBackfillExecutionResult{Checkpoint: checkpoint, Complete: true}, nil
	}
	return schemaservice.SchemaBackfillExecutionResult{Checkpoint: checkpoint, Diagnostic: "awaiting external embedding publication"}, nil
}

func (e *schemaBackfillEmbeddingExecutor) processWork(ctx context.Context, input schemaservice.SchemaBackfillExecutionInput, version definitionmodel.Version, actorID, onBehalfOfPrincipalID string, work derivedservice.WorkEvidence, checkpoint schemaEmbeddingBackfillCheckpoint, processed uint64) (schemaEmbeddingBackfillCheckpoint, error) {
	workDigest, err := schemaBackfillWorkDigest(work)
	if err != nil {
		return checkpoint, status.Error(codes.FailedPrecondition, "schema embedding backfill work evidence is invalid")
	}
	attemptIndex := uint32(0)
	expectedSetID := ""
	if checkpoint.WorkDigest == workDigest {
		attemptIndex = checkpoint.AttemptIndex
		expectedSetID = checkpoint.SetID
	} else if checkpoint.WorkDigest != "" && checkpoint.SetID != "" {
		if err := e.abortObsoleteSet(ctx, input, embeddingmodel.SetID(checkpoint.SetID)); err != nil {
			return checkpoint, err
		}
	}
	workEpochID := uuid.NewSHA1(schemaBackfillWorkEpochNamespace, []byte(input.Action.ID+"\x00"+workDigest)).String()
	createKey := strings.Join([]string{"schema-backfill", input.Action.ID, workDigest, "create"}, ":")
	workToken, _, err := e.derived.IssueWorkEpoch(ctx, work)
	if err != nil {
		return checkpoint, fmt.Errorf("issue work epoch: %w", err)
	}
	fixedWork, values, _, _, err := e.derived.GetSourceSnapshot(ctx, workToken, input.Scope.SpaceID, input.Scope.DomainID.String())
	if err != nil {
		return checkpoint, fmt.Errorf("get source snapshot: %w", err)
	}
	if !sameManagedBackfillWork(work, fixedWork) {
		return checkpoint, status.Error(codes.Aborted, "schema embedding backfill source snapshot changed")
	}
	providerInput, err := derivedservice.BuildManagedEmbeddingInput(version, fixedWork, values)
	if err != nil {
		return checkpoint, status.Error(codes.FailedPrecondition, err.Error())
	}
	preconditions := make([]derivedmodel.SourcePrecondition, len(fixedWork.Sources))
	for index, source := range fixedWork.Sources {
		preconditions[index] = derivedmodel.SourcePrecondition{Source: source.Ref, ExpectedRevision: source.Revision, RequireCurrent: true}
	}
	var view embeddingservice.SetView
	err = e.withLeaseMutation(ctx, input, func() error {
		var createErr error
		view, createErr = e.embeddings.CreateEmbeddingSet(ctx, embeddingservice.CreateSetInput{SpaceID: input.Scope.SpaceID, DomainID: input.Scope.DomainID.String(), Owner: fixedWork.Owner, DefinitionVersionID: version.ID, Origin: embeddingmodel.SetOriginMycelManaged, Sources: fixedWork.Sources, SourcePreconditions: preconditions, WorkEpochID: embeddingmodel.WorkEpochID(workEpochID), ExpectedCount: fixedWork.ExpectedCount, IdempotencyKey: createKey, CommitFence: func(commitCtx context.Context) error { return e.fence(commitCtx, input) }})
		return createErr
	})
	if err != nil {
		caller, hasCaller := daemonauth.PrincipalFromContext(ctx)
		return checkpoint, fmt.Errorf("create embedding set: caller=%t session=%t kind=%s: %w", hasCaller, hasCaller && strings.TrimSpace(caller.AuthSessionID) != "", caller.Kind, err)
	}
	// The checkpoint pins the set identity across idempotent create replays.
	if expectedSetID != "" && expectedSetID != string(view.Set.ID) {
		return checkpoint, status.Error(codes.FailedPrecondition, "managed embedding set replay does not match the backfill checkpoint")
	}
	// A resumed BUILDING set owns the generation allocated by its original
	// create commit even though fresh work discovery allocates after it.
	fixedWork.NextGeneration = view.Set.Generation
	attemptID := uuid.NewSHA1(schemaBackfillAttemptNamespace, []byte(input.Action.ID+"\x00"+workDigest+"\x00"+fmt.Sprintf("%d", attemptIndex))).String()
	requestID := uuid.NewSHA1(schemaBackfillRequestNamespace, []byte(attemptID)).String()
	checkpoint = schemaEmbeddingBackfillCheckpoint{Version: 1, DefinitionVersionID: string(version.ID), WorkDigest: workDigest, AttemptIndex: attemptIndex, AttemptID: attemptID, SetID: string(view.Set.ID), ObservedRevision: fixedWork.WorkRevision}
	attempt, attemptErr := e.inference.GetInferenceAttempt(ctx, inference.ResourceScope{SpaceID: input.Scope.SpaceID, DomainID: input.Scope.DomainID.String()}, attemptID)
	if attemptErr != nil && status.Code(attemptErr) != codes.NotFound {
		caller, hasCaller := daemonauth.PrincipalFromContext(ctx)
		return checkpoint, fmt.Errorf("get inference attempt: caller=%t session=%t kind=%s: %w", hasCaller, hasCaller && strings.TrimSpace(caller.AuthSessionID) != "", caller.Kind, attemptErr)
	}
	if attemptErr == nil {
		switch attempt.State {
		case inference.InferenceAttemptSucceeded:
			// Create replays its original revision; read current state before checking readiness.
			current, _, err := e.embeddings.GetEmbeddingSet(ctx, input.Scope.SpaceID, input.Scope.DomainID.String(), view.Set.ID, 0)
			if err != nil {
				return checkpoint, fmt.Errorf("get finalized managed embedding set: %w", err)
			}
			view = current
			if view.Set.State != embeddingmodel.SetStateReady {
				return checkpoint, status.Error(codes.FailedPrecondition, "successful managed inference attempt has no finalized embedding set")
			}
			return checkpoint, e.publishWork(ctx, input, fixedWork, view)
		case inference.InferenceAttemptProviderStarted:
			return checkpoint, status.Error(codes.FailedPrecondition, "managed inference provider outcome is ambiguous")
		case inference.InferenceAttemptAmbiguous:
			// A matching READY set proves the managed output was durably persisted,
			// but it does not recover provider usage or justify changing the attempt
			// from AMBIGUOUS. Recover only publication of the existing set.
			if checkpoint.WorkDigest != workDigest || checkpoint.AttemptID != attemptID ||
				checkpoint.SetID == "" || checkpoint.SetID != string(view.Set.ID) ||
				attempt.ID != attemptID || attempt.RequestID != requestID ||
				attempt.ResourceScope != (inference.ResourceScope{SpaceID: input.Scope.SpaceID, DomainID: input.Scope.DomainID.String()}) ||
				attempt.Operation != string(inference.OperationEmbeddings) || attempt.UsageMode != inference.WorkloadManagedGeneration ||
				!attempt.ProviderStartFenced || attempt.OutcomeKnown {
				return checkpoint, status.Error(codes.FailedPrecondition, "ambiguous managed inference attempt does not match the backfill checkpoint")
			}
			current, _, err := e.embeddings.GetEmbeddingSet(ctx, input.Scope.SpaceID, input.Scope.DomainID.String(), view.Set.ID, 0)
			if err != nil {
				return checkpoint, fmt.Errorf("get finalized managed embedding set: %w", err)
			}
			if current.Set.State != embeddingmodel.SetStateReady || current.Set.Origin != embeddingmodel.SetOriginMycelManaged || current.Set.WorkEpochID != embeddingmodel.WorkEpochID(workEpochID) {
				return checkpoint, status.Error(codes.FailedPrecondition, "ambiguous managed inference attempt has no matching finalized embedding set")
			}
			return checkpoint, e.publishWork(ctx, input, fixedWork, current)
		case inference.InferenceAttemptFailed, inference.InferenceAttemptCancelled, inference.InferenceAttemptDenied:
			checkpoint.AttemptIndex++
			checkpoint.AttemptID = ""
			if err := e.persistCheckpoint(ctx, input, checkpoint, processed, 0); err != nil {
				return checkpoint, err
			}
			return checkpoint, status.Error(codes.FailedPrecondition, "managed inference attempt did not produce publishable output")
		}
	}
	if view.Set.State != embeddingmodel.SetStateBuilding || view.Set.EmbeddingCount != 0 {
		return checkpoint, status.Error(codes.FailedPrecondition, "managed embedding set is not eligible for provider output")
	}
	if err := e.persistCheckpoint(ctx, input, checkpoint, processed, 0); err != nil {
		return checkpoint, fmt.Errorf("persist checkpoint before invoke: %w", err)
	}
	batchID := embeddingmodel.BatchID(uuid.NewSHA1(schemaBackfillBatchNamespace, []byte(attemptID)).String())
	embeddingID := embeddingmodel.EmbeddingID(uuid.NewSHA1(schemaBackfillEmbeddingNamespace, []byte(attemptID)).String())
	invoke := inferenceruntime.InvokeRequest{
		Resolve: inferenceruntime.ResolveRequest{SpaceID: input.Scope.SpaceID, DomainID: input.Scope.DomainID.String(), SemanticRuleID: string(version.ID), Operation: inference.OperationEmbeddings, UsageMode: inference.UsageModeSemantic, ProfileRef: version.ManagedGenerationProfileVersionID, ActorPrincipalID: actorID, OnBehalfOfPrincipalID: onBehalfOfPrincipalID, Parameters: schemaBackfillInferenceParameters(version.ResolvedParameters)},
		Input:   providerInput, RequestID: requestID, BatchItems: 1, BudgetRetry: attemptIndex > 0, BudgetRetryIndex: int64(attemptIndex), ManagedProfileVersionID: version.ManagedGenerationProfileVersionID, ManagedAttemptID: attemptID, ManagedUsageMode: inference.WorkloadManagedGeneration,
		AfterAuthorization: func(fenceCtx context.Context, _ inferenceruntime.ResolveResult) error {
			return e.fence(fenceCtx, input)
		},
		BeforeProviderAttempt: func(fenceCtx context.Context, _ inferenceruntime.ResolveResult) error {
			return e.fence(fenceCtx, input)
		},
		BeforeManagedEmbeddingCompletion: func(commitCtx context.Context, vector []float64) error {
			raw, err := embeddingnumerical.EncodeFloat64(vector)
			if err != nil {
				return status.Error(codes.FailedPrecondition, "managed inference output is incompatible with the embedding type")
			}
			refs := make([]derivedmodel.DataRef, len(fixedWork.Sources))
			for index, source := range fixedWork.Sources {
				refs[index] = source.Ref
			}
			instance := embeddingmodel.Instance{ID: embeddingID, SetID: view.Set.ID, InstanceKey: "managed", RepresentedSources: refs, VectorFloat32LE: raw}
			batchDigest, err := embeddingmodel.CanonicalBatchDigest(view.Set.ID, []embeddingmodel.Instance{instance})
			if err != nil {
				return status.Error(codes.FailedPrecondition, "managed embedding batch identity is invalid")
			}
			return e.withLeaseMutation(commitCtx, input, func() error {
				batched, _, err := e.embeddings.PutEmbeddingBatch(commitCtx, embeddingservice.PutBatchInput{SpaceID: input.Scope.SpaceID, DomainID: input.Scope.DomainID.String(), SetID: view.Set.ID, Precondition: view.RevisionToken, BatchID: batchID, ContentDigest: batchDigest, Instances: []embeddingmodel.Instance{instance}, IdempotencyKey: strings.Join([]string{"schema-backfill", input.Action.ID, workDigest, fmt.Sprintf("%d", attemptIndex), "batch"}, ":"), CommitFence: func(fenceCtx context.Context) error { return e.fence(fenceCtx, input) }})
				if err != nil {
					return err
				}
				setDigest, err := embeddingmodel.CanonicalSetDigest(view.Set.ID, []embeddingmodel.Instance{instance})
				if err != nil {
					return status.Error(codes.FailedPrecondition, "managed embedding set identity is invalid")
				}
				ready, err := e.embeddings.FinalizeEmbeddingSet(commitCtx, embeddingservice.FinalizeSetInput{SpaceID: input.Scope.SpaceID, DomainID: input.Scope.DomainID.String(), SetID: view.Set.ID, Precondition: batched.RevisionToken, ExpectedCount: fixedWork.ExpectedCount, ExpectedSetDigest: setDigest, IdempotencyKey: strings.Join([]string{"schema-backfill", input.Action.ID, workDigest, fmt.Sprintf("%d", attemptIndex), "finalize"}, ":"), CommitFence: func(fenceCtx context.Context) error { return e.fence(fenceCtx, input) }})
				if err == nil {
					view = ready
				}
				return err
			})
		},
	}
	_, invokeErr := e.inference.Invoke(ctx, invoke)
	attempt, readErr := e.inference.GetInferenceAttempt(context.WithoutCancel(ctx), inference.ResourceScope{SpaceID: input.Scope.SpaceID, DomainID: input.Scope.DomainID.String()}, attemptID)
	if readErr != nil {
		if invokeErr != nil {
			return checkpoint, errors.Join(invokeErr, readErr)
		}
		return checkpoint, readErr
	}
	if attempt.State != inference.InferenceAttemptSucceeded {
		if attempt.State == inference.InferenceAttemptFailed || attempt.State == inference.InferenceAttemptCancelled || attempt.State == inference.InferenceAttemptDenied {
			checkpoint.AttemptIndex++
			checkpoint.AttemptID = ""
		}
		if invokeErr != nil {
			return checkpoint, invokeErr
		}
		return checkpoint, status.Error(codes.FailedPrecondition, "managed inference attempt did not produce publishable output")
	}
	if invokeErr != nil && view.Set.State != embeddingmodel.SetStateReady {
		return checkpoint, invokeErr
	}
	if view.Set.State != embeddingmodel.SetStateReady {
		latest, _, err := e.embeddings.GetEmbeddingSet(ctx, input.Scope.SpaceID, input.Scope.DomainID.String(), view.Set.ID, 0)
		if err != nil {
			return checkpoint, err
		}
		view = latest
	}
	if view.Set.State != embeddingmodel.SetStateReady {
		return checkpoint, status.Error(codes.FailedPrecondition, "successful managed inference attempt has no finalized embedding set")
	}
	return checkpoint, e.publishWork(ctx, input, fixedWork, view)
}

func (e *schemaBackfillEmbeddingExecutor) abortObsoleteSet(ctx context.Context, input schemaservice.SchemaBackfillExecutionInput, setID embeddingmodel.SetID) error {
	view, _, err := e.embeddings.GetEmbeddingSet(ctx, input.Scope.SpaceID, input.Scope.DomainID.String(), setID, 0)
	if status.Code(err) == codes.NotFound {
		return nil
	}
	if err != nil {
		return err
	}
	if view.Set.State != embeddingmodel.SetStateBuilding && view.Set.State != embeddingmodel.SetStateReady {
		return nil
	}
	return e.withLeaseMutation(ctx, input, func() error {
		_, _, err = e.embeddings.AbortEmbeddingSet(ctx, embeddingservice.AbortSetInput{SpaceID: input.Scope.SpaceID, DomainID: input.Scope.DomainID.String(), SetID: setID, Precondition: view.RevisionToken, Reason: "managed source or publication base changed", IdempotencyKey: strings.Join([]string{"schema-backfill", input.Action.ID, string(setID), "obsolete-abort"}, ":"), CommitFence: func(fenceCtx context.Context) error { return e.fence(fenceCtx, input) }})
		return err
	})
}

func (e *schemaBackfillEmbeddingExecutor) publishWork(ctx context.Context, input schemaservice.SchemaBackfillExecutionInput, work derivedservice.WorkEvidence, view embeddingservice.SetView) error {
	set := view.Set
	if set.Owner != work.Owner || set.DefinitionVersionID != work.DefinitionVersionID || string(set.EmbeddingTypeID) != work.EmbeddingTypeID || set.EmbeddingTypeFingerprint != work.EmbeddingTypeFingerprint || set.Generation != work.NextGeneration || !sameManagedBackfillSources(set.Sources, work.Sources) {
		return status.Error(codes.FailedPrecondition, "managed embedding set does not match fixed source work")
	}
	sourceToken, _, err := e.derived.IssueSourceSnapshotToken(ctx, string(set.WorkEpochID), work)
	if err != nil {
		return err
	}
	return e.withLeaseMutation(ctx, input, func() error {
		_, err = e.embeddings.PublishEmbeddingSet(ctx, embeddingservice.PublishSetInput{SpaceID: input.Scope.SpaceID, DomainID: input.Scope.DomainID.String(), SetID: set.ID, Precondition: view.RevisionToken, PublicationToken: view.PublicationToken, SourceSnapshotToken: sourceToken, IdempotencyKey: strings.Join([]string{"schema-backfill", input.Action.ID, string(set.ID), "publish"}, ":"), CommitFence: func(fenceCtx context.Context) error { return e.fence(fenceCtx, input) }})
		return err
	})
}

func (e *schemaBackfillEmbeddingExecutor) fence(ctx context.Context, input schemaservice.SchemaBackfillExecutionInput) error {
	if err := e.leaders.RequireSchemaBackfillLeader(ctx, input.Scope); err != nil {
		return err
	}
	current, err := e.actions.GetSchemaBackfillAction(ctx, input.Scope, input.Action.ID)
	if err != nil {
		return err
	}
	if current.State != schema.SchemaBackfillRunning || current.LeaseOwner != input.Action.LeaseOwner || current.LeaseGeneration != input.Action.LeaseGeneration || current.LeaseExpireTime.IsZero() || !time.Now().UTC().Before(current.LeaseExpireTime) {
		return status.Error(codes.Aborted, "schema embedding backfill lease changed")
	}
	return nil
}

func (e *schemaBackfillEmbeddingExecutor) persistCheckpoint(ctx context.Context, input schemaservice.SchemaBackfillExecutionInput, checkpoint schemaEmbeddingBackfillCheckpoint, processedDelta, failedDelta uint64) error {
	if input.LeaseDuration <= 0 {
		return status.Error(codes.FailedPrecondition, "schema backfill lease duration is unavailable")
	}
	raw, err := encodeSchemaEmbeddingBackfillCheckpoint(checkpoint)
	if err != nil {
		return err
	}
	identityDigest := sha256.Sum256([]byte(raw + fmt.Sprintf("\x00%d\x00%d", processedDelta, failedDelta)))
	return e.withLeaseMutation(ctx, input, func() error {
		if err := e.fence(ctx, input); err != nil {
			return err
		}
		_, err := e.actions.CheckpointSchemaBackfillAction(ctx, schemaservice.CheckpointSchemaBackfillInput{Scope: input.Scope, ID: input.Action.ID, WorkerID: input.Action.LeaseOwner, ExpectedLeaseGeneration: input.Action.LeaseGeneration, LeaseDuration: input.LeaseDuration, Checkpoint: raw, ProcessedCount: input.Action.ProcessedCount + processedDelta, FailedCount: input.Action.FailedCount + failedDelta, IdempotencyKey: "schema-backfill-managed:" + hex.EncodeToString(identityDigest[:])})
		return err
	})
}

func (e *schemaBackfillEmbeddingExecutor) withLeaseMutation(ctx context.Context, input schemaservice.SchemaBackfillExecutionInput, operation func() error) error {
	if input.WithLeaseMutation == nil {
		return operation()
	}
	return input.WithLeaseMutation(ctx, operation)
}

func managedSchemaBackfillFilter(versionID definitionmodel.VersionID) derivedservice.WorkFilter {
	return derivedservice.WorkFilter{DefinitionVersionID: versionID, GenerationModes: map[definitionmodel.GenerationMode]bool{definitionmodel.GenerationMycelManaged: true, definitionmodel.GenerationEither: true}, Freshness: schemaBackfillFreshnessFilter()}
}

func schemaBackfillFreshnessFilter() map[derivedmodel.Freshness]bool {
	return map[derivedmodel.Freshness]bool{derivedmodel.FreshnessMissing: true, derivedmodel.FreshnessStale: true, derivedmodel.FreshnessInvalid: true}
}

func schemaBackfillWorkDigest(work derivedservice.WorkEvidence) (string, error) {
	sources := append([]derivedmodel.SourceSnapshot(nil), work.Sources...)
	for index := range sources {
		sources[index].Fingerprint = append([]byte(nil), sources[index].Fingerprint...)
	}
	sort.Slice(sources, func(i, j int) bool { return sources[i].Ref.Key() < sources[j].Ref.Key() })
	raw, err := json.Marshal(struct {
		Owner               embeddingmodel.Owner          `json:"owner"`
		DefinitionVersionID definitionmodel.VersionID     `json:"definition_version_id"`
		TypeID              string                        `json:"type_id"`
		TypeFingerprint     string                        `json:"type_fingerprint"`
		Sources             []derivedmodel.SourceSnapshot `json:"sources"`
		CurrentSetID        embeddingmodel.SetID          `json:"current_set_id,omitempty"`
	}{Owner: work.Owner, DefinitionVersionID: work.DefinitionVersionID, TypeID: work.EmbeddingTypeID, TypeFingerprint: work.EmbeddingTypeFingerprint, Sources: sources, CurrentSetID: work.CurrentEmbeddingSetID})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func sameManagedBackfillWork(left, right derivedservice.WorkEvidence) bool {
	if left.SpaceID != right.SpaceID || left.DomainID != right.DomainID || left.Owner != right.Owner || left.DefinitionVersionID != right.DefinitionVersionID || left.EmbeddingTypeID != right.EmbeddingTypeID || left.EmbeddingTypeFingerprint != right.EmbeddingTypeFingerprint || left.NextGeneration != right.NextGeneration || left.CurrentEmbeddingSetID != right.CurrentEmbeddingSetID || left.WorkRevision != right.WorkRevision {
		return false
	}
	return sameManagedBackfillSources(left.Sources, right.Sources)
}

func sameManagedBackfillSources(left, right []derivedmodel.SourceSnapshot) bool {
	if len(left) != len(right) {
		return false
	}
	leftDigest, leftErr := json.Marshal(left)
	rightDigest, rightErr := json.Marshal(right)
	return leftErr == nil && rightErr == nil && string(leftDigest) == string(rightDigest)
}

func schemaBackfillInferenceParameters(values map[string]catalogmodel.ParameterValue) inference.Parameters {
	var out inference.Parameters
	if value, ok := values["temperature"]; ok && value.Kind == catalogmodel.ParameterNumber {
		parameter := value.Number
		out.Temperature = &parameter
	}
	if value, ok := values["max_input_tokens"]; ok && value.Kind == catalogmodel.ParameterInteger {
		out.MaxInputTokens = int(value.Integer)
	}
	if value, ok := values["max_output_tokens"]; ok && value.Kind == catalogmodel.ParameterInteger {
		out.MaxOutputTokens = int(value.Integer)
	}
	if value, ok := values["response_format"]; ok && value.Kind == catalogmodel.ParameterString {
		out.ResponseFormat = value.String
	}
	return out
}

func decodeSchemaEmbeddingBackfillCheckpoint(raw string, versionID definitionmodel.VersionID) (schemaEmbeddingBackfillCheckpoint, error) {
	if strings.TrimSpace(raw) == "" {
		return schemaEmbeddingBackfillCheckpoint{Version: 1, DefinitionVersionID: string(versionID)}, nil
	}
	var checkpoint schemaEmbeddingBackfillCheckpoint
	if err := json.Unmarshal([]byte(raw), &checkpoint); err != nil || checkpoint.Version != 1 || checkpoint.DefinitionVersionID != string(versionID) {
		return schemaEmbeddingBackfillCheckpoint{}, errors.New("schema embedding backfill checkpoint is invalid")
	}
	if checkpoint.WorkDigest != "" {
		if len(checkpoint.WorkDigest) != sha256.Size*2 {
			return schemaEmbeddingBackfillCheckpoint{}, errors.New("schema embedding backfill checkpoint is invalid")
		}
		if checkpoint.AttemptID != "" {
			if _, err := uuid.Parse(checkpoint.AttemptID); err != nil {
				return schemaEmbeddingBackfillCheckpoint{}, errors.New("schema embedding backfill checkpoint is invalid")
			}
		}
		if checkpoint.SetID != "" {
			if _, err := uuid.Parse(checkpoint.SetID); err != nil {
				return schemaEmbeddingBackfillCheckpoint{}, errors.New("schema embedding backfill checkpoint is invalid")
			}
		}
	}
	return checkpoint, nil
}

func encodeSchemaEmbeddingBackfillCheckpoint(checkpoint schemaEmbeddingBackfillCheckpoint) (string, error) {
	raw, err := json.Marshal(checkpoint)
	if err != nil {
		return "", err
	}
	if len(raw) > 4096 {
		return "", errors.New("schema embedding backfill checkpoint is too large")
	}
	return string(raw), nil
}

func mustEncodeSchemaEmbeddingBackfillCheckpoint(checkpoint schemaEmbeddingBackfillCheckpoint) string {
	raw, _ := encodeSchemaEmbeddingBackfillCheckpoint(checkpoint)
	return raw
}

var _ schemaBackfillInferenceManager = (*inferenceservice.Module)(nil)
