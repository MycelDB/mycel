package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	derivedservice "github.com/myceldb/mycel/internal/derived/service"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingservice "github.com/myceldb/mycel/internal/embedding/service"
	identity "github.com/myceldb/mycel/internal/identity/model"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	inference "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	space "github.com/myceldb/mycel/internal/space/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeEmbeddingBackfillDerived struct {
	work      derivedservice.WorkEvidence
	values    []derivedservice.SourceValue
	published bool
}

func (f *fakeEmbeddingBackfillDerived) EnsureLinearizableRead(context.Context, string) error {
	return nil
}
func (f *fakeEmbeddingBackfillDerived) CurrentRevision(context.Context, string, string) (uint64, error) {
	if f.published {
		return f.work.WorkRevision + 1, nil
	}
	return f.work.WorkRevision, nil
}
func (f *fakeEmbeddingBackfillDerived) ListWork(context.Context, string, string, uint64, derivedservice.WorkFilter) ([]derivedservice.WorkEvidence, error) {
	if f.published {
		return nil, nil
	}
	return []derivedservice.WorkEvidence{f.work}, nil
}
func (f *fakeEmbeddingBackfillDerived) IssueWorkEpoch(context.Context, derivedservice.WorkEvidence) (string, time.Time, error) {
	return "opaque-work-token", time.Now().Add(time.Minute), nil
}
func (f *fakeEmbeddingBackfillDerived) GetSourceSnapshot(context.Context, string, string, string) (derivedservice.WorkEvidence, []derivedservice.SourceValue, []byte, time.Time, error) {
	return f.work, f.values, []byte("initial-source-token"), time.Now().Add(time.Minute), nil
}
func (f *fakeEmbeddingBackfillDerived) IssueSourceSnapshotToken(context.Context, string, derivedservice.WorkEvidence) ([]byte, time.Time, error) {
	return []byte("publication-source-token"), time.Now().Add(time.Minute), nil
}

type fakeEmbeddingBackfillSets struct {
	derived      *fakeEmbeddingBackfillDerived
	view         embeddingservice.SetView
	createReplay *embeddingservice.SetView
	puts         int
	finals       int
	publishes    int
	putErr       error
	publishErr   error
}

func (f *fakeEmbeddingBackfillSets) CreateEmbeddingSet(_ context.Context, input embeddingservice.CreateSetInput) (embeddingservice.SetView, error) {
	if f.createReplay != nil {
		return *f.createReplay, nil
	}
	if f.view.Set.ID == "" {
		f.view = embeddingservice.SetView{Set: embeddingmodel.Set{ID: embeddingmodel.SetID(uuid.NewString()), SpaceID: input.SpaceID, DomainID: input.DomainID, Owner: input.Owner, DefinitionVersionID: input.DefinitionVersionID, EmbeddingTypeID: catalogmodel.EmbeddingTypeID(f.derived.work.EmbeddingTypeID), EmbeddingTypeFingerprint: f.derived.work.EmbeddingTypeFingerprint, Generation: f.derived.work.NextGeneration, State: embeddingmodel.SetStateBuilding, Origin: input.Origin, Sources: input.Sources, SourcePreconditions: input.SourcePreconditions, WorkEpochID: input.WorkEpochID, ExpectedCount: input.ExpectedCount}, RevisionToken: []byte("create-revision"), PublicationToken: []byte("create-publication")}
	}
	return f.view, nil
}
func (f *fakeEmbeddingBackfillSets) GetEmbeddingSet(context.Context, string, string, embeddingmodel.SetID, uint64) (embeddingservice.SetView, uint64, error) {
	return f.view, f.view.Set.Revision, nil
}
func (f *fakeEmbeddingBackfillSets) PutEmbeddingBatch(_ context.Context, input embeddingservice.PutBatchInput) (embeddingservice.SetView, embeddingmodel.BatchProgress, error) {
	if len(input.Instances) != 1 || len(input.Instances[0].VectorFloat32LE) != 8 {
		return embeddingservice.SetView{}, embeddingmodel.BatchProgress{}, errors.New("unexpected managed vector")
	}
	f.puts++
	if f.putErr != nil {
		return embeddingservice.SetView{}, embeddingmodel.BatchProgress{}, f.putErr
	}
	f.view.Set.EmbeddingCount = 1
	f.view.RevisionToken = []byte("batch-revision")
	return f.view, embeddingmodel.BatchProgress{}, nil
}
func (f *fakeEmbeddingBackfillSets) FinalizeEmbeddingSet(context.Context, embeddingservice.FinalizeSetInput) (embeddingservice.SetView, error) {
	f.finals++
	f.view.Set.State = embeddingmodel.SetStateReady
	f.view.RevisionToken = []byte("ready-revision")
	f.view.PublicationToken = []byte("ready-publication")
	return f.view, nil
}
func (f *fakeEmbeddingBackfillSets) PublishEmbeddingSet(_ context.Context, input embeddingservice.PublishSetInput) (embeddingservice.PublicationResult, error) {
	if len(input.SourceSnapshotToken) == 0 {
		return embeddingservice.PublicationResult{}, errors.New("source evidence missing")
	}
	f.publishes++
	if f.publishErr != nil {
		return embeddingservice.PublicationResult{}, f.publishErr
	}
	f.view.Set.State = embeddingmodel.SetStatePublished
	f.derived.published = true
	return embeddingservice.PublicationResult{Set: f.view, Revision: 12}, nil
}
func (f *fakeEmbeddingBackfillSets) AbortEmbeddingSet(context.Context, embeddingservice.AbortSetInput) (embeddingservice.SetView, uint64, error) {
	f.view.Set.State = embeddingmodel.SetStateAborted
	return f.view, 0, nil
}

type fakeEmbeddingBackfillInference struct {
	attempt     inference.InferenceAttempt
	invokes     int
	lastRequest inferenceruntime.InvokeRequest
}

func (f *fakeEmbeddingBackfillInference) GetInferenceAttempt(_ context.Context, scope inference.ResourceScope, id string) (inference.InferenceAttempt, error) {
	if f.attempt.ID == "" || f.attempt.ID != id {
		return inference.InferenceAttempt{}, status.Error(codes.NotFound, "attempt not found")
	}
	return f.attempt, nil
}
func (f *fakeEmbeddingBackfillInference) Invoke(ctx context.Context, input inferenceruntime.InvokeRequest) (inferenceruntime.InvokeResponse, error) {
	f.invokes++
	f.lastRequest = input
	if input.AfterAuthorization != nil {
		if err := input.AfterAuthorization(ctx, inferenceruntime.ResolveResult{}); err != nil {
			return inferenceruntime.InvokeResponse{}, err
		}
	}
	if input.BeforeProviderAttempt != nil {
		if err := input.BeforeProviderAttempt(ctx, inferenceruntime.ResolveResult{}); err != nil {
			return inferenceruntime.InvokeResponse{}, err
		}
	}
	if input.BeforeManagedEmbeddingCompletion == nil {
		return inferenceruntime.InvokeResponse{}, errors.New("managed completion fence missing")
	}
	if err := input.BeforeManagedEmbeddingCompletion(ctx, []float64{1, 0}); err != nil {
		f.attempt = inference.InferenceAttempt{ID: input.ManagedAttemptID, ResourceScope: inference.ResourceScope{SpaceID: input.Resolve.SpaceID, DomainID: input.Resolve.DomainID}, State: inference.InferenceAttemptFailed, ErrorReason: "result_persistence_failed", OutcomeKnown: true, ProviderStartFenced: true}
		return inferenceruntime.InvokeResponse{Allowed: true, Status: inference.UsageStatusFailed}, err
	}
	f.attempt = inference.InferenceAttempt{ID: input.ManagedAttemptID, ResourceScope: inference.ResourceScope{SpaceID: input.Resolve.SpaceID, DomainID: input.Resolve.DomainID}, State: inference.InferenceAttemptSucceeded, ProviderStartFenced: true}
	return inferenceruntime.InvokeResponse{Allowed: true, Embedding: []float64{1, 0}, Status: inference.UsageStatusSucceeded}, nil
}

type fakeEmbeddingBackfillActions struct {
	action                  schemamodel.SchemaBackfillAction
	checkpoints             int
	checkpointLeaseDuration []time.Duration
	ensures                 []string
}

func (f *fakeEmbeddingBackfillActions) GetSchemaBackfillAction(context.Context, schemaservice.DomainCatalogScope, string) (schemamodel.SchemaBackfillAction, error) {
	return f.action, nil
}
func (f *fakeEmbeddingBackfillActions) EnsureEmbeddingBackfillAction(_ context.Context, _ schemaservice.DomainCatalogScope, definitionVersionID, commandID string) (schemamodel.SchemaBackfillAction, error) {
	f.ensures = append(f.ensures, definitionVersionID+":"+commandID)
	return f.action, nil
}
func (f *fakeEmbeddingBackfillActions) CheckpointSchemaBackfillAction(_ context.Context, input schemaservice.CheckpointSchemaBackfillInput) (schemamodel.SchemaBackfillAction, error) {
	f.checkpoints++
	f.checkpointLeaseDuration = append(f.checkpointLeaseDuration, input.LeaseDuration)
	f.action.Checkpoint = input.Checkpoint
	f.action.ProcessedCount = input.ProcessedCount
	f.action.FailedCount = input.FailedCount
	f.action.LeaseExpireTime = time.Now().Add(time.Minute)
	return f.action, nil
}

type fakeEmbeddingBackfillSpaces struct{ owner string }

func (f fakeEmbeddingBackfillSpaces) GetSpace(context.Context, string) (space.Space, error) {
	return space.Space{OwnerID: identity.PrincipalID(f.owner)}, nil
}
func (f fakeEmbeddingBackfillSpaces) ListSpaces(context.Context, bool) ([]space.Space, error) {
	return []space.Space{{OwnerID: identity.PrincipalID(f.owner)}}, nil
}

type fakeEmbeddingBackfillLeader struct{}

func (fakeEmbeddingBackfillLeader) RequireSchemaBackfillLeader(context.Context, schemaservice.DomainCatalogScope) error {
	return nil
}

func embeddingBackfillFixture(t *testing.T) (*schemaBackfillEmbeddingExecutor, schemaservice.SchemaBackfillExecutionInput, *fakeEmbeddingBackfillDerived, *fakeEmbeddingBackfillSets, *fakeEmbeddingBackfillInference, *fakeEmbeddingBackfillActions) {
	t.Helper()
	spaceID := uuid.NewString()
	domainID := uuid.New()
	owner := embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString()}
	versionID := definitionmodel.VersionID(uuid.NewString())
	typeID := uuid.NewString()
	ref := derivedmodel.DataRef{EntityKind: owner.EntityKind, EntityID: owner.EntityID, Kind: derivedmodel.DataKindPayload, DynamicPath: "text"}
	source := derivedmodel.SourceSnapshot{Ref: ref, Revision: derivedmodel.DomainRevision{ConsistencyDomainID: domainID.String(), Revision: 7}, Fingerprint: make([]byte, 32)}
	work := derivedservice.WorkEvidence{SpaceID: spaceID, DomainID: domainID.String(), Owner: owner, DefinitionVersionID: versionID, EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: "type-fingerprint", GenerationMode: definitionmodel.GenerationMycelManaged, Cardinality: definitionmodel.SourceSingle, Sources: []derivedmodel.SourceSnapshot{source}, NextGeneration: 1, ExpectedCount: func() *uint64 { value := uint64(1); return &value }(), WorkRevision: 9}
	derived := &fakeEmbeddingBackfillDerived{work: work, values: []derivedservice.SourceValue{{Ref: ref, Revision: source.Revision, Fingerprint: source.Fingerprint, Value: "source text"}}}
	sets := &fakeEmbeddingBackfillSets{derived: derived}
	inferenceManager := &fakeEmbeddingBackfillInference{}
	action := schemamodel.SchemaBackfillAction{ID: uuid.NewString(), Kind: schemamodel.SchemaBackfillEmbedding, Target: catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: uuid.NewString(), VersionID: string(versionID), SpaceID: spaceID, DomainID: domainID.String()}, DefinitionVersionID: string(versionID), State: schemamodel.SchemaBackfillRunning, LeaseOwner: "worker-a", LeaseGeneration: 1, LeaseExpireTime: time.Now().Add(time.Minute)}
	actions := &fakeEmbeddingBackfillActions{action: action}
	version := definitionmodel.Version{ID: versionID, DefinitionID: definitionmodel.ID(action.Target.ResourceID), SpaceID: spaceID, DomainID: domainID.String(), EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: work.EmbeddingTypeFingerprint, GenerationMode: definitionmodel.GenerationMycelManaged, ManagedGenerationProfileVersionID: uuid.NewString(), FieldBindings: []definitionmodel.FieldBinding{{BindingID: uuid.NewString(), OutputName: "text", Source: definitionmodel.SourceSelector{ValueKind: definitionmodel.SourceDynamicPath, DynamicPath: "payload.text", Cardinality: definitionmodel.SourceSingle, Required: true}}}, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady, ClaimBindingState: catalogmodel.LocalClaimBound}
	value := schemamodel.DomainSchema{DomainID: domainID, Catalog: schemamodel.DomainCatalog{EmbeddingDefinitionVersions: map[definitionmodel.VersionID]definitionmodel.Version{versionID: version}}}
	executor := &schemaBackfillEmbeddingExecutor{derived: derived, embeddings: sets, inference: inferenceManager, actions: actions, spaces: fakeEmbeddingBackfillSpaces{owner: uuid.NewString()}, leaders: fakeEmbeddingBackfillLeader{}}
	input := schemaservice.SchemaBackfillExecutionInput{Scope: schemaservice.DomainCatalogScope{SpaceID: spaceID, DomainID: domainID}, Schema: value, Action: action, LeaseDuration: 30 * time.Second, BatchSize: 10}
	return executor, input, derived, sets, inferenceManager, actions
}

func schemaEmbeddingBackfillSetView(work derivedservice.WorkEvidence, setID embeddingmodel.SetID, workEpochID embeddingmodel.WorkEpochID, state embeddingmodel.SetState) embeddingservice.SetView {
	embeddingCount := uint64(0)
	revisionToken := []byte("building-revision")
	publicationToken := []byte("building-publication")
	if state == embeddingmodel.SetStateReady {
		embeddingCount = 1
		revisionToken = []byte("ready-revision")
		publicationToken = []byte("ready-publication")
	}
	return embeddingservice.SetView{Set: embeddingmodel.Set{
		ID: setID, SpaceID: work.SpaceID, DomainID: work.DomainID, Owner: work.Owner,
		DefinitionVersionID: work.DefinitionVersionID, EmbeddingTypeID: catalogmodel.EmbeddingTypeID(work.EmbeddingTypeID),
		EmbeddingTypeFingerprint: work.EmbeddingTypeFingerprint, Generation: work.NextGeneration, State: state,
		Origin: embeddingmodel.SetOriginMycelManaged, Sources: work.Sources, ExpectedCount: work.ExpectedCount,
		EmbeddingCount: embeddingCount, WorkEpochID: workEpochID,
	}, RevisionToken: revisionToken, PublicationToken: publicationToken}
}

func TestReconcileEmbeddingBackfillsEnqueuesNewGraphWork(t *testing.T) {
	executor, input, _, _, _, actions := embeddingBackfillFixture(t)
	if err := executor.ReconcileEmbeddingBackfills(context.Background(), input.Scope, input.Schema, ""); err != nil {
		t.Fatal(err)
	}
	if len(actions.ensures) != 1 || actions.ensures[0] == "" {
		t.Fatalf("ensures=%v", actions.ensures)
	}
}

func TestExternalSchemaEmbeddingBackfillWaitsForCommonPublication(t *testing.T) {
	executor, input, derived, sets, inferenceManager, _ := embeddingBackfillFixture(t)
	versionID := definitionmodel.VersionID(input.Action.DefinitionVersionID)
	version := input.Schema.Catalog.EmbeddingDefinitionVersions[versionID]
	version.GenerationMode = definitionmodel.GenerationExternal
	version.ManagedGenerationProfileVersionID = ""
	input.Schema.Catalog.EmbeddingDefinitionVersions[versionID] = version
	derived.work.GenerationMode = definitionmodel.GenerationExternal

	result, err := executor.ExecuteSchemaBackfill(context.Background(), input)
	if err != nil || result.Complete || result.Diagnostic != "awaiting external embedding publication" || inferenceManager.invokes != 0 || sets.publishes != 0 {
		t.Fatalf("waiting external result=%+v invokes=%d publishes=%d err=%v", result, inferenceManager.invokes, sets.publishes, err)
	}
	derived.published = true
	result, err = executor.ExecuteSchemaBackfill(context.Background(), input)
	if err != nil || !result.Complete || inferenceManager.invokes != 0 {
		t.Fatalf("completed external result=%+v invokes=%d err=%v", result, inferenceManager.invokes, err)
	}
}

func TestSchemaEmbeddingBackfillCheckpointRenewsConfiguredLeaseAfterOriginalDeadline(t *testing.T) {
	executor, input, _, _, _, actions := embeddingBackfillFixture(t)
	input.LeaseDuration = 37 * time.Second
	input.Action.LeaseExpireTime = time.Now().Add(-time.Second)
	actions.action.LeaseExpireTime = time.Now().Add(time.Minute)

	if _, err := executor.ExecuteSchemaBackfill(context.Background(), input); err != nil {
		t.Fatal(err)
	}
	if len(actions.checkpointLeaseDuration) == 0 {
		t.Fatal("expected a checkpoint")
	}
	for _, got := range actions.checkpointLeaseDuration {
		if got != input.LeaseDuration {
			t.Fatalf("checkpoint lease duration=%s, want configured duration %s", got, input.LeaseDuration)
		}
	}
}

func TestSchemaEmbeddingBackfillStagesBeforeAttemptSuccessAndPublishes(t *testing.T) {
	executor, input, _, sets, inferenceManager, actions := embeddingBackfillFixture(t)
	leaseMutations := 0
	input.WithLeaseMutation = func(_ context.Context, operation func() error) error {
		leaseMutations++
		return operation()
	}
	result, err := executor.ExecuteSchemaBackfill(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Complete || result.ProcessedDelta != 1 || result.FailedDelta != 0 || inferenceManager.invokes != 1 || sets.puts != 1 || sets.finals != 1 || sets.publishes != 1 || actions.checkpoints < 2 || leaseMutations != 5 {
		t.Fatalf("result=%+v invokes=%d puts=%d finals=%d publishes=%d checkpoints=%d serialized_mutations=%d", result, inferenceManager.invokes, sets.puts, sets.finals, sets.publishes, actions.checkpoints, leaseMutations)
	}
	ownerID := executor.spaces.(fakeEmbeddingBackfillSpaces).owner
	if inferenceManager.lastRequest.Resolve.ActorPrincipalID != principalservice.ServicePrincipalManagedGeneration || inferenceManager.lastRequest.Resolve.OnBehalfOfPrincipalID != ownerID {
		t.Fatalf("managed inference identity actor=%q on_behalf_of=%q, want actor=%q on_behalf_of=%q", inferenceManager.lastRequest.Resolve.ActorPrincipalID, inferenceManager.lastRequest.Resolve.OnBehalfOfPrincipalID, principalservice.ServicePrincipalManagedGeneration, ownerID)
	}
}

func TestSchemaEmbeddingBackfillRetriesAfterManagedCompletionFailure(t *testing.T) {
	executor, input, _, sets, inferenceManager, _ := embeddingBackfillFixture(t)
	sets.putErr = status.Error(codes.Aborted, "embedding batch precondition changed")
	first, err := executor.ExecuteSchemaBackfill(context.Background(), input)
	if status.Code(err) != codes.Aborted || first.FailedDelta != 1 || sets.view.Set.State != embeddingmodel.SetStateBuilding || sets.view.Set.EmbeddingCount != 0 || sets.publishes != 0 || inferenceManager.attempt.State != inference.InferenceAttemptFailed {
		t.Fatalf("first failed completion result=%+v set=%+v attempt=%+v err=%v", first, sets.view.Set, inferenceManager.attempt, err)
	}
	checkpoint, err := decodeSchemaEmbeddingBackfillCheckpoint(first.Checkpoint, definitionmodel.VersionID(input.Action.DefinitionVersionID))
	if err != nil || checkpoint.AttemptIndex != 1 {
		t.Fatalf("retry checkpoint=%+v err=%v", checkpoint, err)
	}

	sets.putErr = nil
	input.Action.Checkpoint = first.Checkpoint
	second, err := executor.ExecuteSchemaBackfill(context.Background(), input)
	if err != nil || !second.Complete || second.ProcessedDelta != 1 || inferenceManager.invokes != 2 || sets.puts != 2 || sets.finals != 1 || sets.publishes != 1 {
		t.Fatalf("retry result=%+v invokes=%d puts=%d finals=%d publishes=%d err=%v", second, inferenceManager.invokes, sets.puts, sets.finals, sets.publishes, err)
	}
}

func TestSchemaEmbeddingBackfillAmbiguousAttemptNeverPublishesOrRepeatsProvider(t *testing.T) {
	executor, input, derived, sets, inferenceManager, actions := embeddingBackfillFixture(t)
	workDigest, err := schemaBackfillWorkDigest(derived.work)
	if err != nil {
		t.Fatal(err)
	}
	attemptID := uuid.NewSHA1(schemaBackfillAttemptNamespace, []byte(input.Action.ID+"\x00"+workDigest+"\x000")).String()
	requestID := uuid.NewSHA1(schemaBackfillRequestNamespace, []byte(attemptID)).String()
	setID := embeddingmodel.SetID(uuid.NewString())
	workEpochID := embeddingmodel.WorkEpochID(uuid.NewSHA1(schemaBackfillWorkEpochNamespace, []byte(input.Action.ID+"\x00"+workDigest)).String())
	sets.view = schemaEmbeddingBackfillSetView(derived.work, setID, workEpochID, embeddingmodel.SetStateBuilding)
	inferenceManager.attempt = inference.InferenceAttempt{ID: attemptID, RequestID: requestID, ResourceScope: inference.ResourceScope{SpaceID: input.Scope.SpaceID, DomainID: input.Scope.DomainID.String()}, Operation: string(inference.OperationEmbeddings), UsageMode: inference.WorkloadManagedGeneration, State: inference.InferenceAttemptAmbiguous, ProviderStartFenced: true}
	checkpoint, err := encodeSchemaEmbeddingBackfillCheckpoint(schemaEmbeddingBackfillCheckpoint{Version: 1, DefinitionVersionID: input.Action.DefinitionVersionID, WorkDigest: workDigest, AttemptID: attemptID, SetID: string(setID)})
	if err != nil {
		t.Fatal(err)
	}
	input.Action.Checkpoint = checkpoint
	actions.action.Checkpoint = checkpoint
	result, err := executor.ExecuteSchemaBackfill(context.Background(), input)
	if status.Code(err) != codes.FailedPrecondition || result.FailedDelta != 1 || inferenceManager.invokes != 0 || sets.publishes != 0 {
		t.Fatalf("ambiguous building-set result=%+v invokes=%d publishes=%d err=%v", result, inferenceManager.invokes, sets.publishes, err)
	}
}

func TestSchemaEmbeddingBackfillAmbiguousAttemptPublishesMatchingReadySetWithoutProviderReplay(t *testing.T) {
	executor, input, derived, sets, inferenceManager, actions := embeddingBackfillFixture(t)
	workDigest, err := schemaBackfillWorkDigest(derived.work)
	if err != nil {
		t.Fatal(err)
	}
	attemptID := uuid.NewSHA1(schemaBackfillAttemptNamespace, []byte(input.Action.ID+"\x00"+workDigest+"\x000")).String()
	requestID := uuid.NewSHA1(schemaBackfillRequestNamespace, []byte(attemptID)).String()
	setID := embeddingmodel.SetID(uuid.NewString())
	workEpochID := embeddingmodel.WorkEpochID(uuid.NewSHA1(schemaBackfillWorkEpochNamespace, []byte(input.Action.ID+"\x00"+workDigest)).String())
	sets.view = schemaEmbeddingBackfillSetView(derived.work, setID, workEpochID, embeddingmodel.SetStateReady)
	historicalCreate := sets.view
	historicalCreate.Set.State = embeddingmodel.SetStateBuilding
	historicalCreate.Set.EmbeddingCount = 0
	historicalCreate.RevisionToken = []byte("create-revision")
	historicalCreate.PublicationToken = []byte("create-publication")
	sets.createReplay = &historicalCreate
	sets.view.Set.WorkEpochID = embeddingmodel.WorkEpochID("other-work-epoch")
	inferenceManager.attempt = inference.InferenceAttempt{ID: attemptID, RequestID: requestID, ResourceScope: inference.ResourceScope{SpaceID: input.Scope.SpaceID, DomainID: input.Scope.DomainID.String()}, Operation: string(inference.OperationEmbeddings), UsageMode: inference.WorkloadManagedGeneration, State: inference.InferenceAttemptAmbiguous, ProviderStartFenced: true}
	checkpoint, err := encodeSchemaEmbeddingBackfillCheckpoint(schemaEmbeddingBackfillCheckpoint{Version: 1, DefinitionVersionID: input.Action.DefinitionVersionID, WorkDigest: workDigest, AttemptID: attemptID, SetID: string(setID)})
	if err != nil {
		t.Fatal(err)
	}
	input.Action.Checkpoint = checkpoint
	actions.action.Checkpoint = checkpoint

	result, err := executor.ExecuteSchemaBackfill(context.Background(), input)
	if status.Code(err) != codes.FailedPrecondition || sets.publishes != 0 || inferenceManager.invokes != 0 {
		t.Fatalf("mismatched ready-set result=%+v invokes=%d publishes=%d err=%v", result, inferenceManager.invokes, sets.publishes, err)
	}

	sets.view.Set.WorkEpochID = workEpochID
	result, err = executor.ExecuteSchemaBackfill(context.Background(), input)
	if err != nil || !result.Complete || result.ProcessedDelta != 1 || result.FailedDelta != 0 || inferenceManager.invokes != 0 || sets.puts != 0 || sets.finals != 0 || sets.publishes != 1 || sets.view.Set.State != embeddingmodel.SetStatePublished || inferenceManager.attempt.State != inference.InferenceAttemptAmbiguous {
		t.Fatalf("ambiguous ready-set result=%+v invokes=%d puts=%d finals=%d publishes=%d set=%+v attempt=%+v err=%v", result, inferenceManager.invokes, sets.puts, sets.finals, sets.publishes, sets.view.Set, inferenceManager.attempt, err)
	}
}

func TestSchemaEmbeddingBackfillRetryPublishesReadySetAfterCreateReplay(t *testing.T) {
	executor, input, _, sets, inferenceManager, actions := embeddingBackfillFixture(t)
	sets.publishErr = status.Error(codes.Unavailable, "publication temporarily unavailable")
	first, err := executor.ExecuteSchemaBackfill(context.Background(), input)
	if status.Code(err) != codes.Unavailable || inferenceManager.invokes != 1 || sets.finals != 1 || sets.publishes != 1 || sets.view.Set.State != embeddingmodel.SetStateReady || inferenceManager.attempt.State != inference.InferenceAttemptSucceeded {
		t.Fatalf("first publication failure result=%+v invokes=%d finals=%d publishes=%d set=%+v attempt=%+v err=%v", first, inferenceManager.invokes, sets.finals, sets.publishes, sets.view.Set, inferenceManager.attempt, err)
	}

	sets.publishErr = nil
	historicalCreate := sets.view
	historicalCreate.Set.State = embeddingmodel.SetStateBuilding
	historicalCreate.Set.EmbeddingCount = 0
	historicalCreate.RevisionToken = []byte("create-revision")
	historicalCreate.PublicationToken = []byte("create-publication")
	sets.createReplay = &historicalCreate
	input.Action.Checkpoint = first.Checkpoint
	actions.action.Checkpoint = first.Checkpoint
	second, err := executor.ExecuteSchemaBackfill(context.Background(), input)
	if err != nil || !second.Complete || second.ProcessedDelta != 1 || inferenceManager.invokes != 1 || sets.finals != 1 || sets.publishes != 2 || sets.view.Set.State != embeddingmodel.SetStatePublished {
		t.Fatalf("ready-set retry result=%+v invokes=%d finals=%d publishes=%d current_set=%+v err=%v", second, inferenceManager.invokes, sets.finals, sets.publishes, sets.view.Set, err)
	}
}

func TestSchemaEmbeddingBackfillResumesReadySetWithoutDuplicateProviderCall(t *testing.T) {
	executor, input, derived, sets, inferenceManager, _ := embeddingBackfillFixture(t)
	workDigest, err := schemaBackfillWorkDigest(derived.work)
	if err != nil {
		t.Fatal(err)
	}
	attemptID := uuid.NewSHA1(schemaBackfillAttemptNamespace, []byte(input.Action.ID+"\x00"+workDigest+"\x000")).String()
	workEpochID := uuid.NewSHA1(schemaBackfillWorkEpochNamespace, []byte(input.Action.ID+"\x00"+workDigest)).String()
	sets.view = embeddingservice.SetView{Set: embeddingmodel.Set{ID: embeddingmodel.SetID(uuid.NewString()), SpaceID: input.Scope.SpaceID, DomainID: input.Scope.DomainID.String(), Owner: derived.work.Owner, DefinitionVersionID: derived.work.DefinitionVersionID, EmbeddingTypeID: catalogmodel.EmbeddingTypeID(derived.work.EmbeddingTypeID), EmbeddingTypeFingerprint: derived.work.EmbeddingTypeFingerprint, Generation: derived.work.NextGeneration, State: embeddingmodel.SetStateReady, Origin: embeddingmodel.SetOriginMycelManaged, Sources: derived.work.Sources, WorkEpochID: embeddingmodel.WorkEpochID(workEpochID), EmbeddingCount: 1}, RevisionToken: []byte("ready"), PublicationToken: []byte("publication")}
	inferenceManager.attempt = inference.InferenceAttempt{ID: attemptID, ResourceScope: inference.ResourceScope{SpaceID: input.Scope.SpaceID, DomainID: input.Scope.DomainID.String()}, State: inference.InferenceAttemptSucceeded}
	checkpoint, err := encodeSchemaEmbeddingBackfillCheckpoint(schemaEmbeddingBackfillCheckpoint{Version: 1, DefinitionVersionID: input.Action.DefinitionVersionID, WorkDigest: workDigest, AttemptID: attemptID, SetID: string(sets.view.Set.ID)})
	if err != nil {
		t.Fatal(err)
	}
	input.Action.Checkpoint = checkpoint
	executor.actions.(*fakeEmbeddingBackfillActions).action.Checkpoint = checkpoint
	result, err := executor.ExecuteSchemaBackfill(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Complete || inferenceManager.invokes != 0 || sets.publishes != 1 {
		t.Fatalf("resume result=%+v invokes=%d publishes=%d", result, inferenceManager.invokes, sets.publishes)
	}
}
