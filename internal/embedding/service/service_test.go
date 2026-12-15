package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeAuthority struct {
	revision             uint64
	sets                 map[embeddingmodel.SetID]embeddingmodel.Set
	descriptors          map[embeddingmodel.SetID]embeddingstorage.TypeDescriptor
	instances            map[embeddingmodel.SetID][]embeddingmodel.Instance
	progress             map[string]embeddingmodel.BatchProgress
	sourceRevisions      map[string]derivedmodel.DomainRevision
	lastSetMutationCount int
	commands             map[string]uint64
	securityVisible      bool
}

func newFakeAuthority() *fakeAuthority {
	return &fakeAuthority{sets: map[embeddingmodel.SetID]embeddingmodel.Set{}, descriptors: map[embeddingmodel.SetID]embeddingstorage.TypeDescriptor{}, instances: map[embeddingmodel.SetID][]embeddingmodel.Instance{}, progress: map[string]embeddingmodel.BatchProgress{}, sourceRevisions: map[string]derivedmodel.DomainRevision{}, commands: map[string]uint64{}, securityVisible: true}
}

func (f *fakeAuthority) EnsureLinearizableEmbeddingRead(context.Context, string) error { return nil }
func (f *fakeAuthority) EmbeddingCommandRevision(_ context.Context, _, _, command string) (uint64, bool, error) {
	revision, ok := f.commands[command]
	return revision, ok, nil
}
func (f *fakeAuthority) ReadEmbeddingSetTransaction(_ context.Context, _, _ string, id embeddingmodel.SetID, _ uint64) (embeddingmodel.Set, embeddingstorage.TypeDescriptor, uint64, error) {
	set, ok := f.sets[id]
	if !ok {
		return embeddingmodel.Set{}, embeddingstorage.TypeDescriptor{}, 0, graphstorage.ErrNotFound
	}
	return set, f.descriptors[id], f.revision, nil
}
func (f *fakeAuthority) ReadEmbeddingBatchProgressTransaction(_ context.Context, _, _ string, setID embeddingmodel.SetID, batchID embeddingmodel.BatchID) (embeddingmodel.BatchProgress, error) {
	value, ok := f.progress[string(setID)+"\x00"+string(batchID)]
	if !ok {
		return embeddingmodel.BatchProgress{}, graphstorage.ErrNotFound
	}
	return value, nil
}
func (f *fakeAuthority) ListEmbeddingSetsTransaction(context.Context, string, string, uint64) ([]embeddingmodel.Set, uint64, error) {
	out := make([]embeddingmodel.Set, 0, len(f.sets))
	for _, set := range f.sets {
		out = append(out, set)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, f.revision, nil
}
func (f *fakeAuthority) ListEmbeddingInstancesTransaction(_ context.Context, _, _ string, setID embeddingmodel.SetID, _ uint64) ([]embeddingmodel.Instance, uint64, error) {
	out := append([]embeddingmodel.Instance(nil), f.instances[setID]...)
	return out, f.revision, nil
}
func (f *fakeAuthority) ReadEmbeddingSourceRevision(_ context.Context, _, domainID string, ref derivedmodel.DataRef, _ uint64) (derivedmodel.DomainRevision, bool, error) {
	value, ok := f.sourceRevisions[ref.Key()]
	if !ok && ref.Kind == derivedmodel.DataKindEntity {
		return derivedmodel.DomainRevision{ConsistencyDomainID: domainID, Revision: f.revision + 1}, true, nil
	}
	return value, ok, nil
}
func (f *fakeAuthority) EmbeddingSetSecurityVisible(context.Context, string, string, embeddingmodel.Set) (bool, error) {
	return f.securityVisible, nil
}
func (f *fakeAuthority) CommitEmbeddingSetTransaction(ctx context.Context, value embeddingmodel.Set, descriptor embeddingstorage.TypeDescriptor, expected uint64, command string) (uint64, error) {
	return f.CommitEmbeddingSetTransactions(ctx, []graphstorage.EmbeddingSetMutation{{Set: value, Descriptor: descriptor}}, expected, command)
}
func (f *fakeAuthority) CommitEmbeddingSetTransactions(_ context.Context, mutations []graphstorage.EmbeddingSetMutation, expected uint64, command string) (uint64, error) {
	if revision, ok := f.commands[command]; ok {
		return revision, nil
	}
	if expected != f.revision {
		return 0, graphstorage.ErrConflict
	}
	f.revision++
	f.lastSetMutationCount = len(mutations)
	for _, mutation := range mutations {
		set := mutation.Set
		set.Revision = f.revision
		f.sets[set.ID] = set
		f.descriptors[set.ID] = mutation.Descriptor
	}
	f.commands[command] = f.revision
	return f.revision, nil
}
func (f *fakeAuthority) CommitEmbeddingBatchTransaction(_ context.Context, _, _ string, batch embeddingmodel.Batch, descriptor embeddingstorage.TypeDescriptor, instances []embeddingmodel.Instance, expected uint64, command string) (embeddingmodel.BatchProgress, error) {
	if _, ok := f.commands[command]; ok {
		progress := f.progress[string(batch.SetID)+"\x00"+string(batch.ID)]
		progress.AlreadyCommitted = true
		return progress, nil
	}
	if expected != f.revision {
		return embeddingmodel.BatchProgress{}, graphstorage.ErrConflict
	}
	set, ok := f.sets[batch.SetID]
	if !ok {
		return embeddingmodel.BatchProgress{}, graphstorage.ErrNotFound
	}
	f.revision++
	batch.CommittedRevision = f.revision
	batch.VectorCount = uint64(len(instances))
	for _, instance := range instances {
		batch.VectorBytes += uint64(len(instance.VectorFloat32LE))
	}
	set.EmbeddingCount += batch.VectorCount
	set.VectorBytes += batch.VectorBytes
	set.CommittedBatchCount++
	set.Revision = f.revision
	set.UpdateTime = batch.CreateTime
	f.sets[set.ID] = set
	f.descriptors[set.ID] = descriptor
	f.instances[set.ID] = append(f.instances[set.ID], instances...)
	progress := embeddingmodel.BatchProgress{Batch: batch, CommittedBatchCount: set.CommittedBatchCount, CommittedVectorCount: set.EmbeddingCount, CommittedVectorBytes: set.VectorBytes}
	f.progress[string(set.ID)+"\x00"+string(batch.ID)] = progress
	f.commands[command] = f.revision
	return progress, nil
}

func (f *fakeAuthority) CommitEmbeddingReplacementTransaction(_ context.Context, mutations []graphstorage.EmbeddingSetMutation, batch embeddingmodel.Batch, descriptor embeddingstorage.TypeDescriptor, instance embeddingmodel.Instance, expected uint64, command string) (uint64, error) {
	if revision, ok := f.commands[command]; ok {
		return revision, nil
	}
	if expected != f.revision {
		return 0, graphstorage.ErrConflict
	}
	f.revision++
	batch.CommittedRevision = f.revision
	batch.VectorCount = 1
	batch.VectorBytes = uint64(len(instance.VectorFloat32LE))
	for _, mutation := range mutations {
		set := mutation.Set
		set.Revision = f.revision
		f.sets[set.ID] = set
		f.descriptors[set.ID] = mutation.Descriptor
	}
	f.instances[batch.SetID] = []embeddingmodel.Instance{instance}
	f.progress[string(batch.SetID)+"\x00"+string(batch.ID)] = embeddingmodel.BatchProgress{Batch: batch, CommittedBatchCount: 1, CommittedVectorCount: 1, CommittedVectorBytes: batch.VectorBytes}
	f.commands[command] = f.revision
	f.lastSetMutationCount = len(mutations)
	return f.revision, nil
}

type fakeDefinitionResolver struct{ value definitionmodel.Version }

func (f fakeDefinitionResolver) ResolveEmbeddingDefinitionVersion(context.Context, string, string, definitionmodel.VersionID) (definitionmodel.Version, error) {
	return f.value, nil
}

type fakeTypeResolver struct{ value catalogmodel.EmbeddingType }

func (f fakeTypeResolver) GetEmbeddingType(context.Context, catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error) {
	return f.value, nil
}

func lifecycleFixture(t *testing.T) (*Module, *fakeAuthority, string, string, definitionmodel.VersionID, time.Time) {
	return lifecycleFixtureWithMode(t, definitionmodel.GenerationExternal)
}

func lifecycleFixtureWithMode(t *testing.T, mode definitionmodel.GenerationMode) (*Module, *fakeAuthority, string, string, definitionmodel.VersionID, time.Time) {
	t.Helper()
	spaceID, domainID := uuid.NewString(), uuid.NewString()
	versionID := definitionmodel.VersionID(uuid.NewString())
	typeID := catalogmodel.EmbeddingTypeID(uuid.NewString())
	fingerprint := sha256.Sum256([]byte("phase-4e-type"))
	fingerprintText := hex.EncodeToString(fingerprint[:])
	definition := definitionmodel.Version{ID: versionID, SpaceID: spaceID, DomainID: domainID, EmbeddingTypeID: string(typeID), EmbeddingTypeFingerprint: fingerprintText, GenerationMode: mode, FieldBindings: []definitionmodel.FieldBinding{{OutputName: "text", Source: definitionmodel.SourceSelector{ValueKind: definitionmodel.SourceDynamicPath, DynamicPath: "payload.text", Cardinality: definitionmodel.SourceSingle}}}, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady, ClaimBindingState: catalogmodel.LocalClaimBound}
	embeddingType := catalogmodel.EmbeddingType{ID: typeID, Dimensions: 2, StructuralFingerprint: fingerprintText, Lifecycle: catalogmodel.LifecycleActive, NumericalContract: catalogmodel.NumericalContract{ComponentFormat: catalogmodel.ComponentFloat32, Metric: catalogmodel.MetricCosine, Normalization: catalogmodel.NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true}}
	authority := newFakeAuthority()
	module, err := NewModule(authority, fakeDefinitionResolver{definition}, fakeTypeResolver{embeddingType}, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	module.WithClock(func() time.Time { return now })
	return module, authority, spaceID, domainID, versionID, now
}

func createReadySet(t *testing.T, module *Module, spaceID, domainID string, versionID definitionmodel.VersionID, key string) (SetView, embeddingmodel.Instance) {
	t.Helper()
	created, err := module.CreateEmbeddingSet(context.Background(), CreateSetInput{SpaceID: spaceID, DomainID: domainID, Owner: embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString()}, DefinitionVersionID: versionID, Origin: embeddingmodel.SetOriginCallerUpload, IdempotencyKey: key})
	if err != nil {
		t.Fatal(err)
	}
	instance := embeddingmodel.Instance{ID: embeddingmodel.EmbeddingID(uuid.NewString()), SetID: created.Set.ID, InstanceKey: "only", VectorFloat32LE: []byte{0, 0, 128, 63, 0, 0, 0, 0}}
	digest, err := embeddingmodel.CanonicalBatchDigest(created.Set.ID, []embeddingmodel.Instance{instance})
	if err != nil {
		t.Fatal(err)
	}
	batched, progress, err := module.PutEmbeddingBatch(context.Background(), PutBatchInput{SpaceID: spaceID, DomainID: domainID, SetID: created.Set.ID, Precondition: created.RevisionToken, BatchID: embeddingmodel.BatchID(uuid.NewString()), ContentDigest: digest, Instances: []embeddingmodel.Instance{instance}, IdempotencyKey: key + "-batch"})
	if err != nil || progress.Batch.CommittedRevision == 0 {
		t.Fatalf("put batch progress=%+v err=%v", progress, err)
	}
	setDigest, err := embeddingmodel.CanonicalSetDigest(created.Set.ID, []embeddingmodel.Instance{instance})
	if err != nil {
		t.Fatal(err)
	}
	ready, err := module.FinalizeEmbeddingSet(context.Background(), FinalizeSetInput{SpaceID: spaceID, DomainID: domainID, SetID: created.Set.ID, Precondition: batched.RevisionToken, ExpectedSetDigest: setDigest, IdempotencyKey: key + "-finalize"})
	if err != nil {
		t.Fatal(err)
	}
	return ready, instance
}

func TestEmbeddingLifecyclePublishesAndSupersedesAtomically(t *testing.T) {
	module, authority, spaceID, domainID, versionID, _ := lifecycleFixture(t)
	owner := embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString()}
	create := func(key string) SetView {
		created, err := module.CreateEmbeddingSet(context.Background(), CreateSetInput{SpaceID: spaceID, DomainID: domainID, Owner: owner, DefinitionVersionID: versionID, Origin: embeddingmodel.SetOriginCallerUpload, IdempotencyKey: key})
		if err != nil {
			t.Fatal(err)
		}
		instance := embeddingmodel.Instance{ID: embeddingmodel.EmbeddingID(uuid.NewString()), SetID: created.Set.ID, InstanceKey: "only", VectorFloat32LE: []byte{0, 0, 128, 63, 0, 0, 0, 0}}
		batchDigest, _ := embeddingmodel.CanonicalBatchDigest(created.Set.ID, []embeddingmodel.Instance{instance})
		batched, _, err := module.PutEmbeddingBatch(context.Background(), PutBatchInput{SpaceID: spaceID, DomainID: domainID, SetID: created.Set.ID, Precondition: created.RevisionToken, BatchID: embeddingmodel.BatchID(uuid.NewString()), ContentDigest: batchDigest, Instances: []embeddingmodel.Instance{instance}, IdempotencyKey: key + "-batch"})
		if err != nil {
			t.Fatal(err)
		}
		setDigest, _ := embeddingmodel.CanonicalSetDigest(created.Set.ID, []embeddingmodel.Instance{instance})
		ready, err := module.FinalizeEmbeddingSet(context.Background(), FinalizeSetInput{SpaceID: spaceID, DomainID: domainID, SetID: created.Set.ID, Precondition: batched.RevisionToken, ExpectedSetDigest: setDigest, IdempotencyKey: key + "-finalize"})
		if err != nil {
			t.Fatal(err)
		}
		return ready
	}

	first := create("first")
	published, err := module.PublishEmbeddingSet(context.Background(), PublishSetInput{SpaceID: spaceID, DomainID: domainID, SetID: first.Set.ID, Precondition: first.RevisionToken, PublicationToken: first.PublicationToken, IdempotencyKey: "first-publish"})
	if err != nil || published.Set.Set.State != embeddingmodel.SetStatePublished || published.SupersededSetID != "" {
		t.Fatalf("first publication=%+v err=%v", published, err)
	}
	second := create("second")
	if second.Set.PublicationBaseSetID != first.Set.ID || second.Set.Generation != 2 {
		t.Fatalf("second set base=%s generation=%d", second.Set.PublicationBaseSetID, second.Set.Generation)
	}
	replaced, err := module.PublishEmbeddingSet(context.Background(), PublishSetInput{SpaceID: spaceID, DomainID: domainID, SetID: second.Set.ID, Precondition: second.RevisionToken, PublicationToken: second.PublicationToken, IdempotencyKey: "second-publish"})
	if err != nil {
		t.Fatal(err)
	}
	if replaced.SupersededSetID != first.Set.ID || authority.lastSetMutationCount != 2 {
		t.Fatalf("replacement=%+v mutation_count=%d", replaced, authority.lastSetMutationCount)
	}
	if authority.sets[first.Set.ID].State != embeddingmodel.SetStateSuperseded || authority.sets[second.Set.ID].State != embeddingmodel.SetStatePublished {
		t.Fatalf("states first=%s second=%s", authority.sets[first.Set.ID].State, authority.sets[second.Set.ID].State)
	}
}

func TestEmbeddingListPaginationPinsRevisionAndRejectsRepeatedFilterToken(t *testing.T) {
	module, _, spaceID, domainID, versionID, _ := lifecycleFixture(t)
	owner := embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString()}
	for _, key := range []string{"page-a", "page-b", "page-c"} {
		if _, err := module.CreateEmbeddingSet(context.Background(), CreateSetInput{SpaceID: spaceID, DomainID: domainID, Owner: owner, DefinitionVersionID: versionID, Origin: embeddingmodel.SetOriginCallerUpload, IdempotencyKey: key}); err != nil {
			t.Fatal(err)
		}
	}
	filter := ListSetsFilter{Owner: &owner}
	first, err := module.ListEmbeddingSets(context.Background(), spaceID, domainID, 0, filter, 2, "")
	if err != nil || len(first.Sets) != 2 || first.NextPageToken == "" {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	second, err := module.ListEmbeddingSets(context.Background(), spaceID, domainID, 0, filter, 2, first.NextPageToken)
	if err != nil || len(second.Sets) != 1 || second.NextPageToken != "" || second.Revision != first.Revision {
		t.Fatalf("second=%+v err=%v", second, err)
	}
	other := filter
	other.IncludeDeleted = true
	if _, err := module.ListEmbeddingSets(context.Background(), spaceID, domainID, 0, other, 2, first.NextPageToken); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("filter token error=%v", err)
	}
}

func TestEmbeddingBatchReplayBypassesStaleSetPrecondition(t *testing.T) {
	module, _, spaceID, domainID, versionID, _ := lifecycleFixture(t)
	created, err := module.CreateEmbeddingSet(context.Background(), CreateSetInput{SpaceID: spaceID, DomainID: domainID, Owner: embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString()}, DefinitionVersionID: versionID, Origin: embeddingmodel.SetOriginCallerUpload, IdempotencyKey: "replay-create"})
	if err != nil {
		t.Fatal(err)
	}
	instance := embeddingmodel.Instance{ID: embeddingmodel.EmbeddingID(uuid.NewString()), SetID: created.Set.ID, InstanceKey: "only", VectorFloat32LE: []byte{0, 0, 128, 63, 0, 0, 0, 0}}
	digest, _ := embeddingmodel.CanonicalBatchDigest(created.Set.ID, []embeddingmodel.Instance{instance})
	batchID := embeddingmodel.BatchID(uuid.NewString())
	firstSet, first, err := module.PutEmbeddingBatch(context.Background(), PutBatchInput{SpaceID: spaceID, DomainID: domainID, SetID: created.Set.ID, Precondition: created.RevisionToken, BatchID: batchID, ContentDigest: digest, Instances: []embeddingmodel.Instance{instance}, IdempotencyKey: "replay-batch"})
	if err != nil {
		t.Fatal(err)
	}
	replayedSet, replayed, err := module.PutEmbeddingBatch(context.Background(), PutBatchInput{SpaceID: spaceID, DomainID: domainID, SetID: created.Set.ID, Precondition: created.RevisionToken, BatchID: batchID, ContentDigest: digest, Instances: []embeddingmodel.Instance{instance}, IdempotencyKey: "replay-batch-retry"})
	if err != nil {
		t.Fatal(err)
	}
	if !replayed.AlreadyCommitted || replayed.Batch.CommittedRevision != first.Batch.CommittedRevision || replayedSet.Set.Revision != firstSet.Set.Revision {
		t.Fatalf("first=%+v replayed=%+v", first, replayed)
	}
}

func TestEmbeddingPublicationRejectsChangedSource(t *testing.T) {
	module, authority, spaceID, domainID, versionID, _ := lifecycleFixture(t)
	ref := derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString(), Kind: derivedmodel.DataKindProperty, DynamicPath: "payload.text"}
	authority.revision = 1
	sourceRevision := derivedmodel.DomainRevision{ConsistencyDomainID: domainID, Revision: 1}
	authority.sourceRevisions[ref.Key()] = sourceRevision
	created, err := module.CreateEmbeddingSet(context.Background(), CreateSetInput{SpaceID: spaceID, DomainID: domainID, Owner: embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString()}, DefinitionVersionID: versionID, Origin: embeddingmodel.SetOriginCallerUpload, Sources: []derivedmodel.SourceSnapshot{{Ref: ref, Revision: sourceRevision}}, IdempotencyKey: "source-create"})
	if err != nil {
		t.Fatal(err)
	}
	instance := embeddingmodel.Instance{ID: embeddingmodel.EmbeddingID(uuid.NewString()), SetID: created.Set.ID, InstanceKey: "only", VectorFloat32LE: []byte{0, 0, 128, 63, 0, 0, 0, 0}}
	batchDigest, _ := embeddingmodel.CanonicalBatchDigest(created.Set.ID, []embeddingmodel.Instance{instance})
	batched, _, err := module.PutEmbeddingBatch(context.Background(), PutBatchInput{SpaceID: spaceID, DomainID: domainID, SetID: created.Set.ID, Precondition: created.RevisionToken, BatchID: embeddingmodel.BatchID(uuid.NewString()), ContentDigest: batchDigest, Instances: []embeddingmodel.Instance{instance}, IdempotencyKey: "source-batch"})
	if err != nil {
		t.Fatal(err)
	}
	setDigest, _ := embeddingmodel.CanonicalSetDigest(created.Set.ID, []embeddingmodel.Instance{instance})
	ready, err := module.FinalizeEmbeddingSet(context.Background(), FinalizeSetInput{SpaceID: spaceID, DomainID: domainID, SetID: created.Set.ID, Precondition: batched.RevisionToken, ExpectedSetDigest: setDigest, IdempotencyKey: "source-finalize"})
	if err != nil {
		t.Fatal(err)
	}
	authority.sourceRevisions[ref.Key()] = derivedmodel.DomainRevision{ConsistencyDomainID: domainID, Revision: 99}
	_, err = module.PublishEmbeddingSet(context.Background(), PublishSetInput{SpaceID: spaceID, DomainID: domainID, SetID: ready.Set.ID, Precondition: ready.RevisionToken, PublicationToken: ready.PublicationToken, IdempotencyKey: "source-publish"})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("publish error=%v code=%s", err, status.Code(err))
	}
	var found bool
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(interface{ GetReason() string }); ok && info.GetReason() == ReasonSourcePrecondition {
			found = true
		}
	}
	if !found {
		t.Fatalf("SOURCE_PRECONDITION_FAILED detail missing: %v", err)
	}
}

func TestReplaceEmbeddingPublishesSingleVectorAtomicallyAndReplays(t *testing.T) {
	module, authority, spaceID, domainID, versionID, _ := lifecycleFixture(t)
	owner := embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString()}
	input := ReplaceInput{SpaceID: spaceID, DomainID: domainID, Owner: owner, DefinitionVersionID: versionID, Origin: embeddingmodel.SetOriginCallerUpload, Instance: embeddingmodel.Instance{ID: embeddingmodel.EmbeddingID(uuid.NewString()), InstanceKey: "only", VectorFloat32LE: []byte{0, 0, 128, 63, 0, 0, 0, 0}}, IdempotencyKey: "replace-once"}
	first, err := module.ReplaceEmbedding(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if first.Set.Set.State != embeddingmodel.SetStatePublished || first.Set.Set.EmbeddingCount != 1 || first.Revision == 0 || authority.lastSetMutationCount != 1 {
		t.Fatalf("first replacement=%+v mutation_count=%d", first, authority.lastSetMutationCount)
	}
	before := authority.revision
	replayed, err := module.ReplaceEmbedding(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if authority.revision != before || replayed.Set.Set.ID != first.Set.Set.ID || replayed.Revision != first.Revision {
		t.Fatalf("first=%+v replayed=%+v revision=%d", first, replayed, authority.revision)
	}
	secondInput := input
	secondInput.IdempotencyKey = "replace-twice"
	secondInput.Instance.ID = embeddingmodel.EmbeddingID(uuid.NewString())
	second, err := module.ReplaceEmbedding(context.Background(), secondInput)
	if err != nil {
		t.Fatal(err)
	}
	if second.SupersededSetID != first.Set.Set.ID || authority.lastSetMutationCount != 2 || authority.sets[first.Set.Set.ID].State != embeddingmodel.SetStateSuperseded {
		t.Fatalf("second replacement=%+v prior=%+v", second, authority.sets[first.Set.Set.ID])
	}
}

func TestEmbeddingReadsHideSecurityInvalidatedSets(t *testing.T) {
	module, authority, spaceID, domainID, versionID, _ := lifecycleFixture(t)
	created, err := module.CreateEmbeddingSet(context.Background(), CreateSetInput{SpaceID: spaceID, DomainID: domainID, Owner: embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString()}, DefinitionVersionID: versionID, Origin: embeddingmodel.SetOriginCallerUpload, IdempotencyKey: "security-create"})
	if err != nil {
		t.Fatal(err)
	}
	authority.securityVisible = false
	if _, _, err := module.GetEmbeddingSet(context.Background(), spaceID, domainID, created.Set.ID, 0); status.Code(err) != codes.NotFound {
		t.Fatalf("get error=%v", err)
	}
	listed, err := module.ListEmbeddingSets(context.Background(), spaceID, domainID, 0, ListSetsFilter{}, 50, "")
	if err != nil || len(listed.Sets) != 0 {
		t.Fatalf("listed=%+v err=%v", listed, err)
	}
	if _, err := module.ExportEmbeddingSet(context.Background(), spaceID, domainID, created.Set.ID, 0); status.Code(err) != codes.NotFound {
		t.Fatalf("export error=%v", err)
	}
}

func TestEmbeddingFinalizeRejectsDigestMismatch(t *testing.T) {
	module, _, spaceID, domainID, versionID, _ := lifecycleFixture(t)
	ready, _ := createReadySet(t, module, spaceID, domainID, versionID, "digest")
	if ready.Set.State != embeddingmodel.SetStateReady {
		t.Fatalf("state=%s", ready.Set.State)
	}
	_, err := module.FinalizeEmbeddingSet(context.Background(), FinalizeSetInput{SpaceID: spaceID, DomainID: domainID, SetID: ready.Set.ID, Precondition: ready.RevisionToken, ExpectedSetDigest: sha256.Sum256([]byte("wrong")), IdempotencyKey: "digest-again"})
	if status.Code(err) != codes.FailedPrecondition && !errors.Is(err, ErrInvalidPrecondition) {
		t.Fatalf("finalize error=%v", err)
	}
}

func TestGenerationModesEnforceOriginAndEitherEpochFirstPublicationWins(t *testing.T) {
	for _, test := range []struct {
		name   string
		mode   definitionmodel.GenerationMode
		origin embeddingmodel.SetOrigin
		ok     bool
	}{
		{name: "managed accepts managed", mode: definitionmodel.GenerationMycelManaged, origin: embeddingmodel.SetOriginMycelManaged, ok: true},
		{name: "managed rejects external", mode: definitionmodel.GenerationMycelManaged, origin: embeddingmodel.SetOriginCallerUpload},
		{name: "external accepts external", mode: definitionmodel.GenerationExternal, origin: embeddingmodel.SetOriginExternalWorker, ok: true},
		{name: "external rejects managed", mode: definitionmodel.GenerationExternal, origin: embeddingmodel.SetOriginMycelManaged},
		{name: "either accepts managed", mode: definitionmodel.GenerationEither, origin: embeddingmodel.SetOriginMycelManaged, ok: true},
		{name: "either accepts external", mode: definitionmodel.GenerationEither, origin: embeddingmodel.SetOriginCallerUpload, ok: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			module, _, spaceID, domainID, versionID, _ := lifecycleFixtureWithMode(t, test.mode)
			_, err := module.CreateEmbeddingSet(context.Background(), CreateSetInput{SpaceID: spaceID, DomainID: domainID, Owner: embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString()}, DefinitionVersionID: versionID, Origin: test.origin, WorkEpochID: embeddingmodel.WorkEpochID(uuid.NewString()), IdempotencyKey: "origin"})
			if test.ok && err != nil {
				t.Fatal(err)
			}
			if !test.ok && status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("expected generation mode rejection, got %v", err)
			}
		})
	}

	module, authority, spaceID, domainID, versionID, _ := lifecycleFixtureWithMode(t, definitionmodel.GenerationEither)
	owner := embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString()}
	workEpoch := embeddingmodel.WorkEpochID(uuid.NewString())
	makeReady := func(key string, origin embeddingmodel.SetOrigin) SetView {
		created, err := module.CreateEmbeddingSet(context.Background(), CreateSetInput{SpaceID: spaceID, DomainID: domainID, Owner: owner, DefinitionVersionID: versionID, Origin: origin, WorkEpochID: workEpoch, IdempotencyKey: key})
		if err != nil {
			t.Fatal(err)
		}
		instance := embeddingmodel.Instance{ID: embeddingmodel.EmbeddingID(uuid.NewString()), SetID: created.Set.ID, InstanceKey: "only", VectorFloat32LE: []byte{0, 0, 128, 63, 0, 0, 0, 0}}
		batchDigest, _ := embeddingmodel.CanonicalBatchDigest(created.Set.ID, []embeddingmodel.Instance{instance})
		batched, _, err := module.PutEmbeddingBatch(context.Background(), PutBatchInput{SpaceID: spaceID, DomainID: domainID, SetID: created.Set.ID, Precondition: created.RevisionToken, BatchID: embeddingmodel.BatchID(uuid.NewString()), ContentDigest: batchDigest, Instances: []embeddingmodel.Instance{instance}, IdempotencyKey: key + "-batch"})
		if err != nil {
			t.Fatal(err)
		}
		setDigest, _ := embeddingmodel.CanonicalSetDigest(created.Set.ID, []embeddingmodel.Instance{instance})
		ready, err := module.FinalizeEmbeddingSet(context.Background(), FinalizeSetInput{SpaceID: spaceID, DomainID: domainID, SetID: created.Set.ID, Precondition: batched.RevisionToken, ExpectedSetDigest: setDigest, IdempotencyKey: key + "-finalize"})
		if err != nil {
			t.Fatal(err)
		}
		return ready
	}
	managed := makeReady("managed", embeddingmodel.SetOriginMycelManaged)
	external := makeReady("external", embeddingmodel.SetOriginExternalWorker)
	published, err := module.PublishEmbeddingSet(context.Background(), PublishSetInput{SpaceID: spaceID, DomainID: domainID, SetID: managed.Set.ID, Precondition: managed.RevisionToken, PublicationToken: managed.PublicationToken, IdempotencyKey: "managed-publish"})
	if err != nil || published.Set.Set.State != embeddingmodel.SetStatePublished {
		t.Fatalf("managed publication=%+v err=%v", published, err)
	}
	before := authority.revision
	if _, err := module.PublishEmbeddingSet(context.Background(), PublishSetInput{SpaceID: spaceID, DomainID: domainID, SetID: external.Set.ID, Precondition: external.RevisionToken, PublicationToken: external.PublicationToken, IdempotencyKey: "external-publish"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected duplicate work epoch rejection, got %v", err)
	}
	if authority.revision != before || authority.sets[managed.Set.ID].State != embeddingmodel.SetStatePublished || authority.sets[external.Set.ID].State != embeddingmodel.SetStateReady {
		t.Fatalf("duplicate origin changed authority: revision=%d managed=%s external=%s", authority.revision, authority.sets[managed.Set.ID].State, authority.sets[external.Set.ID].State)
	}
}
