package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingnumerical "github.com/myceldb/mycel/internal/embedding/numerical"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var setIDNamespace = uuid.MustParse("66b59022-79af-5aa4-b4e4-3396e57bf4d6")

type Module struct {
	authority            Authority
	definitions          DefinitionResolver
	types                TypeResolver
	tokens               tokenCodec
	now                  func() time.Time
	sourceTokenValidator SourceSnapshotTokenValidator
	deletionChecker      DeletionReferenceChecker
}

func NewModule(authority Authority, definitions DefinitionResolver, types TypeResolver, tokenKey []byte) (*Module, error) {
	if authority == nil || definitions == nil || types == nil {
		return nil, fmt.Errorf("embedding authority, definition resolver, and type resolver are required")
	}
	codec, err := newTokenCodec(tokenKey)
	if err != nil {
		return nil, err
	}
	return &Module{authority: authority, definitions: definitions, types: types, tokens: codec, now: func() time.Time { return time.Now().UTC() }}, nil
}

func (m *Module) WithClock(now func() time.Time) *Module {
	if now != nil {
		m.now = now
	}
	return m
}

func (m *Module) WithSourceSnapshotTokenValidator(validator SourceSnapshotTokenValidator) *Module {
	m.sourceTokenValidator = validator
	return m
}

func (m *Module) WithDeletionReferenceChecker(checker DeletionReferenceChecker) *Module {
	m.deletionChecker = checker
	return m
}

func (m *Module) CreateEmbeddingSet(ctx context.Context, input CreateSetInput) (SetView, error) {
	spaceID, domainID, err := validateScope(input.SpaceID, input.DomainID)
	if err != nil {
		return SetView{}, err
	}
	if strings.TrimSpace(input.IdempotencyKey) == "" {
		return SetView{}, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	if err := input.Owner.Validate(); err != nil {
		return SetView{}, status.Error(codes.InvalidArgument, err.Error())
	}
	if _, err := uuid.Parse(string(input.DefinitionVersionID)); err != nil {
		return SetView{}, status.Error(codes.InvalidArgument, "embedding_definition_version_id must be a UUID")
	}
	setID := input.SetID
	if setID == "" {
		setID = embeddingmodel.SetID(uuid.NewSHA1(setIDNamespace, []byte("create\x00"+spaceID+"\x00"+domainID+"\x00"+strings.TrimSpace(input.IdempotencyKey))).String())
	}
	if _, err := uuid.Parse(string(setID)); err != nil {
		return SetView{}, status.Error(codes.InvalidArgument, "embedding_set_id must be a UUID")
	}
	if err := m.authority.EnsureLinearizableEmbeddingRead(ctx, spaceID); err != nil {
		return SetView{}, err
	}
	commandID := embeddingCommandID("create", input.IdempotencyKey)
	if replay, ok, err := m.replayedSet(ctx, spaceID, domainID, setID, commandID); err != nil {
		return SetView{}, err
	} else if ok {
		if err := validateCreateReplay(replay.Set, input); err != nil {
			return SetView{}, err
		}
		return replay, nil
	}
	definition, embeddingType, descriptor, err := m.resolveContracts(ctx, spaceID, domainID, input.DefinitionVersionID)
	if err != nil {
		return SetView{}, err
	}
	if err := validateOrigin(definition.GenerationMode, input.Origin); err != nil {
		return SetView{}, err
	}
	sets, domainRevision, err := m.authority.ListEmbeddingSetsTransaction(ctx, spaceID, domainID, 0)
	if err != nil {
		return SetView{}, mapAuthorityError(err, "list embedding sets")
	}
	if err := m.validateOwnerVisible(ctx, spaceID, domainID, input.Owner, domainRevision); err != nil {
		return SetView{}, err
	}
	buildingCount := 0
	var unfinalizedBytes uint64
	var highestGeneration uint64
	var current *embeddingmodel.Set
	for index := range sets {
		set := sets[index]
		if set.State == embeddingmodel.SetStateBuilding {
			buildingCount++
			unfinalizedBytes += set.VectorBytes
		}
		if samePublicationIdentity(set, input.Owner, input.DefinitionVersionID) {
			if set.Generation > highestGeneration {
				highestGeneration = set.Generation
			}
			if set.State == embeddingmodel.SetStatePublished {
				copy := set
				current = &copy
			}
		}
	}
	if buildingCount >= embeddingmodel.MaximumBuildingSetsPerScope {
		return SetView{}, limitError(ReasonBuildingSetLimitExceeded, "active BUILDING embedding set limit exceeded", embeddingmodel.MaximumBuildingSetsPerScope, uint64(buildingCount+1))
	}
	if unfinalizedBytes >= embeddingmodel.MaximumUnfinalizedVectorBytes {
		return SetView{}, limitError(ReasonBuildingSetLimitExceeded, "unfinalized embedding vector byte limit exceeded", embeddingmodel.MaximumUnfinalizedVectorBytes, unfinalizedBytes)
	}
	maximumBytes := embeddingmodel.DefaultMaximumSetVectorBytes
	if input.MaximumVectorBytes != nil {
		if *input.MaximumVectorBytes == 0 || *input.MaximumVectorBytes > embeddingmodel.DefaultMaximumSetVectorBytes {
			return SetView{}, status.Errorf(codes.InvalidArgument, "maximum_vector_bytes must be between 1 and %d", embeddingmodel.DefaultMaximumSetVectorBytes)
		}
		maximumBytes = *input.MaximumVectorBytes
	}
	sources, preconditions, sourceFingerprint, err := m.validateCreateSources(ctx, spaceID, domainID, domainRevision, input.Sources, input.SourcePreconditions)
	if err != nil {
		return SetView{}, err
	}
	now := m.timestamp()
	set := embeddingmodel.Set{
		ID:                       setID,
		SpaceID:                  spaceID,
		DomainID:                 domainID,
		Owner:                    input.Owner,
		DefinitionVersionID:      input.DefinitionVersionID,
		EmbeddingTypeID:          embeddingType.ID,
		EmbeddingTypeFingerprint: embeddingType.StructuralFingerprint,
		Generation:               highestGeneration + 1,
		State:                    embeddingmodel.SetStateBuilding,
		Origin:                   input.Origin,
		Sources:                  sources,
		SourcePreconditions:      preconditions,
		SourceFingerprint:        sourceFingerprint,
		ExpectedCount:            cloneUint64(input.ExpectedCount),
		MaximumVectorBytes:       maximumBytes,
		WorkEpochID:              input.WorkEpochID,
		CreateTime:               now,
		UpdateTime:               now,
	}
	if current != nil {
		set.PublicationBaseSetID = current.ID
		set.PublicationBaseRevision = current.Revision
	}
	if err := set.ValidateMetadata(); err != nil {
		return SetView{}, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := runCommitFence(ctx, input.CommitFence); err != nil {
		return SetView{}, err
	}
	if _, err := m.authority.CommitEmbeddingSetTransaction(ctx, set, descriptor, domainRevision, commandID); err != nil {
		return SetView{}, mapAuthorityError(err, "create embedding set")
	}
	return m.readLatestView(ctx, spaceID, domainID, set.ID)
}

func (m *Module) PutEmbeddingBatch(ctx context.Context, input PutBatchInput) (SetView, embeddingmodel.BatchProgress, error) {
	spaceID, domainID, err := validateScope(input.SpaceID, input.DomainID)
	if err != nil {
		return SetView{}, embeddingmodel.BatchProgress{}, err
	}
	if strings.TrimSpace(input.IdempotencyKey) == "" {
		return SetView{}, embeddingmodel.BatchProgress{}, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	if _, err := uuid.Parse(string(input.SetID)); err != nil {
		return SetView{}, embeddingmodel.BatchProgress{}, status.Error(codes.InvalidArgument, "embedding_set_id must be a UUID")
	}
	if _, err := uuid.Parse(string(input.BatchID)); err != nil {
		return SetView{}, embeddingmodel.BatchProgress{}, status.Error(codes.InvalidArgument, "batch_id must be a UUID")
	}
	if input.ContentDigest == ([32]byte{}) {
		return SetView{}, embeddingmodel.BatchProgress{}, status.Error(codes.InvalidArgument, "content_digest must be a SHA-256 digest")
	}
	if err := m.authority.EnsureLinearizableEmbeddingRead(ctx, spaceID); err != nil {
		return SetView{}, embeddingmodel.BatchProgress{}, err
	}
	if progress, replayErr := m.authority.ReadEmbeddingBatchProgressTransaction(ctx, spaceID, domainID, input.SetID, input.BatchID); replayErr == nil {
		if progress.Batch.ContentDigest != input.ContentDigest {
			return SetView{}, embeddingmodel.BatchProgress{}, status.Error(codes.Aborted, "embedding batch identity conflicts with committed content")
		}
		view, err := m.readLatestView(ctx, spaceID, domainID, input.SetID)
		if err != nil {
			return SetView{}, embeddingmodel.BatchProgress{}, err
		}
		progress.AlreadyCommitted = true
		return view, progress, nil
	} else if !isNotFound(replayErr) {
		return SetView{}, embeddingmodel.BatchProgress{}, mapAuthorityError(replayErr, "read embedding batch progress")
	}
	set, descriptor, domainRevision, err := m.authority.ReadEmbeddingSetTransaction(ctx, spaceID, domainID, input.SetID, 0)
	if err != nil {
		return SetView{}, embeddingmodel.BatchProgress{}, mapAuthorityError(err, "read embedding set")
	}
	if err := m.ensureSetSecurityVisible(ctx, spaceID, domainID, set); err != nil {
		return SetView{}, embeddingmodel.BatchProgress{}, err
	}
	if err := m.tokens.validateRevisionToken(input.Precondition, set); err != nil {
		return SetView{}, embeddingmodel.BatchProgress{}, invalidPreconditionError()
	}
	if set.State != embeddingmodel.SetStateBuilding {
		return SetView{}, embeddingmodel.BatchProgress{}, status.Error(codes.FailedPrecondition, "only BUILDING embedding sets accept batches")
	}
	embeddingType, err := m.types.GetEmbeddingType(ctx, set.EmbeddingTypeID)
	if err != nil {
		return SetView{}, embeddingmodel.BatchProgress{}, mapAuthorityError(err, "resolve embedding type")
	}
	if embeddingType.StructuralFingerprint != set.EmbeddingTypeFingerprint || embeddingType.Dimensions != descriptor.Dimensions {
		return SetView{}, embeddingmodel.BatchProgress{}, reasonError(codes.FailedPrecondition, ReasonEmbeddingTypeMismatch, "embedding type contract changed", "OPERATOR_ACTION", nil)
	}
	instances := make([]embeddingmodel.Instance, len(input.Instances))
	var vectorBytes uint64
	for index, instance := range input.Instances {
		instance = cloneInstance(instance)
		if instance.SetID == "" {
			instance.SetID = set.ID
		}
		if instance.SetID != set.ID {
			return SetView{}, embeddingmodel.BatchProgress{}, status.Error(codes.InvalidArgument, "embedding instance belongs to a different set")
		}
		if err := instance.ValidateIdentity(); err != nil {
			return SetView{}, embeddingmodel.BatchProgress{}, status.Error(codes.InvalidArgument, err.Error())
		}
		if err := validateInstanceSources(set, instance); err != nil {
			return SetView{}, embeddingmodel.BatchProgress{}, status.Error(codes.InvalidArgument, err.Error())
		}
		if _, err := embeddingnumerical.DecodeAndValidate(embeddingType, instance.VectorFloat32LE); err != nil {
			return SetView{}, embeddingmodel.BatchProgress{}, mapNumericalError(err)
		}
		vectorBytes += uint64(len(instance.VectorFloat32LE))
		instances[index] = instance
	}
	if len(instances) == 0 {
		return SetView{}, embeddingmodel.BatchProgress{}, status.Error(codes.InvalidArgument, "at least one embedding vector is required")
	}
	digest, err := embeddingmodel.CanonicalBatchDigest(set.ID, instances)
	if err != nil {
		return SetView{}, embeddingmodel.BatchProgress{}, status.Error(codes.InvalidArgument, err.Error())
	}
	if digest != input.ContentDigest {
		return SetView{}, embeddingmodel.BatchProgress{}, status.Error(codes.InvalidArgument, "embedding batch content digest mismatch")
	}
	if set.ExpectedCount != nil && set.EmbeddingCount+uint64(len(instances)) > *set.ExpectedCount {
		return SetView{}, embeddingmodel.BatchProgress{}, status.Error(codes.FailedPrecondition, "embedding batch exceeds expected_count")
	}
	maximumBytes := set.MaximumVectorBytes
	if maximumBytes == 0 {
		maximumBytes = embeddingmodel.DefaultMaximumSetVectorBytes
	}
	if set.VectorBytes+vectorBytes > maximumBytes {
		return SetView{}, embeddingmodel.BatchProgress{}, limitError(ReasonBuildingSetLimitExceeded, "embedding set vector byte limit exceeded", maximumBytes, set.VectorBytes+vectorBytes)
	}
	batch := embeddingmodel.Batch{ID: input.BatchID, SetID: set.ID, ContentDigest: input.ContentDigest, CreateTime: monotonicTimestamp(m.timestamp(), set.UpdateTime)}
	if err := runCommitFence(ctx, input.CommitFence); err != nil {
		return SetView{}, embeddingmodel.BatchProgress{}, err
	}
	progress, err := m.authority.CommitEmbeddingBatchTransaction(ctx, spaceID, domainID, batch, descriptor, instances, domainRevision, embeddingCommandID("batch", input.IdempotencyKey))
	if err != nil {
		return SetView{}, embeddingmodel.BatchProgress{}, mapAuthorityError(err, "put embedding batch")
	}
	view, err := m.readLatestView(ctx, spaceID, domainID, set.ID)
	return view, progress, err
}

func (m *Module) FinalizeEmbeddingSet(ctx context.Context, input FinalizeSetInput) (SetView, error) {
	spaceID, domainID, err := validateScope(input.SpaceID, input.DomainID)
	if err != nil {
		return SetView{}, err
	}
	if strings.TrimSpace(input.IdempotencyKey) == "" {
		return SetView{}, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	if input.ExpectedSetDigest == ([32]byte{}) {
		return SetView{}, status.Error(codes.InvalidArgument, "expected_set_digest must be a SHA-256 digest")
	}
	if err := m.authority.EnsureLinearizableEmbeddingRead(ctx, spaceID); err != nil {
		return SetView{}, err
	}
	commandID := embeddingCommandID("finalize", input.IdempotencyKey)
	if replay, ok, err := m.replayedSet(ctx, spaceID, domainID, input.SetID, commandID); err != nil {
		return SetView{}, err
	} else if ok {
		if replay.Set.State != embeddingmodel.SetStateReady || replay.Set.SetDigest != input.ExpectedSetDigest || (input.ExpectedCount != nil && replay.Set.EmbeddingCount != *input.ExpectedCount) {
			return SetView{}, status.Error(codes.Aborted, "idempotency key was committed for different embedding content")
		}
		return replay, nil
	}
	set, descriptor, domainRevision, err := m.authority.ReadEmbeddingSetTransaction(ctx, spaceID, domainID, input.SetID, 0)
	if err != nil {
		return SetView{}, mapAuthorityError(err, "read embedding set")
	}
	if err := m.ensureSetSecurityVisible(ctx, spaceID, domainID, set); err != nil {
		return SetView{}, err
	}
	if err := m.tokens.validateRevisionToken(input.Precondition, set); err != nil {
		return SetView{}, invalidPreconditionError()
	}
	instances, instanceRevision, err := m.authority.ListEmbeddingInstancesTransaction(ctx, spaceID, domainID, set.ID, 0)
	if err != nil {
		return SetView{}, mapAuthorityError(err, "list embedding instances")
	}
	if instanceRevision != domainRevision {
		return SetView{}, status.Error(codes.Aborted, "embedding domain revision changed while finalizing")
	}
	definition, err := m.definitions.ResolveEmbeddingDefinitionVersion(ctx, spaceID, domainID, set.DefinitionVersionID)
	if err != nil {
		return SetView{}, mapAuthorityError(err, "resolve embedding definition version")
	}
	cardinality := definitionCardinality(definition)
	if err := embeddingmodel.ValidateFinalize(set, cardinality, instances); err != nil {
		return SetView{}, status.Error(codes.FailedPrecondition, err.Error())
	}
	if input.ExpectedCount != nil && uint64(len(instances)) != *input.ExpectedCount {
		return SetView{}, status.Errorf(codes.FailedPrecondition, "embedding set expected %d instances but contains %d", *input.ExpectedCount, len(instances))
	}
	digest, err := embeddingmodel.CanonicalSetDigest(set.ID, instances)
	if err != nil {
		return SetView{}, status.Error(codes.InvalidArgument, err.Error())
	}
	if digest != input.ExpectedSetDigest {
		return SetView{}, status.Error(codes.FailedPrecondition, "embedding set digest does not match complete contents")
	}
	now := monotonicTimestamp(m.timestamp(), set.UpdateTime)
	set.State = embeddingmodel.SetStateReady
	set.SetDigest = digest
	set.FinalizeTime = now
	set.UpdateTime = now
	if err := runCommitFence(ctx, input.CommitFence); err != nil {
		return SetView{}, err
	}
	if _, err := m.authority.CommitEmbeddingSetTransaction(ctx, set, descriptor, domainRevision, commandID); err != nil {
		return SetView{}, mapAuthorityError(err, "finalize embedding set")
	}
	return m.readLatestView(ctx, spaceID, domainID, set.ID)
}

func (m *Module) PublishEmbeddingSet(ctx context.Context, input PublishSetInput) (PublicationResult, error) {
	spaceID, domainID, err := validateScope(input.SpaceID, input.DomainID)
	if err != nil {
		return PublicationResult{}, err
	}
	if strings.TrimSpace(input.IdempotencyKey) == "" {
		return PublicationResult{}, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	if err := m.authority.EnsureLinearizableEmbeddingRead(ctx, spaceID); err != nil {
		return PublicationResult{}, err
	}
	commandID := embeddingCommandID("publish", input.IdempotencyKey)
	if replay, ok, err := m.replayedSet(ctx, spaceID, domainID, input.SetID, commandID); err != nil {
		return PublicationResult{}, err
	} else if ok {
		prior, _, _, err := m.authority.ReadEmbeddingSetTransaction(ctx, spaceID, domainID, input.SetID, replay.Set.Revision-1)
		if err != nil || m.tokens.validateRevisionToken(input.Precondition, prior) != nil || m.tokens.validatePublicationToken(input.PublicationToken, prior) != nil {
			return PublicationResult{}, status.Error(codes.Aborted, "idempotency key was committed for different embedding content")
		}
		return PublicationResult{Set: replay, SupersededSetID: replay.Set.PublicationBaseSetID, Revision: replay.Set.Revision}, nil
	}
	set, descriptor, domainRevision, err := m.authority.ReadEmbeddingSetTransaction(ctx, spaceID, domainID, input.SetID, 0)
	if err != nil {
		return PublicationResult{}, mapAuthorityError(err, "read embedding set")
	}
	if err := m.ensureSetSecurityVisible(ctx, spaceID, domainID, set); err != nil {
		return PublicationResult{}, err
	}
	if err := m.tokens.validateRevisionToken(input.Precondition, set); err != nil {
		return PublicationResult{}, invalidPreconditionError()
	}
	if err := m.tokens.validatePublicationToken(input.PublicationToken, set); err != nil {
		return PublicationResult{}, invalidTokenError("publication_token is invalid")
	}
	if set.State != embeddingmodel.SetStateReady || set.SetDigest == ([32]byte{}) {
		return PublicationResult{}, status.Error(codes.FailedPrecondition, "only finalized READY embedding sets may be published")
	}
	if len(input.SourceSnapshotToken) != 0 {
		if m.sourceTokenValidator == nil {
			return PublicationResult{}, status.Error(codes.FailedPrecondition, "source snapshot publication evidence is not configured")
		}
		if err := m.sourceTokenValidator.ValidateSourceSnapshotToken(ctx, input.SourceSnapshotToken, set); err != nil {
			return PublicationResult{}, reasonError(codes.Aborted, ReasonSourcePrecondition, "source snapshot publication evidence is stale", "NEW_IDENTITY", nil)
		}
	}
	definition, embeddingType, _, err := m.resolveContracts(ctx, spaceID, domainID, set.DefinitionVersionID)
	if err != nil {
		return PublicationResult{}, err
	}
	if err := validateOrigin(definition.GenerationMode, set.Origin); err != nil {
		return PublicationResult{}, err
	}
	if embeddingType.ID != set.EmbeddingTypeID || embeddingType.StructuralFingerprint != set.EmbeddingTypeFingerprint {
		return PublicationResult{}, reasonError(codes.FailedPrecondition, ReasonEmbeddingTypeMismatch, "embedding type contract changed", "OPERATOR_ACTION", nil)
	}
	if err := m.validatePublicationSources(ctx, spaceID, domainID, domainRevision, set); err != nil {
		return PublicationResult{}, err
	}
	sets, listedRevision, err := m.authority.ListEmbeddingSetsTransaction(ctx, spaceID, domainID, 0)
	if err != nil {
		return PublicationResult{}, mapAuthorityError(err, "list embedding publications")
	}
	if listedRevision != domainRevision {
		return PublicationResult{}, status.Error(codes.Aborted, "embedding domain revision changed while publishing")
	}
	var current *embeddingmodel.Set
	var highestPublishedGeneration uint64
	for index := range sets {
		candidate := sets[index]
		if !samePublicationIdentity(candidate, set.Owner, set.DefinitionVersionID) || candidate.ID == set.ID {
			continue
		}
		validPublication := candidate.State == embeddingmodel.SetStatePublished || candidate.State == embeddingmodel.SetStateSuperseded
		if validPublication && candidate.Generation > highestPublishedGeneration {
			highestPublishedGeneration = candidate.Generation
		}
		if candidate.State == embeddingmodel.SetStatePublished {
			copy := candidate
			current = &copy
		}
		if set.WorkEpochID != "" && candidate.WorkEpochID == set.WorkEpochID && validPublication {
			return PublicationResult{}, reasonError(codes.FailedPrecondition, ReasonObsoletePublication, "derived work epoch already has a valid publication", "NEW_IDENTITY", nil)
		}
	}
	// BUILDING and READY generations are competing work, not valid publication
	// authority. Publication is first-valid-wins under the domain revision and
	// publication-base transaction; failed or merely prepared newer work must
	// not prevent another valid candidate from publishing.
	if set.Generation <= highestPublishedGeneration {
		return PublicationResult{}, reasonError(codes.FailedPrecondition, ReasonObsoletePublication, "older embedding generation cannot replace a newer valid publication", "NEW_IDENTITY", nil)
	}
	if set.PublicationBaseSetID == "" {
		if current != nil {
			return PublicationResult{}, reasonError(codes.FailedPrecondition, ReasonObsoletePublication, "embedding publication base changed", "NEW_IDENTITY", nil)
		}
	} else if current == nil || current.ID != set.PublicationBaseSetID || current.Revision != set.PublicationBaseRevision {
		return PublicationResult{}, reasonError(codes.FailedPrecondition, ReasonObsoletePublication, "embedding publication base changed", "NEW_IDENTITY", nil)
	}
	now := monotonicTimestamp(m.timestamp(), set.UpdateTime)
	set.State = embeddingmodel.SetStatePublished
	set.PublishTime = now
	set.UpdateTime = now
	mutations := []graphstorage.EmbeddingSetMutation{{Set: set, Descriptor: descriptor}}
	supersededID := embeddingmodel.SetID("")
	if current != nil {
		previousDescriptor := descriptor
		_, previousDescriptor, _, err = m.authority.ReadEmbeddingSetTransaction(ctx, spaceID, domainID, current.ID, 0)
		if err != nil {
			return PublicationResult{}, mapAuthorityError(err, "read current embedding publication")
		}
		previous := *current
		previous.State = embeddingmodel.SetStateSuperseded
		previous.UpdateTime = monotonicTimestamp(now, previous.UpdateTime)
		mutations = append(mutations, graphstorage.EmbeddingSetMutation{Set: previous, Descriptor: previousDescriptor})
		supersededID = previous.ID
	}
	if err := runCommitFence(ctx, input.CommitFence); err != nil {
		return PublicationResult{}, err
	}
	revision, err := m.authority.CommitEmbeddingSetTransactions(ctx, mutations, domainRevision, commandID)
	if err != nil {
		return PublicationResult{}, mapAuthorityError(err, "publish embedding set")
	}
	view, err := m.readLatestView(ctx, spaceID, domainID, set.ID)
	if err != nil {
		return PublicationResult{}, err
	}
	return PublicationResult{Set: view, SupersededSetID: supersededID, Revision: revision}, nil
}

func (m *Module) AbortEmbeddingSet(ctx context.Context, input AbortSetInput) (SetView, uint64, error) {
	spaceID, domainID, err := validateScope(input.SpaceID, input.DomainID)
	if err != nil {
		return SetView{}, 0, err
	}
	if strings.TrimSpace(input.IdempotencyKey) == "" {
		return SetView{}, 0, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	if len([]rune(input.Reason)) > 1024 {
		return SetView{}, 0, status.Error(codes.InvalidArgument, "abort reason must be at most 1024 Unicode characters")
	}
	if err := m.authority.EnsureLinearizableEmbeddingRead(ctx, spaceID); err != nil {
		return SetView{}, 0, err
	}
	commandID := embeddingCommandID("abort", input.IdempotencyKey)
	if replay, ok, err := m.replayedSet(ctx, spaceID, domainID, input.SetID, commandID); err != nil {
		return SetView{}, 0, err
	} else if ok {
		prior, _, _, err := m.authority.ReadEmbeddingSetTransaction(ctx, spaceID, domainID, input.SetID, replay.Set.Revision-1)
		if err != nil || m.tokens.validateRevisionToken(input.Precondition, prior) != nil {
			return SetView{}, 0, status.Error(codes.Aborted, "idempotency key was committed for different embedding content")
		}
		return replay, replay.Set.Revision, nil
	}
	set, descriptor, domainRevision, err := m.authority.ReadEmbeddingSetTransaction(ctx, spaceID, domainID, input.SetID, 0)
	if err != nil {
		return SetView{}, 0, mapAuthorityError(err, "read embedding set")
	}
	if err := m.ensureSetSecurityVisible(ctx, spaceID, domainID, set); err != nil {
		return SetView{}, 0, err
	}
	if err := m.tokens.validateRevisionToken(input.Precondition, set); err != nil {
		return SetView{}, 0, invalidPreconditionError()
	}
	if set.State != embeddingmodel.SetStateBuilding && set.State != embeddingmodel.SetStateReady {
		return SetView{}, 0, status.Error(codes.FailedPrecondition, "only BUILDING or READY embedding sets may be aborted")
	}
	now := monotonicTimestamp(m.timestamp(), set.UpdateTime)
	set.State = embeddingmodel.SetStateAborted
	set.AbortTime = now
	set.UpdateTime = now
	if err := runCommitFence(ctx, input.CommitFence); err != nil {
		return SetView{}, 0, err
	}
	revision, err := m.authority.CommitEmbeddingSetTransaction(ctx, set, descriptor, domainRevision, commandID)
	if err != nil {
		return SetView{}, 0, mapAuthorityError(err, "abort embedding set")
	}
	view, err := m.readLatestView(ctx, spaceID, domainID, set.ID)
	return view, revision, err
}

func (m *Module) DeleteEmbeddingSet(ctx context.Context, input DeleteSetInput) (DeleteResult, error) {
	spaceID, domainID, err := validateScope(input.SpaceID, input.DomainID)
	if err != nil {
		return DeleteResult{}, err
	}
	if strings.TrimSpace(input.IdempotencyKey) == "" {
		return DeleteResult{}, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	if err := m.authority.EnsureLinearizableEmbeddingRead(ctx, spaceID); err != nil {
		return DeleteResult{}, err
	}
	commandID := embeddingCommandID("delete", input.IdempotencyKey)
	if replay, ok, err := m.replayedSet(ctx, spaceID, domainID, input.SetID, commandID); err != nil {
		return DeleteResult{}, err
	} else if ok {
		prior, _, _, err := m.authority.ReadEmbeddingSetTransaction(ctx, spaceID, domainID, input.SetID, replay.Set.Revision-1)
		if err != nil || m.tokens.validateRevisionToken(input.Precondition, prior) != nil {
			return DeleteResult{}, status.Error(codes.Aborted, "idempotency key was committed for different embedding content")
		}
		return DeleteResult{SetID: replay.Set.ID, Revision: replay.Set.Revision, DeleteTime: replay.Set.DeleteTime}, nil
	}
	set, descriptor, domainRevision, err := m.authority.ReadEmbeddingSetTransaction(ctx, spaceID, domainID, input.SetID, 0)
	if err != nil {
		return DeleteResult{}, mapAuthorityError(err, "read embedding set")
	}
	if err := m.ensureSetSecurityVisible(ctx, spaceID, domainID, set); err != nil {
		return DeleteResult{}, err
	}
	if err := m.tokens.validateRevisionToken(input.Precondition, set); err != nil {
		return DeleteResult{}, invalidPreconditionError()
	}
	if set.State != embeddingmodel.SetStateSuperseded && set.State != embeddingmodel.SetStateAborted {
		return DeleteResult{}, status.Error(codes.FailedPrecondition, "embedding set must be SUPERSEDED or ABORTED before deletion")
	}
	if safety, ok := m.authority.(deletionSafetyAuthority); ok {
		blocked, err := safety.EmbeddingSetDeletionBlocked(ctx, spaceID, domainID, set)
		if err != nil {
			return DeleteResult{}, mapAuthorityError(err, "check embedding deletion snapshots")
		}
		if blocked {
			return DeleteResult{}, status.Error(codes.FailedPrecondition, "embedding set is referenced by a retained read snapshot")
		}
	}
	if m.deletionChecker != nil {
		if err := m.deletionChecker.CheckEmbeddingSetDeletion(ctx, set); err != nil {
			return DeleteResult{}, err
		}
	}
	now := monotonicTimestamp(m.timestamp(), set.UpdateTime)
	set.State = embeddingmodel.SetStateDeleted
	set.DeleteTime = now
	set.UpdateTime = now
	if err := runCommitFence(ctx, input.CommitFence); err != nil {
		return DeleteResult{}, err
	}
	revision, err := m.authority.CommitEmbeddingSetTransaction(ctx, set, descriptor, domainRevision, commandID)
	if err != nil {
		return DeleteResult{}, mapAuthorityError(err, "delete embedding set")
	}
	return DeleteResult{SetID: set.ID, Revision: revision, DeleteTime: now}, nil
}

func (m *Module) ReplaceEmbedding(ctx context.Context, input ReplaceInput) (PublicationResult, error) {
	spaceID, domainID, err := validateScope(input.SpaceID, input.DomainID)
	if err != nil {
		return PublicationResult{}, err
	}
	if strings.TrimSpace(input.IdempotencyKey) == "" {
		return PublicationResult{}, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	if err := input.Owner.Validate(); err != nil {
		return PublicationResult{}, status.Error(codes.InvalidArgument, err.Error())
	}
	if _, err := uuid.Parse(string(input.DefinitionVersionID)); err != nil {
		return PublicationResult{}, status.Error(codes.InvalidArgument, "embedding_definition_version_id must be a UUID")
	}
	setID := embeddingmodel.SetID(uuid.NewSHA1(setIDNamespace, []byte("replace\x00"+spaceID+"\x00"+domainID+"\x00"+strings.TrimSpace(input.IdempotencyKey))).String())
	commandID := embeddingCommandID("replace", input.IdempotencyKey)
	if err := m.authority.EnsureLinearizableEmbeddingRead(ctx, spaceID); err != nil {
		return PublicationResult{}, err
	}
	if replay, ok, err := m.replayedSet(ctx, spaceID, domainID, setID, commandID); err != nil {
		return PublicationResult{}, err
	} else if ok {
		if err := validateReplaceReplay(replay.Set, input); err != nil {
			return PublicationResult{}, err
		}
		exported, err := m.ExportEmbeddingSet(ctx, spaceID, domainID, replay.Set.ID, replay.Set.Revision)
		if err != nil {
			return PublicationResult{}, err
		}
		if len(exported.Instances) != 1 || !reflect.DeepEqual(exported.Instances[0], cloneInstanceWithSet(input.Instance, replay.Set.ID)) {
			return PublicationResult{}, status.Error(codes.Aborted, "idempotency key was committed for different embedding content")
		}
		return PublicationResult{Set: replay, SupersededSetID: replay.Set.PublicationBaseSetID, Revision: replay.Set.Revision}, nil
	}
	definition, embeddingType, descriptor, err := m.resolveContracts(ctx, spaceID, domainID, input.DefinitionVersionID)
	if err != nil {
		return PublicationResult{}, err
	}
	if definitionCardinality(definition) != definitionmodel.SourceSingle {
		return PublicationResult{}, status.Error(codes.FailedPrecondition, "ReplaceEmbedding requires a SINGLE-cardinality embedding definition")
	}
	if err := validateOrigin(definition.GenerationMode, input.Origin); err != nil {
		return PublicationResult{}, err
	}
	sets, domainRevision, err := m.authority.ListEmbeddingSetsTransaction(ctx, spaceID, domainID, 0)
	if err != nil {
		return PublicationResult{}, mapAuthorityError(err, "list embedding publications")
	}
	if err := m.validateOwnerVisible(ctx, spaceID, domainID, input.Owner, domainRevision); err != nil {
		return PublicationResult{}, err
	}
	var highestGeneration uint64
	var current *embeddingmodel.Set
	for index := range sets {
		candidate := sets[index]
		if !samePublicationIdentity(candidate, input.Owner, input.DefinitionVersionID) {
			continue
		}
		if candidate.Generation > highestGeneration {
			highestGeneration = candidate.Generation
		}
		if candidate.State == embeddingmodel.SetStatePublished {
			copy := candidate
			current = &copy
		}
		if input.WorkEpochID != "" && candidate.WorkEpochID == input.WorkEpochID && (candidate.State == embeddingmodel.SetStatePublished || candidate.State == embeddingmodel.SetStateSuperseded) {
			return PublicationResult{}, reasonError(codes.FailedPrecondition, ReasonObsoletePublication, "derived work epoch already has a valid publication", "NEW_IDENTITY", nil)
		}
	}
	sources, preconditions, sourceFingerprint, err := m.validateCreateSources(ctx, spaceID, domainID, domainRevision, input.Sources, input.SourcePreconditions)
	if err != nil {
		return PublicationResult{}, err
	}
	instance := cloneInstance(input.Instance)
	instance.SetID = setID
	if err := instance.ValidateIdentity(); err != nil {
		return PublicationResult{}, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := validateInstanceSources(embeddingmodel.Set{Sources: sources}, instance); err != nil {
		return PublicationResult{}, status.Error(codes.InvalidArgument, err.Error())
	}
	if _, err := embeddingnumerical.DecodeAndValidate(embeddingType, instance.VectorFloat32LE); err != nil {
		return PublicationResult{}, mapNumericalError(err)
	}
	now := m.timestamp()
	batchID := embeddingmodel.BatchID(uuid.NewSHA1(setIDNamespace, []byte("replace-batch\x00"+spaceID+"\x00"+domainID+"\x00"+strings.TrimSpace(input.IdempotencyKey))).String())
	batchDigest, err := embeddingmodel.CanonicalBatchDigest(setID, []embeddingmodel.Instance{instance})
	if err != nil {
		return PublicationResult{}, status.Error(codes.InvalidArgument, err.Error())
	}
	setDigest, err := embeddingmodel.CanonicalSetDigest(setID, []embeddingmodel.Instance{instance})
	if err != nil {
		return PublicationResult{}, status.Error(codes.InvalidArgument, err.Error())
	}
	set := embeddingmodel.Set{
		ID:                       setID,
		SpaceID:                  spaceID,
		DomainID:                 domainID,
		Owner:                    input.Owner,
		DefinitionVersionID:      input.DefinitionVersionID,
		EmbeddingTypeID:          embeddingType.ID,
		EmbeddingTypeFingerprint: embeddingType.StructuralFingerprint,
		Generation:               highestGeneration + 1,
		State:                    embeddingmodel.SetStatePublished,
		Origin:                   input.Origin,
		Sources:                  sources,
		SourcePreconditions:      preconditions,
		SourceFingerprint:        sourceFingerprint,
		ExpectedCount:            func() *uint64 { value := uint64(1); return &value }(),
		MaximumVectorBytes:       embeddingmodel.DefaultMaximumSetVectorBytes,
		EmbeddingCount:           1,
		VectorBytes:              uint64(len(instance.VectorFloat32LE)),
		CommittedBatchCount:      1,
		WorkEpochID:              input.WorkEpochID,
		SetDigest:                setDigest,
		CreateTime:               now,
		UpdateTime:               now,
		FinalizeTime:             now,
		PublishTime:              now,
	}
	if current != nil {
		set.PublicationBaseSetID = current.ID
		set.PublicationBaseRevision = current.Revision
	}
	if err := set.ValidateMetadata(); err != nil {
		return PublicationResult{}, status.Error(codes.InvalidArgument, err.Error())
	}
	if len(input.SourceSnapshotToken) != 0 {
		if m.sourceTokenValidator == nil {
			return PublicationResult{}, status.Error(codes.FailedPrecondition, "source snapshot publication evidence is not configured")
		}
		if err := m.sourceTokenValidator.ValidateSourceSnapshotToken(ctx, input.SourceSnapshotToken, set); err != nil {
			return PublicationResult{}, reasonError(codes.Aborted, ReasonSourcePrecondition, "source snapshot publication evidence is stale", "NEW_IDENTITY", nil)
		}
	}
	mutations := []graphstorage.EmbeddingSetMutation{{Set: set, Descriptor: descriptor}}
	supersededID := embeddingmodel.SetID("")
	if current != nil {
		_, previousDescriptor, served, err := m.authority.ReadEmbeddingSetTransaction(ctx, spaceID, domainID, current.ID, 0)
		if err != nil {
			return PublicationResult{}, mapAuthorityError(err, "read current embedding publication")
		}
		if served != domainRevision {
			return PublicationResult{}, status.Error(codes.Aborted, "embedding domain revision changed while replacing publication")
		}
		previous := *current
		previous.State = embeddingmodel.SetStateSuperseded
		previous.UpdateTime = monotonicTimestamp(now, previous.UpdateTime)
		mutations = append(mutations, graphstorage.EmbeddingSetMutation{Set: previous, Descriptor: previousDescriptor})
		supersededID = previous.ID
	}
	batch := embeddingmodel.Batch{ID: batchID, SetID: set.ID, ContentDigest: batchDigest, CreateTime: now}
	if err := runCommitFence(ctx, input.CommitFence); err != nil {
		return PublicationResult{}, err
	}
	revision, err := m.authority.CommitEmbeddingReplacementTransaction(ctx, mutations, batch, descriptor, instance, domainRevision, commandID)
	if err != nil {
		return PublicationResult{}, mapAuthorityError(err, "replace embedding")
	}
	view, err := m.readLatestView(ctx, spaceID, domainID, set.ID)
	if err != nil {
		return PublicationResult{}, err
	}
	return PublicationResult{Set: view, SupersededSetID: supersededID, Revision: revision}, nil
}

func (m *Module) GetEmbeddingSet(ctx context.Context, spaceID, domainID string, setID embeddingmodel.SetID, revision uint64) (SetView, uint64, error) {
	spaceID, domainID, err := validateScope(spaceID, domainID)
	if err != nil {
		return SetView{}, 0, err
	}
	if err := m.authority.EnsureLinearizableEmbeddingRead(ctx, spaceID); err != nil {
		return SetView{}, 0, err
	}
	set, _, served, err := m.authority.ReadEmbeddingSetTransaction(ctx, spaceID, domainID, setID, revision)
	if err != nil {
		return SetView{}, 0, mapAuthorityError(err, "get embedding set")
	}
	if err := m.ensureSetSecurityVisible(ctx, spaceID, domainID, set); err != nil {
		return SetView{}, 0, err
	}
	view, err := m.view(set)
	return view, served, err
}

func (m *Module) ListEmbeddingSets(ctx context.Context, spaceID, domainID string, revision uint64, filter ListSetsFilter, pageSize int, pageToken string) (ListSetsResult, error) {
	spaceID, domainID, err := validateScope(spaceID, domainID)
	if err != nil {
		return ListSetsResult{}, err
	}
	if pageSize < 0 {
		return ListSetsResult{}, status.Error(codes.InvalidArgument, "page_size cannot be negative")
	}
	if pageSize == 0 {
		pageSize = 50
	}
	if pageSize > 200 {
		pageSize = 200
	}
	filterSHA256, err := listFilterFingerprint(filter)
	if err != nil {
		return ListSetsResult{}, err
	}
	offset := 0
	if strings.TrimSpace(pageToken) != "" {
		claims, err := m.tokens.decodeListPageToken(pageToken, spaceID, domainID, filterSHA256, m.timestamp())
		if err != nil || (revision != 0 && revision != claims.Revision) {
			return ListSetsResult{}, invalidTokenError("page_token is invalid or expired")
		}
		revision = claims.Revision
		offset = claims.Offset
	}
	if err := m.authority.EnsureLinearizableEmbeddingRead(ctx, spaceID); err != nil {
		return ListSetsResult{}, err
	}
	sets, served, err := m.authority.ListEmbeddingSetsTransaction(ctx, spaceID, domainID, revision)
	if err != nil {
		return ListSetsResult{}, mapAuthorityError(err, "list embedding sets")
	}
	all := make([]SetView, 0, len(sets))
	for _, set := range sets {
		visible, err := m.authority.EmbeddingSetSecurityVisible(ctx, spaceID, domainID, set)
		if err != nil {
			return ListSetsResult{}, mapAuthorityError(err, "evaluate embedding set security")
		}
		if !visible {
			continue
		}
		if set.State == embeddingmodel.SetStateDeleted && !filter.IncludeDeleted {
			continue
		}
		if filter.Owner != nil && set.Owner != *filter.Owner {
			continue
		}
		if filter.DefinitionVersionID != "" && set.DefinitionVersionID != filter.DefinitionVersionID {
			continue
		}
		if len(filter.States) != 0 && !filter.States[set.State] {
			continue
		}
		view, err := m.view(set)
		if err != nil {
			return ListSetsResult{}, err
		}
		all = append(all, view)
	}
	sort.Slice(all, func(i, j int) bool {
		left, right := all[i].Set, all[j].Set
		if left.Generation != right.Generation {
			return left.Generation < right.Generation
		}
		return left.ID < right.ID
	})
	if offset > len(all) {
		return ListSetsResult{}, invalidTokenError("page_token is outside the retained result set")
	}
	end := offset + pageSize
	if end > len(all) {
		end = len(all)
	}
	out := ListSetsResult{Revision: served, Sets: append([]SetView(nil), all[offset:end]...)}
	if end < len(all) {
		token, err := m.tokens.listPageToken(spaceID, domainID, served, filterSHA256, end, m.timestamp().Add(15*time.Minute))
		if err != nil {
			return ListSetsResult{}, err
		}
		out.NextPageToken = token
	}
	return out, nil
}

func (m *Module) ExportEmbeddingSet(ctx context.Context, spaceID, domainID string, setID embeddingmodel.SetID, revision uint64) (ExportResult, error) {
	spaceID, domainID, err := validateScope(spaceID, domainID)
	if err != nil {
		return ExportResult{}, err
	}
	if err := m.authority.EnsureLinearizableEmbeddingRead(ctx, spaceID); err != nil {
		return ExportResult{}, err
	}
	set, _, served, err := m.authority.ReadEmbeddingSetTransaction(ctx, spaceID, domainID, setID, revision)
	if err != nil {
		return ExportResult{}, mapAuthorityError(err, "read embedding set for export")
	}
	if err := m.ensureSetSecurityVisible(ctx, spaceID, domainID, set); err != nil {
		return ExportResult{}, err
	}
	instances, instanceRevision, err := m.authority.ListEmbeddingInstancesTransaction(ctx, spaceID, domainID, setID, served)
	if err != nil {
		return ExportResult{}, mapAuthorityError(err, "export embedding set")
	}
	if instanceRevision != served {
		return ExportResult{}, status.Error(codes.Aborted, "embedding read snapshot changed during export")
	}
	sort.Slice(instances, func(i, j int) bool {
		if instances[i].InstanceKey != instances[j].InstanceKey {
			return instances[i].InstanceKey < instances[j].InstanceKey
		}
		return instances[i].ID < instances[j].ID
	})
	view, err := m.view(set)
	if err != nil {
		return ExportResult{}, err
	}
	return ExportResult{Set: view, Instances: instances, Revision: served}, nil
}

func (m *Module) replayedSet(ctx context.Context, spaceID, domainID string, setID embeddingmodel.SetID, commandID string) (SetView, bool, error) {
	revision, committed, err := m.authority.EmbeddingCommandRevision(ctx, spaceID, domainID, commandID)
	if err != nil {
		return SetView{}, false, mapAuthorityError(err, "resolve embedding command replay")
	}
	if !committed {
		return SetView{}, false, nil
	}
	set, _, _, err := m.authority.ReadEmbeddingSetTransaction(ctx, spaceID, domainID, setID, revision)
	if err != nil {
		if isNotFound(err) {
			return SetView{}, false, status.Error(codes.Aborted, "idempotency key was committed for different embedding content")
		}
		return SetView{}, false, mapAuthorityError(err, "read embedding command replay")
	}
	if err := m.ensureSetSecurityVisible(ctx, spaceID, domainID, set); err != nil {
		return SetView{}, false, err
	}
	view, err := m.view(set)
	return view, true, err
}

func (m *Module) readLatestView(ctx context.Context, spaceID, domainID string, setID embeddingmodel.SetID) (SetView, error) {
	set, _, _, err := m.authority.ReadEmbeddingSetTransaction(ctx, spaceID, domainID, setID, 0)
	if err != nil {
		return SetView{}, mapAuthorityError(err, "read committed embedding set")
	}
	if err := m.ensureSetSecurityVisible(ctx, spaceID, domainID, set); err != nil {
		return SetView{}, err
	}
	return m.view(set)
}

func (m *Module) view(set embeddingmodel.Set) (SetView, error) {
	revisionToken, err := m.tokens.revisionToken(set)
	if err != nil {
		return SetView{}, err
	}
	publicationToken, err := m.tokens.publicationToken(set)
	if err != nil {
		return SetView{}, err
	}
	return SetView{Set: set, RevisionToken: revisionToken, PublicationToken: publicationToken}, nil
}

func (m *Module) ensureSetSecurityVisible(ctx context.Context, spaceID, domainID string, set embeddingmodel.Set) error {
	visible, err := m.authority.EmbeddingSetSecurityVisible(ctx, spaceID, domainID, set)
	if err != nil {
		return mapAuthorityError(err, "evaluate embedding set security")
	}
	if !visible {
		return status.Error(codes.NotFound, "embedding resource not found")
	}
	return nil
}

func (m *Module) validateOwnerVisible(ctx context.Context, spaceID, domainID string, owner embeddingmodel.Owner, revision uint64) error {
	ref := derivedmodel.DataRef{EntityKind: owner.EntityKind, EntityID: owner.EntityID, Kind: derivedmodel.DataKindEntity}
	_, ok, err := m.authority.ReadEmbeddingSourceRevision(ctx, spaceID, domainID, ref, revision)
	if err != nil {
		return mapAuthorityError(err, "validate embedding owner")
	}
	if !ok {
		return status.Error(codes.NotFound, "embedding owner not found")
	}
	return nil
}

func (m *Module) resolveContracts(ctx context.Context, spaceID, domainID string, versionID definitionmodel.VersionID) (definitionmodel.Version, catalogmodel.EmbeddingType, embeddingstorage.TypeDescriptor, error) {
	definition, err := m.definitions.ResolveEmbeddingDefinitionVersion(ctx, spaceID, domainID, versionID)
	if err != nil {
		return definitionmodel.Version{}, catalogmodel.EmbeddingType{}, embeddingstorage.TypeDescriptor{}, mapAuthorityError(err, "resolve embedding definition version")
	}
	if definition.SpaceID != spaceID || definition.DomainID != domainID || definition.Readiness != catalogmodel.ReadinessReady || definition.ClaimBindingState != catalogmodel.LocalClaimBound || (definition.Lifecycle != catalogmodel.LifecycleActive && definition.Lifecycle != catalogmodel.LifecycleDeprecated) {
		return definitionmodel.Version{}, catalogmodel.EmbeddingType{}, embeddingstorage.TypeDescriptor{}, status.Error(codes.FailedPrecondition, "embedding definition version is not available for publication")
	}
	typeID := catalogmodel.EmbeddingTypeID(definition.EmbeddingTypeID)
	embeddingType, err := m.types.GetEmbeddingType(ctx, typeID)
	if err != nil {
		return definitionmodel.Version{}, catalogmodel.EmbeddingType{}, embeddingstorage.TypeDescriptor{}, mapAuthorityError(err, "resolve embedding type")
	}
	if embeddingType.ID != typeID || embeddingType.StructuralFingerprint != definition.EmbeddingTypeFingerprint || (embeddingType.Lifecycle != catalogmodel.LifecycleActive && embeddingType.Lifecycle != catalogmodel.LifecycleDeprecated) {
		return definitionmodel.Version{}, catalogmodel.EmbeddingType{}, embeddingstorage.TypeDescriptor{}, reasonError(codes.FailedPrecondition, ReasonEmbeddingTypeMismatch, "embedding type is incompatible with the definition version", "OPERATOR_ACTION", nil)
	}
	if err := embeddingnumerical.ValidateContract(embeddingType); err != nil {
		return definitionmodel.Version{}, catalogmodel.EmbeddingType{}, embeddingstorage.TypeDescriptor{}, reasonError(codes.FailedPrecondition, ReasonEmbeddingTypeMismatch, "embedding type numerical contract is invalid", "OPERATOR_ACTION", nil)
	}
	fingerprint, err := decodeFingerprint(embeddingType.StructuralFingerprint)
	if err != nil {
		return definitionmodel.Version{}, catalogmodel.EmbeddingType{}, embeddingstorage.TypeDescriptor{}, reasonError(codes.FailedPrecondition, ReasonEmbeddingTypeMismatch, "embedding type fingerprint is invalid", "OPERATOR_ACTION", nil)
	}
	return definition, embeddingType, embeddingstorage.TypeDescriptor{EmbeddingTypeID: string(embeddingType.ID), EmbeddingTypeFingerprint: fingerprint, Dimensions: embeddingType.Dimensions}, nil
}

func (m *Module) validateCreateSources(ctx context.Context, spaceID, domainID string, revision uint64, sources []derivedmodel.SourceSnapshot, supplied []derivedmodel.SourcePrecondition) ([]derivedmodel.SourceSnapshot, []derivedmodel.SourcePrecondition, []byte, error) {
	cloned := cloneSources(sources)
	preconditions := append([]derivedmodel.SourcePrecondition(nil), supplied...)
	if len(preconditions) == 0 {
		preconditions = make([]derivedmodel.SourcePrecondition, len(cloned))
		for index, source := range cloned {
			preconditions[index] = derivedmodel.SourcePrecondition{Source: source.Ref, ExpectedRevision: source.Revision, RequireCurrent: true}
		}
	}
	for _, source := range cloned {
		if err := source.Ref.Validate(); err != nil || source.Revision.Validate() != nil || source.Revision.ConsistencyDomainID != domainID {
			return nil, nil, nil, status.Error(codes.InvalidArgument, "embedding source snapshots are invalid")
		}
		actual, ok, err := m.authority.ReadEmbeddingSourceRevision(ctx, spaceID, domainID, source.Ref, revision)
		if err != nil {
			return nil, nil, nil, mapAuthorityError(err, "validate embedding source")
		}
		if !ok || actual != source.Revision {
			return nil, nil, nil, reasonError(codes.Aborted, ReasonSourcePrecondition, "embedding source revision changed", "NEW_IDENTITY", nil)
		}
	}
	for _, precondition := range preconditions {
		if err := precondition.Validate(); err != nil || precondition.ExpectedRevision.ConsistencyDomainID != domainID {
			return nil, nil, nil, status.Error(codes.InvalidArgument, "embedding source preconditions are invalid")
		}
		actual, ok, err := m.authority.ReadEmbeddingSourceRevision(ctx, spaceID, domainID, precondition.Source, revision)
		if err != nil {
			return nil, nil, nil, mapAuthorityError(err, "validate embedding source precondition")
		}
		if !ok || actual != precondition.ExpectedRevision {
			return nil, nil, nil, reasonError(codes.Aborted, ReasonSourcePrecondition, "embedding source precondition changed", "NEW_IDENTITY", nil)
		}
	}
	fingerprint, err := sourceSnapshotFingerprint(cloned)
	return cloned, preconditions, fingerprint, err
}

func (m *Module) validatePublicationSources(ctx context.Context, spaceID, domainID string, revision uint64, set embeddingmodel.Set) error {
	for _, source := range set.Sources {
		actual, ok, err := m.authority.ReadEmbeddingSourceRevision(ctx, spaceID, domainID, source.Ref, revision)
		if err != nil {
			return mapAuthorityError(err, "revalidate embedding source")
		}
		if !ok || actual != source.Revision {
			return reasonError(codes.Aborted, ReasonSourcePrecondition, "embedding source changed before publication", "NEW_IDENTITY", nil)
		}
	}
	for _, precondition := range set.SourcePreconditions {
		actual, ok, err := m.authority.ReadEmbeddingSourceRevision(ctx, spaceID, domainID, precondition.Source, revision)
		if err != nil {
			return mapAuthorityError(err, "revalidate embedding source precondition")
		}
		if !ok || actual != precondition.ExpectedRevision {
			return reasonError(codes.Aborted, ReasonSourcePrecondition, "embedding source precondition changed before publication", "NEW_IDENTITY", nil)
		}
	}
	fingerprint, err := sourceSnapshotFingerprint(set.Sources)
	if err != nil || !equalBytes(fingerprint, set.SourceFingerprint) {
		return reasonError(codes.Aborted, ReasonSourcePrecondition, "embedding source fingerprint changed before publication", "NEW_IDENTITY", nil)
	}
	return nil
}

func validateOrigin(mode definitionmodel.GenerationMode, origin embeddingmodel.SetOrigin) error {
	allowed := false
	switch mode {
	case definitionmodel.GenerationMycelManaged:
		allowed = origin == embeddingmodel.SetOriginMycelManaged
	case definitionmodel.GenerationExternal:
		allowed = origin == embeddingmodel.SetOriginExternalWorker || origin == embeddingmodel.SetOriginCallerUpload
	case definitionmodel.GenerationEither:
		allowed = origin == embeddingmodel.SetOriginMycelManaged || origin == embeddingmodel.SetOriginExternalWorker || origin == embeddingmodel.SetOriginCallerUpload
	}
	if !allowed {
		return status.Error(codes.FailedPrecondition, "embedding set origin is incompatible with the definition generation mode")
	}
	return nil
}

func definitionCardinality(value definitionmodel.Version) definitionmodel.SourceCardinality {
	for _, binding := range value.FieldBindings {
		if binding.Source.Cardinality == definitionmodel.SourceMultiple {
			return definitionmodel.SourceMultiple
		}
	}
	return definitionmodel.SourceSingle
}

func runCommitFence(ctx context.Context, fence func(context.Context) error) error {
	if fence == nil {
		return nil
	}
	if err := fence(ctx); err != nil {
		if status.Code(err) != codes.Unknown {
			return err
		}
		return status.Error(codes.PermissionDenied, "embedding mutation authorization changed before commit")
	}
	return nil
}

func validateScope(spaceID, domainID string) (string, string, error) {
	spaceID = strings.TrimSpace(spaceID)
	domainID = strings.TrimSpace(domainID)
	if id, err := uuid.Parse(spaceID); err != nil || id == uuid.Nil {
		return "", "", status.Error(codes.InvalidArgument, "scope.space_id must be a UUID")
	}
	if id, err := uuid.Parse(domainID); err != nil || id == uuid.Nil {
		return "", "", status.Error(codes.InvalidArgument, "scope.domain_id must be a UUID")
	}
	return spaceID, domainID, nil
}

func embeddingCommandID(operation, key string) string {
	sum := sha256.Sum256([]byte("mycel:embedding-service:" + operation + "\x00" + strings.TrimSpace(key)))
	return "embedding-service-v1:" + operation + ":" + hex.EncodeToString(sum[:])
}

func listFilterFingerprint(filter ListSetsFilter) (string, error) {
	states := make([]embeddingmodel.SetState, 0, len(filter.States))
	for state, included := range filter.States {
		if included {
			states = append(states, state)
		}
	}
	sort.Slice(states, func(i, j int) bool { return states[i] < states[j] })
	payload, err := json.Marshal(struct {
		Owner               *embeddingmodel.Owner     `json:"owner,omitempty"`
		DefinitionVersionID definitionmodel.VersionID `json:"definition_version_id,omitempty"`
		States              []embeddingmodel.SetState `json:"states,omitempty"`
		IncludeDeleted      bool                      `json:"include_deleted"`
	}{Owner: filter.Owner, DefinitionVersionID: filter.DefinitionVersionID, States: states, IncludeDeleted: filter.IncludeDeleted})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

func sourceSnapshotFingerprint(values []derivedmodel.SourceSnapshot) ([]byte, error) {
	ordered := cloneSources(values)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Ref.Key() < ordered[j].Ref.Key() })
	payload, err := json.Marshal(struct {
		Version int                           `json:"version"`
		Sources []derivedmodel.SourceSnapshot `json:"sources"`
	}{Version: 1, Sources: ordered})
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(payload)
	return append([]byte(nil), sum[:]...), nil
}

func cloneSources(values []derivedmodel.SourceSnapshot) []derivedmodel.SourceSnapshot {
	out := append([]derivedmodel.SourceSnapshot(nil), values...)
	for index := range out {
		out[index].Fingerprint = append([]byte(nil), out[index].Fingerprint...)
	}
	return out
}

func validateCreateReplay(set embeddingmodel.Set, input CreateSetInput) error {
	maximumBytes := embeddingmodel.DefaultMaximumSetVectorBytes
	if input.MaximumVectorBytes != nil {
		maximumBytes = *input.MaximumVectorBytes
	}
	preconditions := append([]derivedmodel.SourcePrecondition(nil), input.SourcePreconditions...)
	if len(preconditions) == 0 {
		preconditions = make([]derivedmodel.SourcePrecondition, len(input.Sources))
		for index, source := range input.Sources {
			preconditions[index] = derivedmodel.SourcePrecondition{Source: source.Ref, ExpectedRevision: source.Revision, RequireCurrent: true}
		}
	}
	if set.Owner != input.Owner || set.DefinitionVersionID != input.DefinitionVersionID || set.Origin != input.Origin || set.WorkEpochID != input.WorkEpochID || set.MaximumVectorBytes != maximumBytes || !reflect.DeepEqual(set.ExpectedCount, input.ExpectedCount) || !reflect.DeepEqual(set.Sources, input.Sources) || !reflect.DeepEqual(set.SourcePreconditions, preconditions) {
		return status.Error(codes.Aborted, "idempotency key was committed for different embedding content")
	}
	return nil
}

func validateReplaceReplay(set embeddingmodel.Set, input ReplaceInput) error {
	preconditions := append([]derivedmodel.SourcePrecondition(nil), input.SourcePreconditions...)
	if len(preconditions) == 0 {
		preconditions = make([]derivedmodel.SourcePrecondition, len(input.Sources))
		for index, source := range input.Sources {
			preconditions[index] = derivedmodel.SourcePrecondition{Source: source.Ref, ExpectedRevision: source.Revision, RequireCurrent: true}
		}
	}
	if set.State != embeddingmodel.SetStatePublished || set.Owner != input.Owner || set.DefinitionVersionID != input.DefinitionVersionID || set.Origin != input.Origin || set.WorkEpochID != input.WorkEpochID || !reflect.DeepEqual(set.Sources, input.Sources) || !reflect.DeepEqual(set.SourcePreconditions, preconditions) {
		return status.Error(codes.Aborted, "idempotency key was committed for different embedding content")
	}
	return nil
}

func cloneInstanceWithSet(value embeddingmodel.Instance, setID embeddingmodel.SetID) embeddingmodel.Instance {
	value = cloneInstance(value)
	value.SetID = setID
	return value
}

func cloneInstance(value embeddingmodel.Instance) embeddingmodel.Instance {
	value.VectorFloat32LE = append([]byte(nil), value.VectorFloat32LE...)
	value.RepresentedSources = append([]derivedmodel.DataRef(nil), value.RepresentedSources...)
	if value.SourceSegment != nil {
		segment := *value.SourceSegment
		segment.Sources = append([]derivedmodel.DataRef(nil), segment.Sources...)
		segment.SourceFingerprint = append([]byte(nil), segment.SourceFingerprint...)
		value.SourceSegment = &segment
	}
	return value
}

func validateInstanceSources(set embeddingmodel.Set, instance embeddingmodel.Instance) error {
	allowed := make(map[string]struct{}, len(set.Sources))
	for _, source := range set.Sources {
		allowed[source.Ref.Key()] = struct{}{}
	}
	validate := func(ref derivedmodel.DataRef) error {
		if _, ok := allowed[ref.Key()]; !ok {
			return fmt.Errorf("embedding instance references a source outside the set snapshot")
		}
		return nil
	}
	for _, ref := range instance.RepresentedSources {
		if err := validate(ref); err != nil {
			return err
		}
	}
	if instance.SourceSegment != nil {
		for _, ref := range instance.SourceSegment.Sources {
			if err := validate(ref); err != nil {
				return err
			}
		}
	}
	return nil
}

func samePublicationIdentity(set embeddingmodel.Set, owner embeddingmodel.Owner, versionID definitionmodel.VersionID) bool {
	return set.Owner == owner && set.DefinitionVersionID == versionID
}

func decodeFingerprint(value string) ([32]byte, error) {
	var out [32]byte
	raw, err := hex.DecodeString(strings.TrimSpace(value))
	if err != nil || len(raw) != len(out) {
		return out, fmt.Errorf("fingerprint must be a 32-byte hexadecimal digest")
	}
	copy(out[:], raw)
	return out, nil
}

func mapNumericalError(err error) error {
	message := err.Error()
	switch {
	case strings.Contains(message, "not finite"):
		return reasonError(codes.InvalidArgument, ReasonVectorValueNonFinite, "embedding vector contains a non-finite component", "NO_RETRY", nil)
	case strings.Contains(message, "norm"), strings.Contains(message, "zero vector"):
		return reasonError(codes.InvalidArgument, ReasonVectorNormalization, "embedding vector violates the normalization contract", "NO_RETRY", nil)
	case strings.Contains(message, "bytes"), strings.Contains(message, "dimensions"):
		return reasonError(codes.InvalidArgument, ReasonVectorDimensionInvalid, "embedding vector dimensions are invalid", "NO_RETRY", nil)
	default:
		return status.Error(codes.InvalidArgument, "embedding vector violates its numerical contract")
	}
}

func mapAuthorityError(err error, operation string) error {
	if err == nil {
		return nil
	}
	if status.Code(err) != codes.Unknown {
		if status.Code(err) == codes.FailedPrecondition && strings.Contains(err.Error(), "obsolete embedding publication") {
			return reasonError(codes.FailedPrecondition, ReasonObsoletePublication, "embedding publication is obsolete", "NEW_IDENTITY", nil)
		}
		if status.Code(err) == codes.ResourceExhausted && strings.Contains(err.Error(), "ingestion quota") {
			return reasonError(codes.ResourceExhausted, ReasonBuildingSetLimitExceeded, "embedding ingestion quota exceeded", "AFTER_STATE_CHANGE", nil)
		}
		return err
	}
	if errors.Is(err, graphservice.ErrNotFound) || errors.Is(err, graphstorage.ErrNotFound) {
		return status.Error(codes.NotFound, "embedding resource not found")
	}
	if errors.Is(err, graphservice.ErrSnapshotExpired) || errors.Is(err, graphstorage.ErrSnapshotExpired) {
		return reasonError(codes.FailedPrecondition, "SNAPSHOT_EXPIRED", "embedding read snapshot expired", "NEW_IDENTITY", nil)
	}
	return status.Errorf(codes.Internal, "%s failed", operation)
}

func isNotFound(err error) bool {
	return errors.Is(err, graphservice.ErrNotFound) || errors.Is(err, graphstorage.ErrNotFound) || status.Code(err) == codes.NotFound
}

func cloneUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

func monotonicTimestamp(now, previous time.Time) time.Time {
	now = now.UTC()
	if now.Before(previous) {
		return previous.UTC()
	}
	return now
}

func (m *Module) timestamp() time.Time {
	if m.now == nil {
		return time.Now().UTC()
	}
	return m.now().UTC()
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
