package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"
	"unicode/utf8"

	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingservice "github.com/myceldb/mycel/internal/embedding/service"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	sessionservice "github.com/myceldb/mycel/internal/session/service"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultEmbeddingExportChunk = 128
	maximumEmbeddingExportChunk = 256
)

type embeddingCapabilityAuthorizer interface {
	AuthorizeDomainCapability(ctx context.Context, principalID, spaceID, domainID, capability string) error
}

type EmbeddingService struct {
	clientv1.UnimplementedEmbeddingServiceServer
	embeddings *embeddingservice.Module
	spaces     spaceservice.Manager
	sessions   sessionservice.Manager
	graphs     graphservice.Manager
}

func NewEmbeddingService(embeddings *embeddingservice.Module, spaces spaceservice.Manager, sessions sessionservice.Manager, graphs graphservice.Manager) *EmbeddingService {
	return &EmbeddingService{embeddings: embeddings, spaces: spaces, sessions: sessions, graphs: graphs}
}

func (s *EmbeddingService) CreateEmbeddingSet(ctx context.Context, req *clientv1.CreateEmbeddingSetRequest) (*clientv1.CreateEmbeddingSetResponse, error) {
	scope, fence, err := s.authorize(ctx, req.GetScope(), "embedding.set.write")
	if err != nil {
		return nil, err
	}
	input, err := createSetInputFromProto(req, scope, fence)
	if err != nil {
		return nil, err
	}
	input.IdempotencyKey = scopedEmbeddingIdempotencyKey(ctx, input.IdempotencyKey)
	value, err := s.embeddings.CreateEmbeddingSet(ctx, input)
	if err != nil {
		return nil, err
	}
	return &clientv1.CreateEmbeddingSetResponse{EmbeddingSet: embeddingSetToProto(value)}, nil
}

func (s *EmbeddingService) PutEmbeddingBatch(ctx context.Context, req *clientv1.PutEmbeddingBatchRequest) (*clientv1.PutEmbeddingBatchResponse, error) {
	scope, fence, err := s.authorize(ctx, req.GetScope(), "embedding.set.write")
	if err != nil {
		return nil, err
	}
	digest, err := digest32(req.GetContentDigest(), "content_digest")
	if err != nil {
		return nil, err
	}
	instances := make([]embeddingmodel.Instance, len(req.GetVectors()))
	for index, value := range req.GetVectors() {
		instances[index], err = embeddingInstanceFromProto(value, embeddingmodel.SetID(req.GetEmbeddingSetId()))
		if err != nil {
			return nil, err
		}
	}
	value, progress, err := s.embeddings.PutEmbeddingBatch(ctx, embeddingservice.PutBatchInput{
		SpaceID:        scope.GetSpaceId(),
		DomainID:       scope.GetDomainId(),
		SetID:          embeddingmodel.SetID(req.GetEmbeddingSetId()),
		Precondition:   append([]byte(nil), req.GetPrecondition().GetRevisionToken()...),
		BatchID:        embeddingmodel.BatchID(req.GetBatchId()),
		ContentDigest:  digest,
		Instances:      instances,
		IdempotencyKey: scopedEmbeddingIdempotencyKey(ctx, req.GetIdempotencyKey()),
		CommitFence:    fence,
	})
	if err != nil {
		return nil, err
	}
	return &clientv1.PutEmbeddingBatchResponse{EmbeddingSet: embeddingSetToProto(value), Progress: embeddingBatchProgressToProto(progress, scope.GetDomainId())}, nil
}

func (s *EmbeddingService) FinalizeEmbeddingSet(ctx context.Context, req *clientv1.FinalizeEmbeddingSetRequest) (*clientv1.FinalizeEmbeddingSetResponse, error) {
	scope, fence, err := s.authorize(ctx, req.GetScope(), "embedding.set.write")
	if err != nil {
		return nil, err
	}
	digest, err := digest32(req.GetExpectedSetDigest(), "expected_set_digest")
	if err != nil {
		return nil, err
	}
	value, err := s.embeddings.FinalizeEmbeddingSet(ctx, embeddingservice.FinalizeSetInput{
		SpaceID:           scope.GetSpaceId(),
		DomainID:          scope.GetDomainId(),
		SetID:             embeddingmodel.SetID(req.GetEmbeddingSetId()),
		Precondition:      append([]byte(nil), req.GetPrecondition().GetRevisionToken()...),
		ExpectedCount:     cloneProtoUint64(req.ExpectedCount),
		ExpectedSetDigest: digest,
		IdempotencyKey:    scopedEmbeddingIdempotencyKey(ctx, req.GetIdempotencyKey()),
		CommitFence:       fence,
	})
	if err != nil {
		return nil, err
	}
	return &clientv1.FinalizeEmbeddingSetResponse{EmbeddingSet: embeddingSetToProto(value)}, nil
}

func (s *EmbeddingService) PublishEmbeddingSet(ctx context.Context, req *clientv1.PublishEmbeddingSetRequest) (*clientv1.PublishEmbeddingSetResponse, error) {
	scope, fence, err := s.authorize(ctx, req.GetScope(), "embedding.set.write")
	if err != nil {
		return nil, err
	}
	result, err := s.embeddings.PublishEmbeddingSet(ctx, embeddingservice.PublishSetInput{
		SpaceID:             scope.GetSpaceId(),
		DomainID:            scope.GetDomainId(),
		SetID:               embeddingmodel.SetID(req.GetEmbeddingSetId()),
		Precondition:        append([]byte(nil), req.GetPrecondition().GetRevisionToken()...),
		PublicationToken:    append([]byte(nil), req.GetPublicationToken()...),
		SourceSnapshotToken: append([]byte(nil), req.GetSourceSnapshotToken()...),
		IdempotencyKey:      scopedEmbeddingIdempotencyKey(ctx, req.GetIdempotencyKey()),
		CommitFence:         fence,
	})
	if err != nil {
		return nil, err
	}
	return &clientv1.PublishEmbeddingSetResponse{EmbeddingSet: embeddingSetToProto(result.Set), SupersededEmbeddingSetId: string(result.SupersededSetID), CommittedRevision: domainRevisionToProto(scope.GetDomainId(), result.Revision)}, nil
}

func (s *EmbeddingService) AbortEmbeddingSet(ctx context.Context, req *clientv1.AbortEmbeddingSetRequest) (*clientv1.AbortEmbeddingSetResponse, error) {
	scope, fence, err := s.authorize(ctx, req.GetScope(), "embedding.set.write")
	if err != nil {
		return nil, err
	}
	value, revision, err := s.embeddings.AbortEmbeddingSet(ctx, embeddingservice.AbortSetInput{SpaceID: scope.GetSpaceId(), DomainID: scope.GetDomainId(), SetID: embeddingmodel.SetID(req.GetEmbeddingSetId()), Precondition: append([]byte(nil), req.GetPrecondition().GetRevisionToken()...), Reason: req.GetReason(), IdempotencyKey: scopedEmbeddingIdempotencyKey(ctx, req.GetIdempotencyKey()), CommitFence: fence})
	if err != nil {
		return nil, err
	}
	return &clientv1.AbortEmbeddingSetResponse{EmbeddingSet: embeddingSetToProto(value), CommittedRevision: domainRevisionToProto(scope.GetDomainId(), revision)}, nil
}

func (s *EmbeddingService) DeleteEmbeddingSet(ctx context.Context, req *clientv1.DeleteEmbeddingSetRequest) (*clientv1.DeleteEmbeddingSetResponse, error) {
	scope, fence, err := s.authorize(ctx, req.GetScope(), "embedding.set.delete")
	if err != nil {
		return nil, err
	}
	result, err := s.embeddings.DeleteEmbeddingSet(ctx, embeddingservice.DeleteSetInput{SpaceID: scope.GetSpaceId(), DomainID: scope.GetDomainId(), SetID: embeddingmodel.SetID(req.GetEmbeddingSetId()), Precondition: append([]byte(nil), req.GetPrecondition().GetRevisionToken()...), IdempotencyKey: scopedEmbeddingIdempotencyKey(ctx, req.GetIdempotencyKey()), CommitFence: fence})
	if err != nil {
		return nil, err
	}
	return &clientv1.DeleteEmbeddingSetResponse{EmbeddingSetId: string(result.SetID), CommittedRevision: domainRevisionToProto(scope.GetDomainId(), result.Revision), DeleteTime: timestampOrNil(result.DeleteTime)}, nil
}

func (s *EmbeddingService) ReplaceEmbedding(ctx context.Context, req *clientv1.ReplaceEmbeddingRequest) (*clientv1.ReplaceEmbeddingResponse, error) {
	scope, fence, err := s.authorize(ctx, req.GetScope(), "embedding.set.write")
	if err != nil {
		return nil, err
	}
	owner, err := embeddingOwnerFromProto(req.GetOwner())
	if err != nil {
		return nil, err
	}
	sources, err := sourceSnapshotsFromProto(req.GetSources())
	if err != nil {
		return nil, err
	}
	preconditions, err := sourcePreconditionsFromProto(req.GetSourcePreconditions())
	if err != nil {
		return nil, err
	}
	instance, err := embeddingInstanceFromProto(req.GetVector(), "")
	if err != nil {
		return nil, err
	}
	result, err := s.embeddings.ReplaceEmbedding(ctx, embeddingservice.ReplaceInput{SpaceID: scope.GetSpaceId(), DomainID: scope.GetDomainId(), Owner: owner, DefinitionVersionID: definitionmodel.VersionID(req.GetEmbeddingDefinitionVersionId()), Origin: embeddingOriginFromProto(req.GetOrigin()), Sources: sources, SourcePreconditions: preconditions, WorkEpochID: embeddingmodel.WorkEpochID(req.GetWorkEpochId()), Instance: instance, SourceSnapshotToken: append([]byte(nil), req.GetSourceSnapshotToken()...), IdempotencyKey: scopedEmbeddingIdempotencyKey(ctx, req.GetIdempotencyKey()), CommitFence: fence})
	if err != nil {
		return nil, err
	}
	return &clientv1.ReplaceEmbeddingResponse{EmbeddingSet: embeddingSetToProto(result.Set), SupersededEmbeddingSetId: string(result.SupersededSetID), CommittedRevision: domainRevisionToProto(scope.GetDomainId(), result.Revision)}, nil
}

func (s *EmbeddingService) GetEmbeddingSet(ctx context.Context, req *clientv1.GetEmbeddingSetRequest) (*clientv1.GetEmbeddingSetResponse, error) {
	readCtx, scope, selection, recheck, recorder, err := s.beginRead(ctx, req.GetScope(), req.GetReadContext())
	if err != nil {
		return nil, err
	}
	value, served, err := s.embeddings.GetEmbeddingSet(readCtx, scope.GetSpaceId(), scope.GetDomainId(), embeddingmodel.SetID(req.GetEmbeddingSetId()), selection.revision)
	if err != nil {
		return nil, err
	}
	if err := validateMinimumRead(selection, served); err != nil {
		return nil, err
	}
	if err := recheck(); err != nil {
		return nil, err
	}
	return &clientv1.GetEmbeddingSetResponse{EmbeddingSet: embeddingSetToProto(value), ReadEvidence: embeddingReadEvidence(selection, served, recorder)}, nil
}

func (s *EmbeddingService) ListEmbeddingSets(ctx context.Context, req *clientv1.ListEmbeddingSetsRequest) (*clientv1.ListEmbeddingSetsResponse, error) {
	readCtx, scope, selection, recheck, recorder, err := s.beginRead(ctx, req.GetScope(), req.GetReadContext())
	if err != nil {
		return nil, err
	}
	filter := embeddingservice.ListSetsFilter{DefinitionVersionID: definitionmodel.VersionID(req.GetEmbeddingDefinitionVersionId()), IncludeDeleted: req.GetIncludeDeleted(), States: map[embeddingmodel.SetState]bool{}}
	if req.GetOwner() != nil {
		owner, err := embeddingOwnerFromProto(req.GetOwner())
		if err != nil {
			return nil, err
		}
		filter.Owner = &owner
	}
	for _, state := range req.GetState() {
		mapped := embeddingStateFromProto(state)
		if mapped == "" {
			return nil, status.Error(codes.InvalidArgument, "embedding set state filter contains an unspecified or unknown value")
		}
		filter.States[mapped] = true
	}
	result, err := s.embeddings.ListEmbeddingSets(readCtx, scope.GetSpaceId(), scope.GetDomainId(), selection.revision, filter, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	if err := validateMinimumRead(selection, result.Revision); err != nil {
		return nil, err
	}
	if err := recheck(); err != nil {
		return nil, err
	}
	out := make([]*clientv1.EmbeddingSet, len(result.Sets))
	for index, value := range result.Sets {
		out[index] = embeddingSetToProto(value)
	}
	return &clientv1.ListEmbeddingSetsResponse{EmbeddingSets: out, NextPageToken: result.NextPageToken, ReadEvidence: embeddingReadEvidence(selection, result.Revision, recorder)}, nil
}

func (s *EmbeddingService) ExportEmbeddingSet(req *clientv1.ExportEmbeddingSetRequest, stream clientv1.EmbeddingService_ExportEmbeddingSetServer) error {
	ctx := stream.Context()
	readCtx, scope, selection, recheck, recorder, err := s.beginRead(ctx, req.GetScope(), req.GetReadContext())
	if err != nil {
		return err
	}
	result, err := s.embeddings.ExportEmbeddingSet(readCtx, scope.GetSpaceId(), scope.GetDomainId(), embeddingmodel.SetID(req.GetEmbeddingSetId()), selection.revision)
	if err != nil {
		return err
	}
	if err := validateMinimumRead(selection, result.Revision); err != nil {
		return err
	}
	if err := recheck(); err != nil {
		return err
	}
	if err := stream.Send(&clientv1.ExportEmbeddingSetResponse{Part: &clientv1.ExportEmbeddingSetResponse_Header{Header: &clientv1.ExportEmbeddingSetHeader{EmbeddingSet: embeddingSetToProto(result.Set), ReadEvidence: embeddingReadEvidence(selection, result.Revision, recorder)}}}); err != nil {
		return err
	}
	start := strings.TrimSpace(req.GetStartAfterInstanceKey())
	instances := result.Instances
	if start != "" {
		first := sort.Search(len(instances), func(index int) bool { return instances[index].InstanceKey > start })
		instances = instances[first:]
	}
	chunkSize := int(req.GetMaximumVectorsPerChunk())
	if chunkSize == 0 {
		chunkSize = defaultEmbeddingExportChunk
	}
	if chunkSize > maximumEmbeddingExportChunk {
		chunkSize = maximumEmbeddingExportChunk
	}
	if len(instances) == 0 {
		digest, _ := embeddingmodel.CanonicalBatchDigest(result.Set.Set.ID, nil)
		return stream.Send(&clientv1.ExportEmbeddingSetResponse{Part: &clientv1.ExportEmbeddingSetResponse_Chunk{Chunk: &clientv1.ExportEmbeddingSetChunk{Sequence: 1, ContentDigest: digest[:], FinalChunk: true}}})
	}
	sequence := uint64(0)
	for offset := 0; offset < len(instances); offset += chunkSize {
		if err := recheck(); err != nil {
			return err
		}
		end := offset + chunkSize
		if end > len(instances) {
			end = len(instances)
		}
		values := instances[offset:end]
		digest, err := embeddingmodel.CanonicalBatchDigest(result.Set.Set.ID, values)
		if err != nil {
			return status.Error(codes.Internal, "export embedding chunk digest failed")
		}
		records := make([]*clientv1.EmbeddingVectorRecord, len(values))
		for index, value := range values {
			records[index] = embeddingInstanceToProto(value)
		}
		sequence++
		chunk := &clientv1.ExportEmbeddingSetChunk{Sequence: sequence, Vectors: records, ContentDigest: digest[:], LastInstanceKey: values[len(values)-1].InstanceKey, FinalChunk: end == len(instances)}
		if err := stream.Send(&clientv1.ExportEmbeddingSetResponse{Part: &clientv1.ExportEmbeddingSetResponse_Chunk{Chunk: chunk}}); err != nil {
			return err
		}
	}
	return nil
}

type embeddingReadSelection struct {
	domainID  string
	revision  uint64
	minimum   uint64
	requested *commonv1.DomainRevision
}

func (s *EmbeddingService) beginRead(ctx context.Context, requestedScope *commonv1.ResourceScope, readContext *commonv1.ReadContext) (context.Context, *commonv1.ResourceScope, embeddingReadSelection, func() error, *graphservice.ReadMetadataRecorder, error) {
	return s.beginReadWithCapability(ctx, requestedScope, readContext, "embedding.set.read")
}

func (s *EmbeddingService) beginReadWithCapability(ctx context.Context, requestedScope *commonv1.ResourceScope, readContext *commonv1.ReadContext, capability string) (context.Context, *commonv1.ResourceScope, embeddingReadSelection, func() error, *graphservice.ReadMetadataRecorder, error) {
	scope, _, err := s.authorize(ctx, requestedScope, capability)
	if err != nil {
		return nil, nil, embeddingReadSelection{}, nil, nil, err
	}
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, nil, embeddingReadSelection{}, nil, nil, err
	}
	selection, err := s.resolveReadSelection(ctx, principal.PrincipalID, scope.GetSpaceId(), scope.GetDomainId(), readContext)
	if err != nil {
		return nil, nil, embeddingReadSelection{}, nil, nil, err
	}
	readCtx, recorder := withReadMetadataRecorder(ctx, s.graphs)
	graphservice.RecordReadScope(readCtx, scope.GetSpaceId(), scope.GetDomainId())
	tx := sessionmodel.GraphTransaction{PrincipalID: principal.PrincipalID, AuthSessionID: principal.AuthSessionID, SpaceID: scope.GetSpaceId(), DomainID: scope.GetDomainId()}
	recheck, err := recordReadRevisionDependencies(readCtx, s.spaces, tx, s.graphs)
	if err != nil {
		return nil, nil, embeddingReadSelection{}, nil, nil, err
	}
	return readCtx, scope, selection, recheck, recorder, nil
}

func (s *EmbeddingService) resolveReadSelection(ctx context.Context, principalID, spaceID, domainID string, readContext *commonv1.ReadContext) (embeddingReadSelection, error) {
	if readContext == nil || readContext.GetSelector() == nil {
		return embeddingReadSelection{domainID: domainID}, nil
	}
	switch selector := readContext.GetSelector().(type) {
	case *commonv1.ReadContext_Latest:
		return embeddingReadSelection{domainID: domainID}, nil
	case *commonv1.ReadContext_ExactRevision:
		if err := validateRequestedRevision(selector.ExactRevision, domainID); err != nil {
			return embeddingReadSelection{}, err
		}
		return embeddingReadSelection{domainID: domainID, revision: selector.ExactRevision.Revision, requested: selector.ExactRevision}, nil
	case *commonv1.ReadContext_MinimumRevision:
		if err := validateRequestedRevision(selector.MinimumRevision, domainID); err != nil {
			return embeddingReadSelection{}, err
		}
		return embeddingReadSelection{domainID: domainID, minimum: selector.MinimumRevision.Revision, requested: selector.MinimumRevision}, nil
	case *commonv1.ReadContext_ReadOnlyTransactionId:
		if s.sessions == nil || strings.TrimSpace(selector.ReadOnlyTransactionId) == "" {
			return embeddingReadSelection{}, status.Error(codes.InvalidArgument, "read_context.read_only_transaction_id is invalid")
		}
		tx, err := s.sessions.GetTransaction(ctx, principalID, selector.ReadOnlyTransactionId)
		if err != nil {
			return embeddingReadSelection{}, mapSessionError(err, "get embedding read transaction")
		}
		if tx.Mode != sessionmodel.TransactionModeReadOnly || tx.SpaceID != spaceID || tx.DomainID != domainID || tx.BaseRevision <= 0 {
			return embeddingReadSelection{}, status.Error(codes.FailedPrecondition, "read-only transaction does not select this embedding domain")
		}
		requested := domainRevisionToProto(domainID, uint64(tx.BaseRevision))
		return embeddingReadSelection{domainID: domainID, revision: uint64(tx.BaseRevision), requested: requested}, nil
	default:
		return embeddingReadSelection{}, status.Error(codes.InvalidArgument, "read_context selector is unsupported")
	}
}

func validateRequestedRevision(value *commonv1.DomainRevision, domainID string) error {
	if value == nil || value.GetRevision() == 0 || value.GetConsistencyDomainId() != domainID {
		return status.Error(codes.InvalidArgument, "read_context revision must be nonzero and belong to scope.domain_id")
	}
	return nil
}

func validateMinimumRead(selection embeddingReadSelection, served uint64) error {
	if selection.minimum != 0 && served < selection.minimum {
		return status.Error(codes.FailedPrecondition, "minimum embedding revision is not yet visible")
	}
	return nil
}

func embeddingReadEvidence(selection embeddingReadSelection, served uint64, recorder *graphservice.ReadMetadataRecorder) *clientv1.EmbeddingReadEvidence {
	visible := served
	var security *commonv1.ReadSecurityEvidence
	if recorder != nil {
		if summary := recorder.Summary(); summary != nil {
			if summary.ObservedRevision > 0 {
				visible = uint64(summary.ObservedRevision)
			}
			security = protoReadSecurityEvidence(summary)
		}
	}
	domainID := selection.domainID
	if selection.requested != nil {
		domainID = selection.requested.GetConsistencyDomainId()
	}
	if domainID == "" && security != nil && security.GetScope() != nil && security.GetScope().DomainId != nil {
		domainID = security.GetScope().GetDomainId()
	}
	return &clientv1.EmbeddingReadEvidence{RequestedRevision: selection.requested, ServedRevision: domainRevisionToProto(domainID, served), VisibleRevision: domainRevisionToProto(domainID, visible), SecurityEvidence: security}
}

func (s *EmbeddingService) authorize(ctx context.Context, scope *commonv1.ResourceScope, capability string) (*commonv1.ResourceScope, func(context.Context) error, error) {
	if s.embeddings == nil || s.spaces == nil || s.graphs == nil {
		return nil, nil, status.Error(codes.FailedPrecondition, "embedding service is not configured")
	}
	if scope == nil || strings.TrimSpace(scope.GetSpaceId()) == "" || strings.TrimSpace(scope.GetDomainId()) == "" {
		return nil, nil, status.Error(codes.InvalidArgument, "scope.space_id and scope.domain_id are required")
	}
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, nil, err
	}
	spaceID, domainID := strings.TrimSpace(scope.GetSpaceId()), strings.TrimSpace(scope.GetDomainId())
	if _, err := s.spaces.GetVisibleDomain(ctx, principal.PrincipalID, spaceID, domainID, ""); err != nil {
		return nil, nil, mapSpaceError(err, "authorize embedding domain")
	}
	authorizer, ok := s.spaces.(embeddingCapabilityAuthorizer)
	if !ok {
		return nil, nil, status.Error(codes.FailedPrecondition, "embedding capability authorization is not configured")
	}
	check := func(checkCtx context.Context) error {
		if err := authorizer.AuthorizeDomainCapability(checkCtx, principal.PrincipalID, spaceID, domainID, capability); err != nil {
			mapped := mapSpaceError(err, "authorize embedding capability")
			if status.Code(mapped) == codes.NotFound {
				return status.Error(codes.PermissionDenied, "embedding scope is not authorized")
			}
			return mapped
		}
		return nil
	}
	if err := check(ctx); err != nil {
		return nil, nil, err
	}
	return &commonv1.ResourceScope{SpaceId: spaceID, DomainId: domainID}, check, nil
}

func scopedEmbeddingIdempotencyKey(ctx context.Context, key string) string {
	if key == "" || key != strings.TrimSpace(key) || !utf8.ValidString(key) || len(key) > 128 {
		return ""
	}
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256([]byte(principal.PrincipalID))
	return hex.EncodeToString(sum[:8]) + ":" + key
}

func createSetInputFromProto(req *clientv1.CreateEmbeddingSetRequest, scope *commonv1.ResourceScope, fence func(context.Context) error) (embeddingservice.CreateSetInput, error) {
	owner, err := embeddingOwnerFromProto(req.GetOwner())
	if err != nil {
		return embeddingservice.CreateSetInput{}, err
	}
	sources, err := sourceSnapshotsFromProto(req.GetSources())
	if err != nil {
		return embeddingservice.CreateSetInput{}, err
	}
	preconditions, err := sourcePreconditionsFromProto(req.GetSourcePreconditions())
	if err != nil {
		return embeddingservice.CreateSetInput{}, err
	}
	return embeddingservice.CreateSetInput{SpaceID: scope.GetSpaceId(), DomainID: scope.GetDomainId(), SetID: embeddingmodel.SetID(req.GetEmbeddingSetId()), Owner: owner, DefinitionVersionID: definitionmodel.VersionID(req.GetEmbeddingDefinitionVersionId()), Origin: embeddingOriginFromProto(req.GetOrigin()), Sources: sources, SourcePreconditions: preconditions, WorkEpochID: embeddingmodel.WorkEpochID(req.GetWorkEpochId()), ExpectedCount: cloneProtoUint64(req.ExpectedCount), MaximumVectorBytes: cloneProtoUint64(req.MaximumVectorBytes), IdempotencyKey: req.GetIdempotencyKey(), CommitFence: fence}, nil
}

func embeddingSetToProto(value embeddingservice.SetView) *clientv1.EmbeddingSet {
	set := value.Set
	fingerprint, _ := hex.DecodeString(set.EmbeddingTypeFingerprint)
	out := &clientv1.EmbeddingSet{
		EmbeddingSetId:               string(set.ID),
		Scope:                        &commonv1.ResourceScope{SpaceId: set.SpaceID, DomainId: set.DomainID},
		Owner:                        embeddingOwnerToProto(set.Owner),
		EmbeddingDefinitionVersionId: string(set.DefinitionVersionID),
		EmbeddingTypeId:              string(set.EmbeddingTypeID),
		EmbeddingTypeFingerprint:     fingerprint,
		Generation:                   set.Generation,
		State:                        embeddingStateToProto(set.State),
		Origin:                       embeddingOriginToProto(set.Origin),
		Sources:                      sourceSnapshotsToProto(set.Sources),
		SourceFingerprint:            append([]byte(nil), set.SourceFingerprint...),
		ExpectedCount:                cloneProtoUint64(set.ExpectedCount),
		EmbeddingCount:               set.EmbeddingCount,
		VectorBytes:                  set.VectorBytes,
		CommittedBatchCount:          set.CommittedBatchCount,
		WorkEpochId:                  string(set.WorkEpochID),
		SetDigest:                    append([]byte(nil), set.SetDigest[:]...),
		Revision:                     domainRevisionToProto(set.DomainID, set.Revision),
		RevisionToken:                append([]byte(nil), value.RevisionToken...),
		PublicationToken:             append([]byte(nil), value.PublicationToken...),
		CreateTime:                   timestampOrNil(set.CreateTime),
		UpdateTime:                   timestampOrNil(set.UpdateTime),
		FinalizeTime:                 timestampOrNil(set.FinalizeTime),
		PublishTime:                  timestampOrNil(set.PublishTime),
		AbortTime:                    timestampOrNil(set.AbortTime),
		DeleteTime:                   timestampOrNil(set.DeleteTime),
	}
	return out
}

func embeddingBatchProgressToProto(value embeddingmodel.BatchProgress, domainID string) *clientv1.EmbeddingBatchProgress {
	return &clientv1.EmbeddingBatchProgress{EmbeddingSetId: string(value.Batch.SetID), BatchId: string(value.Batch.ID), ContentDigest: append([]byte(nil), value.Batch.ContentDigest[:]...), CommittedRevision: domainRevisionToProto(domainID, value.Batch.CommittedRevision), BatchVectorCount: value.Batch.VectorCount, BatchVectorBytes: value.Batch.VectorBytes, CommittedBatchCount: value.CommittedBatchCount, CommittedVectorCount: value.CommittedVectorCount, CommittedVectorBytes: value.CommittedVectorBytes, AlreadyCommitted: value.AlreadyCommitted}
}

func embeddingOwnerFromProto(value *clientv1.EmbeddingOwner) (embeddingmodel.Owner, error) {
	if value == nil {
		return embeddingmodel.Owner{}, status.Error(codes.InvalidArgument, "owner is required")
	}
	owner := embeddingmodel.Owner{EntityKind: entityKindFromProto(value.GetEntityKind()), EntityID: value.GetEntityId()}
	if err := owner.Validate(); err != nil {
		return embeddingmodel.Owner{}, status.Error(codes.InvalidArgument, err.Error())
	}
	return owner, nil
}

func embeddingOwnerToProto(value embeddingmodel.Owner) *clientv1.EmbeddingOwner {
	return &clientv1.EmbeddingOwner{EntityKind: entityKindToProto(value.EntityKind), EntityId: value.EntityID}
}

func embeddingInstanceFromProto(value *clientv1.EmbeddingVectorInput, setID embeddingmodel.SetID) (embeddingmodel.Instance, error) {
	if value == nil {
		return embeddingmodel.Instance{}, status.Error(codes.InvalidArgument, "embedding vector is required")
	}
	instance := embeddingmodel.Instance{ID: embeddingmodel.EmbeddingID(value.GetEmbeddingId()), SetID: setID, InstanceKey: value.GetInstanceKey(), VectorFloat32LE: append([]byte(nil), value.GetVectorFloat32Le()...)}
	if value.GetSourceSegment() != nil {
		refs, err := dataRefsFromProto(value.GetSourceSegment().GetSources())
		if err != nil {
			return embeddingmodel.Instance{}, err
		}
		instance.SourceSegment = &embeddingmodel.SourceSegment{SegmentKey: value.GetSourceSegment().GetSegmentKey(), Ordinal: value.GetSourceSegment().GetOrdinal(), Sources: refs, SourceFingerprint: append([]byte(nil), value.GetSourceSegment().GetSourceFingerprint()...)}
	}
	refs, err := dataRefsFromProto(value.GetRepresentedSources())
	if err != nil {
		return embeddingmodel.Instance{}, err
	}
	instance.RepresentedSources = refs
	return instance, nil
}

func embeddingInstanceToProto(value embeddingmodel.Instance) *clientv1.EmbeddingVectorRecord {
	out := &clientv1.EmbeddingVectorRecord{EmbeddingId: string(value.ID), InstanceKey: value.InstanceKey, VectorFloat32Le: append([]byte(nil), value.VectorFloat32LE...), RepresentedSources: dataRefsToProto(value.RepresentedSources)}
	if value.SourceSegment != nil {
		out.SourceSegment = &clientv1.EmbeddingSourceSegment{SegmentKey: value.SourceSegment.SegmentKey, Ordinal: value.SourceSegment.Ordinal, Sources: dataRefsToProto(value.SourceSegment.Sources), SourceFingerprint: append([]byte(nil), value.SourceSegment.SourceFingerprint...)}
	}
	return out
}

func sourceSnapshotsFromProto(values []*commonv1.SourceSnapshot) ([]derivedmodel.SourceSnapshot, error) {
	out := make([]derivedmodel.SourceSnapshot, len(values))
	for index, value := range values {
		if value == nil {
			return nil, status.Error(codes.InvalidArgument, "source snapshots cannot contain null values")
		}
		ref, err := dataRefFromProto(value.GetRef())
		if err != nil {
			return nil, err
		}
		revision, err := domainRevisionFromProto(value.GetRevision())
		if err != nil {
			return nil, err
		}
		out[index] = derivedmodel.SourceSnapshot{Ref: ref, Revision: revision, Fingerprint: append([]byte(nil), value.GetFingerprint()...)}
	}
	return out, nil
}

func sourceSnapshotsToProto(values []derivedmodel.SourceSnapshot) []*commonv1.SourceSnapshot {
	out := make([]*commonv1.SourceSnapshot, len(values))
	for index, value := range values {
		out[index] = &commonv1.SourceSnapshot{Ref: dataRefToProto(value.Ref), Revision: domainRevisionToProto(value.Revision.ConsistencyDomainID, value.Revision.Revision), Fingerprint: append([]byte(nil), value.Fingerprint...)}
	}
	return out
}

func sourcePreconditionsFromProto(values []*commonv1.SourcePrecondition) ([]derivedmodel.SourcePrecondition, error) {
	out := make([]derivedmodel.SourcePrecondition, len(values))
	for index, value := range values {
		if value == nil {
			return nil, status.Error(codes.InvalidArgument, "source preconditions cannot contain null values")
		}
		ref, err := dataRefFromProto(value.GetSource())
		if err != nil {
			return nil, err
		}
		revision, err := domainRevisionFromProto(value.GetExpectedRevision())
		if err != nil {
			return nil, err
		}
		out[index] = derivedmodel.SourcePrecondition{Source: ref, ExpectedRevision: revision, RequireCurrent: value.GetRequireCurrent()}
	}
	return out, nil
}

func dataRefsFromProto(values []*commonv1.DataRef) ([]derivedmodel.DataRef, error) {
	out := make([]derivedmodel.DataRef, len(values))
	for index, value := range values {
		ref, err := dataRefFromProto(value)
		if err != nil {
			return nil, err
		}
		out[index] = ref
	}
	return out, nil
}

func dataRefsToProto(values []derivedmodel.DataRef) []*commonv1.DataRef {
	out := make([]*commonv1.DataRef, len(values))
	for index, value := range values {
		out[index] = dataRefToProto(value)
	}
	return out
}

func dataRefFromProto(value *commonv1.DataRef) (derivedmodel.DataRef, error) {
	if value == nil {
		return derivedmodel.DataRef{}, status.Error(codes.InvalidArgument, "data reference is required")
	}
	ref := derivedmodel.DataRef{EntityKind: entityKindFromProto(value.GetEntityKind()), EntityID: value.GetEntityId(), Kind: dataKindFromProto(value.GetKind()), FieldID: value.GetFieldId(), DynamicPath: value.GetDynamicPath(), Subpath: value.GetSubpath(), CollectionID: value.GetCollectionId()}
	if err := ref.Validate(); err != nil {
		return derivedmodel.DataRef{}, status.Error(codes.InvalidArgument, err.Error())
	}
	return ref, nil
}

func dataRefToProto(value derivedmodel.DataRef) *commonv1.DataRef {
	return &commonv1.DataRef{EntityKind: entityKindToProto(value.EntityKind), EntityId: value.EntityID, Kind: dataKindToProto(value.Kind), FieldId: value.FieldID, DynamicPath: value.DynamicPath, Subpath: value.Subpath, CollectionId: value.CollectionID}
}

func domainRevisionFromProto(value *commonv1.DomainRevision) (derivedmodel.DomainRevision, error) {
	if value == nil {
		return derivedmodel.DomainRevision{}, status.Error(codes.InvalidArgument, "domain revision is required")
	}
	revision := derivedmodel.DomainRevision{ConsistencyDomainID: value.GetConsistencyDomainId(), Revision: value.GetRevision()}
	if err := revision.Validate(); err != nil {
		return derivedmodel.DomainRevision{}, status.Error(codes.InvalidArgument, err.Error())
	}
	return revision, nil
}

func domainRevisionToProto(domainID string, revision uint64) *commonv1.DomainRevision {
	if strings.TrimSpace(domainID) == "" || revision == 0 {
		return nil
	}
	return &commonv1.DomainRevision{ConsistencyDomainId: domainID, Revision: revision}
}

func digest32(value []byte, field string) ([sha256.Size]byte, error) {
	var out [sha256.Size]byte
	if len(value) != sha256.Size {
		return out, status.Errorf(codes.InvalidArgument, "%s must contain exactly %d bytes", field, sha256.Size)
	}
	copy(out[:], value)
	return out, nil
}

func cloneProtoUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

func embeddingOriginFromProto(value clientv1.EmbeddingSetOrigin) embeddingmodel.SetOrigin {
	switch value {
	case clientv1.EmbeddingSetOrigin_EMBEDDING_SET_ORIGIN_MYCEL_MANAGED:
		return embeddingmodel.SetOriginMycelManaged
	case clientv1.EmbeddingSetOrigin_EMBEDDING_SET_ORIGIN_EXTERNAL_WORKER:
		return embeddingmodel.SetOriginExternalWorker
	case clientv1.EmbeddingSetOrigin_EMBEDDING_SET_ORIGIN_CALLER_UPLOAD:
		return embeddingmodel.SetOriginCallerUpload
	default:
		return ""
	}
}

func embeddingOriginToProto(value embeddingmodel.SetOrigin) clientv1.EmbeddingSetOrigin {
	switch value {
	case embeddingmodel.SetOriginMycelManaged:
		return clientv1.EmbeddingSetOrigin_EMBEDDING_SET_ORIGIN_MYCEL_MANAGED
	case embeddingmodel.SetOriginExternalWorker:
		return clientv1.EmbeddingSetOrigin_EMBEDDING_SET_ORIGIN_EXTERNAL_WORKER
	case embeddingmodel.SetOriginCallerUpload:
		return clientv1.EmbeddingSetOrigin_EMBEDDING_SET_ORIGIN_CALLER_UPLOAD
	default:
		return clientv1.EmbeddingSetOrigin_EMBEDDING_SET_ORIGIN_UNSPECIFIED
	}
}

func embeddingStateFromProto(value clientv1.EmbeddingSetState) embeddingmodel.SetState {
	switch value {
	case clientv1.EmbeddingSetState_EMBEDDING_SET_STATE_BUILDING:
		return embeddingmodel.SetStateBuilding
	case clientv1.EmbeddingSetState_EMBEDDING_SET_STATE_READY:
		return embeddingmodel.SetStateReady
	case clientv1.EmbeddingSetState_EMBEDDING_SET_STATE_PUBLISHED:
		return embeddingmodel.SetStatePublished
	case clientv1.EmbeddingSetState_EMBEDDING_SET_STATE_SUPERSEDED:
		return embeddingmodel.SetStateSuperseded
	case clientv1.EmbeddingSetState_EMBEDDING_SET_STATE_ABORTED:
		return embeddingmodel.SetStateAborted
	case clientv1.EmbeddingSetState_EMBEDDING_SET_STATE_DELETED:
		return embeddingmodel.SetStateDeleted
	default:
		return ""
	}
}

func embeddingStateToProto(value embeddingmodel.SetState) clientv1.EmbeddingSetState {
	switch value {
	case embeddingmodel.SetStateBuilding:
		return clientv1.EmbeddingSetState_EMBEDDING_SET_STATE_BUILDING
	case embeddingmodel.SetStateReady:
		return clientv1.EmbeddingSetState_EMBEDDING_SET_STATE_READY
	case embeddingmodel.SetStatePublished:
		return clientv1.EmbeddingSetState_EMBEDDING_SET_STATE_PUBLISHED
	case embeddingmodel.SetStateSuperseded:
		return clientv1.EmbeddingSetState_EMBEDDING_SET_STATE_SUPERSEDED
	case embeddingmodel.SetStateAborted:
		return clientv1.EmbeddingSetState_EMBEDDING_SET_STATE_ABORTED
	case embeddingmodel.SetStateDeleted:
		return clientv1.EmbeddingSetState_EMBEDDING_SET_STATE_DELETED
	default:
		return clientv1.EmbeddingSetState_EMBEDDING_SET_STATE_UNSPECIFIED
	}
}

func entityKindFromProto(value commonv1.EntityKind) derivedmodel.EntityKind {
	switch value {
	case commonv1.EntityKind_ENTITY_KIND_NODE:
		return derivedmodel.EntityKindNode
	case commonv1.EntityKind_ENTITY_KIND_EDGE:
		return derivedmodel.EntityKindEdge
	default:
		return ""
	}
}

func entityKindToProto(value derivedmodel.EntityKind) commonv1.EntityKind {
	if value == derivedmodel.EntityKindNode {
		return commonv1.EntityKind_ENTITY_KIND_NODE
	}
	if value == derivedmodel.EntityKindEdge {
		return commonv1.EntityKind_ENTITY_KIND_EDGE
	}
	return commonv1.EntityKind_ENTITY_KIND_UNSPECIFIED
}

func dataKindFromProto(value commonv1.DataKind) derivedmodel.DataKind {
	switch value {
	case commonv1.DataKind_DATA_KIND_ENTITY:
		return derivedmodel.DataKindEntity
	case commonv1.DataKind_DATA_KIND_LABELS:
		return derivedmodel.DataKindLabels
	case commonv1.DataKind_DATA_KIND_ENDPOINTS:
		return derivedmodel.DataKindEndpoints
	case commonv1.DataKind_DATA_KIND_PROPERTY:
		return derivedmodel.DataKindProperty
	case commonv1.DataKind_DATA_KIND_PAYLOAD:
		return derivedmodel.DataKindPayload
	case commonv1.DataKind_DATA_KIND_META:
		return derivedmodel.DataKindMeta
	case commonv1.DataKind_DATA_KIND_COLLECTION_MEMBERSHIP:
		return derivedmodel.DataKindCollectionMembership
	default:
		return ""
	}
}

func dataKindToProto(value derivedmodel.DataKind) commonv1.DataKind {
	switch value {
	case derivedmodel.DataKindEntity:
		return commonv1.DataKind_DATA_KIND_ENTITY
	case derivedmodel.DataKindLabels:
		return commonv1.DataKind_DATA_KIND_LABELS
	case derivedmodel.DataKindEndpoints:
		return commonv1.DataKind_DATA_KIND_ENDPOINTS
	case derivedmodel.DataKindProperty:
		return commonv1.DataKind_DATA_KIND_PROPERTY
	case derivedmodel.DataKindPayload:
		return commonv1.DataKind_DATA_KIND_PAYLOAD
	case derivedmodel.DataKindMeta:
		return commonv1.DataKind_DATA_KIND_META
	case derivedmodel.DataKindCollectionMembership:
		return commonv1.DataKind_DATA_KIND_COLLECTION_MEMBERSHIP
	default:
		return commonv1.DataKind_DATA_KIND_UNSPECIFIED
	}
}
