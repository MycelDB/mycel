package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"strings"
	"time"

	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	derivedservice "github.com/myceldb/mycel/internal/derived/service"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingservice "github.com/myceldb/mycel/internal/embedding/service"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const maximumDerivedWorkPageSize = 200

type DerivedDataService struct {
	clientv1.UnimplementedDerivedDataServiceServer
	module     *derivedservice.Module
	embeddings *EmbeddingService
}

func NewDerivedDataService(module *derivedservice.Module, embeddings *EmbeddingService) *DerivedDataService {
	return &DerivedDataService{module: module, embeddings: embeddings}
}

func (s *DerivedDataService) ListDerivedDataWork(ctx context.Context, req *clientv1.ListDerivedDataWorkRequest) (*clientv1.ListDerivedDataWorkResponse, error) {
	if s == nil || s.module == nil || s.embeddings == nil || req == nil {
		return nil, status.Error(codes.InvalidArgument, "derived data work request is required")
	}
	readCtx, scope, selection, recheck, recorder, err := s.embeddings.beginReadWithCapability(ctx, req.GetScope(), req.GetReadContext(), "derived.data.read")
	if err != nil {
		return nil, err
	}
	if err := s.module.EnsureLinearizableRead(readCtx, scope.GetSpaceId()); err != nil {
		return nil, err
	}
	filter, digest, err := derivedWorkFilter(req)
	if err != nil {
		return nil, err
	}
	revision := selection.revision
	afterKey := ""
	if req.GetPageToken() != "" {
		page, err := s.module.ParseWorkPageToken(readCtx, req.GetPageToken(), scope.GetSpaceId(), scope.GetDomainId(), digest)
		if err != nil {
			return nil, derivedReasonError(codes.FailedPrecondition, "CURSOR_EXPIRED", "derived data page_token is invalid or expired", "NEW_IDENTITY")
		}
		if revision != 0 && revision != page.Revision {
			return nil, status.Error(codes.InvalidArgument, "derived data page_token conflicts with read_context")
		}
		revision, afterKey = page.Revision, page.AfterKey
	}
	if revision == 0 {
		revision, err = s.module.CurrentRevision(readCtx, scope.GetSpaceId(), scope.GetDomainId())
		if err != nil {
			return nil, err
		}
	}
	if err := validateMinimumRead(selection, revision); err != nil {
		return nil, err
	}
	work, err := s.module.ListWork(readCtx, scope.GetSpaceId(), scope.GetDomainId(), revision, filter)
	if err != nil {
		return nil, mapDerivedError(err, "list derived data work")
	}
	pageSize := int(req.GetPageSize())
	if pageSize <= 0 {
		pageSize = 50
	}
	if pageSize > maximumDerivedWorkPageSize {
		return nil, status.Errorf(codes.InvalidArgument, "page_size must not exceed %d", maximumDerivedWorkPageSize)
	}
	start := 0
	if afterKey != "" {
		start = sort.Search(len(work), func(index int) bool { return derivedWorkKey(work[index]) > afterKey })
	}
	end := start + pageSize
	if end > len(work) {
		end = len(work)
	}
	items := make([]*clientv1.DerivedDataWork, 0, end-start)
	for _, value := range work[start:end] {
		workEpoch, _, err := s.module.IssueWorkEpoch(readCtx, value)
		if err != nil {
			return nil, mapDerivedError(err, "issue derived data work evidence")
		}
		mapped, err := derivedWorkToProto(value, workEpoch)
		if err != nil {
			return nil, err
		}
		items = append(items, mapped)
	}
	next := ""
	if end < len(work) {
		next, err = s.module.IssueWorkPageToken(readCtx, scope.GetSpaceId(), scope.GetDomainId(), revision, digest, derivedWorkKey(work[end-1]))
		if err != nil {
			return nil, mapDerivedError(err, "issue derived data page evidence")
		}
	}
	if err := recheck(); err != nil {
		return nil, err
	}
	return &clientv1.ListDerivedDataWorkResponse{Work: items, NextPageToken: next, ReadEvidence: embeddingReadEvidence(selection, revision, recorder)}, nil
}

func (s *DerivedDataService) GetDerivedSourceSnapshot(ctx context.Context, req *clientv1.GetDerivedSourceSnapshotRequest) (*clientv1.GetDerivedSourceSnapshotResponse, error) {
	if s == nil || s.module == nil || s.embeddings == nil || req == nil || strings.TrimSpace(req.GetWorkEpochId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "work_epoch_id is required")
	}
	readCtx, scope, selection, recheck, recorder, err := s.embeddings.beginReadWithCapability(ctx, req.GetScope(), req.GetReadContext(), "derived.data.read")
	if err != nil {
		return nil, err
	}
	if err := s.module.EnsureLinearizableRead(readCtx, scope.GetSpaceId()); err != nil {
		return nil, err
	}
	work, values, sourceToken, expireAt, err := s.module.GetSourceSnapshot(readCtx, req.GetWorkEpochId(), scope.GetSpaceId(), scope.GetDomainId())
	if err != nil {
		return nil, mapDerivedError(err, "get derived source snapshot")
	}
	if selection.revision != 0 && selection.revision != work.WorkRevision {
		return nil, status.Error(codes.FailedPrecondition, "work epoch does not belong to the requested revision")
	}
	if err := validateMinimumRead(selection, work.WorkRevision); err != nil {
		return nil, err
	}
	workProto, err := derivedWorkToProto(work, req.GetWorkEpochId())
	if err != nil {
		return nil, err
	}
	mappedValues := make([]*clientv1.DerivedSourceValue, 0, len(values))
	for _, value := range values {
		mapped, err := derivedSourceValueToProto(value)
		if err != nil {
			return nil, status.Error(codes.FailedPrecondition, "derived source value cannot be represented")
		}
		mappedValues = append(mappedValues, mapped)
	}
	if err := recheck(); err != nil {
		return nil, err
	}
	return &clientv1.GetDerivedSourceSnapshotResponse{SourceSnapshot: &clientv1.DerivedSourceSnapshot{Work: workProto, Values: mappedValues, SourceSnapshotToken: sourceToken, ExpireTime: timestamppb.New(expireAt), ReadEvidence: embeddingReadEvidence(selection, work.WorkRevision, recorder)}}, nil
}

func (s *DerivedDataService) PublishDerivedData(ctx context.Context, req *clientv1.PublishDerivedDataRequest) (*clientv1.PublishDerivedDataResponse, error) {
	if s == nil || s.module == nil || s.embeddings == nil || req == nil {
		return nil, status.Error(codes.InvalidArgument, "publish derived data request is required")
	}
	scope, fence, err := s.embeddings.authorize(ctx, req.GetScope(), "derived.data.publish")
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.GetWorkEpochId()) == "" || strings.TrimSpace(req.GetEmbeddingSetId()) == "" || len(req.GetSourceSnapshotToken()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "work_epoch_id, embedding_set_id, and source_snapshot_token are required")
	}
	work, _, err := s.module.ParseWorkEpoch(ctx, req.GetWorkEpochId(), scope.GetSpaceId(), scope.GetDomainId())
	if err != nil {
		return nil, mapDerivedError(err, "validate derived data work evidence")
	}
	setView, _, err := s.embeddings.embeddings.GetEmbeddingSet(ctx, scope.GetSpaceId(), scope.GetDomainId(), embeddingmodel.SetID(req.GetEmbeddingSetId()), 0)
	if err != nil {
		return nil, err
	}
	set := setView.Set
	if string(set.WorkEpochID) != req.GetWorkEpochId() || set.Owner != work.Owner || set.DefinitionVersionID != work.DefinitionVersionID || string(set.EmbeddingTypeID) != work.EmbeddingTypeID || set.EmbeddingTypeFingerprint != work.EmbeddingTypeFingerprint || set.Generation != work.NextGeneration || set.PublicationBaseSetID != work.CurrentEmbeddingSetID || !reflect.DeepEqual(set.Sources, work.Sources) {
		return nil, status.Error(codes.FailedPrecondition, "embedding set does not match the fixed derived data work epoch")
	}
	input := embeddingservice.PublishSetInput{SpaceID: scope.GetSpaceId(), DomainID: scope.GetDomainId(), SetID: embeddingmodel.SetID(req.GetEmbeddingSetId()), Precondition: append([]byte(nil), req.GetPrecondition().GetRevisionToken()...), PublicationToken: append([]byte(nil), req.GetPublicationToken()...), SourceSnapshotToken: append([]byte(nil), req.GetSourceSnapshotToken()...), IdempotencyKey: scopedEmbeddingIdempotencyKey(ctx, req.GetIdempotencyKey()), CommitFence: fence}
	result, err := s.embeddings.embeddings.PublishEmbeddingSet(ctx, input)
	if err != nil {
		return nil, err
	}
	return &clientv1.PublishDerivedDataResponse{EmbeddingSet: embeddingSetToProto(result.Set), SupersededEmbeddingSetId: string(result.SupersededSetID), CommittedRevision: domainRevisionToProto(scope.GetDomainId(), result.Revision)}, nil
}

func (s *DerivedDataService) SubscribeDerivedDataInvalidations(req *clientv1.SubscribeDerivedDataInvalidationsRequest, stream grpc.ServerStreamingServer[clientv1.SubscribeDerivedDataInvalidationsResponse]) error {
	if s == nil || s.module == nil || s.embeddings == nil || req == nil {
		return status.Error(codes.InvalidArgument, "derived data invalidation request is required")
	}
	ctx := stream.Context()
	scope, recheck, err := s.embeddings.authorize(ctx, req.GetScope(), "derived.data.subscribe")
	if err != nil {
		return err
	}
	filter := derivedservice.WorkFilter{DefinitionVersionID: definitionmodel.VersionID(strings.TrimSpace(req.GetEmbeddingDefinitionVersionId()))}
	if req.GetOwner() != nil {
		owner, err := embeddingOwnerFromProto(req.GetOwner())
		if err != nil {
			return err
		}
		filter.Owner = &owner
	}
	digest := derivedInvalidationFilterDigest(filter)
	afterRevision := uint64(0)
	afterKey := ""
	sequence := uint64(0)
	if cursor := req.GetCursor(); cursor != nil && len(cursor.GetToken()) != 0 {
		evidence, err := s.module.ParseInvalidationCursor(ctx, cursor.GetToken(), scope.GetSpaceId(), scope.GetDomainId(), digest)
		if err != nil || cursor.GetSequence() != evidence.Sequence {
			return derivedReasonError(codes.FailedPrecondition, "CURSOR_EXPIRED", "derived data invalidation cursor is invalid or expired", "NEW_IDENTITY")
		}
		afterRevision, afterKey, sequence = evidence.AfterRevision, evidence.AfterKey, evidence.Sequence
	} else {
		if err := s.module.EnsureLinearizableRead(ctx, scope.GetSpaceId()); err != nil {
			return err
		}
		afterRevision, err = s.module.CurrentRevision(ctx, scope.GetSpaceId(), scope.GetDomainId())
		if err != nil {
			return err
		}
	}
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := recheck(ctx); err != nil {
			return err
		}
		if err := s.module.EnsureLinearizableRead(ctx, scope.GetSpaceId()); err != nil {
			return err
		}
		queryAfter := afterRevision
		if afterKey != "" && queryAfter > 0 {
			queryAfter--
		}
		invalidations, err := s.module.InvalidationsAfter(ctx, scope.GetSpaceId(), scope.GetDomainId(), queryAfter, filter)
		if err != nil {
			return mapDerivedError(err, "read derived data invalidations")
		}
		for _, invalidation := range invalidations {
			key := derivedInvalidationKey(invalidation)
			if invalidation.Revision < afterRevision || (invalidation.Revision == afterRevision && key <= afterKey) {
				continue
			}
			workEpoch, _, err := s.module.IssueWorkEpoch(ctx, invalidation.Work)
			if err != nil {
				return mapDerivedError(err, "issue invalidation work evidence")
			}
			sequence++
			token, expireAt, err := s.module.IssueInvalidationCursor(ctx, scope.GetSpaceId(), scope.GetDomainId(), invalidation.Revision, key, sequence, digest)
			if err != nil {
				return mapDerivedError(err, "issue derived data invalidation cursor")
			}
			if err := recheck(ctx); err != nil {
				return err
			}
			response := &clientv1.SubscribeDerivedDataInvalidationsResponse{Invalidation: &clientv1.DerivedDataInvalidation{WorkEpochId: workEpoch, Scope: scope, Owner: embeddingOwnerToProto(invalidation.Work.Owner), EmbeddingDefinitionVersionId: string(invalidation.Work.DefinitionVersionID), PreviousEmbeddingSetId: string(invalidation.Work.CurrentEmbeddingSetID), ChangedSources: dataRefsToProto(invalidation.ChangedSources), Freshness: freshnessToProto(invalidation.Work.Freshness), Revision: domainRevisionToProto(scope.GetDomainId(), invalidation.Revision), Reason: invalidation.Reason, InvalidateTime: timestampOrNil(invalidation.InvalidateTime)}, Cursor: &clientv1.DerivedDataInvalidationCursor{Sequence: sequence, Token: token, ExpireTime: timestamppb.New(expireAt)}}
			if err := stream.Send(response); err != nil {
				return err
			}
			afterRevision, afterKey = invalidation.Revision, key
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func derivedWorkFilter(req *clientv1.ListDerivedDataWorkRequest) (derivedservice.WorkFilter, string, error) {
	filter := derivedservice.WorkFilter{DefinitionVersionID: definitionmodel.VersionID(strings.TrimSpace(req.GetEmbeddingDefinitionVersionId())), GenerationModes: map[definitionmodel.GenerationMode]bool{}, Freshness: map[derivedmodel.Freshness]bool{}}
	for _, value := range req.GetGenerationMode() {
		mapped := generationModeFromProto(value)
		if mapped == "" {
			return derivedservice.WorkFilter{}, "", status.Error(codes.InvalidArgument, "generation_mode contains an unsupported value")
		}
		filter.GenerationModes[mapped] = true
	}
	for _, value := range req.GetFreshness() {
		mapped := freshnessFromProto(value)
		if mapped == "" || mapped == derivedmodel.FreshnessCurrent {
			return derivedservice.WorkFilter{}, "", status.Error(codes.InvalidArgument, "freshness contains an unsupported value")
		}
		filter.Freshness[mapped] = true
	}
	if req.GetOwner() != nil {
		owner, err := embeddingOwnerFromProto(req.GetOwner())
		if err != nil {
			return derivedservice.WorkFilter{}, "", err
		}
		filter.Owner = &owner
	}
	modes := make([]string, 0, len(filter.GenerationModes))
	for value := range filter.GenerationModes {
		modes = append(modes, string(value))
	}
	freshness := make([]string, 0, len(filter.Freshness))
	for value := range filter.Freshness {
		freshness = append(freshness, string(value))
	}
	sort.Strings(modes)
	sort.Strings(freshness)
	owner := ""
	if filter.Owner != nil {
		owner = string(filter.Owner.EntityKind) + ":" + filter.Owner.EntityID
	}
	payload, _ := json.Marshal([]any{string(filter.DefinitionVersionID), modes, freshness, owner})
	digest := sha256.Sum256(payload)
	return filter, hex.EncodeToString(digest[:]), nil
}

func derivedWorkToProto(value derivedservice.WorkEvidence, workEpoch string) (*clientv1.DerivedDataWork, error) {
	fingerprint, err := hex.DecodeString(value.EmbeddingTypeFingerprint)
	if err != nil || len(fingerprint) != sha256.Size {
		return nil, status.Error(codes.FailedPrecondition, "derived work has invalid embedding type evidence")
	}
	return &clientv1.DerivedDataWork{WorkEpochId: workEpoch, Scope: &commonv1.ResourceScope{SpaceId: value.SpaceID, DomainId: value.DomainID}, Owner: embeddingOwnerToProto(value.Owner), EmbeddingDefinitionVersionId: string(value.DefinitionVersionID), EmbeddingTypeId: value.EmbeddingTypeID, EmbeddingTypeFingerprint: fingerprint, GenerationMode: generationModeToProto(value.GenerationMode), Cardinality: cardinalityToProto(value.Cardinality), Required: value.Required, Freshness: freshnessToProto(value.Freshness), Sources: sourceSnapshotsToProto(value.Sources), CurrentEmbeddingSetId: string(value.CurrentEmbeddingSetID), NextGeneration: value.NextGeneration, ExpectedCount: cloneProtoUint64(value.ExpectedCount), WorkRevision: domainRevisionToProto(value.DomainID, value.WorkRevision), CreateTime: timestampOrNil(value.CreateTime), UpdateTime: timestampOrNil(value.UpdateTime)}, nil
}

func derivedSourceValueToProto(value derivedservice.SourceValue) (*clientv1.DerivedSourceValue, error) {
	out := &clientv1.DerivedSourceValue{Ref: dataRefToProto(value.Ref), Revision: domainRevisionToProto(value.Revision.ConsistencyDomainID, value.Revision.Revision), Fingerprint: append([]byte(nil), value.Fingerprint...)}
	if raw, ok := value.Value.([]byte); ok {
		out.Value = &clientv1.DerivedSourceValue_BytesValue{BytesValue: append([]byte(nil), raw...)}
		out.MediaType = "application/octet-stream"
		return out, nil
	}
	structured, err := structpb.NewValue(value.Value)
	if err == nil {
		out.Value = &clientv1.DerivedSourceValue_StructuredValue{StructuredValue: structured}
		out.MediaType = "application/x-protobuf-value"
		return out, nil
	}
	raw, marshalErr := json.Marshal(value.Value)
	if marshalErr != nil {
		return nil, marshalErr
	}
	out.Value = &clientv1.DerivedSourceValue_BytesValue{BytesValue: raw}
	out.MediaType = "application/json"
	return out, nil
}

func derivedInvalidationFilterDigest(filter derivedservice.WorkFilter) string {
	owner := ""
	if filter.Owner != nil {
		owner = string(filter.Owner.EntityKind) + ":" + filter.Owner.EntityID
	}
	payload, _ := json.Marshal([]string{string(filter.DefinitionVersionID), owner})
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:])
}

func derivedInvalidationKey(value derivedservice.Invalidation) string {
	return derivedWorkKey(value.Work) + "\x00" + strings.Join(dataRefKeys(value.ChangedSources), "\x00")
}

func dataRefKeys(values []derivedmodel.DataRef) []string {
	out := make([]string, len(values))
	for index, value := range values {
		out[index] = value.Normalize().Key()
	}
	sort.Strings(out)
	return out
}

func derivedWorkKey(value derivedservice.WorkEvidence) string {
	return string(value.DefinitionVersionID) + "\x00" + string(value.Owner.EntityKind) + "\x00" + value.Owner.EntityID
}

func generationModeFromProto(value clientv1.DerivedDataGenerationMode) definitionmodel.GenerationMode {
	switch value {
	case clientv1.DerivedDataGenerationMode_DERIVED_DATA_GENERATION_MODE_MYCEL_MANAGED:
		return definitionmodel.GenerationMycelManaged
	case clientv1.DerivedDataGenerationMode_DERIVED_DATA_GENERATION_MODE_EXTERNAL:
		return definitionmodel.GenerationExternal
	case clientv1.DerivedDataGenerationMode_DERIVED_DATA_GENERATION_MODE_EITHER:
		return definitionmodel.GenerationEither
	default:
		return ""
	}
}

func generationModeToProto(value definitionmodel.GenerationMode) clientv1.DerivedDataGenerationMode {
	switch value {
	case definitionmodel.GenerationMycelManaged:
		return clientv1.DerivedDataGenerationMode_DERIVED_DATA_GENERATION_MODE_MYCEL_MANAGED
	case definitionmodel.GenerationExternal:
		return clientv1.DerivedDataGenerationMode_DERIVED_DATA_GENERATION_MODE_EXTERNAL
	case definitionmodel.GenerationEither:
		return clientv1.DerivedDataGenerationMode_DERIVED_DATA_GENERATION_MODE_EITHER
	default:
		return clientv1.DerivedDataGenerationMode_DERIVED_DATA_GENERATION_MODE_UNSPECIFIED
	}
}

func cardinalityToProto(value definitionmodel.SourceCardinality) clientv1.DerivedDataCardinality {
	if value == definitionmodel.SourceMultiple {
		return clientv1.DerivedDataCardinality_DERIVED_DATA_CARDINALITY_MULTIPLE
	}
	return clientv1.DerivedDataCardinality_DERIVED_DATA_CARDINALITY_SINGLE
}

func freshnessFromProto(value commonv1.Freshness) derivedmodel.Freshness {
	switch value {
	case commonv1.Freshness_FRESHNESS_MISSING:
		return derivedmodel.FreshnessMissing
	case commonv1.Freshness_FRESHNESS_CURRENT:
		return derivedmodel.FreshnessCurrent
	case commonv1.Freshness_FRESHNESS_STALE:
		return derivedmodel.FreshnessStale
	case commonv1.Freshness_FRESHNESS_INVALID:
		return derivedmodel.FreshnessInvalid
	default:
		return ""
	}
}

func freshnessToProto(value derivedmodel.Freshness) commonv1.Freshness {
	switch value {
	case derivedmodel.FreshnessMissing:
		return commonv1.Freshness_FRESHNESS_MISSING
	case derivedmodel.FreshnessCurrent:
		return commonv1.Freshness_FRESHNESS_CURRENT
	case derivedmodel.FreshnessStale:
		return commonv1.Freshness_FRESHNESS_STALE
	case derivedmodel.FreshnessInvalid:
		return commonv1.Freshness_FRESHNESS_INVALID
	default:
		return commonv1.Freshness_FRESHNESS_UNSPECIFIED
	}
}

func derivedReasonError(code codes.Code, reason, message, retry string) error {
	st := status.New(code, message)
	withDetails, err := st.WithDetails(&errdetails.ErrorInfo{Reason: reason, Domain: "myceldb.io", Metadata: map[string]string{"retry_disposition": retry}})
	if err != nil {
		return st.Err()
	}
	return withDetails.Err()
}

func mapDerivedError(err error, operation string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, derivedservice.ErrInvalidEvidence) {
		return derivedReasonError(codes.FailedPrecondition, "DERIVED_WORK_EVIDENCE_INVALID", operation+": evidence is invalid or expired", "NEW_IDENTITY")
	}
	if status.Code(err) != codes.Unknown {
		return err
	}
	return status.Error(codes.Internal, operation+" failed")
}
