package structured

import (
	"context"
	"errors"
	"strings"

	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	indexstorage "github.com/myceldb/mycel/internal/index/storage"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalstorage "github.com/myceldb/mycel/internal/retrieval/storage"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
	profileservice "github.com/myceldb/mycel/internal/search/profile/service"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
)

const ErrorInfoDomain = "myceldb.io"

// Error creates one normalized public status. Metadata is intentionally absent;
// callers attach only bounded typed evidence and standard Google details.
func Error(code codes.Code, reason, message string, retry commonv1.RetryDisposition, detail *commonv1.MycelErrorDetail, standard ...proto.Message) error {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "INTERNAL"
	}
	if strings.TrimSpace(message) == "" {
		message = "request failed"
	}
	if detail == nil {
		detail = &commonv1.MycelErrorDetail{}
	}
	detail.Reason = reason
	detail.RetryDisposition = retry
	messages := []protoadapt.MessageV1{protoadapt.MessageV1Of(&errdetails.ErrorInfo{Reason: reason, Domain: ErrorInfoDomain})}
	for _, item := range standard {
		messages = append(messages, protoadapt.MessageV1Of(item))
	}
	messages = append(messages, protoadapt.MessageV1Of(detail))
	st := status.New(code, message)
	withDetails, err := st.WithDetails(messages...)
	if err != nil {
		return st.Err()
	}
	return withDetails.Err()
}

func Storage(err error) error {
	if err == nil {
		return nil
	}
	if hasMycelErrorInfo(err) {
		return err
	}
	var typed *retrievalstorage.ServiceError
	if !errors.As(err, &typed) {
		switch {
		case errors.Is(err, retrievalstorage.ErrInvalidScope):
			return Error(codes.InvalidArgument, "INVALID_ARGUMENT", "retrieval storage scope is invalid", commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, nil)
		case errors.Is(err, context.Canceled):
			return status.Error(codes.Canceled, "retrieval storage request was cancelled")
		case errors.Is(err, context.DeadlineExceeded):
			return status.Error(codes.DeadlineExceeded, "retrieval storage request deadline was reached")
		default:
			return Error(codes.Internal, "INTERNAL", "retrieval storage request failed", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, nil)
		}
	}
	detail := &commonv1.MycelErrorDetail{StorageCompatibility: &commonv1.StorageCompatibilityErrorDetail{PlanId: typed.PlanID, ExpectedInventoryDigest: digestBytes(typed.ExpectedInventoryDigest), ObservedInventoryDigest: digestBytes(typed.ObservedInventoryDigest), ExpectedPlanDigest: digestBytes(typed.ExpectedPlanDigest), Action: storageActionName(typed.Action), RequiresDomainQuiescence: typed.Requirements.DomainQuiescence, RequiresVerifiedBackup: typed.Requirements.VerifiedBackup, RequiresExternalDataAcknowledgement: typed.Requirements.ExternalDataAcknowledgment}}
	switch typed.Reason {
	case retrievalstorage.ReasonInvalidArgument:
		return Error(codes.InvalidArgument, "INVALID_ARGUMENT", typed.Message, commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, detail)
	case retrievalstorage.ReasonStoragePlanStale:
		return Error(codes.Aborted, "STORAGE_PLAN_STALE", typed.Message, commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, detail)
	case retrievalstorage.ReasonStorageConfirmationRequired:
		return Error(codes.FailedPrecondition, "STORAGE_CONFIRMATION_REQUIRED", typed.Message, commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, detail)
	case retrievalstorage.ReasonStorageBackupRequired:
		return Error(codes.FailedPrecondition, "STORAGE_BACKUP_REQUIRED", typed.Message, commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, detail)
	case retrievalstorage.ReasonStorageQuiescenceRequired:
		return Error(codes.FailedPrecondition, "STORAGE_QUIESCENCE_REQUIRED", typed.Message, commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, detail)
	case retrievalstorage.ReasonStorageActionUnsupported:
		return Error(codes.FailedPrecondition, "MIGRATION_REQUIRED", typed.Message, commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, detail)
	case retrievalstorage.ReasonIdempotencyConflict:
		return Error(codes.Aborted, "IDEMPOTENCY_CONFLICT", typed.Message, commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, detail)
	case retrievalstorage.ReasonOperationNotFound:
		return status.Error(codes.NotFound, "retrieval storage operation was not found")
	case retrievalstorage.ReasonOperationNotCancellable:
		return Error(codes.FailedPrecondition, "OPERATION_NOT_CANCELLABLE", typed.Message, commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, detail)
	default:
		return Error(codes.Internal, "INTERNAL", "retrieval storage request failed", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, detail)
	}
}

func digestBytes(value [32]byte) []byte {
	if value == ([32]byte{}) {
		return nil
	}
	return append([]byte(nil), value[:]...)
}

func storageActionName(action retrievalstorage.Action) string {
	switch action {
	case retrievalstorage.ActionValidate:
		return "VALIDATE"
	case retrievalstorage.ActionRebuildDerived:
		return "REBUILD_DERIVED"
	case retrievalstorage.ActionArchiveAmbiguousLegacy:
		return "ARCHIVE_AMBIGUOUS_LEGACY"
	case retrievalstorage.ActionResetAuthoritativeEmbeddings:
		return "RESET_AUTHORITATIVE_EMBEDDINGS"
	default:
		return "UNSPECIFIED"
	}
}

func Retrieval(err error, evidence *commonv1.RetrievalErrorDetail) error {
	if err == nil {
		return nil
	}
	if hasMycelErrorInfo(err) {
		return err
	}
	var typed *retrievalmodel.Error
	if !errors.As(err, &typed) {
		switch {
		case errors.Is(err, context.Canceled):
			return status.Error(codes.Canceled, "retrieval request was cancelled")
		case errors.Is(err, context.DeadlineExceeded):
			return Error(codes.DeadlineExceeded, "INFERENCE_PROVIDER_TIMEOUT", "retrieval deadline was reached", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, nil)
		}
		if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
			reason, retry, message := dependencyStatusDisposition(st.Code())
			return Error(st.Code(), reason, message, retry, nil)
		}
		return Error(codes.Internal, "INTERNAL", "retrieval execution failed", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, nil)
	}
	code, retry, message := retrievalDisposition(typed.Reason)
	reason := publicRetrievalReason(typed.Reason)
	detail := &commonv1.MycelErrorDetail{Retrieval: evidence}
	if limit := retrievalLimitDetail(typed.Reason); limit != nil {
		detail.Limit = limit
	}
	return Error(code, reason, message, retry, detail)
}

func publicRetrievalReason(reason retrievalmodel.Reason) string {
	switch reason {
	case retrievalmodel.ReasonInvalidArgument:
		return "RETRIEVAL_INPUT_PARAMETER_REQUIRED"
	case retrievalmodel.ReasonCandidateContextMismatch:
		return string(retrievalmodel.ReasonAuthorizationChanged)
	default:
		return string(reason)
	}
}

func retrievalDisposition(reason retrievalmodel.Reason) (codes.Code, commonv1.RetryDisposition, string) {
	switch reason {
	case retrievalmodel.ReasonInvalidArgument:
		return codes.InvalidArgument, commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, "retrieval request is invalid"
	case retrievalmodel.ReasonCandidateContextMismatch:
		return codes.Aborted, commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, "retrieval authorization changed"
	case retrievalmodel.ReasonSnapshotExpired:
		return codes.FailedPrecondition, commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, "retrieval snapshot has expired"
	case retrievalmodel.ReasonCursorExpired:
		return codes.FailedPrecondition, commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, "retrieval cursor has expired"
	case retrievalmodel.ReasonIndexCoverageUnavailable:
		return codes.FailedPrecondition, commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, "requested index coverage is unavailable"
	case retrievalmodel.ReasonIndexNotReady, retrievalmodel.ReasonIndexGenerationLost:
		return codes.Unavailable, commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, "compatible index state is unavailable"
	case retrievalmodel.ReasonIndexWaitTimeout:
		return codes.DeadlineExceeded, commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, "index wait deadline was reached"
	case retrievalmodel.ReasonIndexVersionIncompatible, retrievalmodel.ReasonRetrievalAccuracyUnsupported, retrievalmodel.ReasonSecurityPopulationUnsupported, retrievalmodel.ReasonEmbeddingTypeIncompatible:
		return codes.FailedPrecondition, commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, "retrieval contract is incompatible"
	case retrievalmodel.ReasonAuthorizationChanged:
		return codes.Aborted, commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, "retrieval authorization changed"
	case retrievalmodel.ReasonMissingDerivedData:
		return codes.FailedPrecondition, commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, "required derived retrieval data is missing"
	case retrievalmodel.ReasonPendingRevisionSpanLimitExceeded,
		retrievalmodel.ReasonPendingExactVectorLimitExceeded,
		retrievalmodel.ReasonAuthoritativeVectorBytesLimitExceeded,
		retrievalmodel.ReasonCoverageMemoryLimitExceeded,
		retrievalmodel.ReasonVectorFullFallbackPopulationLimitExceeded,
		retrievalmodel.ReasonVectorFullFallbackMemoryLimitExceeded,
		retrievalmodel.ReasonAuthorizedFallbackLimitExceeded,
		retrievalmodel.ReasonAuthorizedFallbackPopulationLimitExceeded,
		retrievalmodel.ReasonAuthorizedFallbackMemoryLimitExceeded,
		retrievalmodel.ReasonLexicalCatchupDocumentLimitExceeded,
		retrievalmodel.ReasonLexicalCatchupByteLimitExceeded,
		retrievalmodel.ReasonLexicalFallbackDocumentLimitExceeded,
		retrievalmodel.ReasonQueryResourceLimitExceeded:
		return codes.ResourceExhausted, commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, "retrieval resource limit was exceeded"
	case retrievalmodel.ReasonInferenceDenied:
		return codes.PermissionDenied, commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, "query inference is not authorized"
	case retrievalmodel.ReasonInferenceBudgetExhausted:
		return codes.ResourceExhausted, commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, "query inference budget is unavailable"
	case retrievalmodel.ReasonInferenceRouteIncompatible:
		return codes.FailedPrecondition, commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, "query inference route is incompatible"
	case retrievalmodel.ReasonInferenceProviderUnavailable:
		return codes.Unavailable, commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, "query inference provider is unavailable"
	case retrievalmodel.ReasonInferenceProviderRateLimited:
		return codes.ResourceExhausted, commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, "query inference provider rate limit was reached"
	case retrievalmodel.ReasonInferenceProviderTimeout:
		return codes.DeadlineExceeded, commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, "query inference provider deadline was reached"
	case retrievalmodel.ReasonInferenceProviderOutcomeAmbiguous:
		return codes.Unavailable, commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, "query inference provider outcome is ambiguous"
	case retrievalmodel.ReasonAuthoritativeStorageCorrupt:
		return codes.DataLoss, commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, "authoritative retrieval storage is corrupt"
	default:
		return codes.Internal, commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, "retrieval execution failed"
	}
}

func retrievalLimitDetail(reason retrievalmodel.Reason) *commonv1.LimitErrorDetail {
	name, unit := "", "count"
	switch reason {
	case retrievalmodel.ReasonPendingRevisionSpanLimitExceeded:
		name, unit = "maximum_pending_revision_span", "revisions"
	case retrievalmodel.ReasonPendingExactVectorLimitExceeded:
		name, unit = "maximum_pending_exact_vectors", "vectors"
	case retrievalmodel.ReasonAuthoritativeVectorBytesLimitExceeded:
		name, unit = "maximum_authoritative_vector_bytes", "bytes"
	case retrievalmodel.ReasonCoverageMemoryLimitExceeded:
		name, unit = "maximum_working_memory_bytes", "bytes"
	case retrievalmodel.ReasonVectorFullFallbackPopulationLimitExceeded, retrievalmodel.ReasonAuthorizedFallbackPopulationLimitExceeded:
		name, unit = "maximum_full_fallback_population", "entities"
	case retrievalmodel.ReasonVectorFullFallbackMemoryLimitExceeded, retrievalmodel.ReasonAuthorizedFallbackMemoryLimitExceeded:
		name, unit = "maximum_working_memory_bytes", "bytes"
	case retrievalmodel.ReasonAuthorizedFallbackLimitExceeded:
		name, unit = "maximum_authoritative_vector_bytes", "bytes"
	case retrievalmodel.ReasonLexicalCatchupDocumentLimitExceeded:
		name, unit = "maximum_query_local_lexical_documents", "documents"
	case retrievalmodel.ReasonLexicalCatchupByteLimitExceeded:
		name, unit = "maximum_lexical_source_bytes", "bytes"
	case retrievalmodel.ReasonLexicalFallbackDocumentLimitExceeded:
		name, unit = "maximum_lexical_fallback_documents", "documents"
	case retrievalmodel.ReasonQueryResourceLimitExceeded:
		name, unit = "query_execution_budget", "units"
	}
	if name == "" {
		return nil
	}
	return &commonv1.LimitErrorDetail{LimitName: name, Unit: unit}
}

func Index(err error) error {
	if err == nil {
		return nil
	}
	if hasMycelErrorInfo(err) {
		return err
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		if st.Code() == codes.NotFound {
			return status.Error(codes.NotFound, "index resource was not found")
		}
		if st.Code() == codes.AlreadyExists {
			return status.Error(codes.AlreadyExists, "index resource already exists")
		}
		reason, retry, message := indexStatusDisposition(st.Code())
		return Error(st.Code(), reason, message, retry, nil)
	}
	switch {
	case errors.Is(err, indexservice.ErrInvalidArgument), errors.Is(err, indexmodel.ErrInvalid):
		return Error(codes.InvalidArgument, "INVALID_ARGUMENT", "index request is invalid", commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, nil)
	case errors.Is(err, indexservice.ErrNotFound), errors.Is(err, indexstorage.ErrGenerationNotFound):
		return status.Error(codes.NotFound, "index resource was not found")
	case errors.Is(err, indexservice.ErrAlreadyExists):
		return status.Error(codes.AlreadyExists, "index resource already exists")
	case errors.Is(err, indexservice.ErrPreconditionChanged):
		return Error(codes.Aborted, "INDEX_VERSION_PRECONDITION_CHANGED", "index precondition changed", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, nil)
	case errors.Is(err, indexservice.ErrIdempotencyConflict):
		return Error(codes.Aborted, "IDEMPOTENCY_CONFLICT", "idempotency identity conflicts with committed content", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, nil)
	case errors.Is(err, indexservice.ErrUnsupportedIndexKind), errors.Is(err, indexservice.ErrUnsupportedAlgorithm):
		return Error(codes.FailedPrecondition, "INDEX_CONFIGURATION_UNSUPPORTED", "index configuration is unsupported", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, nil)
	case errors.Is(err, indexservice.ErrSecurityPopulationUnsupported):
		return Error(codes.FailedPrecondition, "SECURITY_POPULATION_UNSUPPORTED", "index security population is unsupported", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, nil)
	case errors.Is(err, indexservice.ErrActivationNotReady):
		return Error(codes.FailedPrecondition, "INDEX_ACTIVATION_NOT_READY", "index version is not ready for activation", commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, nil)
	case errors.Is(err, indexservice.ErrInUse):
		return Error(codes.FailedPrecondition, "USAGE_REFERENCES_EXIST", "index resource still has usage references", commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, nil)
	case errors.Is(err, indexmodel.ErrLifecycleTransition):
		return Error(codes.FailedPrecondition, "INDEX_LIFECYCLE_TRANSITION_INVALID", "index lifecycle transition is invalid", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, nil)
	case errors.Is(err, indexstorage.ErrCorruptArtifact):
		return Error(codes.DataLoss, "AUTHORITATIVE_STORAGE_CORRUPT", "index artifact is corrupt", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, nil)
	case errors.Is(err, indexstorage.ErrPublicationConflict), errors.Is(err, indexstorage.ErrPinned):
		return Error(codes.Aborted, "INDEX_GENERATION_CHANGED", "index generation changed", commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, nil)
	default:
		return Error(codes.Internal, "INTERNAL", "index operation failed", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, nil)
	}
}

func SearchProfile(err error) error {
	if err == nil {
		return nil
	}
	if hasMycelErrorInfo(err) {
		return err
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		if st.Code() == codes.NotFound {
			return status.Error(codes.NotFound, "search profile resource was not found")
		}
		return Error(st.Code(), "SEARCH_PROFILE_VERSION_INCOMPATIBLE", "search profile dependency is unavailable", commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, nil)
	}
	switch {
	case errors.Is(err, profileservice.ErrInvalidArgument), errors.Is(err, profilemodel.ErrInvalidProfile), errors.Is(err, profilemodel.ErrInvalidVersion):
		return Error(codes.InvalidArgument, "SEARCH_PROFILE_PARAMETER_INVALID", "search profile request is invalid", commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, nil)
	case errors.Is(err, profileservice.ErrNotFound):
		return status.Error(codes.NotFound, "search profile resource was not found")
	case errors.Is(err, profileservice.ErrAlreadyExists):
		return status.Error(codes.AlreadyExists, "search profile resource already exists")
	case errors.Is(err, profileservice.ErrValidationStale):
		return Error(codes.Aborted, "SEARCH_PROFILE_VALIDATION_STALE", "search profile validation evidence is stale", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, nil)
	case errors.Is(err, profileservice.ErrPreconditionChanged):
		return Error(codes.Aborted, "SEARCH_PROFILE_PRECONDITION_CHANGED", "search profile precondition changed", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, nil)
	case errors.Is(err, profileservice.ErrIdempotencyConflict):
		return Error(codes.Aborted, "IDEMPOTENCY_CONFLICT", "idempotency identity conflicts with committed content", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, nil)
	case errors.Is(err, profileservice.ErrDependencyChanged):
		return Error(codes.FailedPrecondition, "SEARCH_PROFILE_DEPENDENCY_CHANGED", "search profile dependency changed", commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, nil)
	case errors.Is(err, profileservice.ErrVersionIncompatible):
		return Error(codes.FailedPrecondition, "SEARCH_PROFILE_VERSION_INCOMPATIBLE", "search profile version is incompatible", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, nil)
	case errors.Is(err, profileservice.ErrInUse):
		return Error(codes.FailedPrecondition, "USAGE_REFERENCES_EXIST", "search profile resource still has usage references", commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, nil)
	case errors.Is(err, profilemodel.ErrInvalidLifecycleTransition):
		return Error(codes.FailedPrecondition, "SEARCH_PROFILE_LIFECYCLE_TRANSITION_INVALID", "search profile lifecycle transition is invalid", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, nil)
	default:
		return Error(codes.Internal, "INTERNAL", "search profile operation failed", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, nil)
	}
}

func indexStatusDisposition(code codes.Code) (string, commonv1.RetryDisposition, string) {
	switch code {
	case codes.InvalidArgument:
		return "INVALID_ARGUMENT", commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, "index request is invalid"
	case codes.Aborted:
		return "INDEX_VERSION_PRECONDITION_CHANGED", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, "index precondition changed"
	case codes.FailedPrecondition:
		return "INDEX_VERSION_INCOMPATIBLE", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, "index precondition is not satisfied"
	case codes.ResourceExhausted:
		return "QUERY_RESOURCE_LIMIT_EXCEEDED", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, "index resource limit was exceeded"
	case codes.DeadlineExceeded:
		return "INDEX_WAIT_TIMEOUT", commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, "index operation deadline was reached"
	case codes.Unavailable:
		return "INDEX_NOT_READY", commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, "index service is unavailable"
	case codes.DataLoss:
		return "AUTHORITATIVE_STORAGE_CORRUPT", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, "index storage is corrupt"
	default:
		return "COMPATIBILITY_MISMATCH", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, "index operation failed"
	}
}

func hasMycelErrorInfo(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.GetDomain() == ErrorInfoDomain {
			return true
		}
	}
	return false
}

func dependencyStatusDisposition(code codes.Code) (string, commonv1.RetryDisposition, string) {
	switch code {
	case codes.InvalidArgument:
		return "RETRIEVAL_INPUT_PARAMETER_REQUIRED", commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, "request is invalid"
	case codes.NotFound:
		return "INDEX_VERSION_INCOMPATIBLE", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, "required retrieval contract was not found"
	case codes.PermissionDenied, codes.Unauthenticated:
		return "INFERENCE_DENIED", commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, "request is not authorized"
	case codes.Aborted:
		return "AUTHORIZATION_CHANGED", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, "request precondition changed"
	case codes.FailedPrecondition:
		return "INDEX_VERSION_INCOMPATIBLE", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, "required contract is unavailable"
	case codes.ResourceExhausted:
		return "QUERY_RESOURCE_LIMIT_EXCEEDED", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, "request resource limit was exceeded"
	case codes.DeadlineExceeded:
		return "INFERENCE_PROVIDER_TIMEOUT", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, "request deadline was reached"
	case codes.Unavailable:
		return "INFERENCE_PROVIDER_UNAVAILABLE", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, "required service is unavailable"
	case codes.DataLoss:
		return "AUTHORITATIVE_STORAGE_CORRUPT", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, "authoritative storage is corrupt"
	default:
		return "COMPATIBILITY_MISMATCH", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, "request failed"
	}
}
