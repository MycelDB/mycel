package model

import "fmt"

type Reason string

const (
	ReasonInvalidArgument                           Reason = "INVALID_ARGUMENT"
	ReasonCandidateContextMismatch                  Reason = "CANDIDATE_CONTEXT_MISMATCH"
	ReasonRetrievalAccuracyUnsupported              Reason = "RETRIEVAL_ACCURACY_UNSUPPORTED"
	ReasonIndexCoverageUnavailable                  Reason = "INDEX_COVERAGE_UNAVAILABLE"
	ReasonIndexNotReady                             Reason = "INDEX_NOT_READY"
	ReasonIndexVersionIncompatible                  Reason = "INDEX_VERSION_INCOMPATIBLE"
	ReasonIndexGenerationLost                       Reason = "INDEX_GENERATION_LOST"
	ReasonIndexWaitTimeout                          Reason = "INDEX_WAIT_TIMEOUT"
	ReasonSnapshotExpired                           Reason = "SNAPSHOT_EXPIRED"
	ReasonCursorExpired                             Reason = "CURSOR_EXPIRED"
	ReasonSecurityPopulationUnsupported             Reason = "SECURITY_POPULATION_UNSUPPORTED"
	ReasonAuthorizationChanged                      Reason = "AUTHORIZATION_CHANGED"
	ReasonMissingDerivedData                        Reason = "MISSING_DERIVED_DATA"
	ReasonPendingRevisionSpanLimitExceeded          Reason = "PENDING_REVISION_SPAN_LIMIT_EXCEEDED"
	ReasonPendingExactVectorLimitExceeded           Reason = "PENDING_EXACT_VECTOR_LIMIT_EXCEEDED"
	ReasonAuthoritativeVectorBytesLimitExceeded     Reason = "AUTHORITATIVE_VECTOR_BYTES_LIMIT_EXCEEDED"
	ReasonCoverageMemoryLimitExceeded               Reason = "COVERAGE_MEMORY_LIMIT_EXCEEDED"
	ReasonVectorFullFallbackPopulationLimitExceeded Reason = "VECTOR_FULL_FALLBACK_POPULATION_LIMIT_EXCEEDED"
	ReasonVectorFullFallbackMemoryLimitExceeded     Reason = "VECTOR_FULL_FALLBACK_MEMORY_LIMIT_EXCEEDED"
	ReasonAuthorizedFallbackLimitExceeded           Reason = "AUTHORIZED_FALLBACK_LIMIT_EXCEEDED"
	ReasonAuthorizedFallbackPopulationLimitExceeded Reason = "AUTHORIZED_FALLBACK_POPULATION_LIMIT_EXCEEDED"
	ReasonAuthorizedFallbackMemoryLimitExceeded     Reason = "AUTHORIZED_FALLBACK_MEMORY_LIMIT_EXCEEDED"
	ReasonLexicalCatchupDocumentLimitExceeded       Reason = "LEXICAL_CATCHUP_DOCUMENT_LIMIT_EXCEEDED"
	ReasonLexicalCatchupByteLimitExceeded           Reason = "LEXICAL_CATCHUP_BYTE_LIMIT_EXCEEDED"
	ReasonLexicalFallbackDocumentLimitExceeded      Reason = "LEXICAL_FALLBACK_DOCUMENT_LIMIT_EXCEEDED"
	ReasonQueryResourceLimitExceeded                Reason = "QUERY_RESOURCE_LIMIT_EXCEEDED"
	ReasonEmbeddingTypeIncompatible                 Reason = "EMBEDDING_TYPE_INCOMPATIBLE"
	ReasonInferenceDenied                           Reason = "INFERENCE_DENIED"
	ReasonInferenceBudgetExhausted                  Reason = "INFERENCE_BUDGET_EXHAUSTED"
	ReasonInferenceRouteIncompatible                Reason = "INFERENCE_ROUTE_INCOMPATIBLE"
	ReasonInferenceProviderUnavailable              Reason = "INFERENCE_PROVIDER_UNAVAILABLE"
	ReasonInferenceProviderRateLimited              Reason = "INFERENCE_PROVIDER_RATE_LIMITED"
	ReasonInferenceProviderTimeout                  Reason = "INFERENCE_PROVIDER_TIMEOUT"
	ReasonInferenceProviderOutcomeAmbiguous         Reason = "INFERENCE_PROVIDER_OUTCOME_AMBIGUOUS"
	ReasonAuthoritativeStorageCorrupt               Reason = "AUTHORITATIVE_STORAGE_CORRUPT"
)

type Error struct {
	Reason    Reason
	Operation string
	Message   string
	Err       error
}

func NewError(reason Reason, operation, message string, err error) *Error {
	return &Error{Reason: reason, Operation: operation, Message: message, Err: err}
}

func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Operation == "" {
		return fmt.Sprintf("%s: %s", e.Reason, e.Message)
	}
	return fmt.Sprintf("%s: %s: %s", e.Reason, e.Operation, e.Message)
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}
