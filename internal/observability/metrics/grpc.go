package metrics

import (
	"context"
	"strings"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (m *Phase13) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		started := time.Now()
		response, err := handler(ctx, request)
		m.observeRPC(info.FullMethod, time.Since(started), err)
		return response, err
	}
}

func (m *Phase13) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(server any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		started := time.Now()
		err := handler(server, stream)
		m.observeRPC(info.FullMethod, time.Since(started), err)
		return err
	}
}

func (m *Phase13) observeRPC(fullMethod string, elapsed time.Duration, err error) {
	subsystem, operation := classifyRPC(fullMethod)
	labels := map[string]string{"subsystem": subsystem, "operation": operation}
	_ = m.registry.Observe(RequestDurationSecondsMetric, labels, elapsed.Seconds())
	labels["outcome"] = classifyOutcome(status.Code(err))
	_ = m.registry.Add(RequestsTotalMetric, labels, 1)
	m.observeCoverageFailure(err)
	m.observeRetrievalBudgetFailure(err)
}

func (m *Phase13) observeCoverageFailure(err error) {
	reason := structuredErrorReason(err)
	coverageReason := ""
	switch {
	case reason == "MISSING_DERIVED_DATA" || reason == "INDEX_GENERATION_LOST":
		coverageReason = "missing_generation"
	case reason == "INDEX_COVERAGE_UNAVAILABLE" || reason == "INDEX_NOT_READY" || reason == "INDEX_WAIT_TIMEOUT":
		coverageReason = "stale_generation"
	case reason == "SNAPSHOT_EXPIRED" || reason == "CURSOR_EXPIRED":
		coverageReason = "retention_expired"
	case strings.Contains(reason, "FALLBACK"):
		coverageReason = "fallback_rejected"
	case reason == "INFERENCE_BUDGET_EXHAUSTED" || reason == "QUERY_RESOURCE_LIMIT_EXCEEDED" || strings.Contains(reason, "MEMORY_LIMIT_EXCEEDED") || strings.Contains(reason, "SPAN_LIMIT_EXCEEDED") || strings.Contains(reason, "VECTOR_LIMIT_EXCEEDED") || strings.Contains(reason, "BYTE_LIMIT_EXCEEDED") || strings.Contains(reason, "BYTES_LIMIT_EXCEEDED"):
		coverageReason = "budget_exhausted"
	case reason == "AUTHORIZATION_CHANGED" || reason == "SECURITY_POPULATION_UNSUPPORTED" || reason == "INFERENCE_DENIED":
		coverageReason = "security_fence"
	}
	if coverageReason != "" {
		_ = m.registry.Add(RetrievalCoverageFailuresMetric, map[string]string{"reason": coverageReason, "policy": "unknown"}, 1)
	}
}

func (m *Phase13) observeRetrievalBudgetFailure(err error) {
	reason := structuredErrorReason(err)
	kind := ""
	switch {
	case reason == "QUERY_RESOURCE_LIMIT_EXCEEDED" || reason == "PENDING_REVISION_SPAN_LIMIT_EXCEEDED":
		kind = "unknown"
	case reason == "PENDING_EXACT_VECTOR_LIMIT_EXCEEDED":
		kind = "vectors"
	case strings.Contains(reason, "MEMORY_LIMIT_EXCEEDED"):
		kind = "retained_memory"
	case strings.Contains(reason, "LEXICAL") && strings.Contains(reason, "DOCUMENT_LIMIT_EXCEEDED"):
		kind = "lexical_documents"
	case strings.Contains(reason, "POPULATION_LIMIT_EXCEEDED"):
		kind = "candidates"
	case strings.Contains(reason, "VECTOR_BYTES") || strings.Contains(reason, "AUTHORITATIVE_VECTOR_BYTES"):
		kind = "vector_bytes"
	case strings.Contains(reason, "LEXICAL") && strings.Contains(reason, "BYTE_LIMIT_EXCEEDED"):
		kind = "lexical_bytes"
	case strings.Contains(reason, "TERM_EXPANSION"):
		kind = "term_expansions"
	case strings.Contains(reason, "POSTINGS"):
		kind = "postings"
	}
	if kind != "" {
		m.ObserveRetrievalBudget(kind, "exhausted")
	}
}

func structuredErrorReason(err error) string {
	if err == nil {
		return ""
	}
	statusValue, ok := status.FromError(err)
	if !ok {
		return ""
	}
	for _, detail := range statusValue.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			return strings.TrimSpace(info.Reason)
		}
	}
	return ""
}

func classifyRPC(fullMethod string) (string, string) {
	service, method := splitRPCMethod(fullMethod)
	lowerService := strings.ToLower(service)
	subsystem := "daemon"
	switch {
	case strings.Contains(lowerService, "inference"):
		subsystem = "inference"
	case strings.Contains(lowerService, "retrievalstorage") || strings.Contains(lowerService, "backup") || strings.Contains(lowerService, "blob") || strings.Contains(lowerService, "importexport"):
		subsystem = "storage"
	case strings.Contains(lowerService, "retrieval") || strings.Contains(lowerService, "searchprofile"):
		subsystem = "retrieval"
	case strings.Contains(lowerService, "query"):
		subsystem = "query"
	case strings.Contains(lowerService, "lexical") || strings.Contains(lowerService, "analyzer"):
		subsystem = "lexical"
	case strings.Contains(lowerService, "index"):
		subsystem = "index"
	case strings.Contains(lowerService, "embedding") || strings.Contains(lowerService, "deriveddata"):
		subsystem = "embedding"
	case strings.Contains(lowerService, "graph") || strings.Contains(lowerService, "schema") || strings.Contains(lowerService, "domain"):
		subsystem = "graph"
	}

	lowerMethod := strings.ToLower(method)
	operation := "execute"
	switch {
	case strings.Contains(lowerMethod, "explain"):
		operation = "explain"
	case strings.Contains(lowerMethod, "validate") || strings.Contains(lowerMethod, "verify") || strings.Contains(lowerMethod, "check"):
		operation = "validate"
	case strings.Contains(lowerMethod, "compact"):
		operation = "compact"
	case strings.Contains(lowerMethod, "inspect"):
		operation = "inspect"
	case strings.Contains(lowerMethod, "generate"):
		operation = "generate"
	case strings.Contains(lowerMethod, "reconcile"):
		operation = "reconcile"
	case strings.Contains(lowerMethod, "cancel"):
		operation = "cancel"
	case strings.Contains(lowerMethod, "build") || strings.Contains(lowerMethod, "rebuild"):
		operation = "build"
	case strings.HasPrefix(lowerMethod, "get"), strings.HasPrefix(lowerMethod, "list"), strings.HasPrefix(lowerMethod, "watch"), strings.HasPrefix(lowerMethod, "read"), strings.HasPrefix(lowerMethod, "resolve"):
		operation = "read"
	case strings.HasPrefix(lowerMethod, "create"), strings.HasPrefix(lowerMethod, "update"), strings.HasPrefix(lowerMethod, "delete"), strings.HasPrefix(lowerMethod, "set"), strings.HasPrefix(lowerMethod, "publish"), strings.HasPrefix(lowerMethod, "commit"), strings.HasPrefix(lowerMethod, "begin"), strings.HasPrefix(lowerMethod, "apply"), strings.HasPrefix(lowerMethod, "plan"), strings.HasPrefix(lowerMethod, "restore"):
		operation = "write"
	}
	return subsystem, operation
}

func splitRPCMethod(fullMethod string) (service string, method string) {
	trimmed := strings.TrimPrefix(fullMethod, "/")
	separator := strings.LastIndexByte(trimmed, '/')
	if separator < 0 {
		return trimmed, ""
	}
	return trimmed[:separator], trimmed[separator+1:]
}

func classifyOutcome(code codes.Code) string {
	switch code {
	case codes.OK:
		return "succeeded"
	case codes.Canceled:
		return "cancelled"
	case codes.Unavailable, codes.DeadlineExceeded:
		return "unavailable"
	case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.PermissionDenied, codes.Unauthenticated, codes.ResourceExhausted, codes.FailedPrecondition, codes.OutOfRange, codes.Unimplemented:
		return "rejected"
	case codes.Aborted:
		return "partial"
	default:
		return "failed"
	}
}
