package client

import (
	"context"
	"errors"
	"math"

	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	queryengine "github.com/myceldb/mycel/internal/query/engine"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
	queryphysical "github.com/myceldb/mycel/internal/query/physical"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *QueryService) explainStatement(ctx context.Context, planning queryengine.PlanningContext, statement querylogical.Statement, preserveGQLBindingCompatibility bool) (*clientv1.QueryDiagnostics, error) {
	if s.queryEngine == nil {
		return nil, status.Error(codes.Internal, "query engine is not configured")
	}
	diagnostics, err := s.queryEngine.Explain(ctx, planning, statement)
	if err == nil {
		return protoQueryDiagnostics(diagnostics), nil
	}
	var queryErr *querylogical.QueryError
	if !errors.As(err, &queryErr) {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if queryErr.Code == querylogical.ErrorUnsupportedPlan {
		return rejectedPhysicalExplainDiagnostics(queryErr.Message, queryErr.RequiredIndex), nil
	}
	if preserveGQLBindingCompatibility && queryErr.Operation == "bind query" {
		return protoQueryDiagnostics(gqlBindingCompatibilityDiagnostics(queryErr)), nil
	}
	switch queryErr.Code {
	case querylogical.ErrorInvalidQuery, querylogical.ErrorUnavailableAccessPath, querylogical.ErrorResourceExhausted:
		return rejectedPhysicalExplainDiagnostics(queryErr.Message, queryErr.RequiredIndex), nil
	case querylogical.ErrorCanceled:
		return nil, status.Error(codes.Canceled, queryErr.Error())
	default:
		return nil, status.Error(codes.Internal, queryErr.Error())
	}
}

func rejectedPhysicalExplainDiagnostics(reason string, requiredIndex string) *clientv1.QueryDiagnostics {
	return protoQueryDiagnostics(querylogical.Diagnostics{
		Plan:           "Rejected",
		PlanKind:       "rejected",
		Planner:        queryengine.PlannerName,
		PlannerVersion: queryengine.PlannerVersion,
		ExplainOnly:    true,
		RejectedReason: reason,
		RequiredIndex:  requiredIndex,
	})
}

func gqlBindingCompatibilityDiagnostics(err *querylogical.QueryError) querylogical.Diagnostics {
	return querylogical.Diagnostics{
		Plan: "CompatibilityValidation", PlanKind: "validation_compatibility",
		Planner: queryengine.PlannerName, PlannerVersion: queryengine.PlannerVersion,
		ExplainOnly: true, FallbackMode: "compatibility_validation", RejectedReason: err.Error(),
	}
}

func gqlScriptCompatibilityDiagnostics() *clientv1.QueryDiagnostics {
	return protoQueryDiagnostics(querylogical.Diagnostics{
		Plan: "GQLScriptSequence", PlanKind: "gql_script",
		Planner: queryengine.PlannerName, PlannerVersion: queryengine.PlannerVersion,
		ExplainOnly: true, FallbackMode: "script_sequence",
	})
}

func protoQueryDiagnostics(diagnostics querylogical.Diagnostics) *clientv1.QueryDiagnostics {
	planKind := diagnostics.PlanKind
	switch planKind {
	case string(queryphysical.FamilyBoundedFullScan):
		planKind = "fallback"
	}
	preconditions := make([]*clientv1.QueryExecutionPrecondition, 0, len(diagnostics.ExecutionPreconditions))
	for _, precondition := range diagnostics.ExecutionPreconditions {
		preconditions = append(preconditions, &clientv1.QueryExecutionPrecondition{Code: precondition.Code, Description: precondition.Description, Satisfied: precondition.Satisfied})
	}
	resourceEvidence := make([]*clientv1.QueryResourceLimitEvidence, 0, len(diagnostics.ResourceLimitEvidence))
	for _, evidence := range diagnostics.ResourceLimitEvidence {
		item := &clientv1.QueryResourceLimitEvidence{
			Resource: queryResourceKindToProto(evidence.Resource), EffectiveLimit: evidence.EffectiveLimit, Used: evidence.Used,
			Exhausted: evidence.Exhausted, ExhaustionReason: queryResourceReasonToProto(evidence.ExhaustionReason),
		}
		if evidence.HasCallerLimit {
			caller := evidence.CallerLimit
			item.CallerLimit = &caller
		}
		resourceEvidence = append(resourceEvidence, item)
	}
	cacheStatistics := &clientv1.QueryPlanCacheStatistics{
		Hits: diagnostics.PlanCacheStatistics.Hits, Misses: diagnostics.PlanCacheStatistics.Misses,
		Evictions: diagnostics.PlanCacheStatistics.Evictions, Entries: diagnostics.PlanCacheStatistics.Entries,
		RetainedBytes: diagnostics.PlanCacheStatistics.RetainedBytes,
	}
	return &clientv1.QueryDiagnostics{
		Plan:                            diagnostics.Plan,
		Indexes:                         append([]string(nil), diagnostics.Indexes...),
		FullScan:                        diagnostics.FullScan,
		IndexEntriesScanned:             diagnosticInt32(diagnostics.IndexEntriesScanned),
		NodesLoaded:                     diagnosticInt32(diagnostics.NodesLoaded),
		EdgesLoaded:                     diagnosticInt32(diagnostics.EdgesLoaded),
		RowsReturned:                    diagnosticInt32(diagnostics.RowsReturned),
		NextCursorKind:                  diagnostics.NextCursorKind,
		RejectedReason:                  diagnostics.RejectedReason,
		RequiredIndex:                   diagnostics.RequiredIndex,
		RootCount:                       diagnosticInt32(diagnostics.RootCount),
		Truncated:                       diagnostics.Truncated,
		TruncationReason:                diagnostics.TruncationReason,
		RootScanMillis:                  diagnostics.RootScanMillis,
		ExpansionMillis:                 diagnostics.ExpansionMillis,
		AdjacencyScanCalls:              diagnosticInt32(diagnostics.AdjacencyScanCalls),
		NodeReadCalls:                   diagnosticInt32(diagnostics.NodeReadCalls),
		Planner:                         diagnostics.Planner,
		PlannerVersion:                  diagnostics.PlannerVersion,
		GqlRetrievalExtensionVersion:    diagnostics.GQLRetrievalExtensionVersion,
		PlannerResourcePolicyVersion:    diagnostics.PlannerResourcePolicyVersion,
		ResourceLimitEvidence:           resourceEvidence,
		ExecutionPreconditions:          preconditions,
		ExecutableInSelectedTransaction: diagnostics.ExecutableInSelectedTransaction,
		PlanCacheStatistics:             cacheStatistics,
		PlanKind:                        planKind,
		PushedPredicates:                append([]string(nil), diagnostics.PushedPredicates...),
		ResidualPredicates:              append([]string(nil), diagnostics.ResidualPredicates...),
		RowsScanned:                     diagnosticInt32(diagnostics.RowsScanned),
		RowsProduced:                    diagnosticInt32(diagnostics.RowsProduced),
		CandidateCount:                  diagnosticInt32(diagnostics.CandidateCount),
		ExplainOnly:                     diagnostics.ExplainOnly,
		PlanningMillis:                  diagnostics.PlanningMillis,
		ExecutionMillis:                 diagnostics.ExecutionMillis,
		ShapingMillis:                   diagnostics.ShapingMillis,
		FallbackMode:                    diagnostics.FallbackMode,
		Operators:                       append([]string(nil), diagnostics.Operators...),
		ResolvedSearchProfileId:         diagnostics.ResolvedSearchProfileID,
		ResolvedSearchProfileVersionId:  diagnostics.ResolvedSearchProfileVersionID,
		ResolvedSearchProfileStructuralFingerprint: opaqueDigest(diagnostics.ResolvedSearchProfileFingerprint),
	}
}

func queryResourceKindToProto(value string) clientv1.QueryResourceKind {
	switch value {
	case "retrieval_paths":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_RETRIEVAL_PATHS
	case "term_expansions":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_TERM_EXPANSIONS
	case "postings_or_index_entries":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_POSTINGS_OR_INDEX_ENTRIES
	case "candidates":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_CANDIDATES
	case "vectors":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_VECTORS
	case "graph_start_nodes":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_GRAPH_START_NODES
	case "nodes":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_NODES
	case "edges":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_EDGES
	case "adjacency_calls":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_ADJACENCY_CALLS
	case "intermediate_rows":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_INTERMEDIATE_ROWS
	case "output_rows":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_OUTPUT_ROWS
	case "retained_memory_bytes":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_RETAINED_MEMORY_BYTES
	case "parallel_workers":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_PARALLEL_WORKERS
	case "traversal_depth":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_TRAVERSAL_DEPTH
	case "deadline_millis":
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_DEADLINE_MILLIS
	default:
		return clientv1.QueryResourceKind_QUERY_RESOURCE_KIND_UNSPECIFIED
	}
}

func queryResourceReasonToProto(value string) clientv1.QueryResourceExhaustionReason {
	switch value {
	case "RETRIEVAL_PATH_LIMIT_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_RETRIEVAL_PATH_LIMIT_EXCEEDED
	case "TERM_EXPANSION_LIMIT_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_TERM_EXPANSION_LIMIT_EXCEEDED
	case "POSTINGS_OR_INDEX_ENTRY_LIMIT_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_POSTINGS_OR_INDEX_ENTRY_LIMIT_EXCEEDED
	case "CANDIDATE_LIMIT_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_CANDIDATE_LIMIT_EXCEEDED
	case "VECTOR_LIMIT_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_VECTOR_LIMIT_EXCEEDED
	case "GRAPH_START_LIMIT_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_GRAPH_START_LIMIT_EXCEEDED
	case "NODE_LIMIT_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_NODE_LIMIT_EXCEEDED
	case "EDGE_LIMIT_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_EDGE_LIMIT_EXCEEDED
	case "ADJACENCY_CALL_LIMIT_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_ADJACENCY_CALL_LIMIT_EXCEEDED
	case "INTERMEDIATE_ROW_LIMIT_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_INTERMEDIATE_ROW_LIMIT_EXCEEDED
	case "OUTPUT_ROW_LIMIT_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_OUTPUT_ROW_LIMIT_EXCEEDED
	case "RETAINED_MEMORY_LIMIT_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_RETAINED_MEMORY_LIMIT_EXCEEDED
	case "PARALLEL_WORKER_LIMIT_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_PARALLEL_WORKER_LIMIT_EXCEEDED
	case "TRAVERSAL_DEPTH_LIMIT_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_TRAVERSAL_DEPTH_LIMIT_EXCEEDED
	case "DEADLINE_EXCEEDED":
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_DEADLINE_EXCEEDED
	default:
		return clientv1.QueryResourceExhaustionReason_QUERY_RESOURCE_EXHAUSTION_REASON_UNSPECIFIED
	}
}

func diagnosticInt32(value int64) int32 {
	if value > math.MaxInt32 {
		return math.MaxInt32
	}
	if value < math.MinInt32 {
		return math.MinInt32
	}
	return int32(value)
}
