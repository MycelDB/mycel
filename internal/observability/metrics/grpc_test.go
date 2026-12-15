package metrics

import (
	"context"
	"errors"
	"strings"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestClassifyRPCUsesOnlyBoundedSubsystemAndOperationClasses(t *testing.T) {
	tests := []struct {
		method               string
		subsystem, operation string
	}{
		{"/mycel.client.v1.RetrievalService/ExecuteRetrieval", "retrieval", "execute"},
		{"/mycel.client.v1.QueryService/ExplainQuery", "query", "explain"},
		{"/mycel.admin.v1.AdminRetrievalStorageService/InspectRetrievalStorage", "storage", "inspect"},
		{"/mycel.admin.v1.AdminIndexService/RebuildIndex", "index", "build"},
		{"/mycel.admin.v1.AdminInferenceAttemptService/ListInferenceAttempts", "inference", "read"},
		{"/mycel.client.v1.GraphService/CommitTransaction", "graph", "write"},
		{"/mycel.client.v1.EmbeddingService/GetEmbeddingSet", "embedding", "read"},
		{"/mycel.admin.v1.AdminAnalyzerService/ValidateAnalyzer", "lexical", "validate"},
		{"/mycel.common.v1.AuthService/Login", "daemon", "execute"},
	}
	for _, test := range tests {
		t.Run(test.method, func(t *testing.T) {
			subsystem, operation := classifyRPC(test.method)
			if subsystem != test.subsystem || operation != test.operation {
				t.Fatalf("classifyRPC() = (%q, %q), want (%q, %q)", subsystem, operation, test.subsystem, test.operation)
			}
		})
	}
}

func TestClassifyOutcomeIsBounded(t *testing.T) {
	tests := map[codes.Code]string{
		codes.OK: "succeeded", codes.Canceled: "cancelled", codes.Unavailable: "unavailable",
		codes.InvalidArgument: "rejected", codes.Aborted: "partial", codes.Internal: "failed",
	}
	for code, want := range tests {
		if got := classifyOutcome(code); got != want {
			t.Fatalf("classifyOutcome(%s) = %q, want %q", code, got, want)
		}
	}
}

func TestUnaryServerInterceptorRecordsSuccessAndRejectionWithoutMethodLabels(t *testing.T) {
	metrics := NewPhase13()
	interceptor := metrics.UnaryServerInterceptor()
	info := &grpc.UnaryServerInfo{FullMethod: "/mycel.client.v1.RetrievalService/ExecuteRetrieval"}
	if _, err := interceptor(context.Background(), struct{}{}, info, func(context.Context, any) (any, error) {
		return struct{}{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := interceptor(context.Background(), struct{}{}, info, func(context.Context, any) (any, error) {
		return nil, status.Error(codes.PermissionDenied, "sensitive request-specific explanation")
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("interceptor error = %v", err)
	}
	output := string(metrics.Registry().Gather())
	for _, want := range []string{
		"mycel_requests_total{subsystem=\"retrieval\",operation=\"execute\",outcome=\"succeeded\"} 1",
		"mycel_requests_total{subsystem=\"retrieval\",operation=\"execute\",outcome=\"rejected\"} 1",
		"mycel_request_duration_seconds_count{subsystem=\"retrieval\",operation=\"execute\"} 2",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("metrics missing %q:\n%s", want, output)
		}
	}
	for _, forbidden := range []string{"ExecuteRetrieval", "sensitive request-specific explanation"} {
		if strings.Contains(output, forbidden) {
			t.Fatalf("metrics leaked %q:\n%s", forbidden, output)
		}
	}
}

func TestUnaryServerInterceptorClassifiesStructuredCoverageFailures(t *testing.T) {
	metrics := NewPhase13()
	interceptor := metrics.UnaryServerInterceptor()
	info := &grpc.UnaryServerInfo{FullMethod: "/mycel.client.v1.QueryService/ExecuteQuery"}
	structured, err := status.New(codes.ResourceExhausted, "bounded retrieval fallback rejected").WithDetails(&errdetails.ErrorInfo{Reason: "AUTHORIZED_FALLBACK_MEMORY_LIMIT_EXCEEDED", Domain: "myceldb.io"})
	if err != nil {
		t.Fatal(err)
	}
	_, got := interceptor(context.Background(), struct{}{}, info, func(context.Context, any) (any, error) {
		return nil, structured.Err()
	})
	if status.Code(got) != codes.ResourceExhausted {
		t.Fatalf("error = %v", got)
	}
	output := string(metrics.Registry().Gather())
	for _, want := range []string{
		"mycel_retrieval_coverage_failures_total{reason=\"fallback_rejected\",policy=\"unknown\"} 1",
		"mycel_retrieval_budget_outcomes_total{kind=\"retained_memory\",outcome=\"exhausted\"} 1",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("metrics missing %q: %s", want, output)
		}
	}
	if strings.Contains(output, "AUTHORIZED_FALLBACK_MEMORY_LIMIT_EXCEEDED") || strings.Contains(output, "bounded retrieval fallback rejected") {
		t.Fatalf("metrics leaked structured error contents: %s", output)
	}
}

func TestStreamServerInterceptorPreservesHandlerError(t *testing.T) {
	metrics := NewPhase13()
	interceptor := metrics.StreamServerInterceptor()
	want := errors.New("stream failed")
	err := interceptor(nil, nil, &grpc.StreamServerInfo{FullMethod: "/mycel.client.v1.GraphChangeService/WatchGraphChanges"}, func(any, grpc.ServerStream) error {
		return want
	})
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
	output := string(metrics.Registry().Gather())
	if !strings.Contains(output, "mycel_requests_total{subsystem=\"graph\",operation=\"read\",outcome=\"failed\"} 1") {
		t.Fatalf("metrics = %s", output)
	}
}
