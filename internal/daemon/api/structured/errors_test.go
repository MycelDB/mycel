package structured

import (
	"errors"
	"testing"

	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRetrievalErrorUsesStableTypedDetailsWithoutCauseText(t *testing.T) {
	err := Retrieval(retrievalmodel.NewError(retrievalmodel.ReasonInferenceProviderOutcomeAmbiguous, "invoke", "sanitized", errors.New("provider body secret")), &commonv1.RetrievalErrorDetail{IndexId: "index-1"})
	st := status.Convert(err)
	if st.Code() != codes.Unavailable || st.Message() != "query inference provider outcome is ambiguous" {
		t.Fatalf("status=%v", st)
	}
	if contains(st.Message(), "provider body") || contains(st.Message(), "secret") {
		t.Fatalf("status leaked cause: %q", st.Message())
	}
	var info *errdetails.ErrorInfo
	var detail *commonv1.MycelErrorDetail
	for _, item := range st.Details() {
		switch typed := item.(type) {
		case *errdetails.ErrorInfo:
			info = typed
		case *commonv1.MycelErrorDetail:
			detail = typed
		}
	}
	if info == nil || info.GetDomain() != ErrorInfoDomain || info.GetReason() != string(retrievalmodel.ReasonInferenceProviderOutcomeAmbiguous) {
		t.Fatalf("error info=%+v", info)
	}
	if detail == nil || detail.GetRetryDisposition() != commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY || detail.GetRetrieval().GetIndexId() != "index-1" {
		t.Fatalf("mycel detail=%+v", detail)
	}
}

func TestMissingDerivedRetrievalDataUsesStablePublicReason(t *testing.T) {
	err := Retrieval(retrievalmodel.NewError(retrievalmodel.ReasonMissingDerivedData, "lexical acquisition", "sanitized", errors.New("source path and value must not escape")), nil)
	st := status.Convert(err)
	if st.Code() != codes.FailedPrecondition || st.Message() != "required derived retrieval data is missing" {
		t.Fatalf("status=%v", st)
	}
	for _, item := range st.Details() {
		if info, ok := item.(*errdetails.ErrorInfo); ok {
			if info.GetReason() != string(retrievalmodel.ReasonMissingDerivedData) {
				t.Fatalf("reason=%s", info.GetReason())
			}
			return
		}
	}
	t.Fatal("missing ErrorInfo")
}

func TestRetrievalLimitErrorCarriesBoundedLimitIdentity(t *testing.T) {
	cases := []struct {
		reason retrievalmodel.Reason
		name   string
		unit   string
	}{
		{retrievalmodel.ReasonCoverageMemoryLimitExceeded, "maximum_working_memory_bytes", "bytes"},
		{retrievalmodel.ReasonLexicalCatchupDocumentLimitExceeded, "maximum_query_local_lexical_documents", "documents"},
		{retrievalmodel.ReasonLexicalCatchupByteLimitExceeded, "maximum_lexical_source_bytes", "bytes"},
		{retrievalmodel.ReasonLexicalFallbackDocumentLimitExceeded, "maximum_lexical_fallback_documents", "documents"},
		{retrievalmodel.ReasonAuthorizedFallbackPopulationLimitExceeded, "maximum_full_fallback_population", "entities"},
	}
	for _, test := range cases {
		t.Run(string(test.reason), func(t *testing.T) {
			err := Retrieval(retrievalmodel.NewError(test.reason, "coverage", "bounded", nil), nil)
			st := status.Convert(err)
			if st.Code() != codes.ResourceExhausted {
				t.Fatalf("code=%s", st.Code())
			}
			for _, item := range st.Details() {
				if detail, ok := item.(*commonv1.MycelErrorDetail); ok {
					if detail.GetLimit().GetLimitName() != test.name || detail.GetLimit().GetUnit() != test.unit {
						t.Fatalf("limit detail=%+v", detail.GetLimit())
					}
					return
				}
			}
			t.Fatal("missing MycelErrorDetail")
		})
	}
}

func contains(value, fragment string) bool {
	for index := 0; index+len(fragment) <= len(value); index++ {
		if value[index:index+len(fragment)] == fragment {
			return true
		}
	}
	return false
}
