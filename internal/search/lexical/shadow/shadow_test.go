package shadow

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	lexicalranking "github.com/myceldb/mycel/internal/search/lexical/ranking"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

type fakeEvaluator struct {
	binding lexicaltarget.Binding
	stats   lexicaltarget.Statistics
	results map[string]lexicalranking.SearchResponse
	err     error
}

func (f fakeEvaluator) Search(request lexicalranking.SearchRequest) (lexicalranking.SearchResponse, error) {
	if f.err != nil {
		return lexicalranking.SearchResponse{}, f.err
	}
	return f.results[request.Expression.Term], nil
}
func (f fakeEvaluator) Statistics() lexicaltarget.Statistics { return f.stats }
func (f fakeEvaluator) Binding() lexicaltarget.Binding       { return f.binding }

func TestCompareProducesBoundedRedactedReport(t *testing.T) {
	binding := shadowBinding()
	stats := lexicaltarget.Statistics{Binding: binding, LiveDocuments: 1}
	response := lexicalranking.SearchResponse{Results: []lexicalranking.Result{{DocumentID: "00000000-0000-4000-8000-000000000081", Score: 1.25, MatchedTerms: []string{"secret-term"}, MatchedFields: []string{"11111111-1111-4111-8111-111111111111"}}}}
	evaluator := fakeEvaluator{binding: binding, stats: stats, results: map[string]lexicalranking.SearchResponse{"secret-term": response}}
	query := Query{ID: "Q-001", Request: lexicalranking.SearchRequest{Expression: lexicalranking.Term("secret-term"), EligibleDocumentIDs: []string{"00000000-0000-4000-8000-000000000081"}}, TargetAnalyzerEvidenceDigest: strings.Repeat("a", 64), ReferenceAnalyzerEvidenceDigest: strings.Repeat("a", 64)}
	report, err := Compare(context.Background(), evaluator, evaluator, []Query{query}, Options{FirstGenerationDigest: strings.Repeat("b", 64), RebuiltGenerationDigest: strings.Repeat("b", 64)})
	if err != nil || !report.Passed || report.QueriesChecked != 1 {
		t.Fatalf("report=%+v err=%v", report, err)
	}
	payload, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(payload), "secret-term") || strings.Contains(string(payload), "/tmp/") {
		t.Fatalf("report leaked query or local path: %s", payload)
	}
}

func TestCompareStopsOnFirstMismatch(t *testing.T) {
	binding := shadowBinding()
	stats := lexicaltarget.Statistics{Binding: binding, LiveDocuments: 1}
	left := fakeEvaluator{binding: binding, stats: stats, results: map[string]lexicalranking.SearchResponse{"graph": {Results: []lexicalranking.Result{{DocumentID: "00000000-0000-4000-8000-000000000081", Score: 1}}}}}
	right := fakeEvaluator{binding: binding, stats: stats, results: map[string]lexicalranking.SearchResponse{"graph": {Results: []lexicalranking.Result{{DocumentID: "00000000-0000-4000-8000-000000000081", Score: 2}}}}}
	queries := []Query{{ID: "Q-001", Request: lexicalranking.SearchRequest{Expression: lexicalranking.Term("graph"), EligibleDocumentIDs: []string{"00000000-0000-4000-8000-000000000081"}}, TargetAnalyzerEvidenceDigest: strings.Repeat("a", 64), ReferenceAnalyzerEvidenceDigest: strings.Repeat("a", 64)}, {ID: "Q-002", Request: lexicalranking.SearchRequest{Expression: lexicalranking.Term("graph"), EligibleDocumentIDs: []string{"00000000-0000-4000-8000-000000000081"}}, TargetAnalyzerEvidenceDigest: strings.Repeat("a", 64), ReferenceAnalyzerEvidenceDigest: strings.Repeat("a", 64)}}
	report, err := Compare(context.Background(), left, right, queries, Options{FirstGenerationDigest: strings.Repeat("b", 64), RebuiltGenerationDigest: strings.Repeat("b", 64)})
	if !errors.Is(err, ErrMismatch) || report.FailureCode != "SCORE_MISMATCH" || report.QueriesChecked != 1 || len(report.Queries) != 1 {
		t.Fatalf("report=%+v err=%v", report, err)
	}
}

func TestCompareDoesNotReturnEvaluatorErrorDetails(t *testing.T) {
	binding := shadowBinding()
	stats := lexicaltarget.Statistics{Binding: binding}
	failing := fakeEvaluator{binding: binding, stats: stats, err: errors.New("secret query text")}
	reference := fakeEvaluator{binding: binding, stats: stats, results: map[string]lexicalranking.SearchResponse{}}
	query := Query{ID: "Q-001", Request: lexicalranking.SearchRequest{Expression: lexicalranking.Term("graph"), EligibleDocumentIDs: []string{"00000000-0000-4000-8000-000000000081"}}, TargetAnalyzerEvidenceDigest: strings.Repeat("a", 64), ReferenceAnalyzerEvidenceDigest: strings.Repeat("a", 64)}
	_, err := Compare(context.Background(), failing, reference, []Query{query}, Options{FirstGenerationDigest: strings.Repeat("b", 64), RebuiltGenerationDigest: strings.Repeat("b", 64)})
	if !errors.Is(err, ErrTargetEvaluation) || strings.Contains(err.Error(), "secret") {
		t.Fatalf("sanitized evaluation error = %v", err)
	}
}

func TestCompareStopsOnCancellation(t *testing.T) {
	binding := shadowBinding()
	evaluator := fakeEvaluator{binding: binding, stats: lexicaltarget.Statistics{Binding: binding}, results: map[string]lexicalranking.SearchResponse{}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := Compare(ctx, evaluator, evaluator, []Query{{ID: "Q-001", Request: lexicalranking.SearchRequest{Expression: lexicalranking.Term("graph"), EligibleDocumentIDs: []string{}}, TargetAnalyzerEvidenceDigest: strings.Repeat("a", 64), ReferenceAnalyzerEvidenceDigest: strings.Repeat("a", 64)}}, Options{FirstGenerationDigest: strings.Repeat("b", 64), RebuiltGenerationDigest: strings.Repeat("b", 64)})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation error = %v", err)
	}
}

func shadowBinding() lexicaltarget.Binding {
	return lexicaltarget.Binding{IndexStructuralFingerprint: strings.Repeat("1", 64), DocumentPlanFingerprint: strings.Repeat("2", 64), DomainID: "00000000-0000-4000-8000-000000000010", SecurityPopulationID: "00000000-0000-4000-8000-000000000110", SecurityPopulationVersionID: "00000000-0000-4000-8000-000000000111", MembershipPolicyFingerprint: strings.Repeat("3", 64), SourceRevision: 9}
}
