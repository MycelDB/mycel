package model_test

import (
	"errors"
	"testing"
	"time"

	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
)

func TestCoverageBudgetsUseAcceptedDefaultsAndCallerLowering(t *testing.T) {
	defaults, err := retrievalmodel.ResolveCoverageBudget(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if defaults.MaximumPendingRevisionSpan != 10_000 || defaults.MaximumPendingExactVectors != 50_000 || defaults.MaximumFullFallbackPopulation != 100_000 || defaults.MaximumAuthoritativeVectorBytes != 512<<20 || defaults.MaximumWorkingMemoryBytes != 128<<20 || defaults.MaximumWait != 2*time.Second || defaults.MaximumQueryLocalLexicalDocuments != 10_000 || defaults.MaximumLexicalSourceBytes != 64<<20 || defaults.MaximumLexicalFallbackDocuments != 50_000 {
		t.Fatalf("defaults=%+v", defaults)
	}
	server, err := retrievalmodel.ResolveCoverageBudget(nil, &retrievalmodel.CoverageBudget{MaximumPendingExactVectors: 20})
	if err != nil || server.MaximumPendingExactVectors != 20 || server.MaximumWait != defaults.MaximumWait {
		t.Fatalf("server=%+v err=%v", server, err)
	}
	lowered, err := retrievalmodel.ResolveCoverageBudget(&retrievalmodel.CoverageBudget{MaximumPendingExactVectors: 10, MaximumWait: time.Second, MaximumQueryLocalLexicalDocuments: 500, MaximumLexicalSourceBytes: 1 << 20, MaximumLexicalFallbackDocuments: 1_000}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if lowered.MaximumPendingExactVectors != 10 || lowered.MaximumWait != time.Second || lowered.MaximumPendingRevisionSpan != defaults.MaximumPendingRevisionSpan || lowered.MaximumQueryLocalLexicalDocuments != 500 || lowered.MaximumLexicalSourceBytes != 1<<20 || lowered.MaximumLexicalFallbackDocuments != 1_000 {
		t.Fatalf("lowered=%+v", lowered)
	}
	_, err = retrievalmodel.ResolveCoverageBudget(&retrievalmodel.CoverageBudget{MaximumPendingExactVectors: defaults.MaximumPendingExactVectors + 1}, nil)
	if err == nil {
		t.Fatal("expected caller ceiling rejection")
	}
	_, err = retrievalmodel.ResolveCoverageBudget(&retrievalmodel.CoverageBudget{MaximumLexicalSourceBytes: defaults.MaximumLexicalSourceBytes + 1}, nil)
	if err == nil {
		t.Fatal("expected lexical caller ceiling rejection")
	}
}

func TestPolicyKeepsCoverageAccuracyAndPartialResultsIndependent(t *testing.T) {
	policy, _, err := (retrievalmodel.RetrievalPolicy{
		Freshness:      retrievalmodel.FreshnessAllowStale,
		Coverage:       retrievalmodel.CoverageIndexOnly,
		Accuracy:       retrievalmodel.AccuracyAuto,
		PartialResults: retrievalmodel.PartialResultsAllow,
	}).Resolve(nil)
	if err != nil {
		t.Fatal(err)
	}
	if policy.Freshness != retrievalmodel.FreshnessAllowStale || policy.Coverage != retrievalmodel.CoverageIndexOnly || policy.Accuracy != retrievalmodel.AccuracyAuto || policy.PartialResults != retrievalmodel.PartialResultsAllow {
		t.Fatalf("policy=%+v", policy)
	}
	approximate, _, err := (retrievalmodel.RetrievalPolicy{Accuracy: retrievalmodel.AccuracyApproximate}).Resolve(nil)
	if err != nil || approximate.Accuracy != retrievalmodel.AccuracyApproximate {
		t.Fatalf("approximate=%+v error=%v", approximate, err)
	}
	_, _, err = (retrievalmodel.RetrievalPolicy{Accuracy: retrievalmodel.AccuracyPolicy("UNSUPPORTED")}).Resolve(nil)
	var retrievalErr *retrievalmodel.Error
	if !errors.As(err, &retrievalErr) || retrievalErr.Reason != retrievalmodel.ReasonInvalidArgument {
		t.Fatalf("error=%v", err)
	}
}
