package model_test

import (
	"errors"
	"testing"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
)

func TestCandidateSetsRequireIdenticalSnapshotAndSecurityBindings(t *testing.T) {
	binding := retrievalmodel.CandidateBinding{
		DataRevision:   7,
		IdentityDomain: retrievalmodel.IdentityDomainEmbedding,
		Security: retrievalmodel.SecurityBinding{
			PrincipalID: "principal", AuthorizationRevision: "auth-1",
			SecurityPopulationID: "population", SecurityPopulationVersionID: "population-version",
			MembershipPolicyFingerprint: "fingerprint", Class: indexmodel.SecurityPopulationHomogeneous,
		},
	}
	left, err := retrievalmodel.NewCandidateSet(binding, []retrievalmodel.CandidateID{"b", "a", "a"})
	if err != nil {
		t.Fatal(err)
	}
	right, err := retrievalmodel.NewCandidateSet(binding, []retrievalmodel.CandidateID{"b", "c"})
	if err != nil {
		t.Fatal(err)
	}
	intersection, err := retrievalmodel.CandidateIntersect(left, right)
	if err != nil {
		t.Fatal(err)
	}
	if got := candidateValues(intersection); len(got) != 1 || got[0] != "b" {
		t.Fatalf("intersection=%v", got)
	}
	union, err := retrievalmodel.CandidateUnion(left, right)
	if err != nil {
		t.Fatal(err)
	}
	if got := candidateValues(union); len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != "c" {
		t.Fatalf("union=%v", got)
	}

	changed := binding
	changed.Security.AuthorizationRevision = "auth-2"
	other, err := retrievalmodel.NewCandidateSet(changed, []retrievalmodel.CandidateID{"a"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = retrievalmodel.CandidateUnion(left, other)
	var retrievalErr *retrievalmodel.Error
	if !errors.As(err, &retrievalErr) || retrievalErr.Reason != retrievalmodel.ReasonCandidateContextMismatch {
		t.Fatalf("error=%v", err)
	}
}

func candidateValues(set retrievalmodel.CandidateSet) []string {
	iterator := set.Iterator()
	var out []string
	for value, ok := iterator.Next(); ok; value, ok = iterator.Next() {
		out = append(out, string(value))
	}
	return out
}
