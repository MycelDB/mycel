package cutover

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestNormalizeEquivalenceReportRequiresCompleteExactEvidence(t *testing.T) {
	versionID := uuid.NewString()
	report, digest, err := NormalizeEquivalenceReport(EquivalenceReport{
		Version: EquivalenceReportVersion, Qualified: true, ComparedQueries: 100, CompleteIndexVersionIDs: []string{versionID},
		Scopes: []EquivalenceScope{{IndexVersionID: versionID, SpaceID: "space", DomainID: uuid.NewString(), Revision: 8}}, CompletedAt: time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil || digest == "" || report.CompleteIndexVersionIDs[0] != versionID {
		t.Fatalf("report=%+v digest=%q err=%v", report, digest, err)
	}
	report.MismatchCount = 1
	if _, _, err := NormalizeEquivalenceReport(report); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("mismatch report error=%v", err)
	}
}

func TestOperatorMailboxRoundTripUsesPrivateBoundedDocuments(t *testing.T) {
	mailbox, err := NewOperatorMailbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	versionID := uuid.NewString()
	request := OperatorRequest{
		Version: OperatorProtocolVersion, RequestID: uuid.NewString(), Action: OperatorActionPromote, ExpectedRevision: 1,
		Equivalence: &EquivalenceReport{Version: EquivalenceReportVersion, Qualified: true, ComparedQueries: 10, CompleteIndexVersionIDs: []string{versionID}, Scopes: []EquivalenceScope{{IndexVersionID: versionID, SpaceID: "space", DomainID: uuid.NewString(), Revision: 2}}, CompletedAt: time.Now().UTC().Format(time.RFC3339Nano)},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result := make(chan OperatorResponse, 1)
	errs := make(chan error, 1)
	go func() {
		response, err := mailbox.Submit(ctx, request)
		result <- response
		errs <- err
	}()
	var pending OperatorRequest
	for {
		pending, _, err = mailbox.Pending()
		if err == nil && pending.RequestID != "" {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	state := State{Authority: AuthorityNative, Revision: 2, QualificationDigest: "digest", CompleteIndexVersionIDs: []string{versionID}, LegacyWritesEnabled: false}
	if err := mailbox.Respond(OperatorResponse{RequestID: pending.RequestID, Succeeded: true, State: state}); err != nil {
		t.Fatal(err)
	}
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	if response := <-result; !response.Succeeded || response.State.Revision != 2 {
		t.Fatalf("response=%+v", response)
	}
}
