package admin

import (
	"testing"

	domaininference "github.com/myceldb/mycel/internal/inference/model"
)

func TestInferenceAttemptToProtoSeparatesProviderAndReservationOutcome(t *testing.T) {
	providerFailure := domaininference.InferenceAttempt{
		State:       domaininference.InferenceAttemptFailed,
		UsageMode:   domaininference.WorkloadInteractive,
		ErrorReason: "reservation_exceeded",
		SanitizedEvidence: map[string]string{
			"outcome_class": "connector_error",
		},
	}
	mapped := inferenceAttemptToProto(providerFailure)
	if mapped.GetErrorReason() != "connector_error" || mapped.GetSanitizedEvidence()["outcome_class"] != "connector_error" || mapped.GetSanitizedEvidence()["reservation_classification"] != "reservation_exceeded" {
		t.Fatalf("mapped provider failure = %+v", mapped)
	}
	if _, ok := providerFailure.SanitizedEvidence["reservation_classification"]; ok {
		t.Fatal("response projection mutated authoritative attempt evidence")
	}

	providerSuccess := domaininference.InferenceAttempt{
		State:       domaininference.InferenceAttemptFailed,
		UsageMode:   domaininference.WorkloadInteractive,
		ErrorReason: "reservation_exceeded",
		SanitizedEvidence: map[string]string{
			"outcome_class": "succeeded",
		},
	}
	mapped = inferenceAttemptToProto(providerSuccess)
	if mapped.GetErrorReason() != "reservation_exceeded" || mapped.GetSanitizedEvidence()["outcome_class"] != "succeeded" || mapped.GetSanitizedEvidence()["reservation_classification"] != "reservation_exceeded" {
		t.Fatalf("mapped provider success over reservation = %+v", mapped)
	}
}
