package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	inference "github.com/myceldb/mycel/internal/inference/model"
)

func TestInferenceAttemptReconcilerFinalizesExpiredAttempts(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedAttemptFixture(t, defaultManagedAttemptLimits())
	input := managedAttemptInput(fixture, uuid.NewString(), uuid.NewString(), 20)
	reserved, _, err := fixture.module.AdmitInferenceAttempt(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	now := reserved.ReservedUntil.Add(time.Millisecond)
	reconciler := NewInferenceAttemptReconciler(InferenceAttemptReconcilerConfig{Enabled: true, BatchSize: 10, Now: func() time.Time { return now }}, fixture.module)
	count, err := reconciler.RunOnce(ctx)
	if err != nil || count != 1 {
		t.Fatalf("RunOnce() count=%d err=%v", count, err)
	}
	stored, err := fixture.module.GetInferenceAttempt(ctx, fixture.scope, reserved.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.State != inference.InferenceAttemptFailed || stored.ErrorReason != "provider_not_started" || !stored.UsageKnown || !stored.OutcomeKnown || !stored.ProviderDurationKnown {
		t.Fatalf("reconciled attempt=%+v", stored)
	}
	count, err = reconciler.RunOnce(ctx)
	if err != nil || count != 0 {
		t.Fatalf("idempotent RunOnce() count=%d err=%v", count, err)
	}
}
