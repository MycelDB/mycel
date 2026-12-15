package faultinject

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func TestControllerDisabledByDefault(t *testing.T) {
	var controller Controller
	for _, point := range KnownPoints() {
		if err := controller.Hit(point); err != nil {
			t.Fatalf("Hit(%q) = %v, want nil", point, err)
		}
	}
	var nilController *Controller
	if err := nilController.Hit(CommitRecordSync); err != nil {
		t.Fatalf("nil controller Hit() = %v, want nil", err)
	}
}

func TestControllerTriggersRequestedOccurrenceOnce(t *testing.T) {
	var controller Controller
	injected := errors.New("injected commit sync failure")
	if err := controller.Arm(CommitRecordSync, 3, injected); err != nil {
		t.Fatalf("Arm() error = %v", err)
	}
	for occurrence := 1; occurrence <= 4; occurrence++ {
		err := controller.Hit(CommitRecordSync)
		if occurrence == 3 {
			if !errors.Is(err, injected) {
				t.Fatalf("occurrence %d error = %v, want injected", occurrence, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("occurrence %d error = %v, want nil", occurrence, err)
		}
	}
}

func TestControllerKeepsPointsIndependentAndResettable(t *testing.T) {
	var controller Controller
	appendFailure := errors.New("append")
	manifestFailure := errors.New("manifest")
	if err := controller.Arm(FamilyRecordAppend, 1, appendFailure); err != nil {
		t.Fatalf("arm append: %v", err)
	}
	if err := controller.Arm(LocalManifestPublish, 2, manifestFailure); err != nil {
		t.Fatalf("arm manifest: %v", err)
	}
	if !errors.Is(controller.Hit(FamilyRecordAppend), appendFailure) {
		t.Fatal("family append did not trigger")
	}
	if err := controller.Hit(LocalManifestPublish); err != nil {
		t.Fatalf("first manifest hit = %v, want nil", err)
	}
	controller.Reset()
	if err := controller.Hit(LocalManifestPublish); err != nil {
		t.Fatalf("manifest hit after reset = %v, want nil", err)
	}
}

func TestControllerRejectsInvalidPlans(t *testing.T) {
	var controller Controller
	injected := errors.New("injected")
	if err := controller.Arm(Point("not-registered"), 1, injected); !errors.Is(err, ErrUnknownPoint) {
		t.Fatalf("unknown point error = %v, want ErrUnknownPoint", err)
	}
	if err := controller.Arm(CommitRecordAppend, 0, injected); err == nil {
		t.Fatal("zero occurrence unexpectedly accepted")
	}
	if err := controller.Arm(CommitRecordAppend, 1, nil); err == nil {
		t.Fatal("nil error unexpectedly accepted")
	}
}

func TestControllerConcurrentHitsTriggerExactlyOnce(t *testing.T) {
	var controller Controller
	injected := errors.New("injected")
	const occurrence = 64
	if err := controller.Arm(VectorSnapshotTransfer, occurrence, injected); err != nil {
		t.Fatalf("Arm() error = %v", err)
	}

	var failures atomic.Int64
	var wait sync.WaitGroup
	for range occurrence * 2 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if errors.Is(controller.Hit(VectorSnapshotTransfer), injected) {
				failures.Add(1)
			}
		}()
	}
	wait.Wait()
	if got := failures.Load(); got != 1 {
		t.Fatalf("trigger count = %d, want 1", got)
	}
}
