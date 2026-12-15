package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSchedulerEnforcesIndependentBudgetsAndReleases(t *testing.T) {
	scheduler, err := New(Config{MaximumConcurrent: 2, MaximumPerDomain: 1, MaximumCPUUnits: 4, MaximumMemoryBytes: 1024, MaximumIOBytes: 2048})
	if err != nil {
		t.Fatal(err)
	}
	first := Request{Class: WorkIndexBuild, SpaceID: "space", DomainID: "domain-a", CPUUnits: 2, MemoryBytes: 512, IOBytes: 1024}
	permit, err := scheduler.Acquire(context.Background(), first)
	if err != nil {
		t.Fatal(err)
	}
	usage := scheduler.Snapshot()
	if usage.Concurrent != 1 || usage.CPUUnits != 2 || usage.MemoryBytes != 512 || usage.IOBytes != 1024 || usage.ByClass[WorkIndexBuild] != 1 {
		t.Fatalf("usage = %#v", usage)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := scheduler.Acquire(ctx, Request{Class: WorkIndexValidation, SpaceID: "space", DomainID: "domain-a", CPUUnits: 1, MemoryBytes: 1, IOBytes: 1}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("same-domain Acquire() error = %v", err)
	}
	second, err := scheduler.Acquire(context.Background(), Request{Class: WorkIndexCatchUp, SpaceID: "space", DomainID: "domain-b", CPUUnits: 2, MemoryBytes: 512, IOBytes: 1024})
	if err != nil {
		t.Fatal(err)
	}
	blocked, blockedCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer blockedCancel()
	if _, err := scheduler.Acquire(blocked, Request{Class: WorkIndexMerge, SpaceID: "space", DomainID: "domain-c", CPUUnits: 1, MemoryBytes: 1, IOBytes: 1}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("global Acquire() error = %v", err)
	}
	permit.Release()
	permit.Release()
	third, err := scheduler.Acquire(context.Background(), Request{Class: WorkIndexValidation, SpaceID: "space", DomainID: "domain-a", CPUUnits: 1, MemoryBytes: 1, IOBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	third.Release()
	second.Release()
	usage = scheduler.Snapshot()
	if usage.Concurrent != 0 || usage.CPUUnits != 0 || usage.MemoryBytes != 0 || usage.IOBytes != 0 || len(usage.ByDomain) != 0 || len(usage.ByClass) != 0 {
		t.Fatalf("released usage = %#v", usage)
	}
}

func TestSchedulerRejectsOversizedAndUnknownWork(t *testing.T) {
	scheduler, err := New(Config{MaximumConcurrent: 1, MaximumPerDomain: 1, MaximumCPUUnits: 1, MaximumMemoryBytes: 10, MaximumIOBytes: 10})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := scheduler.Acquire(context.Background(), Request{Class: WorkIndexBuild, SpaceID: "s", DomainID: "d", CPUUnits: 2, MemoryBytes: 1, IOBytes: 1}); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("oversized Acquire() error = %v", err)
	}
	if _, err := scheduler.Acquire(context.Background(), Request{Class: "PROVIDER_CALL", SpaceID: "s", DomainID: "d", CPUUnits: 1, MemoryBytes: 1, IOBytes: 1}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("unknown work Acquire() error = %v", err)
	}
}
