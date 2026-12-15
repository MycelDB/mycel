package service

import (
	"context"
	"errors"
	"testing"
	"time"

	maintenancescheduler "github.com/myceldb/mycel/internal/maintenance/scheduler"
)

func TestEmbeddingVectorCompactionUsesSharedMaintenanceAdmission(t *testing.T) {
	scheduler, err := maintenancescheduler.New(maintenancescheduler.Config{
		MaximumConcurrent: 1, MaximumPerDomain: 1, MaximumCPUUnits: 1,
		MaximumMemoryBytes: 64 << 20, MaximumIOBytes: 256 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	permit, err := scheduler.Acquire(context.Background(), maintenancescheduler.Request{
		Class: maintenancescheduler.WorkIndexBuild, SpaceID: "space", DomainID: "domain",
		CPUUnits: 1, MemoryBytes: 1, IOBytes: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer permit.Release()
	module := NewModule()
	module.SetStorageMaintenanceScheduler(scheduler)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := module.CompactEmbeddingVectors(ctx, "space", "domain"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CompactEmbeddingVectors() error = %v", err)
	}
}
