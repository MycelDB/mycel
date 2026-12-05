package app

import (
	"context"
	"errors"
	"path/filepath"

	indexservice "github.com/myceldb/mycel/internal/index/service"
	indexstorage "github.com/myceldb/mycel/internal/index/storage"
	maintenancescheduler "github.com/myceldb/mycel/internal/maintenance/scheduler"
	"github.com/myceldb/mycel/internal/projection"
	runtime "github.com/myceldb/mycel/internal/runtime"
)

const phase5IndexServicesModuleName = "phase5-index-catalog"

type storageMaintenanceTarget interface {
	SetStorageMaintenanceScheduler(*maintenancescheduler.Scheduler)
}

type phase5IndexServices struct {
	indexes           *indexservice.Module
	storage           *indexstorage.Store
	maintenance       *maintenancescheduler.Scheduler
	maintenanceTarget storageMaintenanceTarget
}

func newPhase5IndexServices(authority indexservice.Authority, embeddingTypes indexservice.EmbeddingTypeReader, populations indexservice.PrincipalPopulationSource) (*phase5IndexServices, error) {
	contracts, err := indexservice.NewCatalogVectorContractResolver(authority, embeddingTypes)
	if err != nil {
		return nil, err
	}
	populationClassifier, err := indexservice.NewPrincipalPopulationClassifier(populations)
	if err != nil {
		return nil, err
	}
	indexes, err := indexservice.New(authority, contracts, populationClassifier, nil, nil)
	if err != nil {
		return nil, err
	}
	target, _ := authority.(storageMaintenanceTarget)
	return &phase5IndexServices{indexes: indexes, maintenanceTarget: target}, nil
}

func (s *phase5IndexServices) Name() string { return phase5IndexServicesModuleName }

func (s *phase5IndexServices) ArtifactManifests(ctx context.Context) ([]projection.ArtifactManifest, error) {
	if s == nil || s.storage == nil {
		return nil, errors.New("phase 5 index storage is unavailable")
	}
	manifests, err := s.storage.ActiveManifests(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]projection.ArtifactManifest, 0, len(manifests))
	for _, manifest := range manifests {
		out = append(out, manifest.ArtifactManifest())
	}
	return out, nil
}

func (s *phase5IndexServices) Init(ctx context.Context, host runtime.Host) runtime.InitResult {
	if s == nil || s.indexes == nil {
		return runtime.Abort(phase5IndexServicesModuleName, "dependencies", "phase 5 index catalog service is incomplete", errors.New("index catalog manager is required"))
	}
	storage, err := indexstorage.Open(ctx, filepath.Join(host.DataDir(), "index", "flat"))
	if err != nil {
		return runtime.Abort(phase5IndexServicesModuleName, "storage", "failed to open Phase 5 Flat index storage", err)
	}
	maintenance, err := maintenancescheduler.New(maintenancescheduler.Config{
		MaximumConcurrent: 4, MaximumPerDomain: 1, MaximumCPUUnits: 4,
		MaximumMemoryBytes: 512 << 20, MaximumIOBytes: 1 << 30,
	})
	if err != nil {
		return runtime.Abort(phase5IndexServicesModuleName, "scheduler", "failed to configure storage maintenance scheduler", err)
	}
	s.storage = storage
	s.maintenance = maintenance
	if s.maintenanceTarget != nil {
		s.maintenanceTarget.SetStorageMaintenanceScheduler(maintenance)
	}
	return runtime.OK(phase5IndexServicesModuleName)
}
