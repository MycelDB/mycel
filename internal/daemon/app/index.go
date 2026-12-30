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
	spaceservice "github.com/myceldb/mycel/internal/space/service"
	storedomains "github.com/myceldb/mycel/internal/space/storage/domains"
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
	buildSource       indexservice.BuildSource
	projectionControl indexservice.ProjectionControl
	activationReady   *indexservice.ProjectionActivationReadiness
	buildScopes       indexservice.BuildScopeLister
	worker            *indexservice.BuildWorker
}

type indexBuildScopeLister struct {
	spaces *spaceservice.Module
}

func (l indexBuildScopeLister) ListIndexBuildScopes(ctx context.Context) ([]indexservice.Scope, error) {
	spaces, err := l.spaces.ListSpaces(ctx, false)
	if err != nil {
		return nil, err
	}
	out := make([]indexservice.Scope, 0)
	for _, space := range spaces {
		domains, err := l.spaces.ListDomains(ctx, space.SpaceID.String(), true)
		if err != nil {
			return nil, err
		}
		for _, domain := range domains {
			out = append(out, indexservice.Scope{SpaceID: space.SpaceID.String(), DomainID: domain.ID.String()})
		}
	}
	return out, nil
}

// IndexBuildScopeExists verifies an omitted scope against authoritative space
// and domain records instead of treating one incomplete discovery pass as deletion.
func (l indexBuildScopeLister) IndexBuildScopeExists(ctx context.Context, scope indexservice.Scope) (bool, error) {
	space, err := l.spaces.GetSpace(ctx, scope.SpaceID)
	if errors.Is(err, spaceservice.ErrSpaceNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	domain, err := l.spaces.GetDomain(ctx, scope.DomainID)
	if errors.Is(err, storedomains.ErrDomainNotFound) || errors.Is(err, spaceservice.ErrSpaceNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return domain.SpaceID == space.SpaceID, nil
}

func newPhase5IndexServices(authority indexservice.Authority, embeddingTypes indexservice.EmbeddingTypeReader, populations indexservice.PrincipalPopulationSource, scopes indexservice.BuildScopeLister) (*phase5IndexServices, error) {
	contracts, err := indexservice.NewCatalogContractResolver(authority, embeddingTypes)
	if err != nil {
		return nil, err
	}
	populationClassifier, err := indexservice.NewPrincipalPopulationClassifier(populations)
	if err != nil {
		return nil, err
	}
	buildSource, sourceOK := authority.(indexservice.BuildSource)
	projectionControl, controlOK := authority.(indexservice.ProjectionControl)
	if !sourceOK || !controlOK || scopes == nil {
		return nil, errors.New("phase 5 index build authority and scope lister are required")
	}
	readiness := indexservice.NewProjectionActivationReadiness(buildSource, projectionControl)
	indexes, err := indexservice.New(authority, contracts, populationClassifier, readiness, nil)
	if err != nil {
		return nil, err
	}
	target, _ := authority.(storageMaintenanceTarget)
	return &phase5IndexServices{indexes: indexes, maintenanceTarget: target, buildSource: buildSource, projectionControl: projectionControl, activationReady: readiness, buildScopes: scopes}, nil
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
	s.activationReady.SetScheduler(maintenance)
	if s.maintenanceTarget != nil {
		s.maintenanceTarget.SetStorageMaintenanceScheduler(maintenance)
	}
	s.worker = indexservice.NewBuildWorker(indexservice.BuildWorkerConfig{Enabled: true}, s.indexes, s.buildSource, s.projectionControl, s.buildScopes, storage, maintenance)
	if result := s.worker.Init(ctx, host); !result.OK {
		return result
	}
	return runtime.OK(phase5IndexServicesModuleName)
}

func (s *phase5IndexServices) Start(ctx context.Context) error {
	if s == nil || s.worker == nil {
		return errors.New("phase 5 index build worker is unavailable")
	}
	return s.worker.Start(ctx)
}

func (s *phase5IndexServices) Stop(ctx context.Context) error {
	if s == nil || s.worker == nil {
		return nil
	}
	return s.worker.Stop(ctx)
}

func (s *phase5IndexServices) ReloadAfterSnapshot(context.Context) error {
	if s != nil && s.worker != nil {
		s.worker.Wake()
	}
	return nil
}

func (s *phase5IndexServices) Status(ctx context.Context) runtime.ServiceStatus {
	if s == nil || s.worker == nil {
		return runtime.ServiceStatus{Name: phase5IndexServicesModuleName, State: "unavailable"}
	}
	status := s.worker.Status(ctx)
	status.Name = phase5IndexServicesModuleName
	return status
}
