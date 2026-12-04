package app

import (
	"context"
	"errors"

	indexservice "github.com/myceldb/mycel/internal/index/service"
	runtime "github.com/myceldb/mycel/internal/runtime"
)

const phase5IndexServicesModuleName = "phase5-index-catalog"

type phase5IndexServices struct {
	indexes *indexservice.Module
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
	return &phase5IndexServices{indexes: indexes}, nil
}

func (s *phase5IndexServices) Name() string { return phase5IndexServicesModuleName }

func (s *phase5IndexServices) Init(context.Context, runtime.Host) runtime.InitResult {
	if s == nil || s.indexes == nil {
		return runtime.Abort(phase5IndexServicesModuleName, "dependencies", "phase 5 index catalog service is incomplete", errors.New("index catalog manager is required"))
	}
	return runtime.OK(phase5IndexServicesModuleName)
}
