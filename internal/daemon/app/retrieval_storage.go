package app

import (
	"context"
	"fmt"
	"path/filepath"

	retrievalstorage "github.com/myceldb/mycel/internal/retrieval/storage"
)

type retrievalStorageRevisionGraph interface {
	IndexBuildCurrentRevision(context.Context, string, string) (uint64, error)
}

type retrievalStorageRevisionSource struct {
	graph retrievalStorageRevisionGraph
}

func (s retrievalStorageRevisionSource) CurrentRevision(ctx context.Context, scope retrievalstorage.Scope) (uint64, error) {
	return s.graph.IndexBuildCurrentRevision(ctx, scope.SpaceID, scope.DomainID)
}

func initializeRetrievalStorage(dataDir string, graph any) (*retrievalstorage.Service, error) {
	revisionGraph, ok := graph.(retrievalStorageRevisionGraph)
	if !ok {
		return nil, fmt.Errorf("retrieval storage revision dependency is unavailable")
	}
	inspector, err := retrievalstorage.NewFileInspector(dataDir, retrievalStorageRevisionSource{graph: revisionGraph})
	if err != nil {
		return nil, fmt.Errorf("initialize retrieval storage inspector: %w", err)
	}
	stateStore, err := retrievalstorage.NewFileStateStore(filepath.Join(dataDir, "control", "retrieval-storage-operations.json"))
	if err != nil {
		return nil, fmt.Errorf("initialize retrieval storage operation state: %w", err)
	}
	service, err := retrievalstorage.NewService(retrievalstorage.ServiceOptions{Inspector: inspector, StateStore: stateStore})
	if err != nil {
		return nil, fmt.Errorf("initialize retrieval storage service: %w", err)
	}
	return service, nil
}
