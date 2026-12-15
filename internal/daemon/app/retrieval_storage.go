package app

import (
	"context"
	"fmt"
	"path/filepath"

	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	retrievalstorage "github.com/myceldb/mycel/internal/retrieval/storage"
	lexicalservice "github.com/myceldb/mycel/internal/search/lexical/service"
)

type retrievalStorageRevisionGraph interface {
	IndexBuildCurrentRevision(context.Context, string, string) (uint64, error)
	ValidateEmbeddingVectors(context.Context, string, string) (graphstorage.EmbeddingVectorIntegrityResult, error)
}

type retrievalStorageRevisionSource struct {
	graph retrievalStorageRevisionGraph
}

func (s retrievalStorageRevisionSource) CurrentRevision(ctx context.Context, scope retrievalstorage.Scope) (uint64, error) {
	return s.graph.IndexBuildCurrentRevision(ctx, scope.SpaceID, scope.DomainID)
}

func (s retrievalStorageRevisionSource) ValidateAuthoritativeVectors(ctx context.Context, scope retrievalstorage.Scope) error {
	_, err := s.graph.ValidateEmbeddingVectors(ctx, scope.SpaceID, scope.DomainID)
	return err
}

type retrievalStorageDerivedRebuilder struct {
	lexical   *lexicalservice.Module
	revisions asyncLexicalDomainRevisionReader
	graph     asyncLexicalGraphReader
}

func (r retrievalStorageDerivedRebuilder) RebuildDerived(ctx context.Context, scope retrievalstorage.Scope, item retrievalstorage.InventoryItem, _ uint64) error {
	if item.Kind != retrievalstorage.ItemKindLexicalGeneration {
		return fmt.Errorf("retrieval storage derived item kind %d has no qualified owner", item.Kind)
	}
	rebuilt, err := rebuildAsyncLexicalFromGraphSnapshot(ctx, r.lexical, r.revisions, r.graph, graphchange.Scope{SpaceID: scope.SpaceID, DomainID: scope.DomainID})
	if err != nil {
		return err
	}
	if !rebuilt {
		return fmt.Errorf("retrieval storage lexical rebuild owner is unavailable")
	}
	return nil
}

func initializeRetrievalStorage(dataDir string, graph any, lexical *lexicalservice.Module) (*retrievalstorage.Service, error) {
	revisionGraph, ok := graph.(retrievalStorageRevisionGraph)
	if !ok {
		return nil, fmt.Errorf("retrieval storage revision dependency is unavailable")
	}
	revisions, revisionsOK := graph.(asyncLexicalDomainRevisionReader)
	graphReader, graphReaderOK := graph.(asyncLexicalGraphReader)
	if lexical == nil || !revisionsOK || !graphReaderOK {
		return nil, fmt.Errorf("retrieval storage derived rebuild dependency is unavailable")
	}
	inspector, err := retrievalstorage.NewFileInspector(dataDir, retrievalStorageRevisionSource{graph: revisionGraph})
	if err != nil {
		return nil, fmt.Errorf("initialize retrieval storage inspector: %w", err)
	}
	stateStore, err := retrievalstorage.NewFileStateStore(filepath.Join(dataDir, "control", "retrieval-storage-operations.json"))
	if err != nil {
		return nil, fmt.Errorf("initialize retrieval storage operation state: %w", err)
	}
	executor := retrievalstorage.NewSafeExecutor(retrievalStorageDerivedRebuilder{lexical: lexical, revisions: revisions, graph: graphReader})
	service, err := retrievalstorage.NewService(retrievalstorage.ServiceOptions{Inspector: inspector, Executor: executor, StateStore: stateStore})
	if err != nil {
		return nil, fmt.Errorf("initialize retrieval storage service: %w", err)
	}
	return service, nil
}
