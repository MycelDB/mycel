package service

import (
	"context"

	dependency "github.com/myceldb/mycel/internal/derived/dependency"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
)

func (m *Module) ReloadAfterSnapshot(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stores = map[domainStoreKey]*graphstorage.LocalStore{}
	m.dependencies = map[domainStoreKey]*dependency.Graph{}
	m.overlays = map[string]*overlay{}
	return nil
}
