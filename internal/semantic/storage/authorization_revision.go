package semantic

import (
	"context"
	"fmt"
)

func (m *globalManager) AuthorizationRevision(ctx context.Context) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.authorization.Revision == 0 {
		return 1, nil
	}
	return m.authorization.Revision, nil
}

func (m *globalManager) AdvanceAuthorizationRevision(ctx context.Context) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	current := m.authorization.Revision
	if current == 0 {
		current = 1
	}
	if current == ^uint64(0) {
		return 0, fmt.Errorf("global semantic authorization revision exhausted")
	}
	m.authorization.Revision = current + 1
	if err := m.persistLocked(m.path(authorizationRevisionFileName), m.authorization); err != nil {
		m.authorization.Revision = current
		return 0, err
	}
	return m.authorization.Revision, nil
}

func (m *globalManager) RestoreAuthorizationRevision(ctx context.Context, revision uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if revision == 0 {
		revision = 1
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	previous := m.authorization
	m.authorization.Revision = revision
	if err := m.persistLocked(m.path(authorizationRevisionFileName), m.authorization); err != nil {
		m.authorization = previous
		return err
	}
	return nil
}

func (m *spaceManager) AuthorizationRevision(ctx context.Context) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.authorization.Revision == 0 {
		return 1, nil
	}
	return m.authorization.Revision, nil
}

func (m *spaceManager) AdvanceAuthorizationRevision(ctx context.Context) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	current := m.authorization.Revision
	if current == 0 {
		current = 1
	}
	if current == ^uint64(0) {
		return 0, fmt.Errorf("space semantic authorization revision exhausted")
	}
	m.authorization.Revision = current + 1
	if err := m.persist(m.path(authorizationRevisionFileName), m.authorization); err != nil {
		m.authorization.Revision = current
		return 0, err
	}
	return m.authorization.Revision, nil
}

func (m *spaceManager) RestoreAuthorizationRevision(ctx context.Context, revision uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if revision == 0 {
		revision = 1
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	previous := m.authorization
	m.authorization.Revision = revision
	if err := m.persist(m.path(authorizationRevisionFileName), m.authorization); err != nil {
		m.authorization = previous
		return err
	}
	return nil
}
