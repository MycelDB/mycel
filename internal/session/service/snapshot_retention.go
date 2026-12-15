package service

import (
	"context"
	"time"

	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

// OldestActiveReadRevision returns the oldest live read-only snapshot for one
// consistency domain. Expired leases do not pin graph MVCC retention.
func (m *Module) OldestActiveReadRevision(ctx context.Context, spaceID, domainID string) (int64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	now := time.Now().UTC()
	m.mu.Lock()
	defer m.mu.Unlock()
	var oldest int64
	for _, tx := range m.transactions {
		if tx.SpaceID != spaceID || tx.DomainID != domainID || tx.Mode != sessionmodel.TransactionModeReadOnly || tx.State != sessionmodel.TransactionStateActive {
			continue
		}
		if !tx.ExpiresAt.IsZero() && !now.Before(tx.ExpiresAt) {
			continue
		}
		if tx.BaseRevision <= 0 {
			continue
		}
		if oldest == 0 || tx.BaseRevision < oldest {
			oldest = tx.BaseRevision
		}
	}
	return oldest, oldest > 0, nil
}
