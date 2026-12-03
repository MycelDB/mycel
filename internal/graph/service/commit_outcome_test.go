package service

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	domaingraph "github.com/myceldb/mycel/internal/graph/model"
)

func TestCommitOutcomeReadsColdStoreWithoutDeliveryOrCreation(t *testing.T) {
	ctx := context.Background()
	m, dir := newTestGraphModuleWithDataDir(t, ctx)
	space, domain, principal := uuid.NewString(), uuid.NewString(), uuid.NewString()
	tx := idempotencyGraphTx(space, domain, principal, 0, "pending-delivery")
	if _, err := m.UpsertNode(ctx, tx, domaingraph.NodeInput{NodeID: uuid.NewString(), Content: "pending"}); err != nil {
		t.Fatal(err)
	}
	commit, err := m.CommitTransactionGraph(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}
	closeGraphModuleStores(t, m)

	lookup := CommitOutcomeLookup{PrincipalID: principal, SpaceID: space, DomainID: domain, IdempotencyKey: tx.IdempotencyKey, TransactionID: tx.ID}
	restarted := NewModule()
	initTestGraphModuleAtDataDir(t, ctx, restarted, dir)
	sinkCalls := 0
	restarted.SetChangeSink(graphchange.SinkFunc(func(context.Context, graphchange.CommittedEvent) error {
		sinkCalls++
		return nil
	}))
	storePath := restarted.domainStorePath(domainStoreKey{SpaceID: space, DomainID: domain})
	segment := filepath.Join(storePath, "segments", "txns-000001.kseg")
	before, err := os.ReadFile(segment)
	if err != nil {
		t.Fatal(err)
	}
	allow := func(context.Context) error { return nil }
	for i := 0; i < 2; i++ {
		out, found, err := restarted.LookupCommitOutcome(ctx, lookup, allow)
		if err != nil || !found || out.CommitID != commit.CommitID || out.CommittedRevision != 1 || out.IdempotentReplay {
			t.Fatalf("cold outcome = %+v, %v, %v", out, found, err)
		}
	}
	missing := lookup
	missing.DomainID = uuid.NewString()
	if _, found, err := restarted.LookupCommitOutcome(ctx, missing, allow); err != nil || found {
		t.Fatalf("empty domain outcome = %v, %v", found, err)
	}
	if _, err := os.Stat(restarted.domainStorePath(domainStoreKey{SpaceID: space, DomainID: missing.DomainID})); !os.IsNotExist(err) {
		t.Fatalf("lookup opened an empty graph store: %v", err)
	}
	after, err := os.ReadFile(segment)
	if err != nil || !bytes.Equal(before, after) || len(restarted.stores) != 0 || sinkCalls != 0 {
		t.Fatalf("lookup changed graph files or state: read error=%v, stores=%d sink calls=%d", err, len(restarted.stores), sinkCalls)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, found, err := restarted.LookupCommitOutcome(canceled, lookup, allow); found || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled outcome = %v, %v", found, err)
	}
	// The older, mutating lookup still delivers the event: the read-only
	// lookup neither delivered nor acknowledged it.
	if _, found, err := restarted.LookupIdempotentCommit(ctx, principal, space, domain, tx.IdempotencyKey); !found || err != nil || sinkCalls != 1 {
		t.Fatalf("pending delivery = %v, %v; calls=%d", found, err, sinkCalls)
	}
	closeGraphModuleStores(t, restarted)
}
