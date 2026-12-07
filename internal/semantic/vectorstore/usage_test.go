package vectorstore

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/google/uuid"
	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
)

func TestVerifySemanticUsageRefusesDriftAndInterruptedPublication(t *testing.T) {
	ctx := context.Background()
	b := MycelFileBackend{GraphsDir: t.TempDir()}
	space, domain, rule, store := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	key := SearchIndexKey{SpaceID: space, DomainID: domain, SemanticRuleID: rule, EmbeddingBindingKey: "search", VectorStoreID: store}
	rec := domainsemantic.AdvancedEmbeddingRecord{SpaceID: space, DomainID: domain, SemanticRuleID: rule, SemanticIndexID: rule, EmbeddingBindingKey: key.EmbeddingBindingKey, NodeID: uuid.New(), ModelEndpointID: uuid.New(), ModelID: uuid.New(), VectorStoreID: store, SemanticGeneration: 1, SourceGraphRevision: 1, Vector: []float64{1}}
	read := func(records int) ([]domainsemantic.SemanticSearchIndexState, error) {
		t.Helper()
		release, err := b.BeginUsageRead(ctx, space)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		return b.ReadVerifiedUsageStates(ctx, []UsageBindingView{{Key: key, Generation: 1}}, &UsageScanBudget{Records: records, Bytes: 1 << 20})
	}
	if _, err := b.Upsert(ctx, rec); err != nil {
		t.Fatal(err)
	}
	if got, err := read(1); err != nil || len(got) != 1 || got[0].LiveRecordCount != 1 {
		t.Fatalf("initial count: %v / %v", got, err)
	}
	if got, err := read(0); !errors.Is(err, ErrUsageScanLimit) || len(got) != 0 {
		t.Fatalf("truncated read exposed usage: %v / %v", got, err)
	}
	if _, err := b.writeSearchIndexState(key, "ready", 0, ""); err != nil {
		t.Fatal(err)
	}
	if got, err := read(10); !errors.Is(err, ErrUsageProjectionDrift) || len(got) != 0 {
		t.Fatalf("count drift exposed usage: %v / %v", got, err)
	}
	if _, err := b.RebuildSearchIndex(ctx, key, RebuildLimit{SemanticGeneration: 1}); err != nil {
		t.Fatal(err)
	}
	if got, err := read(10); err != nil || got[0].LiveRecordCount != 1 {
		t.Fatalf("rebuild did not restore proof: %v / %v", got, err)
	}

	// A same-count projection with the wrong live ID is not authoritative.
	file, err := b.readLatestSearchIndex(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	file.Records[0].Record.ID = uuid.New()
	if err := b.writeLatestSearchIndex(file); err != nil {
		t.Fatal(err)
	}
	if got, err := read(10); !errors.Is(err, ErrUsageProjectionDrift) || len(got) != 0 {
		t.Fatalf("wrong live ID exposed usage: %v / %v", got, err)
	}
	if _, err := b.RebuildSearchIndex(ctx, key, RebuildLimit{SemanticGeneration: 1}); err != nil {
		t.Fatal(err)
	}

	interrupted := errors.New("publication interrupted")
	b.AfterSegmentAppend = func(domainsemantic.AdvancedEmbeddingRecord) error { return interrupted }
	rec.SourceGraphRevision++
	rec.Vector = []float64{2}
	if _, err := b.Upsert(ctx, rec); !errors.Is(err, interrupted) {
		t.Fatalf("wanted publication interruption, got %v", err)
	}
	if got, err := read(10); !errors.Is(err, ErrUsageProjectionStale) || len(got) != 0 {
		t.Fatalf("interrupted publication exposed usage: %v / %v", got, err)
	}
	b.AfterSegmentAppend = nil
	if _, err := b.Upsert(ctx, rec); err != nil {
		t.Fatal(err)
	}
	if got, err := read(10); err != nil || got[0].LiveRecordCount != 1 {
		t.Fatalf("recovered publication: %v / %v", got, err)
	}
	if err := os.Remove(b.searchLatestPath(key)); err != nil {
		t.Fatal(err)
	}
	if got, err := read(10); !os.IsNotExist(err) || len(got) != 0 {
		t.Fatalf("missing artifact exposed usage: %v / %v", got, err)
	}
}
