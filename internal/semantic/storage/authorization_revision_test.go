package semantic

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	domainspace "github.com/myceldb/mycel/internal/space/model"
)

func TestAuthorizationRevisionCountersAreMonotonicAndPersistent(t *testing.T) {
	ctx := context.Background()
	metaDir := filepath.Join(t.TempDir(), "meta")
	global := NewGlobalManager()
	if err := global.Init(ctx, metaDir); err != nil {
		t.Fatal(err)
	}
	globalCounter := global.(AuthorizationRevisionManager)
	if revision, err := globalCounter.AuthorizationRevision(ctx); err != nil || revision != 1 {
		t.Fatalf("global bootstrap revision=%d err=%v", revision, err)
	}
	if revision, err := globalCounter.AdvanceAuthorizationRevision(ctx); err != nil || revision != 2 {
		t.Fatalf("global advanced revision=%d err=%v", revision, err)
	}
	global = NewGlobalManager()
	if err := global.Init(ctx, metaDir); err != nil {
		t.Fatal(err)
	}
	if revision, err := global.(AuthorizationRevisionManager).AuthorizationRevision(ctx); err != nil || revision != 2 {
		t.Fatalf("global reopened revision=%d err=%v", revision, err)
	}

	spaceID := domainspace.SpaceID(uuid.New())
	location := filepath.Join(t.TempDir(), "semantic")
	space := NewSpaceManager()
	if err := space.Init(ctx, location, spaceID); err != nil {
		t.Fatal(err)
	}
	spaceCounter := space.(AuthorizationRevisionManager)
	if revision, err := spaceCounter.AdvanceAuthorizationRevision(ctx); err != nil || revision != 2 {
		t.Fatalf("space advanced revision=%d err=%v", revision, err)
	}
	if err := spaceCounter.RestoreAuthorizationRevision(ctx, 9); err != nil {
		t.Fatal(err)
	}
	space = NewSpaceManager()
	if err := space.Init(ctx, location, spaceID); err != nil {
		t.Fatal(err)
	}
	if revision, err := space.(AuthorizationRevisionManager).AuthorizationRevision(ctx); err != nil || revision != 9 {
		t.Fatalf("space restored revision=%d err=%v", revision, err)
	}
}
