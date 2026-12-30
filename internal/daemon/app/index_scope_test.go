package app

import (
	"context"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	identitymodel "github.com/myceldb/mycel/internal/identity/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	runtimetest "github.com/myceldb/mycel/internal/runtime/runtimetest"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
)

func TestIndexBuildScopeListerIncludesHiddenDomainsAndVerifiesPresence(t *testing.T) {
	ctx := context.Background()
	spaces := spaceservice.NewModule()
	if result := spaces.Init(ctx, &runtimetest.Runtime{Config: runtimetest.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("initialize spaces: %v", result.Error)
	}
	ownerID := uuid.NewString()
	space, _, err := spaces.CreateSpace(ctx, spaceservice.CreateSpaceInput{Name: "platform-managed", OwnerPrincipalID: identitymodel.PrincipalID(ownerID)})
	if err != nil {
		t.Fatal(err)
	}
	hidden, err := spaces.CreateDomain(ctx, ownerID, spaceservice.CreateDomainInput{
		SpaceID: space.SpaceID.String(), Key: "platform-index", Name: "Platform index", DiscoveryMode: graphmodel.DomainDiscoveryModeHidden,
	})
	if err != nil {
		t.Fatal(err)
	}

	lister := indexBuildScopeLister{spaces: spaces}
	scopes, err := lister.ListIndexBuildScopes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := indexservice.Scope{SpaceID: space.SpaceID.String(), DomainID: hidden.ID.String()}
	found := false
	for _, scope := range scopes {
		if scope == want {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("hidden platform domain missing from index-build scopes: %+v", scopes)
	}

	exists, err := lister.IndexBuildScopeExists(ctx, want)
	if err != nil || !exists {
		t.Fatalf("existing hidden scope exists=%v err=%v", exists, err)
	}
	missing := indexservice.Scope{SpaceID: space.SpaceID.String(), DomainID: uuid.NewString()}
	exists, err = lister.IndexBuildScopeExists(ctx, missing)
	if err != nil || exists {
		t.Fatalf("missing scope exists=%v err=%v", exists, err)
	}
}
