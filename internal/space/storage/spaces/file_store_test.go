package spaces

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/identity/model"
	domainspace "github.com/myceldb/mycel/internal/space/model"
)

func TestDefaultManager_InitAndCreate(t *testing.T) {
	m := NewManager()
	dir := filepath.Join(t.TempDir(), "store")
	if err := m.Init(context.Background(), dir); err != nil {
		t.Fatalf("init failed: %v", err)
	}

	ownerID := identity.PrincipalID(uuid.NewString())
	space, err := m.Create(context.Background(), CreateInput{OwnerID: ownerID, Name: "default"})
	if err != nil {
		t.Fatalf("create failed: %v", err)
	}
	if space.SpaceID == uuid.Nil || space.OwnerID != ownerID || space.Name != "default" || space.Status != "active" {
		t.Fatalf("unexpected space: %#v", space)
	}
	if _, err := os.Stat(filepath.Join(dir, spacesStoreFile)); err != nil {
		t.Fatalf("expected spaces store to exist: %v", err)
	}

	exists, err := m.ExistsByID(context.Background(), space.SpaceID)
	if err != nil || !exists {
		t.Fatalf("expected exists, got exists=%v err=%v", exists, err)
	}
}

func TestDefaultManager_CreateIsIdempotentByOwnerAndName(t *testing.T) {
	m := NewManager()
	if err := m.Init(context.Background(), filepath.Join(t.TempDir(), "store")); err != nil {
		t.Fatalf("init failed: %v", err)
	}

	ownerID := identity.PrincipalID(uuid.NewString())
	first, err := m.Create(context.Background(), CreateInput{OwnerID: ownerID, Name: "default"})
	if err != nil {
		t.Fatalf("first create failed: %v", err)
	}
	second, err := m.Create(context.Background(), CreateInput{OwnerID: ownerID, Name: "default"})
	if err != nil {
		t.Fatalf("second create failed: %v", err)
	}
	if second.SpaceID != first.SpaceID {
		t.Fatalf("expected idempotent create, got first=%s second=%s", first.SpaceID, second.SpaceID)
	}
}

func TestDefaultManager_ConcurrentApplyAndList(t *testing.T) {
	manager := NewManager()
	if err := manager.Init(context.Background(), filepath.Join(t.TempDir(), "store")); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	ctx := context.Background()
	ownerID := identity.PrincipalID(uuid.NewString())
	start := make(chan struct{})
	done := make(chan struct{})
	errorsCh := make(chan error, 2)
	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		<-start
		for index := 0; index < 100; index++ {
			space := domainspace.Space{SpaceID: domainspace.SpaceID(uuid.New()), OwnerID: ownerID, Name: uuid.NewString(), Status: "active"}
			if _, err := manager.ApplyCreate(ctx, space); err != nil {
				errorsCh <- err
				break
			}
			runtime.Gosched()
		}
		close(done)
	}()
	go func() {
		defer wait.Done()
		<-start
		for {
			if _, err := manager.List(ctx); err != nil {
				errorsCh <- err
				return
			}
			select {
			case <-done:
				return
			default:
				runtime.Gosched()
			}
		}
	}()
	close(start)
	wait.Wait()
	close(errorsCh)
	for err := range errorsCh {
		t.Fatal(err)
	}
	spaces, err := manager.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(spaces) != 100 {
		t.Fatalf("space count=%d, want 100", len(spaces))
	}
}

func TestDefaultManager_GetByID_NotFound(t *testing.T) {
	m := NewManager()
	if err := m.Init(context.Background(), filepath.Join(t.TempDir(), "store")); err != nil {
		t.Fatalf("init failed: %v", err)
	}

	_, err := m.GetByID(context.Background(), domainspace.SpaceID(uuid.New()))
	if !errors.Is(err, ErrSpaceNotFound) {
		t.Fatalf("expected ErrSpaceNotFound, got: %v", err)
	}
}
