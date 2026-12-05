package admin

import (
	"context"
	"strings"
	"testing"
	"time"

	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type indexAPITestManager struct {
	indexCatalogManager
	values []indexmodel.Index
}

func (f indexAPITestManager) ListIndexes(context.Context, indexservice.Scope, bool, []indexmodel.Kind, uint64) ([]indexmodel.Index, uint64, error) {
	return append([]indexmodel.Index(nil), f.values...), 2, nil
}

type indexAPITestStore struct{ indexGenerationStore }

func TestAdminIndexListUsesOpaqueRequestBoundPaginationAndExactCapability(t *testing.T) {
	now := time.Now().UTC()
	manager := indexAPITestManager{values: []indexmodel.Index{
		{ID: "index-1", Key: "first", Kind: indexmodel.KindVector, CreateTime: now, UpdateTime: now},
		{ID: "index-2", Key: "second", Kind: indexmodel.KindVector, CreateTime: now.Add(time.Second), UpdateTime: now.Add(time.Second)},
	}}
	spaces := &maintenanceTestSpaces{}
	service, err := NewAdminIndexService(manager, indexAPITestStore{}, spaces, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	response, err := service.ListIndexes(maintenanceTestContext(), &adminv1.ListIndexesRequest{Scope: maintenanceTestScope(), PageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.GetIndexes()) != 1 || response.GetNextPageToken() == "" {
		t.Fatalf("response=%+v", response)
	}
	if strings.Contains(response.GetNextPageToken(), "space-1") || strings.Contains(response.GetNextPageToken(), "index-2") || strings.HasPrefix(response.GetNextPageToken(), "{") {
		t.Fatalf("page token is not opaque: %q", response.GetNextPageToken())
	}
	_, err = service.ListIndexes(maintenanceTestContext(), &adminv1.ListIndexesRequest{Scope: maintenanceTestScope(), PageSize: 1, PageToken: response.GetNextPageToken(), Kind: []adminv1.IndexKind{adminv1.IndexKind_INDEX_KIND_VECTOR}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("cross-filter token code=%s err=%v", status.Code(err), err)
	}
	spaces.mu.Lock()
	defer spaces.mu.Unlock()
	for _, capability := range spaces.capabilities {
		if capability != "index.read" {
			t.Fatalf("capability=%q", capability)
		}
	}
}
