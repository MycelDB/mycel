package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type fixedRevision uint64

func (r fixedRevision) CurrentRevision(context.Context, Scope) (uint64, error) { return uint64(r), nil }

type corruptIntegrityRevision struct{ fixedRevision }

func (corruptIntegrityRevision) ValidateAuthoritativeVectors(context.Context, Scope) error {
	return errors.New("secret vector path")
}

func TestFileInspectorClassifiesWithoutExposingPaths(t *testing.T) {
	root := t.TempDir()
	scope := Scope{SpaceID: "space-1", DomainID: "domain-1"}
	paths := []string{
		filepath.Join(root, "graphs", scope.SpaceID, "domains", scope.DomainID, "vectors"),
		filepath.Join(root, "search", "lexical", scope.SpaceID, scope.DomainID),
		filepath.Join(root, "graphs", scope.SpaceID, "semantic"),
	}
	for _, path := range paths {
		if err := os.MkdirAll(path, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	inspector, err := NewFileInspector(root, fixedRevision(42))
	if err != nil {
		t.Fatal(err)
	}
	first, err := inspector.Inspect(context.Background(), scope)
	if err != nil {
		t.Fatal(err)
	}
	second, err := inspector.Inspect(context.Background(), scope)
	if err != nil {
		t.Fatal(err)
	}
	if first.InventoryDigest != second.InventoryDigest {
		t.Fatal("inventory digest is not deterministic")
	}
	if first.Revision != 42 || len(first.Items) != 4 || !first.ReadinessBlocked {
		t.Fatalf("unexpected inspection: %+v", first)
	}
	for _, item := range first.Items {
		if strings.Contains(item.ItemID, root) || strings.Contains(item.ResourceID, root) || strings.Contains(item.FormatID, root) {
			t.Fatalf("inventory exposed local path: %+v", item)
		}
		for _, diagnostic := range item.Diagnostics {
			if strings.Contains(diagnostic.Message, root) {
				t.Fatalf("diagnostic exposed local path: %+v", diagnostic)
			}
		}
	}
}

func TestFileInspectorClassifiesAuthoritativeVectorIntegrityFailureWithoutDetails(t *testing.T) {
	root := t.TempDir()
	scope := Scope{SpaceID: "space-1", DomainID: "domain-1"}
	if err := os.MkdirAll(filepath.Join(root, "graphs", scope.SpaceID, "domains", scope.DomainID, "vectors"), 0o700); err != nil {
		t.Fatal(err)
	}
	inspector, err := NewFileInspector(root, corruptIntegrityRevision{fixedRevision(7)})
	if err != nil {
		t.Fatal(err)
	}
	inspection, err := inspector.Inspect(context.Background(), scope)
	if err != nil {
		t.Fatal(err)
	}
	var vectorItem *InventoryItem
	for index := range inspection.Items {
		if inspection.Items[index].Kind == ItemKindAuthoritativeVectorSegment {
			vectorItem = &inspection.Items[index]
		}
	}
	if !inspection.ReadinessBlocked || vectorItem == nil || vectorItem.State != ItemStateCorrupt || len(vectorItem.Diagnostics) != 1 || vectorItem.Diagnostics[0].Code != "AUTHORITATIVE_VECTOR_INTEGRITY_FAILED" {
		t.Fatalf("inspection=%+v", inspection)
	}
	if strings.Contains(vectorItem.Diagnostics[0].Message, "secret") {
		t.Fatal("integrity diagnostic exposed underlying storage details")
	}
}

func TestFileInspectorRejectsTraversalScope(t *testing.T) {
	inspector, err := NewFileInspector(t.TempDir(), fixedRevision(1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := inspector.Inspect(context.Background(), Scope{SpaceID: "..", DomainID: "domain"}); err == nil {
		t.Fatal("expected traversal scope rejection")
	}
}

func TestFileInspectorDoesNotFollowSymlink(t *testing.T) {
	root := t.TempDir()
	external := t.TempDir()
	scope := Scope{SpaceID: "space-1", DomainID: "domain-1"}
	path := filepath.Join(root, "graphs", scope.SpaceID, "semantic")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(external, path); err != nil {
		t.Skipf("symlinks are unavailable: %v", err)
	}
	inspector, err := NewFileInspector(root, fixedRevision(1))
	if err != nil {
		t.Fatal(err)
	}
	inspection, err := inspector.Inspect(context.Background(), scope)
	if err != nil {
		t.Fatal(err)
	}
	if len(inspection.Items) != 1 || inspection.Items[0].State != ItemStateMigrationRequired {
		t.Fatalf("unexpected symlink classification: %+v", inspection.Items)
	}
}
