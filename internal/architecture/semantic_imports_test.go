package architecture_test

import (
	"encoding/json"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const (
	modulePath                    = "github.com/myceldb/mycel"
	updateSemanticImportGoldenEnv = "UPDATE_SEMANTIC_IMPORT_GOLDEN"
)

type semanticImportInventory struct {
	SchemaVersion int                  `json:"schemaVersion"`
	Module        string               `json:"module"`
	TrackedZones  []string             `json:"trackedZones"`
	Edges         []semanticImportEdge `json:"edges"`
}

type semanticImportEdge struct {
	From     string `json:"from"`
	FromZone string `json:"fromZone"`
	To       string `json:"to"`
	ToZone   string `json:"toZone"`
}

func TestSemanticArchitectureImportInventory(t *testing.T) {
	root := repositoryRoot(t)
	actual := collectSemanticImports(t, root)
	goldenPath := filepath.Join(root, "internal", "architecture", "testdata", "semantic_import_edges.json")

	if os.Getenv(updateSemanticImportGoldenEnv) == "1" {
		data, err := json.MarshalIndent(actual, "", "  ")
		if err != nil {
			t.Fatalf("encode semantic import inventory: %v", err)
		}
		data = append(data, '\n')
		if err := os.MkdirAll(filepath.Dir(goldenPath), 0o755); err != nil {
			t.Fatalf("create golden directory: %v", err)
		}
		if err := os.WriteFile(goldenPath, data, 0o644); err != nil {
			t.Fatalf("write semantic import golden: %v", err)
		}
	}

	data, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read semantic import golden: %v", err)
	}
	var expected semanticImportInventory
	if err := json.Unmarshal(data, &expected); err != nil {
		t.Fatalf("decode semantic import golden: %v", err)
	}
	if !reflect.DeepEqual(actual, expected) {
		t.Fatalf("semantic architecture imports changed; review the boundary and regenerate intentionally with %s=1\n%s", updateSemanticImportGoldenEnv, semanticImportDiff(expected.Edges, actual.Edges))
	}
}

func TestHNSWPhysicalPackageDoesNotDependOnAuthorities(t *testing.T) {
	root := repositoryRoot(t)
	hnswRoot := filepath.Join(root, "internal", "index", "hnsw")
	if _, err := os.Stat(hnswRoot); os.IsNotExist(err) {
		return
	} else if err != nil {
		t.Fatalf("inspect HNSW package: %v", err)
	}

	forbidden := []string{
		modulePath + "/internal/clustering",
		modulePath + "/internal/daemon",
		modulePath + "/internal/embedding/storage",
		modulePath + "/internal/gen",
		modulePath + "/internal/graph",
		modulePath + "/internal/identity",
		modulePath + "/internal/inference",
		modulePath + "/internal/session",
	}
	err := filepath.WalkDir(hnswRoot, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || filepath.Ext(path) != ".go" || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return fmt.Errorf("parse imports %s: %w", path, err)
		}
		for _, imported := range file.Imports {
			value, err := strconv.Unquote(imported.Path.Value)
			if err != nil {
				return fmt.Errorf("decode import %s in %s: %w", imported.Path.Value, path, err)
			}
			for _, prefix := range forbidden {
				if value == prefix || strings.HasPrefix(value, prefix+"/") {
					relative, _ := filepath.Rel(root, path)
					return fmt.Errorf("%s imports authority package %s", filepath.ToSlash(relative), value)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestLexicalTargetPackagesDoNotDependOnServingAdapters(t *testing.T) {
	root := repositoryRoot(t)
	packageRoots := []string{"analyzer", "document", "codec", "segment", "statistics", "ranking", "merge", "target", "orchestration", "shadow", "readview", "serving", "acquisition", "execution", "runtime", "cutover", "parser"}
	forbidden := []string{
		modulePath + "/internal/daemon",
		modulePath + "/internal/gen",
		modulePath + "/internal/search/lexical/service",
		modulePath + "/internal/search/lexical/storage",
	}
	for _, name := range packageRoots {
		packageRoot := filepath.Join(root, "internal", "search", "lexical", name)
		if _, err := os.Stat(packageRoot); os.IsNotExist(err) {
			continue
		} else if err != nil {
			t.Fatalf("inspect lexical target package %s: %v", name, err)
		}
		err := filepath.WalkDir(packageRoot, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() || filepath.Ext(path) != ".go" || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
			if err != nil {
				return fmt.Errorf("parse imports %s: %w", path, err)
			}
			for _, imported := range file.Imports {
				value, err := strconv.Unquote(imported.Path.Value)
				if err != nil {
					return fmt.Errorf("decode import %s in %s: %w", imported.Path.Value, path, err)
				}
				for _, prefix := range forbidden {
					if value == prefix || strings.HasPrefix(value, prefix+"/") {
						relative, _ := filepath.Rel(root, path)
						return fmt.Errorf("%s imports forbidden lexical serving adapter %s", filepath.ToSlash(relative), value)
					}
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func collectSemanticImports(t *testing.T, root string) semanticImportInventory {
	t.Helper()
	edges := make(map[semanticImportEdge]struct{})
	internalRoot := filepath.Join(root, "internal")
	err := filepath.WalkDir(internalRoot, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		if filepath.Ext(path) != ".go" || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		relativeDirectory, err := filepath.Rel(root, filepath.Dir(path))
		if err != nil {
			return err
		}
		from := filepath.ToSlash(relativeDirectory)
		fromZone := semanticZone(from)
		if fromZone == "" {
			return nil
		}

		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return fmt.Errorf("parse imports %s: %w", path, err)
		}
		for _, imported := range file.Imports {
			value, err := strconv.Unquote(imported.Path.Value)
			if err != nil {
				return fmt.Errorf("decode import %s in %s: %w", imported.Path.Value, path, err)
			}
			if value == modulePath {
				continue
			}
			prefix := modulePath + "/"
			if !strings.HasPrefix(value, prefix) {
				continue
			}
			to := strings.TrimPrefix(value, prefix)
			toZone := semanticZone(to)
			if toZone == "" || toZone == fromZone {
				continue
			}
			edges[semanticImportEdge{From: from, FromZone: fromZone, To: to, ToZone: toZone}] = struct{}{}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk production Go imports: %v", err)
	}

	ordered := make([]semanticImportEdge, 0, len(edges))
	for edge := range edges {
		ordered = append(ordered, edge)
	}
	sort.Slice(ordered, func(i, j int) bool {
		left := ordered[i]
		right := ordered[j]
		if left.From != right.From {
			return left.From < right.From
		}
		if left.To != right.To {
			return left.To < right.To
		}
		if left.FromZone != right.FromZone {
			return left.FromZone < right.FromZone
		}
		return left.ToZone < right.ToZone
	})

	return semanticImportInventory{
		SchemaVersion: 1,
		Module:        modulePath,
		TrackedZones:  []string{"daemon-api", "generated", "graph", "lexical", "query", "semantic"},
		Edges:         ordered,
	}
}

func semanticZone(path string) string {
	zones := []struct {
		prefix string
		name   string
	}{
		{prefix: "internal/daemon/api", name: "daemon-api"},
		{prefix: "internal/gen", name: "generated"},
		{prefix: "internal/graph", name: "graph"},
		{prefix: "internal/search/lexical", name: "lexical"},
		{prefix: "internal/query", name: "query"},
		{prefix: "internal/semantic", name: "semantic"},
	}
	for _, zone := range zones {
		if path == zone.prefix || strings.HasPrefix(path, zone.prefix+"/") {
			return zone.name
		}
	}
	return ""
}

func repositoryRoot(t *testing.T) string {
	t.Helper()
	workingDirectory, err := os.Getwd()
	if err != nil {
		t.Fatalf("get working directory: %v", err)
	}
	root := filepath.Clean(filepath.Join(workingDirectory, "..", ".."))
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("resolve repository root from %s: %v", workingDirectory, err)
	}
	return root
}

func semanticImportDiff(expected, actual []semanticImportEdge) string {
	expectedSet := make(map[semanticImportEdge]struct{}, len(expected))
	actualSet := make(map[semanticImportEdge]struct{}, len(actual))
	for _, edge := range expected {
		expectedSet[edge] = struct{}{}
	}
	for _, edge := range actual {
		actualSet[edge] = struct{}{}
	}

	var lines []string
	for _, edge := range actual {
		if _, ok := expectedSet[edge]; !ok {
			lines = append(lines, fmt.Sprintf("+ %s (%s) -> %s (%s)", edge.From, edge.FromZone, edge.To, edge.ToZone))
		}
	}
	for _, edge := range expected {
		if _, ok := actualSet[edge]; !ok {
			lines = append(lines, fmt.Sprintf("- %s (%s) -> %s (%s)", edge.From, edge.FromZone, edge.To, edge.ToZone))
		}
	}
	if len(lines) == 0 {
		return "inventory metadata changed"
	}
	return strings.Join(lines, "\n")
}
