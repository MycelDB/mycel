package cmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	cliapp "github.com/myceldb/mycel/internal/cli/app"
	lexicalcutover "github.com/myceldb/mycel/internal/search/lexical/cutover"
)

func TestReadLexicalEquivalenceReport(t *testing.T) {
	versionID := uuid.NewString()
	report := lexicalcutover.EquivalenceReport{
		Version: lexicalcutover.EquivalenceReportVersion, Qualified: true, ComparedQueries: 100, CompleteIndexVersionIDs: []string{versionID},
		Scopes: []lexicalcutover.EquivalenceScope{{IndexVersionID: versionID, SpaceID: "space", DomainID: uuid.NewString(), Revision: 4}}, CompletedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	payload, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "report.json")
	if err := os.WriteFile(path, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	decoded, err := readLexicalEquivalenceReport(path)
	if err != nil {
		t.Fatal(err)
	}
	if !decoded.Qualified || decoded.CompleteIndexVersionIDs[0] != versionID {
		t.Fatalf("decoded report=%+v", decoded)
	}
}

func TestAdminLexicalCutoverCommandIsRegistered(t *testing.T) {
	root := NewRootCommand(&cliapp.App{}, false)
	command, _, err := root.Find([]string{"admin", "lexical-cutover", "status"})
	if err != nil {
		t.Fatal(err)
	}
	if command.Name() != "status" {
		t.Fatalf("command=%s", command.CommandPath())
	}
}
