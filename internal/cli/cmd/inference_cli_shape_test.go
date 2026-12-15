package cmd

import (
	"strings"
	"testing"

	"github.com/myceldb/mycel/internal/cli/app"
)

func TestInferenceCommandTreeUsesSingularResourceNouns(t *testing.T) {
	root := NewRootCommand(&app.App{}, false)
	for _, path := range [][]string{
		{"inference", "package", "list"},
		{"inference", "packages", "list"},
		{"inference", "endpoint", "list"},
		{"inference", "model-endpoint", "list"},
		{"inference", "model", "list"},
		{"inference", "capability", "list"},
		{"inference", "vector-store", "list"},
	} {
		if _, _, err := root.Find(path); err != nil {
			t.Fatalf("command path %v not found: %v", path, err)
		}
	}
}

func TestRemovedSemanticCompatibilityCommandsAreUnavailable(t *testing.T) {
	root := NewRootCommand(&app.App{}, false)
	for _, path := range [][]string{
		{"search"},
		{"semantic"},
		{"admin", "lexical-cutover"},
		{"inference", "credential"},
		{"inference", "grant"},
		{"inference", "profile"},
		{"inference", "policy"},
		{"inference", "decision"},
		{"inference", "usage"},
	} {
		_, unresolved, err := root.Find(path)
		if err == nil && len(unresolved) == 0 {
			t.Fatalf("removed command path %v is still available", path)
		}
	}
}

func TestAutomationCommandTreeSupportsSpaceDomainRefs(t *testing.T) {
	root := NewRootCommand(&app.App{}, false)
	for _, path := range [][]string{
		{"automation", "create"},
		{"automation", "update"},
		{"automation", "put"},
		{"automation", "list"},
		{"automation", "get"},
		{"automation", "legacy", "create"},
		{"automation", "legacy", "update"},
		{"automation", "legacy", "put"},
		{"automation", "legacy", "list"},
		{"automation", "legacy", "get"},
		{"automation", "runs"},
		{"automation", "invocation", "retry"},
	} {
		cmd, _, err := root.Find(path)
		if err != nil {
			t.Fatalf("command path %v not found: %v", path, err)
		}
		if cmd.Flags().Lookup("space-id") == nil || cmd.Flags().Lookup("domain") == nil || cmd.Flags().Lookup("domain-id") == nil {
			t.Fatalf("command path %v missing space/domain flags", path)
		}
	}
}

func TestAutomationCommandTreeMarksLegacyCombinedCommands(t *testing.T) {
	root := NewRootCommand(&app.App{}, false)
	for _, path := range [][]string{
		{"automation", "create"},
		{"automation", "put"},
		{"automation", "legacy", "create"},
		{"automation", "legacy", "put"},
	} {
		cmd, _, err := root.Find(path)
		if err != nil {
			t.Fatalf("command path %v not found: %v", path, err)
		}
		if !strings.Contains(cmd.Short, "Legacy") {
			t.Fatalf("command path %v short help does not mark legacy: %q", path, cmd.Short)
		}
	}
}
