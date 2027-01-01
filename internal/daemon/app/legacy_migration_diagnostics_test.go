package app

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	inferenceservice "github.com/myceldb/mycel/internal/inference/service"
)

func TestLegacyInferenceBootstrapDiagnosticLogsOnlySanitizedCategories(t *testing.T) {
	var buffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buffer, nil))
	report := inferenceservice.LegacyInferenceMigrationReport{
		LegacyCounts:        map[string]int{"secrets": 41},
		MigratedResourceIDs: []string{"private-migrated-id"},
		ExistingResourceIDs: []string{"private-existing-id"},
		Blockers: []inferenceservice.LegacyInferenceMigrationBlocker{
			{ResourceType: "profile", ResourceID: "private-profile-id", Reason: "legacy profile aliases do not identify exact endpoint, model, preprocessing and output-contract versions"},
			{ResourceType: "unknown-sensitive-type", ResourceID: "private-other-id", Reason: "raw provider-specific diagnostic"},
		},
	}

	logLegacyInferenceMigrationBlockers(logger, report)
	output := buffer.String()
	for _, required := range []string{`"blocker_count":2`, `"resource_type":"profile"`, `"reason_code":"mutable_alias_mapping"`, `"resource_type":"other"`, `"reason_code":"other"`} {
		if !strings.Contains(output, required) {
			t.Fatalf("diagnostic missing %q: %s", required, output)
		}
	}
	for _, forbidden := range []string{"private-profile-id", "private-other-id", "private-migrated-id", "private-existing-id", "raw provider-specific diagnostic", "unknown-sensitive-type", "legacy profile aliases", `"secrets":41`} {
		if strings.Contains(output, forbidden) {
			t.Fatalf("diagnostic leaked %q: %s", forbidden, output)
		}
	}
}
