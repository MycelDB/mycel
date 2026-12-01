package reference_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

type schemaDependencyFixture struct {
	SchemaVersion int                    `json:"schema_version"`
	Cases         []schemaDependencyCase `json:"cases"`
}

type schemaDependencyCase struct {
	Name                 string `json:"name"`
	SchemaMode           string `json:"schema_mode"`
	FieldName            string `json:"field_name"`
	FieldID              string `json:"field_id"`
	PreviousFieldID      string `json:"previous_field_id"`
	Declared             bool   `json:"declared"`
	PromotionFromDynamic bool   `json:"promotion_from_dynamic"`
	RenameFrom           string `json:"rename_from"`
	RequestedContract    string `json:"requested_contract"`
	ExpectedAllowed      bool   `json:"expected_allowed"`
	ExpectedReason       string `json:"expected_reason"`
}

func TestSchemaDependencyContractFixture(t *testing.T) {
	fixture := loadSchemaDependencyFixture(t)
	if fixture.SchemaVersion != 1 {
		t.Fatalf("schema version = %d, want 1", fixture.SchemaVersion)
	}
	seen := make(map[string]struct{}, len(fixture.Cases))
	for _, tc := range fixture.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			if _, ok := seen[tc.Name]; ok {
				t.Fatalf("duplicate fixture case %q", tc.Name)
			}
			seen[tc.Name] = struct{}{}
			allowed, reason := evaluateSchemaDependency(tc)
			if allowed != tc.ExpectedAllowed || reason != tc.ExpectedReason {
				t.Fatalf("decision = (%v, %q), want (%v, %q)", allowed, reason, tc.ExpectedAllowed, tc.ExpectedReason)
			}
		})
	}
}

func evaluateSchemaDependency(tc schemaDependencyCase) (bool, string) {
	if tc.RequestedContract == "GRAPH_READ" {
		return true, ""
	}
	if tc.RequestedContract == "INHERIT_PREVIOUS_DEPENDENCY" {
		if tc.FieldID == "" || tc.PreviousFieldID == "" || tc.FieldID != tc.PreviousFieldID {
			return false, "FIELD_IDENTITY_MISMATCH"
		}
		return true, ""
	}
	if !tc.Declared || tc.FieldID == "" {
		return false, "STABLE_FIELD_ID_REQUIRED"
	}
	if tc.RenameFrom != "" && tc.FieldID == "" {
		return false, "STABLE_FIELD_ID_REQUIRED"
	}
	return true, ""
}

func loadSchemaDependencyFixture(t *testing.T) schemaDependencyFixture {
	t.Helper()
	path := filepath.Join("testdata", "schema_dependency_contract_v1.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var fixture schemaDependencyFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	return fixture
}
