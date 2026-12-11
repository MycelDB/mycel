package reference_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
)

type gqlContractFixture struct {
	SchemaVersion           int                     `json:"schema_version"`
	GrammarExtensionVersion string                  `json:"grammar_extension_version"`
	Accepted                []gqlAcceptedCase       `json:"accepted"`
	Rejected                []gqlRejectedCase       `json:"rejected"`
	PlanCacheVectors        []gqlPlanCacheCase      `json:"plan_cache_vectors"`
	ResourceLimits          map[string]gqlLimitPair `json:"resource_limits"`
}

type gqlAcceptedCase struct {
	Name                 string            `json:"name"`
	Statement            string            `json:"statement"`
	ParameterTypes       map[string]string `json:"parameter_types"`
	Form                 string            `json:"form"`
	ExpectedDefaultOrder []string          `json:"expected_default_order"`
}

type gqlRejectedCase struct {
	Name      string `json:"name"`
	Statement string `json:"statement"`
	Reason    string `json:"reason"`
}

type gqlPlanCacheCase struct {
	Name         string         `json:"name"`
	SameTemplate bool           `json:"same_template"`
	Left         map[string]any `json:"left"`
	Right        map[string]any `json:"right"`
}

type gqlLimitPair struct {
	Default int64 `json:"default"`
	Hard    int64 `json:"hard"`
}

func TestGQLSearchContractFixture(t *testing.T) {
	fixture := loadGQLContractFixture(t)
	if fixture.SchemaVersion != 1 || fixture.GrammarExtensionVersion != "1" {
		t.Fatalf("unexpected GQL fixture version: schema=%d extension=%q", fixture.SchemaVersion, fixture.GrammarExtensionVersion)
	}

	forms := make([]string, 0, len(fixture.Accepted))
	for _, accepted := range fixture.Accepted {
		if !strings.Contains(accepted.Statement, " SEARCH ") {
			t.Fatalf("accepted case %s does not use structural SEARCH", accepted.Name)
		}
		if strings.Contains(accepted.Statement, "SEMANTIC_SIMILAR") {
			t.Fatalf("accepted case %s uses removed SEMANTIC_SIMILAR", accepted.Name)
		}
		if len(accepted.ParameterTypes) == 0 {
			t.Fatalf("accepted case %s has no typed parameters", accepted.Name)
		}
		if !reflect.DeepEqual(accepted.ExpectedDefaultOrder, []string{"score_desc", "logical_identity_asc"}) {
			t.Fatalf("accepted case %s default order = %v", accepted.Name, accepted.ExpectedDefaultOrder)
		}
		forms = append(forms, accepted.Form)
	}
	sort.Strings(forms)
	wantForms := []string{"lexical", "profile", "vector_text", "vector_typed"}
	if !reflect.DeepEqual(forms, wantForms) {
		t.Fatalf("forms = %v, want %v", forms, wantForms)
	}

	reasonPattern := regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)
	for _, rejected := range fixture.Rejected {
		if !reasonPattern.MatchString(rejected.Reason) {
			t.Fatalf("rejected case %s has invalid reason %q", rejected.Name, rejected.Reason)
		}
	}

	for _, vector := range fixture.PlanCacheVectors {
		equal := reflect.DeepEqual(vector.Left, vector.Right)
		if equal != vector.SameTemplate {
			t.Fatalf("plan-cache vector %s equality = %v, want %v", vector.Name, equal, vector.SameTemplate)
		}
		assertNoSensitiveCacheFields(t, vector.Left)
		assertNoSensitiveCacheFields(t, vector.Right)
	}

	if len(fixture.ResourceLimits) == 0 {
		t.Fatal("resource limits are empty")
	}
	for name, limit := range fixture.ResourceLimits {
		if limit.Default <= 0 || limit.Hard <= 0 || limit.Default > limit.Hard {
			t.Fatalf("resource limit %s = default %d hard %d", name, limit.Default, limit.Hard)
		}
	}
}

func assertNoSensitiveCacheFields(t *testing.T, value any) {
	t.Helper()
	sensitive := map[string]bool{
		"authorization_revision": true,
		"credential":             true,
		"principal":              true,
		"query_text":             true,
		"raw_vector":             true,
		"secret":                 true,
		"token":                  true,
	}
	switch typed := value.(type) {
	case map[string]any:
		for key, nested := range typed {
			if sensitive[key] {
				t.Fatalf("plan-cache fixture contains sensitive key %q", key)
			}
			assertNoSensitiveCacheFields(t, nested)
		}
	case []any:
		for _, nested := range typed {
			assertNoSensitiveCacheFields(t, nested)
		}
	}
}

func loadGQLContractFixture(t *testing.T) gqlContractFixture {
	t.Helper()
	path := filepath.Join("testdata", "gql_search_contract_v1.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var fixture gqlContractFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	return fixture
}
