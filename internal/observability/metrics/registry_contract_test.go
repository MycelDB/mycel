package metrics

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
)

type metricRegistryContract struct {
	Privacy struct {
		MaximumSeriesPerMetric int      `json:"maximumSeriesPerMetric"`
		AllowedLabelNames      []string `json:"allowedLabelNames"`
	} `json:"privacy"`
	Metrics []struct {
		Name     string              `json:"name"`
		Type     Type                `json:"type"`
		Labels   map[string][]string `json:"labels"`
		Unit     string              `json:"unit"`
		Owner    string              `json:"owner"`
		Privacy  string              `json:"privacy"`
		Delivery string              `json:"delivery"`
	} `json:"metrics"`
}

func TestPhase13MetricRegistryMatchesDocumentedContract(t *testing.T) {
	path := filepath.Join("..", "..", "..", "docs", "implementation", "unreleased", "semantic-refactoring", "phase-13-metric-registry.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var contract metricRegistryContract
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}
	if contract.Privacy.MaximumSeriesPerMetric != maximumSeriesPerMetric {
		t.Fatalf("maximum series = %d, want %d", contract.Privacy.MaximumSeriesPerMetric, maximumSeriesPerMetric)
	}
	allowed := make([]string, 0, len(allowedLabelNames))
	for name := range allowedLabelNames {
		allowed = append(allowed, name)
	}
	sort.Strings(allowed)
	sort.Strings(contract.Privacy.AllowedLabelNames)
	if !reflect.DeepEqual(contract.Privacy.AllowedLabelNames, allowed) {
		t.Fatalf("allowed labels = %v, want %v", contract.Privacy.AllowedLabelNames, allowed)
	}

	definitions := phase13Definitions()
	if len(contract.Metrics) != len(definitions) {
		t.Fatalf("documented metrics = %d, definitions = %d", len(contract.Metrics), len(definitions))
	}
	byName := map[string]Definition{}
	for _, definition := range definitions {
		byName[definition.Name] = definition
	}
	for _, documented := range contract.Metrics {
		definition, ok := byName[documented.Name]
		if !ok {
			t.Fatalf("documented metric %s is not registered", documented.Name)
		}
		if documented.Type != definition.Type {
			t.Fatalf("metric %s type = %s, want %s", documented.Name, documented.Type, definition.Type)
		}
		if documented.Unit == "" || documented.Owner == "" || documented.Privacy != "bounded-diagnostic" {
			t.Fatalf("metric %s has incomplete unit/owner/privacy classification", documented.Name)
		}
		if documented.Delivery != "implemented" && documented.Delivery != "registered-unwired" {
			t.Fatalf("metric %s has invalid delivery status %q", documented.Name, documented.Delivery)
		}
		actualLabels := map[string][]string{}
		for _, label := range definition.Labels {
			values := append([]string(nil), label.AllowedValues...)
			sort.Strings(values)
			actualLabels[label.Name] = values
		}
		for name := range documented.Labels {
			sort.Strings(documented.Labels[name])
		}
		if !reflect.DeepEqual(documented.Labels, actualLabels) {
			t.Fatalf("metric %s labels = %v, want %v", documented.Name, documented.Labels, actualLabels)
		}
	}
}
