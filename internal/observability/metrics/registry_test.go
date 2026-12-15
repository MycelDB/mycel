package metrics

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestRegistryRejectsUnboundedOrSensitiveLabels(t *testing.T) {
	for _, label := range []string{"space_id", "principal", "query", "path", "credential"} {
		_, err := NewRegistry(Definition{Name: "mycel_invalid_total", Help: "invalid", Type: Counter, Labels: []Label{{Name: label, AllowedValues: []string{"value"}}}})
		if err == nil || !strings.Contains(err.Error(), "privacy-allowlisted") {
			t.Fatalf("label %q error = %v", label, err)
		}
	}
}

func TestRegistryRejectsUnknownLabelValuesAndMetricTypeMisuse(t *testing.T) {
	registry := MustRegistry(Definition{
		Name: "mycel_test_total", Help: "test counter", Type: Counter,
		Labels: []Label{{Name: "outcome", AllowedValues: []string{"succeeded", "failed"}}},
	})
	if err := registry.Add("mycel_test_total", map[string]string{"outcome": "resource-123"}, 1); err == nil {
		t.Fatal("unapproved label value was accepted")
	}
	if err := registry.Set("mycel_test_total", map[string]string{"outcome": "succeeded"}, 1); err == nil {
		t.Fatal("counter accepted gauge mutation")
	}
}

func TestRegistryEscapesHelpAndLabelValues(t *testing.T) {
	registry := MustRegistry(Definition{
		Name: "mycel_escape_gauge", Help: "line one\\line two\nline three", Type: Gauge,
		Labels: []Label{{Name: "state", AllowedValues: []string{"quote\"slash\\line\nnext"}}},
	})
	if err := registry.Set("mycel_escape_gauge", map[string]string{"state": "quote\"slash\\line\nnext"}, 1); err != nil {
		t.Fatal(err)
	}
	output := string(registry.Gather())
	for _, want := range []string{
		"# HELP mycel_escape_gauge line one\\\\line two\\nline three",
		"state=\"quote\\\"slash\\\\line\\nnext\"",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("output missing %q:\n%s", want, output)
		}
	}
}

func TestRegistryGatherIsDeterministicPrometheusText(t *testing.T) {
	registry := MustRegistry(
		Definition{Name: "mycel_test_gauge", Help: "test gauge", Type: Gauge, Labels: []Label{{Name: "state", AllowedValues: []string{"ready", "waiting"}}}},
		Definition{Name: "mycel_test_seconds", Help: "test histogram", Type: Histogram, Labels: []Label{{Name: "operation", AllowedValues: []string{"read"}}}, Buckets: []float64{0.1, 1}},
	)
	if err := registry.Set("mycel_test_gauge", map[string]string{"state": "ready"}, 1); err != nil {
		t.Fatal(err)
	}
	if err := registry.Observe("mycel_test_seconds", map[string]string{"operation": "read"}, 0.5); err != nil {
		t.Fatal(err)
	}
	first := string(registry.Gather())
	second := string(registry.Gather())
	if first != second {
		t.Fatalf("gather is nondeterministic\nfirst=%s\nsecond=%s", first, second)
	}
	for _, want := range []string{
		"# TYPE mycel_test_gauge gauge",
		"mycel_test_gauge{state=\"ready\"} 1",
		"mycel_test_seconds_bucket{operation=\"read\",le=\"0.1\"} 0",
		"mycel_test_seconds_bucket{operation=\"read\",le=\"1\"} 1",
		"mycel_test_seconds_count{operation=\"read\"} 1",
	} {
		if !strings.Contains(first, want) {
			t.Fatalf("gather output missing %q:\n%s", want, first)
		}
	}
}

func TestRegistryConcurrentCounterUpdates(t *testing.T) {
	registry := MustRegistry(Definition{Name: "mycel_concurrent_total", Help: "test", Type: Counter})
	var wait sync.WaitGroup
	for worker := 0; worker < 20; worker++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for iteration := 0; iteration < 100; iteration++ {
				if err := registry.Add("mycel_concurrent_total", nil, 1); err != nil {
					t.Errorf("Add() error = %v", err)
					return
				}
			}
		}()
	}
	wait.Wait()
	if got := string(registry.Gather()); !strings.Contains(got, "mycel_concurrent_total 2000") {
		t.Fatalf("counter output = %s", got)
	}
}

func TestPhase13RegistryHasBoundedCardinalityAndNoIdentifierLabels(t *testing.T) {
	registry := NewPhase13().Registry()
	for name, definition := range registry.definitions {
		cardinality := 1
		for _, label := range definition.Labels {
			cardinality *= len(label.AllowedValues)
			for _, forbidden := range []string{"id", "uuid", "space", "domain", "principal", "query", "path", "credential", "token", "digest", "vector", "text"} {
				if label.Name == forbidden || strings.HasSuffix(label.Name, "_"+forbidden) {
					t.Fatalf("metric %s exposes forbidden label %s", name, label.Name)
				}
			}
		}
		if cardinality > maximumSeriesPerMetric {
			t.Fatalf("metric %s cardinality = %d", name, cardinality)
		}
	}
}

func TestPhase13MaximumExpositionIsBounded(t *testing.T) {
	registry := NewPhase13().Registry()
	for _, definition := range registry.definitions {
		forEachLabelCombination(definition.Labels, func(labels map[string]string) {
			var err error
			switch definition.Type {
			case Counter:
				err = registry.Add(definition.Name, labels, 1)
			case Gauge:
				err = registry.Set(definition.Name, labels, 1)
			case Histogram:
				err = registry.Observe(definition.Name, labels, 0.01)
			}
			if err != nil {
				t.Fatalf("populate %s: %v", definition.Name, err)
			}
		})
	}
	if output := registry.Gather(); len(output) > 1<<20 {
		t.Fatalf("maximum current exposition is %d bytes", len(output))
	}
}

func TestPhase13ObserversUseClosedBoundedLabels(t *testing.T) {
	metrics := NewPhase13()
	metrics.ObserveRetrievalCoverage("fallback", "fallback")
	metrics.ObserveRetrievalBudget("vectors", "within")
	metrics.SetManagedGenerationWork("retry_wait", 3)
	metrics.ObserveManagedGenerationRetry("rate_limited")
	metrics.ObserveMaintenanceOperation("compact", "succeeded")
	metrics.ObserveInferenceAttempt("managed_generation", "rate_limited")
	metrics.ObserveProviderRequest("embed", "timeout")
	metrics.SetRevisionLag("embedding", "security", 7)
	output := string(metrics.Registry().Gather())
	for _, want := range []string{
		"mycel_retrieval_coverage_total{policy=\"fallback\",state=\"fallback\"} 1",
		"mycel_retrieval_budget_outcomes_total{kind=\"vectors\",outcome=\"within\"} 1",
		"mycel_managed_generation_work{state=\"retry_wait\"} 3",
		"mycel_managed_generation_retries_total{reason=\"rate_limited\"} 1",
		"mycel_maintenance_operations_total{operation=\"compact\",outcome=\"succeeded\"} 1",
		"mycel_inference_attempts_total{mode=\"managed_generation\",outcome=\"rate_limited\"} 1",
		"mycel_provider_requests_total{operation=\"embed\",outcome=\"timeout\"} 1",
		"mycel_revision_lag{subsystem=\"embedding\",kind=\"security\"} 7",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("metrics missing %q: %s", want, output)
		}
	}
	metrics.ObserveMaintenanceOperation("resource-id", "succeeded")
	if leaked := string(metrics.Registry().Gather()); strings.Contains(leaked, "resource-id") {
		t.Fatalf("metrics accepted an open label value: %s", leaked)
	}
}

func TestHandlerUsesPrometheusContentTypeAndNoStore(t *testing.T) {
	metrics := NewPhase13()
	metrics.SetDaemonReadiness(true)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest("GET", "/metrics", nil)
	metrics.Handler().ServeHTTP(recorder, request)
	if got := recorder.Header().Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("Content-Type = %q", got)
	}
	if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q", got)
	}
	if body := recorder.Body.String(); !strings.Contains(body, fmt.Sprintf("%s 1", DaemonReadinessMetric)) {
		t.Fatalf("body = %s", body)
	}
}

func forEachLabelCombination(labels []Label, visit func(map[string]string)) {
	values := make(map[string]string, len(labels))
	var walk func(int)
	walk = func(index int) {
		if index == len(labels) {
			copyValues := make(map[string]string, len(values))
			for name, value := range values {
				copyValues[name] = value
			}
			visit(copyValues)
			return
		}
		label := labels[index]
		for _, value := range label.AllowedValues {
			values[label.Name] = value
			walk(index + 1)
		}
	}
	walk(0)
}
