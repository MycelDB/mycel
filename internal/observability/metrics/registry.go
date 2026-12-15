package metrics

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
)

type Type string

const (
	Counter   Type = "counter"
	Gauge     Type = "gauge"
	Histogram Type = "histogram"

	maximumSeriesPerMetric = 4096
)

var allowedLabelNames = map[string]struct{}{
	"kind": {}, "mode": {}, "operation": {}, "outcome": {}, "policy": {},
	"profile": {}, "reason": {}, "state": {}, "subsystem": {},
}

type Label struct {
	Name          string
	AllowedValues []string
}

type Definition struct {
	Name    string
	Help    string
	Type    Type
	Labels  []Label
	Buckets []float64
}

type Registry struct {
	mu          sync.RWMutex
	definitions map[string]Definition
	series      map[string]map[string]*sample
}

type sample struct {
	labelValues []string
	value       float64
	count       uint64
	sum         float64
	buckets     []uint64
}

func NewRegistry(definitions ...Definition) (*Registry, error) {
	registry := &Registry{
		definitions: make(map[string]Definition, len(definitions)),
		series:      make(map[string]map[string]*sample, len(definitions)),
	}
	for _, definition := range definitions {
		if err := registry.register(definition); err != nil {
			return nil, err
		}
	}
	return registry, nil
}

func MustRegistry(definitions ...Definition) *Registry {
	registry, err := NewRegistry(definitions...)
	if err != nil {
		panic(err)
	}
	return registry
}

func (r *Registry) Add(name string, labels map[string]string, delta float64) error {
	if math.IsNaN(delta) || math.IsInf(delta, 0) || delta < 0 {
		return errors.New("counter delta must be finite and non-negative")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	definition, entry, err := r.sampleLocked(name, labels, Counter)
	if err != nil {
		return err
	}
	_ = definition
	entry.value += delta
	return nil
}

func (r *Registry) Set(name string, labels map[string]string, value float64) error {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return errors.New("gauge value must be finite")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_, entry, err := r.sampleLocked(name, labels, Gauge)
	if err != nil {
		return err
	}
	entry.value = value
	return nil
}

func (r *Registry) Observe(name string, labels map[string]string, value float64) error {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return errors.New("histogram observation must be finite")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	definition, entry, err := r.sampleLocked(name, labels, Histogram)
	if err != nil {
		return err
	}
	entry.count++
	entry.sum += value
	for index, upperBound := range definition.Buckets {
		if value <= upperBound {
			entry.buckets[index]++
		}
	}
	return nil
}

func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(r.Gather())
	})
}

func (r *Registry) Gather() []byte {
	r.mu.RLock()
	defer r.mu.RUnlock()

	names := make([]string, 0, len(r.definitions))
	for name := range r.definitions {
		names = append(names, name)
	}
	sort.Strings(names)

	var output strings.Builder
	for _, name := range names {
		definition := r.definitions[name]
		output.WriteString("# HELP ")
		output.WriteString(name)
		output.WriteByte(' ')
		output.WriteString(escapeHelp(definition.Help))
		output.WriteByte('\n')
		output.WriteString("# TYPE ")
		output.WriteString(name)
		output.WriteByte(' ')
		output.WriteString(string(definition.Type))
		output.WriteByte('\n')

		keys := make([]string, 0, len(r.series[name]))
		for key := range r.series[name] {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			entry := r.series[name][key]
			switch definition.Type {
			case Counter, Gauge:
				writeSample(&output, name, definition.Labels, entry.labelValues, "", entry.value)
			case Histogram:
				for index, upperBound := range definition.Buckets {
					writeSample(&output, name+"_bucket", definition.Labels, entry.labelValues, strconv.FormatFloat(upperBound, 'g', -1, 64), float64(entry.buckets[index]))
				}
				writeSample(&output, name+"_bucket", definition.Labels, entry.labelValues, "+Inf", float64(entry.count))
				writeSample(&output, name+"_sum", definition.Labels, entry.labelValues, "", entry.sum)
				writeSample(&output, name+"_count", definition.Labels, entry.labelValues, "", float64(entry.count))
			}
		}
	}
	return []byte(output.String())
}

func (r *Registry) register(definition Definition) error {
	if !validMetricName(definition.Name) || !strings.HasPrefix(definition.Name, "mycel_") {
		return fmt.Errorf("invalid metric name %q", definition.Name)
	}
	if strings.TrimSpace(definition.Help) == "" {
		return fmt.Errorf("metric %s help is required", definition.Name)
	}
	if definition.Type != Counter && definition.Type != Gauge && definition.Type != Histogram {
		return fmt.Errorf("metric %s has unsupported type %q", definition.Name, definition.Type)
	}
	if _, exists := r.definitions[definition.Name]; exists {
		return fmt.Errorf("metric %s is duplicated", definition.Name)
	}
	cardinality := 1
	seenLabels := map[string]struct{}{}
	for index := range definition.Labels {
		label := &definition.Labels[index]
		if _, allowed := allowedLabelNames[label.Name]; !allowed {
			return fmt.Errorf("metric %s label %q is not privacy-allowlisted", definition.Name, label.Name)
		}
		if _, exists := seenLabels[label.Name]; exists {
			return fmt.Errorf("metric %s label %q is duplicated", definition.Name, label.Name)
		}
		seenLabels[label.Name] = struct{}{}
		if len(label.AllowedValues) == 0 {
			return fmt.Errorf("metric %s label %q has no bounded values", definition.Name, label.Name)
		}
		values := append([]string(nil), label.AllowedValues...)
		sort.Strings(values)
		for valueIndex, value := range values {
			if strings.TrimSpace(value) == "" || (valueIndex > 0 && value == values[valueIndex-1]) {
				return fmt.Errorf("metric %s label %q values are empty or duplicated", definition.Name, label.Name)
			}
		}
		label.AllowedValues = values
		cardinality *= len(values)
		if cardinality > maximumSeriesPerMetric {
			return fmt.Errorf("metric %s exceeds maximum bounded series cardinality", definition.Name)
		}
	}
	if definition.Type == Histogram {
		if len(definition.Buckets) == 0 {
			return fmt.Errorf("histogram %s requires buckets", definition.Name)
		}
		buckets := append([]float64(nil), definition.Buckets...)
		for index, value := range buckets {
			if math.IsNaN(value) || math.IsInf(value, 0) || (index > 0 && value <= buckets[index-1]) {
				return fmt.Errorf("histogram %s buckets must be finite and strictly increasing", definition.Name)
			}
		}
		definition.Buckets = buckets
	} else if len(definition.Buckets) != 0 {
		return fmt.Errorf("metric %s has buckets but is not a histogram", definition.Name)
	}
	r.definitions[definition.Name] = definition
	r.series[definition.Name] = map[string]*sample{}
	return nil
}

func (r *Registry) sampleLocked(name string, labels map[string]string, expected Type) (Definition, *sample, error) {
	definition, ok := r.definitions[name]
	if !ok {
		return Definition{}, nil, fmt.Errorf("metric %s is not registered", name)
	}
	if definition.Type != expected {
		return Definition{}, nil, fmt.Errorf("metric %s type is %s, not %s", name, definition.Type, expected)
	}
	if len(labels) != len(definition.Labels) {
		return Definition{}, nil, fmt.Errorf("metric %s requires exactly %d labels", name, len(definition.Labels))
	}
	values := make([]string, len(definition.Labels))
	for index, label := range definition.Labels {
		value, ok := labels[label.Name]
		if !ok || !contains(label.AllowedValues, value) {
			return Definition{}, nil, fmt.Errorf("metric %s label %s has unapproved value %q", name, label.Name, value)
		}
		values[index] = value
	}
	key := strings.Join(values, "\xff")
	entry := r.series[name][key]
	if entry == nil {
		entry = &sample{labelValues: values, buckets: make([]uint64, len(definition.Buckets))}
		r.series[name][key] = entry
	}
	return definition, entry, nil
}

func validMetricName(name string) bool {
	if name == "" || !((name[0] >= 'a' && name[0] <= 'z') || name[0] == '_') {
		return false
	}
	for _, character := range name[1:] {
		if (character >= 'a' && character <= 'z') || (character >= '0' && character <= '9') || character == '_' {
			continue
		}
		return false
	}
	return true
}

func contains(values []string, target string) bool {
	index := sort.SearchStrings(values, target)
	return index < len(values) && values[index] == target
}

func writeSample(output *strings.Builder, name string, labels []Label, values []string, bucket string, value float64) {
	output.WriteString(name)
	if len(labels) > 0 || bucket != "" {
		output.WriteByte('{')
		for index, label := range labels {
			if index > 0 {
				output.WriteByte(',')
			}
			output.WriteString(label.Name)
			output.WriteString("=\"")
			output.WriteString(escapeLabel(values[index]))
			output.WriteByte('"')
		}
		if bucket != "" {
			if len(labels) > 0 {
				output.WriteByte(',')
			}
			output.WriteString("le=\"")
			output.WriteString(bucket)
			output.WriteByte('"')
		}
		output.WriteByte('}')
	}
	output.WriteByte(' ')
	output.WriteString(strconv.FormatFloat(value, 'g', -1, 64))
	output.WriteByte('\n')
}

func escapeHelp(value string) string {
	return strings.NewReplacer("\\", "\\\\", "\n", "\\n").Replace(value)
}

func escapeLabel(value string) string {
	return strings.NewReplacer("\\", "\\\\", "\n", "\\n", "\"", "\\\"").Replace(value)
}
