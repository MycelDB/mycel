package service

import (
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"unicode/utf8"

	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
)

// BuildManagedEmbeddingInput renders authorized fixed source values into the
// deterministic text supplied to a managed embedding profile. A single text
// binding preserves the original text. Multi-binding and structured inputs use
// an ordered JSON envelope so field names and definition order remain explicit.
func BuildManagedEmbeddingInput(version definitionmodel.Version, work WorkEvidence, values []SourceValue) (string, error) {
	if version.ID == "" || version.ID != work.DefinitionVersionID || len(version.FieldBindings) == 0 {
		return "", errors.New("managed embedding definition is unavailable")
	}
	byRef := make(map[string]SourceValue, len(values))
	for _, value := range values {
		if err := value.Ref.Validate(); err != nil {
			return "", errors.New("managed embedding source snapshot is invalid")
		}
		byRef[value.Ref.Key()] = value
	}
	bindings := append([]definitionmodel.FieldBinding(nil), version.FieldBindings...)
	sort.Slice(bindings, func(i, j int) bool {
		if bindings[i].Order != bindings[j].Order {
			return bindings[i].Order < bindings[j].Order
		}
		return bindings[i].BindingID < bindings[j].BindingID
	})
	type field struct {
		Name  string `json:"name"`
		Value any    `json:"value"`
	}
	fields := make([]field, 0, len(bindings))
	for _, binding := range bindings {
		ref, err := sourceRef(work.Owner, binding.Source)
		if err != nil {
			return "", errors.New("managed embedding source binding is invalid")
		}
		value, ok := byRef[ref.Key()]
		if !ok {
			if binding.Source.Required {
				return "", errors.New("managed embedding required source is unavailable")
			}
			continue
		}
		fields = append(fields, field{Name: strings.TrimSpace(binding.OutputName), Value: value.Value})
	}
	if len(fields) == 0 {
		return "", errors.New("managed embedding source snapshot is empty")
	}
	if len(fields) == 1 {
		switch value := fields[0].Value.(type) {
		case string:
			return value, nil
		case []byte:
			if !utf8.Valid(value) {
				return "", errors.New("managed embedding source value is not textual")
			}
			return string(value), nil
		}
	}
	raw, err := json.Marshal(struct {
		Version int     `json:"version"`
		Fields  []field `json:"fields"`
	}{Version: 1, Fields: fields})
	if err != nil {
		return "", errors.New("managed embedding source value cannot be encoded")
	}
	return string(raw), nil
}
