package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	querybinding "github.com/myceldb/mycel/internal/query/binding"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
	queryphysical "github.com/myceldb/mycel/internal/query/physical"
)

type cachedPhysicalPlan struct {
	Physical queryphysical.Plan
}

func parameterizePlanLiterals(statement querylogical.Statement, planning PlanningContext) (querylogical.Statement, PlanningContext) {
	if statement.Kind != querylogical.StatementRead || statement.Read == nil {
		return statement, planning
	}
	// Bounded negation plans derive their exact candidate universe from literal
	// node IDs in the predicate. Keep those literals in the statement and keep
	// the resulting plan out of the shared template cache.
	if statement.Read.Predicate.ContainsNot() {
		return statement, planning
	}
	encoded, err := json.Marshal(statement)
	if err != nil {
		return statement, planning
	}
	var cloned querylogical.Statement
	if err := json.Unmarshal(encoded, &cloned); err != nil || cloned.Read == nil {
		return statement, planning
	}
	parameters := make(map[string]querylogical.Value, len(planning.Parameters)+8)
	for name, value := range planning.Parameters {
		parameters[name] = value
	}
	ordinal := 0
	nextName := func() string {
		for {
			ordinal++
			name := fmt.Sprintf("__mycel_literal_%04d", ordinal)
			if _, exists := parameters[name]; !exists {
				return name
			}
		}
	}
	var parameterizeValue func(*querylogical.Value)
	parameterizeValue = func(value *querylogical.Value) {
		if value == nil {
			return
		}
		switch value.Kind {
		case querylogical.ValueNull, querylogical.ValueBool, querylogical.ValueNumber, querylogical.ValueString,
			querylogical.ValueInteger, querylogical.ValueUnsigned, querylogical.ValueDate, querylogical.ValueTypedVector:
			name := nextName()
			parameters[name] = *value
			*value = querylogical.Value{Kind: querylogical.ValueParameter, Parameter: name}
		case querylogical.ValueList:
			for index := range value.List {
				parameterizeValue(&value.List[index])
			}
		case querylogical.ValueObject:
			for name, item := range value.Object {
				parameterizeValue(&item)
				value.Object[name] = item
			}
		}
	}
	for name, value := range cloned.Read.Start.Properties {
		parameterizeValue(&value)
		cloned.Read.Start.Properties[name] = value
	}
	for stepIndex := range cloned.Read.Steps {
		step := &cloned.Read.Steps[stepIndex]
		for name, value := range step.Edge.Properties {
			parameterizeValue(&value)
			step.Edge.Properties[name] = value
		}
		for name, value := range step.Target.Properties {
			parameterizeValue(&value)
			step.Target.Properties[name] = value
		}
	}
	var parameterizePredicate func(*querylogical.Predicate)
	parameterizePredicate = func(predicate *querylogical.Predicate) {
		if predicate == nil {
			return
		}
		if predicate.Leaf != nil {
			parameterizeValue(predicate.Leaf.Operand)
			parameterizeValue(predicate.Leaf.Left)
			parameterizeValue(predicate.Leaf.Right)
			parameterizeValue(predicate.Leaf.Low)
			parameterizeValue(predicate.Leaf.High)
		}
		for index := range predicate.Terms {
			parameterizePredicate(&predicate.Terms[index])
		}
	}
	parameterizePredicate(cloned.Read.Predicate)
	planning.Parameters = parameters
	return cloned, planning
}

func planTemplateKey(statement querylogical.Statement, bound querybinding.BoundStatement, planning PlanningContext) (string, bool) {
	if !cacheableStatement(statement) {
		return "", false
	}
	parameterNames := make([]string, 0, len(planning.Parameters))
	for name := range planning.Parameters {
		parameterNames = append(parameterNames, name)
	}
	sort.Strings(parameterNames)
	signatures := make([]string, 0, len(parameterNames))
	for _, name := range parameterNames {
		signatures = append(signatures, name+":"+valueTypeSignature(planning.Parameters[name]))
	}
	payload := struct {
		Planner        string                 `json:"planner"`
		GQLVersion     string                 `json:"gql_version"`
		ResourcePolicy string                 `json:"resource_policy"`
		Statement      querylogical.Statement `json:"statement"`
		SchemaVersion  string                 `json:"schema_version"`
		AccessMode     string                 `json:"access_mode"`
		Domain         DomainPolicy           `json:"domain"`
		Limits         BindingLimits          `json:"limits"`
		Parameters     []string               `json:"parameters"`
	}{Planner: PlannerVersion, GQLVersion: GQLRetrievalExtensionVersion, ResourcePolicy: PlannerResourcePolicyVersion, Statement: comparableStatement(statement), SchemaVersion: bound.SchemaVersion, AccessMode: string(planning.Transaction.Mode), Domain: planning.Domain, Limits: planning.Limits, Parameters: signatures}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return "", false
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), true
}

func comparableStatement(statement querylogical.Statement) querylogical.Statement {
	copy := statement
	if copy.Read != nil {
		query := copy.Read.Comparable()
		copy.Read = &query
	}
	return copy
}

func cacheableStatement(statement querylogical.Statement) bool {
	if statement.Kind != querylogical.StatementRead || statement.Read == nil {
		return false
	}
	query := statement.Read
	if query.Predicate.ContainsNot() || len(query.Start.NodeIDs) != 0 || !cacheableValueMap(query.Start.Properties) {
		return false
	}
	for _, step := range query.Steps {
		if len(step.Target.NodeIDs) != 0 || !cacheableValueMap(step.Target.Properties) || !cacheableValueMap(step.Edge.Properties) {
			return false
		}
	}
	var predicateCacheable func(*querylogical.Predicate) bool
	predicateCacheable = func(predicate *querylogical.Predicate) bool {
		if predicate == nil {
			return true
		}
		if predicate.Leaf != nil {
			leaf := predicate.Leaf
			if leaf.Query != "" || leaf.Tag != "" {
				return false
			}
			for _, value := range []*querylogical.Value{leaf.Operand, leaf.Left, leaf.Right, leaf.Low, leaf.High} {
				if value != nil && !cacheableValue(*value) {
					return false
				}
			}
		}
		for index := range predicate.Terms {
			if !predicateCacheable(&predicate.Terms[index]) {
				return false
			}
		}
		return true
	}
	return predicateCacheable(query.Predicate)
}

func cacheableValueMap(values map[string]querylogical.Value) bool {
	for _, value := range values {
		if !cacheableValue(value) {
			return false
		}
	}
	return true
}

func cacheableValue(value querylogical.Value) bool {
	switch value.Kind {
	case querylogical.ValueParameter, querylogical.ValueField, querylogical.ValueBinding, querylogical.ValueCurrentDate,
		querylogical.ValueScore, querylogical.ValueRank, querylogical.ValueEvidence:
		return true
	case querylogical.ValueList:
		for _, item := range value.List {
			if !cacheableValue(item) {
				return false
			}
		}
		return true
	case querylogical.ValueObject:
		return cacheableValueMap(value.Object)
	default:
		return false
	}
}

func valueTypeSignature(value querylogical.Value) string {
	switch value.Kind {
	case querylogical.ValueTypedVector:
		if value.TypedVector == nil {
			return string(value.Kind)
		}
		return string(value.Kind) + "(" + strings.TrimSpace(value.TypedVector.EmbeddingTypeID) + ")"
	case querylogical.ValueList:
		parts := make([]string, 0, len(value.List))
		for _, item := range value.List {
			parts = append(parts, valueTypeSignature(item))
		}
		return "list[" + strings.Join(parts, ",") + "]"
	case querylogical.ValueObject:
		names := make([]string, 0, len(value.Object))
		for name := range value.Object {
			names = append(names, name)
		}
		sort.Strings(names)
		parts := make([]string, 0, len(names))
		for _, name := range names {
			parts = append(parts, name+":"+valueTypeSignature(value.Object[name]))
		}
		return "object{" + strings.Join(parts, ",") + "}"
	default:
		return string(value.Kind)
	}
}
