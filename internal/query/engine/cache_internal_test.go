package engine

import (
	"testing"

	querybinding "github.com/myceldb/mycel/internal/query/binding"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

func TestPlanTemplateKeyChangesForImmutableRetrievalAndSecurityVersions(t *testing.T) {
	statement := querylogical.ReadStatement(querylogical.Query{Search: &querylogical.DirectSearch{Kind: querylogical.SearchKindLexical, IndexID: "index-1", IndexVersionID: "version-1", IndexStructuralFingerprint: "fingerprint-1", SecurityPopulationVersionID: "population-version-1", MembershipPolicyFingerprint: "policy-1", QueryParameter: "query"}})
	planning := PlanningContext{Transaction: sessionmodel.GraphTransaction{Mode: sessionmodel.TransactionModeReadOnly}, Parameters: map[string]querylogical.Value{"query": {Kind: querylogical.ValueString, String: "private"}}}
	bound := querybinding.BoundStatement{SchemaVersion: "schema-v1"}
	first, ok := planTemplateKey(statement, bound, planning)
	if !ok {
		t.Fatal("first cache key is unavailable")
	}
	statement.Read.Search.IndexVersionID = "version-2"
	statement.Read.Search.IndexStructuralFingerprint = "fingerprint-2"
	statement.Read.Search.SecurityPopulationVersionID = "population-version-2"
	second, ok := planTemplateKey(statement, bound, planning)
	if !ok || first == second {
		t.Fatalf("immutable retrieval identity did not change cache key: %q / %q", first, second)
	}
}

func TestPlanTemplateKeyPinsProfileVersionFingerprintDependenciesAndExcludesValues(t *testing.T) {
	statement := querylogical.ReadStatement(querylogical.Query{Search: &querylogical.DirectSearch{Kind: querylogical.SearchKindProfile, ProfileID: "profile-1", ProfileVersionID: "version-1", ProfileStructuralFingerprint: "profile-fingerprint-1", ProfileDependencyFingerprints: []string{"index|v1|fingerprint-1", "security_population|v1|policy-1"}, ProfileParameters: map[string]string{"query": "input"}}})
	bound := querybinding.BoundStatement{SchemaVersion: "schema-v1"}
	planning := PlanningContext{Transaction: sessionmodel.GraphTransaction{Mode: sessionmodel.TransactionModeReadOnly}, Parameters: map[string]querylogical.Value{"input": {Kind: querylogical.ValueString, String: "private first"}}}
	first, ok := planTemplateKey(statement, bound, planning)
	if !ok {
		t.Fatal("first key unavailable")
	}
	planning.Parameters["input"] = querylogical.Value{Kind: querylogical.ValueString, String: "different private value"}
	same, ok := planTemplateKey(statement, bound, planning)
	if !ok || same != first {
		t.Fatalf("runtime value changed key: %q/%q", first, same)
	}
	statement.Read.Search.ProfileDependencyFingerprints = []string{"index|v1|fingerprint-1", "security_population|v2|policy-2"}
	changed, ok := planTemplateKey(statement, bound, planning)
	if !ok || changed == first {
		t.Fatalf("dependency did not change key: %q/%q", first, changed)
	}
	statement.Read.Search.ProfileDependencyFingerprints = []string{"index|v1|fingerprint-1", "security_population|v1|policy-1"}
	statement.Read.Search.ProfileVersionID = "version-2"
	statement.Read.Search.ProfileStructuralFingerprint = "profile-fingerprint-2"
	changed, ok = planTemplateKey(statement, bound, planning)
	if !ok || changed == first {
		t.Fatalf("profile version did not change key: %q/%q", first, changed)
	}
}

func TestParameterizePlanLiteralsPreservesBoundedNegationAnchors(t *testing.T) {
	left := querylogical.FieldValue("n", "node_id")
	right := querylogical.Value{Kind: querylogical.ValueString, String: "00000000-0000-4000-8000-000000000001"}
	predicate := querylogical.NotPredicate(querylogical.LeafPredicate(querylogical.Leaf{Kind: querylogical.LeafComparison, Left: &left, Right: &right, Operator: "="}))
	statement := querylogical.ReadStatement(querylogical.Query{Predicate: predicate})

	parameterized, planning := parameterizePlanLiterals(statement, PlanningContext{})
	if parameterized.Read.Predicate.Terms[0].Leaf.Right.Kind != querylogical.ValueString || parameterized.Read.Predicate.Terms[0].Leaf.Right.String != right.String {
		t.Fatalf("bounded anchor was parameterized: %+v", parameterized.Read.Predicate)
	}
	if len(planning.Parameters) != 0 {
		t.Fatalf("bounded anchor produced parameters: %+v", planning.Parameters)
	}
	if cacheableStatement(parameterized) {
		t.Fatal("bounded negation statement entered the shared plan cache")
	}
}

func TestParameterizePlanLiteralsMakesScalarValuesCacheSafeAndValueIndependent(t *testing.T) {
	statementFor := func(value string) querylogical.Statement {
		left := querylogical.FieldValue("n", "title")
		right := querylogical.Value{Kind: querylogical.ValueString, String: value}
		return querylogical.ReadStatement(querylogical.Query{
			Source: querylogical.SourceStructured, AccessMode: querylogical.AccessModeReadOnly,
			Start:     querylogical.NodePattern{Alias: "n", Labels: []string{"Note"}},
			Predicate: querylogical.LeafPredicate(querylogical.Leaf{Kind: querylogical.LeafComparison, Left: &left, Right: &right, Operator: "="}),
			Returns:   []querylogical.Projection{{Kind: querylogical.ProjectionNode, Alias: "n"}},
		})
	}
	planning := PlanningContext{Transaction: sessionmodel.GraphTransaction{Mode: sessionmodel.TransactionModeReadOnly}}
	firstStatement, firstPlanning := parameterizePlanLiterals(statementFor("private first literal"), planning)
	secondStatement, secondPlanning := parameterizePlanLiterals(statementFor("different private literal"), planning)
	if !cacheableStatement(firstStatement) || !cacheableStatement(secondStatement) {
		t.Fatal("auto-parameterized statements are not cacheable")
	}
	firstBound := querybinding.BoundStatement{SchemaVersion: "schema-v1"}
	firstKey, ok := planTemplateKey(firstStatement, firstBound, firstPlanning)
	if !ok {
		t.Fatal("first cache key is unavailable")
	}
	secondKey, ok := planTemplateKey(secondStatement, firstBound, secondPlanning)
	if !ok || firstKey != secondKey {
		t.Fatalf("value-independent keys = %q and %q (ok=%v)", firstKey, secondKey, ok)
	}
	firstValue := firstPlanning.Parameters["__mycel_literal_0001"]
	secondValue := secondPlanning.Parameters["__mycel_literal_0001"]
	if firstValue.String != "private first literal" || secondValue.String != "different private literal" {
		t.Fatalf("request values were not rebound independently: %+v / %+v", firstValue, secondValue)
	}
}
