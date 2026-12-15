package parser

import (
	"testing"

	"github.com/myceldb/mycel/internal/search/lexical/query"
)

func TestParseSourcePreservesRawValuesAndBooleanShape(t *testing.T) {
	value, err := ParseSource(`Graph AND ("Memory Storage" OR -draft)`)
	if err != nil {
		t.Fatal(err)
	}
	if value.Kind != query.KindAnd || len(value.Children) != 2 || value.Children[0].Kind != query.KindTerm || value.Children[0].Value != "Graph" {
		t.Fatalf("source expression = %+v", value)
	}
	right := value.Children[1]
	if right.Kind != query.KindOr || right.Children[0].Kind != query.KindPhrase || right.Children[0].Value != "Memory Storage" || right.Children[1].Kind != query.KindNot || right.Children[1].Children[0].Value != "draft" {
		t.Fatalf("source expression right = %+v", right)
	}
}

func TestParseSourceRejectsLegacyUnsupportedSyntax(t *testing.T) {
	if _, err := ParseSource("graph*"); err == nil {
		t.Fatal("ParseSource accepted wildcard syntax")
	}
}
