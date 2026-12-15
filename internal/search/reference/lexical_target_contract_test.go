package reference_test

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/google/uuid"
)

type lexicalTargetFixture struct {
	SchemaVersion   int                               `json:"schema_version"`
	StableFields    map[string]string                 `json:"stable_fields"`
	Documents       []lexicalTargetDocument           `json:"documents"`
	MatchingCases   []lexicalTargetMatchingCase       `json:"matching_cases"`
	BM25FUnionDF    lexicalTargetUnionDF              `json:"bm25f_union_df"`
	RepeatedTerms   []lexicalTargetRepeatedTerm       `json:"repeated_terms"`
	RankingCases    []lexicalTargetRankingCase        `json:"ranking_cases"`
	StatisticsDelta []lexicalTargetStatisticsDelta    `json:"statistics_delta_cases"`
	Corruption      []lexicalTargetCorruptionContract `json:"corruption_cases"`
}

type lexicalTargetDocument struct {
	ID     string              `json:"id"`
	Fields map[string][]string `json:"fields"`
}

type lexicalTargetMatchingCase struct {
	Name                         string   `json:"name"`
	Kind                         string   `json:"kind"`
	FieldID                      string   `json:"field_id"`
	Values                       []string `json:"values"`
	ForbiddenContinuationFieldID string   `json:"forbidden_continuation_field_id"`
	ExpectedIDs                  []string `json:"expected_ids"`
}

type lexicalTargetUnionDF struct {
	Term                         string   `json:"term"`
	FieldIDs                     []string `json:"field_ids"`
	ExpectedDocumentIDs          []string `json:"expected_document_ids"`
	ExpectedDocumentFrequency    int      `json:"expected_document_frequency"`
	SummedFieldDocumentFrequency int      `json:"summed_field_document_frequency"`
}

type lexicalTargetRepeatedTerm struct {
	DocumentID            string `json:"document_id"`
	FieldID               string `json:"field_id"`
	Term                  string `json:"term"`
	ExpectedTermFrequency int    `json:"expected_term_frequency"`
}

type lexicalTargetRankingCase struct {
	Name         string                      `json:"name"`
	Algorithm    string                      `json:"algorithm"`
	Term         string                      `json:"term"`
	K1           float64                     `json:"k1"`
	B            float64                     `json:"b"`
	FieldWeights map[string]float64          `json:"field_weights"`
	Expected     []lexicalTargetRankedResult `json:"expected"`
}

type lexicalTargetRankedResult struct {
	DocumentID string  `json:"document_id"`
	Score      float64 `json:"score"`
}

type lexicalTargetStatisticsDelta struct {
	Name                           string   `json:"name"`
	DocumentID                     string   `json:"document_id"`
	FieldID                        string   `json:"field_id"`
	ReplacementTerms               []string `json:"replacement_terms"`
	ExpectedLiveDocuments          int      `json:"expected_live_documents"`
	ExpectedGraphDocumentFrequency int      `json:"expected_graph_document_frequency"`
	ExpectedGraphTermFrequency     int      `json:"expected_graph_term_frequency"`
}

type lexicalTargetCorruptionContract struct {
	Name                   string `json:"name"`
	ExpectedClassification string `json:"expected_classification"`
}

func TestLexicalTargetReferenceContract(t *testing.T) {
	fixture := loadLexicalTargetFixture(t)
	if fixture.SchemaVersion != 1 {
		t.Fatalf("schema version = %d, want 1", fixture.SchemaVersion)
	}
	knownFields := make(map[string]struct{}, len(fixture.StableFields))
	for name, fieldID := range fixture.StableFields {
		if strings.TrimSpace(name) == "" {
			t.Fatal("stable field name is empty")
		}
		id, err := uuid.Parse(fieldID)
		if err != nil || id == uuid.Nil {
			t.Fatalf("stable field %s has invalid identity %q", name, fieldID)
		}
		if _, duplicate := knownFields[fieldID]; duplicate {
			t.Fatalf("stable field identity %s is duplicated", fieldID)
		}
		knownFields[fieldID] = struct{}{}
	}
	documents := make(map[string]lexicalTargetDocument, len(fixture.Documents))
	for _, document := range fixture.Documents {
		if _, duplicate := documents[document.ID]; duplicate {
			t.Fatalf("document %s is duplicated", document.ID)
		}
		for fieldID := range document.Fields {
			if _, ok := knownFields[fieldID]; !ok {
				t.Fatalf("document %s uses unknown field %s", document.ID, fieldID)
			}
		}
		documents[document.ID] = document
	}

	for _, contract := range fixture.MatchingCases {
		t.Run(contract.Name, func(t *testing.T) {
			var got []string
			for _, document := range fixture.Documents {
				if lexicalTargetMatches(document.Fields[contract.FieldID], contract.Kind, contract.Values) {
					got = append(got, document.ID)
				}
			}
			if !reflect.DeepEqual(got, contract.ExpectedIDs) {
				t.Fatalf("ids = %v, want %v", got, contract.ExpectedIDs)
			}
			if contract.ForbiddenContinuationFieldID != "" {
				if contract.Kind != "phrase" || contract.ForbiddenContinuationFieldID == contract.FieldID {
					t.Fatal("cross-field phrase fixture is malformed")
				}
				for _, document := range fixture.Documents {
					left := document.Fields[contract.FieldID]
					right := document.Fields[contract.ForbiddenContinuationFieldID]
					if len(left) != 0 && len(right) != 0 && left[len(left)-1] == contract.Values[0] && right[0] == contract.Values[1] && lexicalTargetMatches(left, contract.Kind, contract.Values) {
						t.Fatalf("phrase matched across field boundary in document %s", document.ID)
					}
				}
			}
		})
	}

	union := make(map[string]struct{})
	summedFieldDF := 0
	for _, fieldID := range fixture.BM25FUnionDF.FieldIDs {
		fieldDocuments := make(map[string]struct{})
		for _, document := range fixture.Documents {
			if contains(document.Fields[fieldID], fixture.BM25FUnionDF.Term) {
				fieldDocuments[document.ID] = struct{}{}
				union[document.ID] = struct{}{}
			}
		}
		summedFieldDF += len(fieldDocuments)
	}
	unionIDs := sortedKeys(union)
	if !reflect.DeepEqual(unionIDs, fixture.BM25FUnionDF.ExpectedDocumentIDs) || len(union) != fixture.BM25FUnionDF.ExpectedDocumentFrequency {
		t.Fatalf("BM25F union DF = %v/%d, want %v/%d", unionIDs, len(union), fixture.BM25FUnionDF.ExpectedDocumentIDs, fixture.BM25FUnionDF.ExpectedDocumentFrequency)
	}
	if summedFieldDF != fixture.BM25FUnionDF.SummedFieldDocumentFrequency || summedFieldDF <= len(union) {
		t.Fatalf("summed field DF = %d, want %d and greater than union %d", summedFieldDF, fixture.BM25FUnionDF.SummedFieldDocumentFrequency, len(union))
	}

	for _, contract := range fixture.RepeatedTerms {
		document, ok := documents[contract.DocumentID]
		if !ok {
			t.Fatalf("repeated-term document %s is missing", contract.DocumentID)
		}
		frequency := 0
		for _, term := range document.Fields[contract.FieldID] {
			if term == contract.Term {
				frequency++
			}
		}
		if frequency != contract.ExpectedTermFrequency {
			t.Fatalf("term frequency for %s/%s/%s = %d, want %d", contract.DocumentID, contract.FieldID, contract.Term, frequency, contract.ExpectedTermFrequency)
		}
	}

	for _, contract := range fixture.RankingCases {
		t.Run(contract.Name, func(t *testing.T) {
			got := lexicalTargetRank(fixture.Documents, contract)
			if len(got) != len(contract.Expected) {
				t.Fatalf("ranked result count = %d, want %d", len(got), len(contract.Expected))
			}
			for index := range got {
				if got[index].DocumentID != contract.Expected[index].DocumentID || math.Abs(got[index].Score-contract.Expected[index].Score) > 1e-15 {
					t.Fatalf("ranked result %d = %+v, want %+v", index, got[index], contract.Expected[index])
				}
			}
		})
	}

	for _, contract := range fixture.StatisticsDelta {
		t.Run(contract.Name, func(t *testing.T) {
			documents := cloneLexicalTargetDocuments(fixture.Documents)
			if len(contract.ReplacementTerms) != 0 {
				for index := range documents {
					if documents[index].ID == contract.DocumentID {
						documents[index].Fields[contract.FieldID] = append([]string(nil), contract.ReplacementTerms...)
					}
				}
			} else {
				filtered := documents[:0]
				for _, document := range documents {
					if document.ID != contract.DocumentID {
						filtered = append(filtered, document)
					}
				}
				documents = filtered
			}
			df, tf := lexicalTargetTermStatistics(documents, "graph")
			if contract.ExpectedLiveDocuments != 0 && len(documents) != contract.ExpectedLiveDocuments || df != contract.ExpectedGraphDocumentFrequency || tf != contract.ExpectedGraphTermFrequency {
				t.Fatalf("delta statistics = live:%d df:%d tf:%d, want live:%d df:%d tf:%d", len(documents), df, tf, contract.ExpectedLiveDocuments, contract.ExpectedGraphDocumentFrequency, contract.ExpectedGraphTermFrequency)
			}
		})
	}

	seenCorruption := make(map[string]struct{}, len(fixture.Corruption))
	for _, contract := range fixture.Corruption {
		if strings.TrimSpace(contract.Name) == "" || strings.TrimSpace(contract.ExpectedClassification) == "" {
			t.Fatal("corruption contract is incomplete")
		}
		if _, duplicate := seenCorruption[contract.Name]; duplicate {
			t.Fatalf("corruption contract %s is duplicated", contract.Name)
		}
		seenCorruption[contract.Name] = struct{}{}
		if contract.ExpectedClassification != "corrupt" && contract.ExpectedClassification != "incompatible" {
			t.Fatalf("corruption contract %s has invalid classification %q", contract.Name, contract.ExpectedClassification)
		}
	}
}

func lexicalTargetMatches(tokens []string, kind string, values []string) bool {
	switch kind {
	case "term", "keyword":
		return len(values) == 1 && contains(tokens, values[0])
	case "phrase":
		return containsSequence(tokens, values)
	default:
		return false
	}
}

func sortedKeys(values map[string]struct{}) []string {
	out := make([]string, 0, len(values))
	for value := range values {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func lexicalTargetRank(documents []lexicalTargetDocument, contract lexicalTargetRankingCase) []lexicalTargetRankedResult {
	df, _ := lexicalTargetTermStatistics(documents, contract.Term)
	if df == 0 || len(documents) == 0 {
		return nil
	}
	idf := math.Log(1 + (float64(len(documents))-float64(df)+0.5)/(float64(df)+0.5))
	var totalLength int
	fieldTotals := make(map[string]int)
	fieldDocuments := make(map[string]int)
	for _, document := range documents {
		for fieldID, terms := range document.Fields {
			totalLength += len(terms)
			fieldTotals[fieldID] += len(terms)
			fieldDocuments[fieldID]++
		}
	}
	averageDocumentLength := float64(totalLength) / float64(len(documents))
	out := make([]lexicalTargetRankedResult, 0, len(documents))
	for _, document := range documents {
		var score float64
		switch contract.Algorithm {
		case "BM25":
			frequency, length := 0, 0
			for _, terms := range document.Fields {
				length += len(terms)
				for _, term := range terms {
					if term == contract.Term {
						frequency++
					}
				}
			}
			if frequency != 0 {
				tf := float64(frequency)
				normalization := 1 - contract.B + contract.B*(float64(length)/averageDocumentLength)
				score = idf * (tf * (contract.K1 + 1)) / (tf + contract.K1*normalization)
			}
		case "BM25F":
			var weighted float64
			for fieldID, weight := range contract.FieldWeights {
				terms := document.Fields[fieldID]
				frequency := 0
				for _, term := range terms {
					if term == contract.Term {
						frequency++
					}
				}
				if frequency == 0 || fieldDocuments[fieldID] == 0 {
					continue
				}
				average := float64(fieldTotals[fieldID]) / float64(fieldDocuments[fieldID])
				normalization := 1 - contract.B + contract.B*(float64(len(terms))/average)
				weighted += weight * float64(frequency) / normalization
			}
			if weighted != 0 {
				score = idf * ((contract.K1 + 1) * weighted) / (contract.K1 + weighted)
			}
		}
		if score != 0 {
			out = append(out, lexicalTargetRankedResult{DocumentID: document.ID, Score: score})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].DocumentID < out[j].DocumentID
	})
	return out
}

func lexicalTargetTermStatistics(documents []lexicalTargetDocument, term string) (int, int) {
	documentFrequency, termFrequency := 0, 0
	for _, document := range documents {
		matched := false
		for _, terms := range document.Fields {
			for _, value := range terms {
				if value == term {
					termFrequency++
					matched = true
				}
			}
		}
		if matched {
			documentFrequency++
		}
	}
	return documentFrequency, termFrequency
}

func cloneLexicalTargetDocuments(documents []lexicalTargetDocument) []lexicalTargetDocument {
	out := make([]lexicalTargetDocument, len(documents))
	for index, document := range documents {
		out[index] = lexicalTargetDocument{ID: document.ID, Fields: make(map[string][]string, len(document.Fields))}
		for fieldID, terms := range document.Fields {
			out[index].Fields[fieldID] = append([]string(nil), terms...)
		}
	}
	return out
}

func loadLexicalTargetFixture(t *testing.T) lexicalTargetFixture {
	t.Helper()
	path := filepath.Join("testdata", "lexical_target_contract_v1.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var fixture lexicalTargetFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	return fixture
}
