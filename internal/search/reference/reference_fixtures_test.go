package reference_test

import (
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"testing"
)

type retrievalFixture struct {
	SchemaVersion     int                 `json:"schema_version"`
	Float32Conversion []float32Case       `json:"float32_conversion"`
	VectorCases       []vectorCase        `json:"vector_cases"`
	BM25              bm25Case            `json:"bm25"`
	BM25F             bm25fCase           `json:"bm25f"`
	LexicalMatching   lexicalMatchingCase `json:"lexical_matching"`
	GraphFiltering    graphFilteringCase  `json:"graph_filtering"`
	RRF               rrfCase             `json:"rrf"`
	Mixed             mixedCase           `json:"mixed"`
}

type float32Case struct {
	Name         string `json:"name"`
	Input        string `json:"input"`
	ExpectedBits string `json:"expected_bits"`
}

type vectorCase struct {
	Name          string            `json:"name"`
	Metric        string            `json:"metric"`
	Query         []float64         `json:"query"`
	Candidates    []vectorCandidate `json:"candidates"`
	ExpectedOrder []string          `json:"expected_order"`
}

type vectorCandidate struct {
	ID            string    `json:"id"`
	Vector        []float64 `json:"vector"`
	ExpectedScore float64   `json:"expected_score"`
}

type bm25Case struct {
	CorpusDocuments   int            `json:"corpus_documents"`
	DocumentFrequency int            `json:"document_frequency"`
	AverageLength     float64        `json:"average_length"`
	K1                float64        `json:"k1"`
	B                 float64        `json:"b"`
	Documents         []bm25Document `json:"documents"`
	ExpectedOrder     []string       `json:"expected_order"`
}

type bm25Document struct {
	ID            string  `json:"id"`
	TermFrequency float64 `json:"term_frequency"`
	Length        float64 `json:"length"`
	ExpectedScore float64 `json:"expected_score"`
}

type bm25fCase struct {
	CorpusDocuments   int             `json:"corpus_documents"`
	DocumentFrequency int             `json:"document_frequency"`
	K1                float64         `json:"k1"`
	Fields            []bm25fField    `json:"fields"`
	Documents         []bm25fDocument `json:"documents"`
	ExpectedOrder     []string        `json:"expected_order"`
}

type bm25fField struct {
	Name          string  `json:"name"`
	Weight        float64 `json:"weight"`
	B             float64 `json:"b"`
	AverageLength float64 `json:"average_length"`
}

type bm25fDocument struct {
	ID              string             `json:"id"`
	TermFrequencies map[string]float64 `json:"term_frequencies"`
	Lengths         map[string]float64 `json:"lengths"`
	ExpectedScore   float64            `json:"expected_score"`
}

type lexicalMatchingCase struct {
	Documents []lexicalDocument `json:"documents"`
	Cases     []lexicalCase     `json:"cases"`
}

type lexicalDocument struct {
	ID   string   `json:"id"`
	Text []string `json:"text"`
	Tags []string `json:"tags"`
}

type lexicalCase struct {
	Name        string            `json:"name"`
	Expression  lexicalExpression `json:"expression"`
	ExpectedIDs []string          `json:"expected_ids"`
}

type lexicalExpression struct {
	Kind     string              `json:"kind"`
	Field    string              `json:"field"`
	Value    string              `json:"value"`
	Values   []string            `json:"values"`
	Children []lexicalExpression `json:"children"`
	Child    *lexicalExpression  `json:"child"`
}

type graphFilteringCase struct {
	Entities []graphEntity `json:"entities"`
	Cases    []graphCase   `json:"cases"`
}

type graphEntity struct {
	ID         string            `json:"id"`
	Labels     []string          `json:"labels"`
	Properties map[string]string `json:"properties"`
}

type graphCase struct {
	Name           string            `json:"name"`
	RequiredLabel  string            `json:"required_label"`
	PropertyEquals map[string]string `json:"property_equals"`
	ExpectedIDs    []string          `json:"expected_ids"`
}

type rrfCase struct {
	RankConstant   float64            `json:"rank_constant"`
	Paths          []rrfPath          `json:"paths"`
	ExpectedScores map[string]float64 `json:"expected_scores"`
	ExpectedOrder  []string           `json:"expected_order"`
}

type rrfPath struct {
	Name   string   `json:"name"`
	Weight float64  `json:"weight"`
	IDs    []string `json:"ids"`
}

type mixedCase struct {
	Name           string             `json:"name"`
	RankConstant   float64            `json:"rank_constant"`
	Paths          []rrfPath          `json:"paths"`
	Entities       []graphEntity      `json:"entities"`
	RequiredLabel  string             `json:"required_label"`
	PropertyEquals map[string]string  `json:"property_equals"`
	ExpectedScores map[string]float64 `json:"expected_scores"`
	ExpectedOrder  []string           `json:"expected_order"`
}

type scoredIdentity struct {
	ID    string
	Score float64
}

func TestRetrievalReferenceFixture(t *testing.T) {
	fixture := loadRetrievalFixture(t)
	if fixture.SchemaVersion != 1 {
		t.Fatalf("schema version = %d, want 1", fixture.SchemaVersion)
	}

	t.Run("float32 conversion", func(t *testing.T) { testFloat32Conversions(t, fixture.Float32Conversion) })
	t.Run("vectors", func(t *testing.T) { testVectorCases(t, fixture.VectorCases) })
	t.Run("bm25", func(t *testing.T) { testBM25(t, fixture.BM25) })
	t.Run("bm25f", func(t *testing.T) { testBM25F(t, fixture.BM25F) })
	t.Run("lexical matching", func(t *testing.T) { testLexicalMatching(t, fixture.LexicalMatching) })
	t.Run("graph filtering", func(t *testing.T) { testGraphFiltering(t, fixture.GraphFiltering) })
	t.Run("weighted rrf", func(t *testing.T) { testRRF(t, fixture.RRF) })
	t.Run("mixed graph filtered rrf", func(t *testing.T) { testMixed(t, fixture.Mixed) })
}

func testFloat32Conversions(t *testing.T, cases []float32Case) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			value, err := strconv.ParseFloat(tc.Input, 64)
			if err != nil {
				t.Fatalf("parse input: %v", err)
			}
			bits := math.Float32bits(float32(value))
			got := make([]byte, 4)
			got[0] = byte(bits >> 24)
			got[1] = byte(bits >> 16)
			got[2] = byte(bits >> 8)
			got[3] = byte(bits)
			if hex.EncodeToString(got) != tc.ExpectedBits {
				t.Fatalf("bits = %s, want %s", hex.EncodeToString(got), tc.ExpectedBits)
			}
		})
	}
}

func testVectorCases(t *testing.T, cases []vectorCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			query := canonicalVector(tc.Query)
			scores := make([]scoredIdentity, 0, len(tc.Candidates))
			for _, candidate := range tc.Candidates {
				vector := canonicalVector(candidate.Vector)
				if len(query) != len(vector) {
					t.Fatalf("candidate %s dimension mismatch", candidate.ID)
				}
				score := canonicalVectorScore(tc.Metric, query, vector)
				assertClose(t, score, candidate.ExpectedScore, 1e-15)
				scores = append(scores, scoredIdentity{ID: candidate.ID, Score: score})
			}
			sortScores(scores)
			if got := scoreIDs(scores); !reflect.DeepEqual(got, tc.ExpectedOrder) {
				t.Fatalf("order = %v, want %v", got, tc.ExpectedOrder)
			}
		})
	}
}

func testBM25(t *testing.T, fixture bm25Case) {
	t.Helper()
	idf := positiveIDF(float64(fixture.CorpusDocuments), float64(fixture.DocumentFrequency))
	scores := make([]scoredIdentity, 0, len(fixture.Documents))
	for _, document := range fixture.Documents {
		score := 0.0
		if document.TermFrequency > 0 {
			denominator := document.TermFrequency + fixture.K1*(1-fixture.B+fixture.B*document.Length/fixture.AverageLength)
			score = idf * (document.TermFrequency * (fixture.K1 + 1)) / denominator
		}
		assertClose(t, score, document.ExpectedScore, 1e-15)
		scores = append(scores, scoredIdentity{ID: document.ID, Score: score})
	}
	sortScores(scores)
	if got := scoreIDs(scores); !reflect.DeepEqual(got, fixture.ExpectedOrder) {
		t.Fatalf("order = %v, want %v", got, fixture.ExpectedOrder)
	}
}

func testBM25F(t *testing.T, fixture bm25fCase) {
	t.Helper()
	idf := positiveIDF(float64(fixture.CorpusDocuments), float64(fixture.DocumentFrequency))
	scores := make([]scoredIdentity, 0, len(fixture.Documents))
	for _, document := range fixture.Documents {
		combined := 0.0
		for _, field := range fixture.Fields {
			frequency, ok := document.TermFrequencies[field.Name]
			if !ok {
				t.Fatalf("document %s missing frequency for %s", document.ID, field.Name)
			}
			length, ok := document.Lengths[field.Name]
			if !ok {
				t.Fatalf("document %s missing length for %s", document.ID, field.Name)
			}
			combined += field.Weight * frequency / (1 - field.B + field.B*length/field.AverageLength)
		}
		score := 0.0
		if combined > 0 {
			score = idf * (combined * (fixture.K1 + 1)) / (combined + fixture.K1)
		}
		assertClose(t, score, document.ExpectedScore, 1e-15)
		scores = append(scores, scoredIdentity{ID: document.ID, Score: score})
	}
	sortScores(scores)
	if got := scoreIDs(scores); !reflect.DeepEqual(got, fixture.ExpectedOrder) {
		t.Fatalf("order = %v, want %v", got, fixture.ExpectedOrder)
	}
}

func testLexicalMatching(t *testing.T, fixture lexicalMatchingCase) {
	t.Helper()
	for _, tc := range fixture.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			var got []string
			for _, document := range fixture.Documents {
				if matchesLexical(document, tc.Expression) {
					got = append(got, document.ID)
				}
			}
			if !reflect.DeepEqual(got, tc.ExpectedIDs) {
				t.Fatalf("ids = %v, want %v", got, tc.ExpectedIDs)
			}
		})
	}
}

func testGraphFiltering(t *testing.T, fixture graphFilteringCase) {
	t.Helper()
	for _, tc := range fixture.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			var got []string
			for _, entity := range fixture.Entities {
				if !contains(entity.Labels, tc.RequiredLabel) {
					continue
				}
				if graphEntityMatches(entity, tc.RequiredLabel, tc.PropertyEquals) {
					got = append(got, entity.ID)
				}
			}
			if !reflect.DeepEqual(got, tc.ExpectedIDs) {
				t.Fatalf("ids = %v, want %v", got, tc.ExpectedIDs)
			}
		})
	}
}

func testMixed(t *testing.T, fixture mixedCase) {
	t.Helper()
	allowed := map[string]struct{}{}
	for _, entity := range fixture.Entities {
		if graphEntityMatches(entity, fixture.RequiredLabel, fixture.PropertyEquals) {
			allowed[entity.ID] = struct{}{}
		}
	}
	scores := make(map[string]float64)
	for _, path := range fixture.Paths {
		for index, id := range path.IDs {
			if _, ok := allowed[id]; !ok {
				continue
			}
			scores[id] += path.Weight / (fixture.RankConstant + float64(index+1))
		}
	}
	ordered := make([]scoredIdentity, 0, len(scores))
	for id, score := range scores {
		expected, ok := fixture.ExpectedScores[id]
		if !ok {
			t.Fatalf("missing expected mixed score for %s", id)
		}
		assertClose(t, score, expected, 1e-18)
		ordered = append(ordered, scoredIdentity{ID: id, Score: score})
	}
	sortScores(ordered)
	if got := scoreIDs(ordered); !reflect.DeepEqual(got, fixture.ExpectedOrder) {
		t.Fatalf("order = %v, want %v", got, fixture.ExpectedOrder)
	}
}

func graphEntityMatches(entity graphEntity, requiredLabel string, properties map[string]string) bool {
	if !contains(entity.Labels, requiredLabel) {
		return false
	}
	for key, expected := range properties {
		if entity.Properties[key] != expected {
			return false
		}
	}
	return true
}

func testRRF(t *testing.T, fixture rrfCase) {
	t.Helper()
	scores := make(map[string]float64)
	for _, path := range fixture.Paths {
		for index, id := range path.IDs {
			rank := float64(index + 1)
			scores[id] += path.Weight / (fixture.RankConstant + rank)
		}
	}
	ordered := make([]scoredIdentity, 0, len(scores))
	for id, score := range scores {
		expected, ok := fixture.ExpectedScores[id]
		if !ok {
			t.Fatalf("missing expected score for %s", id)
		}
		assertClose(t, score, expected, 1e-18)
		ordered = append(ordered, scoredIdentity{ID: id, Score: score})
	}
	sortScores(ordered)
	if got := scoreIDs(ordered); !reflect.DeepEqual(got, fixture.ExpectedOrder) {
		t.Fatalf("order = %v, want %v", got, fixture.ExpectedOrder)
	}
}

func canonicalVector(values []float64) []float64 {
	result := make([]float64, len(values))
	for index, value := range values {
		result[index] = float64(float32(value))
	}
	return result
}

func canonicalVectorScore(metric string, query, candidate []float64) float64 {
	switch metric {
	case "inner_product":
		sum := 0.0
		for index := range query {
			sum = math.FMA(query[index], candidate[index], sum)
		}
		return canonicalZero(sum)
	case "negative_squared_l2":
		distance := 0.0
		for index := range query {
			delta := query[index] - candidate[index]
			distance = math.FMA(delta, delta, distance)
		}
		return canonicalZero(-distance)
	case "cosine":
		dot := 0.0
		queryNorm := 0.0
		candidateNorm := 0.0
		for index := range query {
			dot = math.FMA(query[index], candidate[index], dot)
			queryNorm = math.FMA(query[index], query[index], queryNorm)
			candidateNorm = math.FMA(candidate[index], candidate[index], candidateNorm)
		}
		return canonicalZero(dot / (math.Sqrt(queryNorm) * math.Sqrt(candidateNorm)))
	default:
		panic("unsupported fixture metric " + metric)
	}
}

func positiveIDF(documents, documentFrequency float64) float64 {
	return math.Log(1 + (documents-documentFrequency+0.5)/(documentFrequency+0.5))
}

func matchesLexical(document lexicalDocument, expression lexicalExpression) bool {
	switch expression.Kind {
	case "term":
		return contains(lexicalField(document, expression.Field), expression.Value)
	case "phrase":
		return containsSequence(lexicalField(document, expression.Field), expression.Values)
	case "and":
		for _, child := range expression.Children {
			if !matchesLexical(document, child) {
				return false
			}
		}
		return true
	case "or":
		for _, child := range expression.Children {
			if matchesLexical(document, child) {
				return true
			}
		}
		return false
	case "not":
		return expression.Child != nil && !matchesLexical(document, *expression.Child)
	default:
		return false
	}
}

func lexicalField(document lexicalDocument, field string) []string {
	switch field {
	case "text":
		return document.Text
	case "tags":
		return document.Tags
	default:
		return nil
	}
}

func contains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func containsSequence(values, sequence []string) bool {
	if len(sequence) == 0 || len(sequence) > len(values) {
		return false
	}
	for start := 0; start <= len(values)-len(sequence); start++ {
		if reflect.DeepEqual(values[start:start+len(sequence)], sequence) {
			return true
		}
	}
	return false
}

func sortScores(scores []scoredIdentity) {
	sort.Slice(scores, func(i, j int) bool {
		if scores[i].Score == scores[j].Score {
			return scores[i].ID < scores[j].ID
		}
		return scores[i].Score > scores[j].Score
	})
}

func scoreIDs(scores []scoredIdentity) []string {
	ids := make([]string, len(scores))
	for index, score := range scores {
		ids[index] = score.ID
	}
	return ids
}

func canonicalZero(value float64) float64 {
	if value == 0 {
		return 0
	}
	return value
}

func assertClose(t *testing.T, got, want, tolerance float64) {
	t.Helper()
	if math.Abs(got-want) > tolerance {
		t.Fatalf("score = %.18g, want %.18g (tolerance %.3g)", got, want, tolerance)
	}
}

func loadRetrievalFixture(t *testing.T) retrievalFixture {
	t.Helper()
	path := filepath.Join("testdata", "retrieval_reference_v1.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var fixture retrievalFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	return fixture
}
