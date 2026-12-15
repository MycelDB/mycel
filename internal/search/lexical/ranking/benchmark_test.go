package ranking

import (
	"fmt"
	"testing"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
)

func BenchmarkExactBM25_1000Documents(b *testing.B) {
	documents := benchmarkRankingDocuments(1000)
	benchmarkExactBM25(b, documents, [][]lexicaldocument.Document{documents})
}

func BenchmarkExactBM25_1000Documents100Segments(b *testing.B) {
	documents := benchmarkRankingDocuments(1000)
	groups := make([][]lexicaldocument.Document, 100)
	for index := range groups {
		groups[index] = documents[index*10 : (index+1)*10]
	}
	benchmarkExactBM25(b, documents, groups)
}

func benchmarkExactBM25(b *testing.B, documents []lexicaldocument.Document, groups [][]lexicaldocument.Document) {
	b.Helper()
	corpus := targetCorpus(b, groups)
	eligible := make([]string, len(documents))
	for index := range documents {
		eligible[index] = documents[index].ID
	}
	request := SearchRequest{Expression: Term("graph"), EligibleDocumentIDs: eligible, Ranking: indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25}}
	b.ReportAllocs()
	b.ResetTimer()
	for iteration := 0; iteration < b.N; iteration++ {
		response, err := corpus.Search(request)
		if err != nil {
			b.Fatal(err)
		}
		if len(response.Results) != 1000 {
			b.Fatalf("result count = %d", len(response.Results))
		}
	}
}

func benchmarkRankingDocuments(count int) []lexicaldocument.Document {
	template := rankingDocuments(true)[0]
	documents := make([]lexicaldocument.Document, count)
	for index := 0; index < count; index++ {
		document := template
		document.ID = uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("ranking-benchmark-document-%d", index))).String()
		document.OwnerID = uuid.NewSHA1(uuid.NameSpaceURL, []byte(fmt.Sprintf("ranking-benchmark-owner-%d", index))).String()
		document.Fields = append([]lexicaldocument.Field(nil), template.Fields...)
		for fieldIndex := range document.Fields {
			document.Fields[fieldIndex].Values = append([]lexicaldocument.AnalyzedValue(nil), template.Fields[fieldIndex].Values...)
			for valueIndex := range document.Fields[fieldIndex].Values {
				document.Fields[fieldIndex].Values[valueIndex].Tokens = append([]lexicalanalyzer.PipelineToken(nil), template.Fields[fieldIndex].Values[valueIndex].Tokens...)
			}
		}
		documents[index] = document
	}
	return documents
}
