package target

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
)

func BenchmarkBuildTargetSegment1000(b *testing.B) {
	input := benchmarkBuildInput(1000)
	b.ReportAllocs()
	b.ResetTimer()
	for iteration := 0; iteration < b.N; iteration++ {
		if _, _, err := BuildBytes(context.Background(), input); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkOpenTargetSegment1000(b *testing.B) {
	input := benchmarkBuildInput(1000)
	directory := b.TempDir()
	if err := os.Chmod(directory, 0o700); err != nil {
		b.Fatal(err)
	}
	path := filepath.Join(directory, "benchmark.mycllex")
	metadata, err := WriteFile(context.Background(), path, input)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(metadata.Bytes))
	b.ResetTimer()
	for iteration := 0; iteration < b.N; iteration++ {
		reader, err := Open(context.Background(), path, OpenOptions{ExpectedSHA256: metadata.SHA256, ExpectedBinding: &input.Binding})
		if err != nil {
			b.Fatal(err)
		}
		if err := reader.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkBuildInput(count int) BuildInput {
	input := targetBuildInput()
	template := input.Documents[0]
	input.Documents = make([]lexicaldocument.Document, count)
	for index := 0; index < count; index++ {
		document := template
		document.ID = uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("benchmark-document-%d", index))).String()
		document.OwnerID = uuid.NewSHA1(uuid.NameSpaceURL, []byte(fmt.Sprintf("benchmark-owner-%d", index))).String()
		document.Fields = append([]lexicaldocument.Field(nil), template.Fields...)
		for fieldIndex := range document.Fields {
			document.Fields[fieldIndex].Values = append([]lexicaldocument.AnalyzedValue(nil), template.Fields[fieldIndex].Values...)
			for valueIndex := range document.Fields[fieldIndex].Values {
				document.Fields[fieldIndex].Values[valueIndex].Tokens = append([]lexicalanalyzer.PipelineToken(nil), template.Fields[fieldIndex].Values[valueIndex].Tokens...)
			}
		}
		input.Documents[index] = document
	}
	return input
}
