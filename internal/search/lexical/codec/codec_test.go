package codec

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"reflect"
	"testing"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
)

func TestBuildContextPropagatesCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := BuildContext(ctx, codecDocuments(1)); err != context.Canceled {
		t.Fatalf("BuildContext() error = %v", err)
	}
}

func TestReferenceAndProductionCodecsAreEquivalent(t *testing.T) {
	documents := codecDocuments(260)
	index, err := Build(documents)
	if err != nil {
		t.Fatal(err)
	}
	reference, err := EncodeReference(index)
	if err != nil {
		t.Fatal(err)
	}
	referenceIndex, err := DecodeReference(reference)
	if err != nil {
		t.Fatal(err)
	}
	referenceSecond, err := EncodeReference(index)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(reference.Dictionary, referenceSecond.Dictionary) || !bytes.Equal(reference.Postings, referenceSecond.Postings) || !bytes.Equal(reference.Positions, referenceSecond.Positions) || !bytes.Equal(reference.Offsets, referenceSecond.Offsets) || !bytes.Equal(reference.Forward, referenceSecond.Forward) {
		t.Fatal("reference codec bytes are not deterministic")
	}
	production, err := EncodeProduction(index)
	if err != nil {
		t.Fatal(err)
	}
	productionIndex, err := DecodeProduction(production)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(referenceIndex, productionIndex) || !reflect.DeepEqual(index, productionIndex) {
		t.Fatalf("codec results differ\nreference=%+v\nproduction=%+v", referenceIndex, productionIndex)
	}
	if production.BlockCount != 3 {
		t.Fatalf("block count = %d, want 3", production.BlockCount)
	}
	second, err := EncodeProduction(index)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(production.Dictionary, second.Dictionary) || !bytes.Equal(production.Postings, second.Postings) || !bytes.Equal(production.Positions, second.Positions) || !bytes.Equal(production.Offsets, second.Offsets) || !bytes.Equal(production.Forward, second.Forward) {
		t.Fatal("production codec bytes are not deterministic")
	}
}

func TestProductionPostingBlockBounds(t *testing.T) {
	index, err := Build(codecDocuments(260))
	if err != nil {
		t.Fatal(err)
	}
	sections, err := EncodeProduction(index)
	if err != nil {
		t.Fatal(err)
	}
	dictionary, err := DecodeDictionary(sections.Dictionary)
	if err != nil {
		t.Fatal(err)
	}
	if len(dictionary) != 1 || dictionary[0].BlockCount != 3 || dictionary[0].PostingCount != 260 {
		t.Fatalf("dictionary = %+v", dictionary)
	}
	stream := sections.Postings[dictionary[0].PostingOffset : dictionary[0].PostingOffset+dictionary[0].PostingLength]
	postings, blocks, err := DecodePostingStream(stream, 260, 3)
	if err != nil {
		t.Fatal(err)
	}
	if blocks != 3 || len(postings) != 260 || postings[0].DocumentID != 1 || postings[259].DocumentID != 260 {
		t.Fatalf("decoded postings = %d blocks=%d first=%d last=%d", len(postings), blocks, postings[0].DocumentID, postings[len(postings)-1].DocumentID)
	}
	reader := bytes.NewReader(stream)
	wantCounts := []int{128, 128, 4}
	wantFirst := []uint32{1, 129, 257}
	for index := range wantCounts {
		length, err := binary.ReadUvarint(reader)
		if err != nil || length > uint64(reader.Len()) {
			t.Fatalf("block %d length=%d err=%v", index, length, err)
		}
		raw := make([]byte, int(length))
		if _, err := io.ReadFull(reader, raw); err != nil {
			t.Fatal(err)
		}
		block, err := DecodePostingBlock(raw)
		if err != nil {
			t.Fatal(err)
		}
		if len(block.Postings) != wantCounts[index] || block.FirstDocumentID != wantFirst[index] || block.Postings[0].DocumentID != wantFirst[index] {
			t.Fatalf("independent block %d = %+v", index, block)
		}
	}
	if reader.Len() != 0 {
		t.Fatalf("unread posting bytes = %d", reader.Len())
	}
}

func TestReferenceAndProductionPreserveEmissionModes(t *testing.T) {
	for _, mode := range []struct {
		name      string
		positions bool
		offsets   bool
	}{{"frequencies", false, false}, {"positions", true, false}, {"offsets", false, true}, {"positions-and-offsets", true, true}} {
		t.Run(mode.name, func(t *testing.T) {
			documents := codecDocuments(2)
			for index := range documents {
				documents[index].Document.Fields[0].EmitPositions = mode.positions
				documents[index].Document.Fields[0].EmitOffsets = mode.offsets
			}
			index, err := Build(documents)
			if err != nil {
				t.Fatal(err)
			}
			reference, err := EncodeReference(index)
			if err != nil {
				t.Fatal(err)
			}
			referenceIndex, err := DecodeReference(reference)
			if err != nil {
				t.Fatal(err)
			}
			production, err := EncodeProduction(index)
			if err != nil {
				t.Fatal(err)
			}
			productionIndex, err := DecodeProduction(production)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(index, referenceIndex) || !reflect.DeepEqual(index, productionIndex) || (len(production.Offsets) != 0) != mode.offsets {
				t.Fatalf("emission mode drifted: source=%+v reference=%+v production=%+v", index, referenceIndex, productionIndex)
			}
		})
	}
}

func TestReferenceAndProductionPreserveConfiguredEmptyOffsetStream(t *testing.T) {
	documents := codecDocuments(1)
	documents[0].Document.Fields[0].Length = 0
	documents[0].Document.Fields[0].Values[0].Tokens = nil
	index, err := Build(documents)
	if err != nil {
		t.Fatal(err)
	}
	if !index.HasOffsets || index.OffsetCount != 0 {
		t.Fatalf("source index offsets = %t/%d", index.HasOffsets, index.OffsetCount)
	}
	reference, err := EncodeReference(index)
	if err != nil {
		t.Fatal(err)
	}
	referenceIndex, err := DecodeReference(reference)
	if err != nil {
		t.Fatal(err)
	}
	production, err := EncodeProduction(index)
	if err != nil {
		t.Fatal(err)
	}
	productionIndex, err := DecodeProduction(production)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(index, referenceIndex) || !reflect.DeepEqual(index, productionIndex) || len(production.Offsets) == 0 {
		t.Fatalf("empty configured offset stream drifted: source=%+v reference=%+v production=%+v", index, referenceIndex, productionIndex)
	}
}

func TestProductionCodecRejectsCorruptLengthsAndVarints(t *testing.T) {
	index, err := Build(codecDocuments(2))
	if err != nil {
		t.Fatal(err)
	}
	sections, err := EncodeProduction(index)
	if err != nil {
		t.Fatal(err)
	}
	unknownVersion := sections
	unknownVersion.Dictionary = append([]byte(nil), sections.Dictionary...)
	binary.LittleEndian.PutUint16(unknownVersion.Dictionary[0:2], productionCodecVersion+1)
	if _, err := DecodeProduction(unknownVersion); !IsIncompatible(err) {
		t.Fatalf("DecodeProduction() version error = %v", err)
	}
	corrupt := sections
	corrupt.Dictionary = append([]byte(nil), sections.Dictionary...)
	corrupt.Dictionary[len(corrupt.Dictionary)-1] = 0x80
	if _, err := DecodeProduction(corrupt); err == nil {
		t.Fatal("DecodeProduction() accepted a truncated varint")
	}
	corrupt = sections
	corrupt.Postings = append([]byte(nil), sections.Postings...)
	corrupt.Postings[postingsHeaderBytes] = 0xff
	if _, err := DecodeProduction(corrupt); err == nil {
		t.Fatal("DecodeProduction() accepted a corrupt posting block length")
	}
}

func FuzzDecodeProductionNeverPanics(f *testing.F) {
	index, err := Build(codecDocuments(2))
	if err != nil {
		f.Fatal(err)
	}
	sections, err := EncodeProduction(index)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(sections.Dictionary, sections.Postings, sections.Positions, sections.Offsets, sections.Forward)
	f.Add([]byte{1}, []byte{2}, []byte{3}, []byte{4}, []byte{5})
	f.Fuzz(func(t *testing.T, dictionary, postings, positions, offsets, forward []byte) {
		_, _ = DecodeProduction(ProductionSections{Dictionary: dictionary, Postings: postings, Positions: positions, Offsets: offsets, Forward: forward})
	})
}

func codecDocuments(count int) []IndexedDocument {
	fieldID := uuid.MustParse("00000000-0000-4000-8000-000000000070").String()
	out := make([]IndexedDocument, count)
	for index := range out {
		ownerID := uuid.NewSHA1(uuid.NameSpaceURL, []byte{byte(index >> 8), byte(index)}).String()
		tokens := []lexicalanalyzer.PipelineToken{{Term: "graph", Position: 0, PositionIncrement: 1, StartByte: 0, EndByte: 5}}
		if index == 0 {
			tokens = append(tokens, lexicalanalyzer.PipelineToken{Term: "graph", Position: 2, PositionIncrement: 2, StartByte: 7, EndByte: 12})
		}
		out[index] = IndexedDocument{LocalID: uint32(index + 1), Document: lexicaldocument.Document{
			ID: uuid.NewSHA1(uuid.NameSpaceOID, []byte(ownerID)).String(), ProjectionID: uuid.NewString(), OwnerKind: derivedmodel.EntityKindNode, OwnerID: ownerID, DomainID: uuid.NewString(), SourceRevision: 7,
			Fields: []lexicaldocument.Field{{LexicalFieldID: fieldID, SourceFieldID: uuid.NewString(), IndexAnalyzerVersionID: uuid.NewString(), SearchAnalyzerVersionID: uuid.NewString(), IndexAnalyzerCompatibilityFingerprint: digestString("index"), SearchAnalyzerCompatibilityFingerprint: digestString("search"), EmitPositions: true, EmitOffsets: true, Length: uint32(len(tokens)), Values: []lexicaldocument.AnalyzedValue{{Ordinal: 0, SourceRevision: 7, Tokens: tokens}}}},
		}}
	}
	return out
}

func digestString(seed string) string {
	return "0000000000000000000000000000000000000000000000000000000000000000"[:64-len(seed)] + seed
}
