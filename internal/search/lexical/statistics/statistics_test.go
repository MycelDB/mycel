package statistics

import (
	"errors"
	"reflect"
	"testing"

	lexicalcodec "github.com/myceldb/mycel/internal/search/lexical/codec"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

func TestAccumulatorAddUpdateDeleteEqualsFullRecomputation(t *testing.T) {
	binding := statisticsBinding()
	first := contribution("00000000-0000-4000-8000-000000000081", 8, binding,
		field("00000000-0000-4000-8000-000000000070", true, true, map[string]uint32{"graph": 1}),
		field("00000000-0000-4000-8000-000000000071", true, true, map[string]uint32{"graph": 2, "memory": 1}),
	)
	second := contribution("00000000-0000-4000-8000-000000000082", 9, binding,
		field("00000000-0000-4000-8000-000000000070", true, true, map[string]uint32{"graph": 1, "memory": 1}),
	)
	accumulator, err := New(binding)
	if err != nil {
		t.Fatal(err)
	}
	if err := accumulator.Apply(first); err != nil {
		t.Fatal(err)
	}
	if err := accumulator.Apply(second); err != nil {
		t.Fatal(err)
	}
	initial := accumulator.Snapshot()
	if initial.LiveDocuments != 2 || initial.FieldRecords != 3 || initial.Terms != 4 || initial.Postings != 5 || initial.Positions != 6 || initial.Offsets != 6 {
		t.Fatalf("initial statistics = %+v", initial)
	}
	if got := globalTerm(t, initial, "graph"); got.DocumentFrequency != 2 || got.TermFrequency != 4 {
		t.Fatalf("graph statistics = %+v", got)
	}

	replacement := contribution(first.DocumentID, 9, binding,
		field("00000000-0000-4000-8000-000000000070", true, true, map[string]uint32{"graph": 1}),
		field("00000000-0000-4000-8000-000000000071", true, true, map[string]uint32{"storage": 1}),
	)
	if err := accumulator.Apply(replacement); err != nil {
		t.Fatal(err)
	}
	full, _ := New(binding)
	_ = full.Apply(replacement)
	_ = full.Apply(second)
	if !reflect.DeepEqual(accumulator.Snapshot(), full.Snapshot()) {
		t.Fatalf("incremental update differs\nincremental=%+v\nfull=%+v", accumulator.Snapshot(), full.Snapshot())
	}
	if err := accumulator.Delete(first.DocumentID); err != nil {
		t.Fatal(err)
	}
	onlySecond, _ := New(binding)
	_ = onlySecond.Apply(second)
	if !reflect.DeepEqual(accumulator.Snapshot(), onlySecond.Snapshot()) {
		t.Fatalf("incremental delete differs\nincremental=%+v\nfull=%+v", accumulator.Snapshot(), onlySecond.Snapshot())
	}
}

func TestAccumulatorMoveTransfersBetweenSeparatePopulationStatistics(t *testing.T) {
	sourceBinding := statisticsBinding()
	destinationBinding := sourceBinding
	destinationBinding.SecurityPopulationID = "00000000-0000-4000-8000-000000000120"
	destinationBinding.SecurityPopulationVersionID = "00000000-0000-4000-8000-000000000121"
	destinationBinding.MembershipPolicyFingerprint = digest64("4")
	source, _ := New(sourceBinding)
	destination, _ := New(destinationBinding)
	value := contribution("00000000-0000-4000-8000-000000000081", 8, sourceBinding, field("00000000-0000-4000-8000-000000000070", true, true, map[string]uint32{"graph": 1}))
	if err := source.Apply(value); err != nil {
		t.Fatal(err)
	}
	if err := source.MoveTo(value.DocumentID, destination); err != nil {
		t.Fatal(err)
	}
	expected, _ := New(destinationBinding)
	value.Binding = destinationBinding
	_ = expected.Apply(value)
	if source.Snapshot().LiveDocuments != 0 || !reflect.DeepEqual(destination.Snapshot(), expected.Snapshot()) {
		t.Fatalf("move statistics source=%+v destination=%+v expected=%+v", source.Snapshot(), destination.Snapshot(), expected.Snapshot())
	}
}

func TestAccumulatorRejectsMixedSecurityPopulation(t *testing.T) {
	binding := statisticsBinding()
	accumulator, err := New(binding)
	if err != nil {
		t.Fatal(err)
	}
	mixed := binding
	mixed.SecurityPopulationVersionID = "00000000-0000-4000-8000-000000000112"
	err = accumulator.Apply(contribution("00000000-0000-4000-8000-000000000081", 8, mixed, field("00000000-0000-4000-8000-000000000070", true, true, map[string]uint32{"graph": 1})))
	if !errors.Is(err, ErrIncompatible) {
		t.Fatalf("mixed population error = %v", err)
	}
}

func TestFromSnapshotUsesForwardInventory(t *testing.T) {
	binding := statisticsBinding()
	expectedAccumulator, _ := New(binding)
	value := contribution("00000000-0000-4000-8000-000000000081", 8, binding, field("00000000-0000-4000-8000-000000000070", true, false, map[string]uint32{"graph": 2, "memory": 1}))
	_ = expectedAccumulator.Apply(value)
	expected := expectedAccumulator.Snapshot()
	snapshot := lexicaltarget.Snapshot{
		Documents:  []lexicaltarget.DocumentRecord{{LocalID: 1, DocumentID: value.DocumentID, SourceRevision: 8}},
		Fields:     []lexicaltarget.FieldRecord{{DocumentID: 1, LexicalFieldID: value.Fields[0].LexicalFieldID, Length: 3, EmitPositions: true, Values: []lexicaltarget.ValueRecord{{Ordinal: 0, SourceRevision: 8, TokenCount: 3}}}},
		Index:      lexicalcodec.Index{Forward: []lexicalcodec.ForwardValue{{DocumentID: 1, LexicalFieldID: value.Fields[0].LexicalFieldID, ValueOrdinal: 0, FieldLength: 3, Terms: []lexicalcodec.TermFrequency{{Term: "graph", Frequency: 2}, {Term: "memory", Frequency: 1}}}}},
		Statistics: expected,
	}
	accumulator, err := FromSnapshot(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(accumulator.Snapshot(), expected) {
		t.Fatalf("snapshot statistics differ\ngot=%+v\nwant=%+v", accumulator.Snapshot(), expected)
	}
}

func statisticsBinding() lexicaltarget.Binding {
	return lexicaltarget.Binding{IndexStructuralFingerprint: digest64("1"), DocumentPlanFingerprint: digest64("2"), DomainID: "00000000-0000-4000-8000-000000000010", SecurityPopulationID: "00000000-0000-4000-8000-000000000110", SecurityPopulationVersionID: "00000000-0000-4000-8000-000000000111", MembershipPolicyFingerprint: digest64("3"), SourceRevision: 9}
}

func contribution(id string, revision uint64, binding lexicaltarget.Binding, fields ...FieldContribution) DocumentContribution {
	return DocumentContribution{DocumentID: id, SourceRevision: revision, Binding: binding, Fields: fields}
}

func field(id string, positions, offsets bool, terms map[string]uint32) FieldContribution {
	var length uint32
	for _, frequency := range terms {
		length += frequency
	}
	return FieldContribution{LexicalFieldID: id, Length: length, EmitPositions: positions, EmitOffsets: offsets, Terms: terms}
}

func globalTerm(t *testing.T, value lexicaltarget.Statistics, term string) lexicaltarget.TermStatistics {
	t.Helper()
	for _, candidate := range value.GlobalTerms {
		if candidate.Term == term {
			return candidate
		}
	}
	t.Fatalf("term %q was not found", term)
	return lexicaltarget.TermStatistics{}
}

func digest64(suffix string) string {
	return "000000000000000000000000000000000000000000000000000000000000000" + suffix
}
