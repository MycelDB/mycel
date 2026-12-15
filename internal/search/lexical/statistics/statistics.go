// Package statistics maintains exact Phase 7 lexical corpus statistics from
// source-free forward inventories.
package statistics

import (
	"bytes"
	"errors"
	"fmt"
	"sort"

	"github.com/google/uuid"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

var (
	ErrIncompatible = errors.New("lexical statistics: incompatible population")
	ErrInvalid      = errors.New("lexical statistics: invalid contribution")
)

type FieldContribution struct {
	LexicalFieldID string
	Length         uint32
	EmitPositions  bool
	EmitOffsets    bool
	Terms          map[string]uint32
}

type DocumentContribution struct {
	DocumentID     string
	SourceRevision uint64
	Binding        lexicaltarget.Binding
	Fields         []FieldContribution
}

type termCounter struct {
	documentFrequency uint64
	termFrequency     uint64
}

type fieldTermKey struct {
	fieldID string
	term    string
}

type fieldCounter struct {
	documents uint64
	length    uint64
}

type Accumulator struct {
	binding      lexicaltarget.Binding
	documents    map[string]DocumentContribution
	fields       map[string]fieldCounter
	fieldTerms   map[fieldTermKey]termCounter
	globalTerms  map[string]termCounter
	fieldRecords uint64
	positions    uint64
	offsets      uint64
}

func New(binding lexicaltarget.Binding) (*Accumulator, error) {
	binding = binding.Normalized()
	if err := binding.Validate(); err != nil {
		return nil, err
	}
	return &Accumulator{binding: binding, documents: make(map[string]DocumentContribution), fields: make(map[string]fieldCounter), fieldTerms: make(map[fieldTermKey]termCounter), globalTerms: make(map[string]termCounter)}, nil
}

func (a *Accumulator) Apply(value DocumentContribution) error {
	if a == nil {
		return ErrInvalid
	}
	normalized, err := normalizeContribution(value)
	if err != nil {
		return err
	}
	if normalized.Binding != a.binding {
		return ErrIncompatible
	}
	if normalized.SourceRevision > a.binding.SourceRevision {
		return fmt.Errorf("%w: source revision exceeds generation fence", ErrIncompatible)
	}
	if previous, ok := a.documents[normalized.DocumentID]; ok {
		a.subtract(previous)
	}
	a.add(normalized)
	a.documents[normalized.DocumentID] = cloneContribution(normalized)
	return nil
}

// MoveTo transfers one document contribution between independently bound
// populations without ever combining their shared statistics.
func (a *Accumulator) MoveTo(documentID string, destination *Accumulator) error {
	if a == nil || destination == nil {
		return ErrInvalid
	}
	id, err := uuid.Parse(documentID)
	if err != nil || id == uuid.Nil {
		return fmt.Errorf("%w: document identity", ErrInvalid)
	}
	if a == destination {
		return nil
	}
	canonical := id.String()
	value, ok := a.documents[canonical]
	if !ok {
		return nil
	}
	moved := cloneContribution(value)
	moved.Binding = destination.binding
	if err := destination.Apply(moved); err != nil {
		return err
	}
	a.subtract(value)
	delete(a.documents, canonical)
	return nil
}

func (a *Accumulator) Delete(documentID string) error {
	if a == nil {
		return ErrInvalid
	}
	id, err := uuid.Parse(documentID)
	if err != nil || id == uuid.Nil {
		return fmt.Errorf("%w: document identity", ErrInvalid)
	}
	canonical := id.String()
	if previous, ok := a.documents[canonical]; ok {
		a.subtract(previous)
		delete(a.documents, canonical)
	}
	return nil
}

func (a *Accumulator) Snapshot() lexicaltarget.Statistics {
	if a == nil {
		return lexicaltarget.Statistics{}
	}
	value := lexicaltarget.Statistics{Binding: a.binding, LiveDocuments: uint64(len(a.documents)), FieldRecords: a.fieldRecords, Terms: uint64(len(a.fieldTerms)), Positions: a.positions, Offsets: a.offsets}
	for _, counter := range a.fieldTerms {
		value.Postings += counter.documentFrequency
	}
	for fieldID, counter := range a.fields {
		value.Fields = append(value.Fields, lexicaltarget.FieldStatistics{LexicalFieldID: fieldID, DocumentCount: counter.documents, TotalLength: counter.length})
	}
	sort.Slice(value.Fields, func(i, j int) bool { return uuidLess(value.Fields[i].LexicalFieldID, value.Fields[j].LexicalFieldID) })
	for term, counter := range a.globalTerms {
		value.GlobalTerms = append(value.GlobalTerms, lexicaltarget.TermStatistics{Term: term, DocumentFrequency: counter.documentFrequency, TermFrequency: counter.termFrequency})
	}
	sort.Slice(value.GlobalTerms, func(i, j int) bool { return value.GlobalTerms[i].Term < value.GlobalTerms[j].Term })
	for key, counter := range a.fieldTerms {
		value.FieldTerms = append(value.FieldTerms, lexicaltarget.FieldTermStatistics{LexicalFieldID: key.fieldID, Term: key.term, DocumentFrequency: counter.documentFrequency, TermFrequency: counter.termFrequency})
	}
	sort.Slice(value.FieldTerms, func(i, j int) bool {
		if value.FieldTerms[i].LexicalFieldID != value.FieldTerms[j].LexicalFieldID {
			return uuidLess(value.FieldTerms[i].LexicalFieldID, value.FieldTerms[j].LexicalFieldID)
		}
		return value.FieldTerms[i].Term < value.FieldTerms[j].Term
	})
	return value
}

func Contributions(snapshot lexicaltarget.Snapshot) ([]DocumentContribution, error) {
	binding := snapshot.Statistics.Binding.Normalized()
	if err := binding.Validate(); err != nil {
		return nil, err
	}
	documents := make(map[uint32]lexicaltarget.DocumentRecord, len(snapshot.Documents))
	for _, document := range snapshot.Documents {
		documents[document.LocalID] = document
	}
	type fieldLocation struct {
		document *DocumentContribution
		index    int
	}
	fields := make(map[struct {
		documentID uint32
		fieldID    string
	}]fieldLocation, len(snapshot.Fields))
	out := make(map[uint32]*DocumentContribution, len(snapshot.Documents))
	for _, document := range snapshot.Documents {
		out[document.LocalID] = &DocumentContribution{DocumentID: document.DocumentID, SourceRevision: document.SourceRevision, Binding: binding}
	}
	for _, field := range snapshot.Fields {
		document, ok := documents[field.DocumentID]
		if !ok {
			return nil, fmt.Errorf("%w: field document binding", ErrInvalid)
		}
		contribution := FieldContribution{LexicalFieldID: field.LexicalFieldID, Length: field.Length, EmitPositions: field.EmitPositions, EmitOffsets: field.EmitOffsets, Terms: make(map[string]uint32)}
		out[field.DocumentID].Fields = append(out[field.DocumentID].Fields, contribution)
		fields[struct {
			documentID uint32
			fieldID    string
		}{field.DocumentID, field.LexicalFieldID}] = fieldLocation{document: out[field.DocumentID], index: len(out[field.DocumentID].Fields) - 1}
		if document.SourceRevision > binding.SourceRevision {
			return nil, ErrIncompatible
		}
	}
	for _, inventory := range snapshot.Index.Forward {
		location, ok := fields[struct {
			documentID uint32
			fieldID    string
		}{inventory.DocumentID, inventory.LexicalFieldID}]
		if !ok {
			return nil, fmt.Errorf("%w: forward field binding", ErrInvalid)
		}
		field := &location.document.Fields[location.index]
		for _, term := range inventory.Terms {
			if uint64(field.Terms[term.Term])+uint64(term.Frequency) > uint64(^uint32(0)) {
				return nil, fmt.Errorf("%w: term frequency overflow", ErrInvalid)
			}
			field.Terms[term.Term] += term.Frequency
		}
	}
	values := make([]DocumentContribution, 0, len(out))
	for _, document := range out {
		sort.Slice(document.Fields, func(i, j int) bool {
			return uuidLess(document.Fields[i].LexicalFieldID, document.Fields[j].LexicalFieldID)
		})
		values = append(values, *document)
	}
	sort.Slice(values, func(i, j int) bool { return uuidLess(values[i].DocumentID, values[j].DocumentID) })
	return values, nil
}

func FromSnapshot(snapshot lexicaltarget.Snapshot) (*Accumulator, error) {
	accumulator, err := New(snapshot.Statistics.Binding)
	if err != nil {
		return nil, err
	}
	contributions, err := Contributions(snapshot)
	if err != nil {
		return nil, err
	}
	for _, contribution := range contributions {
		if err := accumulator.Apply(contribution); err != nil {
			return nil, err
		}
	}
	return accumulator, nil
}

func (a *Accumulator) add(value DocumentContribution) {
	global := make(map[string]uint64)
	for _, field := range value.Fields {
		fieldCounter := a.fields[field.LexicalFieldID]
		fieldCounter.documents++
		fieldCounter.length += uint64(field.Length)
		a.fields[field.LexicalFieldID] = fieldCounter
		a.fieldRecords++
		if field.EmitPositions {
			a.positions += uint64(field.Length)
		}
		if field.EmitOffsets {
			a.offsets += uint64(field.Length)
		}
		for term, frequency := range field.Terms {
			key := fieldTermKey{fieldID: field.LexicalFieldID, term: term}
			counter := a.fieldTerms[key]
			counter.documentFrequency++
			counter.termFrequency += uint64(frequency)
			a.fieldTerms[key] = counter
			global[term] += uint64(frequency)
		}
	}
	for term, frequency := range global {
		counter := a.globalTerms[term]
		counter.documentFrequency++
		counter.termFrequency += frequency
		a.globalTerms[term] = counter
	}
}

func (a *Accumulator) subtract(value DocumentContribution) {
	global := make(map[string]uint64)
	for _, field := range value.Fields {
		fieldCounter := a.fields[field.LexicalFieldID]
		fieldCounter.documents--
		fieldCounter.length -= uint64(field.Length)
		if fieldCounter.documents == 0 {
			delete(a.fields, field.LexicalFieldID)
		} else {
			a.fields[field.LexicalFieldID] = fieldCounter
		}
		a.fieldRecords--
		if field.EmitPositions {
			a.positions -= uint64(field.Length)
		}
		if field.EmitOffsets {
			a.offsets -= uint64(field.Length)
		}
		for term, frequency := range field.Terms {
			key := fieldTermKey{fieldID: field.LexicalFieldID, term: term}
			counter := a.fieldTerms[key]
			counter.documentFrequency--
			counter.termFrequency -= uint64(frequency)
			if counter.documentFrequency == 0 {
				delete(a.fieldTerms, key)
			} else {
				a.fieldTerms[key] = counter
			}
			global[term] += uint64(frequency)
		}
	}
	for term, frequency := range global {
		counter := a.globalTerms[term]
		counter.documentFrequency--
		counter.termFrequency -= frequency
		if counter.documentFrequency == 0 {
			delete(a.globalTerms, term)
		} else {
			a.globalTerms[term] = counter
		}
	}
}

func normalizeContribution(value DocumentContribution) (DocumentContribution, error) {
	id, err := uuid.Parse(value.DocumentID)
	if err != nil || id == uuid.Nil || value.SourceRevision == 0 {
		return DocumentContribution{}, fmt.Errorf("%w: document identity or revision", ErrInvalid)
	}
	value.DocumentID = id.String()
	value.Binding = value.Binding.Normalized()
	if err := value.Binding.Validate(); err != nil {
		return DocumentContribution{}, err
	}
	seenFields := make(map[string]struct{}, len(value.Fields))
	for index := range value.Fields {
		fieldID, err := uuid.Parse(value.Fields[index].LexicalFieldID)
		if err != nil || fieldID == uuid.Nil {
			return DocumentContribution{}, fmt.Errorf("%w: lexical field identity", ErrInvalid)
		}
		value.Fields[index].LexicalFieldID = fieldID.String()
		if _, duplicate := seenFields[value.Fields[index].LexicalFieldID]; duplicate {
			return DocumentContribution{}, fmt.Errorf("%w: duplicate lexical field", ErrInvalid)
		}
		seenFields[value.Fields[index].LexicalFieldID] = struct{}{}
		var total uint64
		terms := make(map[string]uint32, len(value.Fields[index].Terms))
		for term, frequency := range value.Fields[index].Terms {
			if term == "" || frequency == 0 {
				return DocumentContribution{}, fmt.Errorf("%w: term inventory", ErrInvalid)
			}
			terms[term] = frequency
			total += uint64(frequency)
		}
		if total != uint64(value.Fields[index].Length) {
			return DocumentContribution{}, fmt.Errorf("%w: field length", ErrInvalid)
		}
		value.Fields[index].Terms = terms
	}
	sort.Slice(value.Fields, func(i, j int) bool { return uuidLess(value.Fields[i].LexicalFieldID, value.Fields[j].LexicalFieldID) })
	return value, nil
}

func cloneContribution(value DocumentContribution) DocumentContribution {
	out := value
	out.Fields = make([]FieldContribution, len(value.Fields))
	for index, field := range value.Fields {
		out.Fields[index] = field
		out.Fields[index].Terms = make(map[string]uint32, len(field.Terms))
		for term, frequency := range field.Terms {
			out.Fields[index].Terms[term] = frequency
		}
	}
	return out
}

func uuidLess(left, right string) bool {
	leftID, leftErr := uuid.Parse(left)
	rightID, rightErr := uuid.Parse(right)
	if leftErr != nil || rightErr != nil {
		return left < right
	}
	return bytes.Compare(leftID[:], rightID[:]) < 0
}
