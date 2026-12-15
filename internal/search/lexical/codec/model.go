// Package codec owns the deterministic, non-serving Phase 7 lexical term,
// posting, position, offset, and forward-inventory codecs.
package codec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
)

var (
	ErrInvalid      = errors.New("lexical codec: invalid value")
	ErrIncompatible = errors.New("lexical codec: incompatible version")
)

type IndexedDocument struct {
	LocalID  uint32
	Document lexicaldocument.Document
}

type Occurrence struct {
	ValueOrdinal uint32 `json:"value_ordinal"`
	Position     uint32 `json:"position,omitempty"`
	StartByte    uint32 `json:"start_byte,omitempty"`
	EndByte      uint32 `json:"end_byte,omitempty"`
}

type Posting struct {
	DocumentID   uint32       `json:"document_id"`
	FieldLength  uint32       `json:"field_length"`
	HasPositions bool         `json:"has_positions"`
	HasOffsets   bool         `json:"has_offsets"`
	Occurrences  []Occurrence `json:"occurrences"`
}

func (p Posting) Frequency() uint32 { return uint32(len(p.Occurrences)) }

type TermEntry struct {
	LexicalFieldID string    `json:"lexical_field_id"`
	Term           string    `json:"term"`
	Postings       []Posting `json:"postings"`
}

type TermFrequency struct {
	Term      string `json:"term"`
	Frequency uint32 `json:"frequency"`
}

type ForwardValue struct {
	DocumentID     uint32          `json:"document_id"`
	LexicalFieldID string          `json:"lexical_field_id"`
	ValueOrdinal   uint32          `json:"value_ordinal"`
	FieldLength    uint32          `json:"field_length"`
	Terms          []TermFrequency `json:"terms"`
}

type Index struct {
	Terms         []TermEntry    `json:"terms"`
	Forward       []ForwardValue `json:"forward"`
	HasOffsets    bool           `json:"has_offsets"`
	PostingCount  uint64         `json:"posting_count"`
	PositionCount uint64         `json:"position_count"`
	OffsetCount   uint64         `json:"offset_count"`
}

type termKey struct {
	field string
	term  string
}

type postingKey struct {
	termKey
	documentID uint32
}

type postingBuilder struct {
	fieldLength  uint32
	hasPositions bool
	hasOffsets   bool
	occurrences  []Occurrence
}

func Build(documents []IndexedDocument) (Index, error) {
	return BuildContext(context.Background(), documents)
}

func BuildContext(ctx context.Context, documents []IndexedDocument) (Index, error) {
	if err := ctx.Err(); err != nil {
		return Index{}, err
	}
	if len(documents) > int(lexicalsegment.MaximumDocuments) {
		return Index{}, fmt.Errorf("%w: document count exceeds %d", ErrInvalid, lexicalsegment.MaximumDocuments)
	}
	postings := make(map[postingKey]*postingBuilder)
	termKeys := make(map[termKey]struct{})
	forward := make([]ForwardValue, 0)
	seenDocuments := make(map[uint32]struct{}, len(documents))
	lexicalFields := make(map[string]struct{})
	var positionCount uint64
	var hasOffsets bool
	for _, indexed := range documents {
		if err := ctx.Err(); err != nil {
			return Index{}, err
		}
		if indexed.LocalID == 0 {
			return Index{}, fmt.Errorf("%w: local document id zero is reserved", ErrInvalid)
		}
		if _, duplicate := seenDocuments[indexed.LocalID]; duplicate {
			return Index{}, fmt.Errorf("%w: duplicate local document id %d", ErrInvalid, indexed.LocalID)
		}
		seenDocuments[indexed.LocalID] = struct{}{}
		if len(indexed.Document.Fields) > int(lexicalsegment.MaximumFieldsPerDocument) {
			return Index{}, fmt.Errorf("%w: fields per document exceed %d", ErrInvalid, lexicalsegment.MaximumFieldsPerDocument)
		}
		seenFields := make(map[string]struct{}, len(indexed.Document.Fields))
		var documentTokens, documentBytes uint64
		for _, field := range indexed.Document.Fields {
			if err := ctx.Err(); err != nil {
				return Index{}, err
			}
			fieldID, err := canonicalUUID(field.LexicalFieldID)
			if err != nil {
				return Index{}, fmt.Errorf("%w: lexical field id: %v", ErrInvalid, err)
			}
			if _, duplicate := seenFields[fieldID]; duplicate {
				return Index{}, fmt.Errorf("%w: duplicate lexical field %s in document %d", ErrInvalid, fieldID, indexed.LocalID)
			}
			seenFields[fieldID] = struct{}{}
			lexicalFields[fieldID] = struct{}{}
			if len(lexicalFields) > int(lexicalsegment.MaximumLexicalFields) {
				return Index{}, fmt.Errorf("%w: lexical field count exceeds %d", ErrInvalid, lexicalsegment.MaximumLexicalFields)
			}
			if len(field.Values) > int(lexicalsegment.MaximumValuesPerField) {
				return Index{}, fmt.Errorf("%w: values per field exceed %d", ErrInvalid, lexicalsegment.MaximumValuesPerField)
			}
			hasOffsets = hasOffsets || field.EmitOffsets
			var computedFieldLength uint64
			for valueIndex, value := range field.Values {
				if err := ctx.Err(); err != nil {
					return Index{}, err
				}
				if value.Ordinal != uint32(valueIndex) {
					return Index{}, fmt.Errorf("%w: value ordinals must be contiguous", ErrInvalid)
				}
				frequencies := make(map[string]uint32)
				for _, token := range value.Tokens {
					if err := ctx.Err(); err != nil {
						return Index{}, err
					}
					if !utf8.ValidString(token.Term) || token.Term == "" || len(token.Term) > int(lexicalsegment.MaximumNormalizedTermBytes) {
						return Index{}, fmt.Errorf("%w: normalized term is empty, invalid, or too large", ErrInvalid)
					}
					if field.EmitOffsets && token.EndByte < token.StartByte {
						return Index{}, fmt.Errorf("%w: token offset is inverted", ErrInvalid)
					}
					key := termKey{field: fieldID, term: token.Term}
					postingID := postingKey{termKey: key, documentID: indexed.LocalID}
					builder := postings[postingID]
					if builder == nil {
						builder = &postingBuilder{fieldLength: field.Length, hasPositions: field.EmitPositions, hasOffsets: field.EmitOffsets}
						postings[postingID] = builder
					}
					var occurrence Occurrence
					if field.EmitPositions || field.EmitOffsets {
						occurrence.ValueOrdinal = value.Ordinal
					}
					if field.EmitPositions {
						occurrence.Position = token.Position
					}
					if field.EmitOffsets {
						occurrence.StartByte, occurrence.EndByte = token.StartByte, token.EndByte
					}
					builder.occurrences = append(builder.occurrences, occurrence)
					termKeys[key] = struct{}{}
					frequencies[token.Term]++
					computedFieldLength++
					documentTokens++
					if documentTokens > uint64(lexicalsegment.MaximumTokensPerDocument) {
						return Index{}, fmt.Errorf("%w: tokens per document exceed %d", ErrInvalid, lexicalsegment.MaximumTokensPerDocument)
					}
					if field.EmitPositions {
						positionCount++
					}
					documentBytes += uint64(len(token.Term)) + 48
					if positionCount > lexicalsegment.MaximumPositions || documentBytes > lexicalsegment.MaximumMutableDocumentBytes {
						return Index{}, fmt.Errorf("%w: token inventory exceeds the accepted bound", ErrInvalid)
					}
				}
				terms := make([]TermFrequency, 0, len(frequencies))
				for term, frequency := range frequencies {
					terms = append(terms, TermFrequency{Term: term, Frequency: frequency})
				}
				sort.Slice(terms, func(i, j int) bool { return terms[i].Term < terms[j].Term })
				forward = append(forward, ForwardValue{DocumentID: indexed.LocalID, LexicalFieldID: fieldID, ValueOrdinal: value.Ordinal, FieldLength: uint32(len(value.Tokens)), Terms: terms})
			}
			if computedFieldLength != uint64(field.Length) {
				return Index{}, fmt.Errorf("%w: field length mismatch for %s", ErrInvalid, fieldID)
			}
		}
	}

	keys := make([]termKey, 0, len(termKeys))
	for key := range termKeys {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return compareTermKey(keys[i], keys[j]) < 0 })
	index := Index{Terms: make([]TermEntry, 0, len(keys)), Forward: forward, HasOffsets: hasOffsets, PositionCount: positionCount}
	for _, key := range keys {
		entry := TermEntry{LexicalFieldID: key.field, Term: key.term}
		for postingID, builder := range postings {
			if postingID.termKey != key {
				continue
			}
			occurrences := append([]Occurrence(nil), builder.occurrences...)
			sort.SliceStable(occurrences, func(i, j int) bool {
				if occurrences[i].ValueOrdinal != occurrences[j].ValueOrdinal {
					return occurrences[i].ValueOrdinal < occurrences[j].ValueOrdinal
				}
				if occurrences[i].Position != occurrences[j].Position {
					return occurrences[i].Position < occurrences[j].Position
				}
				if occurrences[i].StartByte != occurrences[j].StartByte {
					return occurrences[i].StartByte < occurrences[j].StartByte
				}
				return occurrences[i].EndByte < occurrences[j].EndByte
			})
			entry.Postings = append(entry.Postings, Posting{DocumentID: postingID.documentID, FieldLength: builder.fieldLength, HasPositions: builder.hasPositions, HasOffsets: builder.hasOffsets, Occurrences: occurrences})
		}
		sort.Slice(entry.Postings, func(i, j int) bool { return entry.Postings[i].DocumentID < entry.Postings[j].DocumentID })
		index.PostingCount += uint64(len(entry.Postings))
		if index.PostingCount > lexicalsegment.MaximumPostings {
			return Index{}, fmt.Errorf("%w: posting count exceeds %d", ErrInvalid, lexicalsegment.MaximumPostings)
		}
		for _, posting := range entry.Postings {
			if posting.HasOffsets {
				index.OffsetCount += uint64(posting.Frequency())
			}
		}
		index.Terms = append(index.Terms, entry)
	}
	sort.Slice(index.Forward, func(i, j int) bool {
		left, right := index.Forward[i], index.Forward[j]
		if left.DocumentID != right.DocumentID {
			return left.DocumentID < right.DocumentID
		}
		leftID, _ := uuid.Parse(left.LexicalFieldID)
		rightID, _ := uuid.Parse(right.LexicalFieldID)
		if comparison := bytes.Compare(leftID[:], rightID[:]); comparison != 0 {
			return comparison < 0
		}
		return left.ValueOrdinal < right.ValueOrdinal
	})
	return index, nil
}

func Validate(index Index) error {
	var previous termKey
	var postings, positions, offsets uint64
	lexicalFields := make(map[string]struct{})
	for termIndex, entry := range index.Terms {
		fieldID, err := canonicalUUID(entry.LexicalFieldID)
		if err != nil || fieldID != entry.LexicalFieldID || !utf8.ValidString(entry.Term) || entry.Term == "" || len(entry.Term) > int(lexicalsegment.MaximumNormalizedTermBytes) {
			return fmt.Errorf("%w: invalid canonical term entry", ErrInvalid)
		}
		lexicalFields[entry.LexicalFieldID] = struct{}{}
		if len(lexicalFields) > int(lexicalsegment.MaximumLexicalFields) {
			return fmt.Errorf("%w: lexical field count exceeds %d", ErrInvalid, lexicalsegment.MaximumLexicalFields)
		}
		key := termKey{field: entry.LexicalFieldID, term: entry.Term}
		if termIndex > 0 && compareTermKey(previous, key) >= 0 {
			return fmt.Errorf("%w: dictionary is not strictly sorted", ErrInvalid)
		}
		previous = key
		var previousDocument uint32
		for postingIndex, posting := range entry.Postings {
			if posting.DocumentID == 0 || posting.Frequency() == 0 || posting.Frequency() > lexicalsegment.MaximumPositionsPerPosting || posting.FieldLength < posting.Frequency() {
				return fmt.Errorf("%w: invalid posting", ErrInvalid)
			}
			if postingIndex > 0 && posting.DocumentID <= previousDocument {
				return fmt.Errorf("%w: postings are not strictly sorted", ErrInvalid)
			}
			previousDocument = posting.DocumentID
			if err := validateOccurrences(posting); err != nil {
				return err
			}
			postings++
			if posting.HasPositions {
				positions += uint64(posting.Frequency())
			}
			if posting.HasOffsets {
				offsets += uint64(posting.Frequency())
			}
		}
	}
	if postings != index.PostingCount || positions != index.PositionCount || offsets != index.OffsetCount || (!index.HasOffsets && offsets != 0) || postings > lexicalsegment.MaximumPostings || positions > lexicalsegment.MaximumPositions || offsets > lexicalsegment.MaximumPositions {
		return fmt.Errorf("%w: aggregate posting counts mismatch", ErrInvalid)
	}
	return validateForward(index.Forward)
}

func validateForward(values []ForwardValue) error {
	if uint64(len(values)) > lexicalsegment.MaximumPositions {
		return fmt.Errorf("%w: forward inventory count", ErrInvalid)
	}
	var previousDocument, previousOrdinal uint32
	var previousField [16]byte
	lexicalFields := make(map[string]struct{})
	for valueIndex, value := range values {
		fieldID, err := uuid.Parse(value.LexicalFieldID)
		if err != nil || fieldID == uuid.Nil || fieldID.String() != value.LexicalFieldID || value.DocumentID == 0 || value.ValueOrdinal >= lexicalsegment.MaximumValuesPerField {
			return fmt.Errorf("%w: forward identity", ErrInvalid)
		}
		lexicalFields[value.LexicalFieldID] = struct{}{}
		if len(lexicalFields) > int(lexicalsegment.MaximumLexicalFields) {
			return fmt.Errorf("%w: lexical field count exceeds %d", ErrInvalid, lexicalsegment.MaximumLexicalFields)
		}
		if valueIndex > 0 {
			comparison := bytes.Compare(previousField[:], fieldID[:])
			if value.DocumentID < previousDocument || value.DocumentID == previousDocument && (comparison > 0 || comparison == 0 && value.ValueOrdinal <= previousOrdinal) {
				return fmt.Errorf("%w: forward inventory order", ErrInvalid)
			}
		}
		var frequencyTotal uint64
		var previousTerm string
		for termIndex, term := range value.Terms {
			if !utf8.ValidString(term.Term) || term.Term == "" || len(term.Term) > int(lexicalsegment.MaximumNormalizedTermBytes) || term.Frequency == 0 || termIndex > 0 && term.Term <= previousTerm {
				return fmt.Errorf("%w: forward term inventory", ErrInvalid)
			}
			frequencyTotal += uint64(term.Frequency)
			previousTerm = term.Term
		}
		if frequencyTotal != uint64(value.FieldLength) {
			return fmt.Errorf("%w: forward field length", ErrInvalid)
		}
		previousDocument, previousField, previousOrdinal = value.DocumentID, [16]byte(fieldID), value.ValueOrdinal
	}
	return nil
}

func validateOccurrences(posting Posting) error {
	var previousValue, previousPosition, previousStart uint32
	for index, occurrence := range posting.Occurrences {
		if index > 0 && occurrence.ValueOrdinal < previousValue {
			return fmt.Errorf("%w: occurrence values are not sorted", ErrInvalid)
		}
		if occurrence.ValueOrdinal == previousValue {
			if posting.HasPositions && index > 0 && occurrence.Position < previousPosition {
				return fmt.Errorf("%w: positions are not sorted", ErrInvalid)
			}
			if posting.HasOffsets && index > 0 && occurrence.StartByte < previousStart {
				return fmt.Errorf("%w: offsets are not sorted", ErrInvalid)
			}
		}
		if posting.HasOffsets && occurrence.EndByte < occurrence.StartByte {
			return fmt.Errorf("%w: occurrence offset is inverted", ErrInvalid)
		}
		previousValue, previousPosition, previousStart = occurrence.ValueOrdinal, occurrence.Position, occurrence.StartByte
	}
	return nil
}

func compareTermKey(left, right termKey) int {
	leftID, _ := uuid.Parse(left.field)
	rightID, _ := uuid.Parse(right.field)
	if comparison := bytes.Compare(leftID[:], rightID[:]); comparison != 0 {
		return comparison
	}
	return bytes.Compare([]byte(left.term), []byte(right.term))
}

func canonicalUUID(value string) (string, error) {
	id, err := uuid.Parse(strings.TrimSpace(value))
	if err != nil || id == uuid.Nil {
		return "", errors.New("UUID is required")
	}
	return id.String(), nil
}
