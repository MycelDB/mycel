package codec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// ReferenceSections is an intentionally uncompressed, deterministic oracle.
// It keeps dictionary, posting, position, offset, and forward data separate so
// production codecs can be compared without sharing their encoding logic.
type ReferenceSections struct {
	Dictionary []byte
	Postings   []byte
	Positions  []byte
	Offsets    []byte
	Forward    []byte
}

type referenceDictionary struct {
	HasOffsets bool            `json:"has_offsets"`
	Terms      []referenceTerm `json:"terms"`
}

type referenceTerm struct {
	LexicalFieldID string `json:"lexical_field_id"`
	Term           string `json:"term"`
	PostingCount   int    `json:"posting_count"`
}

type referencePosting struct {
	TermIndex    int    `json:"term_index"`
	PostingIndex int    `json:"posting_index"`
	DocumentID   uint32 `json:"document_id"`
	FieldLength  uint32 `json:"field_length"`
	Frequency    uint32 `json:"frequency"`
	HasPositions bool   `json:"has_positions"`
	HasOffsets   bool   `json:"has_offsets"`
}

type referencePosition struct {
	TermIndex    int    `json:"term_index"`
	PostingIndex int    `json:"posting_index"`
	ValueOrdinal uint32 `json:"value_ordinal"`
	Position     uint32 `json:"position"`
}

type referenceOffset struct {
	TermIndex    int    `json:"term_index"`
	PostingIndex int    `json:"posting_index"`
	ValueOrdinal uint32 `json:"value_ordinal"`
	StartByte    uint32 `json:"start_byte"`
	EndByte      uint32 `json:"end_byte"`
}

func EncodeReference(index Index) (ReferenceSections, error) {
	if err := Validate(index); err != nil {
		return ReferenceSections{}, err
	}
	terms := make([]referenceTerm, 0, len(index.Terms))
	postings := make([]referencePosting, 0, index.PostingCount)
	positions := make([]referencePosition, 0, index.PositionCount)
	offsets := make([]referenceOffset, 0, index.OffsetCount)
	for termIndex, entry := range index.Terms {
		terms = append(terms, referenceTerm{LexicalFieldID: entry.LexicalFieldID, Term: entry.Term, PostingCount: len(entry.Postings)})
		for postingIndex, posting := range entry.Postings {
			postings = append(postings, referencePosting{TermIndex: termIndex, PostingIndex: postingIndex, DocumentID: posting.DocumentID, FieldLength: posting.FieldLength, Frequency: posting.Frequency(), HasPositions: posting.HasPositions, HasOffsets: posting.HasOffsets})
			for _, occurrence := range posting.Occurrences {
				if posting.HasPositions {
					positions = append(positions, referencePosition{TermIndex: termIndex, PostingIndex: postingIndex, ValueOrdinal: occurrence.ValueOrdinal, Position: occurrence.Position})
				}
				if posting.HasOffsets {
					offsets = append(offsets, referenceOffset{TermIndex: termIndex, PostingIndex: postingIndex, ValueOrdinal: occurrence.ValueOrdinal, StartByte: occurrence.StartByte, EndByte: occurrence.EndByte})
				}
			}
		}
	}
	encode := func(value any) ([]byte, error) {
		payload, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		return append(payload, '\n'), nil
	}
	var result ReferenceSections
	var err error
	if result.Dictionary, err = encode(referenceDictionary{HasOffsets: index.HasOffsets, Terms: terms}); err != nil {
		return ReferenceSections{}, err
	}
	if result.Postings, err = encode(postings); err != nil {
		return ReferenceSections{}, err
	}
	if result.Positions, err = encode(positions); err != nil {
		return ReferenceSections{}, err
	}
	if result.Offsets, err = encode(offsets); err != nil {
		return ReferenceSections{}, err
	}
	if result.Forward, err = encode(index.Forward); err != nil {
		return ReferenceSections{}, err
	}
	return result, nil
}

func DecodeReference(sections ReferenceSections) (Index, error) {
	decode := func(payload []byte, target any) error {
		decoder := json.NewDecoder(bytes.NewReader(payload))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(target); err != nil {
			return err
		}
		var trailing any
		if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
			if err == nil {
				return fmt.Errorf("%w: trailing reference value", ErrInvalid)
			}
			return err
		}
		return nil
	}
	var dictionary referenceDictionary
	var postings []referencePosting
	var positions []referencePosition
	var offsets []referenceOffset
	var forward []ForwardValue
	for _, target := range []struct {
		name string
		data []byte
		out  any
	}{
		{"dictionary", sections.Dictionary, &dictionary},
		{"postings", sections.Postings, &postings},
		{"positions", sections.Positions, &positions},
		{"offsets", sections.Offsets, &offsets},
		{"forward", sections.Forward, &forward},
	} {
		if err := decode(target.data, target.out); err != nil {
			return Index{}, fmt.Errorf("%w: decode reference %s: %v", ErrInvalid, target.name, err)
		}
	}
	index := Index{Terms: make([]TermEntry, len(dictionary.Terms)), Forward: forward, HasOffsets: dictionary.HasOffsets}
	for termIndex, term := range dictionary.Terms {
		if term.PostingCount < 0 {
			return Index{}, fmt.Errorf("%w: negative reference posting count", ErrInvalid)
		}
		index.Terms[termIndex] = TermEntry{LexicalFieldID: term.LexicalFieldID, Term: term.Term, Postings: make([]Posting, term.PostingCount)}
	}
	for _, value := range postings {
		if value.TermIndex < 0 || value.TermIndex >= len(index.Terms) || value.PostingIndex < 0 || value.PostingIndex >= len(index.Terms[value.TermIndex].Postings) || value.Frequency == 0 {
			return Index{}, fmt.Errorf("%w: reference posting reference", ErrInvalid)
		}
		posting := &index.Terms[value.TermIndex].Postings[value.PostingIndex]
		posting.DocumentID, posting.FieldLength, posting.HasPositions, posting.HasOffsets = value.DocumentID, value.FieldLength, value.HasPositions, value.HasOffsets
		posting.Occurrences = make([]Occurrence, value.Frequency)
		index.PostingCount++
	}
	positionOrdinals := make(map[[2]int]int)
	for _, value := range positions {
		key := [2]int{value.TermIndex, value.PostingIndex}
		posting, err := referencePostingAt(&index, key)
		if err != nil || !posting.HasPositions {
			return Index{}, fmt.Errorf("%w: reference position reference", ErrInvalid)
		}
		ordinal := positionOrdinals[key]
		if ordinal >= len(posting.Occurrences) {
			return Index{}, fmt.Errorf("%w: too many reference positions", ErrInvalid)
		}
		posting.Occurrences[ordinal].ValueOrdinal = value.ValueOrdinal
		posting.Occurrences[ordinal].Position = value.Position
		positionOrdinals[key] = ordinal + 1
		index.PositionCount++
	}
	offsetOrdinals := make(map[[2]int]int)
	for _, value := range offsets {
		key := [2]int{value.TermIndex, value.PostingIndex}
		posting, err := referencePostingAt(&index, key)
		if err != nil || !posting.HasOffsets {
			return Index{}, fmt.Errorf("%w: reference offset reference", ErrInvalid)
		}
		ordinal := offsetOrdinals[key]
		if ordinal >= len(posting.Occurrences) {
			return Index{}, fmt.Errorf("%w: too many reference offsets", ErrInvalid)
		}
		if posting.HasPositions && posting.Occurrences[ordinal].ValueOrdinal != value.ValueOrdinal {
			return Index{}, fmt.Errorf("%w: reference position/offset value mismatch", ErrInvalid)
		}
		posting.Occurrences[ordinal].ValueOrdinal = value.ValueOrdinal
		posting.Occurrences[ordinal].StartByte = value.StartByte
		posting.Occurrences[ordinal].EndByte = value.EndByte
		offsetOrdinals[key] = ordinal + 1
		index.OffsetCount++
	}
	for termIndex := range index.Terms {
		for postingIndex := range index.Terms[termIndex].Postings {
			key := [2]int{termIndex, postingIndex}
			posting := index.Terms[termIndex].Postings[postingIndex]
			if posting.HasPositions && positionOrdinals[key] != len(posting.Occurrences) || posting.HasOffsets && offsetOrdinals[key] != len(posting.Occurrences) {
				return Index{}, fmt.Errorf("%w: incomplete reference occurrence streams", ErrInvalid)
			}
		}
	}
	if err := Validate(index); err != nil {
		return Index{}, err
	}
	return index, nil
}

func referencePostingAt(index *Index, key [2]int) (*Posting, error) {
	if key[0] < 0 || key[0] >= len(index.Terms) || key[1] < 0 || key[1] >= len(index.Terms[key[0]].Postings) {
		return nil, ErrInvalid
	}
	return &index.Terms[key[0]].Postings[key[1]], nil
}
