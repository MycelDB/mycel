package target

import (
	"fmt"
	"reflect"

	lexicalcodec "github.com/myceldb/mycel/internal/search/lexical/codec"
)

type aggregateFieldKey struct {
	documentID uint32
	fieldID    string
}

type aggregateValueKey struct {
	aggregateFieldKey
	ordinal uint32
}

type aggregateTermKey struct {
	aggregateFieldKey
	term string
}

type aggregateValueTermKey struct {
	aggregateValueKey
	term string
}

type aggregateFieldCompatibility struct {
	projectionID                           string
	sourceFieldID                          string
	indexAnalyzerVersionID                 string
	searchAnalyzerVersionID                string
	indexAnalyzerCompatibilityFingerprint  string
	searchAnalyzerCompatibilityFingerprint string
	emitPositions                          bool
	emitOffsets                            bool
}

func validateAggregate(documents []DocumentRecord, fields []FieldRecord, index lexicalcodec.Index, statistics Statistics) error {
	if statistics.LiveDocuments != uint64(len(documents)) || statistics.FieldRecords != uint64(len(fields)) || statistics.Terms != uint64(len(index.Terms)) || statistics.Postings != index.PostingCount || statistics.Positions != index.PositionCount || statistics.Offsets != index.OffsetCount {
		return fmt.Errorf("%w: aggregate statistics counts", ErrIncompatible)
	}
	documentByID := make(map[uint32]DocumentRecord, len(documents))
	for _, document := range documents {
		documentByID[document.LocalID] = document
	}
	fieldByKey := make(map[aggregateFieldKey]FieldRecord, len(fields))
	compatibilityByField := make(map[string]aggregateFieldCompatibility)
	for _, field := range fields {
		key := aggregateFieldKey{documentID: field.DocumentID, fieldID: field.LexicalFieldID}
		if _, duplicate := fieldByKey[key]; duplicate {
			return fmt.Errorf("%w: duplicate aggregate field", ErrCorrupt)
		}
		fieldByKey[key] = field
		document, ok := documentByID[field.DocumentID]
		if !ok {
			return fmt.Errorf("%w: field document binding mismatch", ErrIncompatible)
		}
		for _, value := range field.Values {
			if value.SourceRevision > document.SourceRevision || value.SourceRevision > statistics.Binding.SourceRevision {
				return fmt.Errorf("%w: field value revision exceeds document fence", ErrIncompatible)
			}
		}
		compatibility := aggregateFieldCompatibility{projectionID: document.ProjectionID, sourceFieldID: field.SourceFieldID, indexAnalyzerVersionID: field.IndexAnalyzerVersionID, searchAnalyzerVersionID: field.SearchAnalyzerVersionID, indexAnalyzerCompatibilityFingerprint: field.IndexAnalyzerCompatibilityFingerprint, searchAnalyzerCompatibilityFingerprint: field.SearchAnalyzerCompatibilityFingerprint, emitPositions: field.EmitPositions, emitOffsets: field.EmitOffsets}
		if previous, ok := compatibilityByField[field.LexicalFieldID]; ok && previous != compatibility {
			return fmt.Errorf("%w: lexical field compatibility mismatch", ErrIncompatible)
		}
		compatibilityByField[field.LexicalFieldID] = compatibility
	}

	postingTotals := make(map[aggregateTermKey]uint64)
	exactValueTotals := make(map[aggregateValueTermKey]uint64)
	for _, entry := range index.Terms {
		for _, posting := range entry.Postings {
			fieldKey := aggregateFieldKey{documentID: posting.DocumentID, fieldID: entry.LexicalFieldID}
			field, ok := fieldByKey[fieldKey]
			if !ok || field.Length != posting.FieldLength || field.EmitPositions != posting.HasPositions || field.EmitOffsets != posting.HasOffsets {
				return fmt.Errorf("%w: posting field binding mismatch", ErrIncompatible)
			}
			postingTotals[aggregateTermKey{aggregateFieldKey: fieldKey, term: entry.Term}] = uint64(posting.Frequency())
			if posting.HasPositions || posting.HasOffsets {
				for _, occurrence := range posting.Occurrences {
					key := aggregateValueTermKey{aggregateValueKey: aggregateValueKey{aggregateFieldKey: fieldKey, ordinal: occurrence.ValueOrdinal}, term: entry.Term}
					exactValueTotals[key]++
				}
			}
		}
	}

	forwardByKey := make(map[aggregateValueKey]lexicalcodec.ForwardValue, len(index.Forward))
	forwardTotals := make(map[aggregateTermKey]uint64)
	for _, value := range index.Forward {
		valueKey := aggregateValueKey{aggregateFieldKey: aggregateFieldKey{documentID: value.DocumentID, fieldID: value.LexicalFieldID}, ordinal: value.ValueOrdinal}
		if _, duplicate := forwardByKey[valueKey]; duplicate {
			return fmt.Errorf("%w: duplicate forward inventory", ErrCorrupt)
		}
		forwardByKey[valueKey] = value
		for _, term := range value.Terms {
			termKey := aggregateTermKey{aggregateFieldKey: valueKey.aggregateFieldKey, term: term.Term}
			forwardTotals[termKey] += uint64(term.Frequency)
			exactKey := aggregateValueTermKey{aggregateValueKey: valueKey, term: term.Term}
			if expected, exact := exactValueTotals[exactKey]; exact {
				if expected != uint64(term.Frequency) {
					return fmt.Errorf("%w: forward value term frequency mismatch", ErrIncompatible)
				}
				delete(exactValueTotals, exactKey)
			}
		}
	}
	if !reflect.DeepEqual(postingTotals, forwardTotals) || len(exactValueTotals) != 0 {
		return fmt.Errorf("%w: forward and posting term frequencies disagree", ErrIncompatible)
	}
	for _, field := range fields {
		for _, value := range field.Values {
			key := aggregateValueKey{aggregateFieldKey: aggregateFieldKey{documentID: field.DocumentID, fieldID: field.LexicalFieldID}, ordinal: value.Ordinal}
			forward, ok := forwardByKey[key]
			if !ok || forward.FieldLength != value.TokenCount {
				return fmt.Errorf("%w: forward value boundary mismatch", ErrIncompatible)
			}
			delete(forwardByKey, key)
		}
	}
	if len(forwardByKey) != 0 {
		return fmt.Errorf("%w: unbound forward inventory", ErrIncompatible)
	}
	for _, document := range documents {
		if document.Deleted || document.DomainID != statistics.Binding.DomainID || document.SourceRevision > statistics.Binding.SourceRevision {
			return fmt.Errorf("%w: document state exceeds generation binding", ErrIncompatible)
		}
	}
	expected := buildStatistics(statistics.Binding, documents, fields, index)
	if !reflect.DeepEqual(expected, statistics) {
		return fmt.Errorf("%w: statistics do not match immutable segment contents", ErrIncompatible)
	}
	return nil
}
