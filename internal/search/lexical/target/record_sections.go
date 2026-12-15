package target

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"sort"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
)

func encodeDocumentRecords(records []DocumentRecord) ([]byte, []DocumentRecord, error) {
	ordered := append([]DocumentRecord(nil), records...)
	sort.Slice(ordered, func(i, j int) bool { return uuidBytesLess(ordered[i].DocumentID, ordered[j].DocumentID) })
	var payload bytes.Buffer
	var previousDocument string
	for index := range ordered {
		ordered[index].LocalID = uint32(index + 1)
		ids := []string{ordered[index].DocumentID, ordered[index].ProjectionID, ordered[index].OwnerID, ordered[index].DomainID}
		if index > 0 && !uuidBytesLess(previousDocument, ordered[index].DocumentID) {
			return nil, nil, fmt.Errorf("%w: duplicate document identity", ErrCorrupt)
		}
		rawIDs := make([]uuid.UUID, len(ids))
		for idIndex, value := range ids {
			id, err := uuid.Parse(value)
			if err != nil || id == uuid.Nil {
				return nil, nil, fmt.Errorf("%w: document identity", ErrCorrupt)
			}
			rawIDs[idIndex] = id
		}
		kind := byte(0)
		switch ordered[index].OwnerKind {
		case string(derivedmodel.EntityKindNode):
			kind = 1
		case string(derivedmodel.EntityKindEdge):
			kind = 2
		default:
			return nil, nil, fmt.Errorf("%w: document owner kind", ErrCorrupt)
		}
		if ordered[index].SourceRevision == 0 || ordered[index].Deleted {
			return nil, nil, fmt.Errorf("%w: document revision or state", ErrCorrupt)
		}
		appendUvarint(&payload, uint64(ordered[index].LocalID))
		for _, id := range rawIDs {
			_, _ = payload.Write(id[:])
		}
		_ = payload.WriteByte(kind)
		_ = payload.WriteByte(0)
		_, _ = payload.Write([]byte{0, 0})
		appendUvarint(&payload, ordered[index].SourceRevision)
		previousDocument = ordered[index].DocumentID
	}
	return withSectionHeader(uint64(len(ordered)), payload.Bytes()), ordered, nil
}

func encodeFieldRecords(records []FieldRecord, documentCount uint64) ([]byte, []FieldRecord, error) {
	ordered := append([]FieldRecord(nil), records...)
	for index := range ordered {
		ordered[index].Values = append([]ValueRecord(nil), ordered[index].Values...)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].DocumentID != ordered[j].DocumentID {
			return ordered[i].DocumentID < ordered[j].DocumentID
		}
		return uuidBytesLess(ordered[i].LexicalFieldID, ordered[j].LexicalFieldID)
	})
	if uint64(len(ordered)) > uint64(lexicalsegment.MaximumDocuments)*uint64(lexicalsegment.MaximumFieldsPerDocument) {
		return nil, nil, fmt.Errorf("%w: field record count", ErrAdmission)
	}
	var payload bytes.Buffer
	fieldCounts := make(map[uint32]uint32)
	documentTokens := make(map[uint32]uint64)
	lexicalFields := make(map[string]struct{})
	var previousDocument uint32
	var previousField string
	for index, record := range ordered {
		if record.DocumentID == 0 || uint64(record.DocumentID) > documentCount || index > 0 && (record.DocumentID < previousDocument || record.DocumentID == previousDocument && !uuidBytesLess(previousField, record.LexicalFieldID)) {
			return nil, nil, fmt.Errorf("%w: field order or document binding", ErrCorrupt)
		}
		appendUvarint(&payload, uint64(record.DocumentID))
		for _, value := range []string{record.LexicalFieldID, record.SourceFieldID, record.IndexAnalyzerVersionID, record.SearchAnalyzerVersionID} {
			id, err := uuid.Parse(value)
			if err != nil || id == uuid.Nil {
				return nil, nil, fmt.Errorf("%w: field identity", ErrCorrupt)
			}
			_, _ = payload.Write(id[:])
		}
		for _, value := range []string{record.IndexAnalyzerCompatibilityFingerprint, record.SearchAnalyzerCompatibilityFingerprint} {
			digest, err := hex.DecodeString(value)
			if err != nil || len(digest) != 32 {
				return nil, nil, fmt.Errorf("%w: analyzer compatibility fingerprint", ErrIncompatible)
			}
			_, _ = payload.Write(digest)
		}
		flags := byte(0)
		if record.EmitPositions {
			flags |= 1
		}
		if record.EmitOffsets {
			flags |= 2
		}
		_ = payload.WriteByte(flags)
		appendUvarint(&payload, uint64(record.Length))
		appendUvarint(&payload, uint64(len(record.Values)))
		if len(record.Values) > int(lexicalsegment.MaximumValuesPerField) {
			return nil, nil, fmt.Errorf("%w: field value count", ErrAdmission)
		}
		var total uint64
		for valueIndex, value := range record.Values {
			if value.Ordinal != uint32(valueIndex) || value.SourceRevision == 0 {
				return nil, nil, fmt.Errorf("%w: field value boundary", ErrCorrupt)
			}
			appendUvarint(&payload, uint64(value.Ordinal))
			appendUvarint(&payload, value.SourceRevision)
			appendUvarint(&payload, uint64(value.TokenCount))
			total += uint64(value.TokenCount)
		}
		if total != uint64(record.Length) {
			return nil, nil, fmt.Errorf("%w: field length mismatch", ErrCorrupt)
		}
		fieldCounts[record.DocumentID]++
		documentTokens[record.DocumentID] += uint64(record.Length)
		if fieldCounts[record.DocumentID] > lexicalsegment.MaximumFieldsPerDocument || documentTokens[record.DocumentID] > uint64(lexicalsegment.MaximumTokensPerDocument) {
			return nil, nil, fmt.Errorf("%w: document field or token count", ErrAdmission)
		}
		lexicalFields[canonicalUUIDString(record.LexicalFieldID)] = struct{}{}
		if len(lexicalFields) > int(lexicalsegment.MaximumLexicalFields) {
			return nil, nil, fmt.Errorf("%w: lexical field count", ErrAdmission)
		}
		previousDocument, previousField = record.DocumentID, record.LexicalFieldID
	}
	return withSectionHeader(uint64(len(ordered)), payload.Bytes()), ordered, nil
}
