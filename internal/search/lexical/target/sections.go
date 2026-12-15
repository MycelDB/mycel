package target

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"sort"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	lexicalcodec "github.com/myceldb/mycel/internal/search/lexical/codec"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
)

const sectionCodecVersion = uint16(1)
const sectionHeaderBytes = 12

func encodeDocuments(ctx context.Context, documents []lexicaldocument.Document) ([]byte, []DocumentRecord, []lexicalcodec.IndexedDocument, error) {
	ordered := append([]lexicaldocument.Document(nil), documents...)
	sort.Slice(ordered, func(i, j int) bool { return uuidBytesLess(ordered[i].ID, ordered[j].ID) })
	var payload bytes.Buffer
	records := make([]DocumentRecord, 0, len(ordered))
	indexed := make([]lexicalcodec.IndexedDocument, 0, len(ordered))
	var previous [16]byte
	for index, document := range ordered {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, err
		}
		ids := []string{document.ID, document.ProjectionID, document.OwnerID, document.DomainID}
		rawIDs := make([]uuid.UUID, len(ids))
		for idIndex, value := range ids {
			id, err := uuid.Parse(value)
			if err != nil || id == uuid.Nil {
				return nil, nil, nil, fmt.Errorf("%w: document identity must be a UUID", ErrCorrupt)
			}
			rawIDs[idIndex] = id
		}
		if index > 0 && bytes.Compare(previous[:], rawIDs[0][:]) >= 0 {
			return nil, nil, nil, fmt.Errorf("%w: document identities are duplicated", ErrCorrupt)
		}
		kind := byte(0)
		switch document.OwnerKind {
		case derivedmodel.EntityKindNode:
			kind = 1
		case derivedmodel.EntityKindEdge:
			kind = 2
		default:
			return nil, nil, nil, fmt.Errorf("%w: document owner kind", ErrCorrupt)
		}
		if document.SourceRevision == 0 {
			return nil, nil, nil, fmt.Errorf("%w: document source revision", ErrCorrupt)
		}
		localID := uint32(index + 1)
		appendUvarint(&payload, uint64(localID))
		for _, id := range rawIDs {
			_, _ = payload.Write(id[:])
		}
		_ = payload.WriteByte(kind)
		_ = payload.WriteByte(0)
		_, _ = payload.Write([]byte{0, 0})
		appendUvarint(&payload, document.SourceRevision)
		records = append(records, DocumentRecord{LocalID: localID, DocumentID: rawIDs[0].String(), ProjectionID: rawIDs[1].String(), OwnerKind: string(document.OwnerKind), OwnerID: rawIDs[2].String(), DomainID: rawIDs[3].String(), SourceRevision: document.SourceRevision})
		indexed = append(indexed, lexicalcodec.IndexedDocument{LocalID: localID, Document: document})
		copy(previous[:], rawIDs[0][:])
	}
	return withSectionHeader(uint64(len(records)), payload.Bytes()), records, indexed, nil
}

func decodeDocuments(payload []byte) ([]DocumentRecord, error) {
	count, reader, err := sectionReader(payload, uint64(lexicalsegment.MaximumDocuments), "documents")
	if err != nil {
		return nil, err
	}
	if count > uint64(reader.Len()/70) {
		return nil, fmt.Errorf("%w: document count exceeds remaining bytes", ErrCorrupt)
	}
	records := make([]DocumentRecord, 0, int(count))
	var previous [16]byte
	for index := uint64(0); index < count; index++ {
		localID, err := readUvarint(reader)
		if err != nil || localID != index+1 || localID > math.MaxUint32 {
			return nil, fmt.Errorf("%w: document local id", ErrCorrupt)
		}
		ids := make([]uuid.UUID, 4)
		for idIndex := range ids {
			var raw [16]byte
			if _, err := io.ReadFull(reader, raw[:]); err != nil {
				return nil, fmt.Errorf("%w: document identity", ErrCorrupt)
			}
			id, err := uuid.FromBytes(raw[:])
			if err != nil || id == uuid.Nil {
				return nil, fmt.Errorf("%w: document identity", ErrCorrupt)
			}
			ids[idIndex] = id
		}
		if index > 0 && bytes.Compare(previous[:], ids[0][:]) >= 0 {
			return nil, fmt.Errorf("%w: document order", ErrCorrupt)
		}
		kind, err := reader.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("%w: document owner kind", ErrCorrupt)
		}
		flags, err := reader.ReadByte()
		if err != nil || flags&^byte(1) != 0 {
			return nil, fmt.Errorf("%w: document flags", ErrCorrupt)
		}
		var reserved [2]byte
		if _, err := io.ReadFull(reader, reserved[:]); err != nil || reserved != [2]byte{} {
			return nil, fmt.Errorf("%w: document reserved bytes", ErrCorrupt)
		}
		revision, err := readUvarint(reader)
		if err != nil || revision == 0 {
			return nil, fmt.Errorf("%w: document source revision", ErrCorrupt)
		}
		ownerKind := ""
		switch kind {
		case 1:
			ownerKind = string(derivedmodel.EntityKindNode)
		case 2:
			ownerKind = string(derivedmodel.EntityKindEdge)
		default:
			return nil, fmt.Errorf("%w: document owner kind", ErrCorrupt)
		}
		records = append(records, DocumentRecord{LocalID: uint32(localID), DocumentID: ids[0].String(), ProjectionID: ids[1].String(), OwnerKind: ownerKind, OwnerID: ids[2].String(), DomainID: ids[3].String(), SourceRevision: revision, Deleted: flags&1 != 0})
		copy(previous[:], ids[0][:])
	}
	if reader.Len() != 0 {
		return nil, fmt.Errorf("%w: trailing document bytes", ErrCorrupt)
	}
	return records, nil
}

func encodeFields(ctx context.Context, indexed []lexicalcodec.IndexedDocument) ([]byte, []FieldRecord, error) {
	var records []FieldRecord
	for _, value := range indexed {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		fields := append([]lexicaldocument.Field(nil), value.Document.Fields...)
		sort.Slice(fields, func(i, j int) bool { return uuidBytesLess(fields[i].LexicalFieldID, fields[j].LexicalFieldID) })
		for _, field := range fields {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			record := FieldRecord{DocumentID: value.LocalID, LexicalFieldID: canonicalUUIDString(field.LexicalFieldID), SourceFieldID: canonicalUUIDString(field.SourceFieldID), IndexAnalyzerVersionID: canonicalUUIDString(field.IndexAnalyzerVersionID), SearchAnalyzerVersionID: canonicalUUIDString(field.SearchAnalyzerVersionID), IndexAnalyzerCompatibilityFingerprint: field.IndexAnalyzerCompatibilityFingerprint, SearchAnalyzerCompatibilityFingerprint: field.SearchAnalyzerCompatibilityFingerprint, EmitPositions: field.EmitPositions, EmitOffsets: field.EmitOffsets, Length: field.Length}
			for _, sourceValue := range field.Values {
				record.Values = append(record.Values, ValueRecord{Ordinal: sourceValue.Ordinal, SourceRevision: sourceValue.SourceRevision, TokenCount: uint32(len(sourceValue.Tokens))})
			}
			records = append(records, record)
		}
	}
	if uint64(len(records)) > uint64(lexicalsegment.MaximumDocuments)*uint64(lexicalsegment.MaximumFieldsPerDocument) {
		return nil, nil, fmt.Errorf("%w: field record count", ErrAdmission)
	}
	var payload bytes.Buffer
	for _, record := range records {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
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
	}
	return withSectionHeader(uint64(len(records)), payload.Bytes()), records, nil
}

func decodeFields(payload []byte, documentCount uint64) ([]FieldRecord, error) {
	maximum := uint64(lexicalsegment.MaximumDocuments) * uint64(lexicalsegment.MaximumFieldsPerDocument)
	count, reader, err := sectionReader(payload, maximum, "fields")
	if err != nil {
		return nil, err
	}
	if count > uint64(reader.Len()/132) {
		return nil, fmt.Errorf("%w: field count exceeds remaining bytes", ErrCorrupt)
	}
	records := make([]FieldRecord, 0, int(count))
	var previousDocument uint32
	var previousField [16]byte
	fieldCounts := make(map[uint32]uint32)
	documentTokens := make(map[uint32]uint64)
	lexicalFields := make(map[string]struct{})
	for index := uint64(0); index < count; index++ {
		documentID, err := readUvarint(reader)
		if err != nil || documentID == 0 || documentID > documentCount {
			return nil, fmt.Errorf("%w: field document id", ErrCorrupt)
		}
		ids := make([]uuid.UUID, 4)
		for idIndex := range ids {
			var raw [16]byte
			if _, err := io.ReadFull(reader, raw[:]); err != nil {
				return nil, fmt.Errorf("%w: field identity", ErrCorrupt)
			}
			id, err := uuid.FromBytes(raw[:])
			if err != nil || id == uuid.Nil {
				return nil, fmt.Errorf("%w: field identity", ErrCorrupt)
			}
			ids[idIndex] = id
		}
		if index > 0 && (uint32(documentID) < previousDocument || uint32(documentID) == previousDocument && bytes.Compare(previousField[:], ids[0][:]) >= 0) {
			return nil, fmt.Errorf("%w: field order", ErrCorrupt)
		}
		fingerprints := make([]string, 2)
		for fingerprintIndex := range fingerprints {
			var raw [32]byte
			if _, err := io.ReadFull(reader, raw[:]); err != nil {
				return nil, fmt.Errorf("%w: analyzer fingerprint", ErrCorrupt)
			}
			fingerprints[fingerprintIndex] = hex.EncodeToString(raw[:])
		}
		flags, err := reader.ReadByte()
		if err != nil || flags&^byte(3) != 0 {
			return nil, fmt.Errorf("%w: field flags", ErrCorrupt)
		}
		length, err := readUvarint(reader)
		if err != nil || length > uint64(lexicalsegment.MaximumTokensPerDocument) {
			return nil, fmt.Errorf("%w: field length", ErrCorrupt)
		}
		valueCount, err := readUvarint(reader)
		if err != nil || valueCount > uint64(lexicalsegment.MaximumValuesPerField) || valueCount > uint64(reader.Len()/3) {
			return nil, fmt.Errorf("%w: field value count", ErrCorrupt)
		}
		record := FieldRecord{DocumentID: uint32(documentID), LexicalFieldID: ids[0].String(), SourceFieldID: ids[1].String(), IndexAnalyzerVersionID: ids[2].String(), SearchAnalyzerVersionID: ids[3].String(), IndexAnalyzerCompatibilityFingerprint: fingerprints[0], SearchAnalyzerCompatibilityFingerprint: fingerprints[1], EmitPositions: flags&1 != 0, EmitOffsets: flags&2 != 0, Length: uint32(length), Values: make([]ValueRecord, 0, int(valueCount))}
		lexicalFields[record.LexicalFieldID] = struct{}{}
		if len(lexicalFields) > int(lexicalsegment.MaximumLexicalFields) {
			return nil, fmt.Errorf("%w: lexical field count", ErrCorrupt)
		}
		var total uint64
		for valueIndex := uint64(0); valueIndex < valueCount; valueIndex++ {
			ordinal, err := readUvarint(reader)
			if err != nil || ordinal != valueIndex {
				return nil, fmt.Errorf("%w: field value ordinal", ErrCorrupt)
			}
			revision, err := readUvarint(reader)
			if err != nil || revision == 0 {
				return nil, fmt.Errorf("%w: field value revision", ErrCorrupt)
			}
			tokens, err := readUvarint(reader)
			if err != nil || tokens > uint64(lexicalsegment.MaximumTokensPerDocument) {
				return nil, fmt.Errorf("%w: field value token count", ErrCorrupt)
			}
			record.Values = append(record.Values, ValueRecord{Ordinal: uint32(ordinal), SourceRevision: revision, TokenCount: uint32(tokens)})
			total += tokens
		}
		if total != length {
			return nil, fmt.Errorf("%w: field length mismatch", ErrCorrupt)
		}
		documentTokens[record.DocumentID] += length
		if documentTokens[record.DocumentID] > uint64(lexicalsegment.MaximumTokensPerDocument) {
			return nil, fmt.Errorf("%w: tokens per document", ErrCorrupt)
		}
		fieldCounts[record.DocumentID]++
		if fieldCounts[record.DocumentID] > lexicalsegment.MaximumFieldsPerDocument {
			return nil, fmt.Errorf("%w: fields per document", ErrCorrupt)
		}
		records = append(records, record)
		previousDocument = uint32(documentID)
		copy(previousField[:], ids[0][:])
	}
	if reader.Len() != 0 {
		return nil, fmt.Errorf("%w: trailing field bytes", ErrCorrupt)
	}
	return records, nil
}

func buildStatistics(binding Binding, documents []DocumentRecord, fields []FieldRecord, index lexicalcodec.Index) Statistics {
	stats := Statistics{Binding: binding.Normalized(), LiveDocuments: uint64(len(documents)), FieldRecords: uint64(len(fields)), Terms: uint64(len(index.Terms)), Postings: index.PostingCount, Positions: index.PositionCount, Offsets: index.OffsetCount}
	fieldStats := make(map[string]*FieldStatistics)
	for _, field := range fields {
		value := fieldStats[field.LexicalFieldID]
		if value == nil {
			value = &FieldStatistics{LexicalFieldID: field.LexicalFieldID}
			fieldStats[field.LexicalFieldID] = value
		}
		value.DocumentCount++
		value.TotalLength += uint64(field.Length)
	}
	for _, value := range fieldStats {
		stats.Fields = append(stats.Fields, *value)
	}
	sort.Slice(stats.Fields, func(i, j int) bool {
		return uuidBytesLess(stats.Fields[i].LexicalFieldID, stats.Fields[j].LexicalFieldID)
	})
	globalFrequency := make(map[string]uint64)
	globalDocuments := make(map[string]map[uint32]struct{})
	for _, entry := range index.Terms {
		fieldTerm := FieldTermStatistics{LexicalFieldID: entry.LexicalFieldID, Term: entry.Term, DocumentFrequency: uint64(len(entry.Postings))}
		for _, posting := range entry.Postings {
			fieldTerm.TermFrequency += uint64(posting.Frequency())
			globalFrequency[entry.Term] += uint64(posting.Frequency())
			set := globalDocuments[entry.Term]
			if set == nil {
				set = make(map[uint32]struct{})
				globalDocuments[entry.Term] = set
			}
			set[posting.DocumentID] = struct{}{}
		}
		stats.FieldTerms = append(stats.FieldTerms, fieldTerm)
	}
	terms := make([]string, 0, len(globalFrequency))
	for term := range globalFrequency {
		terms = append(terms, term)
	}
	sort.Strings(terms)
	for _, term := range terms {
		stats.GlobalTerms = append(stats.GlobalTerms, TermStatistics{Term: term, DocumentFrequency: uint64(len(globalDocuments[term])), TermFrequency: globalFrequency[term]})
	}
	return stats
}

func encodeStatistics(value Statistics) ([]byte, error) {
	if err := value.Binding.Validate(); err != nil {
		return nil, err
	}
	var payload bytes.Buffer
	for _, digest := range []string{value.Binding.IndexStructuralFingerprint, value.Binding.DocumentPlanFingerprint} {
		raw, _ := hex.DecodeString(digest)
		_, _ = payload.Write(raw)
	}
	for _, identity := range []string{value.Binding.DomainID, value.Binding.SecurityPopulationID, value.Binding.SecurityPopulationVersionID} {
		id, _ := uuid.Parse(identity)
		_, _ = payload.Write(id[:])
	}
	membership, _ := hex.DecodeString(value.Binding.MembershipPolicyFingerprint)
	_, _ = payload.Write(membership)
	appendUvarint(&payload, value.Binding.SourceRevision)
	for _, count := range []uint64{value.LiveDocuments, value.FieldRecords, value.Terms, value.Postings, value.Positions, value.Offsets, uint64(len(value.Fields)), uint64(len(value.GlobalTerms)), uint64(len(value.FieldTerms))} {
		appendUvarint(&payload, count)
	}
	for _, field := range value.Fields {
		id, err := uuid.Parse(field.LexicalFieldID)
		if err != nil || id == uuid.Nil {
			return nil, fmt.Errorf("%w: statistic field identity", ErrCorrupt)
		}
		_, _ = payload.Write(id[:])
		appendUvarint(&payload, field.DocumentCount)
		appendUvarint(&payload, field.TotalLength)
	}
	writeTerm := func(term string, documentFrequency, termFrequency uint64) error {
		if term == "" || len(term) > int(lexicalsegment.MaximumNormalizedTermBytes) || documentFrequency == 0 || termFrequency < documentFrequency {
			return fmt.Errorf("%w: term statistic", ErrCorrupt)
		}
		appendUvarint(&payload, uint64(len(term)))
		_, _ = payload.WriteString(term)
		appendUvarint(&payload, documentFrequency)
		appendUvarint(&payload, termFrequency)
		return nil
	}
	for _, term := range value.GlobalTerms {
		if err := writeTerm(term.Term, term.DocumentFrequency, term.TermFrequency); err != nil {
			return nil, err
		}
	}
	for _, term := range value.FieldTerms {
		id, err := uuid.Parse(term.LexicalFieldID)
		if err != nil || id == uuid.Nil {
			return nil, fmt.Errorf("%w: field term statistic identity", ErrCorrupt)
		}
		_, _ = payload.Write(id[:])
		if err := writeTerm(term.Term, term.DocumentFrequency, term.TermFrequency); err != nil {
			return nil, err
		}
	}
	items := uint64(len(value.Fields) + len(value.GlobalTerms) + len(value.FieldTerms))
	return withSectionHeader(items, payload.Bytes()), nil
}

func decodeStatistics(payload []byte) (Statistics, error) {
	itemCount, reader, err := sectionReader(payload, lexicalsegment.MaximumPostings*3, "statistics")
	if err != nil {
		return Statistics{}, err
	}
	readDigest := func() (string, error) {
		var raw [32]byte
		if _, err := io.ReadFull(reader, raw[:]); err != nil {
			return "", err
		}
		return hex.EncodeToString(raw[:]), nil
	}
	readID := func() (string, error) {
		var raw [16]byte
		if _, err := io.ReadFull(reader, raw[:]); err != nil {
			return "", err
		}
		id, err := uuid.FromBytes(raw[:])
		if err != nil || id == uuid.Nil {
			return "", ErrCorrupt
		}
		return id.String(), nil
	}
	var value Statistics
	if value.Binding.IndexStructuralFingerprint, err = readDigest(); err != nil {
		return Statistics{}, fmt.Errorf("%w: statistics binding", ErrCorrupt)
	}
	if value.Binding.DocumentPlanFingerprint, err = readDigest(); err != nil {
		return Statistics{}, fmt.Errorf("%w: statistics binding", ErrCorrupt)
	}
	if value.Binding.DomainID, err = readID(); err != nil {
		return Statistics{}, fmt.Errorf("%w: statistics binding", ErrCorrupt)
	}
	if value.Binding.SecurityPopulationID, err = readID(); err != nil {
		return Statistics{}, fmt.Errorf("%w: statistics binding", ErrCorrupt)
	}
	if value.Binding.SecurityPopulationVersionID, err = readID(); err != nil {
		return Statistics{}, fmt.Errorf("%w: statistics binding", ErrCorrupt)
	}
	if value.Binding.MembershipPolicyFingerprint, err = readDigest(); err != nil {
		return Statistics{}, fmt.Errorf("%w: statistics binding", ErrCorrupt)
	}
	if value.Binding.SourceRevision, err = readUvarint(reader); err != nil || value.Binding.SourceRevision == 0 {
		return Statistics{}, fmt.Errorf("%w: statistics source revision", ErrCorrupt)
	}
	counts := make([]uint64, 9)
	for index := range counts {
		counts[index], err = readUvarint(reader)
		if err != nil {
			return Statistics{}, fmt.Errorf("%w: statistics counts", ErrCorrupt)
		}
	}
	value.LiveDocuments, value.FieldRecords, value.Terms, value.Postings, value.Positions, value.Offsets = counts[0], counts[1], counts[2], counts[3], counts[4], counts[5]
	if counts[6] > uint64(math.MaxInt) || counts[7] > uint64(math.MaxInt) || counts[8] > uint64(math.MaxInt) || counts[6] > uint64(reader.Len()/18) {
		return Statistics{}, fmt.Errorf("%w: statistics record counts", ErrCorrupt)
	}
	if counts[6] > math.MaxUint64-counts[7] || counts[6]+counts[7] > math.MaxUint64-counts[8] || counts[6]+counts[7]+counts[8] != itemCount {
		return Statistics{}, fmt.Errorf("%w: statistics item count", ErrCorrupt)
	}
	for index := uint64(0); index < counts[6]; index++ {
		id, err := readID()
		if err != nil {
			return Statistics{}, fmt.Errorf("%w: field statistic", ErrCorrupt)
		}
		documents, err := readUvarint(reader)
		if err != nil || documents == 0 {
			return Statistics{}, fmt.Errorf("%w: field statistic", ErrCorrupt)
		}
		length, err := readUvarint(reader)
		if err != nil {
			return Statistics{}, fmt.Errorf("%w: field statistic", ErrCorrupt)
		}
		value.Fields = append(value.Fields, FieldStatistics{LexicalFieldID: id, DocumentCount: documents, TotalLength: length})
	}
	if counts[7] > uint64(reader.Len()/3) {
		return Statistics{}, fmt.Errorf("%w: global term statistic count", ErrCorrupt)
	}
	readTerm := func() (TermStatistics, error) {
		length, err := readUvarint(reader)
		if err != nil || length == 0 || length > uint64(lexicalsegment.MaximumNormalizedTermBytes) || length > uint64(reader.Len()) {
			return TermStatistics{}, ErrCorrupt
		}
		raw := make([]byte, int(length))
		if _, err := io.ReadFull(reader, raw); err != nil {
			return TermStatistics{}, err
		}
		df, err := readUvarint(reader)
		if err != nil || df == 0 {
			return TermStatistics{}, ErrCorrupt
		}
		tf, err := readUvarint(reader)
		if err != nil || tf < df {
			return TermStatistics{}, ErrCorrupt
		}
		return TermStatistics{Term: string(raw), DocumentFrequency: df, TermFrequency: tf}, nil
	}
	for index := uint64(0); index < counts[7]; index++ {
		term, err := readTerm()
		if err != nil {
			return Statistics{}, fmt.Errorf("%w: global term statistic", ErrCorrupt)
		}
		value.GlobalTerms = append(value.GlobalTerms, term)
	}
	if counts[8] > uint64(reader.Len()/19) {
		return Statistics{}, fmt.Errorf("%w: field term statistic count", ErrCorrupt)
	}
	for index := uint64(0); index < counts[8]; index++ {
		id, err := readID()
		if err != nil {
			return Statistics{}, fmt.Errorf("%w: field term statistic", ErrCorrupt)
		}
		term, err := readTerm()
		if err != nil {
			return Statistics{}, fmt.Errorf("%w: field term statistic", ErrCorrupt)
		}
		value.FieldTerms = append(value.FieldTerms, FieldTermStatistics{LexicalFieldID: id, Term: term.Term, DocumentFrequency: term.DocumentFrequency, TermFrequency: term.TermFrequency})
	}
	if reader.Len() != 0 {
		return Statistics{}, fmt.Errorf("%w: trailing statistics bytes", ErrCorrupt)
	}
	if err := value.Binding.Validate(); err != nil {
		return Statistics{}, err
	}
	return value, nil
}

func withSectionHeader(count uint64, payload []byte) []byte {
	out := make([]byte, sectionHeaderBytes+len(payload))
	binary.LittleEndian.PutUint16(out[0:2], sectionCodecVersion)
	binary.LittleEndian.PutUint64(out[4:12], count)
	copy(out[sectionHeaderBytes:], payload)
	return out
}

func sectionReader(payload []byte, maximum uint64, name string) (uint64, *bytes.Reader, error) {
	if len(payload) < sectionHeaderBytes {
		return 0, nil, fmt.Errorf("%w: %s section header", ErrCorrupt, name)
	}
	if version := binary.LittleEndian.Uint16(payload[0:2]); version != sectionCodecVersion {
		return 0, nil, fmt.Errorf("%w: %s section version %d", ErrIncompatible, name, version)
	}
	if binary.LittleEndian.Uint16(payload[2:4]) != 0 {
		return 0, nil, fmt.Errorf("%w: %s section header", ErrCorrupt, name)
	}
	count := binary.LittleEndian.Uint64(payload[4:12])
	if count > maximum || count > uint64(math.MaxInt) {
		return 0, nil, fmt.Errorf("%w: %s section count", ErrCorrupt, name)
	}
	return count, bytes.NewReader(payload[sectionHeaderBytes:]), nil
}

func appendUvarint(buffer *bytes.Buffer, value uint64) {
	var raw [binary.MaxVarintLen64]byte
	length := binary.PutUvarint(raw[:], value)
	_, _ = buffer.Write(raw[:length])
}

func readUvarint(reader io.ByteReader) (uint64, error) {
	return binary.ReadUvarint(reader)
}

func uuidBytesLess(left, right string) bool {
	leftID, leftErr := uuid.Parse(left)
	rightID, rightErr := uuid.Parse(right)
	if leftErr != nil || rightErr != nil {
		return left < right
	}
	return bytes.Compare(leftID[:], rightID[:]) < 0
}
