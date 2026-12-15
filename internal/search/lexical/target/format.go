package target

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/google/uuid"
	lexicalcodec "github.com/myceldb/mycel/internal/search/lexical/codec"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
)

type sectionPayload struct {
	id        lexicalsegment.SectionID
	flags     uint16
	ordinal   uint16
	data      []byte
	itemCount uint64
}

type directoryEntry struct {
	id        lexicalsegment.SectionID
	flags     uint16
	ordinal   uint16
	offset    uint64
	length    uint64
	itemCount uint64
	digest    [32]byte
}

type OpenOptions struct {
	ExpectedSegmentID      string
	ExpectedIndexVersionID string
	ExpectedSHA256         string
	ExpectedBinding        *Binding
}

type Reader struct {
	mu             sync.RWMutex
	closed         bool
	segmentID      string
	indexVersionID string
	metadata       Metadata
	documents      []DocumentRecord
	fields         []FieldRecord
	index          lexicalcodec.Index
	statistics     Statistics
}

func WriteFile(ctx context.Context, path string, input BuildInput) (Metadata, error) {
	if err := ctx.Err(); err != nil {
		return Metadata{}, err
	}
	fileBytes, metadata, err := BuildBytes(ctx, input)
	if err != nil {
		return Metadata{}, err
	}
	if err := writeFilePayload(ctx, path, fileBytes); err != nil {
		return Metadata{}, err
	}
	return metadata, nil
}

func writeFilePayload(ctx context.Context, path string, fileBytes []byte) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, os.FileMode(lexicalsegment.RequiredPrivateFileMode))
	if err != nil {
		return err
	}
	if err := file.Chmod(os.FileMode(lexicalsegment.RequiredPrivateFileMode)); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return err
	}
	complete := false
	defer func() {
		_ = file.Close()
		if !complete {
			_ = os.Remove(path)
		}
	}()
	for offset := 0; offset < len(fileBytes); {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := offset + 1<<20
		if end > len(fileBytes) {
			end = len(fileBytes)
		}
		written, err := file.Write(fileBytes[offset:end])
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
		offset += written
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	complete = true
	return nil
}

func BuildBytes(ctx context.Context, input BuildInput) ([]byte, Metadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, Metadata{}, err
	}
	segmentID, err := parseRequiredUUID(input.SegmentID)
	if err != nil {
		return nil, Metadata{}, fmt.Errorf("%w: segment identity", ErrIncompatible)
	}
	indexVersionID, err := parseRequiredUUID(input.IndexVersionID)
	if err != nil {
		return nil, Metadata{}, fmt.Errorf("%w: index version identity", ErrIncompatible)
	}
	binding := input.Binding.Normalized()
	if err := binding.Validate(); err != nil {
		return nil, Metadata{}, err
	}
	if err := admitBuildInput(ctx, input.Documents); err != nil {
		return nil, Metadata{}, err
	}
	documentsSection, documents, indexed, err := encodeDocuments(ctx, input.Documents)
	if err != nil {
		return nil, Metadata{}, err
	}
	for _, document := range documents {
		if document.SourceRevision > binding.SourceRevision {
			return nil, Metadata{}, fmt.Errorf("%w: document revision exceeds source fence", ErrIncompatible)
		}
	}
	fieldsSection, fields, err := encodeFields(ctx, indexed)
	if err != nil {
		return nil, Metadata{}, err
	}
	index, err := lexicalcodec.BuildContext(ctx, indexed)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, Metadata{}, ctxErr
		}
		return nil, Metadata{}, fmt.Errorf("%w: build codec index: %v", ErrCorrupt, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, Metadata{}, err
	}
	encoded, err := lexicalcodec.EncodeProduction(index)
	if err != nil {
		return nil, Metadata{}, fmt.Errorf("%w: encode codec index: %v", ErrCorrupt, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, Metadata{}, err
	}
	statistics := buildStatistics(binding, documents, fields, index)
	if err := ctx.Err(); err != nil {
		return nil, Metadata{}, err
	}
	if err := validateAggregate(documents, fields, index, statistics); err != nil {
		return nil, Metadata{}, err
	}
	statisticsSection, err := encodeStatistics(statistics)
	if err != nil {
		return nil, Metadata{}, err
	}
	sections := []sectionPayload{
		{id: lexicalsegment.SectionDocuments, flags: lexicalsegment.SectionFlagRequired, data: documentsSection, itemCount: uint64(len(documents))},
		{id: lexicalsegment.SectionFields, flags: lexicalsegment.SectionFlagRequired, data: fieldsSection, itemCount: uint64(len(fields))},
		{id: lexicalsegment.SectionDictionary, flags: lexicalsegment.SectionFlagRequired, data: encoded.Dictionary, itemCount: encoded.TermCount},
		{id: lexicalsegment.SectionPostings, flags: lexicalsegment.SectionFlagRequired, data: encoded.Postings, itemCount: index.PostingCount},
		{id: lexicalsegment.SectionPositions, flags: lexicalsegment.SectionFlagRequired, data: encoded.Positions, itemCount: index.PositionCount},
		{id: lexicalsegment.SectionForwardInventory, flags: lexicalsegment.SectionFlagRequired, data: encoded.Forward, itemCount: uint64(len(index.Forward))},
		{id: lexicalsegment.SectionStatistics, flags: lexicalsegment.SectionFlagRequired, data: statisticsSection, itemCount: uint64(len(statistics.Fields) + len(statistics.GlobalTerms) + len(statistics.FieldTerms))},
	}
	if index.HasOffsets {
		sections = append(sections, sectionPayload{id: lexicalsegment.SectionOffsets, data: encoded.Offsets, itemCount: index.OffsetCount})
	}
	sort.Slice(sections, func(i, j int) bool {
		if sections[i].id != sections[j].id {
			return sections[i].id < sections[j].id
		}
		return sections[i].ordinal < sections[j].ordinal
	})
	return assembleFile(ctx, segmentID, indexVersionID, sections, Metadata{DocumentCount: uint64(len(documents)), TermCount: uint64(len(index.Terms)), PostingCount: index.PostingCount, PositionCount: index.PositionCount, OffsetCount: index.OffsetCount})
}

func admitBuildInput(ctx context.Context, documents []lexicaldocument.Document) error {
	var admitted uint64
	charge := func(bytes uint64) error {
		if bytes > MaximumInMemorySegmentBytes-admitted {
			return fmt.Errorf("%w: estimated build working set exceeds %d bytes", ErrAdmission, MaximumInMemorySegmentBytes)
		}
		admitted += bytes
		return nil
	}
	if len(documents) > int(lexicalsegment.MaximumDocuments) {
		return fmt.Errorf("%w: document count", ErrAdmission)
	}
	lexicalFields := make(map[string]struct{})
	for _, document := range documents {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := charge(512); err != nil {
			return err
		}
		if len(document.Fields) > int(lexicalsegment.MaximumFieldsPerDocument) {
			return fmt.Errorf("%w: fields per document", ErrAdmission)
		}
		var documentTokens uint64
		for _, field := range document.Fields {
			if err := charge(512); err != nil {
				return err
			}
			lexicalFields[canonicalUUIDString(field.LexicalFieldID)] = struct{}{}
			if len(lexicalFields) > int(lexicalsegment.MaximumLexicalFields) {
				return fmt.Errorf("%w: lexical field count", ErrAdmission)
			}
			if len(field.Values) > int(lexicalsegment.MaximumValuesPerField) {
				return fmt.Errorf("%w: values per field", ErrAdmission)
			}
			for _, value := range field.Values {
				if err := charge(128); err != nil {
					return err
				}
				documentTokens += uint64(len(value.Tokens))
				if documentTokens > uint64(lexicalsegment.MaximumTokensPerDocument) {
					return fmt.Errorf("%w: tokens per document", ErrAdmission)
				}
				for _, token := range value.Tokens {
					if err := ctx.Err(); err != nil {
						return err
					}
					if err := charge(uint64(len(token.Term)) + 512); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func assembleFile(ctx context.Context, segmentID, indexVersionID uuid.UUID, sections []sectionPayload, metadata Metadata) ([]byte, Metadata, error) {
	if len(sections) == 0 || len(sections) > int(lexicalsegment.MaximumSections) {
		return nil, Metadata{}, fmt.Errorf("%w: section count", ErrAdmission)
	}
	var admitted uint64
	for _, section := range sections {
		if len(section.data) == 0 || uint64(len(section.data)) > lexicalsegment.MaximumSectionBytes {
			return nil, Metadata{}, fmt.Errorf("%w: section %d length", ErrAdmission, section.id)
		}
		admitted += uint64(len(section.data))
		if admitted > MaximumInMemorySegmentBytes {
			return nil, Metadata{}, fmt.Errorf("%w: in-memory segment exceeds %d bytes", ErrAdmission, MaximumInMemorySegmentBytes)
		}
	}
	buffer := bytes.NewBuffer(make([]byte, 0, int(admitted)+int(lexicalsegment.HeaderBytes)+len(sections)*int(lexicalsegment.DirectoryEntryBytes)+int(lexicalsegment.FooterBytes)+128))
	header := make([]byte, lexicalsegment.HeaderBytes)
	copy(header[0:8], []byte(lexicalsegment.MagicString))
	binary.LittleEndian.PutUint16(header[8:10], lexicalsegment.FormatVersion)
	binary.LittleEndian.PutUint16(header[10:12], lexicalsegment.HeaderBytes)
	copy(header[16:32], segmentID[:])
	copy(header[32:48], indexVersionID[:])
	binary.LittleEndian.PutUint16(header[48:50], uint16(len(sections)))
	_, _ = buffer.Write(header)
	entries := make([]directoryEntry, 0, len(sections))
	metadata.SectionSHA256 = make(map[lexicalsegment.SectionID]string, len(sections))
	for _, section := range sections {
		if err := ctx.Err(); err != nil {
			return nil, Metadata{}, err
		}
		writeAlignmentPadding(buffer, lexicalsegment.SectionAlignment)
		offset := uint64(buffer.Len())
		_, _ = buffer.Write(section.data)
		digest := sha256.Sum256(section.data)
		entries = append(entries, directoryEntry{id: section.id, flags: section.flags, ordinal: section.ordinal, offset: offset, length: uint64(len(section.data)), itemCount: section.itemCount, digest: digest})
		metadata.SectionSHA256[section.id] = hex.EncodeToString(digest[:])
	}
	writeAlignmentPadding(buffer, lexicalsegment.SectionAlignment)
	directoryOffset := uint64(buffer.Len())
	for _, entry := range entries {
		raw := make([]byte, lexicalsegment.DirectoryEntryBytes)
		binary.LittleEndian.PutUint16(raw[0:2], uint16(entry.id))
		binary.LittleEndian.PutUint16(raw[2:4], entry.flags)
		binary.LittleEndian.PutUint16(raw[4:6], entry.ordinal)
		binary.LittleEndian.PutUint64(raw[8:16], entry.offset)
		binary.LittleEndian.PutUint64(raw[16:24], entry.length)
		binary.LittleEndian.PutUint64(raw[24:32], entry.itemCount)
		copy(raw[32:64], entry.digest[:])
		_, _ = buffer.Write(raw)
	}
	directoryLength := uint64(len(entries)) * uint64(lexicalsegment.DirectoryEntryBytes)
	binary.LittleEndian.PutUint64(buffer.Bytes()[56:64], directoryOffset)
	preFooterDigest := sha256.Sum256(buffer.Bytes())
	footer := make([]byte, lexicalsegment.FooterBytes)
	copy(footer[0:8], []byte(lexicalsegment.FooterMagicString))
	binary.LittleEndian.PutUint16(footer[8:10], lexicalsegment.FormatVersion)
	binary.LittleEndian.PutUint16(footer[10:12], lexicalsegment.FooterBytes)
	binary.LittleEndian.PutUint64(footer[16:24], directoryOffset)
	binary.LittleEndian.PutUint64(footer[24:32], directoryLength)
	copy(footer[32:64], preFooterDigest[:])
	_, _ = buffer.Write(footer)
	if uint64(buffer.Len()) > lexicalsegment.MaximumSegmentBytes || uint64(buffer.Len()) > MaximumInMemorySegmentBytes {
		return nil, Metadata{}, fmt.Errorf("%w: segment file exceeds admitted size", ErrAdmission)
	}
	completeDigest := sha256.Sum256(buffer.Bytes())
	metadata.Bytes = uint64(buffer.Len())
	metadata.SHA256 = hex.EncodeToString(completeDigest[:])
	metadata.PreFooterSHA256 = hex.EncodeToString(preFooterDigest[:])
	return buffer.Bytes(), metadata, nil
}

func Open(ctx context.Context, path string, options OpenOptions) (*Reader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	minimum := int64(lexicalsegment.HeaderBytes + lexicalsegment.FooterBytes + lexicalsegment.DirectoryEntryBytes)
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() < minimum || uint64(info.Size()) > lexicalsegment.MaximumSegmentBytes {
		return nil, fmt.Errorf("%w: file size", ErrCorrupt)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%w: file permissions are not private", ErrCorrupt)
	}
	if directoryInfo, err := os.Lstat(filepath.Dir(path)); err != nil {
		return nil, err
	} else if !directoryInfo.IsDir() || directoryInfo.Mode()&os.ModeSymlink != 0 || directoryInfo.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%w: directory permissions are not private", ErrCorrupt)
	}
	if uint64(info.Size()) > MaximumInMemorySegmentBytes {
		return nil, fmt.Errorf("%w: reader admits at most %d bytes", ErrAdmission, MaximumInMemorySegmentBytes)
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	openedInfo, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !os.SameFile(info, openedInfo) || !openedInfo.Mode().IsRegular() || openedInfo.Mode().Perm()&0o077 != 0 || openedInfo.Size() != info.Size() {
		return nil, fmt.Errorf("%w: file changed during open", ErrCorrupt)
	}
	payload := make([]byte, info.Size())
	for offset := 0; offset < len(payload); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := offset + 1<<20
		if end > len(payload) {
			end = len(payload)
		}
		if _, err := io.ReadFull(file, payload[offset:end]); err != nil {
			return nil, err
		}
		offset = end
	}
	return openBytes(payload, options)
}

// OpenBytes validates and opens an in-memory target artifact. The input is
// copied into the returned reader and may be released after this call.
func OpenBytes(payload []byte, options OpenOptions) (*Reader, error) {
	return openBytes(append([]byte(nil), payload...), options)
}

func openBytes(payload []byte, options OpenOptions) (*Reader, error) {
	if uint64(len(payload)) > MaximumInMemorySegmentBytes {
		return nil, fmt.Errorf("%w: reader admits at most %d bytes", ErrAdmission, MaximumInMemorySegmentBytes)
	}
	if len(payload) < int(lexicalsegment.HeaderBytes+lexicalsegment.FooterBytes+lexicalsegment.DirectoryEntryBytes) {
		return nil, fmt.Errorf("%w: truncated file", ErrCorrupt)
	}
	header := payload[:lexicalsegment.HeaderBytes]
	if string(header[0:8]) != lexicalsegment.MagicString {
		return nil, fmt.Errorf("%w: segment magic", ErrCorrupt)
	}
	if version := binary.LittleEndian.Uint16(header[8:10]); version != lexicalsegment.FormatVersion {
		return nil, fmt.Errorf("%w: format version %d", ErrIncompatible, version)
	}
	if binary.LittleEndian.Uint16(header[10:12]) != lexicalsegment.HeaderBytes || !allZero(header[50:56]) {
		return nil, fmt.Errorf("%w: header layout", ErrCorrupt)
	}
	if binary.LittleEndian.Uint32(header[12:16]) != 0 {
		return nil, fmt.Errorf("%w: unknown header flags", ErrIncompatible)
	}
	segmentID, err := uuid.FromBytes(header[16:32])
	if err != nil || segmentID == uuid.Nil {
		return nil, fmt.Errorf("%w: segment identity", ErrCorrupt)
	}
	indexVersionID, err := uuid.FromBytes(header[32:48])
	if err != nil || indexVersionID == uuid.Nil {
		return nil, fmt.Errorf("%w: index version identity", ErrCorrupt)
	}
	sectionCount := binary.LittleEndian.Uint16(header[48:50])
	if sectionCount == 0 || sectionCount > lexicalsegment.MaximumSections {
		return nil, fmt.Errorf("%w: section count", ErrCorrupt)
	}
	footerOffset := len(payload) - int(lexicalsegment.FooterBytes)
	footer := payload[footerOffset:]
	if string(footer[0:8]) != lexicalsegment.FooterMagicString {
		return nil, fmt.Errorf("%w: footer magic", ErrCorrupt)
	}
	if version := binary.LittleEndian.Uint16(footer[8:10]); version != lexicalsegment.FormatVersion {
		return nil, fmt.Errorf("%w: footer version %d", ErrIncompatible, version)
	}
	if binary.LittleEndian.Uint16(footer[10:12]) != lexicalsegment.FooterBytes || binary.LittleEndian.Uint32(footer[12:16]) != 0 {
		return nil, fmt.Errorf("%w: footer layout", ErrCorrupt)
	}
	directoryOffset := binary.LittleEndian.Uint64(footer[16:24])
	directoryLength := binary.LittleEndian.Uint64(footer[24:32])
	if binary.LittleEndian.Uint64(header[56:64]) != directoryOffset || directoryLength != uint64(sectionCount)*uint64(lexicalsegment.DirectoryEntryBytes) || directoryOffset < uint64(lexicalsegment.HeaderBytes) || directoryOffset%lexicalsegment.SectionAlignment != 0 || directoryOffset > uint64(footerOffset) || directoryLength > uint64(footerOffset)-directoryOffset || directoryOffset+directoryLength != uint64(footerOffset) {
		return nil, fmt.Errorf("%w: directory bounds", ErrCorrupt)
	}
	preFooterDigest := sha256.Sum256(payload[:footerOffset])
	if !bytes.Equal(preFooterDigest[:], footer[32:64]) {
		return nil, fmt.Errorf("%w: whole-file checksum", ErrCorrupt)
	}
	entries, err := decodeDirectory(payload[directoryOffset:directoryOffset+directoryLength], sectionCount, directoryOffset)
	if err != nil {
		return nil, err
	}
	if err := validateSectionSet(entries); err != nil {
		return nil, err
	}
	sections := make(map[lexicalsegment.SectionID][]byte, len(entries))
	metadata := Metadata{Bytes: uint64(len(payload)), SHA256: digestHex(payload), PreFooterSHA256: hex.EncodeToString(preFooterDigest[:]), SectionSHA256: make(map[lexicalsegment.SectionID]string)}
	if options.ExpectedSHA256 != "" {
		expected := strings.ToLower(strings.TrimSpace(options.ExpectedSHA256))
		if !validDigest(expected) {
			return nil, fmt.Errorf("%w: expected checksum", ErrInvalidArgument)
		}
		if expected != metadata.SHA256 {
			return nil, fmt.Errorf("%w: manifest checksum mismatch", ErrCorrupt)
		}
	}
	for _, entry := range entries {
		section := payload[entry.offset : entry.offset+entry.length]
		digest := sha256.Sum256(section)
		if digest != entry.digest {
			return nil, fmt.Errorf("%w: section %d checksum", ErrCorrupt, entry.id)
		}
		if _, known := knownSection(entry.id); known {
			sections[entry.id] = section
		}
		metadata.SectionSHA256[entry.id] = hex.EncodeToString(digest[:])
	}
	if err := validatePadding(payload[:footerOffset], entries, directoryOffset); err != nil {
		return nil, err
	}
	if err := admitReaderWorkingSet(uint64(len(payload)), entries); err != nil {
		return nil, err
	}
	documents, err := decodeDocuments(sections[lexicalsegment.SectionDocuments])
	if err != nil {
		return nil, err
	}
	fields, err := decodeFields(sections[lexicalsegment.SectionFields], uint64(len(documents)))
	if err != nil {
		return nil, err
	}
	index, err := lexicalcodec.DecodeProduction(lexicalcodec.ProductionSections{Dictionary: sections[lexicalsegment.SectionDictionary], Postings: sections[lexicalsegment.SectionPostings], Positions: sections[lexicalsegment.SectionPositions], Offsets: sections[lexicalsegment.SectionOffsets], Forward: sections[lexicalsegment.SectionForwardInventory]})
	if err != nil {
		if lexicalcodec.IsIncompatible(err) {
			return nil, fmt.Errorf("%w: codec sections: %v", ErrIncompatible, err)
		}
		return nil, fmt.Errorf("%w: codec sections: %v", ErrCorrupt, err)
	}
	statistics, err := decodeStatistics(sections[lexicalsegment.SectionStatistics])
	if err != nil {
		return nil, err
	}
	if err := validateDirectoryCounts(entries, documents, fields, index, statistics); err != nil {
		return nil, err
	}
	if err := validateAggregate(documents, fields, index, statistics); err != nil {
		return nil, err
	}
	if options.ExpectedSegmentID != "" && canonicalUUIDString(options.ExpectedSegmentID) != segmentID.String() || options.ExpectedIndexVersionID != "" && canonicalUUIDString(options.ExpectedIndexVersionID) != indexVersionID.String() {
		return nil, fmt.Errorf("%w: aggregate identity mismatch", ErrIncompatible)
	}
	if options.ExpectedBinding != nil && options.ExpectedBinding.Normalized() != statistics.Binding.Normalized() {
		return nil, fmt.Errorf("%w: aggregate binding mismatch", ErrIncompatible)
	}
	metadata.DocumentCount, metadata.TermCount, metadata.PostingCount, metadata.PositionCount, metadata.OffsetCount = uint64(len(documents)), uint64(len(index.Terms)), index.PostingCount, index.PositionCount, index.OffsetCount
	return &Reader{segmentID: segmentID.String(), indexVersionID: indexVersionID.String(), metadata: metadata, documents: documents, fields: fields, index: index, statistics: statistics}, nil
}

func decodeDirectory(payload []byte, count uint16, directoryOffset uint64) ([]directoryEntry, error) {
	entries := make([]directoryEntry, 0, count)
	var previousID lexicalsegment.SectionID
	var previousOrdinal uint16
	for index := uint16(0); index < count; index++ {
		offset := int(index) * int(lexicalsegment.DirectoryEntryBytes)
		raw := payload[offset : offset+int(lexicalsegment.DirectoryEntryBytes)]
		entry := directoryEntry{id: lexicalsegment.SectionID(binary.LittleEndian.Uint16(raw[0:2])), flags: binary.LittleEndian.Uint16(raw[2:4]), ordinal: binary.LittleEndian.Uint16(raw[4:6]), offset: binary.LittleEndian.Uint64(raw[8:16]), length: binary.LittleEndian.Uint64(raw[16:24]), itemCount: binary.LittleEndian.Uint64(raw[24:32])}
		copy(entry.digest[:], raw[32:64])
		if !allZero(raw[6:8]) || !allZero(raw[64:80]) || entry.flags&^lexicalsegment.SectionFlagRequired != 0 || entry.length == 0 || entry.length > lexicalsegment.MaximumSectionBytes || entry.offset%lexicalsegment.SectionAlignment != 0 || entry.offset < uint64(lexicalsegment.HeaderBytes) || entry.offset > directoryOffset || entry.length > directoryOffset-entry.offset {
			return nil, fmt.Errorf("%w: directory entry", ErrCorrupt)
		}
		if index > 0 && (entry.id < previousID || entry.id == previousID && entry.ordinal <= previousOrdinal) {
			return nil, fmt.Errorf("%w: directory order", ErrCorrupt)
		}
		entries = append(entries, entry)
		previousID, previousOrdinal = entry.id, entry.ordinal
	}
	byOffset := append([]directoryEntry(nil), entries...)
	sort.Slice(byOffset, func(i, j int) bool { return byOffset[i].offset < byOffset[j].offset })
	previousEnd := uint64(lexicalsegment.HeaderBytes)
	for _, entry := range byOffset {
		if entry.offset < previousEnd {
			return nil, fmt.Errorf("%w: overlapping sections", ErrCorrupt)
		}
		previousEnd = entry.offset + entry.length
	}
	return entries, nil
}

func validateSectionSet(entries []directoryEntry) error {
	required := make(map[lexicalsegment.SectionID]struct{})
	for _, id := range lexicalsegment.RequiredSectionIDs() {
		required[id] = struct{}{}
	}
	seen := make(map[lexicalsegment.SectionID]struct{})
	for _, entry := range entries {
		_, known := knownSection(entry.id)
		if !known && entry.flags&lexicalsegment.SectionFlagRequired != 0 {
			return fmt.Errorf("%w: unknown required section %d", ErrIncompatible, entry.id)
		}
		if known {
			if entry.ordinal != 0 {
				return fmt.Errorf("%w: singleton section ordinal", ErrCorrupt)
			}
			if _, duplicate := seen[entry.id]; duplicate {
				return fmt.Errorf("%w: duplicate singleton section", ErrCorrupt)
			}
			seen[entry.id] = struct{}{}
		}
		if _, requiredSection := required[entry.id]; requiredSection && entry.flags&lexicalsegment.SectionFlagRequired == 0 {
			return fmt.Errorf("%w: required section flag missing", ErrCorrupt)
		}
		delete(required, entry.id)
	}
	if len(required) != 0 {
		return fmt.Errorf("%w: missing required section", ErrCorrupt)
	}
	return nil
}

func validatePadding(payload []byte, entries []directoryEntry, directoryOffset uint64) error {
	ordered := append([]directoryEntry(nil), entries...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].offset < ordered[j].offset })
	cursor := uint64(lexicalsegment.HeaderBytes)
	for _, entry := range ordered {
		if !allZero(payload[cursor:entry.offset]) {
			return fmt.Errorf("%w: non-zero section padding", ErrCorrupt)
		}
		cursor = entry.offset + entry.length
	}
	if !allZero(payload[cursor:directoryOffset]) {
		return fmt.Errorf("%w: non-zero directory padding", ErrCorrupt)
	}
	return nil
}

func admitReaderWorkingSet(fileBytes uint64, entries []directoryEntry) error {
	admitted := fileBytes
	charge := func(count, bytesPerItem uint64) error {
		if count != 0 && bytesPerItem > (MaximumInMemorySegmentBytes-admitted)/count {
			return fmt.Errorf("%w: decoded reader working set exceeds %d bytes", ErrAdmission, MaximumInMemorySegmentBytes)
		}
		admitted += count * bytesPerItem
		return nil
	}
	chargeBytes := func(bytes uint64) error {
		if bytes > MaximumInMemorySegmentBytes-admitted {
			return fmt.Errorf("%w: decoded reader working set exceeds %d bytes", ErrAdmission, MaximumInMemorySegmentBytes)
		}
		admitted += bytes
		return nil
	}
	for _, entry := range entries {
		var maximum, minimumBytes, decodedBytes, expansion uint64
		switch entry.id {
		case lexicalsegment.SectionDocuments:
			maximum, minimumBytes, decodedBytes, expansion = uint64(lexicalsegment.MaximumDocuments), 70, 256, 2
		case lexicalsegment.SectionFields:
			maximum = uint64(lexicalsegment.MaximumDocuments) * uint64(lexicalsegment.MaximumFieldsPerDocument)
			minimumBytes, decodedBytes, expansion = 132, 384, 2
		case lexicalsegment.SectionDictionary:
			maximum, minimumBytes, decodedBytes, expansion = lexicalsegment.MaximumPostings, 22, 128, 3
		case lexicalsegment.SectionPostings:
			maximum, minimumBytes, decodedBytes, expansion = lexicalsegment.MaximumPostings, 8, 96, 6
		case lexicalsegment.SectionPositions:
			maximum, minimumBytes, decodedBytes, expansion = lexicalsegment.MaximumPositions, 2, 24, 8
		case lexicalsegment.SectionOffsets:
			maximum, minimumBytes, decodedBytes, expansion = lexicalsegment.MaximumPositions, 3, 24, 8
		case lexicalsegment.SectionForwardInventory:
			maximum, minimumBytes, decodedBytes, expansion = lexicalsegment.MaximumPositions, 20, 160, 8
		case lexicalsegment.SectionStatistics:
			maximum, minimumBytes, decodedBytes, expansion = lexicalsegment.MaximumPostings*3, 3, 96, 6
		default:
			continue
		}
		if entry.itemCount > maximum {
			return fmt.Errorf("%w: section %d item count exceeds format limit", ErrCorrupt, entry.id)
		}
		if entry.itemCount != 0 && (entry.length < 12 || entry.itemCount > (entry.length-12)/minimumBytes) {
			return fmt.Errorf("%w: section %d item count exceeds encoded bytes", ErrCorrupt, entry.id)
		}
		if err := charge(entry.itemCount, decodedBytes); err != nil {
			return err
		}
		if expansion != 0 && entry.length > math.MaxUint64/expansion {
			return fmt.Errorf("%w: section %d decoded size overflow", ErrCorrupt, entry.id)
		}
		if err := chargeBytes(entry.length * expansion); err != nil {
			return err
		}
	}
	return nil
}

func validateDirectoryCounts(entries []directoryEntry, documents []DocumentRecord, fields []FieldRecord, index lexicalcodec.Index, statistics Statistics) error {
	want := map[lexicalsegment.SectionID]uint64{
		lexicalsegment.SectionDocuments: uint64(len(documents)), lexicalsegment.SectionFields: uint64(len(fields)), lexicalsegment.SectionDictionary: uint64(len(index.Terms)), lexicalsegment.SectionPostings: index.PostingCount, lexicalsegment.SectionPositions: index.PositionCount, lexicalsegment.SectionOffsets: index.OffsetCount, lexicalsegment.SectionForwardInventory: uint64(len(index.Forward)), lexicalsegment.SectionStatistics: uint64(len(statistics.Fields) + len(statistics.GlobalTerms) + len(statistics.FieldTerms)),
	}
	for _, entry := range entries {
		if expected, ok := want[entry.id]; ok && entry.itemCount != expected {
			return fmt.Errorf("%w: section %d item count", ErrCorrupt, entry.id)
		}
	}
	return nil
}

func knownSection(id lexicalsegment.SectionID) (string, bool) {
	switch id {
	case lexicalsegment.SectionDocuments:
		return "DOCUMENTS", true
	case lexicalsegment.SectionFields:
		return "FIELDS", true
	case lexicalsegment.SectionDictionary:
		return "DICTIONARY", true
	case lexicalsegment.SectionPostings:
		return "POSTINGS", true
	case lexicalsegment.SectionPositions:
		return "POSITIONS", true
	case lexicalsegment.SectionOffsets:
		return "OFFSETS", true
	case lexicalsegment.SectionForwardInventory:
		return "FORWARD_INVENTORY", true
	case lexicalsegment.SectionStatistics:
		return "STATISTICS", true
	default:
		return "", false
	}
}

func (r *Reader) SegmentID() string {
	if r == nil {
		return ""
	}
	return r.segmentID
}

func (r *Reader) IndexVersionID() string {
	if r == nil {
		return ""
	}
	return r.indexVersionID
}

func (r *Reader) Metadata() Metadata {
	if r == nil {
		return Metadata{}
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	value := r.metadata
	value.SectionSHA256 = cloneSectionDigests(value.SectionSHA256)
	return value
}

func (r *Reader) Documents() ([]DocumentRecord, error) {
	if r == nil {
		return nil, ErrClosed
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, ErrClosed
	}
	return append([]DocumentRecord(nil), r.documents...), nil
}

func (r *Reader) Fields() ([]FieldRecord, error) {
	if r == nil {
		return nil, ErrClosed
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, ErrClosed
	}
	out := append([]FieldRecord(nil), r.fields...)
	for index := range out {
		out[index].Values = append([]ValueRecord(nil), out[index].Values...)
	}
	return out, nil
}

func (r *Reader) Statistics() (Statistics, error) {
	if r == nil {
		return Statistics{}, ErrClosed
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return Statistics{}, ErrClosed
	}
	value := r.statistics
	value.Fields = append([]FieldStatistics(nil), value.Fields...)
	value.GlobalTerms = append([]TermStatistics(nil), value.GlobalTerms...)
	value.FieldTerms = append([]FieldTermStatistics(nil), value.FieldTerms...)
	return value, nil
}

func (r *Reader) Snapshot() (Snapshot, error) {
	if r == nil {
		return Snapshot{}, ErrClosed
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return Snapshot{}, ErrClosed
	}
	documents := append([]DocumentRecord(nil), r.documents...)
	fields := append([]FieldRecord(nil), r.fields...)
	for index := range fields {
		fields[index].Values = append([]ValueRecord(nil), fields[index].Values...)
	}
	index := r.index
	index.Terms = make([]lexicalcodec.TermEntry, len(r.index.Terms))
	for termIndex, term := range r.index.Terms {
		index.Terms[termIndex] = term
		index.Terms[termIndex].Postings = make([]lexicalcodec.Posting, len(term.Postings))
		for postingIndex, posting := range term.Postings {
			index.Terms[termIndex].Postings[postingIndex] = posting
			index.Terms[termIndex].Postings[postingIndex].Occurrences = append([]lexicalcodec.Occurrence(nil), posting.Occurrences...)
		}
	}
	index.Forward = make([]lexicalcodec.ForwardValue, len(r.index.Forward))
	for valueIndex, value := range r.index.Forward {
		index.Forward[valueIndex] = value
		index.Forward[valueIndex].Terms = append([]lexicalcodec.TermFrequency(nil), value.Terms...)
	}
	statistics := r.statistics
	statistics.Fields = append([]FieldStatistics(nil), statistics.Fields...)
	statistics.GlobalTerms = append([]TermStatistics(nil), statistics.GlobalTerms...)
	statistics.FieldTerms = append([]FieldTermStatistics(nil), statistics.FieldTerms...)
	return Snapshot{SegmentID: r.segmentID, IndexVersionID: r.indexVersionID, Documents: documents, Fields: fields, Index: index, Statistics: statistics}, nil
}

func (r *Reader) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	r.documents, r.fields, r.index.Terms, r.index.Forward = nil, nil, nil, nil
	return nil
}

func writeAlignmentPadding(buffer *bytes.Buffer, alignment uint64) {
	padding := (alignment - uint64(buffer.Len())%alignment) % alignment
	if padding != 0 {
		_, _ = buffer.Write(make([]byte, padding))
	}
}

func allZero(payload []byte) bool {
	for _, value := range payload {
		if value != 0 {
			return false
		}
	}
	return true
}

func parseRequiredUUID(value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, errors.New("UUID is required")
	}
	return id, nil
}

func digestHex(payload []byte) string {
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:])
}

func cloneSectionDigests(input map[lexicalsegment.SectionID]string) map[lexicalsegment.SectionID]string {
	out := make(map[lexicalsegment.SectionID]string, len(input))
	for key, value := range input {
		out[key] = value
	}
	return out
}
