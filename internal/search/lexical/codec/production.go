package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/google/uuid"
	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
)

const (
	productionCodecVersion = uint16(1)
	dictionaryHeaderBytes  = 12
	postingsHeaderBytes    = 20
	occurrenceHeaderBytes  = 12
)

type ProductionSections struct {
	Dictionary []byte
	Postings   []byte
	Positions  []byte
	Offsets    []byte
	Forward    []byte
	TermCount  uint64
	BlockCount uint64
}

type DictionaryEntry struct {
	LexicalFieldID string
	Term           string
	PostingOffset  uint64
	PostingLength  uint64
	PostingCount   uint64
	BlockCount     uint64
}

type PostingReference struct {
	DocumentID     uint32
	Frequency      uint32
	FieldLength    uint32
	HasPositions   bool
	HasOffsets     bool
	PositionOffset uint64
	PositionLength uint64
	OffsetOffset   uint64
	OffsetLength   uint64
}

type PostingBlock struct {
	FirstDocumentID    uint32
	LastDocumentID     uint32
	MaximumFrequency   uint32
	MinimumFieldLength uint32
	Postings           []PostingReference
}

func EncodeProduction(index Index) (ProductionSections, error) {
	if err := Validate(index); err != nil {
		return ProductionSections{}, err
	}
	var positionsPayload, offsetsPayload, postingsPayload bytes.Buffer
	dictionary := make([]DictionaryEntry, 0, len(index.Terms))
	var blockCount uint64
	for _, entry := range index.Terms {
		references := make([]PostingReference, 0, len(entry.Postings))
		for _, posting := range entry.Postings {
			reference := PostingReference{DocumentID: posting.DocumentID, Frequency: posting.Frequency(), FieldLength: posting.FieldLength, HasPositions: posting.HasPositions, HasOffsets: posting.HasOffsets}
			if posting.HasPositions {
				encoded, err := encodePositions(posting.Occurrences)
				if err != nil {
					return ProductionSections{}, err
				}
				reference.PositionOffset = occurrenceHeaderBytes + uint64(positionsPayload.Len())
				reference.PositionLength = uint64(len(encoded))
				_, _ = positionsPayload.Write(encoded)
			}
			if posting.HasOffsets {
				encoded, err := encodeOffsets(posting.Occurrences)
				if err != nil {
					return ProductionSections{}, err
				}
				reference.OffsetOffset = occurrenceHeaderBytes + uint64(offsetsPayload.Len())
				reference.OffsetLength = uint64(len(encoded))
				_, _ = offsetsPayload.Write(encoded)
			}
			references = append(references, reference)
		}
		postingOffset := postingsHeaderBytes + uint64(postingsPayload.Len())
		termBlocks := uint64(0)
		for start := 0; start < len(references); start += int(lexicalsegment.PostingBlockSize) {
			end := start + int(lexicalsegment.PostingBlockSize)
			if end > len(references) {
				end = len(references)
			}
			encoded, err := encodePostingBlock(references[start:end])
			if err != nil {
				return ProductionSections{}, err
			}
			appendUvarint(&postingsPayload, uint64(len(encoded)))
			_, _ = postingsPayload.Write(encoded)
			termBlocks++
			blockCount++
		}
		dictionary = append(dictionary, DictionaryEntry{LexicalFieldID: entry.LexicalFieldID, Term: entry.Term, PostingOffset: postingOffset, PostingLength: postingsHeaderBytes + uint64(postingsPayload.Len()) - postingOffset, PostingCount: uint64(len(references)), BlockCount: termBlocks})
	}

	positions := encodeOccurrenceSection(index.PositionCount, positionsPayload.Bytes())
	var offsets []byte
	if index.HasOffsets {
		offsets = encodeOccurrenceSection(index.OffsetCount, offsetsPayload.Bytes())
	}
	postings := make([]byte, postingsHeaderBytes+postingsPayload.Len())
	binary.LittleEndian.PutUint16(postings[0:2], productionCodecVersion)
	binary.LittleEndian.PutUint64(postings[4:12], blockCount)
	binary.LittleEndian.PutUint64(postings[12:20], index.PostingCount)
	copy(postings[postingsHeaderBytes:], postingsPayload.Bytes())
	dictionaryPayload, err := encodeDictionary(dictionary)
	if err != nil {
		return ProductionSections{}, err
	}
	forwardPayload, err := EncodeForward(index.Forward)
	if err != nil {
		return ProductionSections{}, err
	}
	return ProductionSections{Dictionary: dictionaryPayload, Postings: postings, Positions: positions, Offsets: offsets, Forward: forwardPayload, TermCount: uint64(len(dictionary)), BlockCount: blockCount}, nil
}

func DecodeProduction(sections ProductionSections) (Index, error) {
	dictionary, err := DecodeDictionary(sections.Dictionary)
	if err != nil {
		return Index{}, err
	}
	postingBlocks, postingCount, err := decodePostingsHeader(sections.Postings)
	if err != nil {
		return Index{}, err
	}
	positionCount, err := decodeOccurrenceHeader(sections.Positions, true)
	if err != nil {
		return Index{}, err
	}
	var offsetCount uint64
	if len(sections.Offsets) != 0 {
		offsetCount, err = decodeOccurrenceHeader(sections.Offsets, false)
		if err != nil {
			return Index{}, err
		}
	}
	forward, err := DecodeForward(sections.Forward)
	if err != nil {
		return Index{}, err
	}
	index := Index{Terms: make([]TermEntry, 0, len(dictionary)), Forward: forward, HasOffsets: len(sections.Offsets) != 0}
	var decodedBlocks, decodedPostings, decodedPositions, decodedOffsets uint64
	nextPostingOffset := uint64(postingsHeaderBytes)
	nextPositionOffset := uint64(occurrenceHeaderBytes)
	nextOffsetOffset := uint64(occurrenceHeaderBytes)
	for _, entry := range dictionary {
		if entry.PostingOffset != nextPostingOffset || entry.PostingLength == 0 || entry.PostingOffset > uint64(len(sections.Postings)) || entry.PostingLength > uint64(len(sections.Postings))-entry.PostingOffset {
			return Index{}, fmt.Errorf("%w: posting stream range is invalid or non-contiguous", ErrInvalid)
		}
		stream := sections.Postings[entry.PostingOffset : entry.PostingOffset+entry.PostingLength]
		references, blocks, err := DecodePostingStream(stream, entry.PostingCount, entry.BlockCount)
		if err != nil {
			return Index{}, err
		}
		term := TermEntry{LexicalFieldID: entry.LexicalFieldID, Term: entry.Term, Postings: make([]Posting, 0, len(references))}
		for _, reference := range references {
			posting := Posting{DocumentID: reference.DocumentID, FieldLength: reference.FieldLength, HasPositions: reference.HasPositions, HasOffsets: reference.HasOffsets, Occurrences: make([]Occurrence, reference.Frequency)}
			if reference.HasPositions {
				if reference.PositionOffset != nextPositionOffset {
					return Index{}, fmt.Errorf("%w: position stream is non-contiguous", ErrInvalid)
				}
				occurrences, err := decodePositions(sliceRange(sections.Positions, reference.PositionOffset, reference.PositionLength), reference.Frequency)
				if err != nil {
					return Index{}, err
				}
				copy(posting.Occurrences, occurrences)
				nextPositionOffset += reference.PositionLength
				decodedPositions += uint64(reference.Frequency)
			} else if reference.PositionOffset != 0 || reference.PositionLength != 0 {
				return Index{}, fmt.Errorf("%w: unexpected position reference", ErrInvalid)
			}
			if reference.HasOffsets {
				if len(sections.Offsets) == 0 || reference.OffsetOffset != nextOffsetOffset {
					return Index{}, fmt.Errorf("%w: offset stream is absent or non-contiguous", ErrInvalid)
				}
				occurrences, err := decodeOffsets(sliceRange(sections.Offsets, reference.OffsetOffset, reference.OffsetLength), reference.Frequency)
				if err != nil {
					return Index{}, err
				}
				for occurrenceIndex := range occurrences {
					if posting.HasPositions && posting.Occurrences[occurrenceIndex].ValueOrdinal != occurrences[occurrenceIndex].ValueOrdinal {
						return Index{}, fmt.Errorf("%w: position and offset value ordinals disagree", ErrInvalid)
					}
					posting.Occurrences[occurrenceIndex].ValueOrdinal = occurrences[occurrenceIndex].ValueOrdinal
					posting.Occurrences[occurrenceIndex].StartByte = occurrences[occurrenceIndex].StartByte
					posting.Occurrences[occurrenceIndex].EndByte = occurrences[occurrenceIndex].EndByte
				}
				nextOffsetOffset += reference.OffsetLength
				decodedOffsets += uint64(reference.Frequency)
			} else if reference.OffsetOffset != 0 || reference.OffsetLength != 0 {
				return Index{}, fmt.Errorf("%w: unexpected offset reference", ErrInvalid)
			}
			term.Postings = append(term.Postings, posting)
		}
		index.Terms = append(index.Terms, term)
		decodedBlocks += blocks
		decodedPostings += uint64(len(references))
		nextPostingOffset += entry.PostingLength
	}
	if nextPostingOffset != uint64(len(sections.Postings)) || nextPositionOffset != uint64(len(sections.Positions)) || len(sections.Offsets) != 0 && nextOffsetOffset != uint64(len(sections.Offsets)) {
		return Index{}, fmt.Errorf("%w: unreferenced production stream bytes", ErrInvalid)
	}
	if decodedBlocks != postingBlocks || decodedPostings != postingCount || decodedPositions != positionCount || decodedOffsets != offsetCount {
		return Index{}, fmt.Errorf("%w: production stream count mismatch", ErrInvalid)
	}
	index.PostingCount, index.PositionCount, index.OffsetCount = decodedPostings, decodedPositions, decodedOffsets
	if err := Validate(index); err != nil {
		return Index{}, err
	}
	return index, nil
}

func encodeDictionary(entries []DictionaryEntry) ([]byte, error) {
	var payload bytes.Buffer
	for _, entry := range entries {
		fieldID, err := uuid.Parse(entry.LexicalFieldID)
		if err != nil || fieldID == uuid.Nil || entry.Term == "" {
			return nil, fmt.Errorf("%w: dictionary identity", ErrInvalid)
		}
		_, _ = payload.Write(fieldID[:])
		appendUvarint(&payload, uint64(len(entry.Term)))
		_, _ = payload.WriteString(entry.Term)
		appendUvarint(&payload, entry.PostingOffset)
		appendUvarint(&payload, entry.PostingLength)
		appendUvarint(&payload, entry.PostingCount)
		appendUvarint(&payload, entry.BlockCount)
	}
	out := make([]byte, dictionaryHeaderBytes+payload.Len())
	binary.LittleEndian.PutUint16(out[0:2], productionCodecVersion)
	binary.LittleEndian.PutUint64(out[4:12], uint64(len(entries)))
	copy(out[dictionaryHeaderBytes:], payload.Bytes())
	return out, nil
}

func DecodeDictionary(payload []byte) ([]DictionaryEntry, error) {
	if len(payload) < dictionaryHeaderBytes {
		return nil, fmt.Errorf("%w: dictionary header", ErrInvalid)
	}
	if version := binary.LittleEndian.Uint16(payload[0:2]); version != productionCodecVersion {
		return nil, fmt.Errorf("%w: dictionary version %d", ErrIncompatible, version)
	}
	if binary.LittleEndian.Uint16(payload[2:4]) != 0 {
		return nil, fmt.Errorf("%w: dictionary header", ErrInvalid)
	}
	count := binary.LittleEndian.Uint64(payload[4:12])
	if count > lexicalsegment.MaximumPostings || count > uint64(math.MaxInt) {
		return nil, fmt.Errorf("%w: dictionary count", ErrInvalid)
	}
	reader := bytes.NewReader(payload[dictionaryHeaderBytes:])
	if count > uint64(reader.Len()/22) {
		return nil, fmt.Errorf("%w: dictionary count exceeds remaining bytes", ErrInvalid)
	}
	entries := make([]DictionaryEntry, 0, int(count))
	var previous termKey
	for index := uint64(0); index < count; index++ {
		var rawID [16]byte
		if _, err := io.ReadFull(reader, rawID[:]); err != nil {
			return nil, fmt.Errorf("%w: dictionary field id: %v", ErrInvalid, err)
		}
		fieldID, err := uuid.FromBytes(rawID[:])
		if err != nil || fieldID == uuid.Nil {
			return nil, fmt.Errorf("%w: dictionary field id", ErrInvalid)
		}
		termLength, err := readUvarint(reader)
		if err != nil || termLength == 0 || termLength > uint64(lexicalsegment.MaximumNormalizedTermBytes) || termLength > uint64(reader.Len()) {
			return nil, fmt.Errorf("%w: dictionary term length", ErrInvalid)
		}
		termBytes := make([]byte, int(termLength))
		if _, err := io.ReadFull(reader, termBytes); err != nil {
			return nil, fmt.Errorf("%w: dictionary term: %v", ErrInvalid, err)
		}
		values := make([]uint64, 4)
		for valueIndex := range values {
			value, err := readUvarint(reader)
			if err != nil {
				return nil, fmt.Errorf("%w: dictionary reference: %v", ErrInvalid, err)
			}
			values[valueIndex] = value
		}
		entry := DictionaryEntry{LexicalFieldID: fieldID.String(), Term: string(termBytes), PostingOffset: values[0], PostingLength: values[1], PostingCount: values[2], BlockCount: values[3]}
		key := termKey{field: entry.LexicalFieldID, term: entry.Term}
		if index > 0 && compareTermKey(previous, key) >= 0 {
			return nil, fmt.Errorf("%w: dictionary order", ErrInvalid)
		}
		if entry.PostingCount == 0 || entry.PostingCount > lexicalsegment.MaximumPostings || entry.BlockCount == 0 || entry.BlockCount > entry.PostingCount || entry.BlockCount != (entry.PostingCount+uint64(lexicalsegment.PostingBlockSize)-1)/uint64(lexicalsegment.PostingBlockSize) {
			return nil, fmt.Errorf("%w: dictionary posting counts", ErrInvalid)
		}
		entries = append(entries, entry)
		previous = key
	}
	if reader.Len() != 0 {
		return nil, fmt.Errorf("%w: trailing dictionary bytes", ErrInvalid)
	}
	return entries, nil
}

func encodePostingBlock(postings []PostingReference) ([]byte, error) {
	if len(postings) == 0 || len(postings) > int(lexicalsegment.PostingBlockSize) {
		return nil, fmt.Errorf("%w: posting block count", ErrInvalid)
	}
	var payload bytes.Buffer
	first, last := postings[0].DocumentID, postings[len(postings)-1].DocumentID
	maxFrequency := uint32(0)
	minimumFieldLength := uint32(math.MaxUint32)
	for _, posting := range postings {
		if posting.Frequency > maxFrequency {
			maxFrequency = posting.Frequency
		}
		if posting.FieldLength < minimumFieldLength {
			minimumFieldLength = posting.FieldLength
		}
	}
	for _, value := range []uint64{uint64(len(postings)), uint64(first), uint64(last), uint64(maxFrequency), uint64(minimumFieldLength)} {
		appendUvarint(&payload, value)
	}
	previousDocument := uint32(0)
	for _, posting := range postings {
		if posting.DocumentID == 0 || posting.DocumentID <= previousDocument || posting.Frequency == 0 || posting.FieldLength < posting.Frequency {
			return nil, fmt.Errorf("%w: posting block order", ErrInvalid)
		}
		flags := uint64(0)
		if posting.HasPositions {
			flags |= 1
		}
		if posting.HasOffsets {
			flags |= 2
		}
		for _, value := range []uint64{uint64(posting.DocumentID - previousDocument), uint64(posting.Frequency), uint64(posting.FieldLength), flags, posting.PositionOffset, posting.PositionLength, posting.OffsetOffset, posting.OffsetLength} {
			appendUvarint(&payload, value)
		}
		previousDocument = posting.DocumentID
	}
	return payload.Bytes(), nil
}

func DecodePostingStream(payload []byte, expectedPostings, expectedBlocks uint64) ([]PostingReference, uint64, error) {
	if expectedPostings > uint64(len(payload)/8) || expectedBlocks > uint64(len(payload)/6) || expectedPostings > uint64(math.MaxInt) {
		return nil, 0, fmt.Errorf("%w: posting counts exceed stream bytes", ErrInvalid)
	}
	reader := bytes.NewReader(payload)
	postings := make([]PostingReference, 0, int(expectedPostings))
	var blocks uint64
	for reader.Len() != 0 {
		blockLength, err := readUvarint(reader)
		if err != nil || blockLength == 0 || blockLength > uint64(reader.Len()) {
			return nil, 0, fmt.Errorf("%w: posting block length", ErrInvalid)
		}
		blockPayload := make([]byte, int(blockLength))
		if _, err := io.ReadFull(reader, blockPayload); err != nil {
			return nil, 0, fmt.Errorf("%w: posting block: %v", ErrInvalid, err)
		}
		block, err := DecodePostingBlock(blockPayload)
		if err != nil {
			return nil, 0, err
		}
		postings = append(postings, block.Postings...)
		blocks++
		if uint64(len(postings)) > expectedPostings || blocks > expectedBlocks {
			return nil, 0, fmt.Errorf("%w: posting stream exceeds declared counts", ErrInvalid)
		}
	}
	if uint64(len(postings)) != expectedPostings || blocks != expectedBlocks {
		return nil, 0, fmt.Errorf("%w: posting stream count mismatch", ErrInvalid)
	}
	return postings, blocks, nil
}

func DecodePostingBlock(payload []byte) (PostingBlock, error) {
	reader := bytes.NewReader(payload)
	values := make([]uint64, 5)
	for index := range values {
		value, err := readUvarint(reader)
		if err != nil {
			return PostingBlock{}, fmt.Errorf("%w: posting block header: %v", ErrInvalid, err)
		}
		values[index] = value
	}
	if values[0] == 0 || values[0] > uint64(lexicalsegment.PostingBlockSize) || values[1] == 0 || values[2] < values[1] || values[2] > math.MaxUint32 || values[3] == 0 || values[3] > uint64(lexicalsegment.MaximumPositionsPerPosting) || values[4] == 0 || values[4] > math.MaxUint32 {
		return PostingBlock{}, fmt.Errorf("%w: posting block header values", ErrInvalid)
	}
	block := PostingBlock{FirstDocumentID: uint32(values[1]), LastDocumentID: uint32(values[2]), MaximumFrequency: uint32(values[3]), MinimumFieldLength: uint32(values[4]), Postings: make([]PostingReference, 0, int(values[0]))}
	previousDocument := uint32(0)
	computedMax := uint32(0)
	computedMinimum := uint32(math.MaxUint32)
	for index := uint64(0); index < values[0]; index++ {
		encoded := make([]uint64, 8)
		for valueIndex := range encoded {
			value, err := readUvarint(reader)
			if err != nil {
				return PostingBlock{}, fmt.Errorf("%w: posting record: %v", ErrInvalid, err)
			}
			encoded[valueIndex] = value
		}
		if encoded[0] == 0 || encoded[0] > math.MaxUint32 || uint64(previousDocument)+encoded[0] > math.MaxUint32 || encoded[1] == 0 || encoded[1] > uint64(lexicalsegment.MaximumPositionsPerPosting) || encoded[2] < encoded[1] || encoded[2] > math.MaxUint32 || encoded[3] > 3 {
			return PostingBlock{}, fmt.Errorf("%w: posting record values", ErrInvalid)
		}
		documentID := previousDocument + uint32(encoded[0])
		posting := PostingReference{DocumentID: documentID, Frequency: uint32(encoded[1]), FieldLength: uint32(encoded[2]), HasPositions: encoded[3]&1 != 0, HasOffsets: encoded[3]&2 != 0, PositionOffset: encoded[4], PositionLength: encoded[5], OffsetOffset: encoded[6], OffsetLength: encoded[7]}
		if posting.HasPositions != (posting.PositionLength != 0) || posting.HasOffsets != (posting.OffsetLength != 0) || !posting.HasPositions && posting.PositionOffset != 0 || !posting.HasOffsets && posting.OffsetOffset != 0 {
			return PostingBlock{}, fmt.Errorf("%w: posting occurrence references", ErrInvalid)
		}
		block.Postings = append(block.Postings, posting)
		previousDocument = documentID
		if posting.Frequency > computedMax {
			computedMax = posting.Frequency
		}
		if posting.FieldLength < computedMinimum {
			computedMinimum = posting.FieldLength
		}
	}
	if reader.Len() != 0 || block.Postings[0].DocumentID != block.FirstDocumentID || block.Postings[len(block.Postings)-1].DocumentID != block.LastDocumentID || computedMax != block.MaximumFrequency || computedMinimum != block.MinimumFieldLength {
		return PostingBlock{}, fmt.Errorf("%w: posting block bounds", ErrInvalid)
	}
	return block, nil
}

func encodePositions(occurrences []Occurrence) ([]byte, error) {
	var payload bytes.Buffer
	appendUvarint(&payload, uint64(len(occurrences)))
	var previousValue, previousPosition uint32
	for index, occurrence := range occurrences {
		valueDelta := occurrence.ValueOrdinal
		positionDelta := occurrence.Position
		if index > 0 {
			valueDelta = occurrence.ValueOrdinal - previousValue
			if valueDelta == 0 {
				positionDelta = occurrence.Position - previousPosition
			}
		}
		appendUvarint(&payload, uint64(valueDelta))
		appendUvarint(&payload, uint64(positionDelta))
		previousValue, previousPosition = occurrence.ValueOrdinal, occurrence.Position
	}
	return payload.Bytes(), nil
}

func decodePositions(payload []byte, expected uint32) ([]Occurrence, error) {
	if uint64(expected) > uint64(len(payload)/2) {
		return nil, fmt.Errorf("%w: position count exceeds stream bytes", ErrInvalid)
	}
	reader := bytes.NewReader(payload)
	count, err := readUvarint(reader)
	if err != nil || count != uint64(expected) {
		return nil, fmt.Errorf("%w: position count", ErrInvalid)
	}
	out := make([]Occurrence, 0, expected)
	var previousValue, previousPosition uint32
	for index := uint32(0); index < expected; index++ {
		valueDelta, err := readUvarint(reader)
		if err != nil || valueDelta > math.MaxUint32 || uint64(previousValue)+valueDelta > math.MaxUint32 {
			return nil, fmt.Errorf("%w: position value delta", ErrInvalid)
		}
		positionDelta, err := readUvarint(reader)
		if err != nil || positionDelta > math.MaxUint32 {
			return nil, fmt.Errorf("%w: position delta", ErrInvalid)
		}
		value := uint32(valueDelta)
		position := uint32(positionDelta)
		if index > 0 {
			value = previousValue + uint32(valueDelta)
			if valueDelta == 0 {
				if uint64(previousPosition)+positionDelta > math.MaxUint32 {
					return nil, fmt.Errorf("%w: position overflow", ErrInvalid)
				}
				position = previousPosition + uint32(positionDelta)
			}
		}
		out = append(out, Occurrence{ValueOrdinal: value, Position: position})
		previousValue, previousPosition = value, position
	}
	if reader.Len() != 0 {
		return nil, fmt.Errorf("%w: trailing position bytes", ErrInvalid)
	}
	return out, nil
}

func encodeOffsets(occurrences []Occurrence) ([]byte, error) {
	var payload bytes.Buffer
	appendUvarint(&payload, uint64(len(occurrences)))
	var previousValue, previousStart uint32
	for index, occurrence := range occurrences {
		valueDelta := occurrence.ValueOrdinal
		startDelta := occurrence.StartByte
		if index > 0 {
			valueDelta = occurrence.ValueOrdinal - previousValue
			if valueDelta == 0 {
				startDelta = occurrence.StartByte - previousStart
			}
		}
		appendUvarint(&payload, uint64(valueDelta))
		appendUvarint(&payload, uint64(startDelta))
		appendUvarint(&payload, uint64(occurrence.EndByte-occurrence.StartByte))
		previousValue, previousStart = occurrence.ValueOrdinal, occurrence.StartByte
	}
	return payload.Bytes(), nil
}

func decodeOffsets(payload []byte, expected uint32) ([]Occurrence, error) {
	if uint64(expected) > uint64(len(payload)/3) {
		return nil, fmt.Errorf("%w: offset count exceeds stream bytes", ErrInvalid)
	}
	reader := bytes.NewReader(payload)
	count, err := readUvarint(reader)
	if err != nil || count != uint64(expected) {
		return nil, fmt.Errorf("%w: offset count", ErrInvalid)
	}
	out := make([]Occurrence, 0, expected)
	var previousValue, previousStart uint32
	for index := uint32(0); index < expected; index++ {
		valueDelta, err := readUvarint(reader)
		if err != nil || valueDelta > math.MaxUint32 || uint64(previousValue)+valueDelta > math.MaxUint32 {
			return nil, fmt.Errorf("%w: offset value delta", ErrInvalid)
		}
		startDelta, err := readUvarint(reader)
		if err != nil || startDelta > math.MaxUint32 {
			return nil, fmt.Errorf("%w: offset start delta", ErrInvalid)
		}
		length, err := readUvarint(reader)
		if err != nil || length > math.MaxUint32 {
			return nil, fmt.Errorf("%w: offset length", ErrInvalid)
		}
		value := uint32(valueDelta)
		start := uint32(startDelta)
		if index > 0 {
			value = previousValue + uint32(valueDelta)
			if valueDelta == 0 {
				if uint64(previousStart)+startDelta > math.MaxUint32 {
					return nil, fmt.Errorf("%w: offset start overflow", ErrInvalid)
				}
				start = previousStart + uint32(startDelta)
			}
		}
		if uint64(start)+length > math.MaxUint32 {
			return nil, fmt.Errorf("%w: offset end overflow", ErrInvalid)
		}
		out = append(out, Occurrence{ValueOrdinal: value, StartByte: start, EndByte: start + uint32(length)})
		previousValue, previousStart = value, start
	}
	if reader.Len() != 0 {
		return nil, fmt.Errorf("%w: trailing offset bytes", ErrInvalid)
	}
	return out, nil
}

func EncodeForward(values []ForwardValue) ([]byte, error) {
	if err := validateForward(values); err != nil {
		return nil, err
	}
	var payload bytes.Buffer
	for _, value := range values {
		fieldID, err := uuid.Parse(value.LexicalFieldID)
		if err != nil || fieldID == uuid.Nil || value.DocumentID == 0 {
			return nil, fmt.Errorf("%w: forward identity", ErrInvalid)
		}
		appendUvarint(&payload, uint64(value.DocumentID))
		_, _ = payload.Write(fieldID[:])
		appendUvarint(&payload, uint64(value.ValueOrdinal))
		appendUvarint(&payload, uint64(value.FieldLength))
		appendUvarint(&payload, uint64(len(value.Terms)))
		var frequencyTotal uint64
		var previousTerm string
		for termIndex, term := range value.Terms {
			if term.Term == "" || len(term.Term) > int(lexicalsegment.MaximumNormalizedTermBytes) || term.Frequency == 0 || termIndex > 0 && term.Term <= previousTerm {
				return nil, fmt.Errorf("%w: forward term inventory", ErrInvalid)
			}
			appendUvarint(&payload, uint64(len(term.Term)))
			_, _ = payload.WriteString(term.Term)
			appendUvarint(&payload, uint64(term.Frequency))
			frequencyTotal += uint64(term.Frequency)
			previousTerm = term.Term
		}
		if frequencyTotal != uint64(value.FieldLength) {
			return nil, fmt.Errorf("%w: forward field length", ErrInvalid)
		}
	}
	out := make([]byte, occurrenceHeaderBytes+payload.Len())
	binary.LittleEndian.PutUint16(out[0:2], productionCodecVersion)
	binary.LittleEndian.PutUint64(out[4:12], uint64(len(values)))
	copy(out[occurrenceHeaderBytes:], payload.Bytes())
	return out, nil
}

func DecodeForward(payload []byte) ([]ForwardValue, error) {
	if len(payload) < occurrenceHeaderBytes {
		return nil, fmt.Errorf("%w: forward header", ErrInvalid)
	}
	if version := binary.LittleEndian.Uint16(payload[0:2]); version != productionCodecVersion {
		return nil, fmt.Errorf("%w: forward version %d", ErrIncompatible, version)
	}
	if binary.LittleEndian.Uint16(payload[2:4]) != 0 {
		return nil, fmt.Errorf("%w: forward header", ErrInvalid)
	}
	count := binary.LittleEndian.Uint64(payload[4:12])
	if count > lexicalsegment.MaximumPositions || count > uint64(math.MaxInt) {
		return nil, fmt.Errorf("%w: forward count", ErrInvalid)
	}
	reader := bytes.NewReader(payload[occurrenceHeaderBytes:])
	if count > uint64(reader.Len()/20) {
		return nil, fmt.Errorf("%w: forward count exceeds remaining bytes", ErrInvalid)
	}
	values := make([]ForwardValue, 0, int(count))
	var previousDocument, previousOrdinal uint32
	var previousField [16]byte
	for index := uint64(0); index < count; index++ {
		documentID, err := readUvarint(reader)
		if err != nil || documentID == 0 || documentID > math.MaxUint32 {
			return nil, fmt.Errorf("%w: forward document id", ErrInvalid)
		}
		var rawField [16]byte
		if _, err := io.ReadFull(reader, rawField[:]); err != nil {
			return nil, fmt.Errorf("%w: forward field id", ErrInvalid)
		}
		fieldID, err := uuid.FromBytes(rawField[:])
		if err != nil || fieldID == uuid.Nil {
			return nil, fmt.Errorf("%w: forward field id", ErrInvalid)
		}
		ordinal, err := readUvarint(reader)
		if err != nil || ordinal > math.MaxUint32 {
			return nil, fmt.Errorf("%w: forward value ordinal", ErrInvalid)
		}
		fieldLength, err := readUvarint(reader)
		if err != nil || fieldLength > math.MaxUint32 {
			return nil, fmt.Errorf("%w: forward field length", ErrInvalid)
		}
		termCount, err := readUvarint(reader)
		if err != nil || termCount > uint64(reader.Len()) || termCount > uint64(math.MaxInt) {
			return nil, fmt.Errorf("%w: forward term count", ErrInvalid)
		}
		currentDocument, currentOrdinal := uint32(documentID), uint32(ordinal)
		if index > 0 {
			fieldComparison := bytes.Compare(previousField[:], rawField[:])
			if currentDocument < previousDocument || currentDocument == previousDocument && (fieldComparison > 0 || fieldComparison == 0 && currentOrdinal <= previousOrdinal) {
				return nil, fmt.Errorf("%w: forward inventory order", ErrInvalid)
			}
		}
		value := ForwardValue{DocumentID: currentDocument, LexicalFieldID: fieldID.String(), ValueOrdinal: currentOrdinal, FieldLength: uint32(fieldLength), Terms: make([]TermFrequency, 0, int(termCount))}
		var frequencyTotal uint64
		var previousTerm string
		for termIndex := uint64(0); termIndex < termCount; termIndex++ {
			termLength, err := readUvarint(reader)
			if err != nil || termLength == 0 || termLength > uint64(lexicalsegment.MaximumNormalizedTermBytes) || termLength > uint64(reader.Len()) {
				return nil, fmt.Errorf("%w: forward term length", ErrInvalid)
			}
			termBytes := make([]byte, int(termLength))
			if _, err := io.ReadFull(reader, termBytes); err != nil {
				return nil, fmt.Errorf("%w: forward term", ErrInvalid)
			}
			frequency, err := readUvarint(reader)
			if err != nil || frequency == 0 || frequency > math.MaxUint32 {
				return nil, fmt.Errorf("%w: forward term frequency", ErrInvalid)
			}
			term := string(termBytes)
			if termIndex > 0 && term <= previousTerm {
				return nil, fmt.Errorf("%w: forward term order", ErrInvalid)
			}
			value.Terms = append(value.Terms, TermFrequency{Term: term, Frequency: uint32(frequency)})
			frequencyTotal += frequency
			previousTerm = term
		}
		if frequencyTotal != fieldLength {
			return nil, fmt.Errorf("%w: forward field length mismatch", ErrInvalid)
		}
		values = append(values, value)
		previousDocument, previousField, previousOrdinal = currentDocument, rawField, currentOrdinal
	}
	if reader.Len() != 0 {
		return nil, fmt.Errorf("%w: trailing forward bytes", ErrInvalid)
	}
	if err := validateForward(values); err != nil {
		return nil, err
	}
	return values, nil
}

func encodeOccurrenceSection(count uint64, payload []byte) []byte {
	out := make([]byte, occurrenceHeaderBytes+len(payload))
	binary.LittleEndian.PutUint16(out[0:2], productionCodecVersion)
	binary.LittleEndian.PutUint64(out[4:12], count)
	copy(out[occurrenceHeaderBytes:], payload)
	return out
}

func decodeOccurrenceHeader(payload []byte, positions bool) (uint64, error) {
	name := "offset"
	if positions {
		name = "position"
	}
	if len(payload) < occurrenceHeaderBytes {
		return 0, fmt.Errorf("%w: %s header", ErrInvalid, name)
	}
	if version := binary.LittleEndian.Uint16(payload[0:2]); version != productionCodecVersion {
		return 0, fmt.Errorf("%w: %s version %d", ErrIncompatible, name, version)
	}
	if binary.LittleEndian.Uint16(payload[2:4]) != 0 {
		return 0, fmt.Errorf("%w: %s header", ErrInvalid, name)
	}
	count := binary.LittleEndian.Uint64(payload[4:12])
	if count > lexicalsegment.MaximumPositions {
		return 0, fmt.Errorf("%w: %s count", ErrInvalid, name)
	}
	return count, nil
}

func decodePostingsHeader(payload []byte) (uint64, uint64, error) {
	if len(payload) < postingsHeaderBytes {
		return 0, 0, fmt.Errorf("%w: postings header", ErrInvalid)
	}
	if version := binary.LittleEndian.Uint16(payload[0:2]); version != productionCodecVersion {
		return 0, 0, fmt.Errorf("%w: postings version %d", ErrIncompatible, version)
	}
	if binary.LittleEndian.Uint16(payload[2:4]) != 0 {
		return 0, 0, fmt.Errorf("%w: postings header", ErrInvalid)
	}
	blocks := binary.LittleEndian.Uint64(payload[4:12])
	postings := binary.LittleEndian.Uint64(payload[12:20])
	if blocks > postings || postings > lexicalsegment.MaximumPostings {
		return 0, 0, fmt.Errorf("%w: postings counts", ErrInvalid)
	}
	return blocks, postings, nil
}

func sliceRange(payload []byte, offset, length uint64) []byte {
	if offset > uint64(len(payload)) || length > uint64(len(payload))-offset || length > uint64(math.MaxInt) {
		return nil
	}
	return payload[offset : offset+length]
}

func appendUvarint(buffer *bytes.Buffer, value uint64) {
	var raw [binary.MaxVarintLen64]byte
	length := binary.PutUvarint(raw[:], value)
	_, _ = buffer.Write(raw[:length])
}

func readUvarint(reader io.ByteReader) (uint64, error) {
	value, err := binary.ReadUvarint(reader)
	if err != nil {
		return 0, err
	}
	return value, nil
}

func IsInvalid(err error) bool      { return errors.Is(err, ErrInvalid) }
func IsIncompatible(err error) bool { return errors.Is(err, ErrIncompatible) }
