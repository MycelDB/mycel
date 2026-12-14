package target

import (
	"context"
	"fmt"
	"sort"

	lexicalcodec "github.com/myceldb/mycel/internal/search/lexical/codec"
	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
)

func BuildSnapshotBytes(ctx context.Context, segmentIDValue, indexVersionIDValue string, snapshot Snapshot) ([]byte, Metadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, Metadata{}, err
	}
	segmentID, err := parseRequiredUUID(segmentIDValue)
	if err != nil {
		return nil, Metadata{}, fmt.Errorf("%w: segment identity", ErrIncompatible)
	}
	indexVersionID, err := parseRequiredUUID(indexVersionIDValue)
	if err != nil {
		return nil, Metadata{}, fmt.Errorf("%w: index version identity", ErrIncompatible)
	}
	binding := snapshot.Statistics.Binding.Normalized()
	if err := binding.Validate(); err != nil {
		return nil, Metadata{}, err
	}
	if err := admitSnapshot(ctx, snapshot); err != nil {
		return nil, Metadata{}, err
	}
	documents := append([]DocumentRecord(nil), snapshot.Documents...)
	sort.Slice(documents, func(i, j int) bool { return uuidBytesLess(documents[i].DocumentID, documents[j].DocumentID) })
	localIDs := make(map[uint32]uint32, len(documents))
	for index := range documents {
		if documents[index].LocalID == 0 {
			return nil, Metadata{}, fmt.Errorf("%w: local document identity", ErrCorrupt)
		}
		if _, duplicate := localIDs[documents[index].LocalID]; duplicate {
			return nil, Metadata{}, fmt.Errorf("%w: duplicate local document identity", ErrCorrupt)
		}
		localIDs[documents[index].LocalID] = uint32(index + 1)
		documents[index].LocalID = uint32(index + 1)
	}
	fields := append([]FieldRecord(nil), snapshot.Fields...)
	for index := range fields {
		mapped, ok := localIDs[fields[index].DocumentID]
		if !ok {
			return nil, Metadata{}, fmt.Errorf("%w: field document identity", ErrCorrupt)
		}
		fields[index].DocumentID = mapped
		fields[index].Values = append([]ValueRecord(nil), fields[index].Values...)
	}
	index := snapshot.Index
	index.Terms = make([]lexicalcodec.TermEntry, len(snapshot.Index.Terms))
	for termIndex, term := range snapshot.Index.Terms {
		index.Terms[termIndex] = term
		index.Terms[termIndex].Postings = make([]lexicalcodec.Posting, len(term.Postings))
		for postingIndex, posting := range term.Postings {
			mapped, ok := localIDs[posting.DocumentID]
			if !ok {
				return nil, Metadata{}, fmt.Errorf("%w: posting document identity", ErrCorrupt)
			}
			posting.DocumentID = mapped
			posting.Occurrences = append([]lexicalcodec.Occurrence(nil), posting.Occurrences...)
			index.Terms[termIndex].Postings[postingIndex] = posting
		}
		sort.Slice(index.Terms[termIndex].Postings, func(i, j int) bool {
			return index.Terms[termIndex].Postings[i].DocumentID < index.Terms[termIndex].Postings[j].DocumentID
		})
	}
	index.Forward = make([]lexicalcodec.ForwardValue, len(snapshot.Index.Forward))
	for valueIndex, value := range snapshot.Index.Forward {
		mapped, ok := localIDs[value.DocumentID]
		if !ok {
			return nil, Metadata{}, fmt.Errorf("%w: forward document identity", ErrCorrupt)
		}
		value.DocumentID = mapped
		value.Terms = append([]lexicalcodec.TermFrequency(nil), value.Terms...)
		index.Forward[valueIndex] = value
	}
	sort.Slice(index.Forward, func(i, j int) bool {
		if index.Forward[i].DocumentID != index.Forward[j].DocumentID {
			return index.Forward[i].DocumentID < index.Forward[j].DocumentID
		}
		if index.Forward[i].LexicalFieldID != index.Forward[j].LexicalFieldID {
			return uuidBytesLess(index.Forward[i].LexicalFieldID, index.Forward[j].LexicalFieldID)
		}
		return index.Forward[i].ValueOrdinal < index.Forward[j].ValueOrdinal
	})
	if err := lexicalcodec.Validate(index); err != nil {
		return nil, Metadata{}, fmt.Errorf("%w: snapshot codec index: %v", ErrCorrupt, err)
	}
	documentsSection, documents, err := encodeDocumentRecords(documents)
	if err != nil {
		return nil, Metadata{}, err
	}
	fieldsSection, fields, err := encodeFieldRecords(fields, uint64(len(documents)))
	if err != nil {
		return nil, Metadata{}, err
	}
	statistics := buildStatistics(binding, documents, fields, index)
	if err := validateAggregate(documents, fields, index, statistics); err != nil {
		return nil, Metadata{}, err
	}
	encoded, err := lexicalcodec.EncodeProduction(index)
	if err != nil {
		return nil, Metadata{}, fmt.Errorf("%w: encode snapshot codec: %v", ErrCorrupt, err)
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
	sort.Slice(sections, func(i, j int) bool { return sections[i].id < sections[j].id })
	return assembleFile(ctx, segmentID, indexVersionID, sections, Metadata{DocumentCount: uint64(len(documents)), TermCount: uint64(len(index.Terms)), PostingCount: index.PostingCount, PositionCount: index.PositionCount, OffsetCount: index.OffsetCount})
}

func admitSnapshot(ctx context.Context, snapshot Snapshot) error {
	var admitted uint64
	charge := func(bytes uint64) error {
		if bytes > MaximumInMemorySegmentBytes-admitted {
			return fmt.Errorf("%w: estimated snapshot working set exceeds %d bytes", ErrAdmission, MaximumInMemorySegmentBytes)
		}
		admitted += bytes
		return nil
	}
	for range snapshot.Documents {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := charge(512); err != nil {
			return err
		}
	}
	for _, field := range snapshot.Fields {
		if err := charge(512 + uint64(len(field.Values))*128); err != nil {
			return err
		}
	}
	for _, entry := range snapshot.Index.Terms {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := charge(uint64(len(entry.Term)) + 512); err != nil {
			return err
		}
		for _, posting := range entry.Postings {
			if err := charge(512 + uint64(len(posting.Occurrences))*512); err != nil {
				return err
			}
		}
	}
	for _, inventory := range snapshot.Index.Forward {
		if err := charge(256); err != nil {
			return err
		}
		for _, term := range inventory.Terms {
			if err := charge(uint64(len(term.Term)) + 128); err != nil {
				return err
			}
		}
	}
	return nil
}

func WriteSnapshotFile(ctx context.Context, path, segmentID, indexVersionID string, snapshot Snapshot) (Metadata, error) {
	payload, metadata, err := BuildSnapshotBytes(ctx, segmentID, indexVersionID, snapshot)
	if err != nil {
		return Metadata{}, err
	}
	if err := writeFilePayload(ctx, path, payload); err != nil {
		return Metadata{}, err
	}
	return metadata, nil
}
