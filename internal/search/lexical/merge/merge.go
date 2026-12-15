// Package merge implements non-serving Phase 7 lexical buffering, immutable
// snapshot merging, deletion overlays, manifests, pinning, and recovery.
package merge

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicalcodec "github.com/myceldb/mycel/internal/search/lexical/codec"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalstatistics "github.com/myceldb/mycel/internal/search/lexical/statistics"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

var (
	ErrIncompatible = errors.New("lexical merge: incompatible generation")
	ErrAdmission    = errors.New("lexical merge: admission limit exceeded")
	ErrConflict     = errors.New("lexical merge: predecessor changed")
	ErrCorrupt      = errors.New("lexical merge: corrupt generation")
)

type DeletionOverlay map[string]uint64

type selectedDocument struct {
	snapshot int
	localID  uint32
	record   lexicaltarget.DocumentRecord
}

func Snapshots(snapshots []lexicaltarget.Snapshot, deletions DeletionOverlay) (lexicaltarget.Snapshot, error) {
	if len(snapshots) == 0 {
		return lexicaltarget.Snapshot{}, ErrIncompatible
	}
	ordered := append([]lexicaltarget.Snapshot(nil), snapshots...)
	sort.Slice(ordered, func(i, j int) bool { return uuidLess(ordered[i].SegmentID, ordered[j].SegmentID) })
	binding := ordered[0].Statistics.Binding.Normalized()
	if err := binding.Validate(); err != nil {
		return lexicaltarget.Snapshot{}, err
	}
	indexVersionID := canonicalUUID(ordered[0].IndexVersionID)
	if indexVersionID == "" {
		return lexicaltarget.Snapshot{}, ErrIncompatible
	}
	for _, snapshot := range ordered[1:] {
		candidate := snapshot.Statistics.Binding.Normalized()
		if !candidate.CompatiblePopulation(binding) || canonicalUUID(snapshot.IndexVersionID) != indexVersionID {
			return lexicaltarget.Snapshot{}, ErrIncompatible
		}
		if candidate.SourceRevision > binding.SourceRevision {
			binding.SourceRevision = candidate.SourceRevision
		}
	}
	selected := make(map[string]selectedDocument)
	for snapshotIndex, snapshot := range ordered {
		for _, document := range snapshot.Documents {
			if deletionRevision := deletions[document.DocumentID]; deletionRevision >= document.SourceRevision && deletionRevision != 0 {
				continue
			}
			candidate := selectedDocument{snapshot: snapshotIndex, localID: document.LocalID, record: document}
			previous, exists := selected[document.DocumentID]
			if !exists || candidate.record.SourceRevision > previous.record.SourceRevision || candidate.record.SourceRevision == previous.record.SourceRevision && (candidate.snapshot > previous.snapshot || candidate.snapshot == previous.snapshot && candidate.localID > previous.localID) {
				selected[document.DocumentID] = candidate
			}
		}
	}
	values := make([]selectedDocument, 0, len(selected))
	for _, value := range selected {
		values = append(values, value)
	}
	sort.Slice(values, func(i, j int) bool { return uuidLess(values[i].record.DocumentID, values[j].record.DocumentID) })
	out := lexicaltarget.Snapshot{IndexVersionID: indexVersionID, Statistics: lexicaltarget.Statistics{Binding: binding}}
	type sourceKey struct {
		snapshot int
		localID  uint32
	}
	newIDs := make(map[sourceKey]uint32, len(values))
	for index, value := range values {
		value.record.LocalID = uint32(index + 1)
		value.record.Deleted = false
		out.Documents = append(out.Documents, value.record)
		newIDs[sourceKey{snapshot: value.snapshot, localID: value.localID}] = value.record.LocalID
	}
	for snapshotIndex, snapshot := range ordered {
		for _, field := range snapshot.Fields {
			newID, keep := newIDs[sourceKey{snapshot: snapshotIndex, localID: field.DocumentID}]
			if !keep {
				continue
			}
			field.DocumentID = newID
			field.Values = append([]lexicaltarget.ValueRecord(nil), field.Values...)
			out.Fields = append(out.Fields, field)
		}
	}
	sort.Slice(out.Fields, func(i, j int) bool {
		if out.Fields[i].DocumentID != out.Fields[j].DocumentID {
			return out.Fields[i].DocumentID < out.Fields[j].DocumentID
		}
		return uuidLess(out.Fields[i].LexicalFieldID, out.Fields[j].LexicalFieldID)
	})
	type termKey struct{ fieldID, term string }
	terms := make(map[termKey][]lexicalcodec.Posting)
	for snapshotIndex, snapshot := range ordered {
		for _, entry := range snapshot.Index.Terms {
			key := termKey{fieldID: entry.LexicalFieldID, term: entry.Term}
			for _, posting := range entry.Postings {
				newID, keep := newIDs[sourceKey{snapshot: snapshotIndex, localID: posting.DocumentID}]
				if !keep {
					continue
				}
				posting.DocumentID = newID
				posting.Occurrences = append([]lexicalcodec.Occurrence(nil), posting.Occurrences...)
				terms[key] = append(terms[key], posting)
			}
		}
		for _, inventory := range snapshot.Index.Forward {
			newID, keep := newIDs[sourceKey{snapshot: snapshotIndex, localID: inventory.DocumentID}]
			if !keep {
				continue
			}
			inventory.DocumentID = newID
			inventory.Terms = append([]lexicalcodec.TermFrequency(nil), inventory.Terms...)
			out.Index.Forward = append(out.Index.Forward, inventory)
		}
	}
	keys := make([]termKey, 0, len(terms))
	for key := range terms {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].fieldID != keys[j].fieldID {
			return uuidLess(keys[i].fieldID, keys[j].fieldID)
		}
		return keys[i].term < keys[j].term
	})
	for _, key := range keys {
		postings := terms[key]
		sort.Slice(postings, func(i, j int) bool { return postings[i].DocumentID < postings[j].DocumentID })
		for index := 1; index < len(postings); index++ {
			if postings[index-1].DocumentID == postings[index].DocumentID {
				return lexicaltarget.Snapshot{}, fmt.Errorf("%w: duplicate latest posting", ErrCorrupt)
			}
		}
		out.Index.Terms = append(out.Index.Terms, lexicalcodec.TermEntry{LexicalFieldID: key.fieldID, Term: key.term, Postings: postings})
		out.Index.PostingCount += uint64(len(postings))
		for _, posting := range postings {
			if posting.HasPositions {
				out.Index.PositionCount += uint64(posting.Frequency())
			}
			if posting.HasOffsets {
				out.Index.HasOffsets = true
				out.Index.OffsetCount += uint64(posting.Frequency())
			}
		}
	}
	sort.Slice(out.Index.Forward, func(i, j int) bool {
		if out.Index.Forward[i].DocumentID != out.Index.Forward[j].DocumentID {
			return out.Index.Forward[i].DocumentID < out.Index.Forward[j].DocumentID
		}
		if out.Index.Forward[i].LexicalFieldID != out.Index.Forward[j].LexicalFieldID {
			return uuidLess(out.Index.Forward[i].LexicalFieldID, out.Index.Forward[j].LexicalFieldID)
		}
		return out.Index.Forward[i].ValueOrdinal < out.Index.Forward[j].ValueOrdinal
	})
	if err := lexicalcodec.Validate(out.Index); err != nil {
		return lexicaltarget.Snapshot{}, fmt.Errorf("%w: merged codec: %v", ErrCorrupt, err)
	}
	accumulator, err := lexicalstatistics.FromSnapshot(out)
	if err != nil {
		return lexicaltarget.Snapshot{}, err
	}
	out.Statistics = accumulator.Snapshot()
	return out, nil
}

type BufferLimits struct {
	MaximumDocuments   uint32
	MaximumBytes       uint64
	MaximumAge         time.Duration
	MaximumRevisionLag uint64
}

type MutableBuffer struct {
	limits      BufferLimits
	createdAt   time.Time
	documents   map[string]lexicaldocument.Document
	bytes       uint64
	maxRevision uint64
}

func NewMutableBuffer(limits BufferLimits, now time.Time) (*MutableBuffer, error) {
	if limits.MaximumDocuments == 0 || limits.MaximumBytes == 0 || limits.MaximumAge <= 0 || limits.MaximumRevisionLag == 0 {
		return nil, ErrAdmission
	}
	return &MutableBuffer{limits: limits, createdAt: now, documents: make(map[string]lexicaldocument.Document)}, nil
}

func (b *MutableBuffer) Add(document lexicaldocument.Document) error {
	if b == nil {
		return ErrAdmission
	}
	id, err := uuid.Parse(document.ID)
	if err != nil || id == uuid.Nil || document.SourceRevision == 0 {
		return fmt.Errorf("%w: document identity", ErrAdmission)
	}
	document.ID = id.String()
	document = cloneDocument(document)
	estimate := estimateDocumentBytes(document)
	if estimate > b.limits.MaximumBytes {
		return ErrAdmission
	}
	previous, replacing := b.documents[document.ID]
	if uint64(len(b.documents)) >= uint64(b.limits.MaximumDocuments) && !replacing {
		return ErrAdmission
	}
	candidateBytes := b.bytes
	if replacing {
		candidateBytes -= estimateDocumentBytes(previous)
	}
	if estimate > b.limits.MaximumBytes-candidateBytes {
		return ErrAdmission
	}
	b.documents[document.ID] = document
	b.bytes = candidateBytes + estimate
	b.maxRevision = 0
	for _, current := range b.documents {
		if current.SourceRevision > b.maxRevision {
			b.maxRevision = current.SourceRevision
		}
	}
	return nil
}

func (b *MutableBuffer) ShouldFreeze(now time.Time, committedRevision uint64) bool {
	if b == nil || len(b.documents) == 0 {
		return false
	}
	return len(b.documents) >= int(b.limits.MaximumDocuments) || b.bytes >= b.limits.MaximumBytes || now.Sub(b.createdAt) >= b.limits.MaximumAge || committedRevision > b.maxRevision && committedRevision-b.maxRevision >= b.limits.MaximumRevisionLag
}

func (b *MutableBuffer) Freeze(now time.Time) []lexicaldocument.Document {
	if b == nil {
		return nil
	}
	out := make([]lexicaldocument.Document, 0, len(b.documents))
	for _, document := range b.documents {
		out = append(out, document)
	}
	sort.Slice(out, func(i, j int) bool { return uuidLess(out[i].ID, out[j].ID) })
	b.documents = make(map[string]lexicaldocument.Document)
	b.bytes = 0
	b.maxRevision = 0
	b.createdAt = now
	return out
}

type TierPolicy struct {
	BaseBytes uint64
	FanIn     int
}

type SegmentCandidate struct {
	SegmentID string
	Bytes     uint64
}

// SelectSizeTier returns the smallest deterministic tier that has enough
// immutable segments to merge. It never mixes tiers.
func SelectSizeTier(candidates []SegmentCandidate, policy TierPolicy) ([]SegmentCandidate, error) {
	if policy.BaseBytes == 0 || policy.FanIn < 2 {
		return nil, ErrAdmission
	}
	tiers := make(map[uint64][]SegmentCandidate)
	for _, candidate := range candidates {
		id, err := uuid.Parse(candidate.SegmentID)
		if err != nil || id == uuid.Nil || candidate.Bytes == 0 {
			return nil, ErrAdmission
		}
		candidate.SegmentID = id.String()
		upper := policy.BaseBytes
		tier := uint64(0)
		for candidate.Bytes > upper {
			if upper > ^uint64(0)/2 {
				return nil, ErrAdmission
			}
			upper *= 2
			tier++
		}
		tiers[tier] = append(tiers[tier], candidate)
	}
	keys := make([]uint64, 0, len(tiers))
	for tier := range tiers {
		keys = append(keys, tier)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	for _, tier := range keys {
		values := tiers[tier]
		if len(values) < policy.FanIn {
			continue
		}
		sort.Slice(values, func(i, j int) bool {
			if values[i].Bytes != values[j].Bytes {
				return values[i].Bytes < values[j].Bytes
			}
			return uuidLess(values[i].SegmentID, values[j].SegmentID)
		})
		return append([]SegmentCandidate(nil), values[:policy.FanIn]...), nil
	}
	return nil, nil
}

func cloneDocument(document lexicaldocument.Document) lexicaldocument.Document {
	out := document
	out.Fields = append([]lexicaldocument.Field(nil), document.Fields...)
	for fieldIndex := range out.Fields {
		out.Fields[fieldIndex].Values = append([]lexicaldocument.AnalyzedValue(nil), document.Fields[fieldIndex].Values...)
		for valueIndex := range out.Fields[fieldIndex].Values {
			out.Fields[fieldIndex].Values[valueIndex].Tokens = append([]lexicalanalyzer.PipelineToken(nil), document.Fields[fieldIndex].Values[valueIndex].Tokens...)
		}
	}
	return out
}

func estimateDocumentBytes(document lexicaldocument.Document) uint64 {
	bytes := uint64(512)
	for _, field := range document.Fields {
		bytes += 512
		for _, value := range field.Values {
			bytes += 128
			for _, token := range value.Tokens {
				bytes += uint64(len(token.Term)) + 512
			}
		}
	}
	return bytes
}

func uuidLess(left, right string) bool {
	leftID, leftErr := uuid.Parse(left)
	rightID, rightErr := uuid.Parse(right)
	if leftErr != nil || rightErr != nil {
		return left < right
	}
	return bytes.Compare(leftID[:], rightID[:]) < 0
}
