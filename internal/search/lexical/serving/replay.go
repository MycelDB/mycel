package serving

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/google/uuid"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalmerge "github.com/myceldb/mycel/internal/search/lexical/merge"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

// CertifiedSnapshot is authoritative source material at the immutable base
// generation fence. It contains analyzed logical documents, never full source
// text.
type CertifiedSnapshot struct {
	Revision         uint64
	Certified        bool
	Binding          lexicaltarget.Binding
	Documents        []lexicaldocument.Document
	AnalyzerBindings []AnalyzerBinding
}

type Change struct {
	Revision uint64
	Document *lexicaldocument.Document
	DeleteID string
}

type ReplayResult struct {
	CompleteThrough uint64
}

// ReplaySource must replay every committed transaction through the requested
// revision. Revisions with no lexical changes need not invoke apply, but must be
// covered by CompleteThrough.
type ReplaySource interface {
	CertifiedSnapshot(context.Context, string, uint64) (CertifiedSnapshot, error)
	ReplayCommitted(context.Context, string, uint64, uint64, func(Change) error) (ReplayResult, error)
}

type RebuildRequest struct {
	Generation       *lexicalmerge.PinnedGeneration
	Source           ReplaySource
	Searchable       uint64
	Durable          uint64
	Visible          uint64
	AnalyzerBindings []AnalyzerBinding
	GraphVersion     GraphVersion
}

// Rebuild verifies the certified snapshot against the pinned immutable
// generation and reconstructs the volatile searchable delta and stale-document
// suppressions from committed replay before publishing one complete state.
func (o *Owner) Rebuild(ctx context.Context, request RebuildRequest) (StateInfo, error) {
	if o == nil {
		return StateInfo{}, ErrClosed
	}
	if request.Generation == nil || request.Source == nil {
		return StateInfo{}, ErrInvalid
	}
	manifest := request.Generation.Manifest
	baseRevision := manifest.Binding.Normalized().SourceRevision
	if baseRevision == 0 || request.Durable < baseRevision || request.Durable > request.Searchable || request.Searchable > request.Visible {
		return StateInfo{}, ErrIncompatible
	}
	certified, err := request.Source.CertifiedSnapshot(ctx, o.indexVersionID, baseRevision)
	if err != nil {
		return StateInfo{}, err
	}
	certified.Binding = certified.Binding.Normalized()
	if !certified.Certified || certified.Revision != baseRevision || certified.Binding != manifest.Binding.Normalized() {
		return StateInfo{}, ErrIncompatible
	}
	analyzers, err := normalizeAnalyzerBindings(request.AnalyzerBindings)
	if err != nil {
		return StateInfo{}, err
	}
	certifiedAnalyzers, err := normalizeAnalyzerBindings(certified.AnalyzerBindings)
	if err != nil || !analyzerBindingsEqual(analyzers, certifiedAnalyzers) {
		return StateInfo{}, ErrIncompatible
	}

	certifiedSnapshot, err := buildReplaySnapshot(ctx, o.indexVersionID, certified.Binding, "certified", certified.Documents)
	if err != nil {
		return StateInfo{}, err
	}
	baseSnapshots := make([]lexicaltarget.Snapshot, 0, len(request.Generation.Readers))
	for _, reader := range request.Generation.Readers {
		if reader == nil {
			return StateInfo{}, ErrIncompatible
		}
		snapshot, err := reader.Snapshot()
		if err != nil {
			return StateInfo{}, err
		}
		baseSnapshots = append(baseSnapshots, snapshot)
	}
	base, err := lexicalmerge.Snapshots(baseSnapshots, nil)
	if err != nil {
		return StateInfo{}, err
	}
	if !logicalSnapshotsEqual(base, certifiedSnapshot) {
		return StateInfo{}, ErrIncompatible
	}

	deltaDocuments := make(map[string]lexicaldocument.Document)
	suppressions := make(lexicalmerge.DeletionOverlay)
	lastRevision := baseRevision
	lastDocumentRevision := make(map[string]uint64)
	result, err := request.Source.ReplayCommitted(ctx, o.indexVersionID, baseRevision, request.Visible, func(change Change) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if change.Revision <= baseRevision || change.Revision < lastRevision || change.Revision > request.Visible {
			return ErrReplayGap
		}
		lastRevision = change.Revision
		var documentID string
		switch {
		case change.Document != nil && change.DeleteID == "":
			document := cloneDocument(*change.Document)
			documentID = canonicalUUID(document.ID)
			if documentID == "" || canonicalUUID(document.DomainID) != certified.Binding.DomainID || document.SourceRevision != change.Revision {
				return ErrIncompatible
			}
			document.ID = documentID
			if previous := lastDocumentRevision[documentID]; previous == change.Revision {
				return ErrIncompatible
			}
			lastDocumentRevision[documentID] = change.Revision
			if change.Revision <= request.Searchable {
				deltaDocuments[documentID] = document
			} else {
				delete(deltaDocuments, documentID)
				suppressions[documentID] = change.Revision
			}
		case change.Document == nil && change.DeleteID != "":
			documentID = canonicalUUID(change.DeleteID)
			if documentID == "" || lastDocumentRevision[documentID] == change.Revision {
				return ErrIncompatible
			}
			lastDocumentRevision[documentID] = change.Revision
			delete(deltaDocuments, documentID)
			suppressions[documentID] = change.Revision
		default:
			return ErrIncompatible
		}
		return nil
	})
	if err != nil {
		return StateInfo{}, err
	}
	if result.CompleteThrough != request.Visible {
		return StateInfo{}, fmt.Errorf("%w: complete through %d, required %d", ErrReplayGap, result.CompleteThrough, request.Visible)
	}

	ordered := make([]lexicaldocument.Document, 0, len(deltaDocuments))
	for _, document := range deltaDocuments {
		ordered = append(ordered, document)
	}
	sort.Slice(ordered, func(i, j int) bool { return uuidLess(ordered[i].ID, ordered[j].ID) })
	var delta []lexicaltarget.Snapshot
	if len(ordered) != 0 {
		deltaBinding := certified.Binding
		deltaBinding.SourceRevision = request.Searchable
		snapshot, err := buildReplaySnapshot(ctx, o.indexVersionID, deltaBinding, "delta", ordered)
		if err != nil {
			return StateInfo{}, err
		}
		delta = []lexicaltarget.Snapshot{snapshot}
	}
	return o.Publish(ctx, Publication{
		Generation:                        request.Generation,
		SearchableDelta:                   delta,
		OrdinarySuppressions:              suppressions,
		VisibleSuppressionCompleteThrough: request.Visible,
		AnalyzerBindings:                  analyzers,
		Watermarks: Watermarks{
			BaseIndexed: baseRevision,
			Durable:     request.Durable,
			Searchable:  request.Searchable,
			Visible:     request.Visible,
		},
		GraphVersion: request.GraphVersion,
	})
}

func buildReplaySnapshot(ctx context.Context, indexVersionID string, binding lexicaltarget.Binding, kind string, documents []lexicaldocument.Document) (lexicaltarget.Snapshot, error) {
	segmentID := uuid.NewSHA1(uuid.NameSpaceURL, []byte(indexVersionID+"/serving-replay/"+kind+fmt.Sprintf("/%d", binding.SourceRevision))).String()
	payload, metadata, err := lexicaltarget.BuildBytes(ctx, lexicaltarget.BuildInput{
		SegmentID:      segmentID,
		IndexVersionID: indexVersionID,
		Binding:        binding,
		Documents:      documents,
	})
	if err != nil {
		return lexicaltarget.Snapshot{}, err
	}
	reader, err := lexicaltarget.OpenBytes(payload, lexicaltarget.OpenOptions{
		ExpectedSegmentID:      segmentID,
		ExpectedIndexVersionID: indexVersionID,
		ExpectedSHA256:         metadata.SHA256,
		ExpectedBinding:        &binding,
	})
	if err != nil {
		return lexicaltarget.Snapshot{}, err
	}
	snapshot, snapshotErr := reader.Snapshot()
	closeErr := reader.Close()
	if err := errorsJoin(snapshotErr, closeErr); err != nil {
		return lexicaltarget.Snapshot{}, err
	}
	return snapshot, nil
}

func logicalSnapshotsEqual(left, right lexicaltarget.Snapshot) bool {
	left = normalizedSnapshot(left)
	right = normalizedSnapshot(right)
	left.IndexVersionID = canonicalUUID(left.IndexVersionID)
	right.IndexVersionID = canonicalUUID(right.IndexVersionID)
	left.Statistics.Binding = left.Statistics.Binding.Normalized()
	right.Statistics.Binding = right.Statistics.Binding.Normalized()
	leftDigest, leftErr := digestJSON(left)
	rightDigest, rightErr := digestJSON(right)
	return leftErr == nil && rightErr == nil && leftDigest == rightDigest
}

func analyzerBindingsEqual(left, right []AnalyzerBinding) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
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

func errorsJoin(values ...error) error {
	return errors.Join(values...)
}
