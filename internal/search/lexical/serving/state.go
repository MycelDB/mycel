// Package serving owns coherent replica-local lexical serving state for one
// immutable index version. Publication remains fail-closed; daemon execution
// can use a state only after it is registered through the Phase 8 runtime.
package serving

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	lexicalcodec "github.com/myceldb/mycel/internal/search/lexical/codec"
	lexicalmerge "github.com/myceldb/mycel/internal/search/lexical/merge"
	lexicalreadview "github.com/myceldb/mycel/internal/search/lexical/readview"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

const (
	DefaultHistoricalWindow = 15 * time.Minute
	MaximumHistoricalWindow = 24 * time.Hour
	DefaultMaximumStates    = 128
	MaximumRetainedStates   = 4096
)

var (
	ErrInvalid      = errors.New("lexical serving state: invalid input")
	ErrIncompatible = errors.New("lexical serving state: incompatible state")
	ErrUnavailable  = errors.New("lexical serving state: unavailable")
	ErrExpired      = errors.New("lexical serving state: historical revision expired")
	ErrConflict     = errors.New("lexical serving state: publication conflict")
	ErrReplayGap    = errors.New("lexical serving state: committed replay gap")
	ErrClosed       = errors.New("lexical serving state: closed")
)

// AnalyzerBinding retains the exact field/analyzer contract even when a field
// has no live documents in a particular generation.
type AnalyzerBinding struct {
	LexicalFieldID                         string `json:"lexical_field_id"`
	SourceFieldID                          string `json:"source_field_id"`
	IndexAnalyzerVersionID                 string `json:"index_analyzer_version_id"`
	SearchAnalyzerVersionID                string `json:"search_analyzer_version_id"`
	IndexAnalyzerCompatibilityFingerprint  string `json:"index_analyzer_compatibility_fingerprint"`
	SearchAnalyzerCompatibilityFingerprint string `json:"search_analyzer_compatibility_fingerprint"`
	EmitPositions                          bool   `json:"emit_positions"`
	EmitOffsets                            bool   `json:"emit_offsets"`
}

// Watermarks are independently meaningful. Visible may exceed Searchable, but
// every changed document after Searchable must then be represented by a
// revision-bound suppression so INDEX_ONLY cannot return obsolete content.
type Watermarks struct {
	BaseIndexed uint64 `json:"base_indexed"`
	Durable     uint64 `json:"durable"`
	Searchable  uint64 `json:"searchable"`
	Visible     uint64 `json:"visible"`
}

// GraphVersion is an externally pinned graph version compatible with Visible.
// Release is called only after retention and all serving-state readers release
// the state.
type GraphVersion struct {
	Revision uint64
	Digest   string
	Release  func() error
}

type Options struct {
	HistoricalWindow  time.Duration
	MaximumStates     int
	RequireEncryption bool
	Now               func() time.Time
}

// Publication is one complete replacement candidate. Generation and
// GraphVersion ownership transfer to Owner only on success. SearchableDelta and
// OrdinarySuppressions are deep-copied.
type Publication struct {
	Generation                        *lexicalmerge.PinnedGeneration
	SearchableDelta                   []lexicaltarget.Snapshot
	OrdinarySuppressions              lexicalmerge.DeletionOverlay
	VisibleSuppressionCompleteThrough uint64
	AnalyzerBindings                  []AnalyzerBinding
	Watermarks                        Watermarks
	GraphVersion                      GraphVersion
}

type StateInfo struct {
	StateDigest      string
	GenerationID     string
	GenerationDigest string
	ContentDigest    string
	GraphVersion     string
	PublishedAt      time.Time
	Revisions        lexicalreadview.Revisions
	Statistics       lexicaltarget.Statistics
	AnalyzerBindings []AnalyzerBinding
}

type Status struct {
	Current          StateInfo
	Retained         []StateInfo
	HistoricalFrom   uint64
	HistoricalWindow time.Duration
}

type Owner struct {
	mu                sync.Mutex
	indexVersionID    string
	populationBinding lexicaltarget.Binding
	historicalWindow  time.Duration
	maximumStates     int
	requireEncryption bool
	now               func() time.Time
	closed            bool
	current           *state
	retained          map[uint64]*state
	changed           chan struct{}
}

type state struct {
	stateDigest       string
	semanticDigest    string
	generation        *lexicalmerge.PinnedGeneration
	generationID      string
	generationDigest  string
	contentDigest     string
	baseBinding       lexicaltarget.Binding
	baseSnapshots     []lexicaltarget.Snapshot
	deltaSnapshots    []lexicaltarget.Snapshot
	suppressions      lexicalmerge.DeletionOverlay
	composed          lexicaltarget.Snapshot
	analyzerBindings  []AnalyzerBinding
	watermarks        Watermarks
	graphVersion      GraphVersion
	publishedAt       time.Time
	refs              int
	retired           bool
	resourcesReleased bool
}

// PinnedState is an immutable copy of one coherently published state. Base's
// Release callback and Close are equivalent and idempotent.
type PinnedState struct {
	Base                 lexicalreadview.Source
	SearchableDelta      []lexicaltarget.Snapshot
	OrdinarySuppressions lexicalmerge.DeletionOverlay
	Revisions            lexicalreadview.Revisions
	Statistics           lexicaltarget.Statistics
	AnalyzerBindings     []AnalyzerBinding
	GraphVersionDigest   string
	StateDigest          string
	PublishedAt          time.Time

	once  sync.Once
	owner *Owner
	state *state
}

func NewOwner(indexVersionID string, populationBinding lexicaltarget.Binding, options Options) (*Owner, error) {
	indexVersionID = canonicalUUID(indexVersionID)
	populationBinding = populationBinding.Normalized()
	if indexVersionID == "" || populationBinding.Validate() != nil {
		return nil, ErrInvalid
	}
	window := options.HistoricalWindow
	if window == 0 {
		window = DefaultHistoricalWindow
	}
	maximumStates := options.MaximumStates
	if maximumStates == 0 {
		maximumStates = DefaultMaximumStates
	}
	if window <= 0 || window > MaximumHistoricalWindow || maximumStates <= 0 || maximumStates > MaximumRetainedStates {
		return nil, ErrInvalid
	}
	now := options.Now
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return &Owner{
		indexVersionID:    indexVersionID,
		populationBinding: populationBinding,
		historicalWindow:  window,
		maximumStates:     maximumStates,
		requireEncryption: options.RequireEncryption,
		now:               now,
		retained:          make(map[uint64]*state),
		changed:           make(chan struct{}),
	}, nil
}

func (o *Owner) Publish(ctx context.Context, publication Publication) (StateInfo, error) {
	if o == nil {
		return StateInfo{}, ErrClosed
	}
	candidate, err := o.prepare(ctx, publication)
	if err != nil {
		return StateInfo{}, err
	}

	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return StateInfo{}, ErrClosed
	}
	if o.current != nil && candidate.watermarks.Visible < o.current.watermarks.Visible {
		o.mu.Unlock()
		return StateInfo{}, ErrConflict
	}
	if o.current != nil && candidate.watermarks.Visible == o.current.watermarks.Visible {
		if candidate.stateDigest == o.current.stateDigest {
			info := o.infoLocked(o.current)
			o.mu.Unlock()
			// A successful idempotent publication consumes the redundant pins.
			_ = errors.Join(publication.Generation.Close(), publication.GraphVersion.Release())
			return info, nil
		}
		if candidate.watermarks.Searchable < o.current.watermarks.Searchable || candidate.watermarks.Searchable == o.current.watermarks.Searchable && candidate.semanticDigest != o.current.semanticDigest {
			o.mu.Unlock()
			return StateInfo{}, ErrConflict
		}
		previous := o.current
		delete(o.retained, previous.watermarks.Visible)
		previous.retired = true
		o.current = candidate
		o.retained[candidate.watermarks.Visible] = candidate
		o.notifyLocked()
		releases := o.releasableLocked(previous)
		releases = append(releases, o.pruneLocked(o.now())...)
		info := o.infoLocked(candidate)
		o.mu.Unlock()
		_ = runReleases(releases)
		return info, nil
	}

	o.current = candidate
	o.retained[candidate.watermarks.Visible] = candidate
	o.notifyLocked()
	releases := o.pruneLocked(o.now())
	info := o.infoLocked(candidate)
	o.mu.Unlock()
	_ = runReleases(releases)
	return info, nil
}

func (o *Owner) Pin(revision uint64) (*PinnedState, error) {
	if o == nil {
		return nil, ErrClosed
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.pinLocked(revision)
}

// WaitUntilSearchable waits for one exact retained visible revision to become
// contiguously searchable and returns it already pinned. Publication wakes
// waiters; callers own cancellation and deadline policy through ctx.
func (o *Owner) WaitUntilSearchable(ctx context.Context, revision uint64) (*PinnedState, error) {
	if o == nil || revision == 0 {
		return nil, ErrInvalid
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		o.mu.Lock()
		pinned, err := o.pinLocked(revision)
		if err == nil && pinned.Revisions.Searchable >= revision {
			o.mu.Unlock()
			return pinned, nil
		}
		if err == nil {
			// Release the temporary reference without invoking external resource
			// callbacks while the state remains retained.
			pinned.state.refs--
		} else if errors.Is(err, ErrExpired) || errors.Is(err, ErrClosed) {
			o.mu.Unlock()
			return nil, err
		}
		changed := o.changed
		o.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}

func (o *Owner) pinLocked(revision uint64) (*PinnedState, error) {
	if o.closed {
		return nil, ErrClosed
	}
	if o.current == nil {
		return nil, ErrUnavailable
	}
	if revision == 0 {
		revision = o.current.watermarks.Visible
	}
	selected := o.retained[revision]
	if selected == nil {
		if revision < o.historicalFromLocked() {
			return nil, ErrExpired
		}
		return nil, ErrUnavailable
	}
	selected.refs++
	historicalFrom := o.historicalFromLocked()
	pinned := &PinnedState{
		SearchableDelta:      cloneSnapshots(selected.deltaSnapshots),
		OrdinarySuppressions: cloneSuppressions(selected.suppressions),
		Revisions: lexicalreadview.Revisions{
			Requested:      revision,
			Served:         revision,
			BaseIndexed:    selected.watermarks.BaseIndexed,
			Durable:        selected.watermarks.Durable,
			Searchable:     selected.watermarks.Searchable,
			Visible:        selected.watermarks.Visible,
			Statistics:     selected.watermarks.Searchable,
			HistoricalFrom: historicalFrom,
		},
		Statistics:         cloneStatistics(selected.composed.Statistics),
		AnalyzerBindings:   append([]AnalyzerBinding(nil), selected.analyzerBindings...),
		GraphVersionDigest: selected.graphVersion.Digest,
		StateDigest:        selected.stateDigest,
		PublishedAt:        selected.publishedAt,
		owner:              o,
		state:              selected,
	}
	pinned.Base = lexicalreadview.Source{
		GenerationID:   selected.generationID,
		IndexVersionID: o.indexVersionID,
		ContentDigest:  selected.contentDigest,
		Binding:        selected.baseBinding,
		Snapshots:      cloneSnapshots(selected.baseSnapshots),
		Release:        pinned.Close,
	}
	return pinned, nil
}

func (p *PinnedState) Snapshot() (lexicaltarget.Snapshot, error) {
	if p == nil || p.state == nil {
		return lexicaltarget.Snapshot{}, ErrClosed
	}
	return cloneSnapshot(p.state.composed), nil
}

func (p *PinnedState) Close() error {
	if p == nil {
		return nil
	}
	var result error
	p.once.Do(func() {
		if p.owner != nil && p.state != nil {
			result = p.owner.release(p.state)
		}
	})
	return result
}

func (o *Owner) Prune() error {
	if o == nil {
		return ErrClosed
	}
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return ErrClosed
	}
	releases := o.pruneLocked(o.now())
	o.mu.Unlock()
	return runReleases(releases)
}

func (o *Owner) Status() (Status, error) {
	if o == nil {
		return Status{}, ErrClosed
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return Status{}, ErrClosed
	}
	status := Status{HistoricalFrom: o.historicalFromLocked(), HistoricalWindow: o.historicalWindow}
	if o.current != nil {
		status.Current = o.infoLocked(o.current)
	}
	keys := make([]uint64, 0, len(o.retained))
	for revision := range o.retained {
		keys = append(keys, revision)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	for _, revision := range keys {
		status.Retained = append(status.Retained, o.infoLocked(o.retained[revision]))
	}
	return status, nil
}

func (o *Owner) Close() error {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return nil
	}
	o.closed = true
	close(o.changed)
	var releases []func() error
	for revision, current := range o.retained {
		delete(o.retained, revision)
		current.retired = true
		releases = append(releases, o.releasableLocked(current)...)
	}
	o.current = nil
	o.mu.Unlock()
	return runReleases(releases)
}

func (o *Owner) prepare(ctx context.Context, publication Publication) (*state, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if publication.Generation == nil || publication.GraphVersion.Release == nil {
		return nil, ErrInvalid
	}
	manifest := publication.Generation.Manifest
	binding := manifest.Binding.Normalized()
	watermarks := publication.Watermarks
	if canonicalUUID(manifest.IndexVersionID) != o.indexVersionID || canonicalUUID(manifest.GenerationID) == "" || !validDigest(manifest.Digest) || !validDigest(manifest.ContentDigest) || binding.Validate() != nil || !binding.CompatiblePopulation(o.populationBinding) {
		return nil, ErrIncompatible
	}
	if manifest.SourceRevision != binding.SourceRevision || watermarks.BaseIndexed != binding.SourceRevision || watermarks.BaseIndexed == 0 || watermarks.BaseIndexed > watermarks.Durable || watermarks.Durable > watermarks.Searchable || watermarks.Searchable > watermarks.Visible {
		return nil, ErrIncompatible
	}
	if watermarks.Visible > watermarks.Searchable && publication.VisibleSuppressionCompleteThrough != watermarks.Visible || publication.VisibleSuppressionCompleteThrough != 0 && publication.VisibleSuppressionCompleteThrough != watermarks.Visible {
		return nil, ErrIncompatible
	}
	if publication.GraphVersion.Revision != watermarks.Visible || !validDigest(publication.GraphVersion.Digest) {
		return nil, ErrIncompatible
	}
	if len(publication.Generation.Readers) == 0 || len(publication.Generation.Readers) != len(manifest.Segments) {
		return nil, ErrIncompatible
	}
	for _, segment := range manifest.Segments {
		if o.requireEncryption && !segment.Encrypted {
			return nil, ErrIncompatible
		}
	}

	baseSnapshots := make([]lexicaltarget.Snapshot, 0, len(publication.Generation.Readers))
	for _, reader := range publication.Generation.Readers {
		if reader == nil {
			return nil, ErrIncompatible
		}
		snapshot, err := reader.Snapshot()
		if err != nil {
			return nil, err
		}
		baseSnapshots = append(baseSnapshots, snapshot)
	}
	base, err := lexicalmerge.Snapshots(baseSnapshots, nil)
	if err != nil {
		return nil, err
	}
	if !statisticsEqual(base.Statistics, manifest.Statistics) {
		return nil, ErrIncompatible
	}

	delta := cloneSnapshots(publication.SearchableDelta)
	for _, snapshot := range delta {
		candidate := snapshot.Statistics.Binding.Normalized()
		if canonicalUUID(snapshot.IndexVersionID) != o.indexVersionID || !candidate.CompatiblePopulation(binding) || candidate.SourceRevision <= watermarks.BaseIndexed || candidate.SourceRevision > watermarks.Searchable {
			return nil, ErrIncompatible
		}
		for _, document := range snapshot.Documents {
			if document.SourceRevision <= watermarks.BaseIndexed || document.SourceRevision > candidate.SourceRevision {
				return nil, ErrIncompatible
			}
		}
	}

	suppressions := cloneSuppressions(publication.OrdinarySuppressions)
	for documentID, revision := range suppressions {
		if canonicalUUID(documentID) == "" || revision <= watermarks.BaseIndexed || revision > watermarks.Visible {
			return nil, ErrIncompatible
		}
	}
	analyzers, err := normalizeAnalyzerBindings(publication.AnalyzerBindings)
	if err != nil {
		return nil, err
	}
	if err := validateObservedAnalyzers(append(cloneSnapshots(baseSnapshots), delta...), analyzers); err != nil {
		return nil, err
	}
	selected := append(cloneSnapshots(baseSnapshots), delta...)
	composed, err := lexicalmerge.Snapshots(selected, suppressions)
	if err != nil {
		return nil, err
	}
	// The statistics are exact through Searchable even when no lexical document
	// changed at one or more intervening graph revisions.
	composed.Statistics.Binding.SourceRevision = watermarks.Searchable
	semanticDigest, err := digestJSON(struct {
		Snapshot         lexicaltarget.Snapshot `json:"snapshot"`
		AnalyzerBindings []AnalyzerBinding      `json:"analyzer_bindings"`
		Searchable       uint64                 `json:"searchable"`
		Visible          uint64                 `json:"visible"`
		GraphVersion     string                 `json:"graph_version"`
	}{normalizedSnapshot(composed), analyzers, watermarks.Searchable, watermarks.Visible, strings.ToLower(publication.GraphVersion.Digest)})
	if err != nil {
		return nil, err
	}
	stateDigest, err := digestJSON(struct {
		SemanticDigest   string                   `json:"semantic_digest"`
		GenerationDigest string                   `json:"generation_digest"`
		ContentDigest    string                   `json:"content_digest"`
		Watermarks       Watermarks               `json:"watermarks"`
		Suppressions     []suppressionDigestEntry `json:"suppressions"`
	}{semanticDigest, strings.ToLower(manifest.Digest), strings.ToLower(manifest.ContentDigest), watermarks, orderedSuppressions(suppressions)})
	if err != nil {
		return nil, err
	}
	return &state{
		stateDigest:      stateDigest,
		semanticDigest:   semanticDigest,
		generation:       publication.Generation,
		generationID:     canonicalUUID(manifest.GenerationID),
		generationDigest: strings.ToLower(manifest.Digest),
		contentDigest:    strings.ToLower(manifest.ContentDigest),
		baseBinding:      binding,
		baseSnapshots:    cloneSnapshots(baseSnapshots),
		deltaSnapshots:   delta,
		suppressions:     suppressions,
		composed:         composed,
		analyzerBindings: analyzers,
		watermarks:       watermarks,
		graphVersion: GraphVersion{
			Revision: publication.GraphVersion.Revision,
			Digest:   strings.ToLower(publication.GraphVersion.Digest),
			Release:  publication.GraphVersion.Release,
		},
		publishedAt: o.now(),
	}, nil
}

func (o *Owner) release(current *state) error {
	o.mu.Lock()
	if current.refs > 0 {
		current.refs--
	}
	releases := o.releasableLocked(current)
	o.mu.Unlock()
	return runReleases(releases)
}

func (o *Owner) pruneLocked(now time.Time) []func() error {
	if o.current == nil {
		return nil
	}
	cutoff := now.Add(-o.historicalWindow)
	keys := make([]uint64, 0, len(o.retained))
	for revision := range o.retained {
		keys = append(keys, revision)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	remove := make(map[uint64]struct{})
	for _, revision := range keys {
		candidate := o.retained[revision]
		if candidate != o.current && candidate.publishedAt.Before(cutoff) {
			remove[revision] = struct{}{}
		}
	}
	remaining := len(keys) - len(remove)
	for _, revision := range keys {
		if remaining <= o.maximumStates {
			break
		}
		candidate := o.retained[revision]
		if candidate == o.current {
			continue
		}
		if _, marked := remove[revision]; !marked {
			remove[revision] = struct{}{}
			remaining--
		}
	}
	var releases []func() error
	for revision := range remove {
		candidate := o.retained[revision]
		delete(o.retained, revision)
		candidate.retired = true
		releases = append(releases, o.releasableLocked(candidate)...)
	}
	return releases
}

func (o *Owner) releasableLocked(current *state) []func() error {
	if current == nil || !current.retired || current.refs != 0 || current.resourcesReleased {
		return nil
	}
	current.resourcesReleased = true
	return []func() error{current.generation.Close, current.graphVersion.Release}
}

func (o *Owner) notifyLocked() {
	close(o.changed)
	o.changed = make(chan struct{})
}

func (o *Owner) historicalFromLocked() uint64 {
	var oldest uint64
	for revision := range o.retained {
		if oldest == 0 || revision < oldest {
			oldest = revision
		}
	}
	return oldest
}

func (o *Owner) infoLocked(current *state) StateInfo {
	historicalFrom := o.historicalFromLocked()
	return StateInfo{
		StateDigest:      current.stateDigest,
		GenerationID:     current.generationID,
		GenerationDigest: current.generationDigest,
		ContentDigest:    current.contentDigest,
		GraphVersion:     current.graphVersion.Digest,
		PublishedAt:      current.publishedAt,
		Revisions: lexicalreadview.Revisions{
			Requested:      current.watermarks.Visible,
			Served:         current.watermarks.Visible,
			BaseIndexed:    current.watermarks.BaseIndexed,
			Durable:        current.watermarks.Durable,
			Searchable:     current.watermarks.Searchable,
			Visible:        current.watermarks.Visible,
			Statistics:     current.watermarks.Searchable,
			HistoricalFrom: historicalFrom,
		},
		Statistics:       cloneStatistics(current.composed.Statistics),
		AnalyzerBindings: append([]AnalyzerBinding(nil), current.analyzerBindings...),
	}
}

func normalizeAnalyzerBindings(values []AnalyzerBinding) ([]AnalyzerBinding, error) {
	if len(values) == 0 {
		return nil, ErrInvalid
	}
	out := append([]AnalyzerBinding(nil), values...)
	seen := make(map[string]struct{}, len(out))
	for index := range out {
		value := &out[index]
		value.LexicalFieldID = canonicalUUID(value.LexicalFieldID)
		value.SourceFieldID = canonicalUUID(value.SourceFieldID)
		value.IndexAnalyzerVersionID = canonicalUUID(value.IndexAnalyzerVersionID)
		value.SearchAnalyzerVersionID = canonicalUUID(value.SearchAnalyzerVersionID)
		value.IndexAnalyzerCompatibilityFingerprint = strings.ToLower(strings.TrimSpace(value.IndexAnalyzerCompatibilityFingerprint))
		value.SearchAnalyzerCompatibilityFingerprint = strings.ToLower(strings.TrimSpace(value.SearchAnalyzerCompatibilityFingerprint))
		if value.LexicalFieldID == "" || value.SourceFieldID == "" || value.IndexAnalyzerVersionID == "" || value.SearchAnalyzerVersionID == "" || !validDigest(value.IndexAnalyzerCompatibilityFingerprint) || !validDigest(value.SearchAnalyzerCompatibilityFingerprint) {
			return nil, ErrInvalid
		}
		if _, duplicate := seen[value.LexicalFieldID]; duplicate {
			return nil, ErrInvalid
		}
		seen[value.LexicalFieldID] = struct{}{}
	}
	sort.Slice(out, func(i, j int) bool { return uuidLess(out[i].LexicalFieldID, out[j].LexicalFieldID) })
	return out, nil
}

func validateObservedAnalyzers(snapshots []lexicaltarget.Snapshot, declared []AnalyzerBinding) error {
	byField := make(map[string]AnalyzerBinding, len(declared))
	for _, value := range declared {
		byField[value.LexicalFieldID] = value
	}
	for _, snapshot := range snapshots {
		for _, field := range snapshot.Fields {
			observed := AnalyzerBinding{
				LexicalFieldID:                         field.LexicalFieldID,
				SourceFieldID:                          field.SourceFieldID,
				IndexAnalyzerVersionID:                 field.IndexAnalyzerVersionID,
				SearchAnalyzerVersionID:                field.SearchAnalyzerVersionID,
				IndexAnalyzerCompatibilityFingerprint:  field.IndexAnalyzerCompatibilityFingerprint,
				SearchAnalyzerCompatibilityFingerprint: field.SearchAnalyzerCompatibilityFingerprint,
				EmitPositions:                          field.EmitPositions,
				EmitOffsets:                            field.EmitOffsets,
			}
			normalized, err := normalizeAnalyzerBindings([]AnalyzerBinding{observed})
			if err != nil {
				return err
			}
			if expected, ok := byField[normalized[0].LexicalFieldID]; !ok || expected != normalized[0] {
				return ErrIncompatible
			}
		}
	}
	return nil
}

type suppressionDigestEntry struct {
	DocumentID string `json:"document_id"`
	Revision   uint64 `json:"revision"`
}

func orderedSuppressions(values lexicalmerge.DeletionOverlay) []suppressionDigestEntry {
	out := make([]suppressionDigestEntry, 0, len(values))
	for documentID, revision := range values {
		out = append(out, suppressionDigestEntry{DocumentID: documentID, Revision: revision})
	}
	sort.Slice(out, func(i, j int) bool { return uuidLess(out[i].DocumentID, out[j].DocumentID) })
	return out
}

func normalizedSnapshot(value lexicaltarget.Snapshot) lexicaltarget.Snapshot {
	value = cloneSnapshot(value)
	value.SegmentID = ""
	return value
}

func digestJSON(value any) (string, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}

func runReleases(releases []func() error) error {
	var result error
	for _, release := range releases {
		if release != nil {
			result = errors.Join(result, release())
		}
	}
	return result
}

func cloneSuppressions(values lexicalmerge.DeletionOverlay) lexicalmerge.DeletionOverlay {
	out := make(lexicalmerge.DeletionOverlay, len(values))
	for documentID, revision := range values {
		out[documentID] = revision
	}
	return out
}

func cloneSnapshots(values []lexicaltarget.Snapshot) []lexicaltarget.Snapshot {
	out := make([]lexicaltarget.Snapshot, len(values))
	for index := range values {
		out[index] = cloneSnapshot(values[index])
	}
	return out
}

func cloneSnapshot(value lexicaltarget.Snapshot) lexicaltarget.Snapshot {
	out := value
	out.Documents = append([]lexicaltarget.DocumentRecord(nil), value.Documents...)
	out.Fields = append([]lexicaltarget.FieldRecord(nil), value.Fields...)
	for index := range out.Fields {
		out.Fields[index].Values = append([]lexicaltarget.ValueRecord(nil), value.Fields[index].Values...)
	}
	out.Index = cloneIndex(value.Index)
	out.Statistics = cloneStatistics(value.Statistics)
	return out
}

func cloneIndex(value lexicalcodec.Index) lexicalcodec.Index {
	out := value
	out.Terms = append([]lexicalcodec.TermEntry(nil), value.Terms...)
	for termIndex := range out.Terms {
		out.Terms[termIndex].Postings = append([]lexicalcodec.Posting(nil), value.Terms[termIndex].Postings...)
		for postingIndex := range out.Terms[termIndex].Postings {
			out.Terms[termIndex].Postings[postingIndex].Occurrences = append([]lexicalcodec.Occurrence(nil), value.Terms[termIndex].Postings[postingIndex].Occurrences...)
		}
	}
	out.Forward = append([]lexicalcodec.ForwardValue(nil), value.Forward...)
	for index := range out.Forward {
		out.Forward[index].Terms = append([]lexicalcodec.TermFrequency(nil), value.Forward[index].Terms...)
	}
	return out
}

func cloneStatistics(value lexicaltarget.Statistics) lexicaltarget.Statistics {
	value.Fields = append([]lexicaltarget.FieldStatistics(nil), value.Fields...)
	value.GlobalTerms = append([]lexicaltarget.TermStatistics(nil), value.GlobalTerms...)
	value.FieldTerms = append([]lexicaltarget.FieldTermStatistics(nil), value.FieldTerms...)
	return value
}

func statisticsEqual(left, right lexicaltarget.Statistics) bool {
	left.Binding = left.Binding.Normalized()
	right.Binding = right.Binding.Normalized()
	return reflect.DeepEqual(left, right)
}

func canonicalUUID(value string) string {
	id, err := uuid.Parse(strings.TrimSpace(value))
	if err != nil || id == uuid.Nil {
		return ""
	}
	return id.String()
}

func validDigest(value string) bool {
	decoded, err := hex.DecodeString(strings.TrimSpace(value))
	return err == nil && len(decoded) == sha256.Size
}

func uuidLess(left, right string) bool {
	leftID, leftErr := uuid.Parse(left)
	rightID, rightErr := uuid.Parse(right)
	if leftErr != nil || rightErr != nil {
		return left < right
	}
	for index := range leftID {
		if leftID[index] != rightID[index] {
			return leftID[index] < rightID[index]
		}
	}
	return false
}
