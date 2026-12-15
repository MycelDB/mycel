// Package readview binds immutable lexical generations, searchable deltas,
// revision-bound suppressions, current security invalidations, exact statistics,
// and one current authorization context into a coherent Phase 8 read view.
package readview

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	lexicalmerge "github.com/myceldb/mycel/internal/search/lexical/merge"
	lexicalranking "github.com/myceldb/mycel/internal/search/lexical/ranking"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

var (
	ErrInvalidInput          = errors.New("lexical read view: invalid input")
	ErrIncompatible          = errors.New("lexical read view: incompatible state")
	ErrCoverageUnavailable   = errors.New("lexical read view: coverage unavailable")
	ErrSnapshotExpired       = errors.New("lexical read view: snapshot expired")
	ErrSecurityPopulation    = errors.New("lexical read view: unsupported security population")
	ErrAuthorizationChanged  = errors.New("lexical read view: authorization changed")
	ErrResourceLimitExceeded = errors.New("lexical read view: resource limit exceeded")
	ErrClosed                = errors.New("lexical read view: closed")
)

type PopulationMode string

type Limit string

const (
	PopulationHomogeneous PopulationMode = "HOMOGENEOUS"
	PopulationMixed       PopulationMode = "MIXED"
	PopulationFineGrained PopulationMode = "FINE_GRAINED"

	LimitPendingRevisionSpan        Limit = "maximum_pending_revision_span"
	LimitQueryLocalLexicalDocuments Limit = "maximum_query_local_lexical_documents"
	LimitLexicalSourceBytes         Limit = "maximum_lexical_source_bytes"
	LimitLexicalFallbackDocuments   Limit = "maximum_lexical_fallback_documents"
	LimitWorkingMemoryBytes         Limit = "maximum_working_memory_bytes"
)

type LimitError struct {
	Limit   Limit
	Actual  uint64
	Maximum uint64
}

func (e *LimitError) Error() string {
	if e == nil {
		return ErrResourceLimitExceeded.Error()
	}
	return fmt.Sprintf("%s: %s is %d, maximum %d", ErrResourceLimitExceeded, e.Limit, e.Actual, e.Maximum)
}

func (e *LimitError) Unwrap() error { return ErrResourceLimitExceeded }

// Revisions keeps independently meaningful lexical watermarks. BaseIndexed and
// Durable may trail Searchable; Searchable may trail Visible only for INDEX_ONLY
// or bounded SNAPSHOT_COMPLETE catch-up.
type Revisions struct {
	Requested      uint64
	Served         uint64
	BaseIndexed    uint64
	Searchable     uint64
	Durable        uint64
	Visible        uint64
	Statistics     uint64
	HistoricalFrom uint64
}

type SecurityContext struct {
	PrincipalID                 string
	AuthorizationRevision       []byte
	PopulationMode              PopulationMode
	SecurityPopulationID        string
	SecurityPopulationVersionID string
	MembershipPolicyFingerprint string
	Authorized                  bool
	InvalidatedDocumentIDs      []string
}

type CoverageProof struct {
	CompleteThrough     uint64
	QueryLocalDocuments uint64
	LexicalSourceBytes  uint64
	FallbackDocuments   uint64
	WorkingMemoryBytes  uint64
}

// Source is one pinned immutable generation. Release must keep the underlying
// readers pinned until the view closes.
type AnalyzerBinding struct {
	LexicalFieldID                         string
	SourceFieldID                          string
	IndexAnalyzerVersionID                 string
	SearchAnalyzerVersionID                string
	IndexAnalyzerCompatibilityFingerprint  string
	SearchAnalyzerCompatibilityFingerprint string
	EmitPositions                          bool
	EmitOffsets                            bool
}

type Source struct {
	GenerationID   string
	IndexVersionID string
	ContentDigest  string
	Binding        lexicaltarget.Binding
	Snapshots      []lexicaltarget.Snapshot
	Release        func() error
}

// SourceFromPinned snapshots all readers while retaining the generation pin.
// The returned Source owns the pin and releases it when a read view closes.
func SourceFromPinned(pinned *lexicalmerge.PinnedGeneration) (Source, error) {
	if pinned == nil || len(pinned.Readers) == 0 {
		return Source{}, ErrInvalidInput
	}
	source := Source{
		GenerationID:   pinned.Manifest.GenerationID,
		IndexVersionID: pinned.Manifest.IndexVersionID,
		ContentDigest:  pinned.Manifest.ContentDigest,
		Binding:        pinned.Manifest.Binding.Normalized(),
		Release:        pinned.Close,
	}
	for _, reader := range pinned.Readers {
		snapshot, err := reader.Snapshot()
		if err != nil {
			_ = pinned.Close()
			return Source{}, err
		}
		source.Snapshots = append(source.Snapshots, snapshot)
	}
	return source, nil
}

type RecheckFunc func(context.Context, SecurityContext) error

type Input struct {
	Base                 *Source
	SearchableDelta      []lexicaltarget.Snapshot
	Catchup              []lexicaltarget.Snapshot
	OrdinaryDeletions    lexicalmerge.DeletionOverlay
	Revisions            Revisions
	Security             SecurityContext
	Policy               retrievalmodel.RetrievalPolicy
	CoverageCeiling      *retrievalmodel.CoverageBudget
	Proof                CoverageProof
	AnalyzerBindings     []AnalyzerBinding
	RecheckAuthorization RecheckFunc
}

type Evidence struct {
	GenerationID                string
	IndexVersionID              string
	ContentDigest               string
	Revisions                   Revisions
	Policy                      retrievalmodel.RetrievalPolicy
	CoverageProof               CoverageProof
	SecurityPopulationID        string
	SecurityPopulationVersionID string
}

type View struct {
	mu               sync.RWMutex
	closed           bool
	release          func() error
	recheck          RecheckFunc
	security         SecurityContext
	corpus           *lexicalranking.Corpus
	documents        map[string]lexicaltarget.DocumentRecord
	analyzerBindings []AnalyzerBinding
	evidence         Evidence
}

type SearchRequest struct {
	Expression          *lexicalranking.Expression
	Ranking             indexmodel.LexicalRankingConfiguration
	EligibleDocumentIDs []string
	EligibleEntities    []retrievalmodel.EntityRef
	ProjectionIDs       []string
	Limit               uint32
	MinimumScore        *float64
	Strategy            lexicalranking.SearchStrategy
	Budget              *lexicalranking.SearchBudget
}

type SearchResult struct {
	Document      lexicaltarget.DocumentRecord
	Score         float64
	MatchedFields []string
}

type SearchResponse struct {
	Results  []SearchResult
	Evidence Evidence
	Strategy lexicalranking.SearchStrategy
	Work     lexicalranking.Work
}

func Acquire(ctx context.Context, input Input) (_ *View, err error) {
	var release func() error
	if input.Base != nil {
		release = input.Base.Release
	}
	defer func() {
		if err != nil && release != nil {
			_ = release()
		}
	}()
	if input.RecheckAuthorization == nil {
		return nil, fmt.Errorf("%w: authorization recheck is required", ErrInvalidInput)
	}
	if err := validateSecurity(input.Security); err != nil {
		return nil, err
	}
	if err := input.RecheckAuthorization(ctx, cloneSecurity(input.Security)); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrAuthorizationChanged, err)
	}
	policy, budget, err := input.Policy.Resolve(input.CoverageCeiling)
	if err != nil {
		return nil, err
	}
	if policy.Accuracy == retrievalmodel.AccuracyApproximate {
		return nil, fmt.Errorf("%w: lexical approximate execution is unsupported", ErrInvalidInput)
	}
	policy.Accuracy = retrievalmodel.AccuracyExact
	resolvedBudget := budget
	policy.CoverageBudget = &resolvedBudget
	if err := validateRevisions(input.Revisions, policy.Coverage, input.Base != nil); err != nil {
		return nil, err
	}
	if input.Revisions.HistoricalFrom != 0 && input.Revisions.Visible < input.Revisions.HistoricalFrom {
		return nil, ErrSnapshotExpired
	}

	selected, binding, err := selectSnapshots(input, policy, budget)
	if err != nil {
		return nil, err
	}
	if err := validatePopulationBinding(binding, input.Security); err != nil {
		return nil, err
	}
	memoryBytes := estimateSnapshots(selected)
	if input.Proof.WorkingMemoryBytes > memoryBytes {
		memoryBytes = input.Proof.WorkingMemoryBytes
	}
	if memoryBytes > budget.MaximumWorkingMemoryBytes {
		return nil, &LimitError{Limit: LimitWorkingMemoryBytes, Actual: memoryBytes, Maximum: budget.MaximumWorkingMemoryBytes}
	}

	deletions, err := effectiveDeletions(input.OrdinaryDeletions, input.Security.InvalidatedDocumentIDs, input.Revisions.Visible)
	if err != nil {
		return nil, err
	}
	merged, err := lexicalmerge.Snapshots(selected, deletions)
	if err != nil {
		return nil, err
	}
	analyzerBindings, err := resolveAnalyzerBindings(input.AnalyzerBindings, merged.Fields)
	if err != nil {
		return nil, err
	}
	corpus, err := lexicalranking.NewCorpus([]lexicaltarget.Snapshot{merged})
	if err != nil {
		return nil, err
	}
	documents := make(map[string]lexicaltarget.DocumentRecord, len(merged.Documents))
	for _, document := range merged.Documents {
		documents[document.DocumentID] = document
	}
	if err := input.RecheckAuthorization(ctx, cloneSecurity(input.Security)); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrAuthorizationChanged, err)
	}
	evidence := Evidence{
		Revisions:                   input.Revisions,
		Policy:                      policy,
		CoverageProof:               input.Proof,
		SecurityPopulationID:        input.Security.SecurityPopulationID,
		SecurityPopulationVersionID: input.Security.SecurityPopulationVersionID,
	}
	if input.Base != nil {
		evidence.GenerationID = input.Base.GenerationID
		evidence.IndexVersionID = input.Base.IndexVersionID
		evidence.ContentDigest = input.Base.ContentDigest
	} else if len(selected) != 0 {
		evidence.IndexVersionID = selected[0].IndexVersionID
	}
	return &View{release: release, recheck: input.RecheckAuthorization, security: cloneSecurity(input.Security), corpus: corpus, documents: documents, analyzerBindings: analyzerBindings, evidence: evidence}, nil
}

func (v *View) Search(ctx context.Context, request SearchRequest) (SearchResponse, error) {
	if v == nil {
		return SearchResponse{}, ErrClosed
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.closed || v.corpus == nil {
		return SearchResponse{}, ErrClosed
	}
	if request.Limit == 0 {
		return SearchResponse{}, fmt.Errorf("%w: limit must be positive", ErrInvalidInput)
	}
	if request.MinimumScore != nil && (math.IsNaN(*request.MinimumScore) || math.IsInf(*request.MinimumScore, 0)) {
		return SearchResponse{}, fmt.Errorf("%w: minimum score must be finite", ErrInvalidInput)
	}
	if err := v.recheck(ctx, cloneSecurity(v.security)); err != nil {
		return SearchResponse{}, fmt.Errorf("%w: %v", ErrAuthorizationChanged, err)
	}
	eligible, err := v.eligibleDocuments(request.EligibleDocumentIDs, request.EligibleEntities, request.ProjectionIDs)
	if err != nil {
		return SearchResponse{}, err
	}
	response, err := v.corpus.SearchContext(ctx, lexicalranking.SearchRequest{
		Expression:          request.Expression,
		Ranking:             request.Ranking,
		EligibleDocumentIDs: eligible,
		Strategy:            request.Strategy,
		Budget:              request.Budget,
	})
	if err != nil {
		return SearchResponse{}, err
	}
	results := make([]SearchResult, 0, min(len(response.Results), int(request.Limit)))
	for _, result := range response.Results {
		if request.MinimumScore != nil && result.Score < *request.MinimumScore {
			continue
		}
		document, ok := v.documents[result.DocumentID]
		if !ok {
			return SearchResponse{}, fmt.Errorf("%w: ranked document is absent", ErrIncompatible)
		}
		results = append(results, SearchResult{Document: document, Score: result.Score, MatchedFields: append([]string(nil), result.MatchedFields...)})
		if len(results) == int(request.Limit) {
			break
		}
	}
	if err := v.recheck(ctx, cloneSecurity(v.security)); err != nil {
		return SearchResponse{}, fmt.Errorf("%w: %v", ErrAuthorizationChanged, err)
	}
	return SearchResponse{Results: results, Evidence: cloneEvidence(v.evidence), Strategy: response.Strategy, Work: response.Work}, nil
}

func (v *View) AnalyzerBindings() ([]AnalyzerBinding, error) {
	if v == nil {
		return nil, ErrClosed
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.closed {
		return nil, ErrClosed
	}
	return append([]AnalyzerBinding(nil), v.analyzerBindings...), nil
}

func (v *View) SecurityContext() (SecurityContext, error) {
	if v == nil {
		return SecurityContext{}, ErrClosed
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.closed {
		return SecurityContext{}, ErrClosed
	}
	return cloneSecurity(v.security), nil
}

func (v *View) Evidence() (Evidence, error) {
	if v == nil {
		return Evidence{}, ErrClosed
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.closed {
		return Evidence{}, ErrClosed
	}
	return cloneEvidence(v.evidence), nil
}

func (v *View) Close() error {
	if v == nil {
		return nil
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil
	}
	v.closed = true
	v.corpus = nil
	v.documents = nil
	v.analyzerBindings = nil
	if v.release != nil {
		err := v.release()
		v.release = nil
		return err
	}
	return nil
}

func selectSnapshots(input Input, policy retrievalmodel.RetrievalPolicy, budget retrievalmodel.CoverageBudget) ([]lexicaltarget.Snapshot, lexicaltarget.Binding, error) {
	mode := input.Security.PopulationMode
	if mode != PopulationHomogeneous {
		if policy.Coverage != retrievalmodel.CoverageSnapshotComplete || policy.PartialResults == retrievalmodel.PartialResultsAllow {
			return nil, lexicaltarget.Binding{}, fmt.Errorf("%w: mixed populations require complete non-partial authorized fallback", ErrSecurityPopulation)
		}
		if input.Base != nil || len(input.SearchableDelta) != 0 || len(input.Catchup) == 0 {
			return nil, lexicaltarget.Binding{}, fmt.Errorf("%w: mixed populations require one complete authorized fallback snapshot and cannot use shared generations or statistics", ErrSecurityPopulation)
		}
	}

	if input.Revisions.Visible > input.Revisions.Searchable {
		span := input.Revisions.Visible - input.Revisions.Searchable
		if span > budget.MaximumPendingRevisionSpan {
			return nil, lexicaltarget.Binding{}, &LimitError{Limit: LimitPendingRevisionSpan, Actual: span, Maximum: budget.MaximumPendingRevisionSpan}
		}
	}
	catchupDocuments := countDocuments(input.Catchup)
	if input.Proof.QueryLocalDocuments > budget.MaximumQueryLocalLexicalDocuments {
		return nil, lexicaltarget.Binding{}, &LimitError{Limit: LimitQueryLocalLexicalDocuments, Actual: input.Proof.QueryLocalDocuments, Maximum: budget.MaximumQueryLocalLexicalDocuments}
	}
	if input.Proof.LexicalSourceBytes > budget.MaximumLexicalSourceBytes {
		return nil, lexicaltarget.Binding{}, &LimitError{Limit: LimitLexicalSourceBytes, Actual: input.Proof.LexicalSourceBytes, Maximum: budget.MaximumLexicalSourceBytes}
	}
	if input.Proof.FallbackDocuments > budget.MaximumLexicalFallbackDocuments {
		return nil, lexicaltarget.Binding{}, &LimitError{Limit: LimitLexicalFallbackDocuments, Actual: input.Proof.FallbackDocuments, Maximum: budget.MaximumLexicalFallbackDocuments}
	}
	if input.Proof.QueryLocalDocuments != 0 && input.Proof.QueryLocalDocuments != catchupDocuments {
		return nil, lexicaltarget.Binding{}, fmt.Errorf("%w: query-local document proof", ErrIncompatible)
	}
	if input.Proof.FallbackDocuments != 0 && input.Proof.FallbackDocuments != catchupDocuments {
		return nil, lexicaltarget.Binding{}, fmt.Errorf("%w: fallback document proof", ErrIncompatible)
	}
	if input.Proof.QueryLocalDocuments != 0 && input.Proof.FallbackDocuments != 0 {
		return nil, lexicaltarget.Binding{}, fmt.Errorf("%w: catch-up and full fallback proof are mutually exclusive", ErrIncompatible)
	}

	selected := make([]lexicaltarget.Snapshot, 0)
	if mode == PopulationHomogeneous {
		if input.Base != nil {
			if err := validateSource(*input.Base, input.Revisions); err != nil {
				return nil, lexicaltarget.Binding{}, err
			}
			selected = append(selected, input.Base.Snapshots...)
		}
		selected = append(selected, input.SearchableDelta...)
	}
	switch policy.Coverage {
	case retrievalmodel.CoverageIndexOnly:
		if input.Base == nil || len(input.Catchup) != 0 || input.Proof.QueryLocalDocuments != 0 || input.Proof.FallbackDocuments != 0 {
			return nil, lexicaltarget.Binding{}, fmt.Errorf("%w: INDEX_ONLY requires only a serving generation and searchable delta", ErrCoverageUnavailable)
		}
	case retrievalmodel.CoverageWaitForIndex:
		if input.Revisions.Searchable < input.Revisions.Visible || len(input.Catchup) != 0 || input.Proof.QueryLocalDocuments != 0 || input.Proof.FallbackDocuments != 0 {
			return nil, lexicaltarget.Binding{}, fmt.Errorf("%w: WAIT_FOR_INDEX has no compatible complete view", ErrCoverageUnavailable)
		}
	case retrievalmodel.CoverageSnapshotComplete:
		if input.Proof.CompleteThrough < input.Revisions.Visible {
			return nil, lexicaltarget.Binding{}, fmt.Errorf("%w: completeness proof ends at revision %d", ErrCoverageUnavailable, input.Proof.CompleteThrough)
		}
		if input.Revisions.Searchable < input.Revisions.Visible && len(input.Catchup) == 0 {
			return nil, lexicaltarget.Binding{}, fmt.Errorf("%w: pending revisions lack bounded catch-up", ErrCoverageUnavailable)
		}
		selected = append(selected, input.Catchup...)
	default:
		return nil, lexicaltarget.Binding{}, ErrInvalidInput
	}
	if len(selected) == 0 {
		return nil, lexicaltarget.Binding{}, fmt.Errorf("%w: no searchable snapshots", ErrCoverageUnavailable)
	}
	binding := selected[0].Statistics.Binding.Normalized()
	for _, snapshot := range selected {
		candidate := snapshot.Statistics.Binding.Normalized()
		if !candidate.CompatiblePopulation(binding) || strings.TrimSpace(snapshot.IndexVersionID) != strings.TrimSpace(selected[0].IndexVersionID) || candidate.SourceRevision > input.Revisions.Visible {
			return nil, lexicaltarget.Binding{}, fmt.Errorf("%w: snapshot population, index, or revision", ErrIncompatible)
		}
		if candidate.SourceRevision > binding.SourceRevision {
			binding.SourceRevision = candidate.SourceRevision
		}
	}
	return selected, binding, nil
}

func validateSource(source Source, revisions Revisions) error {
	if len(source.Snapshots) == 0 || source.Binding.Validate() != nil || canonicalUUID(source.GenerationID) == "" || canonicalUUID(source.IndexVersionID) == "" || !validDigest(source.ContentDigest) || source.Release == nil {
		return fmt.Errorf("%w: serving generation", ErrInvalidInput)
	}
	if source.Binding.SourceRevision != revisions.BaseIndexed {
		return fmt.Errorf("%w: generation source revision", ErrIncompatible)
	}
	for _, snapshot := range source.Snapshots {
		if snapshot.IndexVersionID != source.IndexVersionID || !snapshot.Statistics.Binding.CompatibleAtOrBefore(source.Binding) {
			return fmt.Errorf("%w: generation segment binding", ErrIncompatible)
		}
	}
	return nil
}

func validateRevisions(value Revisions, coverage retrievalmodel.CoveragePolicy, hasBase bool) error {
	if value.Requested == 0 || value.Served == 0 || value.Visible == 0 || value.Requested > value.Served || value.Served != value.Visible || value.BaseIndexed > value.Durable || value.Durable > value.Searchable || value.Searchable > value.Visible {
		return fmt.Errorf("%w: incoherent revisions", ErrInvalidInput)
	}
	if hasBase && value.BaseIndexed == 0 {
		return fmt.Errorf("%w: serving generation revision", ErrInvalidInput)
	}
	expectedStatistics := value.Searchable
	if coverage == retrievalmodel.CoverageSnapshotComplete {
		expectedStatistics = value.Visible
	}
	if value.Statistics != expectedStatistics {
		return fmt.Errorf("%w: statistics revision", ErrIncompatible)
	}
	return nil
}

func validateSecurity(value SecurityContext) error {
	if strings.TrimSpace(value.PrincipalID) == "" || len(value.AuthorizationRevision) == 0 || !value.Authorized {
		return fmt.Errorf("%w: current authorization proof", ErrInvalidInput)
	}
	if value.PopulationMode != PopulationHomogeneous && value.PopulationMode != PopulationMixed && value.PopulationMode != PopulationFineGrained {
		return fmt.Errorf("%w: population mode", ErrInvalidInput)
	}
	for _, candidate := range []string{value.SecurityPopulationID, value.SecurityPopulationVersionID} {
		id, err := uuid.Parse(candidate)
		if err != nil || id == uuid.Nil {
			return fmt.Errorf("%w: security population identity", ErrInvalidInput)
		}
	}
	if strings.TrimSpace(value.MembershipPolicyFingerprint) == "" {
		return fmt.Errorf("%w: membership policy fingerprint", ErrInvalidInput)
	}
	return nil
}

func validatePopulationBinding(binding lexicaltarget.Binding, security SecurityContext) error {
	binding = binding.Normalized()
	if binding.SecurityPopulationID != canonicalUUID(security.SecurityPopulationID) || binding.SecurityPopulationVersionID != canonicalUUID(security.SecurityPopulationVersionID) || binding.MembershipPolicyFingerprint != strings.ToLower(strings.TrimSpace(security.MembershipPolicyFingerprint)) {
		return ErrSecurityPopulation
	}
	return nil
}

func resolveAnalyzerBindings(declared []AnalyzerBinding, fields []lexicaltarget.FieldRecord) ([]AnalyzerBinding, error) {
	observed := make(map[string]AnalyzerBinding)
	for _, field := range fields {
		binding := AnalyzerBinding{
			LexicalFieldID: field.LexicalFieldID, SourceFieldID: field.SourceFieldID,
			IndexAnalyzerVersionID: field.IndexAnalyzerVersionID, SearchAnalyzerVersionID: field.SearchAnalyzerVersionID,
			IndexAnalyzerCompatibilityFingerprint:  field.IndexAnalyzerCompatibilityFingerprint,
			SearchAnalyzerCompatibilityFingerprint: field.SearchAnalyzerCompatibilityFingerprint,
			EmitPositions:                          field.EmitPositions, EmitOffsets: field.EmitOffsets,
		}
		normalized, err := normalizeAnalyzerBinding(binding)
		if err != nil {
			return nil, err
		}
		if previous, ok := observed[normalized.LexicalFieldID]; ok && previous != normalized {
			return nil, fmt.Errorf("%w: observed analyzer binding changed", ErrIncompatible)
		}
		observed[normalized.LexicalFieldID] = normalized
	}
	bindings := make(map[string]AnalyzerBinding, len(declared)+len(observed))
	for _, binding := range declared {
		normalized, err := normalizeAnalyzerBinding(binding)
		if err != nil {
			return nil, err
		}
		if _, duplicate := bindings[normalized.LexicalFieldID]; duplicate {
			return nil, fmt.Errorf("%w: duplicate analyzer binding", ErrInvalidInput)
		}
		bindings[normalized.LexicalFieldID] = normalized
	}
	if len(bindings) == 0 {
		bindings = observed
	} else {
		for fieldID, binding := range observed {
			if declaredBinding, ok := bindings[fieldID]; !ok || declaredBinding != binding {
				return nil, fmt.Errorf("%w: analyzer binding does not match the indexed field", ErrIncompatible)
			}
		}
	}
	out := make([]AnalyzerBinding, 0, len(bindings))
	for _, binding := range bindings {
		out = append(out, binding)
	}
	sort.Slice(out, func(i, j int) bool { return uuidLess(out[i].LexicalFieldID, out[j].LexicalFieldID) })
	return out, nil
}

func normalizeAnalyzerBinding(value AnalyzerBinding) (AnalyzerBinding, error) {
	value.LexicalFieldID = canonicalUUID(value.LexicalFieldID)
	value.SourceFieldID = canonicalUUID(value.SourceFieldID)
	value.IndexAnalyzerVersionID = canonicalUUID(value.IndexAnalyzerVersionID)
	value.SearchAnalyzerVersionID = canonicalUUID(value.SearchAnalyzerVersionID)
	value.IndexAnalyzerCompatibilityFingerprint = strings.ToLower(strings.TrimSpace(value.IndexAnalyzerCompatibilityFingerprint))
	value.SearchAnalyzerCompatibilityFingerprint = strings.ToLower(strings.TrimSpace(value.SearchAnalyzerCompatibilityFingerprint))
	if value.LexicalFieldID == "" || value.SourceFieldID == "" || value.IndexAnalyzerVersionID == "" || value.SearchAnalyzerVersionID == "" || !validDigest(value.IndexAnalyzerCompatibilityFingerprint) || !validDigest(value.SearchAnalyzerCompatibilityFingerprint) {
		return AnalyzerBinding{}, fmt.Errorf("%w: analyzer binding", ErrInvalidInput)
	}
	return value, nil
}

func effectiveDeletions(ordinary lexicalmerge.DeletionOverlay, invalidated []string, visible uint64) (lexicalmerge.DeletionOverlay, error) {
	out := make(lexicalmerge.DeletionOverlay)
	for documentID, revision := range ordinary {
		id := canonicalUUID(documentID)
		if id == "" || revision == 0 {
			return nil, fmt.Errorf("%w: ordinary deletion overlay", ErrInvalidInput)
		}
		if revision <= visible {
			out[id] = revision
		}
	}
	for _, documentID := range invalidated {
		id := canonicalUUID(documentID)
		if id == "" {
			return nil, fmt.Errorf("%w: security invalidation overlay", ErrInvalidInput)
		}
		out[id] = math.MaxUint64
	}
	return out, nil
}

func (v *View) eligibleDocuments(requested []string, entities []retrievalmodel.EntityRef, projectionIDs []string) ([]string, error) {
	projections := make(map[string]struct{}, len(projectionIDs))
	for _, value := range projectionIDs {
		id := canonicalUUID(value)
		if id == "" {
			return nil, fmt.Errorf("%w: projection identity", ErrInvalidInput)
		}
		projections[id] = struct{}{}
	}
	requestedSet := make(map[string]struct{}, len(requested))
	for _, value := range requested {
		id := canonicalUUID(value)
		if id == "" {
			return nil, fmt.Errorf("%w: eligible document identity", ErrInvalidInput)
		}
		requestedSet[id] = struct{}{}
	}
	entitySet := make(map[string]struct{}, len(entities))
	for _, entity := range entities {
		entity = entity.Normalize()
		if err := entity.Validate(); err != nil {
			return nil, fmt.Errorf("%w: eligible entity identity", ErrInvalidInput)
		}
		entitySet[entity.Key()] = struct{}{}
	}
	out := make([]string, 0, len(v.documents))
	for documentID, document := range v.documents {
		if len(requestedSet) != 0 {
			if _, ok := requestedSet[documentID]; !ok {
				continue
			}
		}
		if len(entitySet) != 0 {
			entity := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKind(document.OwnerKind), ID: document.OwnerID}.Normalize()
			if _, ok := entitySet[entity.Key()]; !ok {
				continue
			}
		}
		if len(projections) != 0 {
			if _, ok := projections[document.ProjectionID]; !ok {
				continue
			}
		}
		out = append(out, documentID)
	}
	sort.Slice(out, func(i, j int) bool { return uuidLess(out[i], out[j]) })
	return out, nil
}

func countDocuments(snapshots []lexicaltarget.Snapshot) uint64 {
	var count uint64
	for _, snapshot := range snapshots {
		count = saturatingAdd(count, uint64(len(snapshot.Documents)))
	}
	return count
}

func estimateSnapshots(snapshots []lexicaltarget.Snapshot) uint64 {
	var total uint64
	for _, snapshot := range snapshots {
		total = saturatingAdd(total, uint64(len(snapshot.Documents))*256)
		total = saturatingAdd(total, uint64(len(snapshot.Fields))*256)
		for _, field := range snapshot.Fields {
			total = saturatingAdd(total, uint64(len(field.Values))*32)
		}
		for _, term := range snapshot.Index.Terms {
			total = saturatingAdd(total, uint64(len(term.Term))+128)
			for _, posting := range term.Postings {
				total = saturatingAdd(total, 64+uint64(len(posting.Occurrences))*24)
			}
		}
		for _, inventory := range snapshot.Index.Forward {
			total = saturatingAdd(total, 64+uint64(len(inventory.Terms))*32)
		}
	}
	return total
}

func saturatingAdd(left, right uint64) uint64 {
	if right > math.MaxUint64-left {
		return math.MaxUint64
	}
	return left + right
}

func cloneSecurity(value SecurityContext) SecurityContext {
	value.AuthorizationRevision = append([]byte(nil), value.AuthorizationRevision...)
	value.InvalidatedDocumentIDs = append([]string(nil), value.InvalidatedDocumentIDs...)
	return value
}

func cloneEvidence(value Evidence) Evidence {
	value.Policy.CoverageBudget = cloneCoverageBudget(value.Policy.CoverageBudget)
	return value
}

func cloneCoverageBudget(value *retrievalmodel.CoverageBudget) *retrievalmodel.CoverageBudget {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

func validDigest(value string) bool {
	decoded, err := hex.DecodeString(strings.TrimSpace(value))
	return err == nil && len(decoded) == 32
}

func canonicalUUID(value string) string {
	id, err := uuid.Parse(strings.TrimSpace(value))
	if err != nil || id == uuid.Nil {
		return ""
	}
	return id.String()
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
