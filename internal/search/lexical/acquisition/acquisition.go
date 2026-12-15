// Package acquisition constructs policy-specific lexical read views only after
// capturing current authorization and certifying the security population. It is
// transport-neutral and is consumed by the qualified Phase 8 lexical runtime.
package acquisition

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"strings"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalsecurity "github.com/myceldb/mycel/internal/retrieval/security"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalmerge "github.com/myceldb/mycel/internal/search/lexical/merge"
	lexicalreadview "github.com/myceldb/mycel/internal/search/lexical/readview"
	lexicalserving "github.com/myceldb/mycel/internal/search/lexical/serving"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

var ErrInvalid = errors.New("lexical acquisition: invalid input")

type ProjectionBinding struct {
	ProjectionID string
	EntityKind   derivedmodel.EntityKind
}

type PopulationCertification struct {
	IndexVersionID              string
	IndexStructuralFingerprint  string
	DocumentPlanFingerprint     string
	DomainID                    string
	SecurityPopulationID        string
	SecurityPopulationVersionID string
	MembershipPolicyFingerprint string
	Class                       indexmodel.SecurityPopulationClass
	SharedStatisticsCertified   bool
	Projections                 []ProjectionBinding
	AnalyzerBindings            []lexicalreadview.AnalyzerBinding
}

type PopulationCertifier interface {
	Certify(context.Context, retrievalmodel.SecurityBinding, string) (PopulationCertification, error)
}

type SecurityOverlay struct {
	Revision               uint64
	InvalidatedDocumentIDs []string
}

type Materialization struct {
	Snapshots              []lexicaltarget.Snapshot
	CompleteThrough        uint64
	SourceBytes            uint64
	WorkingMemoryBytes     uint64
	MissingRepresentations uint64
}

type CatchupRequest struct {
	IndexVersionID  string
	AfterRevision   uint64
	ThroughRevision uint64
	Security        retrievalmodel.SecurityBinding
	Budget          retrievalmodel.CoverageBudget
}

type FallbackRequest struct {
	IndexVersionID     string
	Revision           uint64
	Security           retrievalmodel.SecurityBinding
	AuthorizedEntities []retrievalmodel.EntityRef
	Budget             retrievalmodel.CoverageBudget
}

// Source returns complete native query-local materializations. Implementations
// must honor the resolved request budget before reading or analyzing source
// values, cover every committed revision through CompleteThrough, and never
// return partial fallback content.
type Source interface {
	CurrentRevision(context.Context, retrievalsecurity.Scope) (uint64, error)
	SecurityOverlay(context.Context, retrievalsecurity.Scope, string, retrievalmodel.SecurityBinding) (SecurityOverlay, error)
	MaterializeCatchup(context.Context, CatchupRequest) (Materialization, error)
	MaterializeAuthorizedFallback(context.Context, FallbackRequest) (Materialization, error)
}

type Request struct {
	Scope             retrievalsecurity.Scope
	PrincipalID       string
	AuthSessionID     string
	RequestedRevision uint64
	EligibleEntities  []retrievalmodel.EntityRef
	Policy            retrievalmodel.RetrievalPolicy
}

type Options struct {
	CoverageCeiling *retrievalmodel.CoverageBudget
}

type Acquirer struct {
	indexVersionID  string
	owner           *lexicalserving.Owner
	security        retrievalsecurity.Controller
	certifier       PopulationCertifier
	source          Source
	coverageCeiling *retrievalmodel.CoverageBudget
}

func New(indexVersionID string, owner *lexicalserving.Owner, security retrievalsecurity.Controller, certifier PopulationCertifier, source Source) (*Acquirer, error) {
	return NewWithOptions(indexVersionID, owner, security, certifier, source, Options{})
}

func NewWithOptions(indexVersionID string, owner *lexicalserving.Owner, security retrievalsecurity.Controller, certifier PopulationCertifier, source Source, options Options) (*Acquirer, error) {
	indexVersionID = canonicalUUID(indexVersionID)
	if indexVersionID == "" || owner == nil || security == nil || certifier == nil || source == nil {
		return nil, ErrInvalid
	}
	if _, err := retrievalmodel.ResolveCoverageBudget(nil, options.CoverageCeiling); err != nil {
		return nil, err
	}
	var ceiling *retrievalmodel.CoverageBudget
	if options.CoverageCeiling != nil {
		copy := *options.CoverageCeiling
		ceiling = &copy
	}
	return &Acquirer{indexVersionID: indexVersionID, owner: owner, security: security, certifier: certifier, source: source, coverageCeiling: ceiling}, nil
}

func (a *Acquirer) Open(ctx context.Context, request Request) (*lexicalreadview.View, error) {
	if a == nil {
		return nil, ErrInvalid
	}
	request.Scope.SpaceID = strings.TrimSpace(request.Scope.SpaceID)
	request.Scope.DomainID = canonicalUUID(request.Scope.DomainID)
	request.PrincipalID = strings.TrimSpace(request.PrincipalID)
	request.AuthSessionID = strings.TrimSpace(request.AuthSessionID)
	if request.Scope.SpaceID == "" || request.Scope.DomainID == "" || request.PrincipalID == "" {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "acquire lexical read view", "space, domain, and principal are required", nil)
	}
	policy, budget, err := request.Policy.Resolve(a.coverageCeiling)
	if err != nil {
		return nil, err
	}
	if policy.Accuracy == retrievalmodel.AccuracyApproximate {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonRetrievalAccuracyUnsupported, "acquire lexical read view", "lexical acquisition supports exact execution only", nil)
	}
	policy.Accuracy = retrievalmodel.AccuracyExact
	resolvedBudget := budget
	policy.CoverageBudget = &resolvedBudget

	// Authorization and population classification are captured before a shared
	// generation or shared statistics are opened.
	security, err := a.security.Capture(ctx, retrievalsecurity.CaptureRequest{
		Scope: request.Scope, PrincipalID: request.PrincipalID, AuthSessionID: request.AuthSessionID,
	})
	if err != nil {
		return nil, err
	}
	if err := validateSecurityScope(security, request); err != nil {
		return nil, err
	}
	certification, err := a.certifier.Certify(ctx, security, a.indexVersionID)
	if err != nil {
		return nil, err
	}
	certification, err = normalizeCertification(certification, security, a.indexVersionID)
	if err != nil {
		return nil, err
	}
	switch security.Class {
	case indexmodel.SecurityPopulationHomogeneous:
		if !certification.SharedStatisticsCertified {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonSecurityPopulationUnsupported, "certify lexical population", "shared lexical statistics are not certified for the current population", nil)
		}
	case indexmodel.SecurityPopulationMixed, indexmodel.SecurityPopulationFineGrained:
		if certification.SharedStatisticsCertified {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonSecurityPopulationUnsupported, "certify lexical population", "mixed security populations cannot use shared lexical statistics", nil)
		}
	default:
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonSecurityPopulationUnsupported, "certify lexical population", "security population class is unsupported", nil)
	}

	revision := request.RequestedRevision
	if revision == 0 {
		revision, err = a.source.CurrentRevision(ctx, request.Scope)
		if err != nil {
			return nil, err
		}
	}
	if revision == 0 {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonSnapshotExpired, "acquire lexical read view", "requested graph revision is unavailable", nil)
	}
	overlay, err := a.captureOverlay(ctx, request.Scope, security)
	if err != nil {
		return nil, err
	}

	if security.Class == indexmodel.SecurityPopulationHomogeneous {
		return a.openHomogeneous(ctx, request, policy, budget, revision, security, certification, overlay)
	}
	return a.openAuthorizedFallback(ctx, request, policy, budget, revision, security, certification, overlay)
}

func (a *Acquirer) openHomogeneous(ctx context.Context, request Request, policy retrievalmodel.RetrievalPolicy, budget retrievalmodel.CoverageBudget, revision uint64, security retrievalmodel.SecurityBinding, certification PopulationCertification, overlay SecurityOverlay) (*lexicalreadview.View, error) {
	var pinned *lexicalserving.PinnedState
	var err error
	if policy.Coverage == retrievalmodel.CoverageWaitForIndex {
		waitCtx, cancel := context.WithTimeout(ctx, budget.MaximumWait)
		pinned, err = a.owner.WaitUntilSearchable(waitCtx, revision)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if errors.Is(err, context.DeadlineExceeded) {
				return nil, retrievalmodel.NewError(retrievalmodel.ReasonIndexWaitTimeout, "wait for lexical index", "searchable revision did not reach the requested revision before the wait deadline", err)
			}
			return nil, acquisitionStateError("wait for lexical index", err)
		}
	} else {
		pinned, err = a.owner.Pin(revision)
		if err != nil {
			return nil, acquisitionStateError("pin lexical serving state", err)
		}
	}
	transferred := false
	defer func() {
		if !transferred {
			_ = pinned.Close()
		}
	}()
	if err := validatePinnedPopulation(pinned, certification, security); err != nil {
		return nil, err
	}

	var catchup []lexicaltarget.Snapshot
	proof := lexicalreadview.CoverageProof{CompleteThrough: pinned.Revisions.Searchable}
	if policy.Coverage == retrievalmodel.CoverageSnapshotComplete {
		proof.CompleteThrough = revision
		if pinned.Revisions.Searchable < revision {
			span := revision - pinned.Revisions.Searchable
			if span > budget.MaximumPendingRevisionSpan {
				return nil, limitError(retrievalmodel.ReasonPendingRevisionSpanLimitExceeded, "materialize lexical catch-up", "pending lexical revision span exceeds the effective limit")
			}
			materialized, err := a.source.MaterializeCatchup(ctx, CatchupRequest{IndexVersionID: a.indexVersionID, AfterRevision: pinned.Revisions.Searchable, ThroughRevision: revision, Security: security, Budget: budget})
			if err != nil {
				return nil, err
			}
			catchup, proof, err = normalizeMaterialization(materialized, certification, pinned.Revisions.Searchable, revision, false)
			if err != nil {
				return nil, err
			}
			if proof.QueryLocalDocuments > budget.MaximumQueryLocalLexicalDocuments {
				return nil, limitError(retrievalmodel.ReasonLexicalCatchupDocumentLimitExceeded, "materialize lexical catch-up", "query-local lexical document count exceeds the effective limit")
			}
			if proof.LexicalSourceBytes > budget.MaximumLexicalSourceBytes {
				return nil, limitError(retrievalmodel.ReasonLexicalCatchupByteLimitExceeded, "materialize lexical catch-up", "query-local lexical source bytes exceed the effective limit")
			}
			if proof.WorkingMemoryBytes > budget.MaximumWorkingMemoryBytes {
				return nil, limitError(retrievalmodel.ReasonCoverageMemoryLimitExceeded, "materialize lexical catch-up", "lexical catch-up working memory exceeds the effective limit")
			}
		}
	}
	ordinarySuppressions := resolveCatchupSuppressions(pinned.OrdinarySuppressions, catchup)
	if err := a.recheckSecurityAndOverlay(ctx, request.Scope, security, overlay); err != nil {
		return nil, err
	}
	revisions := pinned.Revisions
	revisions.Requested = revision
	revisions.Served = revision
	revisions.Visible = revision
	if policy.Coverage == retrievalmodel.CoverageSnapshotComplete {
		revisions.Statistics = revision
	} else {
		revisions.Statistics = revisions.Searchable
	}
	view, err := lexicalreadview.Acquire(ctx, lexicalreadview.Input{
		Base:              &pinned.Base,
		SearchableDelta:   pinned.SearchableDelta,
		Catchup:           catchup,
		OrdinaryDeletions: ordinarySuppressions,
		Revisions:         revisions,
		Security:          readSecurityContext(security, overlay.InvalidatedDocumentIDs),
		Policy:            policy,
		CoverageCeiling:   &budget,
		Proof:             proof,
		AnalyzerBindings:  readViewAnalyzerBindings(pinned.AnalyzerBindings),
		RecheckAuthorization: func(recheckCtx context.Context, _ lexicalreadview.SecurityContext) error {
			return a.recheckSecurityAndOverlay(recheckCtx, request.Scope, security, overlay)
		},
	})
	if err != nil {
		return nil, normalizeReadViewError(err)
	}
	transferred = true
	return view, nil
}

func (a *Acquirer) openAuthorizedFallback(ctx context.Context, request Request, policy retrievalmodel.RetrievalPolicy, budget retrievalmodel.CoverageBudget, revision uint64, security retrievalmodel.SecurityBinding, certification PopulationCertification, overlay SecurityOverlay) (*lexicalreadview.View, error) {
	if policy.Coverage != retrievalmodel.CoverageSnapshotComplete || policy.PartialResults == retrievalmodel.PartialResultsAllow {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonSecurityPopulationUnsupported, "acquire authorized lexical fallback", "mixed populations require complete non-partial authorized fallback", nil)
	}
	requested, err := normalizeEntities(request.EligibleEntities)
	if err != nil {
		return nil, err
	}
	authorized, err := a.security.AuthorizeEntities(ctx, security, retrievalsecurity.EntityAuthorizationRequest{
		Revision: revision, EligibleEntities: append([]retrievalmodel.EntityRef(nil), requested...),
		EntityKinds: projectionEntityKinds(certification.Projections), MaximumEntities: budget.MaximumFullFallbackPopulation,
	})
	if err != nil {
		return nil, err
	}
	authorized, err = normalizeEntities(authorized)
	if err != nil {
		return nil, err
	}
	if err := validateAuthorizedSubset(requested, authorized); err != nil {
		return nil, err
	}
	authorized = filterProjectedEntities(authorized, certification.Projections)
	if uint64(len(authorized)) > budget.MaximumFullFallbackPopulation {
		return nil, limitError(retrievalmodel.ReasonAuthorizedFallbackPopulationLimitExceeded, "enumerate authorized lexical fallback", "authorized entity population exceeds the effective fallback population limit")
	}
	materialized, err := a.source.MaterializeAuthorizedFallback(ctx, FallbackRequest{IndexVersionID: a.indexVersionID, Revision: revision, Security: security, AuthorizedEntities: append([]retrievalmodel.EntityRef(nil), authorized...), Budget: budget})
	if err != nil {
		return nil, err
	}
	fallback, proof, err := normalizeMaterialization(materialized, certification, 0, revision, true)
	if err != nil {
		return nil, err
	}
	if err := validateAuthorizedDocuments(fallback, authorized, certification.Projections); err != nil {
		return nil, err
	}
	if proof.FallbackDocuments > budget.MaximumLexicalFallbackDocuments {
		return nil, limitError(retrievalmodel.ReasonLexicalFallbackDocumentLimitExceeded, "materialize authorized lexical fallback", "authorized lexical document count exceeds the effective limit")
	}
	if proof.LexicalSourceBytes > budget.MaximumLexicalSourceBytes {
		return nil, limitError(retrievalmodel.ReasonLexicalCatchupByteLimitExceeded, "materialize authorized lexical fallback", "authorized lexical source bytes exceed the effective limit")
	}
	if proof.WorkingMemoryBytes > budget.MaximumWorkingMemoryBytes {
		return nil, limitError(retrievalmodel.ReasonCoverageMemoryLimitExceeded, "materialize authorized lexical fallback", "authorized lexical fallback working memory exceeds the effective limit")
	}
	if err := a.recheckSecurityAndOverlay(ctx, request.Scope, security, overlay); err != nil {
		return nil, err
	}
	view, err := lexicalreadview.Acquire(ctx, lexicalreadview.Input{
		Catchup:          fallback,
		Revisions:        lexicalreadview.Revisions{Requested: revision, Served: revision, Visible: revision, Statistics: revision},
		Security:         readSecurityContext(security, overlay.InvalidatedDocumentIDs),
		Policy:           policy,
		CoverageCeiling:  &budget,
		Proof:            proof,
		AnalyzerBindings: append([]lexicalreadview.AnalyzerBinding(nil), certification.AnalyzerBindings...),
		RecheckAuthorization: func(recheckCtx context.Context, _ lexicalreadview.SecurityContext) error {
			return a.recheckSecurityAndOverlay(recheckCtx, request.Scope, security, overlay)
		},
	})
	if err != nil {
		return nil, normalizeReadViewError(err)
	}
	return view, nil
}

func normalizeMaterialization(value Materialization, certification PopulationCertification, after, through uint64, fallback bool) ([]lexicaltarget.Snapshot, lexicalreadview.CoverageProof, error) {
	if value.CompleteThrough != through {
		return nil, lexicalreadview.CoverageProof{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexCoverageUnavailable, "validate lexical materialization", "lexical materialization is incomplete", nil)
	}
	if value.MissingRepresentations != 0 {
		return nil, lexicalreadview.CoverageProof{}, retrievalmodel.NewError(retrievalmodel.ReasonMissingDerivedData, "validate lexical materialization", "required lexical representations are missing", nil)
	}
	if len(value.Snapshots) == 0 {
		return nil, lexicalreadview.CoverageProof{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexCoverageUnavailable, "validate lexical materialization", "lexical materialization has no complete native snapshot", nil)
	}
	for _, snapshot := range value.Snapshots {
		if err := validateSnapshotBinding(snapshot, certification, after, through, fallback); err != nil {
			return nil, lexicalreadview.CoverageProof{}, err
		}
	}
	merged, err := lexicalmerge.Snapshots(value.Snapshots, nil)
	if err != nil {
		return nil, lexicalreadview.CoverageProof{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "validate lexical materialization", "lexical materialization is incompatible", err)
	}
	proof := lexicalreadview.CoverageProof{CompleteThrough: through, LexicalSourceBytes: value.SourceBytes, WorkingMemoryBytes: value.WorkingMemoryBytes}
	if fallback {
		proof.FallbackDocuments = uint64(len(merged.Documents))
	} else {
		proof.QueryLocalDocuments = uint64(len(merged.Documents))
	}
	return []lexicaltarget.Snapshot{merged}, proof, nil
}

func validateSnapshotBinding(snapshot lexicaltarget.Snapshot, certification PopulationCertification, after, through uint64, fallback bool) error {
	binding := snapshot.Statistics.Binding.Normalized()
	if canonicalUUID(snapshot.IndexVersionID) != certification.IndexVersionID || binding.IndexStructuralFingerprint != certification.IndexStructuralFingerprint || binding.DocumentPlanFingerprint != certification.DocumentPlanFingerprint || binding.DomainID != certification.DomainID || binding.SecurityPopulationID != certification.SecurityPopulationID || binding.SecurityPopulationVersionID != certification.SecurityPopulationVersionID || binding.MembershipPolicyFingerprint != certification.MembershipPolicyFingerprint || binding.SourceRevision == 0 || binding.SourceRevision > through || !fallback && binding.SourceRevision <= after || fallback && binding.SourceRevision != through {
		return retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "validate lexical materialization", "materialized lexical binding is incompatible", nil)
	}
	for _, document := range snapshot.Documents {
		if document.SourceRevision == 0 || document.SourceRevision > through || !fallback && document.SourceRevision <= after {
			return retrievalmodel.NewError(retrievalmodel.ReasonIndexCoverageUnavailable, "validate lexical materialization", "materialized lexical document is outside the requested revision range", nil)
		}
	}
	if err := validateSnapshotDocumentIdentities(snapshot, certification); err != nil {
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "validate lexical materialization", "materialized lexical document identity is invalid", err)
	}
	return nil
}

func validateSnapshotDocumentIdentities(snapshot lexicaltarget.Snapshot, certification PopulationCertification) error {
	projections := projectionMap(certification.Projections)
	for _, document := range snapshot.Documents {
		kind := derivedmodel.EntityKind(document.OwnerKind)
		projectionKind, ok := projections[canonicalUUID(document.ProjectionID)]
		expectedID, err := lexicaldocument.LogicalDocumentID(document.ProjectionID, kind, document.OwnerID)
		if !ok || projectionKind != kind || err != nil || canonicalUUID(document.DocumentID) != expectedID || canonicalUUID(document.DomainID) != certification.DomainID || document.Deleted {
			return ErrInvalid
		}
	}
	return nil
}

func validatePinnedPopulation(pinned *lexicalserving.PinnedState, certification PopulationCertification, security retrievalmodel.SecurityBinding) error {
	if pinned == nil || pinned.Base.IndexVersionID != certification.IndexVersionID {
		return retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "open shared lexical generation", "serving generation index identity is incompatible", nil)
	}
	binding := pinned.Base.Binding.Normalized()
	if binding.IndexStructuralFingerprint != certification.IndexStructuralFingerprint || binding.DocumentPlanFingerprint != certification.DocumentPlanFingerprint || binding.DomainID != certification.DomainID || binding.SecurityPopulationID != certification.SecurityPopulationID || binding.SecurityPopulationVersionID != certification.SecurityPopulationVersionID || binding.MembershipPolicyFingerprint != certification.MembershipPolicyFingerprint || binding.SecurityPopulationID != string(security.SecurityPopulationID) || binding.SecurityPopulationVersionID != string(security.SecurityPopulationVersionID) {
		return retrievalmodel.NewError(retrievalmodel.ReasonSecurityPopulationUnsupported, "open shared lexical generation", "serving generation population certification changed", nil)
	}
	for _, snapshot := range append(append([]lexicaltarget.Snapshot(nil), pinned.Base.Snapshots...), pinned.SearchableDelta...) {
		if err := validateSnapshotDocumentIdentities(snapshot, certification); err != nil {
			return retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "open shared lexical generation", "serving generation contains an incompatible logical document identity", err)
		}
	}
	return nil
}

func validateAuthorizedDocuments(snapshots []lexicaltarget.Snapshot, authorized []retrievalmodel.EntityRef, projections []ProjectionBinding) error {
	allowed := make(map[string]struct{}, len(authorized))
	expected := make(map[string]struct{})
	for _, entity := range authorized {
		allowed[entity.Key()] = struct{}{}
		for _, projection := range projections {
			if projection.EntityKind != entity.Kind {
				continue
			}
			documentID, err := lexicaldocument.LogicalDocumentID(projection.ProjectionID, entity.Kind, entity.ID)
			if err != nil {
				return retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "validate authorized lexical fallback", "certified lexical projection identity is invalid", err)
			}
			expected[documentID] = struct{}{}
		}
	}
	observed := make(map[string]struct{}, len(expected))
	for _, snapshot := range snapshots {
		for _, document := range snapshot.Documents {
			entity := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKind(document.OwnerKind), ID: document.OwnerID}.Normalize()
			if err := entity.Validate(); err != nil {
				return retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "validate authorized lexical fallback", "materialized document owner is invalid", err)
			}
			if _, ok := allowed[entity.Key()]; !ok {
				return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "validate authorized lexical fallback", "authorized fallback returned an unauthorized document", nil)
			}
			id := canonicalUUID(document.DocumentID)
			if _, ok := expected[id]; !ok {
				return retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "validate authorized lexical fallback", "authorized fallback returned an unexpected logical document", nil)
			}
			if _, duplicate := observed[id]; duplicate {
				return retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "validate authorized lexical fallback", "authorized fallback returned a duplicate logical document", nil)
			}
			observed[id] = struct{}{}
		}
	}
	if len(observed) != len(expected) {
		return retrievalmodel.NewError(retrievalmodel.ReasonMissingDerivedData, "validate authorized lexical fallback", "authorized fallback omitted required lexical representations", nil)
	}
	return nil
}

func resolveCatchupSuppressions(values lexicalmerge.DeletionOverlay, catchup []lexicaltarget.Snapshot) lexicalmerge.DeletionOverlay {
	out := make(lexicalmerge.DeletionOverlay, len(values))
	for documentID, revision := range values {
		out[documentID] = revision
	}
	for _, snapshot := range catchup {
		for _, document := range snapshot.Documents {
			if revision := out[document.DocumentID]; revision != 0 && document.SourceRevision >= revision {
				delete(out, document.DocumentID)
			}
		}
	}
	return out
}

func (a *Acquirer) captureOverlay(ctx context.Context, scope retrievalsecurity.Scope, security retrievalmodel.SecurityBinding) (SecurityOverlay, error) {
	value, err := a.source.SecurityOverlay(ctx, scope, a.indexVersionID, security)
	if err != nil {
		return SecurityOverlay{}, err
	}
	return normalizeOverlay(value)
}

func (a *Acquirer) recheckSecurityAndOverlay(ctx context.Context, scope retrievalsecurity.Scope, security retrievalmodel.SecurityBinding, captured SecurityOverlay) error {
	if err := a.security.Recheck(ctx, security); err != nil {
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "recheck lexical authorization", "authorization changed during lexical acquisition", err)
	}
	current, err := a.captureOverlay(ctx, scope, security)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(captured, current) {
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "recheck lexical security overlay", "security invalidation changed during lexical acquisition", nil)
	}
	return nil
}

func normalizeOverlay(value SecurityOverlay) (SecurityOverlay, error) {
	rawIDs := append([]string(nil), value.InvalidatedDocumentIDs...)
	seen := make(map[string]struct{}, len(rawIDs))
	// Rebuild from the caller-owned input to canonicalize and deduplicate without
	// retaining its backing storage.
	for _, raw := range rawIDs {
		id := canonicalUUID(raw)
		if id == "" {
			return SecurityOverlay{}, retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "capture lexical security overlay", "security overlay contains an invalid document identity", nil)
		}
		seen[id] = struct{}{}
	}
	value.InvalidatedDocumentIDs = make([]string, 0, len(seen))
	for documentID := range seen {
		value.InvalidatedDocumentIDs = append(value.InvalidatedDocumentIDs, documentID)
	}
	sort.Slice(value.InvalidatedDocumentIDs, func(i, j int) bool { return uuidLess(value.InvalidatedDocumentIDs[i], value.InvalidatedDocumentIDs[j]) })
	return value, nil
}

func normalizeCertification(value PopulationCertification, security retrievalmodel.SecurityBinding, indexVersionID string) (PopulationCertification, error) {
	value.IndexVersionID = canonicalUUID(value.IndexVersionID)
	value.DomainID = canonicalUUID(value.DomainID)
	value.SecurityPopulationID = canonicalUUID(value.SecurityPopulationID)
	value.SecurityPopulationVersionID = canonicalUUID(value.SecurityPopulationVersionID)
	value.IndexStructuralFingerprint = strings.ToLower(strings.TrimSpace(value.IndexStructuralFingerprint))
	value.DocumentPlanFingerprint = strings.ToLower(strings.TrimSpace(value.DocumentPlanFingerprint))
	value.MembershipPolicyFingerprint = strings.ToLower(strings.TrimSpace(value.MembershipPolicyFingerprint))
	projections, err := normalizeProjections(value.Projections)
	analyzers, analyzerErr := normalizeAnalyzerBindings(value.AnalyzerBindings)
	if value.IndexVersionID != indexVersionID || value.DomainID != canonicalUUID(security.DomainID) || value.SecurityPopulationID != canonicalUUID(string(security.SecurityPopulationID)) || value.SecurityPopulationVersionID != canonicalUUID(string(security.SecurityPopulationVersionID)) || value.MembershipPolicyFingerprint != strings.ToLower(strings.TrimSpace(security.MembershipPolicyFingerprint)) || value.Class != security.Class || !validFingerprint(value.IndexStructuralFingerprint) || !validFingerprint(value.DocumentPlanFingerprint) || !validFingerprint(value.MembershipPolicyFingerprint) || err != nil || analyzerErr != nil {
		if err == nil {
			err = analyzerErr
		}
		return PopulationCertification{}, retrievalmodel.NewError(retrievalmodel.ReasonSecurityPopulationUnsupported, "certify lexical population", "lexical population certification is incompatible", err)
	}
	value.Projections = projections
	value.AnalyzerBindings = analyzers
	return value, nil
}

func normalizeAnalyzerBindings(values []lexicalreadview.AnalyzerBinding) ([]lexicalreadview.AnalyzerBinding, error) {
	if len(values) == 0 {
		return nil, ErrInvalid
	}
	out := append([]lexicalreadview.AnalyzerBinding(nil), values...)
	seen := make(map[string]struct{}, len(out))
	for index := range out {
		value := &out[index]
		value.LexicalFieldID = canonicalUUID(value.LexicalFieldID)
		value.SourceFieldID = canonicalUUID(value.SourceFieldID)
		value.IndexAnalyzerVersionID = canonicalUUID(value.IndexAnalyzerVersionID)
		value.SearchAnalyzerVersionID = canonicalUUID(value.SearchAnalyzerVersionID)
		value.IndexAnalyzerCompatibilityFingerprint = strings.ToLower(strings.TrimSpace(value.IndexAnalyzerCompatibilityFingerprint))
		value.SearchAnalyzerCompatibilityFingerprint = strings.ToLower(strings.TrimSpace(value.SearchAnalyzerCompatibilityFingerprint))
		if value.LexicalFieldID == "" || value.SourceFieldID == "" || value.IndexAnalyzerVersionID == "" || value.SearchAnalyzerVersionID == "" || !validFingerprint(value.IndexAnalyzerCompatibilityFingerprint) || !validFingerprint(value.SearchAnalyzerCompatibilityFingerprint) {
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

func readViewAnalyzerBindings(values []lexicalserving.AnalyzerBinding) []lexicalreadview.AnalyzerBinding {
	out := make([]lexicalreadview.AnalyzerBinding, len(values))
	for index, value := range values {
		out[index] = lexicalreadview.AnalyzerBinding{
			LexicalFieldID: value.LexicalFieldID, SourceFieldID: value.SourceFieldID,
			IndexAnalyzerVersionID: value.IndexAnalyzerVersionID, SearchAnalyzerVersionID: value.SearchAnalyzerVersionID,
			IndexAnalyzerCompatibilityFingerprint:  value.IndexAnalyzerCompatibilityFingerprint,
			SearchAnalyzerCompatibilityFingerprint: value.SearchAnalyzerCompatibilityFingerprint,
			EmitPositions:                          value.EmitPositions, EmitOffsets: value.EmitOffsets,
		}
	}
	return out
}

func validateSecurityScope(security retrievalmodel.SecurityBinding, request Request) error {
	if err := security.Validate(); err != nil || strings.TrimSpace(security.PrincipalID) != request.PrincipalID || strings.TrimSpace(security.AuthSessionID) != request.AuthSessionID || strings.TrimSpace(security.SpaceID) != request.Scope.SpaceID || canonicalUUID(security.DomainID) != request.Scope.DomainID {
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "capture lexical authorization", "captured authorization does not match the requested scope", err)
	}
	return nil
}

func readSecurityContext(binding retrievalmodel.SecurityBinding, invalidated []string) lexicalreadview.SecurityContext {
	mode := lexicalreadview.PopulationFineGrained
	switch binding.Class {
	case indexmodel.SecurityPopulationHomogeneous:
		mode = lexicalreadview.PopulationHomogeneous
	case indexmodel.SecurityPopulationMixed:
		mode = lexicalreadview.PopulationMixed
	}
	return lexicalreadview.SecurityContext{
		PrincipalID: binding.PrincipalID, AuthorizationRevision: []byte(binding.AuthorizationRevision), PopulationMode: mode,
		SecurityPopulationID: string(binding.SecurityPopulationID), SecurityPopulationVersionID: string(binding.SecurityPopulationVersionID),
		MembershipPolicyFingerprint: binding.MembershipPolicyFingerprint, Authorized: true, InvalidatedDocumentIDs: append([]string(nil), invalidated...),
	}
}

func normalizeProjections(values []ProjectionBinding) ([]ProjectionBinding, error) {
	if len(values) == 0 {
		return nil, ErrInvalid
	}
	out := append([]ProjectionBinding(nil), values...)
	seen := make(map[string]struct{}, len(out))
	for index := range out {
		out[index].ProjectionID = canonicalUUID(out[index].ProjectionID)
		if out[index].ProjectionID == "" || out[index].EntityKind != derivedmodel.EntityKindNode && out[index].EntityKind != derivedmodel.EntityKindEdge {
			return nil, ErrInvalid
		}
		if _, duplicate := seen[out[index].ProjectionID]; duplicate {
			return nil, ErrInvalid
		}
		seen[out[index].ProjectionID] = struct{}{}
	}
	sort.Slice(out, func(i, j int) bool { return uuidLess(out[i].ProjectionID, out[j].ProjectionID) })
	return out, nil
}

func projectionMap(values []ProjectionBinding) map[string]derivedmodel.EntityKind {
	out := make(map[string]derivedmodel.EntityKind, len(values))
	for _, value := range values {
		out[value.ProjectionID] = value.EntityKind
	}
	return out
}

func projectionEntityKinds(projections []ProjectionBinding) []derivedmodel.EntityKind {
	seen := make(map[derivedmodel.EntityKind]struct{}, len(projections))
	for _, projection := range projections {
		seen[projection.EntityKind] = struct{}{}
	}
	out := make([]derivedmodel.EntityKind, 0, len(seen))
	for kind := range seen {
		out = append(out, kind)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func filterProjectedEntities(values []retrievalmodel.EntityRef, projections []ProjectionBinding) []retrievalmodel.EntityRef {
	kinds := make(map[derivedmodel.EntityKind]struct{}, len(projections))
	for _, projection := range projections {
		kinds[projection.EntityKind] = struct{}{}
	}
	out := make([]retrievalmodel.EntityRef, 0, len(values))
	for _, value := range values {
		if _, ok := kinds[value.Kind]; ok {
			out = append(out, value)
		}
	}
	return out
}

func validateAuthorizedSubset(requested, authorized []retrievalmodel.EntityRef) error {
	if len(requested) == 0 {
		return nil
	}
	allowed := make(map[string]struct{}, len(requested))
	for _, value := range requested {
		allowed[value.Key()] = struct{}{}
	}
	for _, value := range authorized {
		if _, ok := allowed[value.Key()]; !ok {
			return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "enumerate authorized lexical fallback", "authorization returned an entity outside the requested source universe", nil)
		}
	}
	return nil
}

func normalizeEntities(values []retrievalmodel.EntityRef) ([]retrievalmodel.EntityRef, error) {
	seen := make(map[string]retrievalmodel.EntityRef, len(values))
	for _, value := range values {
		value = value.Normalize()
		if err := value.Validate(); err != nil {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "acquire lexical read view", "eligible entity is invalid", err)
		}
		seen[value.Key()] = value
	}
	out := make([]retrievalmodel.EntityRef, 0, len(seen))
	for _, value := range seen {
		out = append(out, value)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key() < out[j].Key() })
	return out, nil
}

func acquisitionStateError(operation string, err error) error {
	switch {
	case errors.Is(err, lexicalserving.ErrExpired):
		return retrievalmodel.NewError(retrievalmodel.ReasonSnapshotExpired, operation, "requested lexical serving state has expired", err)
	case errors.Is(err, lexicalserving.ErrUnavailable), errors.Is(err, lexicalserving.ErrClosed):
		return retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, operation, "compatible lexical serving state is unavailable", err)
	case errors.Is(err, lexicalserving.ErrIncompatible):
		return retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, operation, "lexical serving state is incompatible", err)
	default:
		return err
	}
}

func normalizeReadViewError(err error) error {
	var limit *lexicalreadview.LimitError
	if errors.As(err, &limit) {
		switch limit.Limit {
		case lexicalreadview.LimitPendingRevisionSpan:
			return limitError(retrievalmodel.ReasonPendingRevisionSpanLimitExceeded, "acquire lexical read view", "pending lexical revision span exceeds the effective limit")
		case lexicalreadview.LimitQueryLocalLexicalDocuments:
			return limitError(retrievalmodel.ReasonLexicalCatchupDocumentLimitExceeded, "acquire lexical read view", "query-local lexical document count exceeds the effective limit")
		case lexicalreadview.LimitLexicalSourceBytes:
			return limitError(retrievalmodel.ReasonLexicalCatchupByteLimitExceeded, "acquire lexical read view", "lexical source bytes exceed the effective limit")
		case lexicalreadview.LimitLexicalFallbackDocuments:
			return limitError(retrievalmodel.ReasonLexicalFallbackDocumentLimitExceeded, "acquire lexical read view", "lexical fallback document count exceeds the effective limit")
		case lexicalreadview.LimitWorkingMemoryBytes:
			return limitError(retrievalmodel.ReasonCoverageMemoryLimitExceeded, "acquire lexical read view", "lexical coverage working memory exceeds the effective limit")
		}
	}
	switch {
	case errors.Is(err, lexicalreadview.ErrSnapshotExpired):
		return retrievalmodel.NewError(retrievalmodel.ReasonSnapshotExpired, "acquire lexical read view", "requested lexical snapshot has expired", err)
	case errors.Is(err, lexicalreadview.ErrSecurityPopulation):
		return retrievalmodel.NewError(retrievalmodel.ReasonSecurityPopulationUnsupported, "acquire lexical read view", "lexical security population is unsupported", err)
	case errors.Is(err, lexicalreadview.ErrAuthorizationChanged):
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "acquire lexical read view", "authorization changed during lexical acquisition", err)
	case errors.Is(err, lexicalreadview.ErrCoverageUnavailable):
		return retrievalmodel.NewError(retrievalmodel.ReasonIndexCoverageUnavailable, "acquire lexical read view", "requested lexical coverage is unavailable", err)
	case errors.Is(err, lexicalreadview.ErrIncompatible):
		return retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "acquire lexical read view", "lexical read-view state is incompatible", err)
	default:
		return err
	}
}

func limitError(reason retrievalmodel.Reason, operation, message string) error {
	return retrievalmodel.NewError(reason, operation, message, nil)
}

func canonicalUUID(value string) string {
	id, err := uuid.Parse(strings.TrimSpace(value))
	if err != nil || id == uuid.Nil {
		return ""
	}
	return id.String()
}

func validFingerprint(value string) bool {
	value = strings.TrimSpace(value)
	if len(value) != 64 {
		return false
	}
	for _, character := range value {
		if !strings.ContainsRune("0123456789abcdefABCDEF", character) {
			return false
		}
	}
	return true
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
