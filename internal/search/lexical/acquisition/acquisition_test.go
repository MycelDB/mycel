package acquisition

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalsecurity "github.com/myceldb/mycel/internal/retrieval/security"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalmerge "github.com/myceldb/mycel/internal/search/lexical/merge"
	lexicalranking "github.com/myceldb/mycel/internal/search/lexical/ranking"
	lexicalreadview "github.com/myceldb/mycel/internal/search/lexical/readview"
	lexicalserving "github.com/myceldb/mycel/internal/search/lexical/serving"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

const (
	acquisitionSpace      = "space-acquisition"
	acquisitionDomain     = "00000000-0000-4000-8000-000000000010"
	acquisitionIndex      = "00000000-0000-4000-8000-000000000050"
	acquisitionPopulation = "00000000-0000-4000-8000-000000000110"
	acquisitionPopVersion = "00000000-0000-4000-8000-000000000111"
	acquisitionProjection = "00000000-0000-4000-8000-000000000060"
	acquisitionField      = "00000000-0000-4000-8000-000000000070"
	acquisitionSource     = "00000000-0000-4000-8000-000000000071"
	acquisitionIndexAV    = "00000000-0000-4000-8000-000000000072"
	acquisitionSearchAV   = "00000000-0000-4000-8000-000000000073"
)

type recordingSecurity struct {
	base         *retrievalsecurity.StaticController
	mu           sync.Mutex
	events       []string
	sharedEvents *[]string
}

func (s *recordingSecurity) record(value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, value)
	if s.sharedEvents != nil {
		*s.sharedEvents = append(*s.sharedEvents, value)
	}
}

func (s *recordingSecurity) Capture(ctx context.Context, request retrievalsecurity.CaptureRequest) (retrievalmodel.SecurityBinding, error) {
	s.record("security.capture")
	return s.base.Capture(ctx, request)
}

func (s *recordingSecurity) AuthorizeEntities(ctx context.Context, binding retrievalmodel.SecurityBinding, request retrievalsecurity.EntityAuthorizationRequest) ([]retrievalmodel.EntityRef, error) {
	s.record("security.authorize")
	return s.base.AuthorizeEntities(ctx, binding, request)
}

func (s *recordingSecurity) Recheck(ctx context.Context, binding retrievalmodel.SecurityBinding) error {
	s.record("security.recheck")
	return s.base.Recheck(ctx, binding)
}

type fakeCertifier struct {
	certification PopulationCertification
	events        *[]string
}

func (f *fakeCertifier) Certify(context.Context, retrievalmodel.SecurityBinding, string) (PopulationCertification, error) {
	if f.events != nil {
		*f.events = append(*f.events, "population.certify")
	}
	return f.certification, nil
}

type fakeSource struct {
	mu             sync.Mutex
	current        uint64
	overlays       []SecurityOverlay
	overlayCalls   int
	catchup        Materialization
	fallback       Materialization
	catchupCalls   int
	fallbackCalls  int
	lastCatchup    CatchupRequest
	lastFallback   FallbackRequest
	events         *[]string
	onCatchup      func()
	onFallback     func()
	overlayReached chan struct{}
}

func (f *fakeSource) event(value string) {
	if f.events != nil {
		*f.events = append(*f.events, value)
	}
}

func (f *fakeSource) CurrentRevision(context.Context, retrievalsecurity.Scope) (uint64, error) {
	f.event("source.current")
	return f.current, nil
}

func (f *fakeSource) SecurityOverlay(context.Context, retrievalsecurity.Scope, string, retrievalmodel.SecurityBinding) (SecurityOverlay, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.event("source.overlay")
	if f.overlayReached != nil && f.overlayCalls == 0 {
		close(f.overlayReached)
	}
	index := f.overlayCalls
	f.overlayCalls++
	if len(f.overlays) == 0 {
		return SecurityOverlay{}, nil
	}
	if index >= len(f.overlays) {
		index = len(f.overlays) - 1
	}
	return f.overlays[index], nil
}

func (f *fakeSource) MaterializeCatchup(_ context.Context, request CatchupRequest) (Materialization, error) {
	f.mu.Lock()
	f.catchupCalls++
	f.lastCatchup = request
	callback := f.onCatchup
	value := f.catchup
	f.mu.Unlock()
	f.event("source.catchup")
	if callback != nil {
		callback()
	}
	return value, nil
}

func (f *fakeSource) MaterializeAuthorizedFallback(_ context.Context, request FallbackRequest) (Materialization, error) {
	f.mu.Lock()
	f.fallbackCalls++
	f.lastFallback = request
	callback := f.onFallback
	value := f.fallback
	f.mu.Unlock()
	f.event("source.fallback")
	if callback != nil {
		callback()
	}
	return value, nil
}

func TestSnapshotCompleteAcquisitionCombinesBaseDeltaCatchupAndSecurityOverlay(t *testing.T) {
	ctx := context.Background()
	binding := acquisitionSecurity(indexmodel.SecurityPopulationHomogeneous)
	alpha := acquisitionDocument("00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000091", 1, "common", "alpha")
	beta := acquisitionDocument("00000000-0000-4000-8000-000000000002", "00000000-0000-4000-8000-000000000092", 2, "common", "beta")
	gamma := acquisitionDocument("00000000-0000-4000-8000-000000000003", "00000000-0000-4000-8000-000000000093", 3, "common", "gamma")
	owner, store := acquisitionOwner(t, binding, 3, 2, []lexicaldocument.Document{alpha}, []lexicaldocument.Document{beta}, nil)
	defer owner.Close()
	defer store.Reclaim()
	baseSecurity, _ := retrievalsecurity.NewStaticController(binding, nil)
	events := []string{}
	security := &recordingSecurity{base: baseSecurity, sharedEvents: &events}
	certifier := &fakeCertifier{certification: acquisitionCertification(binding, true), events: &events}
	catchup := acquisitionSnapshot(t, acquisitionBinding(binding, 3), "catchup", gamma)
	source := &fakeSource{current: 3, overlays: []SecurityOverlay{{Revision: 8, InvalidatedDocumentIDs: []string{beta.ID}}}, catchup: Materialization{Snapshots: []lexicaltarget.Snapshot{catchup}, CompleteThrough: 3, SourceBytes: 128, WorkingMemoryBytes: 1024}, events: &events}
	acquirer, err := New(acquisitionIndex, owner, security, certifier, source)
	if err != nil {
		t.Fatal(err)
	}
	view, err := acquirer.Open(ctx, Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete}})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	response, err := view.Search(ctx, lexicalreadviewSearch("common"))
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Results) != 2 || response.Results[0].Document.DocumentID != alpha.ID || response.Results[1].Document.DocumentID != gamma.ID {
		t.Fatalf("snapshot-complete results = %+v", response.Results)
	}
	if response.Evidence.Revisions.BaseIndexed != 1 || response.Evidence.Revisions.Searchable != 2 || response.Evidence.Revisions.Visible != 3 || response.Evidence.Revisions.Statistics != 3 || response.Evidence.CoverageProof.QueryLocalDocuments != 1 {
		t.Fatalf("snapshot-complete evidence = %+v", response.Evidence)
	}
	if source.lastCatchup.Budget.MaximumQueryLocalLexicalDocuments != retrievalmodel.DefaultCoverageBudget().MaximumQueryLocalLexicalDocuments {
		t.Fatalf("catch-up budget = %+v", source.lastCatchup.Budget)
	}
	if len(events) < 4 || events[0] != "security.capture" || events[1] != "population.certify" || events[2] != "source.current" || events[3] != "source.overlay" {
		t.Fatalf("acquisition ordering = %v", events)
	}
	security.mu.Lock()
	securityEvents := append([]string(nil), security.events...)
	security.mu.Unlock()
	if len(securityEvents) == 0 || securityEvents[0] != "security.capture" {
		t.Fatalf("security ordering = %v", securityEvents)
	}
}

func TestIndexOnlyNeverMaterializesPendingContentAndAppliesOrdinarySuppression(t *testing.T) {
	binding := acquisitionSecurity(indexmodel.SecurityPopulationHomogeneous)
	document := acquisitionDocument("00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000091", 1, "obsolete")
	owner, store := acquisitionOwner(t, binding, 2, 1, []lexicaldocument.Document{document}, nil, lexicalmerge.DeletionOverlay{document.ID: 2})
	defer owner.Close()
	defer store.Reclaim()
	controller, _ := retrievalsecurity.NewStaticController(binding, nil)
	source := &fakeSource{current: 2, catchup: Materialization{Snapshots: []lexicaltarget.Snapshot{acquisitionSnapshot(t, acquisitionBinding(binding, 2), "pending", acquisitionDocument(document.ID, document.OwnerID, 2, "replacement"))}, CompleteThrough: 2}}
	acquirer, _ := New(acquisitionIndex, owner, controller, &fakeCertifier{certification: acquisitionCertification(binding, true)}, source)
	view, err := acquirer.Open(context.Background(), Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly}})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	response, err := view.Search(context.Background(), lexicalreadviewSearch("obsolete"))
	if err != nil || len(response.Results) != 0 || source.catchupCalls != 0 {
		t.Fatalf("INDEX_ONLY response=%+v catchupCalls=%d err=%v", response, source.catchupCalls, err)
	}
}

func TestSnapshotCompleteCatchupReplacementOverridesPendingSuppression(t *testing.T) {
	binding := acquisitionSecurity(indexmodel.SecurityPopulationHomogeneous)
	ownerID := "00000000-0000-4000-8000-000000000091"
	original := acquisitionDocument("unused", ownerID, 1, "obsolete")
	replacement := acquisitionDocument("unused", ownerID, 3, "replacement")
	owner, store := acquisitionOwner(t, binding, 3, 1, []lexicaldocument.Document{original}, nil, lexicalmerge.DeletionOverlay{original.ID: 3})
	defer owner.Close()
	defer store.Reclaim()
	controller, _ := retrievalsecurity.NewStaticController(binding, nil)
	catchup := acquisitionSnapshot(t, acquisitionBinding(binding, 3), "replacement", replacement)
	source := &fakeSource{current: 3, catchup: Materialization{Snapshots: []lexicaltarget.Snapshot{catchup}, CompleteThrough: 3}}
	acquirer, _ := New(acquisitionIndex, owner, controller, &fakeCertifier{certification: acquisitionCertification(binding, true)}, source)
	view, err := acquirer.Open(context.Background(), Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete}})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	response, err := view.Search(context.Background(), lexicalreadviewSearch("replacement"))
	if err != nil || len(response.Results) != 1 || response.Results[0].Document.DocumentID != replacement.ID {
		t.Fatalf("replacement response=%+v err=%v", response, err)
	}
	obsolete, err := view.Search(context.Background(), lexicalreadviewSearch("obsolete"))
	if err != nil || len(obsolete.Results) != 0 {
		t.Fatalf("obsolete response=%+v err=%v", obsolete, err)
	}
}

func TestWaitForIndexUsesPublicationNotificationAndTimeout(t *testing.T) {
	ctx := context.Background()
	binding := acquisitionSecurity(indexmodel.SecurityPopulationHomogeneous)
	alpha := acquisitionDocument("00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000091", 1, "alpha")
	owner, store := acquisitionOwner(t, binding, 2, 1, []lexicaldocument.Document{alpha}, nil, nil)
	defer owner.Close()
	defer store.Reclaim()
	controller, _ := retrievalsecurity.NewStaticController(binding, nil)
	overlayReached := make(chan struct{})
	source := &fakeSource{current: 2, overlayReached: overlayReached}
	acquirer, _ := New(acquisitionIndex, owner, controller, &fakeCertifier{certification: acquisitionCertification(binding, true)}, source)
	result := make(chan error, 1)
	go func() {
		view, err := acquirer.Open(ctx, Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageWaitForIndex, CoverageBudget: &retrievalmodel.CoverageBudget{MaximumWait: time.Second}}})
		if view != nil {
			_ = view.Close()
		}
		result <- err
	}()
	<-overlayReached
	generation, err := store.Pin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	beta := acquisitionSnapshot(t, acquisitionBinding(binding, 2), "wait-delta", acquisitionDocument("00000000-0000-4000-8000-000000000002", "00000000-0000-4000-8000-000000000092", 2, "beta"))
	if _, err := owner.Publish(ctx, lexicalserving.Publication{Generation: generation, SearchableDelta: []lexicaltarget.Snapshot{beta}, AnalyzerBindings: acquisitionAnalyzers(), Watermarks: lexicalserving.Watermarks{BaseIndexed: 1, Durable: 2, Searchable: 2, Visible: 2}, GraphVersion: acquisitionGraph(2)}); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatalf("WAIT_FOR_INDEX error = %v", err)
	}

	timeoutOwner, timeoutStore := acquisitionOwner(t, binding, 3, 1, []lexicaldocument.Document{alpha}, nil, nil)
	defer timeoutOwner.Close()
	defer timeoutStore.Reclaim()
	timeoutSource := &fakeSource{current: 3}
	timeoutAcquirer, _ := New(acquisitionIndex, timeoutOwner, controller, &fakeCertifier{certification: acquisitionCertification(binding, true)}, timeoutSource)
	_, err = timeoutAcquirer.Open(ctx, Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageWaitForIndex, CoverageBudget: &retrievalmodel.CoverageBudget{MaximumWait: time.Millisecond}}})
	assertReason(t, err, retrievalmodel.ReasonIndexWaitTimeout)
}

func TestMixedPopulationEnumeratesAuthorizationBeforeSourceAndSupportsEmptyFallback(t *testing.T) {
	ctx := context.Background()
	binding := acquisitionSecurity(indexmodel.SecurityPopulationMixed)
	owner, _ := lexicalserving.NewOwner(acquisitionIndex, acquisitionBinding(binding, 1), lexicalserving.Options{})
	defer owner.Close()
	allowed := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "00000000-0000-4000-8000-000000000091"}
	denied := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "00000000-0000-4000-8000-000000000092"}
	events := []string{}
	baseSecurity, _ := retrievalsecurity.NewStaticController(binding, []retrievalmodel.EntityRef{allowed})
	security := &recordingSecurity{base: baseSecurity, sharedEvents: &events}
	fallback := acquisitionSnapshot(t, acquisitionBinding(binding, 4), "mixed-fallback", acquisitionDocument("00000000-0000-4000-8000-000000000001", allowed.ID, 4, "authorized"))
	source := &fakeSource{current: 4, fallback: Materialization{Snapshots: []lexicaltarget.Snapshot{fallback}, CompleteThrough: 4, SourceBytes: 64}, events: &events}
	acquirer, _ := New(acquisitionIndex, owner, security, &fakeCertifier{certification: acquisitionCertification(binding, false), events: &events}, source)
	view, err := acquirer.Open(ctx, Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, EligibleEntities: []retrievalmodel.EntityRef{allowed, denied}, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete}})
	if err != nil {
		t.Fatal(err)
	}
	response, err := view.Search(ctx, lexicalreadviewSearch("authorized"))
	_ = view.Close()
	if err != nil || len(response.Results) != 1 || len(source.lastFallback.AuthorizedEntities) != 1 || source.lastFallback.AuthorizedEntities[0].ID != allowed.ID {
		t.Fatalf("authorized fallback response=%+v request=%+v err=%v", response, source.lastFallback, err)
	}
	authorizeAt, fallbackAt := -1, -1
	for index, event := range events {
		if event == "security.authorize" && authorizeAt < 0 {
			authorizeAt = index
		}
		if event == "source.fallback" && fallbackAt < 0 {
			fallbackAt = index
		}
	}
	if authorizeAt < 0 || fallbackAt < 0 || authorizeAt >= fallbackAt {
		t.Fatalf("authorized-first order = %v", events)
	}

	emptySecurityBase, _ := retrievalsecurity.NewStaticController(binding, nil)
	emptySecurity := &recordingSecurity{base: emptySecurityBase}
	empty := acquisitionSnapshot(t, acquisitionBinding(binding, 4), "empty-fallback")
	emptySource := &fakeSource{current: 4, fallback: Materialization{Snapshots: []lexicaltarget.Snapshot{empty}, CompleteThrough: 4}}
	emptyAcquirer, _ := New(acquisitionIndex, owner, emptySecurity, &fakeCertifier{certification: acquisitionCertification(binding, false)}, emptySource)
	emptyView, err := emptyAcquirer.Open(ctx, Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete}})
	if err != nil {
		t.Fatal(err)
	}
	emptyResponse, err := emptyView.Search(ctx, lexicalreadviewSearch("anything"))
	_ = emptyView.Close()
	if err != nil || len(emptyResponse.Results) != 0 {
		t.Fatalf("empty authorized fallback = %+v err=%v", emptyResponse, err)
	}
}

func TestMixedFallbackRejectsUnauthorizedMaterializationAndPartialPolicy(t *testing.T) {
	binding := acquisitionSecurity(indexmodel.SecurityPopulationFineGrained)
	owner, _ := lexicalserving.NewOwner(acquisitionIndex, acquisitionBinding(binding, 1), lexicalserving.Options{})
	defer owner.Close()
	allowed := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "00000000-0000-4000-8000-000000000091"}
	controller, _ := retrievalsecurity.NewStaticController(binding, []retrievalmodel.EntityRef{allowed})
	unauthorized := acquisitionSnapshot(t, acquisitionBinding(binding, 4), "unauthorized", acquisitionDocument("00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000099", 4, "secret"))
	source := &fakeSource{current: 4, fallback: Materialization{Snapshots: []lexicaltarget.Snapshot{unauthorized}, CompleteThrough: 4}}
	acquirer, _ := New(acquisitionIndex, owner, controller, &fakeCertifier{certification: acquisitionCertification(binding, false)}, source)
	_, err := acquirer.Open(context.Background(), Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete}})
	assertReason(t, err, retrievalmodel.ReasonAuthorizationChanged)
	_, err = acquirer.Open(context.Background(), Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, PartialResults: retrievalmodel.PartialResultsAllow}})
	assertReason(t, err, retrievalmodel.ReasonSecurityPopulationUnsupported)
}

func TestAuthorizedFallbackRejectsOmittedLogicalRepresentation(t *testing.T) {
	binding := acquisitionSecurity(indexmodel.SecurityPopulationMixed)
	owner, _ := lexicalserving.NewOwner(acquisitionIndex, acquisitionBinding(binding, 1), lexicalserving.Options{})
	defer owner.Close()
	first := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "00000000-0000-4000-8000-000000000091"}
	second := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "00000000-0000-4000-8000-000000000092"}
	controller, _ := retrievalsecurity.NewStaticController(binding, []retrievalmodel.EntityRef{first, second})
	partial := acquisitionSnapshot(t, acquisitionBinding(binding, 4), "partial-fallback", acquisitionDocument("unused", first.ID, 4, "first"))
	source := &fakeSource{current: 4, fallback: Materialization{Snapshots: []lexicaltarget.Snapshot{partial}, CompleteThrough: 4}}
	acquirer, _ := New(acquisitionIndex, owner, controller, &fakeCertifier{certification: acquisitionCertification(binding, false)}, source)
	_, err := acquirer.Open(context.Background(), Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete}})
	assertReason(t, err, retrievalmodel.ReasonMissingDerivedData)
}

func TestCurrentSecurityOverlayIsRecheckedDuringSearch(t *testing.T) {
	binding := acquisitionSecurity(indexmodel.SecurityPopulationHomogeneous)
	document := acquisitionDocument("unused", "00000000-0000-4000-8000-000000000091", 1, "secret")
	owner, store := acquisitionOwner(t, binding, 1, 1, []lexicaldocument.Document{document}, nil, nil)
	defer owner.Close()
	defer store.Reclaim()
	controller, _ := retrievalsecurity.NewStaticController(binding, nil)
	unchanged := SecurityOverlay{Revision: 7}
	changed := SecurityOverlay{Revision: 8, InvalidatedDocumentIDs: []string{document.ID}}
	source := &fakeSource{current: 1, overlays: []SecurityOverlay{unchanged, unchanged, unchanged, unchanged, changed}}
	acquirer, _ := New(acquisitionIndex, owner, controller, &fakeCertifier{certification: acquisitionCertification(binding, true)}, source)
	view, err := acquirer.Open(context.Background(), Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly}})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	_, err = view.Search(context.Background(), lexicalreadviewSearch("secret"))
	if !errors.Is(err, lexicalreadview.ErrAuthorizationChanged) {
		t.Fatalf("search error = %v", err)
	}
}

func TestAcquisitionReportsDistinctLimitsMissingRepresentationAndSecurityRace(t *testing.T) {
	binding := acquisitionSecurity(indexmodel.SecurityPopulationHomogeneous)
	alpha := acquisitionDocument("00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000091", 1, "alpha")
	owner, store := acquisitionOwner(t, binding, 3, 1, []lexicaldocument.Document{alpha}, nil, nil)
	defer owner.Close()
	defer store.Reclaim()
	baseSecurity, _ := retrievalsecurity.NewStaticController(binding, nil)
	controller := &recordingSecurity{base: baseSecurity}
	catchup := acquisitionSnapshot(t, acquisitionBinding(binding, 3), "limits", acquisitionDocument("00000000-0000-4000-8000-000000000003", "00000000-0000-4000-8000-000000000093", 3, "gamma"))
	baseSource := func() *fakeSource {
		return &fakeSource{current: 3, catchup: Materialization{Snapshots: []lexicaltarget.Snapshot{catchup}, CompleteThrough: 3, SourceBytes: 64, WorkingMemoryBytes: 64}}
	}
	cases := []struct {
		name   string
		reason retrievalmodel.Reason
		edit   func(*fakeSource, *retrievalmodel.CoverageBudget)
	}{
		{name: "pending span", reason: retrievalmodel.ReasonPendingRevisionSpanLimitExceeded, edit: func(_ *fakeSource, budget *retrievalmodel.CoverageBudget) { budget.MaximumPendingRevisionSpan = 1 }},
		{name: "catchup documents", reason: retrievalmodel.ReasonLexicalCatchupDocumentLimitExceeded, edit: func(_ *fakeSource, budget *retrievalmodel.CoverageBudget) {
			budget.MaximumQueryLocalLexicalDocuments = 1 /* two documents below */
		}},
		{name: "source bytes", reason: retrievalmodel.ReasonLexicalCatchupByteLimitExceeded, edit: func(source *fakeSource, budget *retrievalmodel.CoverageBudget) {
			source.catchup.SourceBytes = 65
			budget.MaximumLexicalSourceBytes = 64
		}},
		{name: "working memory", reason: retrievalmodel.ReasonCoverageMemoryLimitExceeded, edit: func(source *fakeSource, budget *retrievalmodel.CoverageBudget) {
			source.catchup.WorkingMemoryBytes = 65
			budget.MaximumWorkingMemoryBytes = 64
		}},
		{name: "missing representation", reason: retrievalmodel.ReasonMissingDerivedData, edit: func(source *fakeSource, _ *retrievalmodel.CoverageBudget) { source.catchup.MissingRepresentations = 1 }},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			source := baseSource()
			budget := retrievalmodel.DefaultCoverageBudget()
			if test.name == "catchup documents" {
				source.catchup.Snapshots = []lexicaltarget.Snapshot{acquisitionSnapshot(t, acquisitionBinding(binding, 3), "two-docs",
					acquisitionDocument("00000000-0000-4000-8000-000000000002", "00000000-0000-4000-8000-000000000092", 2, "beta"),
					acquisitionDocument("00000000-0000-4000-8000-000000000003", "00000000-0000-4000-8000-000000000093", 3, "gamma"))}
			}
			test.edit(source, &budget)
			acquirer, _ := New(acquisitionIndex, owner, controller, &fakeCertifier{certification: acquisitionCertification(binding, true)}, source)
			_, err := acquirer.Open(context.Background(), Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, CoverageBudget: &budget}})
			assertReason(t, err, test.reason)
		})
	}

	raceSource := baseSource()
	raceSource.overlays = []SecurityOverlay{{Revision: 1}, {Revision: 2}}
	raceAcquirer, _ := New(acquisitionIndex, owner, controller, &fakeCertifier{certification: acquisitionCertification(binding, true)}, raceSource)
	_, err := raceAcquirer.Open(context.Background(), Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete}})
	assertReason(t, err, retrievalmodel.ReasonAuthorizationChanged)
}

func TestAuthorizationAndPopulationCertificationChangesFailClosed(t *testing.T) {
	binding := acquisitionSecurity(indexmodel.SecurityPopulationHomogeneous)
	alpha := acquisitionDocument("00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000091", 1, "alpha")
	owner, store := acquisitionOwner(t, binding, 2, 1, []lexicaldocument.Document{alpha}, nil, nil)
	defer owner.Close()
	defer store.Reclaim()
	baseSecurity, _ := retrievalsecurity.NewStaticController(binding, nil)
	controller := &recordingSecurity{base: baseSecurity}
	catchup := acquisitionSnapshot(t, acquisitionBinding(binding, 2), "authorization-race", acquisitionDocument("00000000-0000-4000-8000-000000000002", "00000000-0000-4000-8000-000000000092", 2, "beta"))
	source := &fakeSource{current: 2, catchup: Materialization{Snapshots: []lexicaltarget.Snapshot{catchup}, CompleteThrough: 2}, onCatchup: func() { baseSecurity.SetAuthorizationRevision("changed") }}
	acquirer, _ := New(acquisitionIndex, owner, controller, &fakeCertifier{certification: acquisitionCertification(binding, true)}, source)
	_, err := acquirer.Open(context.Background(), Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete}})
	assertReason(t, err, retrievalmodel.ReasonAuthorizationChanged)

	freshSecurity, _ := retrievalsecurity.NewStaticController(binding, nil)
	unusedSource := &fakeSource{current: 2}
	uncertified := acquisitionCertification(binding, false)
	uncertifiedAcquirer, _ := New(acquisitionIndex, owner, freshSecurity, &fakeCertifier{certification: uncertified}, unusedSource)
	_, err = uncertifiedAcquirer.Open(context.Background(), Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID})
	assertReason(t, err, retrievalmodel.ReasonSecurityPopulationUnsupported)
	if unusedSource.overlayCalls != 0 {
		t.Fatalf("uncertified population opened source state: overlayCalls=%d", unusedSource.overlayCalls)
	}
}

func TestAuthorizedFallbackReportsPopulationDocumentByteAndMemoryLimits(t *testing.T) {
	binding := acquisitionSecurity(indexmodel.SecurityPopulationMixed)
	owner, _ := lexicalserving.NewOwner(acquisitionIndex, acquisitionBinding(binding, 1), lexicalserving.Options{})
	defer owner.Close()
	first := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "00000000-0000-4000-8000-000000000091"}
	second := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "00000000-0000-4000-8000-000000000092"}
	controller, _ := retrievalsecurity.NewStaticController(binding, []retrievalmodel.EntityRef{first, second})
	twoDocuments := acquisitionSnapshot(t, acquisitionBinding(binding, 4), "fallback-limits",
		acquisitionDocument("00000000-0000-4000-8000-000000000001", first.ID, 4, "first"),
		acquisitionDocument("00000000-0000-4000-8000-000000000002", second.ID, 4, "second"))
	cases := []struct {
		name   string
		reason retrievalmodel.Reason
		budget func() retrievalmodel.CoverageBudget
		source Materialization
	}{
		{name: "population", reason: retrievalmodel.ReasonAuthorizedFallbackPopulationLimitExceeded, budget: func() retrievalmodel.CoverageBudget {
			value := retrievalmodel.DefaultCoverageBudget()
			value.MaximumFullFallbackPopulation = 1
			return value
		}, source: Materialization{Snapshots: []lexicaltarget.Snapshot{twoDocuments}, CompleteThrough: 4}},
		{name: "documents", reason: retrievalmodel.ReasonLexicalFallbackDocumentLimitExceeded, budget: func() retrievalmodel.CoverageBudget {
			value := retrievalmodel.DefaultCoverageBudget()
			value.MaximumLexicalFallbackDocuments = 1
			return value
		}, source: Materialization{Snapshots: []lexicaltarget.Snapshot{twoDocuments}, CompleteThrough: 4}},
		{name: "bytes", reason: retrievalmodel.ReasonLexicalCatchupByteLimitExceeded, budget: func() retrievalmodel.CoverageBudget {
			value := retrievalmodel.DefaultCoverageBudget()
			value.MaximumLexicalSourceBytes = 64
			return value
		}, source: Materialization{Snapshots: []lexicaltarget.Snapshot{twoDocuments}, CompleteThrough: 4, SourceBytes: 65}},
		{name: "memory", reason: retrievalmodel.ReasonCoverageMemoryLimitExceeded, budget: func() retrievalmodel.CoverageBudget {
			value := retrievalmodel.DefaultCoverageBudget()
			value.MaximumWorkingMemoryBytes = 64
			return value
		}, source: Materialization{Snapshots: []lexicaltarget.Snapshot{twoDocuments}, CompleteThrough: 4, WorkingMemoryBytes: 65}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			source := &fakeSource{current: 4, fallback: test.source}
			acquirer, _ := New(acquisitionIndex, owner, controller, &fakeCertifier{certification: acquisitionCertification(binding, false)}, source)
			budget := test.budget()
			_, err := acquirer.Open(context.Background(), Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, CoverageBudget: &budget}})
			assertReason(t, err, test.reason)
		})
	}
}

func TestAcquirerCoverageCeilingHonorsHardAndDaemonLimits(t *testing.T) {
	binding := acquisitionSecurity(indexmodel.SecurityPopulationHomogeneous)
	owner, _ := lexicalserving.NewOwner(acquisitionIndex, acquisitionBinding(binding, 1), lexicalserving.Options{})
	defer owner.Close()
	controller, _ := retrievalsecurity.NewStaticController(binding, nil)
	certifier := &fakeCertifier{certification: acquisitionCertification(binding, true)}
	source := &fakeSource{current: 1}
	hard := retrievalmodel.HardCoverageBudget()
	if _, err := NewWithOptions(acquisitionIndex, owner, controller, certifier, source, Options{CoverageCeiling: &hard}); err != nil {
		t.Fatalf("hard ceiling rejected: %v", err)
	}
	overHard := hard
	overHard.MaximumLexicalFallbackDocuments++
	if _, err := NewWithOptions(acquisitionIndex, owner, controller, certifier, source, Options{CoverageCeiling: &overHard}); err == nil {
		t.Fatal("expected over-hard daemon ceiling rejection")
	}
	ceiling := retrievalmodel.DefaultCoverageBudget()
	ceiling.MaximumLexicalSourceBytes = 64
	acquirer, err := NewWithOptions(acquisitionIndex, owner, controller, certifier, source, Options{CoverageCeiling: &ceiling})
	if err != nil {
		t.Fatal(err)
	}
	requested := retrievalmodel.DefaultCoverageBudget()
	requested.MaximumLexicalSourceBytes = 65
	_, err = acquirer.Open(context.Background(), Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, Policy: retrievalmodel.RetrievalPolicy{CoverageBudget: &requested}})
	assertReason(t, err, retrievalmodel.ReasonInvalidArgument)
}

func TestHistoricalExpiryMapsToSnapshotExpired(t *testing.T) {
	binding := acquisitionSecurity(indexmodel.SecurityPopulationHomogeneous)
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	root := t.TempDir()
	store, firstPin, _ := acquisitionGeneration(t, root, acquisitionBinding(binding, 1), []lexicaldocument.Document{acquisitionDocument("00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000091", 1, "alpha")})
	owner, _ := lexicalserving.NewOwner(acquisitionIndex, acquisitionBinding(binding, 1), lexicalserving.Options{HistoricalWindow: time.Minute, Now: func() time.Time { return now }})
	if _, err := owner.Publish(context.Background(), lexicalserving.Publication{Generation: firstPin, AnalyzerBindings: acquisitionAnalyzers(), Watermarks: lexicalserving.Watermarks{BaseIndexed: 1, Durable: 1, Searchable: 1, Visible: 1}, GraphVersion: acquisitionGraph(1)}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	secondPin, _ := store.Pin(context.Background())
	if _, err := owner.Publish(context.Background(), lexicalserving.Publication{Generation: secondPin, AnalyzerBindings: acquisitionAnalyzers(), Watermarks: lexicalserving.Watermarks{BaseIndexed: 1, Durable: 2, Searchable: 2, Visible: 2}, GraphVersion: acquisitionGraph(2)}); err != nil {
		t.Fatal(err)
	}
	controller, _ := retrievalsecurity.NewStaticController(binding, nil)
	source := &fakeSource{current: 2}
	acquirer, _ := New(acquisitionIndex, owner, controller, &fakeCertifier{certification: acquisitionCertification(binding, true)}, source)
	_, err := acquirer.Open(context.Background(), Request{Scope: acquisitionScope(), PrincipalID: binding.PrincipalID, AuthSessionID: binding.AuthSessionID, RequestedRevision: 1, Policy: retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly}})
	assertReason(t, err, retrievalmodel.ReasonSnapshotExpired)
	_ = owner.Close()
	_ = store.Reclaim()
}

func acquisitionOwner(t *testing.T, security retrievalmodel.SecurityBinding, visible, searchable uint64, baseDocuments, deltaDocuments []lexicaldocument.Document, suppressions lexicalmerge.DeletionOverlay) (*lexicalserving.Owner, *lexicalmerge.Store) {
	t.Helper()
	root := t.TempDir()
	store, generation, _ := acquisitionGeneration(t, root, acquisitionBinding(security, 1), baseDocuments)
	owner, err := lexicalserving.NewOwner(acquisitionIndex, acquisitionBinding(security, 1), lexicalserving.Options{})
	if err != nil {
		t.Fatal(err)
	}
	var delta []lexicaltarget.Snapshot
	if len(deltaDocuments) != 0 {
		delta = []lexicaltarget.Snapshot{acquisitionSnapshot(t, acquisitionBinding(security, searchable), "owner-delta", deltaDocuments...)}
	}
	publication := lexicalserving.Publication{Generation: generation, SearchableDelta: delta, OrdinarySuppressions: suppressions, AnalyzerBindings: acquisitionAnalyzers(), Watermarks: lexicalserving.Watermarks{BaseIndexed: 1, Durable: searchable, Searchable: searchable, Visible: visible}, GraphVersion: acquisitionGraph(visible)}
	if visible > searchable {
		publication.VisibleSuppressionCompleteThrough = visible
	}
	if _, err := owner.Publish(context.Background(), publication); err != nil {
		t.Fatal(err)
	}
	return owner, store
}

func acquisitionGeneration(t *testing.T, root string, binding lexicaltarget.Binding, documents []lexicaldocument.Document) (*lexicalmerge.Store, *lexicalmerge.PinnedGeneration, lexicalmerge.Manifest) {
	t.Helper()
	store, err := lexicalmerge.OpenStore(context.Background(), root, acquisitionIndex, binding)
	if err != nil {
		t.Fatal(err)
	}
	segment, statistics, err := store.PublishSegment(context.Background(), lexicaltarget.BuildInput{SegmentID: uuid.NewSHA1(uuid.NameSpaceURL, []byte(root)).String(), IndexVersionID: acquisitionIndex, Binding: binding, Documents: documents})
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := store.Publish(context.Background(), lexicalmerge.Manifest{GenerationID: uuid.NewSHA1(uuid.NameSpaceOID, []byte(root)).String(), Segments: []lexicalmerge.SegmentReference{segment}, Statistics: statistics}, "")
	if err != nil {
		t.Fatal(err)
	}
	pin, err := store.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return store, pin, manifest
}

func acquisitionSnapshot(t *testing.T, binding lexicaltarget.Binding, seed string, documents ...lexicaldocument.Document) lexicaltarget.Snapshot {
	t.Helper()
	segmentID := uuid.NewSHA1(uuid.NameSpaceURL, []byte("acquisition-"+seed)).String()
	payload, metadata, err := lexicaltarget.BuildBytes(context.Background(), lexicaltarget.BuildInput{SegmentID: segmentID, IndexVersionID: acquisitionIndex, Binding: binding, Documents: documents})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := lexicaltarget.OpenBytes(payload, lexicaltarget.OpenOptions{ExpectedSegmentID: segmentID, ExpectedIndexVersionID: acquisitionIndex, ExpectedSHA256: metadata.SHA256, ExpectedBinding: &binding})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := reader.Snapshot()
	_ = reader.Close()
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func acquisitionDocument(_ string, ownerID string, revision uint64, terms ...string) lexicaldocument.Document {
	documentID, err := lexicaldocument.LogicalDocumentID(acquisitionProjection, derivedmodel.EntityKindNode, ownerID)
	if err != nil {
		panic(err)
	}
	tokens := make([]lexicalanalyzer.PipelineToken, len(terms))
	for index, term := range terms {
		tokens[index] = lexicalanalyzer.PipelineToken{Term: term, Position: uint32(index), PositionIncrement: 1, StartByte: uint32(index * 8), EndByte: uint32(index*8 + len(term))}
	}
	return lexicaldocument.Document{ID: documentID, ProjectionID: acquisitionProjection, OwnerKind: derivedmodel.EntityKindNode, OwnerID: ownerID, DomainID: acquisitionDomain, SourceRevision: revision, Fields: []lexicaldocument.Field{{LexicalFieldID: acquisitionField, SourceFieldID: acquisitionSource, IndexAnalyzerVersionID: acquisitionIndexAV, SearchAnalyzerVersionID: acquisitionSearchAV, IndexAnalyzerCompatibilityFingerprint: acquisitionDigest("index-analyzer"), SearchAnalyzerCompatibilityFingerprint: acquisitionDigest("search-analyzer"), EmitPositions: true, EmitOffsets: true, Length: uint32(len(tokens)), Values: []lexicaldocument.AnalyzedValue{{Ordinal: 0, SourceRevision: revision, Tokens: tokens}}}}}
}

func acquisitionSecurity(class indexmodel.SecurityPopulationClass) retrievalmodel.SecurityBinding {
	return retrievalmodel.SecurityBinding{PrincipalID: "principal-acquisition", AuthSessionID: "session-acquisition", SpaceID: acquisitionSpace, DomainID: acquisitionDomain, AuthorizationRevision: acquisitionDigest("authorization"), SecurityPopulationID: acquisitionPopulation, SecurityPopulationVersionID: acquisitionPopVersion, MembershipPolicyFingerprint: acquisitionDigest("population"), Class: class}
}

func acquisitionBinding(security retrievalmodel.SecurityBinding, revision uint64) lexicaltarget.Binding {
	return lexicaltarget.Binding{IndexStructuralFingerprint: acquisitionDigest("index"), DocumentPlanFingerprint: acquisitionDigest("plan"), DomainID: acquisitionDomain, SecurityPopulationID: string(security.SecurityPopulationID), SecurityPopulationVersionID: string(security.SecurityPopulationVersionID), MembershipPolicyFingerprint: security.MembershipPolicyFingerprint, SourceRevision: revision}
}

func acquisitionCertification(security retrievalmodel.SecurityBinding, shared bool) PopulationCertification {
	binding := acquisitionBinding(security, 1)
	return PopulationCertification{IndexVersionID: acquisitionIndex, IndexStructuralFingerprint: binding.IndexStructuralFingerprint, DocumentPlanFingerprint: binding.DocumentPlanFingerprint, DomainID: binding.DomainID, SecurityPopulationID: binding.SecurityPopulationID, SecurityPopulationVersionID: binding.SecurityPopulationVersionID, MembershipPolicyFingerprint: binding.MembershipPolicyFingerprint, Class: security.Class, SharedStatisticsCertified: shared, Projections: []ProjectionBinding{{ProjectionID: acquisitionProjection, EntityKind: derivedmodel.EntityKindNode}}, AnalyzerBindings: readViewAnalyzerBindings(acquisitionAnalyzers())}
}

func acquisitionAnalyzers() []lexicalserving.AnalyzerBinding {
	return []lexicalserving.AnalyzerBinding{{LexicalFieldID: acquisitionField, SourceFieldID: acquisitionSource, IndexAnalyzerVersionID: acquisitionIndexAV, SearchAnalyzerVersionID: acquisitionSearchAV, IndexAnalyzerCompatibilityFingerprint: acquisitionDigest("index-analyzer"), SearchAnalyzerCompatibilityFingerprint: acquisitionDigest("search-analyzer"), EmitPositions: true, EmitOffsets: true}}
}

func acquisitionGraph(revision uint64) lexicalserving.GraphVersion {
	return lexicalserving.GraphVersion{Revision: revision, Digest: acquisitionDigest(fmt.Sprintf("graph-%d", revision)), Release: func() error { return nil }}
}

func acquisitionScope() retrievalsecurity.Scope {
	return retrievalsecurity.Scope{SpaceID: acquisitionSpace, DomainID: acquisitionDomain}
}

func lexicalreadviewSearch(term string) lexicalreadview.SearchRequest {
	return lexicalreadview.SearchRequest{Expression: lexicalranking.Term(term), Limit: 100}
}

func acquisitionDigest(seed string) string {
	digest := sha256.Sum256([]byte(seed))
	return fmt.Sprintf("%x", digest[:])
}

func assertReason(t *testing.T, err error, expected retrievalmodel.Reason) {
	t.Helper()
	var typed *retrievalmodel.Error
	if !errors.As(err, &typed) || typed.Reason != expected {
		t.Fatalf("error = %v, want reason %s", err, expected)
	}
}
