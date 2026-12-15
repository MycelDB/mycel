// Package orchestration coordinates non-serving Phase 7 lexical target builds
// from certified snapshots and committed journal replay.
package orchestration

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/encryption"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	"github.com/myceldb/mycel/internal/maintenance/scheduler"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalmerge "github.com/myceldb/mycel/internal/search/lexical/merge"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

var (
	ErrInvalidBuild         = errors.New("lexical target orchestration: invalid build")
	ErrSecurityIncompatible = errors.New("lexical target orchestration: incompatible security population")
	ErrHistoryIncompatible  = errors.New("lexical target orchestration: incompatible history")
)

type Snapshot struct {
	Revision                    uint64
	Certified                   bool
	SecurityPopulationVersionID string
	Documents                   []lexicaldocument.Document
}

type Change struct {
	Revision uint64
	Document *lexicaldocument.Document
	DeleteID string
}

type Source interface {
	CertifiedSnapshot(context.Context, indexmodel.IndexVersionID, uint64) (Snapshot, error)
	ReplayCommitted(context.Context, indexmodel.IndexVersionID, uint64, uint64, func(Change) error) error
}

type BuildRequest struct {
	Version                 indexmodel.Version
	SecurityPopulationClass indexmodel.SecurityPopulationClass
	Binding                 lexicaltarget.Binding
	SnapshotRevision        uint64
	TargetRevision          uint64
	ExpectedPredecessor     string
}

type BuildState string

const (
	BuildStateBuilding BuildState = "BUILDING"
	BuildStateReady    BuildState = "TARGET_READY_NON_SERVING"
	BuildStateFailed   BuildState = "FAILED"
)

type Status struct {
	IndexVersionID   string
	State            BuildState
	TargetRevision   uint64
	ManifestDigest   string
	GenerationDigest string
	DiagnosticCode   string
}

type Manager struct {
	dataRoot   string
	scheduler  *scheduler.Scheduler
	source     Source
	encryption *encryption.Service
	mu         sync.Mutex
	statuses   map[string]Status
}

type ManagerOptions struct {
	Encryption *encryption.Service
}

func NewManager(dataRoot string, maintenance *scheduler.Scheduler, source Source) (*Manager, error) {
	return NewManagerWithOptions(dataRoot, maintenance, source, ManagerOptions{})
}

func NewManagerWithOptions(dataRoot string, maintenance *scheduler.Scheduler, source Source, options ManagerOptions) (*Manager, error) {
	if dataRoot == "" || maintenance == nil || source == nil {
		return nil, ErrInvalidBuild
	}
	return &Manager{dataRoot: dataRoot, scheduler: maintenance, source: source, encryption: options.Encryption, statuses: make(map[string]Status)}, nil
}

func (m *Manager) Build(ctx context.Context, request BuildRequest) (Status, error) {
	if err := validateBuildRequest(request); err != nil {
		return Status{}, err
	}
	versionID := string(request.Version.ID)
	m.setStatus(Status{IndexVersionID: versionID, State: BuildStateBuilding, TargetRevision: request.TargetRevision})
	fail := func(code string, err error) (Status, error) {
		status := Status{IndexVersionID: versionID, State: BuildStateFailed, TargetRevision: request.TargetRevision, DiagnosticCode: code}
		m.setStatus(status)
		return status, err
	}
	permit, err := m.scheduler.Acquire(ctx, scheduler.Request{Class: scheduler.WorkIndexBuild, SpaceID: request.Version.SpaceID, DomainID: request.Version.DomainID, CPUUnits: 1, MemoryBytes: lexicaltarget.MaximumInMemorySegmentBytes, IOBytes: lexicaltarget.MaximumInMemorySegmentBytes})
	if err != nil {
		return fail("ADMISSION", err)
	}
	defer permit.Release()
	snapshot, err := m.source.CertifiedSnapshot(ctx, request.Version.ID, request.SnapshotRevision)
	if err != nil {
		return fail("SNAPSHOT", err)
	}
	if !snapshot.Certified || snapshot.Revision != request.SnapshotRevision || canonicalUUID(snapshot.SecurityPopulationVersionID) != string(request.Version.SecurityPopulation.SecurityPopulationVersionID) {
		return fail("SECURITY_POPULATION", ErrSecurityIncompatible)
	}
	documents := make(map[string]lexicaldocument.Document, len(snapshot.Documents))
	for _, document := range snapshot.Documents {
		if canonicalUUID(document.ID) == "" || document.SourceRevision > snapshot.Revision || canonicalUUID(document.DomainID) != request.Version.DomainID {
			return fail("SNAPSHOT_HISTORY", ErrHistoryIncompatible)
		}
		id := canonicalUUID(document.ID)
		if _, duplicate := documents[id]; duplicate {
			return fail("SNAPSHOT_HISTORY", ErrHistoryIncompatible)
		}
		documents[id] = document
	}
	lastRevision := snapshot.Revision
	err = m.source.ReplayCommitted(ctx, request.Version.ID, snapshot.Revision, request.TargetRevision, func(change Change) error {
		if change.Revision <= snapshot.Revision || change.Revision < lastRevision || change.Revision > request.TargetRevision {
			return ErrHistoryIncompatible
		}
		lastRevision = change.Revision
		switch {
		case change.Document != nil && change.DeleteID == "":
			document := *change.Document
			if document.SourceRevision != change.Revision || canonicalUUID(document.DomainID) != request.Version.DomainID || canonicalUUID(document.ID) == "" {
				return ErrHistoryIncompatible
			}
			documents[canonicalUUID(document.ID)] = document
		case change.Document == nil && canonicalUUID(change.DeleteID) != "":
			delete(documents, canonicalUUID(change.DeleteID))
		default:
			return ErrHistoryIncompatible
		}
		return nil
	})
	if err != nil {
		return fail("JOURNAL_REPLAY", err)
	}
	ordered := make([]lexicaldocument.Document, 0, len(documents))
	for _, document := range documents {
		ordered = append(ordered, document)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].ID < ordered[j].ID })
	store, err := lexicalmerge.OpenStoreWithOptions(ctx, m.dataRoot, versionID, request.Binding, lexicalmerge.StoreOptions{Encryption: m.encryption})
	if err != nil {
		return fail("RECOVERY", err)
	}
	generationID := uuid.NewSHA1(uuid.NameSpaceOID, []byte(versionID+fmt.Sprintf("/%d", request.TargetRevision))).String()
	if current, ok := store.Current(); ok && current.GenerationID == generationID && current.SourceRevision == request.TargetRevision {
		status := Status{IndexVersionID: versionID, State: BuildStateReady, TargetRevision: request.TargetRevision, ManifestDigest: current.Digest, GenerationDigest: current.ContentDigest}
		m.setStatus(status)
		return status, nil
	}
	segmentID := uuid.NewSHA1(uuid.NameSpaceURL, []byte(generationID+"/segment/0")).String()
	segment, statistics, err := store.PublishSegment(ctx, lexicaltarget.BuildInput{SegmentID: segmentID, IndexVersionID: versionID, Binding: request.Binding, Documents: ordered})
	if err != nil {
		return fail("SEGMENT_PUBLICATION", err)
	}
	manifest, err := store.Publish(ctx, lexicalmerge.Manifest{GenerationID: generationID, Segments: []lexicalmerge.SegmentReference{segment}, Statistics: statistics}, request.ExpectedPredecessor)
	if err != nil {
		_ = store.Reclaim()
		return fail("MANIFEST_PUBLICATION", err)
	}
	status := Status{IndexVersionID: versionID, State: BuildStateReady, TargetRevision: request.TargetRevision, ManifestDigest: manifest.Digest, GenerationDigest: manifest.ContentDigest}
	m.setStatus(status)
	return status, nil
}

func (m *Manager) Status(indexVersionID string) (Status, bool) {
	if m == nil {
		return Status{}, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	status, ok := m.statuses[canonicalUUID(indexVersionID)]
	return status, ok
}

func (m *Manager) setStatus(status Status) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.statuses[canonicalUUID(status.IndexVersionID)] = status
}

func validateBuildRequest(request BuildRequest) error {
	binding := request.Binding.Normalized()
	version := request.Version
	if version.Kind != indexmodel.KindLexical || version.LexicalConfiguration == nil || version.Lifecycle != indexmodel.VersionLifecyclePreparing && version.Lifecycle != indexmodel.VersionLifecycleActive || canonicalUUID(string(version.ID)) == "" || canonicalUUID(version.DomainID) == "" || canonicalUUID(version.SpaceID) == "" || request.SecurityPopulationClass != indexmodel.SecurityPopulationHomogeneous || request.SnapshotRevision == 0 || request.TargetRevision < request.SnapshotRevision {
		return ErrInvalidBuild
	}
	if err := binding.Validate(); err != nil {
		return err
	}
	if binding.IndexStructuralFingerprint != version.StructuralFingerprint || binding.DomainID != canonicalUUID(version.DomainID) || binding.SecurityPopulationID != canonicalUUID(string(version.SecurityPopulation.SecurityPopulationID)) || binding.SecurityPopulationVersionID != canonicalUUID(string(version.SecurityPopulation.SecurityPopulationVersionID)) || binding.MembershipPolicyFingerprint != version.SecurityPopulation.MembershipPolicyFingerprint || binding.SourceRevision != request.TargetRevision {
		return ErrSecurityIncompatible
	}
	return nil
}

func canonicalUUID(value string) string {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return ""
	}
	return id.String()
}
