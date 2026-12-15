package service

import (
	"context"
	"encoding/hex"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
)

type securityBinding struct{ value string }

func (s *securityBinding) CurrentDerivedSecurityBinding(context.Context, string, string) (string, error) {
	return s.value, nil
}

func workFixture() WorkEvidence {
	domainID := uuid.NewString()
	return WorkEvidence{
		SpaceID:                  uuid.NewString(),
		DomainID:                 domainID,
		Owner:                    embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString()},
		DefinitionVersionID:      definitionmodel.VersionID(uuid.NewString()),
		EmbeddingTypeID:          uuid.NewString(),
		EmbeddingTypeFingerprint: hex.EncodeToString(make([]byte, 32)),
		GenerationMode:           definitionmodel.GenerationExternal,
		Cardinality:              definitionmodel.SourceSingle,
		Required:                 true,
		Freshness:                derivedmodel.FreshnessStale,
		Sources:                  []derivedmodel.SourceSnapshot{{Ref: derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString(), Kind: derivedmodel.DataKindPayload, DynamicPath: "payload.text"}, Revision: derivedmodel.DomainRevision{ConsistencyDomainID: domainID, Revision: 8}, Fingerprint: []byte("opaque")}},
		CurrentEmbeddingSetID:    embeddingmodel.SetID(uuid.NewString()),
		NextGeneration:           3,
		ExpectedCount:            func() *uint64 { value := uint64(1); return &value }(),
		WorkRevision:             9,
		CreateTime:               time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC),
		UpdateTime:               time.Date(2026, 12, 9, 11, 0, 0, 0, time.UTC),
	}
}

func TestWorkAndSourceSnapshotEvidenceAreSecurityBound(t *testing.T) {
	binding := &securityBinding{value: "principal:7/session:2/space:4/domain:5"}
	manager, err := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), binding)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	manager.WithClock(func() time.Time { return now })
	work := workFixture()
	workEpoch, expireAt, err := manager.IssueWorkEpoch(context.Background(), work)
	if err != nil || workEpoch == "" || !expireAt.Equal(now.Add(2*time.Minute)) {
		t.Fatalf("work_epoch=%q expire=%v err=%v", workEpoch, expireAt, err)
	}
	parsed, _, err := manager.ParseWorkEpoch(context.Background(), workEpoch, work.SpaceID, work.DomainID)
	if err != nil || parsed.Owner != work.Owner || parsed.WorkRevision != work.WorkRevision || len(parsed.Sources) != 1 {
		t.Fatalf("parsed=%+v err=%v", parsed, err)
	}
	sourceToken, _, err := manager.IssueSourceSnapshotToken(context.Background(), workEpoch, work)
	if err != nil {
		t.Fatal(err)
	}
	fingerprintText, err := sourceFingerprint(work.Sources)
	if err != nil {
		t.Fatal(err)
	}
	fingerprint, _ := hex.DecodeString(fingerprintText)
	set := embeddingmodel.Set{SpaceID: work.SpaceID, DomainID: work.DomainID, Owner: work.Owner, DefinitionVersionID: work.DefinitionVersionID, EmbeddingTypeID: catalogmodel.EmbeddingTypeID(work.EmbeddingTypeID), EmbeddingTypeFingerprint: work.EmbeddingTypeFingerprint, Generation: work.NextGeneration, WorkEpochID: embeddingmodel.WorkEpochID(workEpoch), Sources: work.Sources, SourceFingerprint: fingerprint}
	if err := manager.ValidateSourceSnapshotToken(context.Background(), sourceToken, set); err != nil {
		t.Fatal(err)
	}
	binding.value = "principal:8/session:2/space:4/domain:5"
	if err := manager.ValidateSourceSnapshotToken(context.Background(), sourceToken, set); err == nil {
		t.Fatal("security revision change did not invalidate source evidence")
	}
}

func TestDerivedPaginationAndInvalidationCursorsAreFilterAndSecurityBound(t *testing.T) {
	binding := &securityBinding{value: "security-a"}
	manager, err := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), binding)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	manager.WithClock(func() time.Time { return now })
	page, err := manager.IssueWorkPageToken(context.Background(), "space", "domain", 12, "filter-a", "after")
	if err != nil {
		t.Fatal(err)
	}
	parsedPage, err := manager.ParseWorkPageToken(context.Background(), page, "space", "domain", "filter-a")
	if err != nil || parsedPage.Revision != 12 || parsedPage.AfterKey != "after" {
		t.Fatalf("page=%+v err=%v", parsedPage, err)
	}
	if _, err := manager.ParseWorkPageToken(context.Background(), page, "space", "domain", "filter-b"); err == nil {
		t.Fatal("page cursor accepted a changed filter")
	}
	cursor, expireAt, err := manager.IssueInvalidationCursor(context.Background(), "space", "domain", 14, "item", 3, "filter-a")
	if err != nil || !expireAt.Equal(now.Add(15*time.Minute)) {
		t.Fatalf("expire=%v err=%v", expireAt, err)
	}
	parsedCursor, err := manager.ParseInvalidationCursor(context.Background(), cursor, "space", "domain", "filter-a")
	if err != nil || parsedCursor.AfterRevision != 14 || parsedCursor.AfterKey != "item" || parsedCursor.Sequence != 3 {
		t.Fatalf("cursor=%+v err=%v", parsedCursor, err)
	}
	binding.value = "security-b"
	if _, err := manager.ParseInvalidationCursor(context.Background(), cursor, "space", "domain", "filter-a"); err == nil {
		t.Fatal("cursor survived a security revision change")
	}
}

func TestDerivedEvidenceExpiresAndRejectsTampering(t *testing.T) {
	binding := &securityBinding{value: "security"}
	manager, err := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), binding)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	manager.WithClock(func() time.Time { return now })
	work := workFixture()
	raw, _, err := manager.IssueWorkEpoch(context.Background(), work)
	if err != nil {
		t.Fatal(err)
	}
	tampered := raw[:len(raw)-1] + "x"
	if _, _, err := manager.ParseWorkEpoch(context.Background(), tampered, work.SpaceID, work.DomainID); err == nil {
		t.Fatal("tampered work evidence was accepted")
	}
	manager.WithClock(func() time.Time { return now.Add(3 * time.Minute) })
	if _, _, err := manager.ParseWorkEpoch(context.Background(), raw, work.SpaceID, work.DomainID); err == nil {
		t.Fatal("expired work evidence was accepted")
	}
}
