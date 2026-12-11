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
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
)

type derivedAuthority struct {
	nodes    []graphmodel.Node
	edges    []graphmodel.Edge
	schema   schemamodel.DomainSchema
	sets     []embeddingmodel.Set
	events   []graphchange.CommittedEvent
	revision uint64
}

func (a *derivedAuthority) EnsureLinearizableEmbeddingRead(context.Context, string) error { return nil }
func (a *derivedAuthority) DomainEmbeddingRevision(context.Context, string, string) (uint64, error) {
	return a.revision, nil
}
func (a *derivedAuthority) CommittedGraphEventsAfter(context.Context, string, string, uint64) ([]graphchange.CommittedEvent, error) {
	return a.events, nil
}
func (a *derivedAuthority) ReadDerivedDomainSnapshot(context.Context, string, string, uint64) ([]graphmodel.Node, []graphmodel.Edge, uint64, error) {
	return a.nodes, a.edges, a.revision, nil
}
func (a *derivedAuthority) ReadDomainSchemaAtTransaction(context.Context, string, graphmodel.DomainID, uint64) (schemamodel.DomainSchema, uint64, error) {
	return a.schema, a.revision, nil
}
func (a *derivedAuthority) ListEmbeddingSetsTransaction(context.Context, string, string, uint64) ([]embeddingmodel.Set, uint64, error) {
	return a.sets, a.revision, nil
}
func (a *derivedAuthority) EmbeddingSetSecurityVisible(context.Context, string, string, embeddingmodel.Set) (bool, error) {
	return true, nil
}

func TestListWorkAndFixedSourceSnapshot(t *testing.T) {
	spaceID := uuid.NewString()
	domain := uuid.New()
	nodeID := uuid.New()
	definitionID := definitionmodel.ID(uuid.NewString())
	versionID := definitionmodel.VersionID(uuid.NewString())
	binding := definitionmodel.FieldBinding{BindingID: uuid.NewString(), OutputName: "text", Source: definitionmodel.SourceSelector{ValueKind: definitionmodel.SourceDynamicPath, DynamicPath: "payload.text", Cardinality: definitionmodel.SourceSingle, Required: true}}
	version := definitionmodel.Version{ID: versionID, DefinitionID: definitionID, SpaceID: spaceID, DomainID: domain.String(), EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: hex.EncodeToString(make([]byte, 32)), GenerationMode: definitionmodel.GenerationExternal, FieldBindings: []definitionmodel.FieldBinding{binding}, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady, ClaimBindingState: catalogmodel.LocalClaimBound}
	parent := definitionmodel.Definition{ID: definitionID, SpaceID: spaceID, DomainID: domain.String(), ActiveVersionID: versionID, CreateTime: time.Now().UTC(), UpdateTime: time.Now().UTC()}
	ref := derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: nodeID.String(), Kind: derivedmodel.DataKindPayload, DynamicPath: "text"}
	node := graphmodel.Node{ID: nodeID, DomainID: graphmodel.DomainID(domain), Labels: []string{"Page"}, CanonicalFields: map[string]any{ref.Key(): "hello"}, DataRevisions: map[string]uint64{ref.Key(): 7}, EntityRevision: 7, CreatedAt: time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC), UpdatedAt: time.Date(2026, 12, 1, 2, 0, 0, 0, time.UTC)}
	authority := &derivedAuthority{nodes: []graphmodel.Node{node}, schema: schemamodel.DomainSchema{DomainID: graphmodel.DomainID(domain), Catalog: schemamodel.DomainCatalog{EmbeddingDefinitions: map[definitionmodel.ID]definitionmodel.Definition{definitionID: parent}, EmbeddingDefinitionVersions: map[definitionmodel.VersionID]definitionmodel.Version{versionID: version}}}, revision: 11}
	security := &securityBinding{value: "security"}
	tokens, err := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), security)
	if err != nil {
		t.Fatal(err)
	}
	tokens.WithClock(func() time.Time { return time.Date(2026, 12, 1, 3, 0, 0, 0, time.UTC) })
	module, err := NewModule(authority, tokens)
	if err != nil {
		t.Fatal(err)
	}
	work, err := module.ListWork(context.Background(), spaceID, domain.String(), 11, WorkFilter{})
	if err != nil || len(work) != 1 || work[0].Freshness != derivedmodel.FreshnessMissing || len(work[0].Sources) != 1 || work[0].Sources[0].Revision.Revision != 7 {
		t.Fatalf("work=%+v err=%v", work, err)
	}
	building := embeddingmodel.Set{ID: embeddingmodel.SetID(uuid.NewString()), SpaceID: spaceID, DomainID: domain.String(), Owner: work[0].Owner, DefinitionVersionID: versionID, EmbeddingTypeID: catalogmodel.EmbeddingTypeID(version.EmbeddingTypeID), EmbeddingTypeFingerprint: version.EmbeddingTypeFingerprint, Generation: 1, State: embeddingmodel.SetStateBuilding}
	authority.sets = []embeddingmodel.Set{building}
	withBuilding, err := module.ListWork(context.Background(), spaceID, domain.String(), 11, WorkFilter{})
	if err != nil || len(withBuilding) != 1 || withBuilding[0].NextGeneration != 2 {
		t.Fatalf("work with building generation=%+v err=%v", withBuilding, err)
	}
	authority.sets = nil
	workEpoch, _, err := module.IssueWorkEpoch(context.Background(), work[0])
	if err != nil {
		t.Fatal(err)
	}
	parsed, values, sourceToken, _, err := module.GetSourceSnapshot(context.Background(), workEpoch, spaceID, domain.String())
	if err != nil || parsed.WorkRevision != 11 || len(values) != 1 || values[0].Value != "hello" || len(sourceToken) == 0 {
		t.Fatalf("parsed=%+v values=%+v token=%d err=%v", parsed, values, len(sourceToken), err)
	}
	fingerprintText, _ := sourceFingerprint(work[0].Sources)
	fingerprint, _ := hex.DecodeString(fingerprintText)
	authority.sets = []embeddingmodel.Set{{ID: embeddingmodel.SetID(uuid.NewString()), SpaceID: spaceID, DomainID: domain.String(), Owner: work[0].Owner, DefinitionVersionID: versionID, EmbeddingTypeID: catalogmodel.EmbeddingTypeID(version.EmbeddingTypeID), EmbeddingTypeFingerprint: version.EmbeddingTypeFingerprint, Generation: 1, State: embeddingmodel.SetStatePublished, Sources: work[0].Sources, SourceFingerprint: fingerprint}}
	work, err = module.ListWork(context.Background(), spaceID, domain.String(), 11, WorkFilter{})
	if err != nil || len(work) != 0 {
		t.Fatalf("current work=%+v err=%v", work, err)
	}
	authority.nodes[0].CanonicalFields[ref.Key()] = "changed"
	authority.nodes[0].DataRevisions[ref.Key()] = 10
	work, err = module.ListWork(context.Background(), spaceID, domain.String(), 11, WorkFilter{})
	if err != nil || len(work) != 1 || work[0].Freshness != derivedmodel.FreshnessStale || work[0].CurrentEmbeddingSetID == "" || work[0].NextGeneration != 2 {
		t.Fatalf("stale work=%+v err=%v", work, err)
	}
}

func TestInvalidationsUseCommittedChangedDataRefs(t *testing.T) {
	spaceID := uuid.NewString()
	domain := uuid.New()
	nodeID := uuid.New()
	definitionID := definitionmodel.ID(uuid.NewString())
	versionID := definitionmodel.VersionID(uuid.NewString())
	ref := derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: nodeID.String(), Kind: derivedmodel.DataKindPayload, DynamicPath: "text"}
	valueFingerprint, _ := valueFingerprint("old")
	oldSource := derivedmodel.SourceSnapshot{Ref: ref, Revision: derivedmodel.DomainRevision{ConsistencyDomainID: domain.String(), Revision: 2}, Fingerprint: valueFingerprint}
	version := definitionmodel.Version{ID: versionID, DefinitionID: definitionID, SpaceID: spaceID, DomainID: domain.String(), EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: hex.EncodeToString(make([]byte, 32)), GenerationMode: definitionmodel.GenerationExternal, FieldBindings: []definitionmodel.FieldBinding{{BindingID: uuid.NewString(), Source: definitionmodel.SourceSelector{ValueKind: definitionmodel.SourceDynamicPath, DynamicPath: "payload.text", Cardinality: definitionmodel.SourceSingle, Required: true}}}, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady, ClaimBindingState: catalogmodel.LocalClaimBound}
	fingerprintText, _ := sourceFingerprint([]derivedmodel.SourceSnapshot{oldSource})
	setFingerprint, _ := hex.DecodeString(fingerprintText)
	authority := &derivedAuthority{nodes: []graphmodel.Node{{ID: nodeID, DomainID: graphmodel.DomainID(domain), CanonicalFields: map[string]any{ref.Key(): "new"}, DataRevisions: map[string]uint64{ref.Key(): 5}}}, schema: schemamodel.DomainSchema{DomainID: graphmodel.DomainID(domain), Catalog: schemamodel.DomainCatalog{EmbeddingDefinitions: map[definitionmodel.ID]definitionmodel.Definition{definitionID: {ID: definitionID, ActiveVersionID: versionID, SpaceID: spaceID, DomainID: domain.String(), CreateTime: time.Now(), UpdateTime: time.Now()}}, EmbeddingDefinitionVersions: map[definitionmodel.VersionID]definitionmodel.Version{versionID: version}}}, sets: []embeddingmodel.Set{{ID: embeddingmodel.SetID(uuid.NewString()), SpaceID: spaceID, DomainID: domain.String(), Owner: embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: nodeID.String()}, DefinitionVersionID: versionID, EmbeddingTypeID: catalogmodel.EmbeddingTypeID(version.EmbeddingTypeID), EmbeddingTypeFingerprint: version.EmbeddingTypeFingerprint, Generation: 1, State: embeddingmodel.SetStatePublished, Sources: []derivedmodel.SourceSnapshot{oldSource}, SourceFingerprint: setFingerprint}}, events: []graphchange.CommittedEvent{{Revision: 6, ChangedDataRefs: []derivedmodel.DataRef{ref}, CommittedAt: time.Now().UTC()}}, revision: 6}
	tokens, _ := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), &securityBinding{value: "security"})
	module, _ := NewModule(authority, tokens)
	invalidations, err := module.InvalidationsAfter(context.Background(), spaceID, domain.String(), 5, WorkFilter{})
	if err != nil || len(invalidations) != 1 || invalidations[0].Work.Freshness != derivedmodel.FreshnessStale || len(invalidations[0].ChangedSources) != 1 || invalidations[0].Reason != "SOURCE_CHANGED" {
		t.Fatalf("invalidations=%+v err=%v", invalidations, err)
	}
	authority.nodes = nil
	authority.events = []graphchange.CommittedEvent{{Revision: 6, ChangedDataRefs: []derivedmodel.DataRef{{EntityKind: derivedmodel.EntityKindNode, EntityID: nodeID.String(), Kind: derivedmodel.DataKindEntity}}, CommittedAt: time.Now().UTC()}}
	invalidations, err = module.InvalidationsAfter(context.Background(), spaceID, domain.String(), 5, WorkFilter{})
	if err != nil || len(invalidations) != 1 || invalidations[0].Work.Freshness != derivedmodel.FreshnessInvalid || invalidations[0].Reason != "OWNER_UNAVAILABLE" {
		t.Fatalf("owner invalidations=%+v err=%v", invalidations, err)
	}
}

func TestRequiredMissingSourceIsInvalidWork(t *testing.T) {
	spaceID := uuid.NewString()
	domain := uuid.New()
	nodeID := uuid.New()
	definitionID := definitionmodel.ID(uuid.NewString())
	versionID := definitionmodel.VersionID(uuid.NewString())
	version := definitionmodel.Version{ID: versionID, DefinitionID: definitionID, SpaceID: spaceID, DomainID: domain.String(), EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: hex.EncodeToString(make([]byte, 32)), GenerationMode: definitionmodel.GenerationExternal, FieldBindings: []definitionmodel.FieldBinding{{BindingID: uuid.NewString(), Source: definitionmodel.SourceSelector{ValueKind: definitionmodel.SourceDynamicPath, DynamicPath: "payload.missing", Cardinality: definitionmodel.SourceSingle, Required: true}}}, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady, ClaimBindingState: catalogmodel.LocalClaimBound}
	authority := &derivedAuthority{nodes: []graphmodel.Node{{ID: nodeID, DomainID: graphmodel.DomainID(domain), CanonicalFields: map[string]any{}, DataRevisions: map[string]uint64{}}}, schema: schemamodel.DomainSchema{DomainID: graphmodel.DomainID(domain), Catalog: schemamodel.DomainCatalog{EmbeddingDefinitions: map[definitionmodel.ID]definitionmodel.Definition{definitionID: {ID: definitionID, ActiveVersionID: versionID, SpaceID: spaceID, DomainID: domain.String(), CreateTime: time.Now(), UpdateTime: time.Now()}}, EmbeddingDefinitionVersions: map[definitionmodel.VersionID]definitionmodel.Version{versionID: version}}}, revision: 2}
	tokens, _ := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), &securityBinding{value: "security"})
	module, _ := NewModule(authority, tokens)
	work, err := module.ListWork(context.Background(), spaceID, domain.String(), 2, WorkFilter{})
	if err != nil || len(work) != 1 || work[0].Freshness != derivedmodel.FreshnessInvalid {
		t.Fatalf("work=%+v err=%v", work, err)
	}
}
