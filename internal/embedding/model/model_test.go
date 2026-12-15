package model

import (
	"testing"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
)

const (
	testSetID        = SetID("11111111-1111-4111-8111-111111111111")
	testDefinitionID = definitionmodel.VersionID("22222222-2222-4222-8222-222222222222")
	testTypeID       = catalogmodel.EmbeddingTypeID("33333333-3333-4333-8333-333333333333")
	testOwnerID      = "44444444-4444-4444-8444-444444444444"
)

func validSet() Set {
	return Set{
		ID:                       testSetID,
		SpaceID:                  "space-a",
		DomainID:                 "domain-a",
		Owner:                    Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: testOwnerID},
		DefinitionVersionID:      testDefinitionID,
		EmbeddingTypeID:          testTypeID,
		EmbeddingTypeFingerprint: "fingerprint",
		Generation:               1,
		State:                    SetStateBuilding,
		Origin:                   SetOriginCallerUpload,
	}
}

func TestSetValidateMetadataRequiresWorkEpochForWorkers(t *testing.T) {
	set := validSet()
	set.Origin = SetOriginMycelManaged
	if err := set.ValidateMetadata(); err == nil {
		t.Fatal("ValidateMetadata() error = nil, want missing work epoch")
	}
	set.WorkEpochID = "epoch-1"
	if err := set.ValidateMetadata(); err != nil {
		t.Fatalf("ValidateMetadata() error = %v", err)
	}
}

func TestValidateFinalizeAllowsCompletedEmptyMultipleSet(t *testing.T) {
	set := validSet()
	expected := uint64(0)
	set.ExpectedCount = &expected
	if err := ValidateFinalize(set, definitionmodel.SourceMultiple, nil); err != nil {
		t.Fatalf("ValidateFinalize() error = %v", err)
	}
}

func TestValidateFinalizeRejectsSingleCardinalityWithMultipleInstances(t *testing.T) {
	set := validSet()
	instances := []Instance{
		{ID: "55555555-5555-4555-8555-555555555555", SetID: set.ID, InstanceKey: "a"},
		{ID: "66666666-6666-4666-8666-666666666666", SetID: set.ID, InstanceKey: "b"},
	}
	if err := ValidateFinalize(set, definitionmodel.SourceSingle, instances); err == nil {
		t.Fatal("ValidateFinalize() error = nil, want cardinality rejection")
	}
}

func TestCanonicalBatchDigestIgnoresRequestOrderAndPreservesBytes(t *testing.T) {
	left := Instance{
		ID:              "55555555-5555-4555-8555-555555555555",
		SetID:           testSetID,
		InstanceKey:     "a",
		VectorFloat32LE: []byte{0, 0, 0, 0},
	}
	right := Instance{
		ID:              "66666666-6666-4666-8666-666666666666",
		SetID:           testSetID,
		InstanceKey:     "b",
		VectorFloat32LE: []byte{0, 0, 0, 128},
	}
	first, err := CanonicalBatchDigest(testSetID, []Instance{left, right})
	if err != nil {
		t.Fatalf("CanonicalBatchDigest() error = %v", err)
	}
	second, err := CanonicalBatchDigest(testSetID, []Instance{right, left})
	if err != nil {
		t.Fatalf("CanonicalBatchDigest() reordered error = %v", err)
	}
	if first != second {
		t.Fatal("canonical digest changed with request order")
	}
	right.VectorFloat32LE = []byte{0, 0, 0, 0}
	third, err := CanonicalBatchDigest(testSetID, []Instance{left, right})
	if err != nil {
		t.Fatalf("CanonicalBatchDigest() changed bytes error = %v", err)
	}
	if first == third {
		t.Fatal("canonical digest did not preserve signed-zero byte difference")
	}
}

func TestValidateStateTransition(t *testing.T) {
	for _, transition := range []struct {
		from SetState
		to   SetState
	}{
		{SetStateBuilding, SetStateReady},
		{SetStateBuilding, SetStateAborted},
		{SetStateReady, SetStatePublished},
		{SetStatePublished, SetStateSuperseded},
		{SetStateSuperseded, SetStateDeleted},
	} {
		if err := ValidateStateTransition(transition.from, transition.to); err != nil {
			t.Fatalf("ValidateStateTransition(%s, %s) error = %v", transition.from, transition.to, err)
		}
	}
	if err := ValidateStateTransition(SetStateBuilding, SetStatePublished); err == nil {
		t.Fatal("ValidateStateTransition(BUILDING, PUBLISHED) error = nil")
	}
}
