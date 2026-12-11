package client

import (
	"testing"

	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	derivedservice "github.com/myceldb/mycel/internal/derived/service"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestDerivedWorkFilterIsOrderIndependentAndRejectsCurrent(t *testing.T) {
	first, firstDigest, err := derivedWorkFilter(&clientv1.ListDerivedDataWorkRequest{GenerationMode: []clientv1.DerivedDataGenerationMode{clientv1.DerivedDataGenerationMode_DERIVED_DATA_GENERATION_MODE_EXTERNAL, clientv1.DerivedDataGenerationMode_DERIVED_DATA_GENERATION_MODE_EITHER}, Freshness: []commonv1.Freshness{commonv1.Freshness_FRESHNESS_STALE, commonv1.Freshness_FRESHNESS_MISSING}})
	if err != nil || len(first.GenerationModes) != 2 || len(first.Freshness) != 2 {
		t.Fatalf("filter=%+v digest=%q err=%v", first, firstDigest, err)
	}
	_, secondDigest, err := derivedWorkFilter(&clientv1.ListDerivedDataWorkRequest{GenerationMode: []clientv1.DerivedDataGenerationMode{clientv1.DerivedDataGenerationMode_DERIVED_DATA_GENERATION_MODE_EITHER, clientv1.DerivedDataGenerationMode_DERIVED_DATA_GENERATION_MODE_EXTERNAL}, Freshness: []commonv1.Freshness{commonv1.Freshness_FRESHNESS_MISSING, commonv1.Freshness_FRESHNESS_STALE}})
	if err != nil || firstDigest != secondDigest {
		t.Fatalf("first=%q second=%q err=%v", firstDigest, secondDigest, err)
	}
	_, _, err = derivedWorkFilter(&clientv1.ListDerivedDataWorkRequest{Freshness: []commonv1.Freshness{commonv1.Freshness_FRESHNESS_CURRENT}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("current freshness error=%v", err)
	}
}

func TestDerivedSourceValueMappingPreservesStructuredAndOpaqueBytes(t *testing.T) {
	structured, err := derivedSourceValueToProto(derivedservice.SourceValue{Ref: derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: "f6401962-823b-48ac-aef6-12d32ccaa841", Kind: derivedmodel.DataKindPayload, DynamicPath: "text"}, Revision: derivedmodel.DomainRevision{ConsistencyDomainID: "26bc951c-30ef-457a-b74a-47b8dfa68d9d", Revision: 9}, Fingerprint: make([]byte, 32), Value: map[string]any{"text": "secret source"}})
	if err != nil || structured.GetStructuredValue() == nil || structured.GetMediaType() != "application/x-protobuf-value" {
		t.Fatalf("structured=%+v err=%v", structured, err)
	}
	binary, err := derivedSourceValueToProto(derivedservice.SourceValue{Ref: derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: "f6401962-823b-48ac-aef6-12d32ccaa841", Kind: derivedmodel.DataKindPayload, DynamicPath: "blob"}, Revision: derivedmodel.DomainRevision{ConsistencyDomainID: "26bc951c-30ef-457a-b74a-47b8dfa68d9d", Revision: 9}, Fingerprint: make([]byte, 32), Value: []byte{0, 1, 2}})
	if err != nil || len(binary.GetBytesValue()) != 3 || binary.GetBytesValue()[2] != 2 || binary.GetMediaType() != "application/octet-stream" {
		t.Fatalf("binary=%+v err=%v", binary, err)
	}
}
