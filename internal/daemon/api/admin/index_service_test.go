package admin

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type indexAPITestManager struct {
	indexCatalogManager
	values []indexmodel.Index
}

func (f indexAPITestManager) ListIndexes(context.Context, indexservice.Scope, bool, []indexmodel.Kind, uint64) ([]indexmodel.Index, uint64, error) {
	return append([]indexmodel.Index(nil), f.values...), 2, nil
}

type indexAPITestStore struct{ indexGenerationStore }

type capturingIndexAPITestManager struct {
	indexCatalogManager
	input indexservice.CreateVersionInput
}

func (m *capturingIndexAPITestManager) CreateVersion(_ context.Context, input indexservice.CreateVersionInput) (indexservice.CreateVersionResult, error) {
	m.input = input
	return indexservice.CreateVersionResult{}, nil
}

func TestIndexVersionProjectionPreservesResolvedHNSWConstruction(t *testing.T) {
	value := indexmodel.Version{VectorConfiguration: indexmodel.VectorConfiguration{
		PermittedAlgorithms: []indexmodel.Algorithm{indexmodel.AlgorithmFlat, indexmodel.AlgorithmHNSW},
		HNSW: &indexmodel.HNSWConstructionConfiguration{
			MaximumConnections: indexmodel.HNSWDefaultMaximumConnections,
			ConstructionEffort: indexmodel.HNSWDefaultConstructionEffort,
		},
	}}
	projected := indexVersionToProto(value).GetVectorConfiguration()
	if projected.GetHnsw() == nil || projected.GetHnsw().GetMaximumConnections() != indexmodel.HNSWDefaultMaximumConnections || projected.GetHnsw().GetConstructionEffort() != indexmodel.HNSWDefaultConstructionEffort {
		t.Fatalf("projected HNSW configuration = %+v", projected.GetHnsw())
	}
	if len(projected.GetPermittedAlgorithms()) != 2 || projected.GetPermittedAlgorithms()[0] != adminv1.IndexAlgorithm_INDEX_ALGORITHM_FLAT || projected.GetPermittedAlgorithms()[1] != adminv1.IndexAlgorithm_INDEX_ALGORITHM_HNSW {
		t.Fatalf("projected algorithms = %v", projected.GetPermittedAlgorithms())
	}
}

func TestAdminIndexMapsHNSWConstructionWithoutClientFingerprints(t *testing.T) {
	manager := &capturingIndexAPITestManager{}
	service, err := NewAdminIndexService(manager, indexAPITestStore{}, &maintenanceTestSpaces{}, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	maximumConnections, constructionEffort := uint32(24), uint32(300)
	_, err = service.CreateIndexVersion(maintenanceTestContext(), &adminv1.CreateIndexVersionRequest{
		Scope: maintenanceTestScope(), Partitioning: &adminv1.IndexPartitionDefinition{Mode: adminv1.IndexPartitionMode_INDEX_PARTITION_MODE_SINGLE, MissingValuePolicy: adminv1.MissingPartitionValuePolicy_MISSING_PARTITION_VALUE_POLICY_REJECT}, VectorConfiguration: &adminv1.VectorIndexConfiguration{
			EmbeddingTypeId: uuid.NewString(), PermittedAlgorithms: []adminv1.IndexAlgorithm{adminv1.IndexAlgorithm_INDEX_ALGORITHM_FLAT, adminv1.IndexAlgorithm_INDEX_ALGORITHM_HNSW},
			Hnsw: &adminv1.HnswConstructionConfiguration{MaximumConnections: &maximumConnections, ConstructionEffort: &constructionEffort},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(manager.input.PermittedAlgorithms) != 2 || manager.input.HNSW == nil || manager.input.HNSW.MaximumConnections != maximumConnections || manager.input.HNSW.ConstructionEffort != constructionEffort {
		t.Fatalf("mapped input = %+v", manager.input)
	}
}

func TestAdminIndexMapsLexicalConfigurationAndProjection(t *testing.T) {
	manager := &capturingIndexAPITestManager{}
	service, err := NewAdminIndexService(manager, indexAPITestStore{}, &maintenanceTestSpaces{}, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	fieldID := uuid.NewString()
	b := 0.25
	_, err = service.CreateIndexVersion(maintenanceTestContext(), &adminv1.CreateIndexVersionRequest{
		Scope: maintenanceTestScope(),
		Membership: &adminv1.IndexMembershipDefinition{LexicalProjections: []*adminv1.LexicalDocumentProjection{{
			ProjectionId: uuid.NewString(), EntityKind: commonv1.EntityKind_ENTITY_KIND_NODE,
			Fields: []*adminv1.LexicalFieldConfiguration{{LexicalFieldId: fieldID, SourceFieldId: uuid.NewString(), IndexAnalyzerVersionId: uuid.NewString(), SearchAnalyzerVersionId: uuid.NewString(), EmitPositions: true}},
		}}},
		Partitioning: &adminv1.IndexPartitionDefinition{Mode: adminv1.IndexPartitionMode_INDEX_PARTITION_MODE_SINGLE, MissingValuePolicy: adminv1.MissingPartitionValuePolicy_MISSING_PARTITION_VALUE_POLICY_REJECT},
		LexicalConfiguration: &adminv1.LexicalIndexConfiguration{DefaultRanking: &commonv1.LexicalRankingConfiguration{
			Algorithm: commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_BM25F,
			Fields:    []*commonv1.LexicalFieldRanking{{LexicalFieldId: fieldID, Weight: 2, B: &b}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if manager.input.LexicalConfiguration == nil || manager.input.LexicalConfiguration.DefaultRanking.Algorithm != indexmodel.LexicalRankingBM25F || len(manager.input.Membership.LexicalProjections) != 1 || manager.input.Membership.LexicalProjections[0].Fields[0].LexicalFieldID != fieldID {
		t.Fatalf("mapped lexical input = %+v", manager.input)
	}
	projected := indexVersionToProto(indexmodel.Version{Kind: indexmodel.KindLexical, Membership: manager.input.Membership, LexicalConfiguration: manager.input.LexicalConfiguration})
	if projected.GetVectorConfiguration() != nil || projected.GetLexicalConfiguration() == nil || projected.GetLexicalConfiguration().GetDefaultRanking().GetFields()[0].GetB() != b {
		t.Fatalf("projected lexical version = %+v", projected)
	}
}

func TestAdminIndexListUsesOpaqueRequestBoundPaginationAndExactCapability(t *testing.T) {
	now := time.Now().UTC()
	manager := indexAPITestManager{values: []indexmodel.Index{
		{ID: "index-1", Key: "first", Kind: indexmodel.KindVector, CreateTime: now, UpdateTime: now},
		{ID: "index-2", Key: "second", Kind: indexmodel.KindVector, CreateTime: now.Add(time.Second), UpdateTime: now.Add(time.Second)},
	}}
	spaces := &maintenanceTestSpaces{}
	service, err := NewAdminIndexService(manager, indexAPITestStore{}, spaces, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	response, err := service.ListIndexes(maintenanceTestContext(), &adminv1.ListIndexesRequest{Scope: maintenanceTestScope(), PageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.GetIndexes()) != 1 || response.GetNextPageToken() == "" {
		t.Fatalf("response=%+v", response)
	}
	if strings.Contains(response.GetNextPageToken(), "space-1") || strings.Contains(response.GetNextPageToken(), "index-2") || strings.HasPrefix(response.GetNextPageToken(), "{") {
		t.Fatalf("page token is not opaque: %q", response.GetNextPageToken())
	}
	_, err = service.ListIndexes(maintenanceTestContext(), &adminv1.ListIndexesRequest{Scope: maintenanceTestScope(), PageSize: 1, PageToken: response.GetNextPageToken(), Kind: []adminv1.IndexKind{adminv1.IndexKind_INDEX_KIND_VECTOR}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("cross-filter token code=%s err=%v", status.Code(err), err)
	}
	spaces.mu.Lock()
	defer spaces.mu.Unlock()
	for _, capability := range spaces.capabilities {
		if capability != "index.read" {
			t.Fatalf("capability=%q", capability)
		}
	}
}
