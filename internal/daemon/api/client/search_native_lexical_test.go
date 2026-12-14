package client

import (
	"context"
	"testing"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	graph "github.com/myceldb/mycel/internal/graph/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	hybridsearch "github.com/myceldb/mycel/internal/search/hybrid"
	lexicalcutover "github.com/myceldb/mycel/internal/search/lexical/cutover"
	lexicalexecution "github.com/myceldb/mycel/internal/search/lexical/execution"
	domainspace "github.com/myceldb/mycel/internal/space/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type nativeLegacyTestExecutor struct {
	expression *lexicalexecution.Expression
	rechecks   int
}

func (f *nativeLegacyTestExecutor) ExecuteLexical(_ context.Context, request retrievalservice.LexicalExecuteRequest) (retrievalservice.LexicalExecuteResult, error) {
	f.expression = request.Expression
	security := retrievalmodel.SecurityBinding{PrincipalID: request.PrincipalID, AuthSessionID: request.AuthSessionID, SpaceID: request.Scope.SpaceID, DomainID: request.Scope.DomainID, AuthorizationRevision: "authorization", SecurityPopulationID: indexmodel.SecurityPopulationID(uuid.NewString()), SecurityPopulationVersionID: indexmodel.SecurityPopulationVersionID(uuid.NewString()), MembershipPolicyFingerprint: "population", Class: indexmodel.SecurityPopulationHomogeneous}
	results := make([]retrievalmodel.SearchResult, 3)
	for index := range results {
		results[index] = retrievalmodel.SearchResult{Entity: retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: uuid.NewSHA1(uuid.NameSpaceURL, []byte{byte(index)}).String()}, Score: float64(3 - index), Rank: uint32(index + 1)}
	}
	result := retrievalmodel.ExecuteResult{
		Results:    results,
		Evidence:   retrievalmodel.ReadEvidence{RequestedRevision: 9, ServedRevision: 9, VisibleRevision: 9, AchievedPolicy: request.Policy, AccessPaths: []retrievalmodel.PathEvidence{{PathID: "lexical-native-exact", Kind: retrievalmodel.AccessPathLexical, IndexVersionID: indexmodel.IndexVersionID(uuid.NewSHA1(uuid.NameSpaceURL, []byte("version")).String()), SearchableRevision: 9, DurableRevision: 9, StatisticsRevision: 9}}},
		Statistics: retrievalmodel.ExecutionStatistics{CandidatesExamined: 3, PostingsDecoded: 3},
	}
	return retrievalservice.LexicalExecuteResult{Result: result, Security: security}, nil
}

func (f *nativeLegacyTestExecutor) RecheckSecurityBinding(context.Context, retrievalmodel.SecurityBinding) error {
	f.rechecks++
	return nil
}

func TestNativePromotionFailsClosedForLegacyHybridUntilTypedPlanner(t *testing.T) {
	controller := lexicalcutover.New()
	promoted, err := controller.Promote(lexicalcutover.Evidence{ExpectedRevision: 1, TargetReady: true, EquivalenceQualified: true, RollbackReady: true, QualificationDigest: "sha256:qualified", CompleteIndexVersionIDs: []string{"00000000-0000-4000-8000-000000000050"}})
	if err != nil {
		t.Fatal(err)
	}
	fixture := newSearchPaginationFixture(0)
	fixture.service.WithNativeLexicalCutover(nil, controller)
	_, err = fixture.service.Search(fixture.ctx, &clientv1.SearchRequest{
		SpaceId: fixture.spaceID.String(), DomainId: fixture.domainID.String(), Mode: clientv1.SearchMode_SEARCH_MODE_HYBRID,
		Lexical: &clientv1.LexicalSearchOptions{Query: stringPointer("graph")}, Semantic: &clientv1.SemanticSearchOptions{Query: stringPointer("graph")},
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("hybrid code=%s err=%v promoted=%+v", status.Code(err), err, promoted)
	}
	assertErrorInfoReason(t, err, string(retrievalmodel.ReasonIndexNotReady))
	_, err = fixture.service.GetLexicalIndexStatus(fixture.ctx, &clientv1.GetLexicalIndexStatusRequest{SpaceId: fixture.spaceID.String(), DomainId: fixture.domainID.String()})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("status code=%s err=%v", status.Code(err), err)
	}
	assertErrorInfoReason(t, err, string(retrievalmodel.ReasonIndexNotReady))
}

func TestNativeLegacyTranslationUsesTypedExecutionAndStablePagination(t *testing.T) {
	executor := &nativeLegacyTestExecutor{}
	service := &SearchService{nativeLexical: executor}
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	request := &clientv1.SearchRequest{SpaceId: spaceID.String(), DomainId: domainID.String(), PageSize: 2, Lexical: &clientv1.LexicalSearchOptions{Query: stringPointer(`Graph AND "Memory Storage"`)}}
	first, err := service.nativeLegacyLexicalSearch(context.Background(), principalUser{PrincipalID: "principal", AuthSessionID: "session"}, spaceID, domainID, effectiveLexicalSearchQuery(request), 2, hybridsearch.Filters{}, request)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.GetResults()) != 2 || first.GetNextPageToken() == "" || executor.rechecks != 1 {
		t.Fatalf("first page=%+v rechecks=%d", first, executor.rechecks)
	}
	if executor.expression == nil || executor.expression.Kind != lexicalexecution.ExpressionAnd || executor.expression.Children[0].Value != "Graph" || executor.expression.Children[1].Kind != lexicalexecution.ExpressionPhrase || executor.expression.Children[1].Value != "Memory Storage" {
		t.Fatalf("translated expression=%+v", executor.expression)
	}
	request.PageToken = first.GetNextPageToken()
	second, err := service.nativeLegacyLexicalSearch(context.Background(), principalUser{PrincipalID: "principal", AuthSessionID: "session"}, spaceID, domainID, effectiveLexicalSearchQuery(request), 2, hybridsearch.Filters{}, request)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.GetResults()) != 1 || second.GetNextPageToken() != "" || executor.rechecks != 2 {
		t.Fatalf("second page=%+v rechecks=%d", second, executor.rechecks)
	}
}

func stringPointer(value string) *string { return &value }
