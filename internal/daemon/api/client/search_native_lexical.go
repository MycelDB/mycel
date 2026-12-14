package client

import (
	"context"
	"fmt"
	"strings"

	structured "github.com/myceldb/mycel/internal/daemon/api/structured"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	graph "github.com/myceldb/mycel/internal/graph/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	hybridsearch "github.com/myceldb/mycel/internal/search/hybrid"
	lexicalexecution "github.com/myceldb/mycel/internal/search/lexical/execution"
	lexicalparser "github.com/myceldb/mycel/internal/search/lexical/parser"
	lexicalquery "github.com/myceldb/mycel/internal/search/lexical/query"
	lexicalservice "github.com/myceldb/mycel/internal/search/lexical/service"
	domainspace "github.com/myceldb/mycel/internal/space/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type nativeLegacyLexicalExecutor interface {
	ExecuteLexical(context.Context, retrievalservice.LexicalExecuteRequest) (retrievalservice.LexicalExecuteResult, error)
	RecheckSecurityBinding(context.Context, retrievalmodel.SecurityBinding) error
}

func (s *SearchService) nativeLegacyLexicalSearch(ctx context.Context, principal principalUser, spaceID domainspace.SpaceID, domainID graph.DomainID, query string, pageSize int, filters hybridsearch.Filters, req *clientv1.SearchRequest) (*clientv1.SearchResponse, error) {
	if len(filters.NodeLabels) != 0 || len(filters.Properties) != 0 {
		return nil, status.Error(codes.FailedPrecondition, "native lexical cutover does not translate label or property filters; use typed retrieval with an eligible entity universe")
	}
	source, err := lexicalparser.ParseSource(query)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	expression, err := legacySourceExpression(source)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	offset := 0
	var cursor *searchPageCursor
	if token := strings.TrimSpace(req.GetPageToken()); token != "" {
		decoded, err := decodeSearchPageCursor(token)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		offset = decoded.Offset
		cursor = &decoded
	}
	limit := offset + pageSize + 1
	if limit <= 0 || limit > 100_000 {
		return nil, status.Error(codes.ResourceExhausted, "native lexical pagination exceeds the bounded retrieval limit")
	}
	eligible := make([]retrievalmodel.EntityRef, 0, len(filters.NodeIDs))
	for _, nodeID := range filters.NodeIDs {
		eligible = append(eligible, retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: nodeID})
	}
	policy := retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact, PartialResults: retrievalmodel.PartialResultsDisallow}
	if req.GetAllowStale() {
		policy.Coverage = retrievalmodel.CoverageIndexOnly
	}
	executed, err := s.nativeLexical.ExecuteLexical(ctx, retrievalservice.LexicalExecuteRequest{
		Scope: retrievalScope(spaceID, domainID), PrincipalID: principal.PrincipalID, AuthSessionID: principal.AuthSessionID,
		Expression: expression, Ranking: indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25},
		EligibleEntities: eligible, Limit: uint32(limit), Policy: policy,
	})
	if err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	if err := s.nativeLexical.RecheckSecurityBinding(ctx, executed.Security); err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	freshness, err := nativeLegacyFreshness(spaceID, domainID, executed.Result)
	if err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	if err := validateFreshnessPolicy(freshness, req.GetAllowStale(), req.GetMaxRevisionLag()); err != nil {
		return nil, err
	}
	if cursor != nil {
		if err := validateSearchPageCursor(*cursor, req, searchCursorModeLexical, freshness); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
	}
	results := executed.Result.Results
	if offset > len(results) {
		return nil, status.Error(codes.InvalidArgument, "search page token offset exceeds the stable native result set")
	}
	end := offset + pageSize
	if end > len(results) {
		end = len(results)
	}
	out := &clientv1.SearchResponse{Freshness: mapSearchFreshness(freshness), ChannelDiagnostics: &clientv1.SearchChannelDiagnostics{Lexical: mapLexicalChannelStatus(freshness)}}
	for _, item := range results[offset:end] {
		if item.Entity.Kind != derivedmodel.EntityKindNode {
			continue
		}
		result := &clientv1.SearchResult{
			SpaceId: spaceID.String(), DomainId: domainID.String(), NodeId: item.Entity.ID, Score: item.Score,
			ScoreKind: clientv1.SearchScoreKind_SEARCH_SCORE_KIND_BM25, IndexedGraphRevision: int64(executed.Result.Evidence.ServedRevision),
			Sources: []*clientv1.SearchResultSource{{Kind: clientv1.SearchResultSourceKind_SEARCH_RESULT_SOURCE_KIND_LEXICAL, RawScore: item.Score, Rank: int32(item.Rank), NormalizedScore: item.Score}},
		}
		out.Results = append(out.Results, result)
	}
	hasMore := end < len(results)
	if hasMore {
		next, err := encodeNextSearchPageToken(req, searchCursorModeLexical, freshness, end, "")
		if err != nil {
			return nil, status.Error(codes.Internal, "encode native lexical search page token")
		}
		out.NextPageToken = next
	}
	if freshness.State == lexicalservice.StateStale {
		out.Warnings = append(out.Warnings, "native lexical index is stale")
	}
	if req.GetIncludeDiagnostics() {
		out.Diagnostics = &clientv1.SearchDiagnostics{
			AnalyzerVersion: freshness.AnalyzerVersion, IndexFormatVersion: freshness.IndexFormatVersion,
			QueryPlan: "NativeLexicalDAATExact", PostingsListsScanned: int32(executed.Result.Statistics.PostingsDecoded),
			CandidateCount: int32(executed.Result.Statistics.CandidatesExamined), Truncated: hasMore,
		}
	}
	return out, nil
}

func retrievalScope(spaceID domainspace.SpaceID, domainID graph.DomainID) indexservice.Scope {
	return indexservice.Scope{SpaceID: spaceID.String(), DomainID: domainID.String()}
}

func legacySourceExpression(value *lexicalparser.SourceNode) (*lexicalexecution.Expression, error) {
	if value == nil {
		return nil, fmt.Errorf("legacy lexical expression is empty")
	}
	children := make([]*lexicalexecution.Expression, 0, len(value.Children))
	for _, child := range value.Children {
		mapped, err := legacySourceExpression(child)
		if err != nil {
			return nil, err
		}
		children = append(children, mapped)
	}
	switch value.Kind {
	case lexicalquery.KindTerm:
		return lexicalexecution.Term(value.Value), nil
	case lexicalquery.KindPhrase:
		return lexicalexecution.Phrase(value.Value), nil
	case lexicalquery.KindNot:
		if len(children) != 1 {
			return nil, fmt.Errorf("legacy NOT expression is invalid")
		}
		return lexicalexecution.Not(children[0]), nil
	case lexicalquery.KindAnd:
		if len(children) < 2 {
			return nil, fmt.Errorf("legacy AND expression is invalid")
		}
		return lexicalexecution.And(children...), nil
	case lexicalquery.KindOr:
		if len(children) < 2 {
			return nil, fmt.Errorf("legacy OR expression is invalid")
		}
		return lexicalexecution.Or(children...), nil
	default:
		return nil, fmt.Errorf("legacy lexical expression kind is unsupported")
	}
}

func nativeLegacyFreshness(spaceID domainspace.SpaceID, domainID graph.DomainID, result retrievalmodel.ExecuteResult) (lexicalservice.Status, error) {
	if len(result.Evidence.AccessPaths) != 1 || result.Evidence.AccessPaths[0].Kind != retrievalmodel.AccessPathLexical {
		return lexicalservice.Status{}, retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "translate native lexical evidence", "native lexical access-path evidence is unavailable", nil)
	}
	path := result.Evidence.AccessPaths[0]
	indexed := path.SearchableRevision
	if result.Evidence.AchievedPolicy.Coverage == retrievalmodel.CoverageSnapshotComplete {
		indexed = result.Evidence.ServedRevision
	}
	latest := result.Evidence.VisibleRevision
	state := lexicalservice.StateFresh
	if indexed < latest {
		state = lexicalservice.StateStale
	}
	return lexicalservice.Status{
		SpaceID: spaceID.String(), DomainID: domainID.String(), State: state, IndexedGraphRevision: indexed, LatestKnownGraphRevision: latest,
		RevisionLag: latest - indexed, AnalyzerVersion: string(path.IndexVersionID), IndexFormatVersion: "MYCLLEX1",
	}, nil
}
