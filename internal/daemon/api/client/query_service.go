package client

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	structured "github.com/myceldb/mycel/internal/daemon/api/structured"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	domaingraph "github.com/myceldb/mycel/internal/graph/model"
	daegraph "github.com/myceldb/mycel/internal/graph/service"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	queryapplication "github.com/myceldb/mycel/internal/query/application"
	queryengine "github.com/myceldb/mycel/internal/query/engine"
	"github.com/myceldb/mycel/internal/query/gql"
	"github.com/myceldb/mycel/internal/query/gql/analysis"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
	profileplan "github.com/myceldb/mycel/internal/search/profile/plan"
	semanticsearch "github.com/myceldb/mycel/internal/semantic/search"
	daemonsemantic "github.com/myceldb/mycel/internal/semantic/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	daemonsession "github.com/myceldb/mycel/internal/session/service"
	daemonspace "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type querySearchProfileResolver interface {
	resolveQuerySearchProfile(context.Context, sessionmodel.GraphTransaction, string, string) (profilemodel.Version, error)
}

type semanticQuerySearcher interface {
	Search(ctx context.Context, in daemonsemantic.SearchInput) (semanticsearch.Result, error)
}

type QueryService struct {
	clientv1.UnimplementedQueryServiceServer
	sessions              daemonsession.Manager
	spaces                daemonspace.Manager
	schemas               schemaservice.Manager
	semantic              semanticQuerySearcher
	queryEngine           queryengine.Facade
	graphs                daegraph.Manager
	indexes               retrievalIndexCatalog
	profiles              querySearchProfileResolver
	router                ClientRequestRouter
	validateBoundedCaller func(context.Context, daemonauth.Principal) error
}

func NewQueryService(sessions daemonsession.Manager, spaces daemonspace.Manager) *QueryService {
	return &QueryService{sessions: sessions, spaces: spaces}
}

func (s *QueryService) WithSchemaManager(manager schemaservice.Manager) *QueryService {
	s.schemas = manager
	return s
}

func (s *QueryService) WithSemanticManager(manager semanticQuerySearcher) *QueryService {
	s.semantic = manager
	return s
}

func (s *QueryService) WithQueryEngine(engine queryengine.Facade) *QueryService {
	s.queryEngine = engine
	return s
}

func (s *QueryService) WithGraphManager(graphs daegraph.Manager) *QueryService {
	s.graphs = graphs
	return s
}

// WithBoundedQueryCallerValidator supplies the daemon's current auth-session
// check for bounded queries, including the final check before publishing rows.
func (s *QueryService) WithBoundedQueryCallerValidator(check func(context.Context, daemonauth.Principal) error) *QueryService {
	s.validateBoundedCaller = check
	return s
}

func (s *QueryService) WithIndexManager(indexes retrievalIndexCatalog) *QueryService {
	s.indexes = indexes
	return s
}

func (s *QueryService) WithSearchProfiles(profiles querySearchProfileResolver) *QueryService {
	s.profiles = profiles
	return s
}

func (s *QueryService) WithClientRequestRouter(router ClientRequestRouter) *QueryService {
	s.router = router
	return s
}

func (s *QueryService) queryEnginePlanningContext(tx sessionmodel.GraphTransaction, domain domaingraph.Domain, schemaCtx analysis.SchemaContext) queryengine.PlanningContext {
	return queryengine.PlanningContext{
		Transaction: tx,
		Schema:      schemaCtx.Schema,
		Domain: queryengine.DomainPolicy{
			ReadOnly:                    domain.ReadOnly,
			BroadSearchable:             domaingraph.DomainBroadSearchable(domain),
			ExplicitSearchable:          domaingraph.DomainExplicitSearchable(domain),
			SemanticSearchable:          domaingraph.DomainExplicitSemanticSearchable(domain),
			SemanticCandidatesAvailable: s.semantic != nil,
		},
	}
}

func (s *QueryService) ExecuteQuery(ctx context.Context, req *clientv1.ExecuteQueryRequest) (*clientv1.ExecuteQueryResponse, error) {
	if structuredContainsNot(req.GetQuery().GetWhere()) {
		return nil, status.Error(codes.InvalidArgument, "predicate NOT requires ExecuteBoundedQuery")
	}
	if err := rejectUnsupportedStaleRead(req.GetReadOptions()); err != nil {
		return nil, err
	}
	if s.router != nil {
		res := &clientv1.ExecuteQueryResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.QueryService_ExecuteQuery_FullMethodName, "", req.GetTransactionId(), req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	if req.GetQuery() == nil || req.GetQuery().GetMatch() == nil || req.GetQuery().GetMatch().GetStart() == nil {
		return nil, status.Error(codes.InvalidArgument, "query.match.start is required")
	}
	if s.queryEngine == nil {
		return nil, status.Error(codes.Internal, "query engine is not configured")
	}
	limits, err := resolveQueryResourceLimits(req.GetResourceLimits())
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, limits.deadline)
	defer cancel()
	tx, domain, schemaCtx, err := s.requestContext(ctx, req.GetTransactionId(), "execute query")
	if err != nil {
		return nil, err
	}
	if err := enforceReadContext(req.GetReadOptions(), req.GetTransactionId(), tx); err != nil {
		return nil, err
	}
	statement := querylogical.ReadStatement(logicalQueryFromStructured(req.GetQuery(), req.GetPageSize(), req.GetPageToken()))
	if tx.Mode == sessionmodel.TransactionModeReadWrite && statementUsesRetrieval(statement) {
		return nil, transactionLocalRetrievalUnsupported()
	}
	planning := s.queryEnginePlanningContext(tx, domain, schemaCtx)
	planning.Budget = limits.budget
	prepared, err := s.queryEngine.Prepare(ctx, planning, statement)
	if err != nil {
		return nil, mapQueryEngineError(err)
	}
	readCtx, recorder := withReadMetadataRecorder(ctx, s.graphs)
	daegraph.RecordReadScope(readCtx, tx.SpaceID, tx.DomainID)
	recheckSecurity, err := recordReadRevisionDependencies(readCtx, s.spaces, tx)
	if err != nil {
		return nil, err
	}
	daegraph.RecordReadPredicate(readCtx)
	result, err := s.queryEngine.Execute(readCtx, queryengine.ExecutionContext{Transaction: tx, Budget: limits.budget}, prepared)
	if err != nil {
		return nil, mapQueryEngineError(err)
	}
	if err := recheckSecurity(); err != nil {
		return nil, err
	}
	mapped := protoNeutralQueryResult(result)
	return &clientv1.ExecuteQueryResponse{
		Rows: mapped.GetRows(), NextPageToken: mapped.GetNextPageToken(), Result: mapped,
		ReadMetadata: protoReadMetadata(recorder.Summary()), Diagnostics: protoQueryDiagnostics(result.Diagnostics),
	}, nil
}

func (s *QueryService) ExecuteGQL(ctx context.Context, req *clientv1.ExecuteGQLRequest) (*clientv1.ExecuteGQLResponse, error) {
	if err := rejectUnsupportedStaleRead(req.GetReadOptions()); err != nil {
		return nil, err
	}
	if s.router != nil {
		res := &clientv1.ExecuteGQLResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.QueryService_ExecuteGQL_FullMethodName, "", req.GetTransactionId(), req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	if strings.TrimSpace(req.GetQuery()) == "" {
		return nil, status.Error(codes.InvalidArgument, "query is required")
	}
	if len(req.GetQuery()) > defaultMaximumGQLBytes {
		return nil, queryInputResourceExhausted("GQL_BYTES_LIMIT_EXCEEDED", "gql_bytes", uint64(len(req.GetQuery())), defaultMaximumGQLBytes, "bytes")
	}
	if s.queryEngine == nil {
		return nil, status.Error(codes.Internal, "query engine is not configured")
	}
	limits, err := resolveQueryResourceLimits(req.GetResourceLimits())
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, limits.deadline)
	defer cancel()
	tx, domain, schemaCtx, err := s.requestContext(ctx, req.GetTransactionId(), "execute gql")
	if err != nil {
		return nil, err
	}
	if err := enforceReadContext(req.GetReadOptions(), req.GetTransactionId(), tx); err != nil {
		return nil, err
	}
	params, err := gqlParamsFromProto(req.GetParams())
	if err != nil {
		return nil, err
	}
	plan, err := gql.CompileWithSchemaAndParams(req.GetQuery(), schemaCtx, params)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if plan.AccessMode == analysis.ReadWrite && tx.Mode != sessionmodel.TransactionModeReadWrite {
		return nil, status.Error(codes.FailedPrecondition, "GQL query requires a read-write transaction")
	}
	statement, ok := querylogical.StatementFromGQLPlan(plan, querylogical.NormalizeOptions{PageSize: req.GetPageSize(), Cursor: req.GetPageToken()})
	if !ok {
		return nil, status.Error(codes.Unimplemented, "GQL statement is not supported by the query engine")
	}
	if tx.Mode == sessionmodel.TransactionModeReadWrite && statementUsesRetrieval(statement) {
		return nil, transactionLocalRetrievalUnsupported()
	}
	logicalParams := logicalQueryParameters(params)
	if err := s.resolveDirectSearchVersion(ctx, tx, &statement, logicalParams); err != nil {
		return nil, err
	}
	if statement.Read != nil && statement.Read.Predicate.ContainsNot() {
		bounded, err := s.executeNegation(ctx, tx, domain, schemaCtx, statement, logicalParams)
		if err != nil {
			return nil, err
		}
		return &clientv1.ExecuteGQLResponse{Result: bounded.GetResult(), ReadMetadata: bounded.GetReadMetadata(), Diagnostics: bounded.GetDiagnostics()}, nil
	}
	planning := s.queryEnginePlanningContext(tx, domain, schemaCtx)
	planning.Parameters = logicalParams
	planning.Budget = limits.budget
	prepared, err := s.queryEngine.Prepare(ctx, planning, statement)
	if err != nil {
		return nil, mapQueryEngineError(err)
	}
	readCtx, recorder := withReadMetadataRecorder(ctx, s.graphs)
	daegraph.RecordReadScope(readCtx, tx.SpaceID, tx.DomainID)
	recheckSecurity, err := recordReadRevisionDependencies(readCtx, s.spaces, tx)
	if err != nil {
		return nil, err
	}
	daegraph.RecordReadPredicate(readCtx)
	result, err := s.queryEngine.Execute(readCtx, queryengine.ExecutionContext{Transaction: tx, Budget: limits.budget}, prepared)
	if err != nil {
		return nil, mapQueryEngineError(err)
	}
	if err := recheckSecurity(); err != nil {
		return nil, err
	}
	return &clientv1.ExecuteGQLResponse{
		Result: protoNeutralQueryResult(result), ReadMetadata: protoReadMetadata(recorder.Summary()), Diagnostics: protoQueryDiagnostics(result.Diagnostics),
	}, nil
}

func (s *QueryService) ExplainQuery(ctx context.Context, req *clientv1.ExplainQueryRequest) (*clientv1.ExplainQueryResponse, error) {
	if structuredContainsNot(req.GetQuery().GetWhere()) {
		return nil, status.Error(codes.InvalidArgument, "predicate NOT requires ExplainBoundedQuery")
	}
	if err := rejectUnsupportedStaleRead(req.GetReadOptions()); err != nil {
		return nil, err
	}
	if s.router != nil {
		res := &clientv1.ExplainQueryResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.QueryService_ExplainQuery_FullMethodName, "", req.GetTransactionId(), req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	start := time.Now()
	limits, err := resolveQueryResourceLimits(req.GetResourceLimits())
	if err != nil {
		return nil, err
	}
	tx, domain, schemaCtx, err := s.explainContext(ctx, req.GetTransactionId())
	if err != nil {
		return nil, err
	}
	if err := enforceReadContext(req.GetReadOptions(), req.GetTransactionId(), tx); err != nil {
		return nil, err
	}
	if req.GetQuery() == nil || req.GetQuery().GetMatch() == nil || req.GetQuery().GetMatch().GetStart() == nil {
		diagnostics := rejectedPhysicalExplainDiagnostics("query match.start is required", "")
		diagnostics.PlanningMillis = time.Since(start).Milliseconds()
		return &clientv1.ExplainQueryResponse{Diagnostics: diagnostics}, nil
	}
	statement := querylogical.ReadStatement(logicalQueryFromStructured(req.GetQuery(), 0, ""))
	planning := s.queryEnginePlanningContext(tx, domain, schemaCtx)
	planning.Budget = limits.budget
	diagnostics, err := s.explainStatement(ctx, planning, statement, false)
	if err != nil {
		return nil, err
	}
	diagnostics.PlanningMillis = time.Since(start).Milliseconds()
	return &clientv1.ExplainQueryResponse{Diagnostics: diagnostics}, nil
}

func (s *QueryService) ExplainGQL(ctx context.Context, req *clientv1.ExplainGQLRequest) (*clientv1.ExplainGQLResponse, error) {
	if err := rejectUnsupportedStaleRead(req.GetReadOptions()); err != nil {
		return nil, err
	}
	if s.router != nil {
		res := &clientv1.ExplainGQLResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.QueryService_ExplainGQL_FullMethodName, "", req.GetTransactionId(), req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	if strings.TrimSpace(req.GetQuery()) == "" {
		return nil, status.Error(codes.InvalidArgument, "query is required")
	}
	if len(req.GetQuery()) > defaultMaximumGQLBytes {
		return nil, queryInputResourceExhausted("GQL_BYTES_LIMIT_EXCEEDED", "gql_bytes", uint64(len(req.GetQuery())), defaultMaximumGQLBytes, "bytes")
	}
	start := time.Now()
	limits, err := resolveQueryResourceLimits(req.GetResourceLimits())
	if err != nil {
		return nil, err
	}
	tx, domain, schemaCtx, err := s.explainContext(ctx, req.GetTransactionId())
	if err != nil {
		return nil, err
	}
	if err := enforceReadContext(req.GetReadOptions(), req.GetTransactionId(), tx); err != nil {
		return nil, err
	}
	params, err := gqlParamsFromProto(req.GetParams())
	if err != nil {
		return nil, err
	}
	scriptPlan, err := gql.CompileScriptWithSchemaAndParams(req.GetQuery(), schemaCtx, params)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if len(scriptPlan.Statements) != 1 {
		diagnostics := gqlScriptCompatibilityDiagnostics()
		diagnostics.PlanningMillis = time.Since(start).Milliseconds()
		return &clientv1.ExplainGQLResponse{Diagnostics: diagnostics}, nil
	}
	statement, ok := querylogical.StatementFromGQLPlan(scriptPlan.Statements[0].Plan)
	if !ok {
		diagnostics := gqlScriptCompatibilityDiagnostics()
		diagnostics.PlanningMillis = time.Since(start).Milliseconds()
		return &clientv1.ExplainGQLResponse{Diagnostics: diagnostics}, nil
	}
	logicalParams := logicalQueryParameters(params)
	if tx.Mode != sessionmodel.TransactionModeReadWrite {
		if err := s.resolveDirectSearchVersion(ctx, tx, &statement, logicalParams); err != nil {
			return nil, err
		}
	}
	var diagnostics *clientv1.QueryDiagnostics
	if statement.Read != nil && statement.Read.Predicate.ContainsNot() {
		diagnostics, err = s.explainNegation(ctx, tx, domain, schemaCtx, statement, logicalParams)
	} else {
		planning := s.queryEnginePlanningContext(tx, domain, schemaCtx)
		planning.Parameters = logicalParams
		planning.Budget = limits.budget
		diagnostics, err = s.explainStatement(ctx, planning, statement, true)
	}
	if err != nil {
		return nil, err
	}
	diagnostics.PlanningMillis = time.Since(start).Milliseconds()
	return &clientv1.ExplainGQLResponse{Diagnostics: diagnostics}, nil
}

func (s *QueryService) ExecuteGQLScript(ctx context.Context, req *clientv1.ExecuteGQLScriptRequest) (*clientv1.ExecuteGQLScriptResponse, error) {
	if err := rejectUnsupportedStaleRead(req.GetReadOptions()); err != nil {
		return nil, err
	}
	if s.router != nil {
		res := &clientv1.ExecuteGQLScriptResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.QueryService_ExecuteGQLScript_FullMethodName, "", req.GetTransactionId(), req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	if strings.TrimSpace(req.GetScript()) == "" {
		return nil, status.Error(codes.InvalidArgument, "script is required")
	}
	if len(req.GetScript()) > defaultMaximumGQLScriptBytes {
		return nil, queryInputResourceExhausted("SCRIPT_BYTES_LIMIT_EXCEEDED", "script_bytes", uint64(len(req.GetScript())), defaultMaximumGQLScriptBytes, "bytes")
	}
	if s.queryEngine == nil {
		return nil, status.Error(codes.Internal, "query engine is not configured")
	}
	limits, err := resolveQueryResourceLimits(req.GetResourceLimits())
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, limits.deadline)
	defer cancel()
	params, err := gqlParamsFromProto(req.GetParams())
	if err != nil {
		return nil, err
	}
	tx, domain, schemaCtx, err := s.requestContext(ctx, req.GetTransactionId(), "execute gql script")
	if err != nil {
		return nil, err
	}
	if err := enforceReadContext(req.GetReadOptions(), req.GetTransactionId(), tx); err != nil {
		return nil, err
	}
	compiledScript, compileErr := gql.CompileScriptWithSchemaAndParams(req.GetScript(), schemaCtx, params)
	if compileErr != nil {
		return nil, status.Error(codes.InvalidArgument, compileErr.Error())
	}
	if len(compiledScript.Statements) > defaultMaximumGQLScriptStatements {
		return nil, queryInputResourceExhausted("SCRIPT_STATEMENT_LIMIT_EXCEEDED", "script_statements", uint64(len(compiledScript.Statements)), defaultMaximumGQLScriptStatements, "statements")
	}
	if tx.Mode == sessionmodel.TransactionModeReadWrite {
		for _, planned := range compiledScript.Statements {
			statement, ok := querylogical.StatementFromGQLPlan(planned.Plan)
			if ok && statementUsesRetrieval(statement) {
				return nil, transactionLocalRetrievalUnsupported()
			}
		}
	}
	readCtx, recorder := withReadMetadataRecorder(ctx, s.graphs)
	daegraph.RecordReadScope(readCtx, tx.SpaceID, tx.DomainID)
	recheckSecurity, err := recordReadRevisionDependencies(readCtx, s.spaces, tx)
	if err != nil {
		return nil, err
	}
	daegraph.RecordReadPredicate(readCtx)
	statementMetadata := make(map[int]*clientv1.ReadMetadata)
	planning := s.queryEnginePlanningContext(tx, domain, schemaCtx)
	planning.Budget = limits.budget
	scriptResult, err := queryapplication.ExecuteScript(readCtx, s.queryEngine, queryapplication.ScriptRequest{
		Script: req.GetScript(), Schema: schemaCtx, Parameters: params,
		Planning:  planning,
		Execution: queryengine.ExecutionContext{Transaction: tx, Budget: limits.budget},
		PageSize:  req.GetPageSize(), StopOnError: req.GetStopOnError(),
		ResolveStatement: func(resolveCtx context.Context, statement *querylogical.Statement) error {
			return s.resolveDirectSearchVersion(resolveCtx, tx, statement, logicalQueryParameters(params))
		},
		StatementDone: func(statement queryapplication.StatementResult) {
			statementMetadata[statement.Index] = protoReadMetadata(recorder.Summary())
		},
	})
	if err != nil {
		var queryErr *querylogical.QueryError
		if errors.As(err, &queryErr) {
			return nil, mapQueryEngineError(err)
		}
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	metadata := protoReadMetadata(recorder.Summary())
	statementResults := make([]*clientv1.GQLStatementResult, 0, len(scriptResult.Statements))
	for _, statement := range scriptResult.Statements {
		statementReadMetadata := statementMetadata[statement.Index]
		if statementReadMetadata == nil {
			statementReadMetadata = metadata
		}
		out := &clientv1.GQLStatementResult{Index: int32(statement.Index), Statement: statement.Statement, Success: statement.Success, ReadMetadata: statementReadMetadata}
		if statement.Success {
			out.Result = protoNeutralQueryResult(statement.Result)
		} else if statement.Err != nil {
			out.Error = mapQueryEngineError(statement.Err).Error()
		}
		statementResults = append(statementResults, out)
	}
	if err := recheckSecurity(); err != nil {
		return nil, err
	}
	return &clientv1.ExecuteGQLScriptResponse{Statements: statementResults, Result: protoNeutralQueryResult(scriptResult.Result), ReadMetadata: metadata}, nil
}

func logicalQueryParameters(params map[string]any) map[string]querylogical.Value {
	if len(params) == 0 {
		return nil
	}
	out := make(map[string]querylogical.Value, len(params))
	for name, value := range params {
		out[name] = querylogical.NativeValue(value)
	}
	return out
}

const (
	defaultMaximumGQLBytes            = 256 << 10
	defaultMaximumGQLScriptBytes      = 1 << 20
	defaultMaximumGQLScriptStatements = 100
	defaultMaximumQueryParameters     = 1_000
	defaultMaximumQueryParameterBytes = 8 << 20
	defaultQueryExecutionDeadline     = 30 * time.Second
	maximumQueryExecutionDeadline     = 120 * time.Second
)

type resolvedQueryResourceLimits struct {
	budget   queryengine.WorkBudget
	deadline time.Duration
}

func resolveQueryResourceLimits(value *clientv1.QueryResourceLimits) (resolvedQueryResourceLimits, error) {
	resolved := resolvedQueryResourceLimits{deadline: defaultQueryExecutionDeadline}
	if value == nil {
		return resolved, nil
	}
	assign64 := func(name string, source *uint64, hard uint64, target *int64) error {
		if source == nil {
			return nil
		}
		if *source == 0 || *source > hard || *source > math.MaxInt64 {
			return status.Errorf(codes.InvalidArgument, "%s must be between 1 and %d", name, hard)
		}
		*target = int64(*source)
		return nil
	}
	checks := []error{
		assign64("maximum_retrieval_paths", value.MaximumRetrievalPaths, 32, &resolved.budget.MaxRetrievalPaths),
		assign64("maximum_term_expansions", value.MaximumTermExpansions, 10_000, &resolved.budget.MaxTermExpansions),
		assign64("maximum_postings_or_index_entries", value.MaximumPostingsOrIndexEntries, 10_000_000, &resolved.budget.MaxIndexEntries),
		assign64("maximum_candidates_examined", value.MaximumCandidatesExamined, 500_000, &resolved.budget.MaxCandidates),
		assign64("maximum_vectors_scored", value.MaximumVectorsScored, 500_000, &resolved.budget.MaxVectorsScored),
		assign64("maximum_graph_start_nodes", value.MaximumGraphStartNodes, 10_000, &resolved.budget.MaxStartNodes),
		assign64("maximum_nodes_loaded", value.MaximumNodesLoaded, 500_000, &resolved.budget.MaxNodesLoaded),
		assign64("maximum_edges_loaded", value.MaximumEdgesLoaded, 1_000_000, &resolved.budget.MaxEdgesLoaded),
		assign64("maximum_adjacency_calls", value.MaximumAdjacencyCalls, 100_000, &resolved.budget.MaxAdjacencyCalls),
		assign64("maximum_intermediate_rows", value.MaximumIntermediateRows, 500_000, &resolved.budget.MaxIntermediateRows),
		assign64("maximum_output_rows", value.MaximumOutputRows, 100_000, &resolved.budget.MaxOutputRows),
		assign64("maximum_retained_memory_bytes", value.MaximumRetainedMemoryBytes, 512<<20, &resolved.budget.MaxMemoryBytes),
	}
	for _, err := range checks {
		if err != nil {
			return resolvedQueryResourceLimits{}, err
		}
	}
	if value.MaximumParallelWorkers != nil {
		if *value.MaximumParallelWorkers == 0 || *value.MaximumParallelWorkers > 32 {
			return resolvedQueryResourceLimits{}, status.Error(codes.InvalidArgument, "maximum_parallel_workers must be between 1 and 32")
		}
		resolved.budget.MaxParallelWorkers = int(*value.MaximumParallelWorkers)
	}
	if value.MaximumTraversalDepth != nil {
		if *value.MaximumTraversalDepth == 0 || *value.MaximumTraversalDepth > 32 {
			return resolvedQueryResourceLimits{}, status.Error(codes.InvalidArgument, "maximum_traversal_depth must be between 1 and 32")
		}
		resolved.budget.MaxTraversalDepth = int(*value.MaximumTraversalDepth)
	}
	if value.MaximumExecutionTime != nil {
		if err := value.MaximumExecutionTime.CheckValid(); err != nil {
			return resolvedQueryResourceLimits{}, status.Error(codes.InvalidArgument, "maximum_execution_time is invalid")
		}
		requested := value.MaximumExecutionTime.AsDuration()
		if requested <= 0 || requested > maximumQueryExecutionDeadline {
			return resolvedQueryResourceLimits{}, status.Errorf(codes.InvalidArgument, "maximum_execution_time must be between 1ns and %s", maximumQueryExecutionDeadline)
		}
		resolved.budget.MaxExecutionMillis = requested.Milliseconds()
		if resolved.budget.MaxExecutionMillis == 0 {
			resolved.budget.MaxExecutionMillis = 1
		}
		if requested < resolved.deadline {
			resolved.deadline = requested
		}
	}
	return resolved, nil
}

func gqlParamsFromProto(params map[string]*clientv1.QueryParameterValue) (map[string]any, error) {
	if len(params) == 0 {
		return nil, nil
	}
	if len(params) > defaultMaximumQueryParameters {
		return nil, queryInputResourceExhausted("PARAMETER_COUNT_LIMIT_EXCEEDED", "parameters", uint64(len(params)), defaultMaximumQueryParameters, "parameters")
	}
	out := make(map[string]any, len(params))
	totalBytes := 0
	for key, value := range params {
		if strings.TrimSpace(key) == "" {
			return nil, status.Error(codes.InvalidArgument, "query parameter name is required")
		}
		if value == nil || value.GetValue() == nil {
			return nil, status.Errorf(codes.InvalidArgument, "query parameter %q requires a typed value", key)
		}
		totalBytes += len(key) + proto.Size(value)
		if totalBytes > defaultMaximumQueryParameterBytes {
			return nil, queryInputResourceExhausted("PARAMETER_BYTES_LIMIT_EXCEEDED", "parameter_bytes", uint64(totalBytes), defaultMaximumQueryParameterBytes, "bytes")
		}
		switch typed := value.GetValue().(type) {
		case *clientv1.QueryParameterValue_ScalarOrStructured:
			if typed.ScalarOrStructured == nil {
				return nil, status.Errorf(codes.InvalidArgument, "query parameter %q scalar value is required", key)
			}
			out[key] = typed.ScalarOrStructured.AsInterface()
		case *clientv1.QueryParameterValue_TypedVector:
			vector, err := logicalTypedVectorParameter(typed.TypedVector)
			if err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "query parameter %q: %v", key, err)
			}
			out[key] = vector
		default:
			return nil, status.Errorf(codes.InvalidArgument, "query parameter %q has unsupported typed value", key)
		}
	}
	return out, nil
}

func queryInputResourceExhausted(reason, name string, requested uint64, effective int, unit string) error {
	return structured.Error(codes.ResourceExhausted, reason, "query input resource limit was exceeded", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, &commonv1.MycelErrorDetail{Limit: &commonv1.LimitErrorDetail{LimitName: name, Requested: requested, EffectiveLimit: uint64(effective), Unit: unit}})
}

func logicalTypedVectorParameter(vector *clientv1.TypedQueryVector) (querylogical.TypedVector, error) {
	if vector == nil {
		return querylogical.TypedVector{}, errors.New("typed vector is required")
	}
	if strings.TrimSpace(vector.GetEmbeddingTypeId()) == "" {
		return querylogical.TypedVector{}, errors.New("embedding_type_id is required")
	}
	encoded := vector.GetVectorFloat32Le()
	if len(encoded) == 0 || len(encoded)%4 != 0 {
		return querylogical.TypedVector{}, errors.New("vector_float32_le must contain complete Float32 components")
	}
	for offset := 0; offset < len(encoded); offset += 4 {
		component := math.Float32frombits(binary.LittleEndian.Uint32(encoded[offset : offset+4]))
		if math.IsNaN(float64(component)) || math.IsInf(float64(component), 0) {
			return querylogical.TypedVector{}, fmt.Errorf("vector component %d is not finite", offset/4)
		}
	}
	return querylogical.TypedVector{
		EmbeddingTypeID: vector.GetEmbeddingTypeId(),
		Float32LE:       append([]byte(nil), encoded...),
	}, nil
}

func validateQueryProfileParameters(version profilemodel.Version, bindings map[string]string, parameters map[string]querylogical.Value) error {
	values := make(map[string]*clientv1.SearchProfileParameterValue, len(bindings))
	for name, source := range bindings {
		value, ok := parameters[source]
		if !ok {
			return fmt.Errorf("missing parameter %q", source)
		}
		if value.Kind == querylogical.ValueTypedVector {
			if value.TypedVector == nil {
				return fmt.Errorf("typed vector parameter %q is missing", source)
			}
			values[name] = &clientv1.SearchProfileParameterValue{Value: &clientv1.SearchProfileParameterValue_TypedVector{TypedVector: &clientv1.TypedQueryVector{EmbeddingTypeId: value.TypedVector.EmbeddingTypeID, VectorFloat32Le: append([]byte(nil), value.TypedVector.Float32LE...)}}}
		} else {
			values[name] = &clientv1.SearchProfileParameterValue{Value: &clientv1.SearchProfileParameterValue_ScalarOrStructured{ScalarOrStructured: protoNeutralValue(value)}}
		}
	}
	_, err := bindProfileParameters(version, values)
	return err
}

func (s *QueryService) resolveDirectSearchVersion(ctx context.Context, tx sessionmodel.GraphTransaction, statement *querylogical.Statement, parameters map[string]querylogical.Value) error {
	if statement == nil || statement.Kind != querylogical.StatementRead || statement.Read == nil || statement.Read.Search == nil {
		return nil
	}
	search := statement.Read.Search
	if search.Kind == querylogical.SearchKindProfile {
		if s.profiles == nil {
			return status.Error(codes.Unimplemented, "search profiles are unavailable")
		}
		version, err := s.profiles.resolveQuerySearchProfile(ctx, tx, search.ProfileID, search.ProfileVersionID)
		if err != nil {
			return err
		}
		if err := validateQueryProfileParameters(version, search.ProfileParameters, parameters); err != nil {
			return profileParameterError(err)
		}
		search.ProfileVersionID = string(version.ID)
		search.ProfileStructuralFingerprint = version.StructuralFingerprint
		dependencies := make([]string, 0, len(version.ResolvedDependencies))
		for _, dependency := range version.ResolvedDependencies {
			identity := dependency.Identity
			dependencies = append(dependencies, dependency.DependencyKind+"|"+identity.ResourceType+"|"+identity.ResourceID+"|"+identity.VersionID+"|"+dependency.StructuralFingerprint)
		}
		sort.Strings(dependencies)
		search.ProfileDependencyFingerprints = dependencies
		limits := version.ExecutionLimits
		search.ProfileExecutionLimits = querylogical.ProfileExecutionLimits{MaximumRetrievalPaths: limits.MaximumRetrievalPaths, MaximumTermExpansions: limits.MaximumTermExpansions, MaximumIndexEntries: limits.MaximumPostingsOrIndexEntries, MaximumCandidates: limits.MaximumCandidatesExamined, MaximumVectorsScored: limits.MaximumVectorsScored, MaximumGraphStartNodes: limits.MaximumGraphStartNodes, MaximumNodesLoaded: limits.MaximumNodesLoaded, MaximumEdgesLoaded: limits.MaximumEdgesLoaded, MaximumAdjacencyCalls: limits.MaximumAdjacencyCalls, MaximumIntermediateRows: limits.MaximumIntermediateRows, MaximumOutputRows: limits.MaximumOutputRows, MaximumRetainedMemoryBytes: limits.MaximumRetainedMemoryBytes, MaximumTraversalDepth: limits.MaximumTraversalDepth}
		for _, operator := range profileplan.Build(version) {
			search.ProfilePlanOperators = append(search.ProfilePlanOperators, querylogical.ProfilePlanOperator{ID: operator.ID, Kind: string(operator.Kind), InputIDs: append([]string(nil), operator.InputIDs...)})
		}
		return nil
	}
	if s.indexes == nil {
		return structured.Retrieval(retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "resolve query search index", "index catalog is unavailable", nil), nil)
	}
	scope := indexservice.Scope{SpaceID: tx.SpaceID, DomainID: tx.DomainID}
	revision := uint64(tx.BaseRevision)
	index, _, err := s.indexes.GetIndex(ctx, scope, indexmodel.IndexID(strings.TrimSpace(search.IndexID)), revision)
	if err != nil {
		return structured.Index(err)
	}
	versionID := indexmodel.IndexVersionID(strings.TrimSpace(search.IndexVersionID))
	if versionID == "" {
		versionID = index.ActiveVersionID
	}
	if versionID == "" {
		return structured.Retrieval(retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "resolve query search index", "index has no active immutable version", nil), nil)
	}
	version, _, err := s.indexes.GetVersion(ctx, scope, versionID, revision)
	if err != nil {
		return structured.Index(err)
	}
	expectedKind := indexmodel.KindLexical
	if search.Kind == querylogical.SearchKindVector {
		expectedKind = indexmodel.KindVector
	}
	if version.IndexID != index.ID || version.Kind != expectedKind || version.ID != index.ActiveVersionID || version.Lifecycle != indexmodel.VersionLifecycleActive || version.Readiness != catalogmodel.ReadinessReady {
		return structured.Retrieval(retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "resolve query search index", "selected index version is not the active compatible version", nil), nil)
	}
	search.IndexVersionID = string(version.ID)
	search.IndexStructuralFingerprint = version.StructuralFingerprint
	search.SecurityPopulationVersionID = string(version.SecurityPopulation.SecurityPopulationVersionID)
	search.MembershipPolicyFingerprint = version.SecurityPopulation.MembershipPolicyFingerprint
	return nil
}

func (s *QueryService) visibleTransactionDomain(ctx context.Context, principalID string, tx sessionmodel.GraphTransaction) (domaingraph.Domain, error) {
	domain, err := s.spaces.GetVisibleDomain(ctx, principalID, tx.SpaceID, tx.DomainID, "")
	if err != nil {
		return domaingraph.Domain{}, mapDomainError(err, "query domain")
	}
	return domain, nil
}

func statementUsesRetrieval(statement querylogical.Statement) bool {
	var query *querylogical.Query
	if statement.Read != nil {
		query = statement.Read
	} else if statement.Mutation != nil {
		query = statement.Mutation.Match
	}
	if query == nil {
		return false
	}
	if query.Search != nil {
		return true
	}
	var predicateUsesRetrieval func(*querylogical.Predicate) bool
	predicateUsesRetrieval = func(predicate *querylogical.Predicate) bool {
		if predicate == nil {
			return false
		}
		if predicate.Leaf != nil && predicate.Leaf.Kind == querylogical.LeafSemantic {
			return true
		}
		for i := range predicate.Terms {
			if predicateUsesRetrieval(&predicate.Terms[i]) {
				return true
			}
		}
		return false
	}
	if predicateUsesRetrieval(query.Predicate) {
		return true
	}
	for _, leaf := range query.PredicatePlan.PushdownEligible {
		if leaf.Kind == querylogical.LeafSemantic {
			return true
		}
	}
	for _, leaf := range query.PredicatePlan.Residual {
		if leaf.Kind == querylogical.LeafSemantic {
			return true
		}
	}
	return false
}

func transactionLocalRetrievalUnsupported() error {
	st := status.New(codes.FailedPrecondition, "retrieval-backed execution is not supported in read-write transactions")
	withDetails, err := st.WithDetails(
		&errdetails.ErrorInfo{Reason: "TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED", Domain: "myceldb.io"},
		&commonv1.MycelErrorDetail{Reason: "TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED", RetryDisposition: commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE},
	)
	if err != nil {
		return st.Err()
	}
	return withDetails.Err()
}

func (s *QueryService) requestContext(ctx context.Context, transactionID string, operation string) (sessionmodel.GraphTransaction, domaingraph.Domain, analysis.SchemaContext, error) {
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return sessionmodel.GraphTransaction{}, domaingraph.Domain{}, analysis.SchemaContext{}, err
	}
	tx, err := s.sessions.GetTransaction(ctx, principal.PrincipalID, transactionID)
	if err != nil {
		return sessionmodel.GraphTransaction{}, domaingraph.Domain{}, analysis.SchemaContext{}, mapSessionError(err, operation)
	}
	if tx.State != sessionmodel.TransactionStateActive {
		return sessionmodel.GraphTransaction{}, domaingraph.Domain{}, analysis.SchemaContext{}, status.Error(codes.FailedPrecondition, "transaction is not active")
	}
	domain, err := s.visibleTransactionDomain(ctx, principal.PrincipalID, tx)
	if err != nil {
		return tx, domaingraph.Domain{}, analysis.SchemaContext{}, err
	}
	schemaCtx, err := s.schemaContext(ctx, tx)
	if err != nil {
		return tx, domain, analysis.SchemaContext{}, err
	}
	return tx, domain, schemaCtx, nil
}

func (s *QueryService) explainContext(ctx context.Context, transactionID string) (sessionmodel.GraphTransaction, domaingraph.Domain, analysis.SchemaContext, error) {
	return s.requestContext(ctx, transactionID, "explain query")
}

func (s *QueryService) schemaContext(ctx context.Context, tx sessionmodel.GraphTransaction) (analysis.SchemaContext, error) {
	if s.schemas == nil || strings.TrimSpace(tx.DomainID) == "" {
		return analysis.SchemaContext{}, nil
	}
	domainID, err := uuid.Parse(tx.DomainID)
	if err != nil {
		return analysis.SchemaContext{}, status.Error(codes.InvalidArgument, "invalid transaction domain id")
	}
	schemaDoc, err := s.schemas.GetDomainSchema(ctx, domaingraph.DomainID(domainID))
	if errors.Is(err, schemamodel.ErrNotFound) {
		return analysis.SchemaContext{}, nil
	}
	if err != nil {
		return analysis.SchemaContext{}, status.Errorf(codes.Internal, "load domain schema: %v", err)
	}
	return analysis.SchemaContext{Schema: &schemaDoc}, nil
}
