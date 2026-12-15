package client

import (
	"context"
	"errors"
	"time"

	"github.com/myceldb/mycel/internal/daemon/auth"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	graph "github.com/myceldb/mycel/internal/graph/model"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	queryengine "github.com/myceldb/mycel/internal/query/engine"
	"github.com/myceldb/mycel/internal/query/gql/analysis"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
	queryphysical "github.com/myceldb/mycel/internal/query/physical"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type boundedNodeLookupReadiness interface {
	BoundedNodeLookupReady(sessionmodel.GraphTransaction) bool
	BoundedLookupSecurityRevision(context.Context, sessionmodel.GraphTransaction) (uint64, error)
}

type boundedQueryAuthorizer interface {
	AuthorizeDomainCapability(ctx context.Context, principalID, spaceID, domainID, capability string) error
}

func (s *QueryService) boundedNegationAvailable(tx sessionmodel.GraphTransaction, domain graph.Domain) bool {
	lookup, hasLookup := s.graphs.(boundedNodeLookupReadiness)
	_, hasSecurityFence := s.spaces.(spaceservice.ReadSecurityRevisionProvider)
	_, hasAuthorizer := s.spaces.(boundedQueryAuthorizer)
	engine, hasCapabilities := s.queryEngine.(interface {
		Capabilities() queryengine.CapabilitySet
	})
	return hasCapabilities && engine.Capabilities().BoundedNegation && hasLookup && hasSecurityFence && hasAuthorizer &&
		tx.Mode == sessionmodel.TransactionModeReadOnly && graph.DomainExplicitSearchable(domain) && lookup.BoundedNodeLookupReady(tx)
}

func (s *QueryService) checkBoundedCaller(ctx context.Context, tx sessionmodel.GraphTransaction) error {
	p, ok := auth.PrincipalFromContext(ctx)
	if !ok || p.PrincipalID != tx.PrincipalID || p.AuthSessionID != tx.AuthSessionID {
		return status.Error(codes.PermissionDenied, "bounded query requires the transaction's auth session")
	}
	if s.validateBoundedCaller != nil {
		return s.validateBoundedCaller(ctx, p)
	}
	if tx.AuthSessionID != "" {
		return status.Error(codes.FailedPrecondition, "bounded query auth session validation is unavailable")
	}
	return nil
}

func (s *QueryService) authorizeBoundedQuery(ctx context.Context, tx sessionmodel.GraphTransaction) error {
	if err := s.checkBoundedCaller(ctx, tx); err != nil {
		return err
	}
	authorizer := s.spaces.(boundedQueryAuthorizer) // checked by boundedNegationAvailable
	for _, capability := range []string{"CAPABILITY_GRAPH_READ", "CAPABILITY_QUERY_RUN"} {
		if err := authorizer.AuthorizeDomainCapability(ctx, tx.PrincipalID, tx.SpaceID, tx.DomainID, capability); err != nil {
			return mapDomainError(err, "authorize bounded query")
		}
	}
	return nil
}

func (s *QueryService) GetQueryCapabilities(ctx context.Context, req *clientv1.GetQueryCapabilitiesRequest) (*clientv1.GetQueryCapabilitiesResponse, error) {
	if s.router != nil {
		res := &clientv1.GetQueryCapabilitiesResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.QueryService_GetQueryCapabilities_FullMethodName, "", req.GetTransactionId(), req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	tx, domain, _, err := s.requestContext(ctx, req.GetTransactionId(), "get query capabilities")
	if err != nil {
		return nil, err
	}
	res := &clientv1.GetQueryCapabilitiesResponse{}
	if s.boundedNegationAvailable(tx, domain) {
		if err := s.authorizeBoundedQuery(ctx, tx); err != nil {
			return nil, err
		}
		res.BoundedPredicateNegation = &clientv1.BoundedPredicateNegation{MaxNodeIds: queryphysical.MaxNegationNodes}
	}
	return res, nil
}

func (s *QueryService) ExecuteBoundedQuery(ctx context.Context, req *clientv1.ExecuteBoundedQueryRequest) (*clientv1.ExecuteBoundedQueryResponse, error) {
	if err := rejectUnsupportedStaleRead(req.GetReadOptions()); err != nil {
		return nil, err
	}
	if s.router != nil {
		res := &clientv1.ExecuteBoundedQueryResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.QueryService_ExecuteBoundedQuery_FullMethodName, "", req.GetTransactionId(), req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	tx, domain, schema, err := s.requestContext(ctx, req.GetTransactionId(), "execute bounded query")
	if err != nil {
		return nil, err
	}
	if err := enforceReadContext(req.GetReadOptions(), req.GetTransactionId(), tx); err != nil {
		return nil, err
	}
	stmt, err := boundedStructuredStatement(req.GetQuery(), req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	return s.executeNegation(ctx, tx, domain, schema, stmt, nil)
}

func (s *QueryService) ExplainBoundedQuery(ctx context.Context, req *clientv1.ExplainBoundedQueryRequest) (*clientv1.ExplainBoundedQueryResponse, error) {
	if err := rejectUnsupportedStaleRead(req.GetReadOptions()); err != nil {
		return nil, err
	}
	if s.router != nil {
		res := &clientv1.ExplainBoundedQueryResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.QueryService_ExplainBoundedQuery_FullMethodName, "", req.GetTransactionId(), req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	start := time.Now()
	tx, domain, schema, err := s.requestContext(ctx, req.GetTransactionId(), "explain bounded query")
	if err != nil {
		return nil, err
	}
	if err := enforceReadContext(req.GetReadOptions(), req.GetTransactionId(), tx); err != nil {
		return nil, err
	}
	stmt, err := boundedStructuredStatement(req.GetQuery(), 0, "")
	if err != nil {
		return nil, err
	}
	d, err := s.explainNegation(ctx, tx, domain, schema, stmt, nil)
	if err != nil {
		return nil, err
	}
	d.PlanningMillis = time.Since(start).Milliseconds()
	return &clientv1.ExplainBoundedQueryResponse{Diagnostics: d}, nil
}

func (s *QueryService) explainNegation(ctx context.Context, tx sessionmodel.GraphTransaction, domain graph.Domain, schema analysis.SchemaContext, stmt querylogical.Statement, params map[string]querylogical.Value) (*clientv1.QueryDiagnostics, error) {
	if !s.boundedNegationAvailable(tx, domain) {
		return rejectedPhysicalExplainDiagnostics("bounded predicate NOT is unavailable for this transaction", ""), nil
	}
	if err := s.authorizeBoundedQuery(ctx, tx); err != nil {
		return nil, err
	}
	planning := s.queryEnginePlanningContext(tx, domain, schema)
	planning.Parameters = params
	return s.explainStatement(ctx, planning, stmt, false)
}

func (s *QueryService) executeNegation(ctx context.Context, tx sessionmodel.GraphTransaction, domain graph.Domain, schema analysis.SchemaContext, stmt querylogical.Statement, params map[string]querylogical.Value) (*clientv1.ExecuteBoundedQueryResponse, error) {
	if !s.boundedNegationAvailable(tx, domain) {
		return nil, status.Error(codes.Unimplemented, "bounded predicate NOT is unavailable for this transaction")
	}
	if err := s.authorizeBoundedQuery(ctx, tx); err != nil {
		return nil, err
	}
	planning := s.queryEnginePlanningContext(tx, domain, schema)
	planning.Parameters = params
	prepared, err := s.queryEngine.Prepare(ctx, planning, stmt)
	if err != nil {
		return nil, mapQueryEngineError(err)
	}
	if prepared.Physical.Family != queryphysical.FamilyBoundedNegation {
		return nil, status.Error(codes.Unimplemented, "query requires a bounded complement plan")
	}
	readCtx, recorder := withReadMetadataRecorder(ctx, s.graphs)
	graphservice.RecordReadScope(readCtx, tx.SpaceID, tx.DomainID)
	lookup := s.graphs.(boundedNodeLookupReadiness) // checked by boundedNegationAvailable
	recheck, err := recordReadSecurityFences(readCtx, s.spaces, tx, func() (uint64, error) {
		revision, err := lookup.BoundedLookupSecurityRevision(readCtx, tx)
		if errors.Is(err, graphservice.ErrSnapshotExpired) {
			return 0, snapshotExpiredError(tx)
		}
		return revision, err
	})
	if err != nil {
		return nil, err
	}
	// Recheck visibility after acquiring the security fences, so a change
	// between initial authorization and fence acquisition cannot be missed.
	currentDomain, err := s.visibleTransactionDomain(readCtx, tx.PrincipalID, tx)
	if err != nil {
		return nil, err
	}
	if !graph.DomainExplicitSearchable(currentDomain) {
		return nil, status.Error(codes.PermissionDenied, "query domain policy changed during execution")
	}
	if err := s.authorizeBoundedQuery(readCtx, tx); err != nil {
		return nil, err
	}
	graphservice.RecordReadPredicate(readCtx)
	result, err := s.queryEngine.Execute(readCtx, queryengine.ExecutionContext{Transaction: tx, NegationSecurityView: recorder.DependencyView()}, prepared)
	if errors.Is(err, graphservice.ErrSnapshotExpired) {
		return nil, snapshotExpiredError(tx)
	}
	if err != nil {
		return nil, mapQueryEngineError(err)
	}
	if err := recheck(); err != nil {
		return nil, err
	}
	if current, err := s.sessions.GetTransaction(readCtx, tx.PrincipalID, tx.ID); err != nil {
		return nil, mapSessionError(err, "execute bounded query")
	} else if err := enforceReadContext(nil, tx.ID, current); err != nil {
		return nil, err
	} else if current.State != sessionmodel.TransactionStateActive {
		return nil, status.Error(codes.FailedPrecondition, "transaction is not active")
	}
	if err := s.checkBoundedCaller(readCtx, tx); err != nil {
		return nil, err
	}
	return &clientv1.ExecuteBoundedQueryResponse{Result: protoNeutralQueryResult(result), ReadMetadata: protoReadMetadata(recorder.Summary()), Diagnostics: protoQueryDiagnostics(result.Diagnostics)}, nil
}

func boundedStructuredStatement(q *clientv1.GraphQuery, pageSize int32, pageToken string) (querylogical.Statement, error) {
	if q.GetMatch().GetStart() == nil {
		return querylogical.Statement{}, status.Error(codes.InvalidArgument, "query.match.start is required")
	}
	remaining := 128
	if err := validateBoundedExpr(q.GetWhere(), 32, &remaining); err != nil {
		return querylogical.Statement{}, err
	}
	query := logicalQueryFromStructured(q, pageSize, pageToken)
	if !query.Predicate.ContainsNot() {
		return querylogical.Statement{}, status.Error(codes.InvalidArgument, "bounded query requires predicate NOT")
	}
	return querylogical.ReadStatement(query), nil
}

// Validate before lowering. Legacy lowering skips unset/unknown children and
// flattens booleans; neither is safe inside a negation.
func validateBoundedExpr(expr *clientv1.Expr, depth int, remaining *int) error {
	if depth == 0 || *remaining == 0 {
		return status.Error(codes.ResourceExhausted, "bounded predicate tree exceeds its size or depth limit")
	}
	*remaining = *remaining - 1
	invalid := status.Error(codes.InvalidArgument, "bounded query contains a missing or unknown predicate")
	if expr == nil || len(expr.ProtoReflect().GetUnknown()) != 0 {
		return invalid
	}
	var children []*clientv1.Expr
	switch v := expr.GetExpr().(type) {
	case *clientv1.Expr_Not:
		if v.Not == nil || len(v.Not.ProtoReflect().GetUnknown()) != 0 {
			return invalid
		}
		return validateBoundedExpr(v.Not.GetExpr(), depth-1, remaining)
	case *clientv1.Expr_And:
		if v.And == nil || len(v.And.ProtoReflect().GetUnknown()) != 0 {
			return invalid
		}
		children = v.And.GetExprs()
	case *clientv1.Expr_Or:
		if v.Or == nil || len(v.Or.ProtoReflect().GetUnknown()) != 0 {
			return invalid
		}
		children = v.Or.GetExprs()
	case *clientv1.Expr_PropertyEquals:
		if v.PropertyEquals != nil && v.PropertyEquals.GetValue().GetKind() != nil && len(v.PropertyEquals.ProtoReflect().GetUnknown()) == 0 && len(v.PropertyEquals.GetValue().ProtoReflect().GetUnknown()) == 0 {
			return nil
		}
		return invalid
	case *clientv1.Expr_PropertyExists:
		if v.PropertyExists != nil && len(v.PropertyExists.ProtoReflect().GetUnknown()) == 0 {
			return nil
		}
		return invalid
	case *clientv1.Expr_Null:
		if v.Null != nil && len(v.Null.ProtoReflect().GetUnknown()) == 0 {
			return nil
		}
		return invalid
	case *clientv1.Expr_HasTag:
		if v.HasTag != nil && len(v.HasTag.ProtoReflect().GetUnknown()) == 0 {
			return nil
		}
		return invalid
	case *clientv1.Expr_StringPredicate, *clientv1.Expr_Text, *clientv1.Expr_Semantic, *clientv1.Expr_LessThan, *clientv1.Expr_Between:
		return status.Error(codes.Unimplemented, "predicate kind is unsupported by bounded negation")
	default:
		return invalid
	}
	if len(children) == 0 {
		return invalid
	}
	for _, child := range children {
		if err := validateBoundedExpr(child, depth-1, remaining); err != nil {
			return err
		}
	}
	return nil
}

func structuredContainsNot(expr *clientv1.Expr) bool {
	pending := []*clientv1.Expr{expr}
	for len(pending) > 0 {
		last := len(pending) - 1
		expr, pending = pending[last], pending[:last]
		switch v := expr.GetExpr().(type) {
		case *clientv1.Expr_Not:
			return true
		case *clientv1.Expr_And:
			pending = append(pending, v.And.GetExprs()...)
		case *clientv1.Expr_Or:
			pending = append(pending, v.Or.GetExprs()...)
		}
	}
	return false
}
