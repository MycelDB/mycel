package engine

import (
	"context"
	"strconv"
	"strings"
	"time"

	querybinding "github.com/myceldb/mycel/internal/query/binding"
	queryexecution "github.com/myceldb/mycel/internal/query/execution"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
	queryphysical "github.com/myceldb/mycel/internal/query/physical"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

const (
	// PlannerName and PlannerVersion identify the extracted planner in neutral
	// and transport diagnostics.
	PlannerName    = "mycel-query-engine"
	PlannerVersion = "qrx11"
)

// Facade is the daemon-independent query engine boundary.
type Facade interface {
	Prepare(ctx context.Context, planning PlanningContext, statement querylogical.Statement) (PreparedQuery, error)
	Explain(ctx context.Context, planning PlanningContext, statement querylogical.Statement) (querylogical.Diagnostics, error)
	Execute(ctx context.Context, execution ExecutionContext, prepared PreparedQuery) (querylogical.Result, error)
}

// DomainPolicy and BindingLimits expose neutral binding inputs at the façade
// without making daemon adapters depend on binder implementation details.
type DomainPolicy = querybinding.DomainPolicy
type BindingLimits = querybinding.Limits

// PlanningContext contains request-scoped state needed to bind and plan a
// statement. The complete graph transaction is retained so a later physical
// plan can preserve snapshot and overlay visibility.
type PlanningContext struct {
	Transaction sessionmodel.GraphTransaction
	Schema      *schemamodel.DomainSchema
	Domain      DomainPolicy
	Limits      BindingLimits
	Parameters  map[string]querylogical.Value
}

// ExecutionContext contains state and work limits for one execution.
type ExecutionContext struct {
	Transaction sessionmodel.GraphTransaction
	Budget      WorkBudget
	Now         time.Time
	// NegationSecurityView binds bounded-read continuations to the caller's
	// verified authorization and graph visibility epochs. The caller rechecks
	// those epochs before returning the result.
	NegationSecurityView string
}

// WorkBudget is the shared bounded-runtime resource vocabulary.
type WorkBudget = queryexecution.Budget

// PreparedQuery is the stable handoff between preparation and execution.
type PreparedQuery struct {
	Statement        querylogical.Statement
	Binding          querybinding.BoundStatement
	Physical         queryphysical.Plan
	Planning         PlanningContext
	readViewIdentity string
}

// Engine implements the neutral query facade. Reads and mutations execute
// through their selected native physical plan.
type Engine struct {
	ports Ports
}

// New constructs a query engine from consumer-owned access ports.
func New(ports Ports) *Engine {
	return &Engine{ports: ports}
}

// Capabilities reports which access ports were supplied by composition.
func (e *Engine) Capabilities() CapabilitySet {
	if e == nil {
		return CapabilitySet{}
	}
	return CapabilitySet{
		BoundedNegation:    e.ports.NegationNodes != nil,
		EntityReads:        e.ports.Entities != nil,
		Traversals:         e.ports.Traversals != nil,
		Indexes:            e.ports.Indexes != nil,
		Catalog:            e.ports.Catalog != nil,
		SemanticCandidates: e.ports.SemanticCandidates != nil,
		Mutations:          e.ports.Mutations != nil,
	}
}

// Prepare binds and physically plans the neutral statement. Preparation is
// side-effect-free and invokes no access port.
func (e *Engine) Prepare(ctx context.Context, planning PlanningContext, statement querylogical.Statement) (PreparedQuery, error) {
	if err := contextQueryError("prepare query", ctx.Err()); err != nil {
		return PreparedQuery{}, err
	}
	bound, err := querybinding.Bind(statement, querybinding.Environment{
		Transaction: planning.Transaction,
		Schema:      planning.Schema,
		Domain:      planning.Domain,
		Limits:      planning.Limits,
		Parameters:  planning.Parameters,
	})
	if err != nil {
		return PreparedQuery{}, err
	}
	capabilities := e.Capabilities()
	physicalPlan, err := queryphysical.Build(bound, queryphysical.Environment{
		Schema:        planning.Schema,
		Domain:        planning.Domain,
		BindingLimits: planning.Limits,
		Capabilities: queryphysical.Capabilities{
			BoundedNegation: capabilities.BoundedNegation,
			EntityReads:     capabilities.EntityReads, Traversals: capabilities.Traversals,
			Indexes: capabilities.Indexes, SemanticCandidates: capabilities.SemanticCandidates,
			Mutations: capabilities.Mutations,
		},
	})
	if err != nil {
		return PreparedQuery{}, err
	}
	return PreparedQuery{Statement: statement, Binding: bound, Physical: physicalPlan, Planning: planning}, nil
}

// Explain prepares once and serializes that exact physical plan. Static plan
// diagnostics never contain runtime work counters.
func (e *Engine) Explain(ctx context.Context, planning PlanningContext, statement querylogical.Statement) (querylogical.Diagnostics, error) {
	prepared, err := e.Prepare(ctx, planning, statement)
	if err != nil {
		return querylogical.Diagnostics{}, err
	}
	diagnostics := queryphysical.Explain(prepared.Physical)
	diagnostics.Planner = PlannerName
	diagnostics.PlannerVersion = PlannerVersion
	return diagnostics, nil
}

// Execute runs the prepared native read or mutation plan.
func (e *Engine) Execute(ctx context.Context, execution ExecutionContext, prepared PreparedQuery) (querylogical.Result, error) {
	if err := contextQueryError("execute query", ctx.Err()); err != nil {
		return querylogical.Result{}, err
	}
	if prepared.Statement.Kind == querylogical.StatementMutation {
		return e.executeMutation(ctx, execution, prepared)
	}
	if prepared.Statement.Kind != querylogical.StatementRead || prepared.Statement.Read == nil {
		return querylogical.Result{}, querylogical.NewError(querylogical.ErrorInternal, "execute query", "prepared statement has no executable read plan", nil)
	}
	if execution.Transaction != prepared.Planning.Transaction {
		return querylogical.Result{}, querylogical.NewError(
			querylogical.ErrorInvalidQuery,
			"execute query",
			"execution transaction does not match the prepared transaction",
			nil,
		)
	}
	if execution.Now.IsZero() {
		execution.Now = time.Now()
	}
	budget := queryexecution.ResolveBudget(execution.Budget, physicalBudget(prepared.Physical))
	tracker, err := queryexecution.NewTracker(budget)
	if err != nil {
		return querylogical.Result{}, err
	}

	query := *prepared.Statement.Read
	if query.Predicate.ContainsNot() != (prepared.Physical.Family == queryphysical.FamilyBoundedNegation) {
		return querylogical.Result{}, querylogical.NewError(querylogical.ErrorUnsupportedPlan, "execute query", "predicate NOT requires a bounded complement plan", nil)
	}
	readViewIdentity, err := e.readViewIdentity(ctx, execution.Transaction)
	if err != nil {
		return querylogical.Result{}, err
	}
	prepared.readViewIdentity = readViewIdentity
	if prepared.Physical.Family == queryphysical.FamilyBoundedNegation && execution.NegationSecurityView != "" {
		prepared.readViewIdentity += ":security:" + execution.NegationSecurityView
	}
	cursor, err := decodeIndexedCursor(prepared)
	if err != nil {
		return querylogical.Result{}, err
	}
	execution.Transaction = indexedCursorSnapshotTransaction(execution.Transaction, cursor)
	prepared.Planning.Transaction = execution.Transaction
	pageRows := indexedPageRows(query, cursor)
	continuation := &executionContinuation{}
	var source queryexecution.Operator
	if pageRows == 0 {
		source = queryexecution.NewSliceSource([]queryexecution.BindingRow{}, budget.BatchSize, tracker)
	} else {
		source, err = e.indexedSource(ctx, execution, prepared, tracker, cursor, cursor.RowsReturned+int64(pageRows), continuation)
		if err != nil {
			return querylogical.Result{}, err
		}
		if !nativeTraversalFamily(prepared.Physical.Family) {
			source = queryexecution.NewNodePatternFilter(source, query.Start, prepared.Planning.Parameters, execution.Now, tracker)
		}
		if prepared.Physical.Family == queryphysical.FamilyBoundedNegation {
			source = queryexecution.NewFilter(source, prepared.Physical.ResidualPredicate, prepared.Planning.Parameters, execution.Now, tracker)
		}
	}
	originalQuery := query
	query = executionQuery(query, prepared.Physical, cursor)

	result, err := queryexecution.Shape(ctx, source, query, tracker, queryexecution.ShapeOptions{
		Parameters: prepared.Planning.Parameters,
		Now:        execution.Now,
	})
	if err != nil {
		// A graph page can detect an overlay generation change before shaping
		// reaches the normal post-execution check. Prefer a typed stale-cursor
		// result over surfacing that internal page-token rejection as a generic
		// dependency error.
		if execution.Transaction.Mode == sessionmodel.TransactionModeReadWrite && ctx.Err() == nil {
			if currentReadView, viewErr := e.readViewIdentity(ctx, execution.Transaction); viewErr == nil && currentReadView != readViewIdentity {
				return querylogical.Result{}, staleCursor("transaction overlay changed during query execution", nil)
			}
		}
		return querylogical.Result{}, err
	}
	currentReadView, viewErr := e.readViewIdentity(ctx, execution.Transaction)
	if viewErr != nil {
		return querylogical.Result{}, viewErr
	}
	if currentReadView != readViewIdentity {
		return querylogical.Result{}, staleCursor("transaction overlay changed during query execution", nil)
	}
	result.NextCursor = wrapIndexedNextCursor(prepared, result.NextCursor, continuation.semanticIdentity)
	if indexedQueryLimitExhausted(originalQuery, cursor, len(result.Rows)) {
		result.NextCursor = ""
	}
	result.Diagnostics = mergeRuntimeDiagnostics(queryphysical.Explain(prepared.Physical), result.Diagnostics)
	if prepared.Physical.Family == queryphysical.FamilyIndexedSubtree {
		result.Diagnostics.RootCount = result.Diagnostics.RowsReturned
	}
	result.Diagnostics.Planner = PlannerName
	result.Diagnostics.PlannerVersion = PlannerVersion
	return result, nil
}

func physicalBudget(plan queryphysical.Plan) queryexecution.Budget {
	return queryexecution.Budget{
		MaxCandidates: plan.Limits.MaxCandidates, MaxIndexEntries: plan.Limits.MaxIndexEntries,
		MaxStartNodes: plan.Limits.MaxStartNodes, MaxNodesLoaded: plan.Limits.MaxNodesLoaded, MaxEdgesLoaded: plan.Limits.MaxEdgesLoaded,
		MaxAdjacencyCalls: plan.Limits.MaxAdjacencyCalls, MaxIntermediateRows: plan.Limits.MaxIntermediateRows,
		MaxOutputRows: plan.Limits.MaxOutputRows, MaxMemoryBytes: plan.Limits.MaxMemoryBytes,
		MaxSemanticCandidates: plan.Limits.MaxSemanticCandidates, MaxVectorsScored: plan.Limits.MaxVectorsScored,
		MaxAuthoritativeVectorBytes: plan.Limits.MaxAuthoritativeVectorBytes, MaxTraversalDepth: plan.Limits.MaxTraversalDepth,
	}
}

func indexedQueryLimitExhausted(query querylogical.Query, cursor indexedCursor, returnedRows int) bool {
	if query.Page.Limit <= 0 {
		return false
	}
	return int64(returnedRows) >= indexedQueryLimitRemaining(query, cursor)
}

func indexedQueryLimitRemaining(query querylogical.Query, cursor indexedCursor) int64 {
	priorRows := cursor.RowsReturned
	if cursor.Mode == cursorModeOutput {
		priorRows = int64(cursor.OutputOffset)
	}
	return query.Page.Limit - priorRows
}

func indexedPageRows(query querylogical.Query, cursor indexedCursor) int {
	pageSize := int(query.Page.Size)
	if pageSize <= 0 || pageSize > 500 {
		pageSize = 500
	}
	if query.Page.Limit <= 0 {
		return pageSize
	}
	remaining := indexedQueryLimitRemaining(query, cursor)
	if remaining <= 0 {
		return 0
	}
	if remaining < int64(pageSize) {
		return int(remaining)
	}
	return pageSize
}

func executionQuery(query querylogical.Query, plan queryphysical.Plan, cursor indexedCursor) querylogical.Query {
	query.Predicate = plan.ResidualPredicate
	if plan.Family == queryphysical.FamilyBoundedNegation {
		// Already evaluated by the complement operator, before result shaping.
		query.Predicate = nil
	}
	if plan.Family == queryphysical.FamilyIndexedSubtree {
		pageSize := query.Page.Size
		if pageSize <= 0 || pageSize > 500 {
			pageSize = 500
		}
		if query.Page.Limit > 0 {
			remaining := indexedQueryLimitRemaining(query, cursor)
			if remaining <= 0 {
				pageSize = 0
			} else if remaining < int64(pageSize) {
				pageSize = int32(remaining)
			}
		}
		query.Page.Size = pageSize
		query.Page.Limit = 0
	}
	if (plan.Family == queryphysical.FamilyIndexedOrder || plan.Family == queryphysical.FamilyIndexedSubtree) && len(query.Aggregates) == 0 {
		query.OrderBy = nil
	}
	if cursor.Mode == cursorModeSource {
		if query.Page.Cursor != "" {
			query.Page.Offset = 0
		}
		query.Page.Cursor = ""
		if query.Page.Limit > 0 && plan.Family != queryphysical.FamilyIndexedSubtree {
			query.Page.Limit -= cursor.RowsReturned
			if query.Page.Limit < 0 {
				query.Page.Limit = 0
			}
		}
		return query
	}
	query.Page.Cursor = strconv.Itoa(cursor.OutputOffset)
	return query
}

func wrapIndexedNextCursor(prepared PreparedQuery, next string, semanticIdentity string) string {
	if next == "" || strings.HasPrefix(next, indexedCursorPrefix) {
		return next
	}
	offset, err := strconv.Atoi(next)
	if err != nil || offset < 0 {
		return ""
	}
	return encodeIndexedCursor(prepared, indexedCursor{Mode: cursorModeOutput, OutputOffset: offset, RowsReturned: int64(offset), SemanticIdentity: semanticIdentity})
}

func mergeRuntimeDiagnostics(plan querylogical.Diagnostics, runtime querylogical.Diagnostics) querylogical.Diagnostics {
	plan.ExplainOnly = false
	plan.IndexEntriesScanned = runtime.IndexEntriesScanned
	plan.NodesLoaded = runtime.NodesLoaded
	plan.EdgesLoaded = runtime.EdgesLoaded
	plan.RowsScanned = runtime.RowsScanned
	plan.RowsProduced = runtime.RowsProduced
	plan.RowsReturned = runtime.RowsReturned
	plan.CandidateCount = runtime.CandidateCount
	plan.AdjacencyScanCalls = runtime.AdjacencyScanCalls
	plan.NodeReadCalls = runtime.NodeReadCalls
	plan.RootCount = runtime.RootCount
	plan.Truncated = runtime.Truncated
	plan.TruncationReason = runtime.TruncationReason
	plan.IntermediateRows = runtime.IntermediateRows
	plan.PeakMemoryBytes = runtime.PeakMemoryBytes
	plan.RetainedMemoryBytes = runtime.RetainedMemoryBytes
	plan.TraversalDepth = runtime.TraversalDepth
	plan.ExecutionMillis = runtime.ExecutionMillis
	return plan
}

func (e *Engine) readViewIdentity(ctx context.Context, tx sessionmodel.GraphTransaction) (string, error) {
	if err := contextQueryError("read query view identity", ctx.Err()); err != nil {
		return "", err
	}
	if tx.Mode != sessionmodel.TransactionModeReadWrite {
		return "0", nil
	}
	if e.ports.Entities == nil {
		return "", querylogical.NewError(querylogical.ErrorInternal, "read query view identity", "entity reader is required", nil)
	}
	identity, err := e.ports.Entities.ReadViewIdentity(ctx, tx)
	if contextErr := ctx.Err(); contextErr != nil {
		return "", contextQueryError("read query view identity", contextErr)
	}
	if err != nil {
		return "", err
	}
	return identity, nil
}

func contextQueryError(operation string, err error) error {
	if err == nil {
		return nil
	}
	return querylogical.NewError(querylogical.ErrorCanceled, operation, "query context canceled", err)
}
