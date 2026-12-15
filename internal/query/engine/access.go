package engine

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	graph "github.com/myceldb/mycel/internal/graph/model"
	graphquery "github.com/myceldb/mycel/internal/graph/query"
	queryexecution "github.com/myceldb/mycel/internal/query/execution"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
	queryphysical "github.com/myceldb/mycel/internal/query/physical"
	schemacompile "github.com/myceldb/mycel/internal/schema/compile"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

type executionContinuation struct {
	semanticIdentity  string
	retrievalStateID  string
	newRetrievalState bool
}

func (e *Engine) indexedSource(ctx context.Context, execution ExecutionContext, prepared PreparedQuery, tracker *queryexecution.Tracker, cursor indexedCursor, nextRowsReturned int64, continuation *executionContinuation) (queryexecution.Operator, error) {
	access := prepared.Physical.Access
	batchSize := tracker.Limits().BatchSize
	if requested := int(prepared.Statement.Read.Page.Size) + 1; prepared.Statement.Read.Page.Size > 0 && requested < batchSize {
		batchSize = requested
	}
	if prepared.Physical.Family == queryphysical.FamilyIndexedSubtree && prepared.Statement.Read.Page.Limit > 0 {
		remaining := prepared.Statement.Read.Page.Limit - cursor.RowsReturned
		if cursor.Mode == cursorModeOutput {
			remaining = prepared.Statement.Read.Page.Limit - int64(cursor.OutputOffset)
		}
		if remaining > 0 {
			if requested := int(remaining) + 1; requested < batchSize {
				batchSize = requested
			}
		}
	} else if prepared.Statement.Read.Page.Limit > 0 {
		remaining := prepared.Statement.Read.Page.Limit - int64(cursor.OutputOffset)
		canClamp := cursor.Mode == cursorModeOutput
		if cursor.Mode == cursorModeSource && cursor.Version == 0 && cursor.StartIndex == 0 && cursor.PageCursor == "" && cursor.PageOffset == 0 && cursor.RowsReturned == 0 {
			// A first request whose complete query limit fits in this response
			// cannot emit a continuation, so no source-page checkpoint depends
			// on the smaller access page size.
			remaining = prepared.Statement.Read.Page.Limit
			responseSize := prepared.Statement.Read.Page.Size
			if responseSize <= 0 || responseSize > 500 {
				responseSize = 500
			}
			canClamp = prepared.Statement.Read.Page.Limit <= int64(responseSize)
		}
		if canClamp && remaining > 0 && remaining < int64(batchSize) {
			batchSize = int(remaining)
		}
	}
	checkpoint := sourceCheckpointEncoder(prepared, cursor, nextRowsReturned)
	resumeCursor, resumeOffset := "", 0
	resuming := false
	if cursor.Mode == cursorModeSource {
		resumeCursor, resumeOffset = cursor.PageCursor, cursor.PageOffset
		resuming = cursor.Version > 0 || cursor.StartIndex > 0 || resumeCursor != "" || resumeOffset > 0 || cursor.RowsReturned > 0
		if resumeOffset >= batchSize {
			return nil, staleCursor("source cursor offset exceeds the indexed page size", nil)
		}
	}

	switch prepared.Physical.Family {
	case queryphysical.FamilyBoundedNegation:
		if e.ports.NegationNodes == nil || execution.Transaction.Mode != sessionmodel.TransactionModeReadOnly ||
			access.Kind != queryphysical.AccessNodeIDs || len(access.NodeIDs) == 0 || len(access.NodeIDs) > queryphysical.MaxNegationNodes ||
			!prepared.Physical.ResidualPredicate.ContainsNot() {
			return nil, querylogical.NewError(querylogical.ErrorUnsupportedPlan, "execute query", "bounded predicate NOT requires a finite point-lookup source", nil)
		}
		limits := tracker.Limits()
		count := int64(len(access.NodeIDs))
		if count > limits.MaxIndexEntries || count > limits.MaxNodesLoaded || count > limits.MaxCandidates {
			return nil, querylogical.NewError(querylogical.ErrorResourceExhausted, "execute query", "node ID universe exceeds the query budget", nil)
		}
		reader := e.negationNodePageReader(execution, access.NodeIDs)
		return queryexecution.NewPagedNodeSource(access.StartAlias, reader, checkpoint, resumeCursor, resumeOffset, resuming, batchSize, tracker), nil
	case queryphysical.FamilyNodeIDLookup:
		reader := e.nodeIDPageReader(execution, access.NodeIDs)
		return queryexecution.NewPagedNodeSource(access.StartAlias, reader, checkpoint, resumeCursor, resumeOffset, resuming, batchSize, tracker), nil
	case queryphysical.FamilyLabelIndex:
		label := access.Labels[0]
		reader := func(ctx context.Context, limit int, cursor string) (queryexecution.NodePage, error) {
			nodes, next, stats, err := e.ports.Indexes.ScanLabel(ctx, execution.Transaction, graphquery.LabelScan{Label: label, Limit: limit, Cursor: cursor})
			return executionNodePage(nodes, next, stats), err
		}
		return queryexecution.NewPagedNodeSource(access.StartAlias, reader, checkpoint, resumeCursor, resumeOffset, resuming, batchSize, tracker), nil
	case queryphysical.FamilyIndexedEquality, queryphysical.FamilyIndexedOrder:
		if err := e.configureIndexes(ctx, execution.Transaction, prepared); err != nil {
			return nil, err
		}
		reader, err := e.orderedPageReader(execution, prepared, access)
		if err != nil {
			return nil, err
		}
		return queryexecution.NewPagedNodeSource(access.StartAlias, reader, checkpoint, resumeCursor, resumeOffset, resuming, batchSize, tracker), nil
	case queryphysical.FamilyTagIndex:
		return e.tagSetSource(execution, prepared, tracker, false)
	case queryphysical.FamilyIndexedPredicate:
		if err := e.configureIndexes(ctx, execution.Transaction, prepared); err != nil {
			return nil, err
		}
		return e.predicateSetSource(execution, prepared, tracker, false)
	case queryphysical.FamilySemantic:
		return e.semanticSource(execution, prepared, tracker, cursor, nextRowsReturned, resumeCursor, resumeOffset, resuming, batchSize, continuation)
	case queryphysical.FamilyLexicalRetrieval, queryphysical.FamilyVectorRetrieval, queryphysical.FamilyProfileRetrieval:
		return e.retrievalSource(ctx, execution, prepared, tracker, cursor, continuation)
	case queryphysical.FamilyIndexedAdjacency:
		return e.adjacencySource(execution, prepared, tracker, cursor, nextRowsReturned, batchSize)
	case queryphysical.FamilyIndexedPath:
		return e.pathSource(ctx, execution, prepared, tracker, batchSize)
	case queryphysical.FamilyIndexedSubtree:
		return e.subtreeSource(ctx, execution, prepared, tracker, checkpoint, resumeCursor, resumeOffset, resuming, batchSize)
	case queryphysical.FamilyBoundedFullScan:
		return e.broadScanSource(execution, prepared, tracker, checkpoint, resumeCursor, resumeOffset, resuming, batchSize)
	default:
		return nil, querylogical.NewError(querylogical.ErrorInternal, "execute query", fmt.Sprintf("physical family %q has no access operator", prepared.Physical.Family), nil)
	}
}

func sourceCheckpointEncoder(prepared PreparedQuery, cursor indexedCursor, nextRowsReturned int64) queryexecution.PageCheckpointEncoder {
	if cursor.Mode == cursorModeOutput || !nativeSourceCursorSupported(prepared) {
		return nil
	}
	return func(pageCursor string, offset int) string {
		return encodeIndexedCursor(prepared, indexedCursor{
			Mode: cursorModeSource, PageCursor: pageCursor, PageOffset: offset,
			RowsReturned: nextRowsReturned,
		})
	}
}

func nativeSourceCursorSupported(prepared PreparedQuery) bool {
	if prepared.Statement.Read == nil || !sourceCursorSafe(*prepared.Statement.Read, prepared.Physical) {
		return false
	}
	switch prepared.Physical.Family {
	case queryphysical.FamilyNodeIDLookup, queryphysical.FamilyBoundedNegation, queryphysical.FamilyLabelIndex,
		queryphysical.FamilyIndexedAdjacency, queryphysical.FamilyIndexedEquality,
		queryphysical.FamilyIndexedOrder, queryphysical.FamilyIndexedSubtree,
		queryphysical.FamilySemantic:
		return true
	case queryphysical.FamilyBoundedFullScan:
		return len(prepared.Statement.Read.Steps) == 0
	default:
		return false
	}
}

func sourceCursorSafe(query querylogical.Query, plan queryphysical.Plan) bool {
	if query.Distinct || len(query.Aggregates) != 0 {
		return false
	}
	return len(query.OrderBy) == 0 || plan.Family == queryphysical.FamilyIndexedOrder || plan.Family == queryphysical.FamilyIndexedSubtree
}

func nativeTraversalFamily(family queryphysical.Family) bool {
	switch family {
	case queryphysical.FamilyIndexedAdjacency, queryphysical.FamilyIndexedPath, queryphysical.FamilyIndexedSubtree, queryphysical.FamilyBoundedFullScan:
		return true
	default:
		return false
	}
}

func (e *Engine) broadScanSource(execution ExecutionContext, prepared PreparedQuery, tracker *queryexecution.Tracker, checkpoint queryexecution.PageCheckpointEncoder, resumeCursor string, resumeOffset int, resuming bool, batchSize int) (queryexecution.Operator, error) {
	query := *prepared.Statement.Read
	if len(query.Steps) != len(prepared.Physical.Access.Steps) {
		return nil, querylogical.NewError(querylogical.ErrorInternal, "execute broad scan", "logical and physical traversal steps do not match", nil)
	}
	rootBatchSize := batchSize
	if len(query.Steps) > 0 {
		// Pull a single root at a time so satisfying a LIMIT closes the scan
		// before another root page is requested or expanded. Adjacency access
		// retains the caller's finite batch size.
		rootBatchSize = 1
	}
	reader := func(ctx context.Context, limit int, cursor string) (queryexecution.NodePage, error) {
		nodes, next, stats, err := e.ports.Entities.ScanNodes(ctx, execution.Transaction, graphquery.NodeScan{Limit: limit, Cursor: cursor, ExamineLimit: limit})
		return queryexecution.NodePage{
			Nodes: nodes, NextCursor: next,
			IndexEntries: int64(stats.IndexEntriesScanned), NodesLoaded: int64(stats.NodesLoaded),
		}, err
	}
	var source queryexecution.Operator = queryexecution.NewNodeScan(
		query.Start.Alias, reader, checkpoint, resumeCursor, resumeOffset, resuming, rootBatchSize, tracker,
	)
	source = queryexecution.NewNodePatternFilter(source, query.Start, prepared.Planning.Parameters, execution.Now, tracker)
	if prepared.Physical.PushedPredicate != nil {
		source = queryexecution.NewFilter(source, prepared.Physical.PushedPredicate, prepared.Planning.Parameters, execution.Now, tracker)
	}
	if len(query.Steps) == 0 {
		return source, nil
	}
	source = queryexecution.NewStartNodeLimit(source, tracker)
	nodeReader := func(ctx context.Context, nodeID string) (graph.Node, error) {
		return e.ports.Entities.GetNode(ctx, execution.Transaction, nodeID)
	}
	steps := make([]querylogical.Step, 0, len(query.Steps))
	readers := make([]queryexecution.TraversalEdgePageReader, 0, len(query.Steps))
	for index, logicalStep := range query.Steps {
		step := resolvedTraversalStep(logicalStep, prepared.Physical.Access.Steps[index])
		steps = append(steps, step)
		readers = append(readers, e.traversalEdgeReader(execution, step))
	}
	if broadCollectTraversal(query) {
		return queryexecution.NewCollectExpand(
			source, query.Start.Alias, steps, readers, nodeReader, batchSize,
			prepared.Planning.Parameters, execution.Now, tracker,
		), nil
	}
	currentAlias := query.Start.Alias
	edgeRows := structuredEdgeRowTraversal(query)
	for index, step := range steps {
		expansion := queryexecution.NewPathExpand(
			source, currentAlias, step, query.PathAlias, readers[index], nodeReader,
			batchSize, prepared.Planning.Parameters, execution.Now, tracker,
		)
		if queryProjectsTree(query, step.Target.Alias) {
			expansion.WithTargetTree()
		}
		if edgeRows {
			expansion.WithNodeRevisits()
		}
		source = expansion
		currentAlias = step.Target.Alias
	}
	return source, nil
}

func queryProjectsTree(query querylogical.Query, alias string) bool {
	for _, projection := range query.Returns {
		if projection.Kind == querylogical.ProjectionTree && projection.Alias == alias {
			return true
		}
	}
	return false
}

func structuredEdgeRowTraversal(query querylogical.Query) bool {
	if strings.TrimSpace(query.PathAlias) != "" {
		return false
	}
	for _, step := range query.Steps {
		if strings.TrimSpace(step.Edge.Alias) != "" {
			return true
		}
	}
	return false
}

func broadCollectTraversal(query querylogical.Query) bool {
	return query.Source == querylogical.SourceStructured && strings.TrimSpace(query.PathAlias) == "" && len(query.Steps) > 0 && !structuredEdgeRowTraversal(query)
}

func (e *Engine) adjacencySource(execution ExecutionContext, prepared PreparedQuery, tracker *queryexecution.Tracker, cursor indexedCursor, nextRowsReturned int64, batchSize int) (queryexecution.Operator, error) {
	query := *prepared.Statement.Read
	if len(query.Steps) != 1 || len(prepared.Physical.Access.Steps) != 1 {
		return nil, querylogical.NewError(querylogical.ErrorInternal, "execute adjacency query", "adjacency plan requires one traversal step", nil)
	}
	step := resolvedTraversalStep(query.Steps[0], prepared.Physical.Access.Steps[0])
	edgeReader := e.traversalEdgeReader(execution, step)
	nodeReader := func(ctx context.Context, nodeID string) (graph.Node, error) {
		return e.ports.Entities.GetNode(ctx, execution.Transaction, nodeID)
	}
	var checkpoint queryexecution.AdjacencyCheckpointEncoder
	if cursor.Mode != cursorModeOutput && nativeSourceCursorSupported(prepared) {
		checkpoint = func(startIndex int, pageCursor string, pageOffset int) string {
			return encodeIndexedCursor(prepared, indexedCursor{
				Mode: cursorModeSource, StartIndex: startIndex, PageCursor: pageCursor,
				PageOffset: pageOffset, RowsReturned: nextRowsReturned,
			})
		}
	}
	resuming := cursor.Mode == cursorModeSource && (cursor.Version > 0 || cursor.StartIndex > 0 || cursor.PageCursor != "" || cursor.PageOffset > 0 || cursor.RowsReturned > 0)
	return queryexecution.NewAdjacencySource(
		query.Start.Alias, query.Start, step, prepared.Physical.Access.NodeIDs,
		nodeReader, edgeReader, checkpoint, cursor.StartIndex, cursor.PageCursor,
		cursor.PageOffset, resuming, batchSize, prepared.Planning.Parameters, execution.Now, tracker,
	), nil
}

func (e *Engine) pathSource(ctx context.Context, execution ExecutionContext, prepared PreparedQuery, tracker *queryexecution.Tracker, batchSize int) (queryexecution.Operator, error) {
	query := *prepared.Statement.Read
	if len(query.Steps) == 0 || len(query.Steps) != len(prepared.Physical.Access.Steps) {
		return nil, querylogical.NewError(querylogical.ErrorInternal, "execute indexed path", "path plan has incompatible traversal steps", nil)
	}
	source, startNodesAccounted, err := e.pathStartSource(ctx, execution, prepared, tracker, batchSize)
	if err != nil {
		return nil, err
	}
	source = queryexecution.NewNodePatternFilter(source, query.Start, prepared.Planning.Parameters, execution.Now, tracker)
	if !startNodesAccounted {
		source = queryexecution.NewStartNodeLimit(source, tracker)
	}
	currentAlias := query.Start.Alias
	edgeRows := structuredEdgeRowTraversal(query)
	for index, logicalStep := range query.Steps {
		step := resolvedTraversalStep(logicalStep, prepared.Physical.Access.Steps[index])
		edgeReader := e.traversalEdgeReader(execution, step)
		nodeReader := func(ctx context.Context, nodeID string) (graph.Node, error) {
			return e.ports.Entities.GetNode(ctx, execution.Transaction, nodeID)
		}
		expansion := queryexecution.NewPathExpand(source, currentAlias, step, query.PathAlias, edgeReader, nodeReader, batchSize, prepared.Planning.Parameters, execution.Now, tracker)
		if queryProjectsTree(query, step.Target.Alias) {
			expansion.WithTargetTree()
		}
		if edgeRows {
			expansion.WithNodeRevisits()
		}
		source = expansion
		currentAlias = step.Target.Alias
	}
	return source, nil
}

func (e *Engine) pathStartSource(ctx context.Context, execution ExecutionContext, prepared PreparedQuery, tracker *queryexecution.Tracker, batchSize int) (queryexecution.Operator, bool, error) {
	access := prepared.Physical.Access
	switch access.Kind {
	case queryphysical.AccessNodeIDs:
		return queryexecution.NewPagedNodeSource(access.StartAlias, e.nodeIDPageReader(execution, access.NodeIDs), nil, "", 0, false, batchSize, tracker).WithStartNodeBudget(false), true, nil
	case queryphysical.AccessLabel:
		label := access.Labels[0]
		reader := func(ctx context.Context, limit int, cursor string) (queryexecution.NodePage, error) {
			nodes, next, stats, err := e.ports.Indexes.ScanLabel(ctx, execution.Transaction, graphquery.LabelScan{Label: label, Limit: limit, Cursor: cursor})
			return executionNodePage(nodes, next, stats), err
		}
		return queryexecution.NewPagedNodeSource(access.StartAlias, reader, nil, "", 0, false, batchSize, tracker).WithStartNodeBudget(false), true, nil
	case queryphysical.AccessTag:
		source, err := e.tagSetSource(execution, prepared, tracker, true)
		return source, true, err
	case queryphysical.AccessCompoundProperty:
		if err := e.configureIndexes(ctx, execution.Transaction, prepared); err != nil {
			return nil, false, err
		}
		source, err := e.predicateSetSource(execution, prepared, tracker, true)
		return source, true, err
	default:
		return nil, false, querylogical.NewError(querylogical.ErrorInternal, "execute indexed path", "unsupported indexed path start access", nil)
	}
}

func (e *Engine) subtreeSource(ctx context.Context, execution ExecutionContext, prepared PreparedQuery, tracker *queryexecution.Tracker, checkpoint queryexecution.PageCheckpointEncoder, resumeCursor string, resumeOffset int, resuming bool, batchSize int) (queryexecution.Operator, error) {
	query := *prepared.Statement.Read
	if len(query.Steps) != 1 || len(prepared.Physical.Access.Steps) != 1 {
		return nil, querylogical.NewError(querylogical.ErrorInternal, "execute indexed subtree", "subtree plan requires one traversal step", nil)
	}
	if err := e.configureIndexes(ctx, execution.Transaction, prepared); err != nil {
		return nil, err
	}
	reader, err := e.orderedPageReader(execution, prepared, prepared.Physical.Access)
	if err != nil {
		return nil, err
	}
	// Pull one subtree root at a time so node capacity remains available for
	// that root's descendants and capacity exhaustion stops at a root boundary.
	var source queryexecution.Operator = queryexecution.NewPagedNodeSource(query.Start.Alias, reader, checkpoint, resumeCursor, resumeOffset, resuming, 1, tracker).WithStartNodeBudget(true)
	source = queryexecution.NewNodePatternFilter(source, query.Start, prepared.Planning.Parameters, execution.Now, tracker)
	step := resolvedTraversalStep(query.Steps[0], prepared.Physical.Access.Steps[0])
	edgeReader := e.traversalEdgeReader(execution, step)
	nodeReader := func(ctx context.Context, nodeID string) (graph.Node, error) {
		return e.ports.Entities.GetNode(ctx, execution.Transaction, nodeID)
	}
	return queryexecution.NewSubtreeExpand(
		source, query.Start.Alias, step, edgeReader, nodeReader, batchSize,
		prepared.Planning.Parameters, execution.Now, tracker,
	), nil
}

func resolvedTraversalStep(step querylogical.Step, access queryphysical.TraversalStep) querylogical.Step {
	step.Depth = querylogical.DepthBounds{Min: access.MinDepth, Max: access.MaxDepth}
	return step
}

func (e *Engine) traversalEdgeReader(execution ExecutionContext, step querylogical.Step) queryexecution.TraversalEdgePageReader {
	if step.Edge.Direction == querylogical.DirectionUndirected {
		return e.undirectedTraversalEdgeReader(execution, step)
	}
	direction := graphquery.AdjacencyDirectionOut
	if step.Edge.Direction == querylogical.DirectionIncoming {
		direction = graphquery.AdjacencyDirectionIn
	}
	return func(ctx context.Context, nodeID string, limit int, cursor string) (queryexecution.TraversalEdgePage, error) {
		edges, next, stats, err := e.ports.Traversals.ScanAdjacency(ctx, execution.Transaction, graphquery.AdjacencyScan{
			NodeID: nodeID, Label: step.Edge.Labels[0], Direction: direction, Limit: limit, Cursor: cursor,
			ExamineLimit: dependencyExamineLimit(limit),
		})
		return queryexecution.TraversalEdgePage{
			Edges: edges, NextCursor: next, IndexEntries: int64(stats.IndexEntriesScanned), EdgesLoaded: int64(stats.EdgesLoaded),
		}, indexedDependencyError(ctx, "scan adjacency", err)
	}
}

const undirectedAdjacencyCursorPrefix = "undirected1:"

type undirectedAdjacencyCursor struct {
	Direction graphquery.AdjacencyDirection `json:"direction"`
	Cursor    string                        `json:"cursor,omitempty"`
}

func (e *Engine) undirectedTraversalEdgeReader(execution ExecutionContext, step querylogical.Step) queryexecution.TraversalEdgePageReader {
	return func(ctx context.Context, nodeID string, limit int, cursor string) (queryexecution.TraversalEdgePage, error) {
		state, err := decodeUndirectedAdjacencyCursor(cursor)
		if err != nil {
			return queryexecution.TraversalEdgePage{}, err
		}
		edges, next, stats, err := e.ports.Traversals.ScanAdjacency(ctx, execution.Transaction, graphquery.AdjacencyScan{
			NodeID: nodeID, Label: step.Edge.Labels[0], Direction: state.Direction, Limit: limit, Cursor: state.Cursor,
			ExamineLimit: dependencyExamineLimit(limit),
		})
		if err != nil {
			return queryexecution.TraversalEdgePage{}, indexedDependencyError(ctx, "scan undirected adjacency", err)
		}
		if state.Direction == graphquery.AdjacencyDirectionIn {
			filtered := edges[:0]
			for _, edge := range edges {
				// A self-loop is present in both directional indexes. Emit it from
				// the outgoing phase only while preserving distinct parallel edges.
				if edge.FromID == edge.ToID && edge.FromID.String() == nodeID {
					continue
				}
				filtered = append(filtered, edge)
			}
			edges = filtered
		}
		nextState := ""
		if next != "" {
			nextState = encodeUndirectedAdjacencyCursor(undirectedAdjacencyCursor{Direction: state.Direction, Cursor: next})
		} else if state.Direction == graphquery.AdjacencyDirectionOut {
			nextState = encodeUndirectedAdjacencyCursor(undirectedAdjacencyCursor{Direction: graphquery.AdjacencyDirectionIn})
		}
		return queryexecution.TraversalEdgePage{
			Edges: edges, NextCursor: nextState,
			IndexEntries: int64(stats.IndexEntriesScanned), EdgesLoaded: int64(stats.EdgesLoaded),
		}, nil
	}
}

func decodeUndirectedAdjacencyCursor(cursor string) (undirectedAdjacencyCursor, error) {
	if cursor == "" {
		return undirectedAdjacencyCursor{Direction: graphquery.AdjacencyDirectionOut}, nil
	}
	if !strings.HasPrefix(cursor, undirectedAdjacencyCursorPrefix) {
		return undirectedAdjacencyCursor{}, staleCursor("undirected adjacency cursor is malformed", nil)
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(cursor, undirectedAdjacencyCursorPrefix))
	if err != nil {
		return undirectedAdjacencyCursor{}, staleCursor("undirected adjacency cursor is malformed", err)
	}
	var state undirectedAdjacencyCursor
	if err := json.Unmarshal(payload, &state); err != nil {
		return undirectedAdjacencyCursor{}, staleCursor("undirected adjacency cursor is malformed", err)
	}
	if state.Direction != graphquery.AdjacencyDirectionOut && state.Direction != graphquery.AdjacencyDirectionIn {
		return undirectedAdjacencyCursor{}, staleCursor("undirected adjacency cursor direction is invalid", nil)
	}
	return state, nil
}

func encodeUndirectedAdjacencyCursor(cursor undirectedAdjacencyCursor) string {
	payload, _ := json.Marshal(cursor)
	return undirectedAdjacencyCursorPrefix + base64.RawURLEncoding.EncodeToString(payload)
}

func (e *Engine) nodeIDPageReader(execution ExecutionContext, ids []string) queryexecution.NodePageReader {
	return func(ctx context.Context, limit int, cursor string) (queryexecution.NodePage, error) {
		start, err := boundedPosition(cursor, len(ids))
		if err != nil {
			return queryexecution.NodePage{}, err
		}
		end := start + limit
		if end > len(ids) {
			end = len(ids)
		}
		nodes := make([]graph.Node, 0, end-start)
		for _, id := range ids[start:end] {
			node, err := e.ports.Entities.GetNode(ctx, execution.Transaction, id)
			if err != nil {
				return queryexecution.NodePage{}, err
			}
			nodes = append(nodes, node)
		}
		next := ""
		if end < len(ids) {
			next = strconv.Itoa(end)
		}
		return queryexecution.NodePage{Nodes: nodes, NextCursor: next, NodesLoaded: int64(len(nodes)), NodeReadCalls: int64(len(nodes))}, nil
	}
}

func (e *Engine) negationNodePageReader(execution ExecutionContext, ids []string) queryexecution.NodePageReader {
	return func(ctx context.Context, limit int, cursor string) (queryexecution.NodePage, error) {
		start, err := boundedPosition(cursor, len(ids))
		if err != nil {
			return queryexecution.NodePage{}, err
		}
		end := min(start+limit, len(ids))
		nodes := make([]graph.Node, 0, end-start)
		for _, id := range ids[start:end] {
			if err := ctx.Err(); err != nil {
				return queryexecution.NodePage{}, err
			}
			node, found, err := e.ports.NegationNodes.LookupNode(ctx, execution.Transaction, id)
			if err != nil {
				return queryexecution.NodePage{}, err
			}
			if found {
				if node.ID.String() != id || node.DomainID.String() != execution.Transaction.DomainID {
					return queryexecution.NodePage{}, querylogical.NewError(querylogical.ErrorDependencyFailure, "lookup node", "point lookup returned a node outside the requested identity or domain", nil)
				}
				nodes = append(nodes, node)
			}
		}
		next := ""
		if end < len(ids) {
			next = strconv.Itoa(end)
		}
		return queryexecution.NodePage{Nodes: nodes, NextCursor: next, IndexEntries: int64(end - start), NodesLoaded: int64(len(nodes)), NodeReadCalls: int64(end - start)}, nil
	}
}

func (e *Engine) orderedPageReader(execution ExecutionContext, prepared PreparedQuery, access queryphysical.AccessPath) (queryexecution.NodePageReader, error) {
	low, hasLow, lowExclusive, err := executionBound(access.Low, prepared.Planning.Parameters, execution.Now)
	if err != nil {
		return nil, err
	}
	high, hasHigh, highExclusive, err := executionBound(access.High, prepared.Planning.Parameters, execution.Now)
	if err != nil {
		return nil, err
	}
	direction := schemamodel.IndexSortDirectionAsc
	if len(prepared.Statement.Read.OrderBy) > 0 && prepared.Statement.Read.OrderBy[0].Direction == querylogical.SortDescending {
		direction = schemamodel.IndexSortDirectionDesc
	}
	return func(ctx context.Context, limit int, cursor string) (queryexecution.NodePage, error) {
		nodes, next, stats, err := e.ports.Indexes.ScanNodePropertyOrdered(ctx, execution.Transaction, graphquery.OrderedNodePropertyScan{
			IndexName: access.Index, Direction: direction, Limit: limit, Cursor: cursor, ExamineLimit: dependencyExamineLimit(limit),
			HasLow: hasLow, Low: low, LowExclusive: lowExclusive,
			HasHigh: hasHigh, High: high, HighExclusive: highExclusive,
		})
		return executionNodePage(nodes, next, stats), indexedDependencyError(ctx, "scan ordered node property", err)
	}, nil
}

func executionBound(bound *queryphysical.Bound, parameters map[string]querylogical.Value, now time.Time) (any, bool, bool, error) {
	if bound == nil {
		return nil, false, false, nil
	}
	value, err := queryexecution.StaticValue(bound.Value, parameters, now)
	if err != nil {
		return nil, false, false, err
	}
	return value, true, !bound.Inclusive, nil
}

func executionNodePage(nodes []graph.Node, next string, stats graphquery.IndexedReadStats) queryexecution.NodePage {
	return queryexecution.NodePage{
		Nodes: nodes, NextCursor: next,
		IndexEntries: int64(stats.IndexEntriesScanned), NodesLoaded: int64(stats.NodesLoaded), NodeReadCalls: int64(stats.NodeReadCalls),
	}
}

func dependencyExamineLimit(limit int) int {
	if limit <= 0 {
		return 1
	}
	if limit > int(^uint(0)>>1)/16 {
		return int(^uint(0) >> 1)
	}
	return limit * 16
}

func indexedDependencyError(ctx context.Context, operation string, err error) error {
	if err == nil {
		return nil
	}
	if contextErr := ctx.Err(); contextErr != nil {
		return contextQueryError(operation, contextErr)
	}
	if errors.Is(err, graphquery.ErrScanBudgetExceeded) {
		return querylogical.NewError(querylogical.ErrorResourceExhausted, operation, err.Error(), err)
	}
	return err
}

func (e *Engine) configureIndexes(ctx context.Context, tx sessionmodel.GraphTransaction, prepared PreparedQuery) error {
	if prepared.Planning.Schema == nil {
		return querylogical.NewError(querylogical.ErrorUnavailableAccessPath, "configure query indexes", "indexed query requires an active schema", nil)
	}
	if err := e.ports.Indexes.ConfigureIndexes(ctx, tx, schemacompile.Hash(*prepared.Planning.Schema), prepared.Planning.Schema.Indexes); err != nil {
		if contextErr := ctx.Err(); contextErr != nil {
			return contextQueryError("configure query indexes", contextErr)
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return contextQueryError("configure query indexes", err)
		}
		return querylogical.NewError(querylogical.ErrorDependencyFailure, "configure query indexes", err.Error(), err)
	}
	return nil
}

func (e *Engine) tagSetSource(execution ExecutionContext, prepared PreparedQuery, tracker *queryexecution.Tracker, accountStartNodes bool) (queryexecution.Operator, error) {
	if accountStartNodes && len(prepared.Physical.Access.TagBranches) == 1 && len(prepared.Physical.Access.TagBranches[0]) == 1 {
		tag := prepared.Physical.Access.TagBranches[0][0]
		reader := func(ctx context.Context, limit int, cursor string) (queryexecution.NodePage, error) {
			nodes, next, stats, err := e.ports.Indexes.ScanTag(ctx, execution.Transaction, graphquery.TagScan{Tag: tag, Limit: limit, Cursor: cursor})
			return executionNodePage(nodes, next, stats), err
		}
		return queryexecution.NewPagedNodeSource(prepared.Physical.Access.StartAlias, reader, nil, "", 0, false, tracker.Limits().BatchSize, tracker).WithStartNodeBudget(false), nil
	}
	branches := make([]queryexecution.Operator, 0, len(prepared.Physical.Access.TagBranches))
	branchSets := make([]*queryexecution.NodeSetOperator, 0, len(prepared.Physical.Access.TagBranches))
	for _, tags := range prepared.Physical.Access.TagBranches {
		children := make([]queryexecution.Operator, 0, len(tags))
		for _, tag := range tags {
			tag := tag
			reader := func(ctx context.Context, limit int, cursor string) (queryexecution.NodePage, error) {
				nodes, next, stats, err := e.ports.Indexes.ScanTag(ctx, execution.Transaction, graphquery.TagScan{Tag: tag, Limit: limit, Cursor: cursor})
				return executionNodePage(nodes, next, stats), err
			}
			children = append(children, queryexecution.NewPagedNodeSource(prepared.Physical.Access.StartAlias, reader, nil, "", 0, false, tracker.Limits().BatchSize, tracker))
		}
		branch := queryexecution.NewNodeSet(children, queryexecution.NodeSetIntersection, tracker.Limits().BatchSize, tracker)
		branches = append(branches, branch)
		branchSets = append(branchSets, branch)
	}
	var source *queryexecution.NodeSetOperator
	if len(branches) == 1 {
		source = branchSets[0]
	} else {
		source = queryexecution.NewNodeSet(branches, queryexecution.NodeSetUnion, tracker.Limits().BatchSize, tracker)
	}
	if accountStartNodes {
		source.WithStartNodeBudget()
	}
	return source, nil
}

func (e *Engine) predicateSetSource(execution ExecutionContext, prepared PreparedQuery, tracker *queryexecution.Tracker, accountStartNodes bool) (queryexecution.Operator, error) {
	if accountStartNodes && len(prepared.Physical.Access.Branches) == 1 && len(prepared.Physical.Access.Branches[0].Scans) == 1 {
		reader, err := e.indexScanReader(execution, prepared, prepared.Physical.Access.Branches[0].Scans[0])
		if err != nil {
			return nil, err
		}
		return queryexecution.NewPagedNodeSource(prepared.Physical.Access.StartAlias, reader, nil, "", 0, false, tracker.Limits().BatchSize, tracker).WithStartNodeBudget(false), nil
	}
	branches := make([]queryexecution.Operator, 0, len(prepared.Physical.Access.Branches))
	branchSets := make([]*queryexecution.NodeSetOperator, 0, len(prepared.Physical.Access.Branches))
	for _, branch := range prepared.Physical.Access.Branches {
		children := make([]queryexecution.Operator, 0, len(branch.Scans))
		for _, scan := range branch.Scans {
			reader, err := e.indexScanReader(execution, prepared, scan)
			if err != nil {
				return nil, err
			}
			children = append(children, queryexecution.NewPagedNodeSource(prepared.Physical.Access.StartAlias, reader, nil, "", 0, false, tracker.Limits().BatchSize, tracker))
		}
		branchSet := queryexecution.NewNodeSet(children, queryexecution.NodeSetIntersection, tracker.Limits().BatchSize, tracker)
		branches = append(branches, branchSet)
		branchSets = append(branchSets, branchSet)
	}
	var source *queryexecution.NodeSetOperator
	if len(branches) == 1 {
		source = branchSets[0]
	} else {
		source = queryexecution.NewNodeSet(branches, queryexecution.NodeSetUnion, tracker.Limits().BatchSize, tracker)
	}
	if accountStartNodes {
		source.WithStartNodeBudget()
	}
	return source, nil
}

func (e *Engine) indexScanReader(execution ExecutionContext, prepared PreparedQuery, scan queryphysical.IndexScan) (queryexecution.NodePageReader, error) {
	low, hasLow, lowExclusive, err := executionBound(scan.Low, prepared.Planning.Parameters, execution.Now)
	if err != nil {
		return nil, err
	}
	high, hasHigh, highExclusive, err := executionBound(scan.High, prepared.Planning.Parameters, execution.Now)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, limit int, cursor string) (queryexecution.NodePage, error) {
		nodes, next, stats, err := e.ports.Indexes.ScanNodePropertyOrdered(ctx, execution.Transaction, graphquery.OrderedNodePropertyScan{
			IndexName: scan.Index, Direction: schemamodel.IndexSortDirectionAsc, Limit: limit, Cursor: cursor, ExamineLimit: dependencyExamineLimit(limit),
			HasLow: hasLow, Low: low, LowExclusive: lowExclusive,
			HasHigh: hasHigh, High: high, HighExclusive: highExclusive,
		})
		return executionNodePage(nodes, next, stats), indexedDependencyError(ctx, "scan predicate node property", err)
	}, nil
}

func (e *Engine) semanticSource(execution ExecutionContext, prepared PreparedQuery, tracker *queryexecution.Tracker, cursor indexedCursor, nextRowsReturned int64, resumeCursor string, resumeOffset int, resuming bool, batchSize int, continuation *executionContinuation) (queryexecution.Operator, error) {
	semantic := prepared.Physical.Access.Semantic
	if semantic == nil {
		return nil, querylogical.NewError(querylogical.ErrorInternal, "execute semantic query", "semantic access specification is missing", nil)
	}
	if continuation == nil {
		continuation = &executionContinuation{}
	}
	if strings.TrimSpace(prepared.Statement.Read.Page.Cursor) != "" && strings.TrimSpace(cursor.SemanticIdentity) == "" {
		return nil, staleCursor("semantic continuation is not bound to a candidate ranking", nil)
	}
	loaded := false
	reported := false
	candidateIDs := []string{}
	candidateCount := int64(0)
	candidateMemory := int64(0)
	reader := func(ctx context.Context, limit int, pageCursor string) (queryexecution.NodePage, error) {
		if !loaded {
			ruleIDs := []string{}
			if strings.TrimSpace(semantic.RuleRef) != "" {
				ruleIDs = append(ruleIDs, semantic.RuleRef)
			}
			batch, err := e.ports.SemanticCandidates.SearchCandidates(ctx, SemanticCandidateRequest{
				SpaceID: execution.Transaction.SpaceID, DomainID: execution.Transaction.DomainID,
				ActorPrincipalID: execution.Transaction.PrincipalID, SemanticRuleIDs: ruleIDs,
				EmbeddingBindingKey: semantic.EmbeddingBindingKey, Text: semantic.Query,
				Limit: semantic.Limit, MinScore: semantic.MinScore,
			})
			if err != nil {
				return queryexecution.NodePage{}, err
			}
			candidateCount = int64(len(batch.Candidates))
			if candidateCount > tracker.Limits().MaxSemanticCandidates {
				return queryexecution.NodePage{}, querylogical.NewError(
					querylogical.ErrorResourceExhausted,
					"scan semantic candidates",
					fmt.Sprintf("semantic candidate limit exceeded: used %d, limit %d", candidateCount, tracker.Limits().MaxSemanticCandidates),
					nil,
				)
			}
			seen := map[string]struct{}{}
			for _, candidate := range batch.Candidates {
				id := strings.TrimSpace(candidate.NodeID)
				if id == "" {
					id = strings.TrimSpace(candidate.TargetNodeID)
				}
				if id == "" {
					return queryexecution.NodePage{}, fmt.Errorf("semantic candidate has no node identity")
				}
				if _, exists := seen[id]; exists {
					continue
				}
				seen[id] = struct{}{}
				candidateIDs = append(candidateIDs, id)
				candidateMemory += int64(len(id) + 16)
			}
			continuation.semanticIdentity = semanticCandidateIdentity(candidateIDs)
			if cursor.SemanticIdentity != "" && cursor.SemanticIdentity != continuation.semanticIdentity {
				return queryexecution.NodePage{}, staleCursor("semantic candidate ranking changed between pages", nil)
			}
			loaded = true
		}
		start, err := boundedPosition(pageCursor, len(candidateIDs))
		if err != nil {
			return queryexecution.NodePage{}, err
		}
		end := start + limit
		if end > len(candidateIDs) {
			end = len(candidateIDs)
		}
		nodes := make([]graph.Node, 0, end-start)
		for _, id := range candidateIDs[start:end] {
			node, err := e.ports.Entities.GetNode(ctx, execution.Transaction, id)
			if err != nil {
				return queryexecution.NodePage{}, fmt.Errorf("hydrate semantic candidate %s: %w", id, err)
			}
			nodes = append(nodes, node)
		}
		next := ""
		if end < len(candidateIDs) {
			next = strconv.Itoa(end)
		}
		page := queryexecution.NodePage{Nodes: nodes, NextCursor: next, NodesLoaded: int64(len(nodes)), NodeReadCalls: int64(len(nodes))}
		if !reported {
			page.SemanticCandidates = candidateCount
			page.SourceRetainedBytes = candidateMemory
			reported = true
		}
		return page, nil
	}
	var checkpoint queryexecution.PageCheckpointEncoder
	if cursor.Mode != cursorModeOutput && nativeSourceCursorSupported(prepared) {
		checkpoint = func(pageCursor string, offset int) string {
			return encodeIndexedCursor(prepared, indexedCursor{
				Mode: cursorModeSource, PageCursor: pageCursor, PageOffset: offset,
				RowsReturned: nextRowsReturned, SemanticIdentity: continuation.semanticIdentity,
			})
		}
	}
	return queryexecution.NewPagedNodeSource(prepared.Physical.Access.StartAlias, reader, checkpoint, resumeCursor, resumeOffset, resuming, batchSize, tracker), nil
}

func boundedPosition(cursor string, length int) (int, error) {
	if strings.TrimSpace(cursor) == "" {
		return 0, nil
	}
	position, err := strconv.Atoi(cursor)
	if err != nil || position < 0 || position > length {
		return 0, querylogical.NewError(querylogical.ErrorStaleCursor, "resume indexed source", "source cursor position is invalid", err)
	}
	return position, nil
}
