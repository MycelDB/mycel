package client

import (
	"context"
	"errors"
	"strings"

	structured "github.com/myceldb/mycel/internal/daemon/api/structured"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// protoNeutralQueryResult is the daemon-owned transport boundary for the
// neutral executor result. Query execution packages never import generated API
// types.
func protoNeutralQueryResult(result querylogical.Result) *clientv1.QueryResult {
	rows := make([]*clientv1.QueryRow, 0, len(result.Rows))
	for _, row := range result.Rows {
		fields := make(map[string]*clientv1.QueryValue, len(row.Fields))
		for name, cell := range row.Fields {
			fields[name] = protoNeutralCell(cell)
		}
		rows = append(rows, &clientv1.QueryRow{Fields: fields})
	}
	graph := &clientv1.ResultGraph{
		Nodes: make([]*clientv1.Node, 0, len(result.Graph.Nodes)),
		Edges: make([]*clientv1.Edge, 0, len(result.Graph.Edges)),
	}
	for _, node := range result.Graph.Nodes {
		graph.Nodes = append(graph.Nodes, protoNeutralNode(node))
	}
	for _, edge := range result.Graph.Edges {
		graph.Edges = append(graph.Edges, protoNeutralEdge(edge))
	}
	return &clientv1.QueryResult{
		Rows:          rows,
		Graph:         graph,
		NextPageToken: result.NextCursor,
		Counters: &clientv1.QueryCounters{
			RowsReturned:  diagnosticInt32(result.Counters.RowsReturned),
			NodesInserted: diagnosticInt32(result.Counters.NodesInserted),
			NodesUpdated:  diagnosticInt32(result.Counters.NodesUpdated),
			NodesDeleted:  diagnosticInt32(result.Counters.NodesDeleted),
			EdgesInserted: diagnosticInt32(result.Counters.EdgesInserted),
			EdgesDeleted:  diagnosticInt32(result.Counters.EdgesDeleted),
		},
	}
}

func protoNeutralCell(cell querylogical.Cell) *clientv1.QueryValue {
	switch cell.Kind {
	case querylogical.CellNode:
		if cell.Node != nil {
			return &clientv1.QueryValue{Value: &clientv1.QueryValue_Node{Node: protoNeutralNode(*cell.Node)}}
		}
	case querylogical.CellEdge:
		if cell.Edge != nil {
			return &clientv1.QueryValue{Value: &clientv1.QueryValue_Edge{Edge: protoNeutralEdge(*cell.Edge)}}
		}
	case querylogical.CellPath:
		if cell.Path != nil {
			return &clientv1.QueryValue{Value: &clientv1.QueryValue_Path{Path: protoNeutralPath(*cell.Path)}}
		}
	case querylogical.CellTree:
		if cell.Tree != nil {
			return &clientv1.QueryValue{Value: &clientv1.QueryValue_Tree{Tree: protoNeutralTree(*cell.Tree)}}
		}
	case querylogical.CellScalar:
		if cell.Scalar != nil {
			return &clientv1.QueryValue{Value: &clientv1.QueryValue_Scalar{Scalar: protoNeutralValue(*cell.Scalar)}}
		}
	case querylogical.CellScore:
		if cell.Score != nil {
			return &clientv1.QueryValue{Value: &clientv1.QueryValue_Score{Score: &clientv1.QueryScoreValue{Value: *cell.Score}}}
		}
	case querylogical.CellRank:
		if cell.Rank != nil {
			return &clientv1.QueryValue{Value: &clientv1.QueryValue_Rank{Rank: &clientv1.QueryRankValue{Value: *cell.Rank}}}
		}
	case querylogical.CellEvidence:
		if cell.Evidence != nil {
			return &clientv1.QueryValue{Value: &clientv1.QueryValue_Evidence{Evidence: protoNeutralRetrievalEvidence(*cell.Evidence)}}
		}
	}
	return &clientv1.QueryValue{Value: &clientv1.QueryValue_Scalar{Scalar: structpb.NewNullValue()}}
}

func protoNeutralRetrievalEvidence(value querylogical.RetrievalEvidence) *clientv1.QueryRetrievalEvidence {
	kind := commonv1.RetrievalAccessPathKind_RETRIEVAL_ACCESS_PATH_KIND_UNSPECIFIED
	if value.Kind == "LEXICAL" {
		kind = commonv1.RetrievalAccessPathKind_RETRIEVAL_ACCESS_PATH_KIND_LEXICAL
	} else if value.Kind == "VECTOR" {
		kind = commonv1.RetrievalAccessPathKind_RETRIEVAL_ACCESS_PATH_KIND_VECTOR
	}
	out := &clientv1.QueryRetrievalEvidence{PathId: value.PathID, Kind: kind}
	if value.Vector != nil {
		metric := commonv1.VectorMetric_VECTOR_METRIC_UNSPECIFIED
		switch value.Vector.Metric {
		case "COSINE":
			metric = commonv1.VectorMetric_VECTOR_METRIC_COSINE
		case "INNER_PRODUCT":
			metric = commonv1.VectorMetric_VECTOR_METRIC_INNER_PRODUCT
		case "SQUARED_L2":
			metric = commonv1.VectorMetric_VECTOR_METRIC_SQUARED_L2
		}
		orientation := commonv1.MetricOrientation_METRIC_ORIENTATION_UNSPECIFIED
		if value.Vector.RawMetricOrientation == "HIGHER_IS_BETTER" {
			orientation = commonv1.MetricOrientation_METRIC_ORIENTATION_HIGHER_IS_BETTER
		} else if value.Vector.RawMetricOrientation == "LOWER_IS_BETTER" {
			orientation = commonv1.MetricOrientation_METRIC_ORIENTATION_LOWER_IS_BETTER
		}
		out.Evidence = &clientv1.QueryRetrievalEvidence_Vector{Vector: &clientv1.VectorRetrievalEvidence{
			EmbeddingId: value.Vector.EmbeddingID, EmbeddingSetId: value.Vector.EmbeddingSetID,
			EmbeddingDefinitionVersionId: value.Vector.EmbeddingDefinitionVersionID,
			IndexId:                      value.Vector.IndexID, IndexVersionId: value.Vector.IndexVersionID, IndexGenerationId: value.Vector.IndexGenerationID,
			Metric: metric, RawMetricValue: value.Vector.RawMetricValue, RawMetricOrientation: orientation,
		}}
	} else if value.Lexical != nil {
		algorithm := commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_UNSPECIFIED
		if value.Lexical.RankingAlgorithm == "BM25" {
			algorithm = commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_BM25
		} else if value.Lexical.RankingAlgorithm == "BM25F" {
			algorithm = commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_BM25F
		}
		out.Evidence = &clientv1.QueryRetrievalEvidence_Lexical{Lexical: &clientv1.LexicalRetrievalEvidence{
			LexicalDocumentId: value.Lexical.DocumentID, ProjectionId: value.Lexical.ProjectionID,
			IndexId: value.Lexical.IndexID, IndexVersionId: value.Lexical.IndexVersionID, IndexGenerationId: value.Lexical.IndexGenerationID,
			RankingAlgorithm: algorithm, MatchedLexicalFieldIds: append([]string(nil), value.Lexical.MatchedLexicalFieldIDs...),
		}}
	}
	out.SearchProfileId = value.ProfileID
	out.SearchProfileVersionId = value.ProfileVersionID
	for _, path := range value.Paths {
		out.PathEvidence = append(out.PathEvidence, protoNeutralProfilePathEvidence(path))
	}
	if value.Fusion != nil {
		algorithm := clientv1.ComposedRetrievalFusionAlgorithm_COMPOSED_RETRIEVAL_FUSION_ALGORITHM_UNSPECIFIED
		if value.Fusion.Algorithm == "WEIGHTED_RECIPROCAL_RANK" {
			algorithm = clientv1.ComposedRetrievalFusionAlgorithm_COMPOSED_RETRIEVAL_FUSION_ALGORITHM_WEIGHTED_RECIPROCAL_RANK
		}
		out.FusionEvidence = &clientv1.RetrievalFusionEvidence{Algorithm: algorithm, ReciprocalRankConstant: value.Fusion.ReciprocalRankConstant, ContributingPathIds: append([]string(nil), value.Fusion.ContributingPathIDs...)}
	}
	return out
}

func protoNeutralProfilePathEvidence(value querylogical.ProfileResultPathEvidence) *clientv1.RetrievalResultPathEvidence {
	out := &clientv1.RetrievalResultPathEvidence{PathId: value.PathID, OriginalRank: value.OriginalRank, RawScore: value.RawScore, ReciprocalRankContribution: value.ReciprocalRankContribution, Degraded: value.Degraded}
	if value.SourceEntityID != "" {
		kind := commonv1.EntityKind_ENTITY_KIND_UNSPECIFIED
		if value.SourceEntityKind == "node" {
			kind = commonv1.EntityKind_ENTITY_KIND_NODE
		} else if value.SourceEntityKind == "edge" {
			kind = commonv1.EntityKind_ENTITY_KIND_EDGE
		}
		out.SourceEntity = &clientv1.RetrievalEntityRef{EntityKind: kind, EntityId: value.SourceEntityID}
	}
	if value.Vector != nil {
		out.VectorEvidence = protoNeutralVectorEvidence(value.Vector)
	}
	if value.Lexical != nil {
		out.LexicalEvidence = protoNeutralLexicalEvidence(value.Lexical)
	}
	for _, graph := range value.Graph {
		role := clientv1.ComposedRetrievalGraphRole_COMPOSED_RETRIEVAL_GRAPH_ROLE_UNSPECIFIED
		switch graph.Role {
		case "CONSTRAINT":
			role = clientv1.ComposedRetrievalGraphRole_COMPOSED_RETRIEVAL_GRAPH_ROLE_CONSTRAINT
		case "DISCOVERY":
			role = clientv1.ComposedRetrievalGraphRole_COMPOSED_RETRIEVAL_GRAPH_ROLE_DISCOVERY
		case "EXPANSION":
			role = clientv1.ComposedRetrievalGraphRole_COMPOSED_RETRIEVAL_GRAPH_ROLE_EXPANSION
		case "REFINEMENT":
			role = clientv1.ComposedRetrievalGraphRole_COMPOSED_RETRIEVAL_GRAPH_ROLE_REFINEMENT
		}
		out.GraphEvidence = append(out.GraphEvidence, &clientv1.RetrievalGraphEvidence{TraversalId: graph.TraversalID, Role: role, EdgeTypeId: graph.EdgeTypeID, Depth: graph.Depth})
	}
	return out
}
func protoNeutralVectorEvidence(value *querylogical.VectorRetrievalEvidence) *clientv1.VectorRetrievalEvidence {
	if value == nil {
		return nil
	}
	metric := commonv1.VectorMetric_VECTOR_METRIC_UNSPECIFIED
	switch value.Metric {
	case "COSINE":
		metric = commonv1.VectorMetric_VECTOR_METRIC_COSINE
	case "INNER_PRODUCT":
		metric = commonv1.VectorMetric_VECTOR_METRIC_INNER_PRODUCT
	case "SQUARED_L2":
		metric = commonv1.VectorMetric_VECTOR_METRIC_SQUARED_L2
	}
	orientation := commonv1.MetricOrientation_METRIC_ORIENTATION_UNSPECIFIED
	if value.RawMetricOrientation == "HIGHER_IS_BETTER" {
		orientation = commonv1.MetricOrientation_METRIC_ORIENTATION_HIGHER_IS_BETTER
	} else if value.RawMetricOrientation == "LOWER_IS_BETTER" {
		orientation = commonv1.MetricOrientation_METRIC_ORIENTATION_LOWER_IS_BETTER
	}
	return &clientv1.VectorRetrievalEvidence{EmbeddingId: value.EmbeddingID, EmbeddingSetId: value.EmbeddingSetID, EmbeddingDefinitionVersionId: value.EmbeddingDefinitionVersionID, IndexId: value.IndexID, IndexVersionId: value.IndexVersionID, IndexGenerationId: value.IndexGenerationID, Metric: metric, RawMetricValue: value.RawMetricValue, RawMetricOrientation: orientation}
}
func protoNeutralLexicalEvidence(value *querylogical.LexicalRetrievalEvidence) *clientv1.LexicalRetrievalEvidence {
	if value == nil {
		return nil
	}
	algorithm := commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_UNSPECIFIED
	if value.RankingAlgorithm == "BM25" {
		algorithm = commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_BM25
	} else if value.RankingAlgorithm == "BM25F" {
		algorithm = commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_BM25F
	}
	return &clientv1.LexicalRetrievalEvidence{LexicalDocumentId: value.DocumentID, ProjectionId: value.ProjectionID, IndexId: value.IndexID, IndexVersionId: value.IndexVersionID, IndexGenerationId: value.IndexGenerationID, RankingAlgorithm: algorithm, MatchedLexicalFieldIds: append([]string(nil), value.MatchedLexicalFieldIDs...)}
}

func protoNeutralNode(node querylogical.Node) *clientv1.Node {
	return &clientv1.Node{
		NodeId: node.ID, DomainId: node.DomainID, Labels: append([]string(nil), node.Labels...),
		Properties: protoNeutralStruct(node.Properties), Payload: protoNeutralStruct(node.Payload),
		CreateTime: timestamppb.New(node.CreatedAt), UpdateTime: timestamppb.New(node.UpdatedAt),
	}
}

func protoNeutralEdge(edge querylogical.Edge) *clientv1.Edge {
	return &clientv1.Edge{
		EdgeId: edge.ID, DomainId: edge.DomainID, FromNodeId: edge.FromNodeID, ToNodeId: edge.ToNodeID,
		Labels: append([]string(nil), edge.Labels...), Properties: protoNeutralStruct(edge.Properties), Payload: protoNeutralStruct(edge.Payload),
		CreateTime: timestamppb.New(edge.CreatedAt), UpdateTime: timestamppb.New(edge.UpdatedAt),
	}
}

func protoNeutralPath(path querylogical.Path) *clientv1.PathValue {
	out := &clientv1.PathValue{Nodes: make([]*clientv1.Node, 0, len(path.Nodes)), Edges: make([]*clientv1.Edge, 0, len(path.Edges))}
	for _, node := range path.Nodes {
		out.Nodes = append(out.Nodes, protoNeutralNode(node))
	}
	for _, edge := range path.Edges {
		out.Edges = append(out.Edges, protoNeutralEdge(edge))
	}
	return out
}

func protoNeutralTree(tree querylogical.Tree) *clientv1.Tree {
	out := &clientv1.Tree{Roots: make([]*clientv1.TreeNode, 0, len(tree.Roots))}
	for _, root := range tree.Roots {
		out.Roots = append(out.Roots, protoNeutralTreeNode(root))
	}
	return out
}

func protoNeutralTreeNode(node querylogical.TreeNode) *clientv1.TreeNode {
	out := &clientv1.TreeNode{Node: protoNeutralNode(node.Node), Children: make([]*clientv1.TreeNode, 0, len(node.Children))}
	for _, child := range node.Children {
		out.Children = append(out.Children, protoNeutralTreeNode(child))
	}
	return out
}

func protoNeutralStruct(values map[string]querylogical.Value) *structpb.Struct {
	native := make(map[string]any, len(values))
	for name, value := range values {
		native[name] = nativeNeutralValue(value)
	}
	out, err := structpb.NewStruct(native)
	if err != nil {
		return &structpb.Struct{}
	}
	return out
}

func protoNeutralValue(value querylogical.Value) *structpb.Value {
	out, err := structpb.NewValue(nativeNeutralValue(value))
	if err != nil {
		return structpb.NewNullValue()
	}
	return out
}

func nativeNeutralValue(value querylogical.Value) any {
	switch value.Kind {
	case querylogical.ValueNull:
		return nil
	case querylogical.ValueBool:
		return value.Bool
	case querylogical.ValueNumber:
		return value.Number
	case querylogical.ValueInteger:
		return value.Integer
	case querylogical.ValueUnsigned:
		return value.Unsigned
	case querylogical.ValueString, querylogical.ValueDate, querylogical.ValueUnknown:
		return value.String
	case querylogical.ValueList:
		out := make([]any, 0, len(value.List))
		for _, item := range value.List {
			out = append(out, nativeNeutralValue(item))
		}
		return out
	case querylogical.ValueObject:
		out := make(map[string]any, len(value.Object))
		for name, item := range value.Object {
			out[name] = nativeNeutralValue(item)
		}
		return out
	default:
		return nil
	}
}

func mapQueryEngineError(err error) error {
	if err == nil {
		return nil
	}
	var retrievalErr *retrievalmodel.Error
	if errors.As(err, &retrievalErr) {
		return structured.Retrieval(err, nil)
	}
	var queryErr *querylogical.QueryError
	if !errors.As(err, &queryErr) {
		return status.Error(codes.Internal, err.Error())
	}
	switch queryErr.Code {
	case querylogical.ErrorInvalidQuery:
		if strings.Contains(queryErr.Message, "traversal step") && (strings.Contains(queryErr.Message, "finite maximum depth") || strings.Contains(queryErr.Message, "maximum depth must not exceed")) {
			return status.Error(codes.FailedPrecondition, queryErr.Error())
		}
		return status.Error(codes.InvalidArgument, queryErr.Error())
	case querylogical.ErrorStaleCursor:
		return status.Error(codes.InvalidArgument, queryErr.Error())
	case querylogical.ErrorResourceExhausted:
		if queryErr.ResourceExhaustionReason != "" {
			unit := "count"
			if strings.Contains(queryErr.Resource, "byte") || strings.Contains(queryErr.Resource, "memory") {
				unit = "bytes"
			}
			return structured.Error(codes.ResourceExhausted, queryErr.ResourceExhaustionReason, queryErr.Error(), commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, &commonv1.MycelErrorDetail{Limit: &commonv1.LimitErrorDetail{LimitName: queryErr.Resource, Requested: queryErr.ResourceUsed, EffectiveLimit: queryErr.ResourceLimit, Unit: unit}})
		}
		return status.Error(codes.ResourceExhausted, queryErr.Error())
	case querylogical.ErrorUnavailableAccessPath, querylogical.ErrorTransactionLocalRetrievalUnsupported:
		return status.Error(codes.FailedPrecondition, queryErr.Error())
	case querylogical.ErrorUnsupportedPlan:
		return status.Error(codes.Unimplemented, queryErr.Error())
	case querylogical.ErrorCanceled:
		if errors.Is(queryErr, context.DeadlineExceeded) {
			return structured.Error(codes.DeadlineExceeded, "DEADLINE_EXCEEDED", "query execution deadline was reached", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, &commonv1.MycelErrorDetail{Limit: &commonv1.LimitErrorDetail{LimitName: "deadline_millis", Unit: "milliseconds"}})
		}
		return status.Error(codes.Canceled, queryErr.Error())
	case querylogical.ErrorDependencyFailure:
		switch status.Code(queryErr.Cause) {
		case codes.Canceled:
			return status.Error(codes.Canceled, queryErr.Error())
		case codes.DeadlineExceeded:
			return status.Error(codes.DeadlineExceeded, queryErr.Error())
		default:
			return status.Error(codes.Unavailable, queryErr.Error())
		}
	default:
		return status.Error(codes.Internal, queryErr.Error())
	}
}
