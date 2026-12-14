package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/google/uuid"
	graph "github.com/myceldb/mycel/internal/graph/model"
	queryexecution "github.com/myceldb/mycel/internal/query/execution"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
	queryphysical "github.com/myceldb/mycel/internal/query/physical"
)

const (
	defaultDirectRetrievalLimit = uint32(100)
	maximumDirectRetrievalLimit = uint64(100_000)
)

type retrievalCursorState struct {
	Rows    []queryexecution.BindingRow
	Recheck func(context.Context) error
}

func (e *Engine) retrievalSource(ctx context.Context, execution ExecutionContext, prepared PreparedQuery, tracker *queryexecution.Tracker, cursor indexedCursor, continuation *executionContinuation) (queryexecution.Operator, error) {
	if e.ports.Retrievals == nil || e.ports.Entities == nil {
		return nil, querylogical.NewError(querylogical.ErrorUnavailableAccessPath, "execute retrieval", "direct retrieval access is unavailable", nil)
	}
	access := prepared.Physical.Access.Retrieval
	if access == nil {
		return nil, querylogical.NewError(querylogical.ErrorInternal, "execute retrieval", "physical retrieval access is missing", nil)
	}
	if cursor.RetrievalStateID != "" {
		if e.retrievalStates == nil {
			return nil, staleCursor("retrieval continuation state is unavailable", nil)
		}
		state, ok := e.retrievalStates.Get(cursor.RetrievalStateID)
		if !ok {
			return nil, staleCursor("retrieval continuation state has expired", nil)
		}
		if state.Recheck == nil {
			return nil, querylogical.NewError(querylogical.ErrorUnavailableAccessPath, "resume retrieval", "retrieval authorization recheck is unavailable", nil)
		}
		if err := state.Recheck(ctx); err != nil {
			return nil, err
		}
		if continuation != nil {
			continuation.retrievalStateID = cursor.RetrievalStateID
		}
		return queryexecution.NewSliceSource(state.Rows, tracker.Limits().BatchSize, nil), nil
	}
	var batch RetrievalBatch
	var err error
	if prepared.Physical.Family == queryphysical.FamilyProfileRetrieval {
		reader, ok := e.ports.Retrievals.(ProfileRetrievalReader)
		if !ok {
			return nil, querylogical.NewError(querylogical.ErrorUnavailableAccessPath, "execute profile retrieval", "search profile execution is unavailable", nil)
		}
		parameters := make(map[string]querylogical.Value, len(access.ProfileParameters))
		for name, source := range access.ProfileParameters {
			value, exists := prepared.Planning.Parameters[source]
			if !exists {
				return nil, querylogical.NewError(querylogical.ErrorInvalidQuery, "execute profile retrieval", fmt.Sprintf("missing parameter %q", source), nil)
			}
			parameters[name] = value
		}
		limits := tracker.Limits()
		batch, err = reader.ExecuteProfile(ctx, ProfileRetrievalRequest{Transaction: execution.Transaction, ProfileID: access.ProfileID, ProfileVersionID: access.ProfileVersionID, Parameters: parameters, PageSize: 500, MaximumRetrievalPaths: uint64(limits.MaxRetrievalPaths), MaximumTermExpansions: uint64(limits.MaxTermExpansions), MaximumCandidates: uint64(limits.MaxCandidates), MaximumIndexEntries: uint64(limits.MaxIndexEntries), MaximumVectorsScored: uint64(limits.MaxVectorsScored), MaximumGraphStartNodes: uint64(limits.MaxStartNodes), MaximumNodesLoaded: uint64(limits.MaxNodesLoaded), MaximumEdgesLoaded: uint64(limits.MaxEdgesLoaded), MaximumAdjacencyCalls: uint64(limits.MaxAdjacencyCalls), MaximumIntermediateRows: uint64(limits.MaxIntermediateRows), MaximumOutputRows: access.ProfileExecutionLimits.MaximumOutputRows, MaximumRetainedMemory: uint64(limits.MaxMemoryBytes), MaximumTraversalDepth: access.ProfileExecutionLimits.MaximumTraversalDepth})
	} else {
		query, ok := prepared.Planning.Parameters[access.QueryParameter]
		if !ok {
			return nil, querylogical.NewError(querylogical.ErrorInvalidQuery, "execute retrieval", fmt.Sprintf("missing parameter %q", access.QueryParameter), nil)
		}
		limit, limitErr := directRetrievalLimit(access.TopParameter, prepared.Planning.Parameters)
		if limitErr != nil {
			return nil, limitErr
		}
		request := RetrievalRequest{
			Transaction: execution.Transaction, IndexID: access.IndexID, IndexVersionID: access.IndexVersionID, Limit: limit,
			MaximumTermExpansions: uint64(tracker.Limits().MaxTermExpansions),
			MaximumCandidates:     uint64(tracker.Limits().MaxCandidates), MaximumIndexEntries: uint64(tracker.Limits().MaxIndexEntries),
			MaximumVectorsScored: uint64(tracker.Limits().MaxVectorsScored), MaximumVectorBytes: uint64(tracker.Limits().MaxAuthoritativeVectorBytes),
			MaximumRetainedMemory: uint64(tracker.Limits().MaxMemoryBytes),
		}
		switch prepared.Physical.Family {
		case queryphysical.FamilyLexicalRetrieval:
			request.Kind, request.InputKind = RetrievalKindLexical, RetrievalInputText
			if query.Kind != querylogical.ValueString {
				return nil, querylogical.NewError(querylogical.ErrorInvalidQuery, "execute retrieval", "lexical SEARCH requires a text parameter", nil)
			}
			request.QueryText = query.String
		case queryphysical.FamilyVectorRetrieval:
			request.Kind = RetrievalKindVector
			switch query.Kind {
			case querylogical.ValueString:
				request.InputKind, request.QueryText = RetrievalInputText, query.String
			case querylogical.ValueTypedVector:
				if query.TypedVector == nil {
					return nil, querylogical.NewError(querylogical.ErrorInvalidQuery, "execute retrieval", "typed vector parameter is missing", nil)
				}
				request.InputKind = RetrievalInputVector
				request.EmbeddingTypeID = query.TypedVector.EmbeddingTypeID
				request.VectorFloat32LE = append([]byte(nil), query.TypedVector.Float32LE...)
			default:
				return nil, querylogical.NewError(querylogical.ErrorInvalidQuery, "execute retrieval", "vector SEARCH requires text or typed-vector input", nil)
			}
		default:
			return nil, querylogical.NewError(querylogical.ErrorInternal, "execute retrieval", "physical retrieval family is unsupported", nil)
		}
		batch, err = e.ports.Retrievals.ExecuteRetrieval(ctx, request)
	}
	if err != nil {
		return nil, err
	}
	if err := chargeRetrievalWork(tracker, batch.Work); err != nil {
		return nil, err
	}
	candidates := append([]RetrievalCandidate(nil), batch.Candidates...)
	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].Rank != candidates[j].Rank {
			return candidates[i].Rank < candidates[j].Rank
		}
		return candidates[i].EntityID < candidates[j].EntityID
	})
	rows := make([]queryexecution.BindingRow, 0, len(candidates))
	for _, candidate := range candidates {
		if candidate.EntityKind != "node" {
			return nil, querylogical.NewError(querylogical.ErrorInvalidQuery, "execute retrieval", "direct MATCH SEARCH produced a non-node entity", nil)
		}
		node, err := e.ports.Entities.GetNode(ctx, execution.Transaction, candidate.EntityID)
		if err != nil {
			return nil, err
		}
		if err := tracker.LoadNodes(1); err != nil {
			return nil, err
		}
		if err := tracker.RecordNodeReads(1); err != nil {
			return nil, err
		}
		rows = append(rows, queryexecution.BindingRow{
			Nodes: map[string]graph.Node{access.TargetAlias: node},
			Retrievals: map[string]queryexecution.RetrievalBinding{access.HitAlias: {
				Score: candidate.Score, Rank: candidate.Rank, Evidence: logicalRetrievalEvidence(candidate.Evidence),
			}},
		})
	}
	pageSize := int(prepared.Statement.Read.Page.Size)
	if pageSize <= 0 || pageSize > 500 {
		pageSize = 500
	}
	pageOffset := int(prepared.Statement.Read.Page.Offset)
	if pageOffset < 0 {
		pageOffset = 0
	}
	if len(rows) > pageOffset+pageSize {
		if e.retrievalStates == nil || batch.Recheck == nil {
			return nil, querylogical.NewError(querylogical.ErrorUnavailableAccessPath, "retain retrieval continuation", "bounded retrieval continuation state is unavailable", nil)
		}
		encoded, marshalErr := json.Marshal(rows)
		if marshalErr != nil {
			return nil, querylogical.NewError(querylogical.ErrorInternal, "retain retrieval continuation", "retrieval continuation rows cannot be measured", marshalErr)
		}
		stateID := uuid.NewString()
		retainedBytes := uint64(len(encoded)) + 256
		if !e.retrievalStates.Put(stateID, retrievalCursorState{Rows: rows, Recheck: batch.Recheck}, retainedBytes) {
			return nil, querylogical.NewError(querylogical.ErrorResourceExhausted, "retain retrieval continuation", "retrieval continuation exceeds the retained-memory budget", nil).
				WithResourceExhaustion("retained memory bytes", "RETAINED_MEMORY_LIMIT_EXCEEDED", retainedBytes, 64<<20)
		}
		if continuation != nil {
			continuation.retrievalStateID = stateID
			continuation.newRetrievalState = true
		}
	}
	retained := int64(batch.Work.RetainedMemoryBytes)
	return queryexecution.NewRetainedSliceSource(rows, tracker.Limits().BatchSize, retained, tracker)
}

func directRetrievalLimit(name string, parameters map[string]querylogical.Value) (uint32, error) {
	if strings.TrimSpace(name) == "" {
		return defaultDirectRetrievalLimit, nil
	}
	value, ok := parameters[name]
	if !ok {
		return 0, querylogical.NewError(querylogical.ErrorInvalidQuery, "execute retrieval", fmt.Sprintf("missing TOP parameter %q", name), nil)
	}
	var limit uint64
	switch value.Kind {
	case querylogical.ValueUnsigned:
		limit = value.Unsigned
	case querylogical.ValueInteger:
		if value.Integer > 0 {
			limit = uint64(value.Integer)
		}
	case querylogical.ValueNumber:
		if value.Number > 0 && value.Number == math.Trunc(value.Number) && value.Number <= float64(maximumDirectRetrievalLimit) {
			limit = uint64(value.Number)
		}
	}
	if limit == 0 || limit > maximumDirectRetrievalLimit {
		return 0, querylogical.NewError(querylogical.ErrorInvalidQuery, "execute retrieval", "SEARCH TOP must be an integer from 1 through 100000", nil)
	}
	return uint32(limit), nil
}

func chargeRetrievalWork(tracker *queryexecution.Tracker, work RetrievalWork) error {
	if err := tracker.UseRetrievalPaths(int64(work.RetrievalPaths)); err != nil {
		return err
	}
	if err := tracker.ExpandTerms(int64(work.TermExpansions)); err != nil {
		return err
	}
	if err := tracker.ExamineCandidates(int64(work.CandidatesExamined)); err != nil {
		return err
	}
	if err := tracker.ScanIndexEntries(int64(work.IndexEntriesExamined)); err != nil {
		return err
	}
	if err := tracker.ScoreVectors(int64(work.VectorsScored)); err != nil {
		return err
	}
	if err := tracker.LoadNodes(int64(work.GraphEntitiesExamined)); err != nil {
		return err
	}
	if err := tracker.LoadEdges(int64(work.GraphEdgesExamined)); err != nil {
		return err
	}
	if err := tracker.ProduceIntermediate(int64(work.ProjectedCandidates + work.FusedCandidates)); err != nil {
		return err
	}
	return tracker.ReadAuthoritativeVectorBytes(int64(work.AuthoritativeVectorBytes))
}

func logicalRetrievalEvidence(value RetrievalEvidence) querylogical.RetrievalEvidence {
	out := querylogical.RetrievalEvidence{PathID: value.PathID, Kind: string(value.Kind), ProfileID: value.ProfileID, ProfileVersionID: value.ProfileVersionID}
	if value.Vector != nil {
		out.Vector = &querylogical.VectorRetrievalEvidence{
			EmbeddingID: value.Vector.EmbeddingID, EmbeddingSetID: value.Vector.EmbeddingSetID,
			EmbeddingDefinitionVersionID: value.Vector.EmbeddingDefinitionVersionID,
			IndexID:                      value.Vector.IndexID, IndexVersionID: value.Vector.IndexVersionID, IndexGenerationID: value.Vector.IndexGenerationID,
			Metric: value.Vector.Metric, RawMetricValue: value.Vector.RawMetricValue, RawMetricOrientation: value.Vector.RawMetricOrientation,
		}
	}
	if value.Lexical != nil {
		out.Lexical = logicalLexicalEvidence(value.Lexical)
	}
	for _, path := range value.Paths {
		mapped := querylogical.ProfileResultPathEvidence{PathID: path.PathID, OriginalRank: path.OriginalRank, RawScore: path.RawScore, ReciprocalRankContribution: path.ReciprocalRankContribution, SourceEntityKind: path.SourceEntityKind, SourceEntityID: path.SourceEntityID, Degraded: path.Degraded, Vector: logicalVectorEvidence(path.Vector), Lexical: logicalLexicalEvidence(path.Lexical)}
		for _, graph := range path.Graph {
			mapped.Graph = append(mapped.Graph, querylogical.ProfileGraphEvidence{TraversalID: graph.TraversalID, Role: graph.Role, EdgeTypeID: graph.EdgeTypeID, Depth: graph.Depth})
		}
		out.Paths = append(out.Paths, mapped)
	}
	if value.Fusion != nil {
		out.Fusion = &querylogical.ProfileFusionEvidence{Algorithm: value.Fusion.Algorithm, ReciprocalRankConstant: value.Fusion.ReciprocalRankConstant, ContributingPathIDs: append([]string(nil), value.Fusion.ContributingPathIDs...)}
	}
	return out
}

func logicalVectorEvidence(value *VectorRetrievalEvidence) *querylogical.VectorRetrievalEvidence {
	if value == nil {
		return nil
	}
	return &querylogical.VectorRetrievalEvidence{EmbeddingID: value.EmbeddingID, EmbeddingSetID: value.EmbeddingSetID, EmbeddingDefinitionVersionID: value.EmbeddingDefinitionVersionID, IndexID: value.IndexID, IndexVersionID: value.IndexVersionID, IndexGenerationID: value.IndexGenerationID, Metric: value.Metric, RawMetricValue: value.RawMetricValue, RawMetricOrientation: value.RawMetricOrientation}
}
func logicalLexicalEvidence(value *LexicalRetrievalEvidence) *querylogical.LexicalRetrievalEvidence {
	if value == nil {
		return nil
	}
	return &querylogical.LexicalRetrievalEvidence{DocumentID: value.DocumentID, ProjectionID: value.ProjectionID, IndexID: value.IndexID, IndexVersionID: value.IndexVersionID, IndexGenerationID: value.IndexGenerationID, RankingAlgorithm: value.RankingAlgorithm, MatchedLexicalFieldIDs: append([]string(nil), value.MatchedLexicalFieldIDs...)}
}
