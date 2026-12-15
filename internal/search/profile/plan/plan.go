// Package plan builds a transport-neutral physical-style Search Profile plan.
package plan

import (
	"fmt"

	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
)

type Kind string

const (
	KindResolveQueryEmbedding Kind = "resolve_query_embedding"
	KindLexicalScore          Kind = "lexical_score"
	KindVectorExactSearch     Kind = "vector_exact_search"
	KindGraphConstraint       Kind = "graph_constraint"
	KindGraphDiscovery        Kind = "graph_discovery"
	KindGraphExpansion        Kind = "graph_expansion"
	KindResultProjection      Kind = "result_projection"
	KindPathDeduplication     Kind = "path_deduplication"
	KindWeightedRRF           Kind = "weighted_reciprocal_rank_fusion"
	KindTopK                  Kind = "top_k"
)

type Operator struct {
	ID             string
	Kind           Kind
	InputIDs       []string
	EstimatedItems uint64
	Properties     map[string]string
}

func Build(version profilemodel.Version) []Operator {
	out := []Operator{}
	pathOutputs := map[string]string{}
	for _, path := range orderedPaths(version.RetrievalPaths) {
		inputs:=make([]string,0,len(path.InputPathIDs));for _,input:=range path.InputPathIDs{if output:=pathOutputs[input];output!=""{inputs=append(inputs,output)}else{inputs=append(inputs,input)}}
		if path.Lexical != nil {
			id := "path:" + path.ID + ":lexical"
			out = append(out, Operator{ID: id, Kind: KindLexicalScore, InputIDs: inputs, EstimatedItems: uint64(path.Lexical.CandidateLimit), Properties: map[string]string{"path_id": path.ID, "index_id": string(path.Lexical.IndexID), "index_version_id": string(path.Lexical.IndexVersionID), "ranking": string(path.Lexical.Ranking.Algorithm)}})
			pathOutputs[path.ID] = id
			continue
		}
		inputIDs := inputs
		if path.Vector.QueryTextParameter != "" {
			resolveID := "path:" + path.ID + ":query-embedding"
			out = append(out, Operator{ID: resolveID, Kind: KindResolveQueryEmbedding, Properties: map[string]string{"path_id": path.ID, "embedding_definition_version_id": path.Vector.EmbeddingDefinitionVersionID, "inference_profile_version_id": path.Vector.InferenceProfileVersionID}})
			inputIDs = append(inputIDs, resolveID)
		}
		id := "path:" + path.ID + ":vector-exact"
		out = append(out, Operator{ID: id, Kind: KindVectorExactSearch, InputIDs: inputIDs, EstimatedItems: uint64(path.Vector.CandidateLimit), Properties: map[string]string{"path_id": path.ID, "index_id": string(path.Vector.IndexID), "index_version_id": string(path.Vector.IndexVersionID), "accuracy": "EXACT"}})
		pathOutputs[path.ID] = id
	}
	graphOutputs:=map[string]string{}
	for _, traversal := range version.GraphTraversals {
		kind := KindGraphExpansion
		if traversal.Role == profilemodel.GraphRoleConstraint {
			kind = KindGraphConstraint
		} else if traversal.Role == profilemodel.GraphRoleDiscovery {
			kind = KindGraphDiscovery
		}
		inputs := []string{}
		for _, pathID := range traversal.InputPathIDs {
			if id := pathOutputs[pathID]; id != "" {
				inputs = append(inputs, id)
			}
		}
		id:="graph:"+traversal.ID;out=append(out, Operator{ID:id, Kind: kind, InputIDs: inputs, EstimatedItems: uint64(traversal.MaximumExpandedEntities), Properties: map[string]string{"traversal_id": traversal.ID, "role": string(traversal.Role), "edge_type_id": traversal.EdgeTypeID}});graphOutputs[traversal.ID]=id
	}
	projectionInputs:=[]string{};if version.Projection.Target==profilemodel.ProjectionTraversalTarget{if output:=graphOutputs[version.Projection.TraversalID];output!=""{projectionInputs=append(projectionInputs,output)}}else{for _,path:=range version.RetrievalPaths{projectionInputs=append(projectionInputs,pathOutputs[path.ID])}}
	out = append(out, Operator{ID: "profile:projection", Kind: KindResultProjection, InputIDs: projectionInputs, Properties: map[string]string{"target": string(version.Projection.Target), "traversal_id": version.Projection.TraversalID}})
	out = append(out, Operator{ID: "profile:deduplicate", Kind: KindPathDeduplication, InputIDs: []string{"profile:projection"}})
	out = append(out, Operator{ID: "profile:fusion", Kind: KindWeightedRRF, InputIDs: []string{"profile:deduplicate"}, EstimatedItems: uint64(version.Fusion.ResultLimit), Properties: map[string]string{"algorithm": string(version.Fusion.Algorithm), "reciprocal_rank_constant": fmt.Sprintf("%d", version.Fusion.ReciprocalRankConstant)}})
	out = append(out, Operator{ID: "profile:top-k", Kind: KindTopK, InputIDs: []string{"profile:fusion"}, EstimatedItems: uint64(version.Fusion.ResultLimit)})
	return out
}

func orderedPaths(values []profilemodel.RetrievalPath) []profilemodel.RetrievalPath {
	remaining := append([]profilemodel.RetrievalPath(nil), values...)
	out := make([]profilemodel.RetrievalPath, 0, len(values))
	done := map[string]bool{}
	for len(remaining) > 0 {
		advanced := false
		next := remaining[:0]
		for _, path := range remaining {
			ready := true
			for _, input := range path.InputPathIDs {
				if !done[input] {
					ready = false
					break
				}
			}
			if ready {
				out = append(out, path)
				done[path.ID] = true
				advanced = true
			} else {
				next = append(next, path)
			}
		}
		if !advanced {
			return append([]profilemodel.RetrievalPath(nil), values...)
		}
		remaining = next
	}
	return out
}
