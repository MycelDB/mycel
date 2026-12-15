package execution

import (
	"fmt"
	"sort"
	"strings"

	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	"github.com/myceldb/mycel/internal/search/hybrid"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
)

type Candidate struct {
	Entity          retrievalmodel.EntityRef
	Score           float64
	Rank            uint32
	Freshness       derivedmodel.Freshness
	VectorEvidence  *retrievalmodel.VectorEvidence
	LexicalEvidence *retrievalmodel.LexicalEvidence
}

type TraversalTarget struct {
	Entity retrievalmodel.EntityRef
	Depth  uint32
}

type Input struct {
	Version       profilemodel.Version
	Paths         map[string][]Candidate
	Traversals    map[string]map[string][]TraversalTarget
	DegradedPaths map[string]bool
}

type projectedCandidate struct {
	entity    retrievalmodel.EntityRef
	source    retrievalmodel.EntityRef
	score     float64
	freshness derivedmodel.Freshness
	vector    *retrievalmodel.VectorEvidence
	lexical   *retrievalmodel.LexicalEvidence
	graph     []retrievalmodel.ResultGraphEvidence
}

func ProjectAndFuse(input Input) ([]retrievalmodel.SearchResult, error) {
	version := input.Version.Normalized()
	pathByID := map[string]profilemodel.RetrievalPath{}
	for _, path := range version.RetrievalPaths {
		pathByID[path.ID] = path
	}
	weights := map[string]float64{}
	for _, item := range version.Fusion.Inputs {
		weights[item.PathID] = item.Weight
	}
	named := []hybrid.NamedCandidate{}
	for pathID, candidates := range input.Paths {
		path, ok := pathByID[pathID]
		if !ok {
			return nil, fmt.Errorf("unknown profile path %q", pathID)
		}
		projected := projectPath(version, path, candidates, input.Traversals)
		dedup := deduplicateProjected(projected)
		sort.Slice(dedup, func(i, j int) bool {
			if dedup[i].score != dedup[j].score {
				return dedup[i].score > dedup[j].score
			}
			return dedup[i].entity.Key() < dedup[j].entity.Key()
		})
		for index, candidate := range dedup {
			named = append(named, hybrid.NamedCandidate{EntityKey: candidate.entity.Key(), PathID: pathID, RawScore: candidate.score, Rank: uint32(index + 1), Payload: candidate})
		}
	}
	fused, err := hybrid.FuseNamed(named, weights, version.Fusion.ReciprocalRankConstant)
	if err != nil {
		return nil, err
	}
	limit := int(version.Fusion.ResultLimit)
	if limit > len(fused) {
		limit = len(fused)
	}
	results := make([]retrievalmodel.SearchResult, 0, limit)
	for index, item := range fused[:limit] {
		entity, err := entityFromKey(item.EntityKey)
		if err != nil {
			return nil, err
		}
		result := retrievalmodel.SearchResult{Entity: entity, Score: item.Score, Rank: uint32(index + 1), Freshness: derivedmodel.FreshnessCurrent, FusionEvidence: &retrievalmodel.FusionEvidence{Algorithm: string(profilemodel.FusionWeightedReciprocalRank), ReciprocalRankConstant: version.Fusion.ReciprocalRankConstant}}
		for _, contribution := range item.Contributions {
			candidate, ok := contribution.Payload.(projectedCandidate)
			if !ok {
				return nil, fmt.Errorf("invalid projected candidate payload")
			}
			evidence := retrievalmodel.ResultPathEvidence{PathID: contribution.PathID, OriginalRank: contribution.OriginalRank, RawScore: contribution.RawScore, ReciprocalRankContribution: contribution.Contribution, SourceEntity: candidate.source, VectorEvidence: cloneVector(candidate.vector), LexicalEvidence: cloneLexical(candidate.lexical), GraphEvidence: append([]retrievalmodel.ResultGraphEvidence(nil), candidate.graph...), Degraded: input.DegradedPaths[contribution.PathID]}
			result.PathEvidence = append(result.PathEvidence, evidence)
			result.FusionEvidence.ContributingPathIDs = append(result.FusionEvidence.ContributingPathIDs, contribution.PathID)
			if candidate.freshness != "" {
				result.Freshness = candidate.freshness
			}
			if result.LexicalEvidence == nil && candidate.lexical != nil {
				result.LexicalEvidence = cloneLexical(candidate.lexical)
			}
			if candidate.vector != nil {
				result.Evidence = append(result.Evidence, *cloneVector(candidate.vector))
			}
		}
		contributed := map[string]struct{}{}
		for _, pathID := range result.FusionEvidence.ContributingPathIDs {
			contributed[pathID] = struct{}{}
		}
		degradedIDs := make([]string, 0, len(input.DegradedPaths))
		for pathID, degraded := range input.DegradedPaths {
			if degraded {
				if _, ok := contributed[pathID]; !ok {
					degradedIDs = append(degradedIDs, pathID)
				}
			}
		}
		sort.Strings(degradedIDs)
		for _, pathID := range degradedIDs {
			result.PathEvidence = append(result.PathEvidence, retrievalmodel.ResultPathEvidence{PathID: pathID, Degraded: true})
		}
		sort.Strings(result.FusionEvidence.ContributingPathIDs)
		results = append(results, result)
	}
	return results, nil
}

func projectPath(version profilemodel.Version, path profilemodel.RetrievalPath, candidates []Candidate, traversals map[string]map[string][]TraversalTarget) []projectedCandidate {
	constraints := applicableTraversals(version.GraphTraversals, path.ID, profilemodel.GraphRoleConstraint)
	discoveries := append(applicableTraversals(version.GraphTraversals, path.ID, profilemodel.GraphRoleDiscovery), applicableTraversals(version.GraphTraversals, path.ID, profilemodel.GraphRoleExpansion)...)
	discoveries = append(discoveries, applicableTraversals(version.GraphTraversals, path.ID, profilemodel.GraphRoleRefinement)...)
	out := []projectedCandidate{}
	for _, candidate := range candidates {
		sourceKey := candidate.Entity.Key()
		allowed := true
		graphEvidence := []retrievalmodel.ResultGraphEvidence{}
		for _, constraint := range constraints {
			targets := traversals[constraint.ID][sourceKey]
			if len(targets) == 0 {
				allowed = false
				break
			}
			graphEvidence = append(graphEvidence, retrievalmodel.ResultGraphEvidence{TraversalID: constraint.ID, Role: string(constraint.Role), EdgeTypeID: constraint.EdgeTypeID, Depth: minimumDepth(targets)})
		}
		if !allowed {
			continue
		}
		base := projectedCandidate{entity: candidate.Entity, source: candidate.Entity, score: candidate.Score, freshness: candidate.Freshness, vector: cloneVector(candidate.VectorEvidence), lexical: cloneLexical(candidate.LexicalEvidence), graph: graphEvidence}
		if version.Projection.Target == profilemodel.ProjectionTraversalTarget {
			targets := traversals[version.Projection.TraversalID][sourceKey]
			for _, target := range targets {
				copy := base
				copy.entity = target.Entity
				copy.score = 0
				copy.graph = append(copy.graph, retrievalmodel.ResultGraphEvidence{TraversalID: version.Projection.TraversalID, Role: traversalRole(version.GraphTraversals, version.Projection.TraversalID), EdgeTypeID: traversalEdge(version.GraphTraversals, version.Projection.TraversalID), Depth: target.Depth})
				out = append(out, copy)
			}
		} else {
			out = append(out, base)
		}
		for _, discovery := range discoveries {
			for _, target := range traversals[discovery.ID][sourceKey] {
				out = append(out, projectedCandidate{entity: target.Entity, source: candidate.Entity, score: 0, freshness: candidate.Freshness, vector: cloneVector(candidate.VectorEvidence), lexical: cloneLexical(candidate.LexicalEvidence), graph: []retrievalmodel.ResultGraphEvidence{{TraversalID: discovery.ID, Role: string(discovery.Role), EdgeTypeID: discovery.EdgeTypeID, Depth: target.Depth}}})
			}
		}
	}
	return out
}

func deduplicateProjected(values []projectedCandidate) []projectedCandidate {
	by := map[string]projectedCandidate{}
	for _, value := range values {
		key := value.entity.Key()
		existing, ok := by[key]
		if !ok || value.score > existing.score || value.score == existing.score && value.source.Key() < existing.source.Key() {
			by[key] = value
		}
	}
	out := make([]projectedCandidate, 0, len(by))
	for _, value := range by {
		out = append(out, value)
	}
	return out
}
func applicableTraversals(values []profilemodel.GraphTraversal, pathID string, role profilemodel.GraphRole) []profilemodel.GraphTraversal {
	out := []profilemodel.GraphTraversal{}
	for _, value := range values {
		if value.Role != role {
			continue
		}
		for _, input := range value.InputPathIDs {
			if input == pathID {
				out = append(out, value)
				break
			}
		}
	}
	return out
}
func minimumDepth(values []TraversalTarget) uint32 {
	var out uint32
	for _, value := range values {
		if out == 0 || value.Depth < out {
			out = value.Depth
		}
	}
	return out
}
func traversalRole(values []profilemodel.GraphTraversal, id string) string {
	for _, value := range values {
		if value.ID == id {
			return string(value.Role)
		}
	}
	return ""
}
func traversalEdge(values []profilemodel.GraphTraversal, id string) string {
	for _, value := range values {
		if value.ID == id {
			return value.EdgeTypeID
		}
	}
	return ""
}
func cloneVector(value *retrievalmodel.VectorEvidence) *retrievalmodel.VectorEvidence {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}
func cloneLexical(value *retrievalmodel.LexicalEvidence) *retrievalmodel.LexicalEvidence {
	if value == nil {
		return nil
	}
	copy := *value
	copy.MatchedLexicalFields = append([]string(nil), value.MatchedLexicalFields...)
	return &copy
}
func entityFromKey(value string) (retrievalmodel.EntityRef, error) {
	parts := strings.SplitN(value, "\x00", 2)
	if len(parts) != 2 {
		return retrievalmodel.EntityRef{}, fmt.Errorf("invalid entity key")
	}
	return retrievalmodel.EntityRef{Kind: derivedmodel.EntityKind(parts[0]), ID: parts[1]}, nil
}
