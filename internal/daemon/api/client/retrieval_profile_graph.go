package client

import (
	"context"
	"fmt"
	"sort"

	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphquery "github.com/myceldb/mycel/internal/graph/query"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	profileexecution "github.com/myceldb/mycel/internal/search/profile/execution"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

func (s *RetrievalService) executeProfileTraversals(ctx context.Context, scope indexservice.Scope, principal principalIdentity, requestID string, revision uint64, version profilemodel.Version, outcomes map[string]profilePathOutcome, tracker *profileExecutionTracker) (map[string]map[string][]profileexecution.TraversalTarget, error) {
	result := map[string]map[string][]profileexecution.TraversalTarget{}
	if len(version.GraphTraversals) == 0 {
		return result, nil
	}
	tx := sessionmodel.GraphTransaction{ID: "search-profile-" + requestID, PrincipalID: principal.PrincipalID, AuthSessionID: principal.AuthSessionID, SpaceID: scope.SpaceID, DomainID: scope.DomainID, Mode: sessionmodel.TransactionModeReadOnly, State: sessionmodel.TransactionStateActive, BaseRevision: int64(revision)}
	for _, traversal := range version.GraphTraversals {
		if traversal.MaximumDepth > tracker.limits.MaximumTraversalDepth {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonQueryResourceLimitExceeded, "execute profile graph traversal", "maximum traversal depth was lowered below the profile requirement", nil)
		}
		labels := append([]string(nil), traversal.ResolvedEdgeLabels...)
		if len(labels) == 0 {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "execute profile graph traversal", "profile edge labels are unavailable", nil)
		}
		starts := map[string]retrievalmodel.EntityRef{}
		for _, pathID := range traversal.InputPathIDs {
			outcome, ok := outcomes[pathID]
			if !ok {
				continue
			}
			for _, candidate := range outcome.candidates {
				starts[candidate.Entity.Key()] = candidate.Entity
			}
		}
		tracker.graphStarts += uint64(len(starts))
		if err := tracker.validate(); err != nil {
			return nil, err
		}
		bySource := map[string][]profileexecution.TraversalTarget{}
		startKeys := make([]string, 0, len(starts))
		for key := range starts {
			startKeys = append(startKeys, key)
		}
		sort.Strings(startKeys)
		for _, key := range startKeys {
			targets, err := s.walkProfileTraversal(ctx, tx, starts[key], traversal, labels, traversal.ResolvedTargetNodeLabels, tracker)
			if err != nil {
				return nil, err
			}
			bySource[key] = targets
		}
		result[traversal.ID] = bySource
	}
	return result, nil
}

func (s *RetrievalService) walkProfileTraversal(ctx context.Context, tx sessionmodel.GraphTransaction, start retrievalmodel.EntityRef, traversal profilemodel.GraphTraversal, edgeLabels, targetLabels []string, tracker *profileExecutionTracker) ([]profileexecution.TraversalTarget, error) {
	if start.Kind != "node" {
		return nil, nil
	}
	type frontierItem struct {
		id    string
		depth uint32
	}
	frontier := []frontierItem{{start.ID, 0}}
	visited := map[string]struct{}{start.ID: {}}
	targets := map[string]profileexecution.TraversalTarget{}
	for len(frontier) > 0 {
		current := frontier[0]
		frontier = frontier[1:]
		if current.depth >= traversal.MaximumDepth {
			continue
		}
		directions := []graphquery.AdjacencyDirection{}
		switch traversal.Direction {
		case profilemodel.GraphDirectionOutgoing:
			directions = []graphquery.AdjacencyDirection{graphquery.AdjacencyDirectionOut}
		case profilemodel.GraphDirectionIncoming:
			directions = []graphquery.AdjacencyDirection{graphquery.AdjacencyDirectionIn}
		case profilemodel.GraphDirectionUndirected:
			directions = []graphquery.AdjacencyDirection{graphquery.AdjacencyDirectionOut, graphquery.AdjacencyDirectionIn}
		default:
			return nil, fmt.Errorf("unsupported graph direction")
		}
		for _, direction := range directions {
			cursor := ""
			for {
				tracker.adjacency++
				if err := tracker.validate(); err != nil {
					return nil, err
				}
				label := ""
				if len(edgeLabels) != 0 {
					label = edgeLabels[0]
				}
				edges, next, stats, err := s.profileGraph.ScanAdjacency(ctx, tx, graphquery.AdjacencyScan{NodeID: current.id, Label: label, Direction: direction, Limit: 256, Cursor: cursor, ExamineLimit: 1024})
				if err != nil {
					return nil, err
				}
				tracker.edges += uint64(stats.EdgesLoaded)
				tracker.indexEntries += uint64(stats.IndexEntriesScanned)
				if err := tracker.validate(); err != nil {
					return nil, err
				}
				for _, edge := range edges {
					if !graphmodel.EdgeHasLabels(edge, edgeLabels) {
						continue
					}
					nextID := edge.ToID.String()
					if direction == graphquery.AdjacencyDirectionIn {
						nextID = edge.FromID.String()
					}
					depth := current.depth + 1
					if _, seen := visited[nextID]; !seen {
						visited[nextID] = struct{}{}
						frontier = append(frontier, frontierItem{nextID, depth})
					}
					if depth < traversal.MinimumDepth {
						continue
					}
					eligible := true
					if len(targetLabels) != 0 {
						node, err := s.profileGraph.GetNode(ctx, tx, nextID)
						if err != nil {
							return nil, err
						}
						tracker.nodes++
						if err := tracker.validate(); err != nil {
							return nil, err
						}
						eligible = graphmodel.HasLabels(node, targetLabels)
					}
					if !eligible {
						continue
					}
					entity := retrievalmodel.EntityRef{Kind: "node", ID: nextID}
					existing, ok := targets[entity.Key()]
					if !ok || depth < existing.Depth {
						targets[entity.Key()] = profileexecution.TraversalTarget{Entity: entity, Depth: depth}
					}
					tracker.intermediate++
					if traversal.MaximumExpandedEntities != 0 && uint32(len(targets)) > traversal.MaximumExpandedEntities {
						return nil, retrievalmodel.NewError(retrievalmodel.ReasonQueryResourceLimitExceeded, "execute profile graph traversal", "maximum expanded entities was exceeded", nil)
					}
					if err := tracker.validate(); err != nil {
						return nil, err
					}
				}
				if next == "" {
					break
				}
				cursor = next
			}
		}
	}
	out := make([]profileexecution.TraversalTarget, 0, len(targets))
	for _, target := range targets {
		out = append(out, target)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Depth != out[j].Depth {
			return out[i].Depth < out[j].Depth
		}
		return out[i].Entity.Key() < out[j].Entity.Key()
	})
	return out, nil
}
