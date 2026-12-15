package graphstorage

import (
	"context"
	"sort"

	graph "github.com/myceldb/mycel/internal/graph/model"
	schema "github.com/myceldb/mycel/internal/schema/model"
)

// NodeVersionSnapshot and EdgeVersionSnapshot preserve authoritative graph
// MVCC history across Raft snapshot installation.
type NodeVersionSnapshot struct {
	Revision uint64     `json:"revision"`
	Node     graph.Node `json:"node"`
	Deleted  bool       `json:"deleted,omitempty"`
}

type EdgeVersionSnapshot struct {
	Revision uint64     `json:"revision"`
	Edge     graph.Edge `json:"edge"`
	Deleted  bool       `json:"deleted,omitempty"`
}

// DomainSchemaVersionSnapshot preserves authoritative schema/catalog history
// across Raft snapshot installation.
type DomainSchemaVersionSnapshot struct {
	Revision uint64              `json:"revision"`
	Schema   schema.DomainSchema `json:"schema"`
	Deleted  bool                `json:"deleted,omitempty"`
}

func (s *LocalStore) VersionSnapshots(ctx context.Context) ([]NodeVersionSnapshot, []EdgeVersionSnapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	nodes := make([]NodeVersionSnapshot, 0)
	for id, versions := range s.nodeHistory {
		for _, version := range versions {
			node := cloneNode(version.Entity)
			if version.Deleted {
				node = graph.Node{ID: id}
			}
			nodes = append(nodes, NodeVersionSnapshot{Revision: version.Revision, Node: node, Deleted: version.Deleted})
		}
	}
	edges := make([]EdgeVersionSnapshot, 0)
	for id, versions := range s.edgeHistory {
		for _, version := range versions {
			edge := cloneEdge(version.Entity)
			if version.Deleted {
				edge = graph.Edge{ID: id}
			}
			edges = append(edges, EdgeVersionSnapshot{Revision: version.Revision, Edge: edge, Deleted: version.Deleted})
		}
	}
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].Revision == nodes[j].Revision {
			return nodes[i].Node.ID.String() < nodes[j].Node.ID.String()
		}
		return nodes[i].Revision < nodes[j].Revision
	})
	sort.Slice(edges, func(i, j int) bool {
		if edges[i].Revision == edges[j].Revision {
			return edges[i].Edge.ID.String() < edges[j].Edge.ID.String()
		}
		return edges[i].Revision < edges[j].Revision
	})
	return nodes, edges, nil
}

func (s *LocalStore) DomainSchemaVersionSnapshots(ctx context.Context) ([]DomainSchemaVersionSnapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([]DomainSchemaVersionSnapshot, 0, len(s.domainSchemaHistory))
	for _, version := range s.domainSchemaHistory {
		out = append(out, DomainSchemaVersionSnapshot{Revision: version.Revision, Schema: cloneDomainSchema(version.Schema), Deleted: version.Deleted})
	}
	return out, nil
}
