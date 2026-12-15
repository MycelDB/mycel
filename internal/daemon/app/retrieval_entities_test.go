package app

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalsecurity "github.com/myceldb/mycel/internal/retrieval/security"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

type retrievalEntityTestDomains struct{ denied bool }

func (d retrievalEntityTestDomains) AuthorizeDomainCapability(context.Context, string, string, string, string) error {
	if d.denied {
		return errors.New("denied")
	}
	return nil
}

type retrievalEntityTestGraph struct {
	nodes        []graphmodel.Node
	edges        []graphmodel.Edge
	pinned       uint64
	released     bool
	nodeReads    int
	edgeReads    int
	readRevision uint64
}

func (g *retrievalEntityTestGraph) PinDomainRevision(_ context.Context, _, _ string, revision uint64) (func() error, error) {
	g.pinned = revision
	return func() error { g.released = true; return nil }, nil
}

func (g *retrievalEntityTestGraph) ListNodes(_ context.Context, tx sessionmodel.GraphTransaction, _ int, token string) ([]graphmodel.Node, string, error) {
	g.nodeReads++
	g.readRevision = uint64(tx.BaseRevision)
	if token != "" {
		return nil, "", nil
	}
	return append([]graphmodel.Node(nil), g.nodes...), "", nil
}

func (g *retrievalEntityTestGraph) ListEdges(_ context.Context, tx sessionmodel.GraphTransaction, _ int, token string) ([]graphmodel.Edge, string, error) {
	g.edgeReads++
	g.readRevision = uint64(tx.BaseRevision)
	if token != "" {
		return nil, "", nil
	}
	return append([]graphmodel.Edge(nil), g.edges...), "", nil
}

func TestRetrievalEntityAuthorizerEnumeratesAuthorizedRevisionAndKinds(t *testing.T) {
	nodeA, nodeB, edgeID := uuid.New(), uuid.New(), uuid.New()
	graph := &retrievalEntityTestGraph{
		nodes: []graphmodel.Node{{ID: graphmodel.NodeID(nodeB)}, {ID: graphmodel.NodeID(nodeA)}},
		edges: []graphmodel.Edge{{ID: graphmodel.EdgeID(edgeID)}},
	}
	authorizer := retrievalEntityAuthorizer{graph: graph, domains: retrievalEntityTestDomains{}}
	values, err := authorizer.AuthorizeRetrievalEntities(context.Background(), retrievalsecurity.Scope{SpaceID: "space", DomainID: uuid.NewString()}, uuid.NewString(), retrievalsecurity.EntityAuthorizationRequest{
		Revision: 7, EntityKinds: []derivedmodel.EntityKind{derivedmodel.EntityKindNode}, MaximumEntities: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(values) != 2 || values[0].Key() > values[1].Key() || graph.pinned != 7 || graph.readRevision != 7 || !graph.released || graph.nodeReads != 1 || graph.edgeReads != 0 {
		t.Fatalf("values=%+v graph=%+v", values, graph)
	}
}

func TestRetrievalEntityAuthorizerBoundsAndFailsClosed(t *testing.T) {
	graph := &retrievalEntityTestGraph{nodes: []graphmodel.Node{{ID: graphmodel.NodeID(uuid.New())}, {ID: graphmodel.NodeID(uuid.New())}}}
	authorizer := retrievalEntityAuthorizer{graph: graph, domains: retrievalEntityTestDomains{}}
	_, err := authorizer.AuthorizeRetrievalEntities(context.Background(), retrievalsecurity.Scope{SpaceID: "space", DomainID: uuid.NewString()}, uuid.NewString(), retrievalsecurity.EntityAuthorizationRequest{Revision: 1, MaximumEntities: 1})
	var typed *retrievalmodel.Error
	if !errors.As(err, &typed) || typed.Reason != retrievalmodel.ReasonAuthorizedFallbackPopulationLimitExceeded {
		t.Fatalf("population limit error=%v", err)
	}
	denied := retrievalEntityAuthorizer{graph: graph, domains: retrievalEntityTestDomains{denied: true}}
	_, err = denied.AuthorizeRetrievalEntities(context.Background(), retrievalsecurity.Scope{SpaceID: "space", DomainID: uuid.NewString()}, uuid.NewString(), retrievalsecurity.EntityAuthorizationRequest{
		Revision: 1, EligibleEntities: []retrievalmodel.EntityRef{{Kind: derivedmodel.EntityKindNode, ID: uuid.NewString()}}, MaximumEntities: 1,
	})
	if !errors.As(err, &typed) || typed.Reason != retrievalmodel.ReasonSecurityPopulationUnsupported {
		t.Fatalf("domain authorization error=%v", err)
	}
}
