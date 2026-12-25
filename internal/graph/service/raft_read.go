package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	domaingraph "github.com/myceldb/mycel/internal/graph/model"
	graphquery "github.com/myceldb/mycel/internal/graph/query"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	domainspace "github.com/myceldb/mycel/internal/space/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Phase F read-consistency contract for raft-mode graph reads:
//
//   - Strong committed reads are the default. A committed/read-only graph read
//     must route to the owning partition leader and pass a raft ReadIndex/apply
//     barrier before reading local graph storage.
//   - Read-write transaction reads are overlay reads. They must stay on the
//     transaction home node and require that home node to remain the local
//     partition leader, so staged overlay state is never bypassed by forwarding
//     to another node.
//   - Stale/local follower reads are disallowed unless a future explicit
//     request/config opt-in labels the response as stale and excludes it from
//     write validation, transaction base-revision lookup, authorization, and
//     schema/edge endpoint validation paths.
//   - If the leader, route, read-index quorum, or apply barrier is unavailable,
//     raft-mode reads fail closed instead of falling back to local file state.
//   - Read-only transactions are repeatable-read snapshots pinned to their
//     base revision. BeginTransaction records a strong base revision, and each
//     read-only graph read still performs a fresh strong barrier to ensure the
//     local store has applied at least that revision before serving historical
//     entity versions. Reads fail closed if local state is behind the base
//     revision.
//
// F0 documents this contract and inventories the current read paths. F1/F2
// added consensus ReadIndex and graph strong-read barrier enforcement; F3 made
// the previous read-only transaction model explicit. mycel#26 changes read-only
// transactions to historical snapshot reads.
// See docs/implementation/phase-f-read-consistency-inventory.md.
// See docs/implementation/phase-f-read-consistency-model-implementation-plan.md.
type raftGraphReadRequest struct {
	Op       string `json:"op"`
	SpaceID  string `json:"space_id"`
	DomainID string `json:"domain_id,omitempty"`
	Tx       struct {
		ID, SessionID, PrincipalID, SpaceID, DomainID, Mode, State string
		HomeNodeID                                                 uint64
		BaseRevision                                               int64
	} `json:"tx"`
	ID                      string                             `json:"id,omitempty"`
	PrincipalID             string                             `json:"principal_id,omitempty"`
	IdempotencyKey          string                             `json:"idempotency_key,omitempty"`
	PageSize                int                                `json:"page_size,omitempty"`
	PageToken               string                             `json:"page_token,omitempty"`
	Revision                uint64                             `json:"revision,omitempty"`
	NodeScan                graphquery.NodeScan                `json:"node_scan,omitempty"`
	SchemaHash              string                             `json:"schema_hash,omitempty"`
	Indexes                 []schemamodel.IndexDefinition      `json:"indexes,omitempty"`
	LabelScan               graphquery.LabelScan               `json:"label_scan,omitempty"`
	TagScan                 graphquery.TagScan                 `json:"tag_scan,omitempty"`
	OrderedNodePropertyScan graphquery.OrderedNodePropertyScan `json:"ordered_node_property_scan,omitempty"`
	AdjacencyScan           graphquery.AdjacencyScan           `json:"adjacency_scan,omitempty"`
	SubtreeScan             graphquery.SubtreeScan             `json:"subtree_scan,omitempty"`
}

type StrongReadContext struct {
	GroupID          consensus.GroupID    `json:"group_id,omitempty"`
	PartitionID      uint32               `json:"partition_id,omitempty"`
	LeaderNodeID     consensus.NodeID     `json:"leader_node_id,omitempty"`
	ReadIndex        uint64               `json:"read_index,omitempty"`
	AppliedIndex     uint64               `json:"applied_index,omitempty"`
	ObservedRevision int64                `json:"observed_revision,omitempty"`
	Strong           bool                 `json:"strong,omitempty"`
	Dependencies     []RevisionDependency `json:"dependencies,omitempty"`
}

type raftGraphNodeResponse struct {
	Node domaingraph.Node   `json:"node"`
	Read *StrongReadContext `json:"read,omitempty"`
}
type raftGraphNodesResponse struct {
	Nodes         []domaingraph.Node          `json:"nodes"`
	NextPageToken string                      `json:"next_page_token"`
	Stats         graphquery.IndexedReadStats `json:"stats,omitempty"`
	Read          *StrongReadContext          `json:"read,omitempty"`
}

type raftGraphReadViewResponse struct {
	Identity string             `json:"identity"`
	Read     *StrongReadContext `json:"read,omitempty"`
}
type raftGraphEdgeResponse struct {
	Edge domaingraph.Edge   `json:"edge"`
	Read *StrongReadContext `json:"read,omitempty"`
}
type raftGraphOptionalEdgeResponse struct {
	Edge *domaingraph.Edge  `json:"edge,omitempty"`
	Read *StrongReadContext `json:"read,omitempty"`
}
type raftGraphEdgesResponse struct {
	Edges         []domaingraph.Edge `json:"edges"`
	NextPageToken string             `json:"next_page_token"`
	Read          *StrongReadContext `json:"read,omitempty"`
}

type raftGraphRevisionResponse struct {
	Revision int64              `json:"revision"`
	Read     *StrongReadContext `json:"read,omitempty"`
}

type raftGraphSchemaResponse struct {
	Schema         schemamodel.DomainSchema `json:"schema"`
	Revision       uint64                   `json:"revision"`
	SchemaRevision uint64                   `json:"schema_revision"`
	Read           *StrongReadContext       `json:"read,omitempty"`
}

type raftGraphCountResponse struct {
	Count int                `json:"count"`
	Read  *StrongReadContext `json:"read,omitempty"`
}

type raftGraphIndexedNodesResponse struct {
	Nodes         []domaingraph.Node          `json:"nodes"`
	NextPageToken string                      `json:"next_page_token"`
	Stats         graphquery.IndexedReadStats `json:"stats"`
	Read          *StrongReadContext          `json:"read,omitempty"`
}

type raftGraphIndexedEdgesResponse struct {
	Edges         []domaingraph.Edge          `json:"edges"`
	NextPageToken string                      `json:"next_page_token"`
	Stats         graphquery.IndexedReadStats `json:"stats"`
	Read          *StrongReadContext          `json:"read,omitempty"`
}

type raftGraphSubtreeResponse struct {
	Result graphquery.SubtreeResult    `json:"result"`
	Stats  graphquery.IndexedReadStats `json:"stats"`
	Read   *StrongReadContext          `json:"read,omitempty"`
}

type raftGraphOKResponse struct {
	OK   bool               `json:"ok"`
	Read *StrongReadContext `json:"read,omitempty"`
}

type raftGraphIdempotencyResponse struct {
	Commit graphchange.CommitResult `json:"commit"`
	Found  bool                     `json:"found"`
	Read   *StrongReadContext       `json:"read,omitempty"`
}

func (m *Module) EnableExperimentalRaftNetworking(local consensus.NodeID, addrs []string, client backend.Client) {
	m.raftLocalNode = local
	m.raftNodeAddrs = append([]string(nil), addrs...)
	m.raftBackendClient = client
	if token := client.AuthToken; strings.TrimSpace(token) != "" {
		sum := sha256.Sum256([]byte("mycel.graph.revision-fence.v2\x00" + token))
		m.revisionFenceMACKey = append([]byte(nil), sum[:]...)
	}
}

// SetForwardingConnPool injects the runtime-owned transport during startup.
func (m *Module) SetForwardingConnPool(pool *backend.ForwardingConnPool) {
	m.raftBackendClient = m.raftBackendClient.WithForwardingConnPool(pool)
}

func (m *Module) shouldForwardRaftGraphRead(spaceID string) (consensus.NodeID, bool, error) {
	leader, local, err := m.raftGraphRoute(spaceID)
	if err != nil || leader == 0 {
		return 0, false, err
	}
	return leader, leader != local, nil
}

func (m *Module) shouldForwardRaftGraphTransactionRead(tx sessionmodel.GraphTransaction) (consensus.NodeID, bool, error) {
	if tx.Mode == sessionmodel.TransactionModeReadWrite {
		if err := m.requireRaftGraphWriteRoute(tx.SpaceID); err != nil {
			return 0, false, err
		}
		return 0, false, nil
	}
	return m.shouldForwardRaftGraphRead(tx.SpaceID)
}

func (m *Module) RequireLocalGraphWriteLeader(ctx context.Context, spaceID string) error {
	return m.requireLocalRaftGraphWriteRoute(spaceID)
}

func (m *Module) GraphWriteRoute(ctx context.Context, spaceID string) (consensus.NodeID, consensus.NodeID, error) {
	return m.raftGraphRoute(spaceID)
}

func (m *Module) requireRaftGraphWriteRoute(spaceID string) error {
	if m.raftGroups == nil {
		return m.requireLocalWriteAllowed()
	}
	leader, _, err := m.raftGraphRoute(spaceID)
	if err != nil || leader == 0 {
		return err
	}
	return nil
}

func (m *Module) requireLocalRaftGraphWriteRoute(spaceID string) error {
	if m.raftGroups == nil {
		return m.requireLocalWriteAllowed()
	}
	leader, local, err := m.raftGraphRoute(spaceID)
	if err != nil || leader == 0 {
		return err
	}
	if leader != local {
		return raftGraphUnavailable("raft graph write for space %s is not local to partition leader %d", spaceID, leader)
	}
	return nil
}

func (m *Module) raftGraphRoute(spaceID string) (leader consensus.NodeID, local consensus.NodeID, err error) {
	leader, local, _, _, err = m.raftGraphGroupRoute(spaceID)
	return leader, local, err
}

func (m *Module) raftGraphGroupRoute(spaceID string) (leader consensus.NodeID, local consensus.NodeID, group *consensus.Group, partitionID uint32, err error) {
	if m.raftGroups == nil {
		return 0, 0, nil, 0, nil
	}
	local = m.raftLocalNode
	if local == 0 {
		local = m.raftGroups.NodeID()
	}
	if local == 0 {
		return 0, 0, nil, 0, raftGraphUnavailable("raft graph routing is not configured")
	}
	if m.raftPartitionCount == 0 {
		return 0, 0, nil, 0, raftGraphUnavailable("raft partition count is not configured")
	}
	parsed, err := uuid.Parse(spaceID)
	if err != nil {
		return 0, 0, nil, 0, err
	}
	cmd, err := consensus.NewSpaceCommand(domainspace.SpaceID(parsed), m.raftPartitionCount, recordTypeGraphCommit, nil, "graph-route")
	if err != nil {
		return 0, 0, nil, 0, err
	}
	partitionID = cmd.PartitionID
	g, ok := m.raftGroups.Group(consensus.PartitionGroupID(partitionID))
	if !ok || g == nil {
		return 0, 0, nil, partitionID, raftGraphUnavailable("raft partition group %d is not available", partitionID)
	}
	leader = g.Leader()
	if leader == 0 {
		return 0, 0, nil, partitionID, raftGraphUnavailable("raft partition group %d has no leader", partitionID)
	}
	return leader, local, g, partitionID, nil
}

func (m *Module) addNodeRevisionDependencies(ctx context.Context, tx sessionmodel.GraphTransaction, read *StrongReadContext, nodes []domaingraph.Node) (*StrongReadContext, error) {
	for _, node := range nodes {
		var err error
		read, err = m.addNodeRevisionDependency(ctx, tx, read, node.ID)
		if err != nil {
			return read, err
		}
	}
	return read, nil
}

func (m *Module) addEdgeRevisionDependencies(ctx context.Context, tx sessionmodel.GraphTransaction, read *StrongReadContext, edges []domaingraph.Edge) (*StrongReadContext, error) {
	for _, edge := range edges {
		var err error
		read, err = m.addEdgeRevisionDependency(ctx, tx, read, edge.ID)
		if err != nil {
			return read, err
		}
	}
	return read, nil
}

func (m *Module) addNodeRevisionDependency(ctx context.Context, tx sessionmodel.GraphTransaction, read *StrongReadContext, id domaingraph.NodeID) (*StrongReadContext, error) {
	store, err := m.store(ctx, tx.SpaceID, tx.DomainID)
	if err != nil {
		return read, err
	}
	if read == nil {
		read = &StrongReadContext{}
	}
	read.Dependencies = append(read.Dependencies, RevisionDependency{Kind: "node", ID: id.String(), Revision: store.NodeRevision(id)})
	return read, nil
}

func (m *Module) addEdgeRevisionDependency(ctx context.Context, tx sessionmodel.GraphTransaction, read *StrongReadContext, id domaingraph.EdgeID) (*StrongReadContext, error) {
	store, err := m.store(ctx, tx.SpaceID, tx.DomainID)
	if err != nil {
		return read, err
	}
	if read == nil {
		read = &StrongReadContext{}
	}
	read.Dependencies = append(read.Dependencies, RevisionDependency{Kind: "edge", ID: id.String(), Revision: store.EdgeRevision(id)})
	return read, nil
}

type replicaIndexBuildReadContextKey struct{}

// WithReplicaIndexBuildRead permits replica-local physical index builders to
// fence local replicated graph state through a quorum-backed replica read. It
// must not be used for ordinary client reads or authoritative mutations.
func WithReplicaIndexBuildRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, replicaIndexBuildReadContextKey{}, true)
}

func (m *Module) strongGraphRead(ctx context.Context, spaceID string) (*StrongReadContext, error) {
	if m.raftGroups == nil {
		return nil, nil
	}
	if allowed, _ := ctx.Value(replicaIndexBuildReadContextKey{}).(bool); allowed {
		return m.replicaIndexBuildRead(ctx, spaceID)
	}
	leader, local, group, partitionID, err := m.raftGraphGroupRoute(spaceID)
	if err != nil {
		return nil, err
	}
	if group == nil {
		return nil, nil
	}
	if leader != local {
		return nil, raftGraphUnavailable("raft graph strong read for space %s reached non-leader node %d; leader is %d", spaceID, local, leader)
	}
	barrier, err := group.LinearizableRead(ctx)
	if err != nil {
		return nil, mapRaftReadBarrierError(partitionID, err)
	}
	_, _, applied := group.Progress()
	return &StrongReadContext{GroupID: consensus.PartitionGroupID(partitionID), PartitionID: partitionID, LeaderNodeID: leader, ReadIndex: barrier.Index, AppliedIndex: applied, Strong: true}, nil
}

func (m *Module) replicaIndexBuildRead(ctx context.Context, spaceID string) (*StrongReadContext, error) {
	leader, _, group, partitionID, err := m.raftGraphGroupRoute(spaceID)
	if err != nil {
		return nil, err
	}
	if group == nil {
		return nil, nil
	}
	barrier, err := group.LinearizableReplicaRead(ctx)
	if err != nil {
		return nil, mapRaftReadBarrierError(partitionID, err)
	}
	_, _, applied := group.Progress()
	return &StrongReadContext{GroupID: consensus.PartitionGroupID(partitionID), PartitionID: partitionID, LeaderNodeID: leader, ReadIndex: barrier.Index, AppliedIndex: applied, Strong: true}, nil
}

func (m *Module) strongGraphReadForTransaction(ctx context.Context, tx sessionmodel.GraphTransaction) (*StrongReadContext, error) {
	if tx.Mode == sessionmodel.TransactionModeReadWrite {
		RecordOverlayRead(ctx)
		return nil, nil
	}
	read, err := m.strongGraphRead(ctx, tx.SpaceID)
	if err != nil {
		return nil, err
	}
	store, err := m.store(ctx, tx.SpaceID, tx.DomainID)
	if err != nil {
		return read, err
	}
	observedRevision := int64(store.Revision())
	if read != nil {
		read.ObservedRevision = observedRevision
		RecordStrongReadContext(ctx, read)
	}
	if tx.BaseRevision > 0 && observedRevision < tx.BaseRevision {
		return read, raftGraphUnavailable("read-only graph transaction base revision %d is ahead of observed graph revision %d", tx.BaseRevision, observedRevision)
	}
	return read, nil
}

func mapRaftReadBarrierError(partitionID uint32, err error) error {
	if errors.Is(err, context.Canceled) {
		return err
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Errorf(codes.DeadlineExceeded, "raft graph strong read for partition %d timed out: %v", partitionID, err)
	}
	return raftGraphUnavailable("raft graph strong read for partition %d failed: %v", partitionID, err)
}

func raftGraphUnavailable(format string, args ...any) error {
	return status.Errorf(codes.Unavailable, format, args...)
}

func (m *Module) forwardRaftGraphRead(ctx context.Context, leader consensus.NodeID, req raftGraphReadRequest, out any) error {
	idx := int(leader) - 1
	if idx < 0 || idx >= len(m.raftNodeAddrs) || m.raftNodeAddrs[idx] == "" {
		return fmt.Errorf("raft leader %d has no configured backend address", leader)
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return err
	}
	res, err := m.raftBackendClient.ExecuteRaftGraphRead(ctx, m.raftNodeAddrs[idx], req.SpaceID, payload)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(res, out); err != nil {
		return err
	}
	recordForwardedRaftGraphRead(ctx, out)
	return nil
}

func recordForwardedRaftGraphRead(ctx context.Context, out any) {
	switch res := out.(type) {
	case *raftGraphNodeResponse:
		RecordStrongReadContext(ctx, res.Read)
	case *raftGraphNodesResponse:
		RecordStrongReadContext(ctx, res.Read)
	case *raftGraphReadViewResponse:
		RecordStrongReadContext(ctx, res.Read)
	case *raftGraphEdgeResponse:
		RecordStrongReadContext(ctx, res.Read)
	case *raftGraphOptionalEdgeResponse:
		RecordStrongReadContext(ctx, res.Read)
	case *raftGraphEdgesResponse:
		RecordStrongReadContext(ctx, res.Read)
	case *raftGraphRevisionResponse:
		RecordStrongReadContext(ctx, res.Read)
	case *raftGraphSchemaResponse:
		RecordStrongReadContext(ctx, res.Read)
	case *raftGraphCountResponse:
		RecordStrongReadContext(ctx, res.Read)
	case *raftGraphIndexedNodesResponse:
		RecordStrongReadContext(ctx, res.Read)
	case *raftGraphIndexedEdgesResponse:
		RecordStrongReadContext(ctx, res.Read)
	case *raftGraphSubtreeResponse:
		RecordStrongReadContext(ctx, res.Read)
	case *raftGraphOKResponse:
		RecordStrongReadContext(ctx, res.Read)
	case *raftGraphIdempotencyResponse:
		RecordStrongReadContext(ctx, res.Read)
	}
}

func (m *Module) ExecuteLocalRaftGraphRead(ctx context.Context, spaceID string, payload []byte) (response []byte, responseErr error) {
	defer func() {
		responseErr = mapRaftGraphReadBoundaryError(responseErr)
	}()
	var req raftGraphReadRequest
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil, err
	}
	if req.SpaceID == "" {
		req.SpaceID = spaceID
	}
	if strings.TrimSpace(req.SpaceID) != strings.TrimSpace(spaceID) {
		return nil, status.Error(codes.InvalidArgument, "raft graph read space_id mismatch")
	}
	if leader, local, err := m.raftGraphRoute(req.SpaceID); err != nil {
		return nil, err
	} else if leader != 0 && leader != local {
		return nil, raftGraphUnavailable("raft graph read for space %s reached non-leader node %d; leader is %d", req.SpaceID, local, leader)
	}
	tx := req.toTx()
	if strings.TrimSpace(tx.SpaceID) == "" {
		tx.SpaceID = req.SpaceID
	}
	if strings.TrimSpace(tx.DomainID) == "" {
		tx.DomainID = req.DomainID
	}
	var read *StrongReadContext
	if tx.Mode != sessionmodel.TransactionModeReadWrite {
		var err error
		if strings.TrimSpace(tx.DomainID) == "" {
			read, err = m.strongGraphRead(ctx, req.SpaceID)
		} else {
			read, err = m.strongGraphReadForTransaction(ctx, tx)
		}
		if err != nil {
			return nil, err
		}
	}
	switch req.Op {
	case "get_node":
		id, err := parseUUID[domaingraph.NodeID](req.ID, "node_id")
		if err != nil {
			return nil, err
		}
		n, err := m.node(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		read, err = m.addNodeRevisionDependency(ctx, tx, read, id)
		if err != nil {
			return nil, err
		}
		return json.Marshal(raftGraphNodeResponse{Node: n, Read: read})
	case "list_nodes":
		n, next, stats, err := m.scanNodesLocal(ctx, tx, graphquery.NodeScan{Limit: req.PageSize, Cursor: req.PageToken, ExamineLimit: req.PageSize})
		if err != nil {
			return nil, err
		}
		read, err = m.addNodeRevisionDependencies(ctx, tx, read, n)
		if err != nil {
			return nil, err
		}
		return json.Marshal(raftGraphNodesResponse{Nodes: n, NextPageToken: next, Stats: stats, Read: read})
	case "scan_nodes":
		n, next, stats, err := m.scanNodesLocal(ctx, tx, req.NodeScan)
		if err != nil {
			return nil, err
		}
		read, err = m.addNodeRevisionDependencies(ctx, tx, read, n)
		if err != nil {
			return nil, err
		}
		return json.Marshal(raftGraphNodesResponse{Nodes: n, NextPageToken: next, Stats: stats, Read: read})
	case "read_view_identity":
		return json.Marshal(raftGraphReadViewResponse{Identity: m.readViewIdentityLocal(tx), Read: read})
	case "configure_indexes":
		store, err := m.store(ctx, tx.SpaceID, tx.DomainID)
		if err != nil {
			return nil, err
		}
		if err := store.ConfigureIndexes(ctx, mustDomainID(tx.DomainID), req.SchemaHash, req.Indexes); err != nil {
			return nil, mapStorageError(err)
		}
		return json.Marshal(raftGraphOKResponse{OK: true, Read: read})
	case "scan_label":
		n, next, stats, err := m.ScanLabel(ctx, tx, req.LabelScan)
		if err != nil {
			return nil, err
		}
		read, err = m.addNodeRevisionDependencies(ctx, tx, read, n)
		if err != nil {
			return nil, err
		}
		return json.Marshal(raftGraphIndexedNodesResponse{Nodes: n, NextPageToken: next, Stats: stats, Read: read})
	case "scan_tag":
		n, next, stats, err := m.ScanTag(ctx, tx, req.TagScan)
		if err != nil {
			return nil, err
		}
		read, err = m.addNodeRevisionDependencies(ctx, tx, read, n)
		if err != nil {
			return nil, err
		}
		return json.Marshal(raftGraphIndexedNodesResponse{Nodes: n, NextPageToken: next, Stats: stats, Read: read})
	case "scan_node_property_ordered":
		n, next, stats, err := m.ScanNodePropertyOrdered(ctx, tx, req.OrderedNodePropertyScan)
		if err != nil {
			return nil, err
		}
		read, err = m.addNodeRevisionDependencies(ctx, tx, read, n)
		if err != nil {
			return nil, err
		}
		return json.Marshal(raftGraphIndexedNodesResponse{Nodes: n, NextPageToken: next, Stats: stats, Read: read})
	case "scan_adjacency":
		e, next, stats, err := m.ScanAdjacency(ctx, tx, req.AdjacencyScan)
		if err != nil {
			return nil, err
		}
		read, err = m.addEdgeRevisionDependencies(ctx, tx, read, e)
		if err != nil {
			return nil, err
		}
		return json.Marshal(raftGraphIndexedEdgesResponse{Edges: e, NextPageToken: next, Stats: stats, Read: read})
	case "scan_subtree":
		result, stats, err := m.ScanSubtree(ctx, tx, req.SubtreeScan)
		if err != nil {
			return nil, err
		}
		return json.Marshal(raftGraphSubtreeResponse{Result: result, Stats: stats, Read: read})
	case "get_edge":
		id, err := parseUUID[domaingraph.EdgeID](req.ID, "edge_id")
		if err != nil {
			return nil, err
		}
		e, err := m.edge(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		read, err = m.addEdgeRevisionDependency(ctx, tx, read, id)
		if err != nil {
			return nil, err
		}
		return json.Marshal(raftGraphEdgeResponse{Edge: e, Read: read})
	case "list_edges":
		e, next, err := m.listEdgesLocal(ctx, tx, req.PageSize, req.PageToken)
		if err != nil {
			return nil, err
		}
		read, err = m.addEdgeRevisionDependencies(ctx, tx, read, e)
		if err != nil {
			return nil, err
		}
		return json.Marshal(raftGraphEdgesResponse{Edges: e, NextPageToken: next, Read: read})
	case "list_children":
		e, err := m.listChildrenLocal(ctx, tx, req.ID)
		if err != nil {
			return nil, err
		}
		read, err = m.addEdgeRevisionDependencies(ctx, tx, read, e)
		if err != nil {
			return nil, err
		}
		return json.Marshal(raftGraphEdgesResponse{Edges: e, Read: read})
	case "get_parent":
		e, err := m.parentEdgeLocal(ctx, tx, req.ID)
		if err != nil {
			return nil, err
		}
		if e != nil {
			read, err = m.addEdgeRevisionDependencies(ctx, tx, read, []domaingraph.Edge{*e})
			if err != nil {
				return nil, err
			}
		}
		return json.Marshal(raftGraphOptionalEdgeResponse{Edge: e, Read: read})
	case "get_idempotent_commit":
		commit, found, err := m.lookupIdempotentCommitWithDelivery(ctx, req.PrincipalID, req.SpaceID, req.DomainID, req.IdempotencyKey)
		if err != nil {
			return nil, err
		}
		return json.Marshal(raftGraphIdempotencyResponse{Commit: commit, Found: found, Read: read})
	case "ensure_linearizable_domain_schema_read":
		return json.Marshal(raftGraphOKResponse{OK: true, Read: read})
	case "get_domain_schema":
		store, err := m.store(ctx, req.SpaceID, req.DomainID)
		if err != nil {
			if errors.Is(err, graphstorage.ErrNotFound) {
				return nil, status.Error(codes.NotFound, "schema not found")
			}
			return nil, err
		}
		var value schemamodel.DomainSchema
		var schemaRevision uint64
		if req.Revision == 0 {
			value, schemaRevision, err = store.GetDomainSchema(ctx)
		} else {
			value, schemaRevision, err = store.GetDomainSchemaAt(ctx, req.Revision)
		}
		if err != nil {
			if errors.Is(err, graphstorage.ErrNotFound) {
				return nil, status.Error(codes.NotFound, "schema not found")
			}
			return nil, err
		}
		if read != nil {
			read.ObservedRevision = int64(store.Revision())
		}
		return json.Marshal(raftGraphSchemaResponse{Schema: value, Revision: store.Revision(), SchemaRevision: schemaRevision, Read: read})
	case "current_revision":
		var revision int64
		if strings.TrimSpace(req.DomainID) != "" {
			store, err := m.store(ctx, req.SpaceID, req.DomainID)
			if err != nil {
				return nil, err
			}
			revision = int64(store.Revision())
		} else {
			stores, err := m.domainStoresForSpace(ctx, req.SpaceID)
			if err != nil {
				return nil, err
			}
			for _, store := range stores {
				if rev := int64(store.Revision()); rev > revision {
					revision = rev
				}
			}
		}
		if read != nil {
			read.ObservedRevision = revision
		}
		return json.Marshal(raftGraphRevisionResponse{Revision: revision, Read: read})
	case "blob_ref_count":
		id := domaingraph.BlobID(strings.TrimSpace(req.ID))
		if _, err := id.Bytes(); err != nil {
			return nil, fmt.Errorf("%w: invalid blob_id", ErrInvalidInput)
		}
		stores, err := m.domainStoresForSpace(ctx, req.SpaceID)
		if err != nil {
			return nil, err
		}
		count := 0
		for _, store := range stores {
			storeCount, err := store.BlobRefCount(ctx, id)
			if err != nil {
				return nil, mapStorageError(err)
			}
			count += storeCount
		}
		return json.Marshal(raftGraphCountResponse{Count: count, Read: read})
	default:
		return nil, fmt.Errorf("unsupported raft graph read op %q", req.Op)
	}
}

func mapRaftGraphReadBoundaryError(err error) error {
	if err == nil {
		return nil
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		return err
	}
	switch {
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, ErrInvalidInput):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, ErrNotFound):
		return status.Error(codes.NotFound, "graph entity not found")
	case errors.Is(err, ErrUnauthorized):
		return status.Error(codes.PermissionDenied, "graph access denied")
	case errors.Is(err, ErrReadOnly), errors.Is(err, ErrInvalidState):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, ErrConflict):
		return status.Error(codes.Aborted, "graph transaction conflict")
	case errors.Is(err, ErrIdempotencyConflict):
		return status.Error(codes.AlreadyExists, "idempotency key is already bound to a different graph mutation")
	case errors.Is(err, ErrIdempotencyCapacity):
		return status.Error(codes.ResourceExhausted, "graph idempotency retention capacity is exhausted")
	default:
		return err
	}
}

func raftReadRequest(op string, tx sessionmodel.GraphTransaction) raftGraphReadRequest {
	return raftGraphReadRequest{Op: op, SpaceID: tx.SpaceID, Tx: struct {
		ID, SessionID, PrincipalID, SpaceID, DomainID, Mode, State string
		HomeNodeID                                                 uint64
		BaseRevision                                               int64
	}{tx.ID, tx.SessionID, tx.PrincipalID, tx.SpaceID, tx.DomainID, string(tx.Mode), string(tx.State), uint64(tx.HomeNodeID), tx.BaseRevision}}
}
func (r raftGraphReadRequest) toTx() sessionmodel.GraphTransaction {
	return sessionmodel.GraphTransaction{ID: r.Tx.ID, SessionID: r.Tx.SessionID, PrincipalID: r.Tx.PrincipalID, SpaceID: r.Tx.SpaceID, DomainID: r.Tx.DomainID, HomeNodeID: consensus.NodeID(r.Tx.HomeNodeID), Mode: sessionmodel.TransactionMode(r.Tx.Mode), State: sessionmodel.TransactionState(r.Tx.State), BaseRevision: r.Tx.BaseRevision}
}
