package admin

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	"github.com/myceldb/mycel/internal/clustering"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const embeddingCatalogTimeout = 5 * time.Second

var errEmbeddingCatalogRoute = status.Error(codes.Unavailable, "embedding catalog System leader route is unavailable")

type embeddingCatalogRaft struct {
	manager         *clustering.Manager
	groups          *consensus.MultiGroup
	addrs           []string
	client          backend.Client
	validateSession func(context.Context, daemonauth.Principal) error
}

type embeddingCatalogRoute struct {
	clusterID string
	local     consensus.NodeID
	state     consensus.ReadinessState
}

// WithEmbeddingCatalogRaft enables leader routing for the two public catalog
// reads. All other embedding catalog operations retain their existing path.
func (s *AdminInferenceService) WithEmbeddingCatalogRaft(manager *clustering.Manager, groups *consensus.MultiGroup, addrs []string, client backend.Client, validateSession func(context.Context, daemonauth.Principal) error) {
	s.embeddingCatalogRaft = &embeddingCatalogRaft{manager: manager, groups: groups, addrs: slices.Clone(addrs), client: client, validateSession: validateSession}
}

func (r *embeddingCatalogRaft) route() (embeddingCatalogRoute, error) {
	if r == nil || r.groups == nil || r.validateSession == nil {
		return embeddingCatalogRoute{}, errEmbeddingCatalogRoute
	}
	id := r.manager.ClientForwardingClusterID()
	group, ok := r.groups.Group(consensus.SystemGroupID)
	if id == "" || !ok || group == nil {
		return embeddingCatalogRoute{}, errEmbeddingCatalogRoute
	}
	state, local := group.ReadinessState(), r.groups.NodeID()
	meta := r.manager.SystemMetadata()
	if state.Unusable || state.Leader == 0 || state.Term == 0 || meta.ClusterID != id || !embeddingCatalogSystemMember(meta, local) || !embeddingCatalogSystemMember(meta, state.Leader) {
		return embeddingCatalogRoute{}, errEmbeddingCatalogRoute
	}
	return embeddingCatalogRoute{clusterID: id, local: local, state: state}, nil
}

func embeddingCatalogSystemMember(meta consensus.SystemMetadata, id consensus.NodeID) bool {
	for _, node := range meta.Nodes {
		if node.RaftNodeID == uint64(id) && id != 0 {
			return true
		}
	}
	return false
}

func (s *AdminInferenceService) authorizeEmbeddingCatalogRead(ctx context.Context) (daemonauth.Principal, error) {
	return s.requireInferenceCapability(ctx, capEmbeddingTypeRead, principalservice.AccessScope{Type: "system"})
}

// Check before publishing success or absence, including on a follower after
// its RPC returns. On the leader, the catalog read has already established a
// fresh quorum barrier and waited for applied System state before this check.
func (s *AdminInferenceService) finishEmbeddingCatalogRead(ctx context.Context, caller daemonauth.Principal, route embeddingCatalogRoute, readErr error) error {
	if err := s.finishEmbeddingCatalogInternalRead(ctx, caller, route, readErr); err != nil {
		return err
	}
	if _, err := s.authorizeEmbeddingCatalogRead(ctx); err != nil {
		return err
	}
	return readErr
}

// finishEmbeddingCatalogInternalRead validates the authenticated peer bridge
// without adding a second public catalog capability requirement. The outer
// admin operation has already authorized the requested mutation.
func (s *AdminInferenceService) finishEmbeddingCatalogInternalRead(ctx context.Context, caller daemonauth.Principal, route embeddingCatalogRoute, readErr error) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	if readErr != nil && status.Code(readErr) != codes.NotFound {
		return readErr
	}
	r := s.embeddingCatalogRaft
	if err := r.validateSession(ctx, caller); err != nil {
		return err
	}
	if after, err := r.route(); err != nil || after != route {
		return errEmbeddingCatalogRoute
	}
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	return nil
}

func readEmbeddingCatalog[Request, Response proto.Message](ctx context.Context, s *AdminInferenceService, req Request, reply Response, op backend.EmbeddingCatalogOperation, localRead func(context.Context, Request) (Response, error)) (Response, error) {
	var zero Response
	caller, err := s.authorizeEmbeddingCatalogRead(ctx)
	if err != nil {
		return zero, err
	}
	r := s.embeddingCatalogRaft
	if r == nil {
		return localRead(ctx, req)
	}
	ctx, cancel := context.WithTimeout(ctx, embeddingCatalogTimeout)
	defer cancel()
	route, err := r.route()
	if err != nil {
		return zero, err
	}
	if route.local == route.state.Leader {
		reply, err = localRead(ctx, req)
	} else {
		err = r.forward(ctx, route, caller, op, req, reply)
	}
	if err := s.finishEmbeddingCatalogRead(ctx, caller, route, err); err != nil {
		return zero, err
	}
	return reply, nil
}

func (r *embeddingCatalogRaft) forward(ctx context.Context, route embeddingCatalogRoute, caller daemonauth.Principal, op backend.EmbeddingCatalogOperation, req, reply proto.Message) error {
	leader := route.state.Leader
	if uint64(leader) > uint64(len(r.addrs)) || r.addrs[leader-1] == "" {
		return errEmbeddingCatalogRoute
	}
	payload, err := proto.Marshal(req)
	if err != nil {
		return status.Error(codes.InvalidArgument, "invalid embedding catalog request")
	}
	return r.forwardPayload(ctx, route, caller, op, payload, reply)
}

func (r *embeddingCatalogRaft) forwardPayload(ctx context.Context, route embeddingCatalogRoute, caller daemonauth.Principal, op backend.EmbeddingCatalogOperation, payload []byte, reply proto.Message) error {
	leader := route.state.Leader
	if uint64(leader) > uint64(len(r.addrs)) || r.addrs[leader-1] == "" {
		return errEmbeddingCatalogRoute
	}
	result, err := r.client.ReadEmbeddingCatalog(ctx, r.addrs[leader-1], backend.EmbeddingCatalogRead{
		ClusterID: route.clusterID, SourceNodeID: uint64(route.local), LeaderNodeID: uint64(leader), LeaderTerm: route.state.Term,
		PrincipalID: caller.PrincipalID, AuthSessionID: caller.AuthSessionID, Operation: op, Payload: payload,
	})
	if err != nil {
		switch status.Code(err) {
		case codes.NotFound, codes.InvalidArgument, codes.Unauthenticated, codes.PermissionDenied:
			return err
		default:
			// A down or older leader does not authorize a local fallback.
			return errEmbeddingCatalogRoute
		}
	}
	if err := proto.Unmarshal(result, reply); err != nil {
		return status.Error(codes.Unavailable, "invalid embedding catalog response from System leader")
	}
	return nil
}

// ReadForwardedEmbeddingCatalog is called only by the authenticated backend.
// Do not dispatch through the public handlers: this RPC is strictly one hop.
func (s *AdminInferenceService) ReadForwardedEmbeddingCatalog(ctx context.Context, req backend.EmbeddingCatalogRead) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, embeddingCatalogTimeout)
	defer cancel()
	r := s.embeddingCatalogRaft
	route, err := r.route()
	source := consensus.NodeID(req.SourceNodeID)
	if err != nil || route.clusterID != req.ClusterID || route.local != route.state.Leader || uint64(route.local) != req.LeaderNodeID || route.state.Term != req.LeaderTerm || source == route.local || !embeddingCatalogSystemMember(r.manager.SystemMetadata(), source) {
		return nil, errEmbeddingCatalogRoute
	}
	caller := daemonauth.Principal{PrincipalID: req.PrincipalID, AuthSessionID: req.AuthSessionID}
	ctx = daemonauth.ContextWithPrincipal(ctx, caller)
	if err := r.validateSession(ctx, caller); err != nil {
		return nil, err
	}
	internal := req.Operation == backend.EmbeddingCatalogInternalGet || req.Operation == backend.EmbeddingCatalogInternalUsageClaimGet || req.Operation == backend.EmbeddingCatalogInternalPopulationGet
	if !internal {
		if _, err := s.authorizeEmbeddingCatalogRead(ctx); err != nil {
			return nil, err
		}
	}
	var reply proto.Message
	switch req.Operation {
	case backend.EmbeddingCatalogGet, backend.EmbeddingCatalogInternalGet:
		read := new(adminv1.GetEmbeddingTypeRequest)
		if err := proto.Unmarshal(req.Payload, read); err != nil {
			return nil, status.Error(codes.InvalidArgument, "invalid GetEmbeddingType request")
		}
		reply, err = s.getEmbeddingType(ctx, read)
	case backend.EmbeddingCatalogList:
		read := new(adminv1.ListEmbeddingTypesRequest)
		if err := proto.Unmarshal(req.Payload, read); err != nil {
			return nil, status.Error(codes.InvalidArgument, "invalid ListEmbeddingTypes request")
		}
		reply, err = s.listEmbeddingTypes(ctx, read)
	case backend.EmbeddingCatalogInternalPopulationGet:
		read := struct {
			SpaceID  string `json:"space_id"`
			DomainID string `json:"domain_id"`
		}{}
		if err := json.Unmarshal(req.Payload, &read); err != nil || read.SpaceID == "" || read.DomainID == "" {
			return nil, status.Error(codes.InvalidArgument, "invalid domain access population read request")
		}
		populationSource, ok := s.authorizer.(interface {
			ClassifyDomainAccessPopulation(context.Context, string, string) (principalservice.DomainAccessPopulation, error)
		})
		if !ok {
			return nil, status.Error(codes.Unavailable, "domain access population source is unavailable")
		}
		population, populationErr := populationSource.ClassifyDomainAccessPopulation(ctx, read.SpaceID, read.DomainID)
		if populationErr != nil {
			return nil, populationErr
		}
		encoded, encodeErr := json.Marshal(population)
		if encodeErr != nil {
			return nil, status.Error(codes.Internal, "encode domain access population response")
		}
		reply = &wrapperspb.BytesValue{Value: encoded}
	case backend.EmbeddingCatalogInternalUsageClaimGet:
		read := new(embeddingCatalogUsageClaimRead)
		if err := json.Unmarshal(req.Payload, read); err != nil || read.UsageClaimID == "" {
			return nil, status.Error(codes.InvalidArgument, "invalid usage claim read request")
		}
		catalog, catalogErr := s.requireEmbeddingTypeCatalog()
		if catalogErr != nil {
			return nil, catalogErr
		}
		claim, claimErr := catalog.GetUsageClaim(ctx, catalogmodel.UsageClaimID(read.UsageClaimID))
		if claimErr != nil {
			return nil, claimErr
		}
		reply = &adminv1.ListEmbeddingTypeUsageClaimsResponse{UsageClaims: []*adminv1.EmbeddingTypeUsageClaim{usageClaimToProto(claim)}}
	default:
		return nil, status.Error(codes.InvalidArgument, "unknown embedding catalog read operation")
	}
	var finishErr error
	if internal {
		finishErr = s.finishEmbeddingCatalogInternalRead(ctx, caller, route, err)
	} else {
		finishErr = s.finishEmbeddingCatalogRead(ctx, caller, route, err)
	}
	if finishErr != nil {
		return nil, finishErr
	}
	payload, err := proto.Marshal(reply)
	if err != nil {
		return nil, status.Error(codes.Internal, "encode embedding catalog response")
	}
	return payload, nil
}
