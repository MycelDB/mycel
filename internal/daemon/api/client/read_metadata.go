package client

import (
	"context"
	"time"

	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	daegraph "github.com/myceldb/mycel/internal/graph/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	daemonspace "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type graphSecurityProviderContextKey struct{}

func readMetadataContext(ctx context.Context, graphs daegraph.Manager) context.Context {
	ctx = context.WithValue(ctx, graphSecurityProviderContextKey{}, graphs)
	if provider, ok := graphs.(daegraph.RevisionFenceKeyProvider); ok {
		return daegraph.WithRevisionWitnessKey(ctx, provider.RevisionFenceMACKey())
	}
	return ctx
}

func withReadMetadataRecorder(ctx context.Context, graphs daegraph.Manager) (context.Context, *daegraph.ReadMetadataRecorder) {
	return daegraph.WithReadMetadataRecorder(readMetadataContext(ctx, graphs))
}

type graphSecurityRevisionProvider interface {
	DomainSecurityRevision(ctx context.Context, spaceID string, domainID string) (uint64, error)
}

func recordReadRevisionDependencies(ctx context.Context, spaces daemonspace.Manager, tx sessionmodel.GraphTransaction, graphManagers ...daegraph.Manager) (func() error, error) {
	var graphs daegraph.Manager
	if len(graphManagers) > 0 {
		graphs = graphManagers[0]
	} else if contextual, ok := ctx.Value(graphSecurityProviderContextKey{}).(daegraph.Manager); ok {
		graphs = contextual
	}
	var readGraphSecurity func() (uint64, error)
	if graphSecurity, ok := graphs.(graphSecurityRevisionProvider); ok {
		readGraphSecurity = func() (uint64, error) { return graphSecurity.DomainSecurityRevision(ctx, tx.SpaceID, tx.DomainID) }
	}
	return recordReadSecurityFences(ctx, spaces, tx, readGraphSecurity)
}

func recordReadSecurityFences(ctx context.Context, spaces daemonspace.Manager, tx sessionmodel.GraphTransaction, readGraphSecurity func() (uint64, error)) (func() error, error) {
	var graphSecurityRevision uint64
	if readGraphSecurity != nil {
		var err error
		graphSecurityRevision, err = readGraphSecurity()
		if err != nil {
			return nil, err
		}
		if graphSecurityRevision > 0 {
			daegraph.RecordReadDependency(ctx, daegraph.RevisionDependency{Kind: "domain_security_overlay", ID: tx.DomainID, Revision: graphSecurityRevision})
		}
	}
	if provider, ok := spaces.(daemonspace.ReadSecurityRevisionProvider); ok {
		principalRevision, sessionRevision, spaceRevision, domainRevision, err := provider.ReadSecurityRevisions(ctx, tx.PrincipalID, tx.AuthSessionID, tx.SpaceID, tx.DomainID)
		if err != nil {
			return nil, err
		}
		for _, dependency := range []daegraph.RevisionDependency{
			{Kind: "authorization", ID: tx.PrincipalID, Revision: principalRevision},
			{Kind: "auth_session", ID: tx.AuthSessionID, Revision: sessionRevision},
			{Kind: "space_visibility", ID: tx.SpaceID, Revision: spaceRevision},
			{Kind: "domain_visibility", ID: tx.DomainID, Revision: domainRevision},
		} {
			if dependency.ID != "" && dependency.Revision > 0 {
				daegraph.RecordReadDependency(ctx, dependency)
			}
		}
		return func() error {
			if readGraphSecurity != nil {
				current, err := readGraphSecurity()
				if err != nil {
					return err
				}
				if current != graphSecurityRevision {
					return status.Error(codes.PermissionDenied, "read authorization changed during execution")
				}
			}
			currentPrincipal, currentSession, currentSpace, currentDomain, err := provider.ReadSecurityRevisions(ctx, tx.PrincipalID, tx.AuthSessionID, tx.SpaceID, tx.DomainID)
			if err != nil {
				return err
			}
			if currentPrincipal != principalRevision || currentSession != sessionRevision || currentSpace != spaceRevision || currentDomain != domainRevision {
				return status.Error(codes.PermissionDenied, "read authorization changed during execution")
			}
			return nil
		}, nil
	}
	provider, ok := spaces.(daemonspace.ReadRevisionProvider)
	if !ok {
		return func() error { return nil }, nil
	}
	authorizationRevision, visibilityRevision, err := provider.ReadVisibilityRevisions(ctx, tx.PrincipalID, tx.SpaceID, tx.DomainID)
	if err != nil {
		return nil, err
	}
	if authorizationRevision > 0 {
		daegraph.RecordReadDependency(ctx, daegraph.RevisionDependency{Kind: "authorization", ID: tx.PrincipalID, Revision: authorizationRevision})
	}
	if visibilityRevision > 0 {
		daegraph.RecordReadDependency(ctx, daegraph.RevisionDependency{Kind: "visibility", ID: tx.DomainID, Revision: visibilityRevision})
	}
	return func() error {
		if readGraphSecurity != nil {
			current, err := readGraphSecurity()
			if err != nil {
				return err
			}
			if current != graphSecurityRevision {
				return status.Error(codes.PermissionDenied, "read authorization changed during execution")
			}
		}
		currentAuthorization, currentVisibility, err := provider.ReadVisibilityRevisions(ctx, tx.PrincipalID, tx.SpaceID, tx.DomainID)
		if err != nil {
			return err
		}
		if currentAuthorization != authorizationRevision || currentVisibility != visibilityRevision {
			return status.Error(codes.PermissionDenied, "read authorization changed during execution")
		}
		return nil
	}, nil
}

func rejectUnsupportedStaleRead(options *clientv1.ReadOptions) error {
	if options != nil && options.GetAllowStale() {
		return status.Error(codes.FailedPrecondition, "stale reads are disabled; strong reads are the default")
	}
	if options == nil || options.GetReadContext() == nil {
		return nil
	}
	readContext := options.GetReadContext()
	switch selector := readContext.GetSelector().(type) {
	case *commonv1.ReadContext_Latest:
		if selector.Latest == nil {
			return status.Error(codes.InvalidArgument, "read_context.latest is required")
		}
	case *commonv1.ReadContext_ExactRevision:
		if selector.ExactRevision == nil || selector.ExactRevision.GetConsistencyDomainId() == "" || selector.ExactRevision.GetRevision() == 0 {
			return status.Error(codes.InvalidArgument, "read_context.exact_revision requires a domain and nonzero revision")
		}
	case *commonv1.ReadContext_MinimumRevision:
		if selector.MinimumRevision == nil || selector.MinimumRevision.GetConsistencyDomainId() == "" || selector.MinimumRevision.GetRevision() == 0 {
			return status.Error(codes.InvalidArgument, "read_context.minimum_revision requires a domain and nonzero revision")
		}
	case *commonv1.ReadContext_ReadOnlyTransactionId:
		if selector.ReadOnlyTransactionId == "" {
			return status.Error(codes.InvalidArgument, "read_context.read_only_transaction_id is required")
		}
	default:
		return status.Error(codes.InvalidArgument, "read_context must select exactly one read mode")
	}
	return nil
}

func enforceReadContext(options *clientv1.ReadOptions, transactionID string, tx sessionmodel.GraphTransaction) error {
	if tx.Mode == sessionmodel.TransactionModeReadOnly && (tx.State == sessionmodel.TransactionStateExpired || (!tx.ExpiresAt.IsZero() && !time.Now().UTC().Before(tx.ExpiresAt))) {
		return snapshotExpiredError(tx)
	}
	if options == nil || options.GetReadContext() == nil {
		return nil
	}
	switch selector := options.GetReadContext().GetSelector().(type) {
	case *commonv1.ReadContext_Latest:
		return nil
	case *commonv1.ReadContext_ExactRevision:
		if selector.ExactRevision.GetConsistencyDomainId() != tx.DomainID {
			return status.Error(codes.InvalidArgument, "exact revision belongs to a different consistency domain")
		}
		if selector.ExactRevision.GetRevision() != uint64(tx.BaseRevision) {
			return status.Error(codes.FailedPrecondition, "transaction snapshot does not match the requested exact revision")
		}
	case *commonv1.ReadContext_MinimumRevision:
		if selector.MinimumRevision.GetConsistencyDomainId() != tx.DomainID {
			return status.Error(codes.InvalidArgument, "minimum revision belongs to a different consistency domain")
		}
		if tx.BaseRevision < 0 || uint64(tx.BaseRevision) < selector.MinimumRevision.GetRevision() {
			return status.Error(codes.FailedPrecondition, "transaction snapshot has not reached the requested minimum revision")
		}
	case *commonv1.ReadContext_ReadOnlyTransactionId:
		if selector.ReadOnlyTransactionId != transactionID || selector.ReadOnlyTransactionId != tx.ID {
			return status.Error(codes.InvalidArgument, "read-only transaction selector does not match transaction_id")
		}
		if tx.Mode != sessionmodel.TransactionModeReadOnly {
			return status.Error(codes.FailedPrecondition, "selected transaction is not read-only")
		}
	}
	return nil
}

func snapshotExpiredError(tx sessionmodel.GraphTransaction) error {
	return snapshotRevisionExpiredError(tx.DomainID, tx.BaseRevision, "read_only_transaction", tx.ID)
}

func snapshotRevisionExpiredError(domainID string, revision int64, resourceType, resourceID string) error {
	st := status.New(codes.FailedPrecondition, "read snapshot has expired")
	detail := &commonv1.MycelErrorDetail{
		Reason:           "SNAPSHOT_EXPIRED",
		RetryDisposition: commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY,
		Revision:         metadataDomainRevision(domainID, revision),
		ResourceType:     resourceType,
		ResourceId:       resourceID,
	}
	withDetails, err := st.WithDetails(
		&errdetails.ErrorInfo{Reason: "SNAPSHOT_EXPIRED", Domain: "myceldb.io"},
		detail,
	)
	if err != nil {
		return st.Err()
	}
	return withDetails.Err()
}

func metadataDomainRevision(domainID string, revision int64) *commonv1.DomainRevision {
	if revision <= 0 || domainID == "" {
		return nil
	}
	return &commonv1.DomainRevision{ConsistencyDomainId: domainID, Revision: uint64(revision)}
}

func protoReadSecurityEvidence(metadata *daegraph.ReadMetadata) *commonv1.ReadSecurityEvidence {
	if metadata == nil || len(metadata.RevisionWitness) == 0 {
		return nil
	}
	scope := &commonv1.AccessScope{Type: commonv1.AccessScopeType_ACCESS_SCOPE_TYPE_DOMAIN}
	if metadata.SpaceID != "" {
		scope.SpaceId = &metadata.SpaceID
	}
	if metadata.DomainID != "" {
		scope.DomainId = &metadata.DomainID
	}
	return &commonv1.ReadSecurityEvidence{
		AuthorizationRevision: append([]byte(nil), metadata.RevisionWitness...),
		Scope:                 scope,
		EvaluatedAt:           timestamppb.New(time.Now().UTC()),
	}
}

func protoReadMetadata(metadata *daegraph.ReadMetadata) *clientv1.ReadMetadata {
	if metadata == nil || metadata.Consistency == "" {
		return nil
	}
	return &clientv1.ReadMetadata{
		Consistency:      string(metadata.Consistency),
		RaftGroupId:      string(metadata.GroupID),
		LeaderNodeId:     uint64(metadata.LeaderNodeID),
		ReadIndex:        metadata.ReadIndex,
		AppliedIndex:     metadata.AppliedIndex,
		ObservedRevision: metadata.ObservedRevision,
		Stale:            metadata.Stale,
		RevisionWitness:  append([]byte(nil), metadata.RevisionWitness...),
		StaleReason:      metadata.StaleReason,
		ServedRevision:   metadataDomainRevision(metadata.DomainID, metadata.ObservedRevision),
		VisibleRevision:  metadataDomainRevision(metadata.DomainID, metadata.ObservedRevision),
		SecurityEvidence: protoReadSecurityEvidence(metadata),
	}
}
