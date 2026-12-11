package client

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	daemongraph "github.com/myceldb/mycel/internal/graph/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	daemonsession "github.com/myceldb/mycel/internal/session/service"
	daemonspace "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type SessionService struct {
	clientv1.UnimplementedSessionServiceServer
	sessions         daemonsession.Manager
	spaces           daemonspace.Manager
	graphWriteRouter GraphWriteRouteProvider
	router           ClientRequestRouter
}

func NewSessionService(sessions daemonsession.Manager, spaces daemonspace.Manager) *SessionService {
	return &SessionService{sessions: sessions, spaces: spaces}
}

type GraphWriteRouteProvider interface {
	GraphWriteRoute(ctx context.Context, spaceID string) (leader consensus.NodeID, local consensus.NodeID, err error)
}

func (s *SessionService) WithClientRequestRouter(router ClientRequestRouter) *SessionService {
	s.router = router
	return s
}

func (s *SessionService) WithGraphWriteRouteProvider(provider GraphWriteRouteProvider) *SessionService {
	s.graphWriteRouter = provider
	return s
}

func (s *SessionService) OpenSession(ctx context.Context, req *clientv1.OpenSessionRequest) (*clientv1.OpenSessionResponse, error) {
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if s.router != nil && s.graphWriteRouter != nil {
		leader, local, err := s.graphWriteRouter.GraphWriteRoute(ctx, req.GetSpaceId())
		if err != nil {
			return nil, mapGraphError(err, "open session graph write route")
		}
		if leader != 0 && local != 0 && leader != local {
			res := &clientv1.OpenSessionResponse{}
			forwarded, err := s.router.ForwardUnaryToNode(ctx, clientv1.SessionService_OpenSession_FullMethodName, leader, "", "", req, res)
			if forwarded || err != nil {
				return res, err
			}
		}
	}
	// Validate that the caller can see the requested domain before minting a daemon session handle.
	if _, err := s.spaces.GetVisibleDomain(ctx, principal.PrincipalID, req.GetSpaceId(), req.GetDomainId(), ""); err != nil {
		return nil, mapSessionError(err, "open session")
	}
	var idle time.Duration
	if req.GetRequestedIdleTimeout() != nil {
		idle = req.GetRequestedIdleTimeout().AsDuration()
	}
	session, err := s.sessions.OpenSession(ctx, sessionmodel.OpenSessionInput{PrincipalID: principal.PrincipalID, AuthSessionID: principal.AuthSessionID, SpaceID: req.GetSpaceId(), DomainID: req.GetDomainId(), IdleTimeout: idle})
	if err != nil {
		return nil, mapSessionError(err, "open session")
	}
	return &clientv1.OpenSessionResponse{Session: mapGraphSession(session)}, nil
}

func (s *SessionService) GetSession(ctx context.Context, req *clientv1.GetSessionRequest) (*clientv1.GetSessionResponse, error) {
	if s.router != nil {
		res := &clientv1.GetSessionResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.SessionService_GetSession_FullMethodName, req.GetSessionId(), "", req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, err
	}
	session, err := s.sessions.GetSession(ctx, principal.PrincipalID, req.GetSessionId())
	if err != nil {
		return nil, mapSessionError(err, "get session")
	}
	return &clientv1.GetSessionResponse{Session: mapGraphSession(session)}, nil
}

func (s *SessionService) HeartbeatSession(ctx context.Context, req *clientv1.HeartbeatSessionRequest) (*clientv1.HeartbeatSessionResponse, error) {
	if s.router != nil {
		res := &clientv1.HeartbeatSessionResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.SessionService_HeartbeatSession_FullMethodName, req.GetSessionId(), "", req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, err
	}
	var extension time.Duration
	if req.GetRequestedExtension() != nil {
		extension = req.GetRequestedExtension().AsDuration()
	}
	session, err := s.sessions.HeartbeatSession(ctx, principal.PrincipalID, req.GetSessionId(), extension)
	if err != nil {
		return nil, mapSessionError(err, "heartbeat session")
	}
	return &clientv1.HeartbeatSessionResponse{Session: mapGraphSession(session)}, nil
}

func (s *SessionService) CloseSession(ctx context.Context, req *clientv1.CloseSessionRequest) (*clientv1.CloseSessionResponse, error) {
	if s.router != nil {
		res := &clientv1.CloseSessionResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.SessionService_CloseSession_FullMethodName, req.GetSessionId(), "", req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, err
	}
	session, err := s.sessions.CloseSession(ctx, principal.PrincipalID, req.GetSessionId())
	if err != nil {
		return nil, mapSessionError(err, "close session")
	}
	return &clientv1.CloseSessionResponse{Session: mapGraphSession(session)}, nil
}

type TransactionGraphCommitter interface {
	CurrentRevision(ctx context.Context, spaceID string) (int64, error)
	CommitTransactionGraph(ctx context.Context, tx sessionmodel.GraphTransaction) (graphchange.CommitResult, error)
	DiscardTransactionGraph(ctx context.Context, transactionID string) error
	AcknowledgeTransactionFinalization(ctx context.Context, tx sessionmodel.GraphTransaction) error
}

type TransactionGraphIdempotencyReader interface {
	LookupIdempotentCommit(ctx context.Context, principalID, spaceID, domainID, key string) (graphchange.CommitResult, bool, error)
}

type TransactionReplayCommitter interface {
	CommitTransactionReplay(ctx context.Context, principalID string, transactionID string, original sessionmodel.TransactionCommit) (sessionmodel.TransactionCommit, error)
}

type TransactionGraphDomainRevisioner interface {
	CurrentDomainRevision(ctx context.Context, spaceID string, domainID string) (int64, error)
}

type TransactionGraphRevisionWindower interface {
	DomainRevisionWindow(ctx context.Context, spaceID string, domainID string) (oldest int64, current int64, err error)
}

type TransactionGraphWriteLeaderChecker interface {
	RequireLocalGraphWriteLeader(ctx context.Context, spaceID string) error
}

type TransactionService struct {
	clientv1.UnimplementedTransactionServiceServer
	sessions              daemonsession.Manager
	spaces                daemonspace.Manager
	graphs                TransactionGraphCommitter
	router                ClientRequestRouter
	validateOutcomeCaller CommitOutcomeCallerValidator
	commitDrain           commitDrain
}

func NewTransactionService(sessions daemonsession.Manager, args ...any) *TransactionService {
	service := &TransactionService{sessions: sessions}
	for _, arg := range args {
		if graphCommitter, ok := arg.(TransactionGraphCommitter); ok {
			service.graphs = graphCommitter
		}
		if spaces, ok := arg.(daemonspace.Manager); ok {
			service.spaces = spaces
		}
	}
	return service
}

func (s *TransactionService) WithClientRequestRouter(router ClientRequestRouter) *TransactionService {
	s.router = router
	return s
}

func (s *TransactionService) BeginTransaction(ctx context.Context, req *clientv1.BeginTransactionRequest) (*clientv1.BeginTransactionResponse, error) {
	if req.GetMode() == clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE && !s.commitDrain.allowsWriteBegin() {
		return nil, status.Error(codes.Unavailable, "daemon is shutting down and is not admitting new write transactions")
	}
	if s.router != nil {
		res := &clientv1.BeginTransactionResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.TransactionService_BeginTransaction_FullMethodName, req.GetSessionId(), "", req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, err
	}
	input := sessionmodel.BeginTransactionInput{PrincipalID: principal.PrincipalID, SessionID: req.GetSessionId(), Mode: transactionModeFromProto(req.GetMode()), Origin: graphchange.OriginMetadata{OperationID: req.GetOperationId()}}
	var session sessionmodel.GraphSession
	if s.graphs != nil || s.spaces != nil {
		var err error
		session, err = s.sessions.GetSession(ctx, principal.PrincipalID, req.GetSessionId())
		if err != nil {
			return nil, mapSessionError(err, "begin transaction")
		}
	}
	if err := rejectUnsupportedStaleRead(&clientv1.ReadOptions{ReadContext: req.GetReadContext()}); err != nil && req.GetReadContext() != nil {
		return nil, err
	}
	if req.GetReadContext() != nil && input.Mode != sessionmodel.TransactionModeReadOnly {
		return nil, status.Error(codes.InvalidArgument, "read_context requires a read-only transaction")
	}
	if selector, ok := req.GetReadContext().GetSelector().(*commonv1.ReadContext_ReadOnlyTransactionId); ok {
		tx, err := s.sessions.GetTransaction(ctx, principal.PrincipalID, selector.ReadOnlyTransactionId)
		if err != nil {
			return nil, mapSessionError(err, "select read-only transaction")
		}
		if tx.SessionID != session.ID || tx.Mode != sessionmodel.TransactionModeReadOnly {
			return nil, status.Error(codes.FailedPrecondition, "selected transaction is not a read-only transaction for this session")
		}
		if err := enforceReadContext(&clientv1.ReadOptions{ReadContext: req.GetReadContext()}, tx.ID, tx); err != nil {
			return nil, err
		}
		return &clientv1.BeginTransactionResponse{Transaction: mapGraphTransaction(tx)}, nil
	}
	if s.spaces != nil {
		domain, err := s.spaces.GetVisibleDomain(ctx, principal.PrincipalID, session.SpaceID, session.DomainID, "")
		if err != nil {
			return nil, mapDomainError(err, "begin transaction domain")
		}
		if domain.ReadOnly && input.Mode != sessionmodel.TransactionModeReadOnly {
			return nil, status.Error(codes.FailedPrecondition, "domain is read-only")
		}
	}
	if input.Mode == sessionmodel.TransactionModeReadWrite && s.graphs != nil {
		if router, ok := s.graphs.(GraphWriteRouteProvider); ok {
			if _, _, err := router.GraphWriteRoute(ctx, session.SpaceID); err != nil {
				return nil, mapGraphError(err, "begin transaction write route")
			}
		} else if checker, ok := s.graphs.(TransactionGraphWriteLeaderChecker); ok {
			if err := checker.RequireLocalGraphWriteLeader(ctx, session.SpaceID); err != nil {
				return nil, mapGraphError(err, "begin transaction write route")
			}
		}
	}
	if s.graphs != nil {
		currentRevision := func() (int64, error) {
			if revisions, ok := s.graphs.(TransactionGraphDomainRevisioner); ok {
				return revisions.CurrentDomainRevision(ctx, session.SpaceID, session.DomainID)
			}
			return s.graphs.CurrentRevision(ctx, session.SpaceID)
		}
		baseRevision, err := currentRevision()
		if err != nil {
			return nil, mapGraphError(err, "begin transaction revision")
		}
		var oldestRevision int64
		if window, ok := s.graphs.(TransactionGraphRevisionWindower); ok {
			oldestRevision, baseRevision, err = window.DomainRevisionWindow(ctx, session.SpaceID, session.DomainID)
			if err != nil {
				return nil, mapGraphError(err, "begin transaction revision window")
			}
		}
		if req.GetReadContext() != nil {
			baseRevision, err = resolveBeginReadRevision(ctx, req.GetReadContext(), session.DomainID, oldestRevision, baseRevision, currentRevision)
			if err != nil {
				return nil, err
			}
		}
		input.BaseRevision = &baseRevision
	}
	tx, err := s.sessions.BeginTransaction(ctx, input)
	if err != nil {
		return nil, mapSessionError(err, "begin transaction")
	}
	return &clientv1.BeginTransactionResponse{Transaction: mapGraphTransaction(tx)}, nil
}

func resolveBeginReadRevision(ctx context.Context, readContext *commonv1.ReadContext, domainID string, oldest int64, current int64, refresh func() (int64, error)) (int64, error) {
	if readContext == nil {
		return current, nil
	}
	validateDomainRevision := func(revision *commonv1.DomainRevision) (int64, error) {
		if revision.GetConsistencyDomainId() != domainID {
			return 0, status.Error(codes.InvalidArgument, "read revision belongs to a different consistency domain")
		}
		if revision.GetRevision() > uint64(math.MaxInt64) {
			return 0, status.Error(codes.InvalidArgument, "read revision exceeds the supported range")
		}
		return int64(revision.GetRevision()), nil
	}
	switch selector := readContext.GetSelector().(type) {
	case *commonv1.ReadContext_Latest:
		return current, nil
	case *commonv1.ReadContext_ExactRevision:
		requested, err := validateDomainRevision(selector.ExactRevision)
		if err != nil {
			return 0, err
		}
		if requested > current {
			return 0, status.Error(codes.FailedPrecondition, "requested exact revision has not been committed")
		}
		if oldest > 0 && requested < oldest {
			return 0, snapshotRevisionExpiredError(domainID, requested, "exact_revision", "")
		}
		return requested, nil
	case *commonv1.ReadContext_MinimumRevision:
		minimum, err := validateDomainRevision(selector.MinimumRevision)
		if err != nil {
			return 0, err
		}
		if current >= minimum {
			return current, nil
		}
		waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-waitCtx.Done():
				return 0, status.Error(codes.DeadlineExceeded, "minimum revision was not reached before the bounded wait expired")
			case <-ticker.C:
				current, err = refresh()
				if err != nil {
					return 0, mapGraphError(err, "wait for minimum revision")
				}
				if current >= minimum {
					return current, nil
				}
			}
		}
	default:
		return 0, status.Error(codes.InvalidArgument, "unsupported transaction read_context selector")
	}
}

func (s *TransactionService) GetTransaction(ctx context.Context, req *clientv1.GetTransactionRequest) (*clientv1.GetTransactionResponse, error) {
	if s.router != nil {
		res := &clientv1.GetTransactionResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.TransactionService_GetTransaction_FullMethodName, "", req.GetTransactionId(), req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := s.sessions.GetTransaction(ctx, principal.PrincipalID, req.GetTransactionId())
	if err != nil {
		return nil, mapSessionError(err, "get transaction")
	}
	return &clientv1.GetTransactionResponse{Transaction: mapGraphTransaction(tx)}, nil
}

func (s *TransactionService) CommitTransaction(ctx context.Context, req *clientv1.CommitTransactionRequest) (*clientv1.CommitTransactionResponse, error) {
	if err := validateCommitIdempotencyRequest(req); err != nil {
		return nil, err
	}
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if !s.commitDrain.enter() {
		return nil, status.Error(codes.Unavailable, "daemon is shutting down and is not admitting new commits")
	}
	defer s.commitDrain.leave()
	if s.router != nil {
		res := &clientv1.CommitTransactionResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.TransactionService_CommitTransaction_FullMethodName, "", req.GetTransactionId(), req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	if req.GetIdempotencyKey() != "" && s.graphs != nil {
		if reader, ok := s.graphs.(TransactionGraphIdempotencyReader); ok {
			commit, found, lookupErr := reader.LookupIdempotentCommit(ctx, principal.PrincipalID, req.GetSpaceId(), req.GetDomainId(), req.GetIdempotencyKey())
			if lookupErr != nil {
				return nil, mapGraphError(lookupErr, "lookup idempotent graph commit")
			}
			if found && commit.TransactionID == req.GetTransactionId() {
				s.finalizeIdempotentLookup(context.WithoutCancel(ctx), principal.PrincipalID, req.GetTransactionId(), commit)
				return mapIdempotentCommitResponse(commit), nil
			}
		}
	}
	tx, err := s.sessions.GetTransaction(ctx, principal.PrincipalID, req.GetTransactionId())
	if err != nil {
		return nil, mapSessionError(err, "commit transaction")
	}
	if req.GetIdempotencyKey() != "" {
		if tx.SpaceID != req.GetSpaceId() || tx.DomainID != req.GetDomainId() {
			return nil, status.Error(codes.InvalidArgument, "commit transaction idempotency scope does not match transaction")
		}
		tx.IdempotencyKey = req.GetIdempotencyKey()
	}
	if tx.State != sessionmodel.TransactionStateActive {
		if s.graphs != nil {
			_ = s.graphs.AcknowledgeTransactionFinalization(context.WithoutCancel(ctx), tx)
		}
		return nil, status.Error(codes.FailedPrecondition, "commit transaction: transaction is not active")
	}
	if tx.Mode != sessionmodel.TransactionModeReadWrite {
		return nil, status.Error(codes.FailedPrecondition, "commit transaction: read-only transaction cannot be committed")
	}
	var graphCommit graphchange.CommitResult
	if s.graphs != nil {
		if fenced, ok := s.graphs.(daemongraph.RevisionFencedCommitter); ok {
			graphCommit, err = fenced.CommitTransactionGraphWithRevisionFences(ctx, tx, req.GetRevisionWitnesses())
		} else {
			graphCommit, err = s.graphs.CommitTransactionGraph(ctx, tx)
		}
		if err != nil {
			return nil, mapGraphError(err, "commit graph transaction")
		}
	}
	commitCtx := context.WithoutCancel(ctx)
	var commit sessionmodel.TransactionCommit
	if graphCommit.IdempotentReplay {
		replayer, ok := s.sessions.(TransactionReplayCommitter)
		if !ok {
			return nil, status.Error(codes.Internal, "session manager does not support idempotent replay finalization")
		}
		commit, err = replayer.CommitTransactionReplay(commitCtx, principal.PrincipalID, req.GetTransactionId(), transactionCommitFromGraphResult(graphCommit, principal.PrincipalID))
	} else if graphCommit.CommittedRevision > 0 {
		commit, err = s.sessions.CommitTransactionAtRevision(commitCtx, principal.PrincipalID, req.GetTransactionId(), graphCommit.OperationCount, graphCommit.CommittedRevision)
	} else {
		commit, err = s.sessions.CommitTransaction(commitCtx, principal.PrincipalID, req.GetTransactionId(), graphCommit.OperationCount)
	}
	if err != nil {
		return nil, mapSessionError(err, "commit transaction")
	}
	if graphCommit.IdempotencyKey != "" {
		commit = transactionCommitFromGraphResult(graphCommit, principal.PrincipalID)
	}
	if s.graphs != nil {
		if err := s.graphs.AcknowledgeTransactionFinalization(commitCtx, tx); err != nil {
			return nil, mapGraphError(err, "acknowledge committed graph transaction")
		}
	}
	return &clientv1.CommitTransactionResponse{Commit: mapTransactionCommit(commit), IdempotentReplay: graphCommit.IdempotentReplay}, nil
}

func validateCommitIdempotencyRequest(req *clientv1.CommitTransactionRequest) error {
	if req == nil {
		return status.Error(codes.InvalidArgument, "commit transaction request is required")
	}
	key := req.GetIdempotencyKey()
	if key == "" {
		if req.GetSpaceId() != "" || req.GetDomainId() != "" {
			return status.Error(codes.InvalidArgument, "space_id and domain_id require idempotency_key")
		}
		return nil
	}
	if err := validateCommitIdempotencyKey(key); err != nil {
		return err
	}
	if strings.TrimSpace(req.GetSpaceId()) == "" || strings.TrimSpace(req.GetDomainId()) == "" {
		return status.Error(codes.InvalidArgument, "space_id and domain_id are required with idempotency_key")
	}
	return nil
}

func validateCommitIdempotencyKey(key string) error {
	if key != strings.TrimSpace(key) || !utf8.ValidString(key) || len(key) > daemongraph.MaxGraphCommitIdempotencyKeyBytes {
		return status.Errorf(codes.InvalidArgument, "idempotency_key must be valid UTF-8 without surrounding whitespace and at most %d bytes", daemongraph.MaxGraphCommitIdempotencyKeyBytes)
	}
	return nil
}

func transactionCommitFromGraphResult(result graphchange.CommitResult, principalID string) sessionmodel.TransactionCommit {
	return sessionmodel.TransactionCommit{
		ID:                   result.CommitID,
		TransactionID:        result.TransactionID,
		SessionID:            result.SessionID,
		PrincipalID:          principalID,
		SpaceID:              result.SpaceID,
		DomainID:             result.DomainID,
		BaseRevision:         result.BaseRevision,
		CommittedRevision:    result.CommittedRevision,
		OperationCount:       result.OperationCount,
		Origin:               graphchange.OriginMetadata{OperationID: result.OperationID, PrincipalID: principalID, SessionID: result.SessionID, TransactionID: result.TransactionID},
		CommittedAt:          result.CommittedAt,
		IdempotencyKey:       result.IdempotencyKey,
		IdempotencyExpiresAt: result.IdempotencyExpiresAt,
	}
}

func mapIdempotentCommitResponse(result graphchange.CommitResult) *clientv1.CommitTransactionResponse {
	return &clientv1.CommitTransactionResponse{Commit: mapTransactionCommit(transactionCommitFromGraphResult(result, "")), IdempotentReplay: true}
}

func (s *TransactionService) finalizeIdempotentLookup(ctx context.Context, principalID, transactionID string, result graphchange.CommitResult) {
	if s.sessions == nil {
		return
	}
	tx, err := s.sessions.GetTransaction(ctx, principalID, transactionID)
	if err != nil {
		return
	}
	if tx.State == sessionmodel.TransactionStateActive {
		replayer, ok := s.sessions.(TransactionReplayCommitter)
		if !ok {
			return
		}
		if _, err := replayer.CommitTransactionReplay(ctx, principalID, transactionID, transactionCommitFromGraphResult(result, principalID)); err != nil {
			return
		}
	}
	if s.graphs != nil {
		_ = s.graphs.AcknowledgeTransactionFinalization(ctx, tx)
	}
}

func (s *TransactionService) RollbackTransaction(ctx context.Context, req *clientv1.RollbackTransactionRequest) (*clientv1.RollbackTransactionResponse, error) {
	if s.router != nil {
		res := &clientv1.RollbackTransactionResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.TransactionService_RollbackTransaction_FullMethodName, "", req.GetTransactionId(), req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := s.discardAndTransitionTransaction(ctx, principal.PrincipalID, req.GetTransactionId(), "rollback", "rolled back", s.sessions.RollbackTransaction)
	if err != nil {
		return nil, err
	}
	return &clientv1.RollbackTransactionResponse{Transaction: mapGraphTransaction(tx)}, nil
}

func (s *TransactionService) CloseTransaction(ctx context.Context, req *clientv1.CloseTransactionRequest) (*clientv1.CloseTransactionResponse, error) {
	if s.router != nil {
		res := &clientv1.CloseTransactionResponse{}
		forwarded, err := s.router.ForwardUnary(ctx, clientv1.TransactionService_CloseTransaction_FullMethodName, "", req.GetTransactionId(), req, res)
		if forwarded || err != nil {
			return res, err
		}
	}
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := s.discardAndTransitionTransaction(ctx, principal.PrincipalID, req.GetTransactionId(), "close", "closed", s.sessions.CloseTransaction)
	if err != nil {
		return nil, err
	}
	return &clientv1.CloseTransactionResponse{Transaction: mapGraphTransaction(tx)}, nil
}

func (s *TransactionService) discardAndTransitionTransaction(
	ctx context.Context,
	principalID string,
	transactionID string,
	action string,
	completedAction string,
	transition func(context.Context, string, string) (sessionmodel.GraphTransaction, error),
) (sessionmodel.GraphTransaction, error) {
	current, err := s.sessions.GetTransaction(ctx, principalID, transactionID)
	if err != nil {
		return sessionmodel.GraphTransaction{}, mapSessionError(err, action+" transaction")
	}
	finalizeCtx := context.WithoutCancel(ctx)
	if current.State != sessionmodel.TransactionStateActive {
		if s.graphs != nil {
			_ = s.graphs.AcknowledgeTransactionFinalization(finalizeCtx, current)
		}
		return current, nil
	}
	if s.graphs != nil {
		if err := s.graphs.DiscardTransactionGraph(ctx, transactionID); err != nil {
			return sessionmodel.GraphTransaction{}, mapGraphError(err, action+" graph transaction")
		}
	}
	tx, err := transition(finalizeCtx, principalID, transactionID)
	if err != nil {
		return sessionmodel.GraphTransaction{}, mapSessionError(err, action+" transaction")
	}
	if s.graphs != nil {
		if err := s.graphs.AcknowledgeTransactionFinalization(finalizeCtx, tx); err != nil {
			return sessionmodel.GraphTransaction{}, mapGraphError(err, "acknowledge "+completedAction+" graph transaction")
		}
	}
	return tx, nil
}

func mapGraphSession(session sessionmodel.GraphSession) *clientv1.GraphSession {
	return &clientv1.GraphSession{SessionId: session.ID, SpaceId: session.SpaceID, DomainId: session.DomainID, State: sessionStateToProto(session.State), CreateTime: timestamppb.New(session.CreatedAt), LastSeenTime: timestamppb.New(session.LastSeen), ExpireTime: timestamppb.New(session.ExpiresAt)}
}

func mapGraphTransaction(tx sessionmodel.GraphTransaction) *clientv1.GraphTransaction {
	return &clientv1.GraphTransaction{TransactionId: tx.ID, SessionId: tx.SessionID, SpaceId: tx.SpaceID, DomainId: tx.DomainID, Mode: transactionModeToProto(tx.Mode), State: transactionStateToProto(tx.State), BaseRevision: tx.BaseRevision, CreateTime: timestamppb.New(tx.CreatedAt), LastSeenTime: timestamppb.New(tx.LastSeen), ExpireTime: timestamppb.New(tx.ExpiresAt), OperationId: tx.Origin.OperationID}
}

func mapTransactionCommit(commit sessionmodel.TransactionCommit) *clientv1.TransactionCommit {
	mapped := &clientv1.TransactionCommit{CommitId: commit.ID, TransactionId: commit.TransactionID, SessionId: commit.SessionID, SpaceId: commit.SpaceID, DomainId: commit.DomainID, BaseRevision: commit.BaseRevision, CommittedRevision: commit.CommittedRevision, OperationCount: commit.OperationCount, CommitTime: timestamppb.New(commit.CommittedAt), OperationId: commit.Origin.OperationID, IdempotencyKey: commit.IdempotencyKey}
	if !commit.IdempotencyExpiresAt.IsZero() {
		mapped.IdempotencyExpireTime = timestamppb.New(commit.IdempotencyExpiresAt)
	}
	return mapped
}

func sessionStateToProto(state sessionmodel.SessionState) clientv1.SessionState {
	switch state {
	case sessionmodel.SessionStateClosed:
		return clientv1.SessionState_SESSION_STATE_CLOSED
	case sessionmodel.SessionStateExpired:
		return clientv1.SessionState_SESSION_STATE_EXPIRED
	default:
		return clientv1.SessionState_SESSION_STATE_ACTIVE
	}
}

func transactionModeFromProto(mode clientv1.TransactionMode) sessionmodel.TransactionMode {
	if mode == clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE {
		return sessionmodel.TransactionModeReadWrite
	}
	if mode == clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY {
		return sessionmodel.TransactionModeReadOnly
	}
	return ""
}

func transactionModeToProto(mode sessionmodel.TransactionMode) clientv1.TransactionMode {
	if mode == sessionmodel.TransactionModeReadWrite {
		return clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE
	}
	if mode == sessionmodel.TransactionModeReadOnly {
		return clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY
	}
	return clientv1.TransactionMode_TRANSACTION_MODE_UNSPECIFIED
}

func transactionStateToProto(state sessionmodel.TransactionState) clientv1.TransactionState {
	switch state {
	case sessionmodel.TransactionStateCommitted:
		return clientv1.TransactionState_TRANSACTION_STATE_COMMITTED
	case sessionmodel.TransactionStateRolledBack:
		return clientv1.TransactionState_TRANSACTION_STATE_ROLLED_BACK
	case sessionmodel.TransactionStateClosed:
		return clientv1.TransactionState_TRANSACTION_STATE_CLOSED
	case sessionmodel.TransactionStateExpired:
		return clientv1.TransactionState_TRANSACTION_STATE_EXPIRED
	case sessionmodel.TransactionStateAborted:
		return clientv1.TransactionState_TRANSACTION_STATE_ABORTED
	default:
		return clientv1.TransactionState_TRANSACTION_STATE_ACTIVE
	}
}

func mapSessionError(err error, action string) error {
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		return err
	}
	if errors.Is(err, daemonsession.ErrInvalidInput) || errors.Is(err, daemonspace.ErrInvalidInput) {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if errors.Is(err, daemonsession.ErrSessionNotFound) || errors.Is(err, daemonsession.ErrTransactionNotFound) || errors.Is(err, daemonspace.ErrSpaceNotFound) {
		return status.Error(codes.NotFound, "session, transaction, space, or domain not found")
	}
	if errors.Is(err, daemonsession.ErrUnauthorized) || errors.Is(err, daemonspace.ErrUnauthorized) {
		return status.Error(codes.PermissionDenied, "session access denied")
	}
	if errors.Is(err, daemonsession.ErrClosed) || errors.Is(err, daemonsession.ErrInvalidState) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	return status.Errorf(codes.Internal, "%s: %v", action, err)
}
