package client

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/daemon/auth"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const commitOutcomeTimeout = 3 * time.Second

// CommitOutcomeCallerValidator establishes current identity authority before
// calling authorizeScope, then checks for system view changes across the check.
type CommitOutcomeCallerValidator func(ctx context.Context, principal auth.Principal, authorizeScope func() error) error

type commitOutcomeReader interface {
	LookupCommitOutcome(context.Context, graphservice.CommitOutcomeLookup, func(context.Context) error) (graphchange.CommitResult, bool, error)
}

type commitOutcomeScopeAuthorizer interface {
	AuthorizeCommitOutcome(ctx context.Context, principalID, spaceID, domainID string) error
}

func (s *TransactionService) WithCommitOutcomeCallerValidator(validate CommitOutcomeCallerValidator) *TransactionService {
	s.validateOutcomeCaller = validate
	return s
}

func (s *TransactionService) GetCommitOutcome(ctx context.Context, req *clientv1.GetCommitOutcomeRequest) (*clientv1.GetCommitOutcomeResponse, error) {
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return nil, err
	}
	space, spaceErr := uuid.Parse(req.GetSpaceId())
	domain, domainErr := uuid.Parse(req.GetDomainId())
	transaction, key := req.GetTransactionId(), req.GetIdempotencyKey()
	if spaceErr != nil || space == uuid.Nil || domainErr != nil || domain == uuid.Nil || transaction == "" || transaction != strings.TrimSpace(transaction) || key == "" {
		return nil, status.Error(codes.InvalidArgument, "space_id, domain_id, transaction_id and idempotency_key are required")
	}
	if err := validateCommitIdempotencyKey(key); err != nil {
		return nil, err
	}
	reader, hasReader := s.graphs.(commitOutcomeReader)
	authorizer, hasAuthorizer := s.spaces.(commitOutcomeScopeAuthorizer)
	if !hasReader || !hasAuthorizer || s.validateOutcomeCaller == nil {
		return nil, status.Error(codes.Unavailable, "graph commit outcome lookup is not available")
	}

	// Bound quorum waits and cold-storage scans even without a caller deadline.
	ctx, cancel := context.WithTimeout(ctx, commitOutcomeTimeout)
	defer cancel()
	input := graphservice.CommitOutcomeLookup{PrincipalID: principal.PrincipalID, SpaceID: space.String(), DomainID: domain.String(), TransactionID: transaction, IdempotencyKey: key}
	result, found, err := reader.LookupCommitOutcome(ctx, input, func(ctx context.Context) error {
		return s.validateOutcomeCaller(ctx, principal, func() error {
			return outcomeScopeError(authorizer.AuthorizeCommitOutcome(ctx, input.PrincipalID, input.SpaceID, input.DomainID))
		})
	})
	if ctx.Err() != nil {
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil, status.FromContextError(err).Err()
	}
	if err != nil {
		return nil, mapGraphError(err, "lookup graph commit outcome")
	}
	if !found {
		return &clientv1.GetCommitOutcomeResponse{Status: clientv1.CommitOutcomeStatus_COMMIT_OUTCOME_STATUS_UNKNOWN}, nil
	}
	return &clientv1.GetCommitOutcomeResponse{
		Status: clientv1.CommitOutcomeStatus_COMMIT_OUTCOME_STATUS_COMMITTED,
		Commit: mapTransactionCommit(transactionCommitFromGraphResult(result, principal.PrincipalID)),
	}, nil
}

func outcomeScopeError(err error) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return mapDomainError(err, "authorize graph commit outcome")
}
