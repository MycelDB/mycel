package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicalcutover "github.com/myceldb/mycel/internal/search/lexical/cutover"
	lexicalindex "github.com/myceldb/mycel/internal/search/lexical/index"
	lexicalservice "github.com/myceldb/mycel/internal/search/lexical/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

const lexicalCutoverOperatorPollInterval = 250 * time.Millisecond

type lexicalCutoverOperatorGraph interface {
	IndexBuildCurrentRevision(context.Context, string, string) (uint64, error)
	ListNodes(context.Context, sessionmodel.GraphTransaction, int, string) ([]graphmodel.Node, string, error)
}

type lexicalCutoverNative interface {
	PromotionScopes(context.Context) ([]nativeLexicalPromotionScope, error)
}

type lexicalCutoverOperator struct {
	mailbox      *lexicalcutover.OperatorMailbox
	controller   *lexicalcutover.Controller
	native       lexicalCutoverNative
	legacy       *lexicalservice.Module
	graph        lexicalCutoverOperatorGraph
	quiesce      *quiesce.Coordinator
	distributed  bool
	replicated   *lexicalservice.ReplicatedCutoverAuthority
	logger       *slog.Logger
	cancel       context.CancelFunc
	done         chan struct{}
	agentDone    chan struct{}
	agentStartup chan error
	closeOnce    sync.Once
}

func startLexicalCutoverOperator(ctx context.Context, dataDir string, controller *lexicalcutover.Controller, native lexicalCutoverNative, legacy *lexicalservice.Module, graph lexicalCutoverOperatorGraph, coordinator *quiesce.Coordinator, distributed bool, logger *slog.Logger) (*lexicalCutoverOperator, error) {
	if controller == nil || native == nil || legacy == nil || graph == nil || coordinator == nil {
		return nil, errors.New("lexical cutover operator dependencies are incomplete")
	}
	mailbox, err := lexicalcutover.NewOperatorMailbox(dataDir)
	if err != nil {
		return nil, err
	}
	workerCtx, cancel := context.WithCancel(ctx)
	operator := &lexicalCutoverOperator{
		mailbox: mailbox, controller: controller, native: native, legacy: legacy, graph: graph, quiesce: coordinator,
		distributed: distributed, replicated: legacy.ReplicatedCutoverAuthority(), logger: logger, cancel: cancel,
		done: make(chan struct{}), agentDone: make(chan struct{}), agentStartup: make(chan error, 1),
	}
	if operator.replicated != nil {
		go operator.runDistributedAgent(workerCtx)
		select {
		case err := <-operator.agentStartup:
			if err != nil {
				cancel()
				<-operator.agentDone
				return nil, err
			}
		case <-ctx.Done():
			cancel()
			<-operator.agentDone
			return nil, ctx.Err()
		}
	} else {
		close(operator.agentDone)
	}
	go operator.run(workerCtx)
	return operator, nil
}

func (o *lexicalCutoverOperator) Close() {
	if o == nil {
		return
	}
	o.closeOnce.Do(func() {
		o.cancel()
		<-o.done
		<-o.agentDone
	})
}

func (o *lexicalCutoverOperator) run(ctx context.Context) {
	defer close(o.done)
	ticker := time.NewTicker(lexicalCutoverOperatorPollInterval)
	defer ticker.Stop()
	for {
		o.processPending(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (o *lexicalCutoverOperator) runDistributedAgent(ctx context.Context) {
	defer close(o.agentDone)
	startupSent := false
	signalStartup := func(err error) {
		if startupSent {
			return
		}
		startupSent = true
		o.agentStartup <- err
	}
	for {
		_, challenge, _ := o.replicated.ReplicatedState()
		if challenge == nil {
			signalStartup(nil)
			select {
			case <-ctx.Done():
				return
			case <-time.After(lexicalCutoverOperatorPollInterval):
				continue
			}
		}
		lease, ack := o.qualifyDistributedChallenge(ctx, *challenge)
		acknowledged := false
		for !acknowledged {
			if err := o.replicated.Acknowledge(ctx, ack); err == nil {
				acknowledged = true
				break
			} else if o.logger != nil {
				o.logger.Warn("retrying lexical cutover challenge acknowledgement", "challenge_id", challenge.ID, "error", err)
			}
			_, current, _ := o.replicated.ReplicatedState()
			if current == nil || current.ID != challenge.ID {
				if lease != nil {
					_ = lease.Release(context.Background())
				}
				signalStartup(nil)
				break
			}
			select {
			case <-ctx.Done():
				if lease != nil {
					_ = lease.Release(context.Background())
				}
				return
			case <-time.After(lexicalCutoverOperatorPollInterval):
			}
		}
		if !acknowledged {
			continue
		}
		signalStartup(nil)
		for {
			_, current, _ := o.replicated.ReplicatedState()
			if current == nil || current.ID != challenge.ID {
				break
			}
			select {
			case <-ctx.Done():
				if lease != nil {
					_ = lease.Release(context.Background())
				}
				return
			case <-time.After(lexicalCutoverOperatorPollInterval):
			}
		}
		if lease != nil {
			_ = lease.Release(context.Background())
		}
	}
}

func (o *lexicalCutoverOperator) qualifyDistributedChallenge(ctx context.Context, challenge lexicalservice.CutoverChallenge) (*quiesce.CompositeLease, lexicalservice.CutoverAcknowledgement) {
	failure := func(code string) (*quiesce.CompositeLease, lexicalservice.CutoverAcknowledgement) {
		if o.logger != nil {
			o.logger.Warn("lexical cutover challenge qualification failed", "challenge_id", challenge.ID, "kind", challenge.Kind, "outcome_code", code)
		}
		return nil, lexicalservice.CutoverAcknowledgement{ChallengeID: challenge.ID, Ready: false, OutcomeCode: code}
	}
	switch challenge.Kind {
	case lexicalservice.CutoverChallengePromote:
		lease, err := o.quiesce.QuiesceAll(ctx, quiesce.Request{Reason: "distributed native lexical promotion", Mode: quiesce.ModeLexicalCutover, Source: "lexical-cutover-agent"})
		if err != nil {
			return failure("QUIESCE_FAILED")
		}
		scopes, err := o.native.PromotionScopes(ctx)
		if err != nil || !equalDistributedScopes(scopes, challenge.Scopes) {
			_ = lease.Release(context.Background())
			return failure("NATIVE_NOT_READY")
		}
		digest, err := lexicalservice.CutoverPlanDigest(distributedCutoverScopes(scopes))
		if err != nil || digest != challenge.PlanDigest {
			_ = lease.Release(context.Background())
			return failure("PLAN_MISMATCH")
		}
		return lease, lexicalservice.CutoverAcknowledgement{ChallengeID: challenge.ID, Ready: true, Digest: digest}
	case lexicalservice.CutoverChallengeRollback:
		lastStabilityCode := "LEGACY_NOT_STABLE"
		for attempt := 0; attempt < 3; attempt++ {
			scopes, err := o.native.PromotionScopes(ctx)
			if err != nil || !equalDistributedScopes(scopes, challenge.Scopes) {
				return failure("NATIVE_PLAN_CHANGED")
			}
			revisions := make(map[string]uint64, len(scopes))
			for _, scope := range uniquePromotionScopes(scopes) {
				revision, err := o.catchUpLegacyScope(ctx, scope.SpaceID, scope.DomainID)
				if err != nil {
					return failure("LEGACY_CATCHUP_FAILED")
				}
				revisions[scope.SpaceID+"\x00"+scope.DomainID] = revision
			}
			lease, err := o.quiesce.QuiesceAll(ctx, quiesce.Request{Reason: "distributed native lexical rollback", Mode: quiesce.ModeLexicalCutover, Source: "lexical-cutover-agent"})
			if err != nil {
				return failure("QUIESCE_FAILED")
			}
			if fresh, code := o.legacyScopesFresh(ctx, scopes, revisions); !fresh {
				lastStabilityCode = code
				_ = lease.Release(context.Background())
				continue
			}
			digest, revision, err := lexicalCatchupDigest(revisions)
			if err != nil {
				_ = lease.Release(context.Background())
				return failure("CATCHUP_DIGEST_FAILED")
			}
			return lease, lexicalservice.CutoverAcknowledgement{ChallengeID: challenge.ID, Ready: true, Digest: digest, CatchupRevision: revision}
		}
		return failure(lastStabilityCode)
	default:
		return failure("INVALID_CHALLENGE")
	}
}

func (o *lexicalCutoverOperator) legacyScopesFresh(ctx context.Context, scopes []nativeLexicalPromotionScope, revisions map[string]uint64) (bool, string) {
	ctx = graphservice.WithReplicaIndexBuildRead(ctx)
	for _, scope := range uniquePromotionScopes(scopes) {
		latest, err := o.graph.IndexBuildCurrentRevision(ctx, scope.SpaceID, scope.DomainID)
		if err != nil {
			return false, "LEGACY_REVISION_UNAVAILABLE"
		}
		if latest != revisions[scope.SpaceID+"\x00"+scope.DomainID] {
			return false, "LEGACY_REVISION_CHANGED"
		}
		status := o.legacy.LocalStatus(scope.SpaceID, scope.DomainID, latest)
		if status.IndexedGraphRevision != latest {
			return false, "LEGACY_CURSOR_MISMATCH"
		}
		if status.State != lexicalservice.StateFresh {
			return false, "LEGACY_STATUS_" + strings.ToUpper(string(status.State))
		}
	}
	return true, ""
}

func (o *lexicalCutoverOperator) processPending(ctx context.Context) {
	request, ok, err := o.mailbox.Pending()
	if err != nil {
		if o.logger != nil {
			o.logger.Warn("rejecting malformed lexical cutover operator request", "error", err)
		}
		_ = o.mailbox.RejectPending()
		return
	}
	if !ok {
		return
	}
	response := lexicalcutover.OperatorResponse{RequestID: request.RequestID, State: o.controller.State()}
	if o.distributed && o.replicated == nil {
		response.ErrorCode = "DISTRIBUTED_CUTOVER_UNAVAILABLE"
		response.Message = "lexical cutover operator commands require replicated cluster authority"
	} else {
		state, qualificationDigest, catchupDigest, processErr := o.process(ctx, request)
		if state.Revision == 0 {
			state = o.controller.State()
		}
		response.State = state
		response.QualificationDigest = qualificationDigest
		response.CatchupDigest = catchupDigest
		if processErr == nil {
			response.Succeeded = true
		} else {
			response.ErrorCode, response.Message = lexicalCutoverOperatorError(processErr)
			if o.logger != nil {
				o.logger.Warn("lexical cutover operator request failed", "request_id", request.RequestID, "action", request.Action, "error", processErr)
			}
		}
	}
	if err := o.mailbox.Respond(response); err != nil && o.logger != nil {
		o.logger.Warn("persist lexical cutover operator response failed", "request_id", request.RequestID, "error", err)
	}
}

func (o *lexicalCutoverOperator) process(ctx context.Context, request lexicalcutover.OperatorRequest) (lexicalcutover.State, string, string, error) {
	switch request.Action {
	case lexicalcutover.OperatorActionPromote:
		return o.promote(ctx, request)
	case lexicalcutover.OperatorActionRollback:
		return o.rollback(ctx, request)
	default:
		return o.controller.State(), "", "", lexicalcutover.ErrInvalid
	}
}

func (o *lexicalCutoverOperator) promote(ctx context.Context, request lexicalcutover.OperatorRequest) (lexicalcutover.State, string, string, error) {
	report, digest, err := lexicalcutover.NormalizeEquivalenceReport(*request.Equivalence)
	if err != nil {
		return o.controller.State(), "", "", err
	}
	current := o.controller.State()
	if current.Authority == lexicalcutover.AuthorityNative && current.Revision == request.ExpectedRevision+1 && current.QualificationDigest == digest && equalOperatorIDs(current.CompleteIndexVersionIDs, report.CompleteIndexVersionIDs) {
		return current, digest, "", nil
	}
	if current.Revision != request.ExpectedRevision || current.Authority != lexicalcutover.AuthorityLegacy {
		return current, digest, "", lexicalcutover.ErrConflict
	}
	scopes, err := o.native.PromotionScopes(ctx)
	if err != nil {
		return current, digest, "", errors.Join(lexicalcutover.ErrPrecondition, err)
	}
	if err := validatePromotionReport(scopes, report); err != nil {
		return current, digest, "", err
	}
	if o.replicated != nil {
		challenge, err := o.replicated.BeginChallenge(ctx, lexicalservice.CutoverChallengePromote, request.ExpectedRevision, digest, distributedCutoverScopes(scopes))
		if err != nil {
			return current, digest, "", err
		}
		completed := false
		defer func() {
			if !completed {
				_ = o.replicated.CancelChallenge(context.Background(), challenge)
			}
		}()
		if _, err := o.replicated.WaitForAcknowledgements(ctx, challenge); err != nil {
			return current, digest, "", err
		}
		state, err := o.controller.PromoteContext(ctx, lexicalcutover.Evidence{
			ExpectedRevision: request.ExpectedRevision, TargetReady: true, EquivalenceQualified: true, RollbackReady: true,
			QualificationDigest: digest, CompleteIndexVersionIDs: report.CompleteIndexVersionIDs, SourceRevisions: promotionSourceRevisions(scopes),
		})
		completed = err == nil
		return state, digest, "", err
	}
	lease, err := o.quiesce.QuiesceAll(ctx, quiesce.Request{Reason: "native lexical promotion", Mode: quiesce.ModeLexicalCutover, Source: "lexical-cutover-operator"})
	if err != nil {
		return current, digest, "", errors.Join(lexicalcutover.ErrPrecondition, err)
	}
	released := false
	defer func() {
		if !released {
			_ = lease.Release(context.Background())
		}
	}()
	scopes, err = o.native.PromotionScopes(ctx)
	if err != nil {
		return current, digest, "", errors.Join(lexicalcutover.ErrPrecondition, err)
	}
	if err := validatePromotionReport(scopes, report); err != nil {
		return current, digest, "", err
	}
	state, promoteErr := o.controller.PromoteContext(ctx, lexicalcutover.Evidence{
		ExpectedRevision: request.ExpectedRevision, TargetReady: true, EquivalenceQualified: true, RollbackReady: true,
		QualificationDigest: digest, CompleteIndexVersionIDs: report.CompleteIndexVersionIDs, SourceRevisions: promotionSourceRevisions(scopes),
	})
	releaseErr := lease.Release(context.Background())
	released = releaseErr == nil
	return state, digest, "", errors.Join(promoteErr, releaseErr)
}

func (o *lexicalCutoverOperator) rollback(ctx context.Context, request lexicalcutover.OperatorRequest) (lexicalcutover.State, string, string, error) {
	current := o.controller.State()
	if current.Authority == lexicalcutover.AuthorityLegacy && current.Revision == request.ExpectedRevision+1 {
		return current, current.QualificationDigest, "", nil
	}
	if current.Revision != request.ExpectedRevision || current.Authority != lexicalcutover.AuthorityNative {
		return current, current.QualificationDigest, "", lexicalcutover.ErrConflict
	}
	scopes, err := o.native.PromotionScopes(ctx)
	if err != nil {
		return current, current.QualificationDigest, "", errors.Join(lexicalcutover.ErrPrecondition, err)
	}
	if !equalOperatorIDs(current.CompleteIndexVersionIDs, promotionScopeIDs(scopes)) {
		return current, current.QualificationDigest, "", lexicalcutover.ErrPrecondition
	}
	if o.replicated != nil {
		challenge, err := o.replicated.BeginChallenge(ctx, lexicalservice.CutoverChallengeRollback, request.ExpectedRevision, "", distributedCutoverScopes(scopes))
		if err != nil {
			return current, current.QualificationDigest, "", err
		}
		completed := false
		defer func() {
			if !completed {
				_ = o.replicated.CancelChallenge(context.Background(), challenge)
			}
		}()
		acknowledgements, err := o.replicated.WaitForAcknowledgements(ctx, challenge)
		if err != nil {
			return current, current.QualificationDigest, "", err
		}
		catchupDigest, maxRevision, err := o.replicated.AggregateRollback(challenge, acknowledgements)
		if err != nil {
			return current, current.QualificationDigest, "", err
		}
		state, err := o.controller.RollbackContext(ctx, lexicalcutover.RollbackEvidence{ExpectedRevision: request.ExpectedRevision, LegacyCaughtUp: true, CatchupRevision: maxRevision, CatchupDigest: catchupDigest})
		completed = err == nil
		return state, current.QualificationDigest, catchupDigest, err
	}
	for attempt := 0; attempt < 3; attempt++ {
		revisions := make(map[string]uint64, len(scopes))
		for _, scope := range uniquePromotionScopes(scopes) {
			revision, err := o.catchUpLegacyScope(ctx, scope.SpaceID, scope.DomainID)
			if err != nil {
				return current, current.QualificationDigest, "", errors.Join(lexicalcutover.ErrPrecondition, err)
			}
			revisions[scope.SpaceID+"\x00"+scope.DomainID] = revision
		}
		lease, err := o.quiesce.QuiesceAll(ctx, quiesce.Request{Reason: "native lexical rollback", Mode: quiesce.ModeLexicalCutover, Source: "lexical-cutover-operator"})
		if err != nil {
			return current, current.QualificationDigest, "", errors.Join(lexicalcutover.ErrPrecondition, err)
		}
		stable := true
		for _, scope := range uniquePromotionScopes(scopes) {
			latest, readErr := o.graph.IndexBuildCurrentRevision(ctx, scope.SpaceID, scope.DomainID)
			if readErr != nil || latest != revisions[scope.SpaceID+"\x00"+scope.DomainID] {
				stable = false
				break
			}
			status := o.legacy.Status(ctx, scope.SpaceID, scope.DomainID, latest)
			if status.State != lexicalservice.StateFresh || status.IndexedGraphRevision != latest {
				stable = false
				break
			}
		}
		if !stable {
			_ = lease.Release(context.Background())
			continue
		}
		catchupDigest, maxRevision, err := lexicalCatchupDigest(revisions)
		if err != nil {
			_ = lease.Release(context.Background())
			return current, current.QualificationDigest, "", err
		}
		state, rollbackErr := o.controller.RollbackContext(ctx, lexicalcutover.RollbackEvidence{ExpectedRevision: request.ExpectedRevision, LegacyCaughtUp: true, CatchupRevision: maxRevision, CatchupDigest: catchupDigest})
		releaseErr := lease.Release(context.Background())
		if releaseErr != nil {
			releaseErr = errors.Join(releaseErr, lease.Release(context.Background()))
		}
		if rollbackErr != nil || releaseErr != nil {
			return state, current.QualificationDigest, catchupDigest, errors.Join(rollbackErr, releaseErr)
		}
		return state, current.QualificationDigest, catchupDigest, nil
	}
	return current, current.QualificationDigest, "", lexicalcutover.ErrPrecondition
}

func (o *lexicalCutoverOperator) catchUpLegacyScope(ctx context.Context, spaceID, domainID string) (uint64, error) {
	ctx = graphservice.WithReplicaIndexBuildRead(ctx)
	var captured uint64
	rebuild := o.legacy.RebuildFromSnapshot
	if o.distributed {
		rebuild = o.legacy.RebuildFromSnapshotWithoutPublication
	}
	err := rebuild(ctx, spaceID, domainID, func() ([]lexicalindex.IndexedDocument, uint64, error) {
		revision, err := o.graph.IndexBuildCurrentRevision(ctx, spaceID, domainID)
		if err != nil {
			return nil, 0, err
		}
		now := time.Now().UTC()
		tx := sessionmodel.GraphTransaction{
			ID: "lexical-rollback-" + uuid.NewString(), PrincipalID: "lexical-cutover", SpaceID: spaceID, DomainID: domainID,
			Mode: sessionmodel.TransactionModeReadOnly, State: sessionmodel.TransactionStateActive, BaseRevision: int64(revision),
			CreatedAt: now, LastSeen: now, ExpiresAt: now.Add(time.Minute),
		}
		documents := make([]lexicalindex.IndexedDocument, 0)
		workingBytes := uint64(0)
		for token := ""; ; {
			page, next, err := o.graph.ListNodes(ctx, tx, 500, token)
			if err != nil {
				return nil, 0, err
			}
			for _, node := range page {
				document := lexicalanalyzer.ExtractNodeDocument(node)
				workingBytes += encodedSize(node) + encodedSize(document)
				if workingBytes > nativeLexicalMaximumWorkingMemoryBytes || len(documents) >= nativeLexicalMaximumTrackedDocuments {
					return nil, 0, errors.New("legacy lexical rollback catch-up exceeds bounded working memory")
				}
				documents = append(documents, lexicalindex.IndexedDocument{Document: document, GraphRevision: revision})
			}
			if next == "" {
				break
			}
			token = next
		}
		lexicalservice.SortDocumentsByNodeID(documents)
		captured = revision
		return documents, revision, nil
	})
	return captured, err
}

func validatePromotionReport(scopes []nativeLexicalPromotionScope, report lexicalcutover.EquivalenceReport) error {
	if len(scopes) != len(report.Scopes) {
		return lexicalcutover.ErrPrecondition
	}
	byVersion := make(map[string]lexicalcutover.EquivalenceScope, len(report.Scopes))
	for _, scope := range report.Scopes {
		byVersion[scope.IndexVersionID] = scope
	}
	for _, scope := range scopes {
		evidence, ok := byVersion[scope.IndexVersionID]
		if !ok || evidence.SpaceID != scope.SpaceID || evidence.DomainID != scope.DomainID || evidence.Revision != scope.Revision {
			return lexicalcutover.ErrPrecondition
		}
	}
	return nil
}

func promotionScopeIDs(scopes []nativeLexicalPromotionScope) []string {
	out := make([]string, 0, len(scopes))
	for _, scope := range scopes {
		out = append(out, scope.IndexVersionID)
	}
	sort.Strings(out)
	return out
}

func promotionSourceRevisions(scopes []nativeLexicalPromotionScope) map[string]uint64 {
	out := make(map[string]uint64, len(scopes))
	for _, scope := range scopes {
		out[strings.ToLower(strings.TrimSpace(scope.SpaceID))+"\x00"+strings.ToLower(strings.TrimSpace(scope.DomainID))] = scope.Revision
	}
	return out
}

func distributedCutoverScopes(scopes []nativeLexicalPromotionScope) []lexicalservice.CutoverScope {
	out := make([]lexicalservice.CutoverScope, 0, len(scopes))
	for _, scope := range scopes {
		out = append(out, lexicalservice.CutoverScope{IndexVersionID: scope.IndexVersionID, SpaceID: scope.SpaceID, DomainID: scope.DomainID, Revision: scope.Revision})
	}
	return out
}

func equalDistributedScopes(scopes []nativeLexicalPromotionScope, expected []lexicalservice.CutoverScope) bool {
	left := distributedCutoverScopes(scopes)
	leftDigest, leftErr := lexicalservice.CutoverPlanDigest(left)
	rightDigest, rightErr := lexicalservice.CutoverPlanDigest(expected)
	return leftErr == nil && rightErr == nil && leftDigest == rightDigest
}

func uniquePromotionScopes(scopes []nativeLexicalPromotionScope) []nativeLexicalPromotionScope {
	seen := make(map[string]nativeLexicalPromotionScope, len(scopes))
	for _, scope := range scopes {
		seen[scope.SpaceID+"\x00"+scope.DomainID] = scope
	}
	out := make([]nativeLexicalPromotionScope, 0, len(seen))
	for _, scope := range seen {
		out = append(out, scope)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].SpaceID != out[j].SpaceID {
			return out[i].SpaceID < out[j].SpaceID
		}
		return out[i].DomainID < out[j].DomainID
	})
	return out
}

func lexicalCatchupDigest(revisions map[string]uint64) (string, uint64, error) {
	type entry struct {
		Scope    string `json:"scope"`
		Revision uint64 `json:"revision"`
	}
	values := make([]entry, 0, len(revisions))
	maxRevision := uint64(0)
	for scope, revision := range revisions {
		values = append(values, entry{Scope: scope, Revision: revision})
		if revision > maxRevision {
			maxRevision = revision
		}
	}
	sort.Slice(values, func(i, j int) bool { return values[i].Scope < values[j].Scope })
	payload, err := json.Marshal(struct {
		Version string  `json:"version"`
		Scopes  []entry `json:"scopes"`
	}{"native-lexical-rollback-catchup.v1", values})
	if err != nil {
		return "", 0, err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), maxRevision, nil
}

func equalOperatorIDs(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	left = append([]string(nil), left...)
	right = append([]string(nil), right...)
	sort.Strings(left)
	sort.Strings(right)
	for index := range left {
		if !strings.EqualFold(strings.TrimSpace(left[index]), strings.TrimSpace(right[index])) {
			return false
		}
	}
	return true
}

func lexicalCutoverOperatorError(err error) (string, string) {
	switch {
	case errors.Is(err, lexicalcutover.ErrConflict):
		return "CUTOVER_REVISION_CONFLICT", "lexical cutover authority revision changed"
	case errors.Is(err, lexicalcutover.ErrInvalid):
		return "INVALID_CUTOVER_EVIDENCE", "lexical cutover request or evidence is invalid"
	case errors.Is(err, lexicalcutover.ErrPrecondition):
		var acknowledgementErr *lexicalservice.CutoverAcknowledgementError
		if errors.As(err, &acknowledgementErr) {
			return "CUTOVER_PRECONDITION_FAILED", acknowledgementErr.Error()
		}
		return "CUTOVER_PRECONDITION_FAILED", "lexical cutover readiness or catch-up precondition failed"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "CUTOVER_CANCELED", "lexical cutover operation was canceled"
	default:
		return "CUTOVER_INTERNAL", "lexical cutover operation failed"
	}
}
