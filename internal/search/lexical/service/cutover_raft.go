package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	lexicalcutover "github.com/myceldb/mycel/internal/search/lexical/cutover"
	"github.com/myceldb/mycel/internal/wal"
)

const (
	lexicalCutoverRaftRecordBegin      wal.RecordType = "search.lexical.cutover.begin"
	lexicalCutoverRaftRecordAck        wal.RecordType = "search.lexical.cutover.ack"
	lexicalCutoverRaftRecordCancel     wal.RecordType = "search.lexical.cutover.cancel"
	lexicalCutoverRaftRecordTransition wal.RecordType = "search.lexical.cutover.transition"
)

type CutoverChallengeKind string

const (
	CutoverChallengePromote  CutoverChallengeKind = "PROMOTE"
	CutoverChallengeRollback CutoverChallengeKind = "ROLLBACK"
)

type CutoverScope struct {
	IndexVersionID string `json:"index_version_id"`
	SpaceID        string `json:"space_id"`
	DomainID       string `json:"domain_id"`
	Revision       uint64 `json:"revision"`
}

type CutoverChallenge struct {
	ID                        string               `json:"id"`
	Kind                      CutoverChallengeKind `json:"kind"`
	ExpectedAuthorityRevision uint64               `json:"expected_authority_revision"`
	QualificationDigest       string               `json:"qualification_digest,omitempty"`
	Scopes                    []CutoverScope       `json:"scopes"`
	PlanDigest                string               `json:"plan_digest"`
}

type CutoverAcknowledgement struct {
	ChallengeID     string `json:"challenge_id"`
	NodeID          uint64 `json:"node_id"`
	Ready           bool   `json:"ready"`
	OutcomeCode     string `json:"outcome_code,omitempty"`
	Digest          string `json:"digest,omitempty"`
	CatchupRevision uint64 `json:"catchup_revision,omitempty"`
}

type CutoverAcknowledgementError struct {
	NodeID      uint64
	OutcomeCode string
}

func (e *CutoverAcknowledgementError) Error() string {
	return fmt.Sprintf("lexical cutover node %d reported %s", e.NodeID, e.OutcomeCode)
}

func (e *CutoverAcknowledgementError) Unwrap() error {
	return lexicalcutover.ErrPrecondition
}

type replicatedCutoverSnapshot struct {
	Version          uint32                            `json:"version"`
	State            lexicalcutover.State              `json:"state"`
	Challenge        *CutoverChallenge                 `json:"challenge,omitempty"`
	Acknowledgements map[uint64]CutoverAcknowledgement `json:"acknowledgements,omitempty"`
}

type cutoverBeginPayload struct {
	Challenge CutoverChallenge `json:"challenge"`
}

type cutoverCancelPayload struct {
	ChallengeID               string `json:"challenge_id"`
	ExpectedAuthorityRevision uint64 `json:"expected_authority_revision"`
}

type cutoverTransitionPayload struct {
	ExpectedRevision uint64               `json:"expected_revision"`
	ChallengeID      string               `json:"challenge_id"`
	Next             lexicalcutover.State `json:"next"`
}

// ReplicatedCutoverAuthority is the system-Raft authority for the cluster-wide
// lexical serving pointer and its bounded promotion or rollback qualification.
type ReplicatedCutoverAuthority struct {
	mu               sync.RWMutex
	state            lexicalcutover.State
	challenge        *CutoverChallenge
	acknowledgements map[uint64]CutoverAcknowledgement
	localNodeID      consensus.NodeID
	nodeCount        uint64
	groups           *consensus.MultiGroup
	legacyWrites     lexicalcutover.LegacyWriteController
}

func NewReplicatedCutoverAuthority(localNode consensus.NodeID, nodeCount uint64, legacyWrites lexicalcutover.LegacyWriteController) (*ReplicatedCutoverAuthority, error) {
	if localNode == 0 || nodeCount < 2 || uint64(localNode) > nodeCount || legacyWrites == nil {
		return nil, lexicalcutover.ErrInvalid
	}
	return &ReplicatedCutoverAuthority{
		state:            lexicalcutover.State{Authority: lexicalcutover.AuthorityLegacy, Revision: 1, LegacyWritesEnabled: true},
		acknowledgements: map[uint64]CutoverAcknowledgement{}, localNodeID: localNode, nodeCount: nodeCount, legacyWrites: legacyWrites,
	}, nil
}

func (a *ReplicatedCutoverAuthority) AttachGroups(groups *consensus.MultiGroup) {
	if a == nil {
		return
	}
	a.mu.Lock()
	a.groups = groups
	a.mu.Unlock()
}

func (a *ReplicatedCutoverAuthority) RaftStateMachineName() string { return "search.lexical.cutover" }

func (a *ReplicatedCutoverAuthority) SupportsRaftCommandRecord(scope consensus.CommandScope, recordType wal.RecordType) bool {
	if scope != consensus.CommandScopeSystem {
		return false
	}
	switch recordType {
	case lexicalCutoverRaftRecordBegin, lexicalCutoverRaftRecordAck, lexicalCutoverRaftRecordCancel, lexicalCutoverRaftRecordTransition:
		return true
	default:
		return false
	}
}

func (a *ReplicatedCutoverAuthority) ApplyCommand(_ context.Context, _ consensus.ApplyContext, cmd consensus.RaftCommand) error {
	if a == nil {
		return errors.New("replicated lexical cutover authority is unavailable")
	}
	if err := cmd.Validate(0); err != nil {
		return err
	}
	if cmd.Scope != consensus.CommandScopeSystem {
		return fmt.Errorf("replicated lexical cutover accepts only system commands")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	switch cmd.RecordType {
	case lexicalCutoverRaftRecordBegin:
		var payload cutoverBeginPayload
		if err := json.Unmarshal(cmd.Payload, &payload); err != nil {
			return err
		}
		return a.applyBeginLocked(payload.Challenge)
	case lexicalCutoverRaftRecordAck:
		var payload CutoverAcknowledgement
		if err := json.Unmarshal(cmd.Payload, &payload); err != nil {
			return err
		}
		return a.applyAcknowledgementLocked(payload)
	case lexicalCutoverRaftRecordCancel:
		var payload cutoverCancelPayload
		if err := json.Unmarshal(cmd.Payload, &payload); err != nil {
			return err
		}
		return a.applyCancelLocked(payload)
	case lexicalCutoverRaftRecordTransition:
		var payload cutoverTransitionPayload
		if err := json.Unmarshal(cmd.Payload, &payload); err != nil {
			return err
		}
		return a.applyTransitionLocked(payload)
	default:
		return fmt.Errorf("unsupported lexical cutover raft record type %s", cmd.RecordType)
	}
}

func (a *ReplicatedCutoverAuthority) applyBeginLocked(challenge CutoverChallenge) error {
	normalized, err := normalizeCutoverChallenge(challenge)
	if err != nil {
		return consensus.NewCommandRejection(err)
	}
	if a.challenge != nil {
		if a.challenge.ID == normalized.ID {
			return nil
		}
		return consensus.NewCommandRejection(lexicalcutover.ErrConflict)
	}
	if normalized.ExpectedAuthorityRevision != a.state.Revision {
		return consensus.NewCommandRejection(lexicalcutover.ErrConflict)
	}
	if normalized.Kind == CutoverChallengePromote && a.state.Authority != lexicalcutover.AuthorityLegacy {
		return consensus.NewCommandRejection(lexicalcutover.ErrPrecondition)
	}
	if normalized.Kind == CutoverChallengeRollback && a.state.Authority != lexicalcutover.AuthorityNative {
		return consensus.NewCommandRejection(lexicalcutover.ErrPrecondition)
	}
	a.challenge = &normalized
	a.acknowledgements = map[uint64]CutoverAcknowledgement{}
	return nil
}

func (a *ReplicatedCutoverAuthority) applyAcknowledgementLocked(ack CutoverAcknowledgement) error {
	ack.ChallengeID = strings.TrimSpace(ack.ChallengeID)
	ack.OutcomeCode = strings.ToUpper(strings.TrimSpace(ack.OutcomeCode))
	ack.Digest = strings.ToLower(strings.TrimSpace(ack.Digest))
	if a.challenge == nil || ack.ChallengeID == "" || ack.ChallengeID != a.challenge.ID || ack.NodeID == 0 || ack.NodeID > a.nodeCount {
		return consensus.NewCommandRejection(lexicalcutover.ErrConflict)
	}
	if ack.Ready {
		if ack.Digest == "" || ack.OutcomeCode != "" {
			return consensus.NewCommandRejection(lexicalcutover.ErrInvalid)
		}
		if a.challenge.Kind == CutoverChallengePromote && (ack.Digest != a.challenge.PlanDigest || ack.CatchupRevision != 0) {
			return consensus.NewCommandRejection(lexicalcutover.ErrPrecondition)
		}
		if a.challenge.Kind == CutoverChallengeRollback && ack.CatchupRevision == 0 {
			return consensus.NewCommandRejection(lexicalcutover.ErrPrecondition)
		}
	} else if ack.OutcomeCode == "" || ack.Digest != "" || ack.CatchupRevision != 0 {
		return consensus.NewCommandRejection(lexicalcutover.ErrInvalid)
	}
	a.acknowledgements[ack.NodeID] = ack
	return nil
}

func (a *ReplicatedCutoverAuthority) applyCancelLocked(payload cutoverCancelPayload) error {
	if a.challenge == nil {
		return nil
	}
	if strings.TrimSpace(payload.ChallengeID) != a.challenge.ID || payload.ExpectedAuthorityRevision != a.state.Revision {
		return consensus.NewCommandRejection(lexicalcutover.ErrConflict)
	}
	a.challenge = nil
	a.acknowledgements = map[uint64]CutoverAcknowledgement{}
	return nil
}

func (a *ReplicatedCutoverAuthority) applyTransitionLocked(payload cutoverTransitionPayload) error {
	if payload.ExpectedRevision != a.state.Revision || payload.Next.Revision != payload.ExpectedRevision+1 {
		return consensus.NewCommandRejection(lexicalcutover.ErrConflict)
	}
	if err := lexicalcutover.ValidateState(payload.Next); err != nil {
		return consensus.NewCommandRejection(err)
	}
	if a.challenge == nil || strings.TrimSpace(payload.ChallengeID) != a.challenge.ID || a.challenge.ExpectedAuthorityRevision != payload.ExpectedRevision {
		return consensus.NewCommandRejection(lexicalcutover.ErrPrecondition)
	}
	for nodeID := uint64(1); nodeID <= a.nodeCount; nodeID++ {
		ack, ok := a.acknowledgements[nodeID]
		if !ok || !ack.Ready || ack.ChallengeID != a.challenge.ID {
			return consensus.NewCommandRejection(lexicalcutover.ErrPrecondition)
		}
	}
	switch a.challenge.Kind {
	case CutoverChallengePromote:
		if payload.Next.Authority != lexicalcutover.AuthorityNative || payload.Next.QualificationDigest != a.challenge.QualificationDigest || !equalCutoverStatePlan(payload.Next, a.challenge.Scopes) {
			return consensus.NewCommandRejection(lexicalcutover.ErrPrecondition)
		}
		for _, ack := range a.acknowledgements {
			if ack.Digest != a.challenge.PlanDigest || ack.CatchupRevision != 0 {
				return consensus.NewCommandRejection(lexicalcutover.ErrPrecondition)
			}
		}
	case CutoverChallengeRollback:
		digest, revision, err := aggregateRollbackAcknowledgements(a.challenge.ID, a.acknowledgements, a.nodeCount)
		if err != nil || payload.Next.Authority != lexicalcutover.AuthorityLegacy || payload.Next.RollbackCatchupDigest != digest || payload.Next.RollbackCatchupRevision != revision {
			return consensus.NewCommandRejection(lexicalcutover.ErrPrecondition)
		}
	default:
		return consensus.NewCommandRejection(lexicalcutover.ErrInvalid)
	}
	if err := a.legacyWrites.SetLegacyWritesEnabled(payload.Next.LegacyWritesEnabled); err != nil {
		return err
	}
	a.state = cloneCutoverState(payload.Next)
	a.challenge = nil
	a.acknowledgements = map[uint64]CutoverAcknowledgement{}
	return nil
}

func (a *ReplicatedCutoverAuthority) Snapshot() ([]byte, error) {
	if a == nil {
		return nil, lexicalcutover.ErrInvalid
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	return json.Marshal(replicatedCutoverSnapshot{Version: 1, State: cloneCutoverState(a.state), Challenge: cloneCutoverChallenge(a.challenge), Acknowledgements: cloneCutoverAcknowledgements(a.acknowledgements)})
}

func (a *ReplicatedCutoverAuthority) RestoreSnapshot(data []byte) error {
	var snapshot replicatedCutoverSnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return err
	}
	if snapshot.Version != 1 || lexicalcutover.ValidateState(snapshot.State) != nil {
		return lexicalcutover.ErrInvalid
	}
	if snapshot.Challenge != nil {
		normalized, err := normalizeCutoverChallenge(*snapshot.Challenge)
		if err != nil || normalized.ExpectedAuthorityRevision != snapshot.State.Revision {
			return lexicalcutover.ErrInvalid
		}
		snapshot.Challenge = &normalized
	}
	if snapshot.Acknowledgements == nil {
		snapshot.Acknowledgements = map[uint64]CutoverAcknowledgement{}
	}
	for nodeID, ack := range snapshot.Acknowledgements {
		if snapshot.Challenge == nil || nodeID == 0 || nodeID > a.nodeCount || ack.NodeID != nodeID || ack.ChallengeID != snapshot.Challenge.ID {
			return lexicalcutover.ErrInvalid
		}
	}
	if err := a.legacyWrites.SetLegacyWritesEnabled(snapshot.State.LegacyWritesEnabled); err != nil {
		return err
	}
	a.mu.Lock()
	a.state = cloneCutoverState(snapshot.State)
	a.challenge = cloneCutoverChallenge(snapshot.Challenge)
	a.acknowledgements = cloneCutoverAcknowledgements(snapshot.Acknowledgements)
	a.mu.Unlock()
	return nil
}

func (a *ReplicatedCutoverAuthority) Load() (lexicalcutover.State, error) {
	if a == nil {
		return lexicalcutover.State{}, lexicalcutover.ErrInvalid
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	return cloneCutoverState(a.state), nil
}

func (a *ReplicatedCutoverAuthority) LoadContext(ctx context.Context) (lexicalcutover.State, error) {
	group, err := a.systemGroup()
	if err != nil {
		return lexicalcutover.State{}, err
	}
	if _, err := group.LinearizableReplicaRead(ctx); err != nil {
		return lexicalcutover.State{}, err
	}
	return a.Load()
}

func (a *ReplicatedCutoverAuthority) CompareAndSwap(expectedRevision uint64, next lexicalcutover.State) error {
	return a.CompareAndSwapContext(context.Background(), expectedRevision, next)
}

func (a *ReplicatedCutoverAuthority) CompareAndSwapContext(ctx context.Context, expectedRevision uint64, next lexicalcutover.State) error {
	if err := lexicalcutover.ValidateState(next); err != nil || next.Revision != expectedRevision+1 {
		return lexicalcutover.ErrInvalid
	}
	a.mu.RLock()
	challengeID := ""
	if a.challenge != nil {
		challengeID = a.challenge.ID
	}
	a.mu.RUnlock()
	if challengeID == "" {
		return lexicalcutover.ErrPrecondition
	}
	return a.propose(ctx, lexicalCutoverRaftRecordTransition, cutoverTransitionPayload{ExpectedRevision: expectedRevision, ChallengeID: challengeID, Next: cloneCutoverState(next)})
}

func (a *ReplicatedCutoverAuthority) BeginChallenge(ctx context.Context, kind CutoverChallengeKind, expectedRevision uint64, qualificationDigest string, scopes []CutoverScope) (CutoverChallenge, error) {
	challenge := CutoverChallenge{ID: uuid.NewString(), Kind: kind, ExpectedAuthorityRevision: expectedRevision, QualificationDigest: strings.ToLower(strings.TrimSpace(qualificationDigest)), Scopes: scopes}
	normalized, err := normalizeCutoverChallenge(challenge)
	if err != nil {
		return CutoverChallenge{}, err
	}
	if err := a.propose(ctx, lexicalCutoverRaftRecordBegin, cutoverBeginPayload{Challenge: normalized}); err != nil {
		return CutoverChallenge{}, err
	}
	return normalized, nil
}

func (a *ReplicatedCutoverAuthority) CancelChallenge(ctx context.Context, challenge CutoverChallenge) error {
	return a.propose(ctx, lexicalCutoverRaftRecordCancel, cutoverCancelPayload{ChallengeID: challenge.ID, ExpectedAuthorityRevision: challenge.ExpectedAuthorityRevision})
}

func (a *ReplicatedCutoverAuthority) Acknowledge(ctx context.Context, ack CutoverAcknowledgement) error {
	ack.NodeID = uint64(a.localNodeID)
	return a.propose(ctx, lexicalCutoverRaftRecordAck, ack)
}

func (a *ReplicatedCutoverAuthority) ReplicatedState() (lexicalcutover.State, *CutoverChallenge, map[uint64]CutoverAcknowledgement) {
	if a == nil {
		return lexicalcutover.State{}, nil, nil
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	return cloneCutoverState(a.state), cloneCutoverChallenge(a.challenge), cloneCutoverAcknowledgements(a.acknowledgements)
}

func (a *ReplicatedCutoverAuthority) WaitForAcknowledgements(ctx context.Context, challenge CutoverChallenge) (map[uint64]CutoverAcknowledgement, error) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := a.LoadContext(ctx); err != nil {
			return nil, err
		}
		state, current, acknowledgements := a.ReplicatedState()
		if current == nil || current.ID != challenge.ID || state.Revision != challenge.ExpectedAuthorityRevision {
			return nil, lexicalcutover.ErrConflict
		}
		complete := true
		for nodeID := uint64(1); nodeID <= a.nodeCount; nodeID++ {
			ack, ok := acknowledgements[nodeID]
			if !ok {
				complete = false
				continue
			}
			if !ack.Ready {
				return nil, &CutoverAcknowledgementError{NodeID: nodeID, OutcomeCode: ack.OutcomeCode}
			}
		}
		if complete {
			return acknowledgements, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (a *ReplicatedCutoverAuthority) AggregateRollback(challenge CutoverChallenge, acknowledgements map[uint64]CutoverAcknowledgement) (string, uint64, error) {
	return aggregateRollbackAcknowledgements(challenge.ID, acknowledgements, a.nodeCount)
}

func (a *ReplicatedCutoverAuthority) propose(ctx context.Context, recordType wal.RecordType, payload any) error {
	group, err := a.systemGroup()
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	command := consensus.NewCommand(consensus.CommandScopeSystem, recordType, encoded, uuid.NewString())
	_, err = group.Propose(ctx, command)
	return err
}

func (a *ReplicatedCutoverAuthority) systemGroup() (*consensus.Group, error) {
	if a == nil {
		return nil, lexicalcutover.ErrInvalid
	}
	a.mu.RLock()
	groups := a.groups
	a.mu.RUnlock()
	if groups == nil {
		return nil, errors.New("replicated lexical cutover raft group is unavailable")
	}
	group, ok := groups.Group(consensus.SystemGroupID)
	if !ok || group == nil {
		return nil, errors.New("replicated lexical cutover system raft group is unavailable")
	}
	return group, nil
}

func normalizeCutoverChallenge(challenge CutoverChallenge) (CutoverChallenge, error) {
	challenge.ID = strings.TrimSpace(challenge.ID)
	challenge.QualificationDigest = strings.ToLower(strings.TrimSpace(challenge.QualificationDigest))
	if challenge.ID == "" || challenge.ExpectedAuthorityRevision == 0 || challenge.Kind != CutoverChallengePromote && challenge.Kind != CutoverChallengeRollback {
		return CutoverChallenge{}, lexicalcutover.ErrInvalid
	}
	scopes, err := normalizeCutoverScopes(challenge.Scopes)
	if err != nil {
		return CutoverChallenge{}, err
	}
	challenge.Scopes = scopes
	if challenge.Kind == CutoverChallengePromote && challenge.QualificationDigest == "" {
		return CutoverChallenge{}, lexicalcutover.ErrInvalid
	}
	if challenge.Kind == CutoverChallengeRollback && challenge.QualificationDigest != "" {
		return CutoverChallenge{}, lexicalcutover.ErrInvalid
	}
	digest, err := CutoverPlanDigest(scopes)
	if err != nil {
		return CutoverChallenge{}, err
	}
	if challenge.PlanDigest != "" && !strings.EqualFold(strings.TrimSpace(challenge.PlanDigest), digest) {
		return CutoverChallenge{}, lexicalcutover.ErrInvalid
	}
	challenge.PlanDigest = digest
	return challenge, nil
}

func normalizeCutoverScopes(scopes []CutoverScope) ([]CutoverScope, error) {
	if len(scopes) == 0 {
		return nil, lexicalcutover.ErrInvalid
	}
	out := append([]CutoverScope(nil), scopes...)
	seenVersions := make(map[string]struct{}, len(out))
	for i := range out {
		out[i].IndexVersionID = strings.ToLower(strings.TrimSpace(out[i].IndexVersionID))
		out[i].SpaceID = strings.ToLower(strings.TrimSpace(out[i].SpaceID))
		out[i].DomainID = strings.ToLower(strings.TrimSpace(out[i].DomainID))
		if out[i].IndexVersionID == "" || out[i].SpaceID == "" || out[i].DomainID == "" || out[i].Revision == 0 {
			return nil, lexicalcutover.ErrInvalid
		}
		if _, exists := seenVersions[out[i].IndexVersionID]; exists {
			return nil, lexicalcutover.ErrInvalid
		}
		seenVersions[out[i].IndexVersionID] = struct{}{}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].IndexVersionID != out[j].IndexVersionID {
			return out[i].IndexVersionID < out[j].IndexVersionID
		}
		if out[i].SpaceID != out[j].SpaceID {
			return out[i].SpaceID < out[j].SpaceID
		}
		return out[i].DomainID < out[j].DomainID
	})
	return out, nil
}

func CutoverPlanDigest(scopes []CutoverScope) (string, error) {
	normalized, err := normalizeCutoverScopes(scopes)
	if err != nil {
		return "", err
	}
	payload, err := json.Marshal(struct {
		Version string         `json:"version"`
		Scopes  []CutoverScope `json:"scopes"`
	}{Version: "native-lexical-distributed-cutover-plan.v1", Scopes: normalized})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}

func equalCutoverStatePlan(state lexicalcutover.State, scopes []CutoverScope) bool {
	if len(state.CompleteIndexVersionIDs) != len(scopes) || len(state.SourceRevisions) == 0 {
		return false
	}
	for _, scope := range scopes {
		found := false
		for _, versionID := range state.CompleteIndexVersionIDs {
			if versionID == scope.IndexVersionID {
				found = true
				break
			}
		}
		if !found || state.SourceRevisions[scope.SpaceID+"\x00"+scope.DomainID] != scope.Revision {
			return false
		}
	}
	return true
}

func aggregateRollbackAcknowledgements(challengeID string, acknowledgements map[uint64]CutoverAcknowledgement, nodeCount uint64) (string, uint64, error) {
	type entry struct {
		NodeID   uint64 `json:"node_id"`
		Revision uint64 `json:"revision"`
		Digest   string `json:"digest"`
	}
	entries := make([]entry, 0, nodeCount)
	maxRevision := uint64(0)
	for nodeID := uint64(1); nodeID <= nodeCount; nodeID++ {
		ack, ok := acknowledgements[nodeID]
		if !ok || !ack.Ready || ack.ChallengeID != challengeID || ack.Digest == "" || ack.CatchupRevision == 0 {
			return "", 0, lexicalcutover.ErrPrecondition
		}
		entries = append(entries, entry{NodeID: nodeID, Revision: ack.CatchupRevision, Digest: ack.Digest})
		if ack.CatchupRevision > maxRevision {
			maxRevision = ack.CatchupRevision
		}
	}
	payload, err := json.Marshal(struct {
		Version     string  `json:"version"`
		ChallengeID string  `json:"challenge_id"`
		Nodes       []entry `json:"nodes"`
	}{Version: "native-lexical-distributed-rollback.v1", ChallengeID: challengeID, Nodes: entries})
	if err != nil {
		return "", 0, err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), maxRevision, nil
}

func cloneCutoverState(state lexicalcutover.State) lexicalcutover.State {
	state.CompleteIndexVersionIDs = append([]string(nil), state.CompleteIndexVersionIDs...)
	if state.SourceRevisions != nil {
		copyRevisions := make(map[string]uint64, len(state.SourceRevisions))
		for scope, revision := range state.SourceRevisions {
			copyRevisions[scope] = revision
		}
		state.SourceRevisions = copyRevisions
	}
	return state
}

func cloneCutoverChallenge(challenge *CutoverChallenge) *CutoverChallenge {
	if challenge == nil {
		return nil
	}
	value := *challenge
	value.Scopes = append([]CutoverScope(nil), challenge.Scopes...)
	return &value
}

func cloneCutoverAcknowledgements(values map[uint64]CutoverAcknowledgement) map[uint64]CutoverAcknowledgement {
	out := make(map[uint64]CutoverAcknowledgement, len(values))
	for nodeID, ack := range values {
		out[nodeID] = ack
	}
	return out
}

var _ consensus.StateMachine = (*ReplicatedCutoverAuthority)(nil)
var _ consensus.StateMachineSnapshotter = (*ReplicatedCutoverAuthority)(nil)
var _ consensus.StateMachineSnapshotRestorer = (*ReplicatedCutoverAuthority)(nil)
var _ lexicalcutover.LinearizableStateStore = (*ReplicatedCutoverAuthority)(nil)
