package service

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	sessionservice "github.com/myceldb/mycel/internal/session/service"
)

const (
	retrievalContinuationVersion = 1
	continuationKindQueryVector  = "RETRIEVAL_QUERY_VECTOR_V1"
	continuationKindOrderRoot    = "RETRIEVAL_FINAL_ORDER_ROOT_V1"
	maximumContinuationPageSize  = 10_000
)

type RetainedContinuationStore interface {
	RetainContinuation(context.Context, sessionmodel.RetainContinuationInput) (sessionmodel.RetainedContinuation, sessionmodel.ContinuationToken, error)
	IssueContinuationToken(context.Context, string, sessionmodel.ContinuationBinding, uint64) (sessionmodel.ContinuationToken, error)
	InspectContinuation(context.Context, []byte) (sessionmodel.RetainedContinuation, error)
	OpenContinuation(context.Context, []byte, sessionmodel.ContinuationBinding) (sessionmodel.RetainedContinuation, error)
	GetContinuation(context.Context, string, sessionmodel.ContinuationBinding) (sessionmodel.RetainedContinuation, error)
	DeleteContinuation(context.Context, string) error
}

type ContinuationBinding struct {
	Scope              indexservice.Scope
	PrincipalID        string
	AuthSessionID      string
	DataRevision       uint64
	Security           retrievalmodel.SecurityBinding
	RequestDigest      string
	IndexVersionID     string
	AccessPathID       string
	RankingDigest      string
	PlanDigest         string
	SnapshotExpireTime time.Time
}

func (b ContinuationBinding) validate() error {
	if strings.TrimSpace(b.Scope.SpaceID) == "" || strings.TrimSpace(b.Scope.DomainID) == "" || b.DataRevision == 0 || strings.TrimSpace(b.PrincipalID) == "" || strings.TrimSpace(b.PrincipalID) != strings.TrimSpace(b.Security.PrincipalID) || b.SnapshotExpireTime.IsZero() || !validContinuationEvidence(b) {
		return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "bind retrieval continuation", "continuation scope, principal, snapshot and security are required", nil)
	}
	if err := b.Security.Validate(); err != nil {
		return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "bind retrieval continuation", "continuation security binding is invalid", err)
	}
	return nil
}

func validContinuationEvidence(value ContinuationBinding) bool {
	values := []string{value.RequestDigest, value.IndexVersionID, value.AccessPathID, value.RankingDigest, value.PlanDigest}
	present := 0
	for _, candidate := range values {
		if strings.TrimSpace(candidate) != "" {
			present++
		}
	}
	if present == 0 {
		return true
	}
	if present != len(values) {
		return false
	}
	for _, digest := range []string{value.RequestDigest, value.RankingDigest, value.PlanDigest} {
		decoded, err := hex.DecodeString(strings.TrimSpace(digest))
		if err != nil || len(decoded) != 32 {
			return false
		}
	}
	return len(value.IndexVersionID) <= 1024 && len(value.AccessPathID) <= 1024
}

func (b ContinuationBinding) sessionBinding() sessionmodel.ContinuationBinding {
	return sessionmodel.ContinuationBinding{
		PrincipalID: strings.TrimSpace(b.PrincipalID), AuthSessionID: strings.TrimSpace(b.AuthSessionID),
		SpaceID: strings.TrimSpace(b.Scope.SpaceID), DomainID: strings.TrimSpace(b.Scope.DomainID), DataRevision: b.DataRevision,
		AuthorizationRevision: b.Security.AuthorizationRevision, SecurityPopulationID: string(b.Security.SecurityPopulationID),
		SecurityPopulationVersionID: string(b.Security.SecurityPopulationVersionID), MembershipPolicyFingerprint: b.Security.MembershipPolicyFingerprint,
		SecurityClass: string(b.Security.Class), RequestDigest: strings.TrimSpace(b.RequestDigest), IndexVersionID: strings.TrimSpace(b.IndexVersionID), AccessPathID: strings.TrimSpace(b.AccessPathID), RankingDigest: strings.TrimSpace(b.RankingDigest), PlanDigest: strings.TrimSpace(b.PlanDigest), SnapshotExpireTime: b.SnapshotExpireTime.UTC(),
	}
}

type RetrievalContinuationManager struct {
	store RetainedContinuationStore
}

func NewRetrievalContinuationManager(store RetainedContinuationStore) (*RetrievalContinuationManager, error) {
	if store == nil {
		return nil, errors.New("retrieval continuation manager: retained state store is required")
	}
	return &RetrievalContinuationManager{store: store}, nil
}

type RetainedQueryVector struct {
	EmbeddingTypeID           string
	EmbeddingTypeFingerprint  string
	VectorFloat32LE           []byte
	DefinitionVersionID       string
	InferenceProfileVersionID string
}

type RetrievalContinuationCursor struct {
	Token      []byte
	ExpireTime time.Time
}

type retainedQueryVectorPayload struct {
	Version                   uint32 `json:"version"`
	EmbeddingTypeID           string `json:"embedding_type_id"`
	EmbeddingTypeFingerprint  string `json:"embedding_type_fingerprint"`
	VectorFloat32LE           []byte `json:"vector_float32_le"`
	DefinitionVersionID       string `json:"definition_version_id,omitempty"`
	InferenceProfileVersionID string `json:"inference_profile_version_id,omitempty"`
}

type retainedOrderRootPayload struct {
	Version uint32                       `json:"version"`
	Result  retrievalmodel.ExecuteResult `json:"result"`
}

type MaterializedPage struct {
	Results    []retrievalmodel.SearchResult
	Evidence   retrievalmodel.ReadEvidence
	Statistics retrievalmodel.ExecutionStatistics
	Next       *RetrievalContinuationCursor
}

// InspectBinding authenticates a continuation token without exposing its
// retained payload. Public adapters use the returned metadata to perform a
// current capability/security decision before opening a materialized page.
func (m *RetrievalContinuationManager) InspectBinding(ctx context.Context, token []byte) (ContinuationBinding, error) {
	if m == nil || m.store == nil {
		return ContinuationBinding{}, errors.New("inspect retrieval continuation: continuation manager is unavailable")
	}
	state, err := m.store.InspectContinuation(ctx, token)
	if err != nil {
		return ContinuationBinding{}, mapContinuationError("inspect retrieval continuation", err)
	}
	binding := ContinuationBinding{
		Scope:       indexservice.Scope{SpaceID: state.Binding.SpaceID, DomainID: state.Binding.DomainID},
		PrincipalID: state.Binding.PrincipalID, AuthSessionID: state.Binding.AuthSessionID, DataRevision: state.Binding.DataRevision,
		Security: retrievalmodel.SecurityBinding{
			PrincipalID: state.Binding.PrincipalID, AuthSessionID: state.Binding.AuthSessionID,
			SpaceID: state.Binding.SpaceID, DomainID: state.Binding.DomainID,
			AuthorizationRevision:       state.Binding.AuthorizationRevision,
			SecurityPopulationID:        indexmodel.SecurityPopulationID(state.Binding.SecurityPopulationID),
			SecurityPopulationVersionID: indexmodel.SecurityPopulationVersionID(state.Binding.SecurityPopulationVersionID),
			MembershipPolicyFingerprint: state.Binding.MembershipPolicyFingerprint,
			Class:                       indexmodel.SecurityPopulationClass(state.Binding.SecurityClass),
		},
		RequestDigest: state.Binding.RequestDigest, IndexVersionID: state.Binding.IndexVersionID, AccessPathID: state.Binding.AccessPathID, RankingDigest: state.Binding.RankingDigest, PlanDigest: state.Binding.PlanDigest,
		SnapshotExpireTime: state.Binding.SnapshotExpireTime,
	}
	if err := binding.validate(); err != nil {
		return ContinuationBinding{}, retrievalmodel.NewError(retrievalmodel.ReasonCursorExpired, "inspect retrieval continuation", "retained continuation binding is invalid", err)
	}
	return binding, nil
}

func (m *RetrievalContinuationManager) RetainQueryVector(ctx context.Context, binding ContinuationBinding, vector RetainedQueryVector, lease time.Duration) (RetrievalContinuationCursor, error) {
	if m == nil || m.store == nil {
		return RetrievalContinuationCursor{}, errors.New("retain query vector: continuation manager is unavailable")
	}
	if err := binding.validate(); err != nil {
		return RetrievalContinuationCursor{}, err
	}
	if strings.TrimSpace(vector.EmbeddingTypeID) == "" || strings.TrimSpace(vector.EmbeddingTypeFingerprint) == "" || len(vector.VectorFloat32LE) == 0 {
		return RetrievalContinuationCursor{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "retain query vector", "typed query-vector contract is incomplete", nil)
	}
	payload, err := json.Marshal(retainedQueryVectorPayload{Version: retrievalContinuationVersion, EmbeddingTypeID: vector.EmbeddingTypeID, EmbeddingTypeFingerprint: vector.EmbeddingTypeFingerprint, VectorFloat32LE: vector.VectorFloat32LE, DefinitionVersionID: vector.DefinitionVersionID, InferenceProfileVersionID: vector.InferenceProfileVersionID})
	if err != nil {
		return RetrievalContinuationCursor{}, err
	}
	_, token, err := m.store.RetainContinuation(ctx, sessionmodel.RetainContinuationInput{Binding: binding.sessionBinding(), Kind: continuationKindQueryVector, Payload: payload, Lease: lease})
	if err != nil {
		return RetrievalContinuationCursor{}, mapContinuationError("retain query vector", err)
	}
	return RetrievalContinuationCursor{Token: append([]byte(nil), token.Token...), ExpireTime: token.ExpireTime}, nil
}

func (m *RetrievalContinuationManager) OpenQueryVector(ctx context.Context, binding ContinuationBinding, token []byte) (RetainedQueryVector, error) {
	if err := binding.validate(); err != nil {
		return RetainedQueryVector{}, err
	}
	state, err := m.store.OpenContinuation(ctx, token, binding.sessionBinding())
	if err != nil {
		return RetainedQueryVector{}, mapContinuationError("open query vector continuation", err)
	}
	if state.Kind != continuationKindQueryVector {
		return RetainedQueryVector{}, retrievalmodel.NewError(retrievalmodel.ReasonCursorExpired, "open query vector continuation", "continuation kind is incompatible", nil)
	}
	var payload retainedQueryVectorPayload
	if err := decodeContinuationPayload(state.Payload, &payload); err != nil || payload.Version != retrievalContinuationVersion || payload.EmbeddingTypeID == "" || payload.EmbeddingTypeFingerprint == "" || len(payload.VectorFloat32LE) == 0 {
		return RetainedQueryVector{}, retrievalmodel.NewError(retrievalmodel.ReasonCursorExpired, "open query vector continuation", "retained query vector is unavailable", err)
	}
	return RetainedQueryVector{EmbeddingTypeID: payload.EmbeddingTypeID, EmbeddingTypeFingerprint: payload.EmbeddingTypeFingerprint, VectorFloat32LE: append([]byte(nil), payload.VectorFloat32LE...), DefinitionVersionID: payload.DefinitionVersionID, InferenceProfileVersionID: payload.InferenceProfileVersionID}, nil
}

// RetainMaterializedOrder stores one bounded final ordering and returns a cursor
// for the first result not already delivered. The final order is charged once;
// subsequent page handles retain only a root identity and offset.
func (m *RetrievalContinuationManager) RetainMaterializedOrder(ctx context.Context, binding ContinuationBinding, result retrievalmodel.ExecuteResult, delivered uint32, lease time.Duration) (*RetrievalContinuationCursor, error) {
	if m == nil || m.store == nil {
		return nil, errors.New("retain materialized order: continuation manager is unavailable")
	}
	if err := binding.validate(); err != nil {
		return nil, err
	}
	if uint64(delivered) >= uint64(len(result.Results)) {
		return nil, nil
	}
	rootPayload, err := json.Marshal(retainedOrderRootPayload{Version: retrievalContinuationVersion, Result: cloneExecuteResult(result)})
	if err != nil {
		return nil, err
	}
	_, token, err := m.store.RetainContinuation(ctx, sessionmodel.RetainContinuationInput{Binding: binding.sessionBinding(), Kind: continuationKindOrderRoot, Payload: rootPayload, Lease: lease, Position: uint64(delivered)})
	if err != nil {
		return nil, mapContinuationError("retain materialized order", err)
	}
	return &RetrievalContinuationCursor{Token: append([]byte(nil), token.Token...), ExpireTime: token.ExpireTime}, nil
}

func (m *RetrievalContinuationManager) PageMaterializedOrder(ctx context.Context, binding ContinuationBinding, token []byte, pageSize uint32) (MaterializedPage, error) {
	if err := binding.validate(); err != nil {
		return MaterializedPage{}, err
	}
	if pageSize == 0 || pageSize > maximumContinuationPageSize {
		return MaterializedPage{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "page materialized order", fmt.Sprintf("page size must be between 1 and %d", maximumContinuationPageSize), nil)
	}
	cursorState, err := m.store.OpenContinuation(ctx, token, binding.sessionBinding())
	if err != nil {
		return MaterializedPage{}, mapContinuationError("page materialized order", err)
	}
	if cursorState.Kind != continuationKindOrderRoot {
		return MaterializedPage{}, retrievalmodel.NewError(retrievalmodel.ReasonCursorExpired, "page materialized order", "continuation kind is incompatible", nil)
	}
	var root retainedOrderRootPayload
	if err := decodeContinuationPayload(cursorState.Payload, &root); err != nil || root.Version != retrievalContinuationVersion || cursorState.Position > uint64(len(root.Result.Results)) {
		return MaterializedPage{}, retrievalmodel.NewError(retrievalmodel.ReasonCursorExpired, "page materialized order", "retained final order is invalid", err)
	}
	end := cursorState.Position + uint64(pageSize)
	if end > uint64(len(root.Result.Results)) {
		end = uint64(len(root.Result.Results))
	}
	page := MaterializedPage{Results: cloneSearchResults(root.Result.Results[cursorState.Position:end]), Evidence: root.Result.Evidence, Statistics: root.Result.Statistics}
	if end < uint64(len(root.Result.Results)) {
		token, err := m.store.IssueContinuationToken(ctx, cursorState.ID, binding.sessionBinding(), end)
		if err != nil {
			return MaterializedPage{}, mapContinuationError("retain materialized page", err)
		}
		page.Next = &RetrievalContinuationCursor{Token: append([]byte(nil), token.Token...), ExpireTime: token.ExpireTime}
	}
	return page, nil
}

func mapContinuationError(operation string, err error) error {
	switch {
	case errors.Is(err, sessionservice.ErrContinuationSnapshotExpired):
		return retrievalmodel.NewError(retrievalmodel.ReasonSnapshotExpired, operation, "the continuation snapshot expired", err)
	case errors.Is(err, sessionservice.ErrContinuationBindingChanged):
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, operation, "the continuation authorization or security binding changed", err)
	case errors.Is(err, sessionservice.ErrContinuationCapacity):
		return retrievalmodel.NewError(retrievalmodel.ReasonCoverageMemoryLimitExceeded, operation, "retained continuation memory is unavailable", err)
	case errors.Is(err, sessionservice.ErrContinuationExpired), errors.Is(err, sessionservice.ErrContinuationNotFound), errors.Is(err, sessionservice.ErrContinuationInvalid), errors.Is(err, sessionservice.ErrContinuationConflict):
		return retrievalmodel.NewError(retrievalmodel.ReasonCursorExpired, operation, "the retained continuation is unavailable or expired", err)
	default:
		return err
	}
}

func decodeContinuationPayload(raw []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return errors.New("retained continuation payload has trailing content")
	}
	return nil
}

func cloneExecuteResult(value retrievalmodel.ExecuteResult) retrievalmodel.ExecuteResult {
	value.Results = cloneSearchResults(value.Results)
	value.Evidence.AccessPaths = append([]retrievalmodel.PathEvidence(nil), value.Evidence.AccessPaths...)
	return value
}

func cloneSearchResults(values []retrievalmodel.SearchResult) []retrievalmodel.SearchResult {
	out := make([]retrievalmodel.SearchResult, len(values))
	for index, value := range values {
		value.Evidence = append([]retrievalmodel.VectorEvidence(nil), value.Evidence...)
		if value.LexicalEvidence != nil {
			copy := *value.LexicalEvidence
			copy.MatchedLexicalFields = append([]string(nil), value.LexicalEvidence.MatchedLexicalFields...)
			value.LexicalEvidence = &copy
		}
		out[index] = value
	}
	return out
}
