package service

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
)

const (
	tokenVersion            = 1
	tokenKindWorkEpoch      = "derived-work-epoch"
	tokenKindSourceSnapshot = "derived-source-snapshot"
)

var ErrInvalidEvidence = errors.New("derived data evidence is invalid or expired")

type SecurityBindingProvider interface {
	CurrentDerivedSecurityBinding(ctx context.Context, spaceID, domainID string) (string, error)
}

type WorkEvidence struct {
	SpaceID                  string
	DomainID                 string
	Owner                    embeddingmodel.Owner
	DefinitionVersionID      definitionmodel.VersionID
	EmbeddingTypeID          string
	EmbeddingTypeFingerprint string
	GenerationMode           definitionmodel.GenerationMode
	Cardinality              definitionmodel.SourceCardinality
	Required                 bool
	Freshness                derivedmodel.Freshness
	Sources                  []derivedmodel.SourceSnapshot
	CurrentEmbeddingSetID    embeddingmodel.SetID
	NextGeneration           uint64
	ExpectedCount            *uint64
	WorkRevision             uint64
	CreateTime               time.Time
	UpdateTime               time.Time
}

type TokenManager struct {
	key      []byte
	security SecurityBindingProvider
	now      func() time.Time
	ttl      time.Duration
}

type WorkPageEvidence struct {
	Revision uint64
	AfterKey string
}

type InvalidationCursorEvidence struct {
	AfterRevision uint64
	AfterKey      string
	Sequence      uint64
	ExpireTime    time.Time
}

type invalidationCursorClaims struct {
	Version               int    `json:"version"`
	Kind                  string `json:"kind"`
	SpaceID               string `json:"space_id"`
	DomainID              string `json:"domain_id"`
	AfterRevision         uint64 `json:"after_revision"`
	AfterKey              string `json:"after_key,omitempty"`
	Sequence              uint64 `json:"sequence"`
	FilterSHA256          string `json:"filter_sha256"`
	SecurityBindingSHA256 string `json:"security_binding_sha256"`
	ExpireUnix            int64  `json:"expire_unix"`
}

type workPageClaims struct {
	Version               int    `json:"version"`
	Kind                  string `json:"kind"`
	SpaceID               string `json:"space_id"`
	DomainID              string `json:"domain_id"`
	Revision              uint64 `json:"revision"`
	FilterSHA256          string `json:"filter_sha256"`
	AfterKey              string `json:"after_key"`
	SecurityBindingSHA256 string `json:"security_binding_sha256"`
	ExpireUnix            int64  `json:"expire_unix"`
}

type evidenceClaims struct {
	Version                  int                               `json:"version"`
	Kind                     string                            `json:"kind"`
	SpaceID                  string                            `json:"space_id"`
	DomainID                 string                            `json:"domain_id"`
	WorkEpochID              string                            `json:"work_epoch_id,omitempty"`
	Owner                    embeddingmodel.Owner              `json:"owner"`
	DefinitionVersionID      definitionmodel.VersionID         `json:"definition_version_id"`
	EmbeddingTypeID          string                            `json:"embedding_type_id"`
	EmbeddingTypeFingerprint string                            `json:"embedding_type_fingerprint"`
	GenerationMode           definitionmodel.GenerationMode    `json:"generation_mode"`
	Cardinality              definitionmodel.SourceCardinality `json:"cardinality"`
	Required                 bool                              `json:"required"`
	Freshness                derivedmodel.Freshness            `json:"freshness"`
	Sources                  []derivedmodel.SourceSnapshot     `json:"sources"`
	SourceFingerprint        string                            `json:"source_fingerprint"`
	CurrentEmbeddingSetID    embeddingmodel.SetID              `json:"current_embedding_set_id,omitempty"`
	NextGeneration           uint64                            `json:"next_generation"`
	ExpectedCount            *uint64                           `json:"expected_count,omitempty"`
	WorkRevision             uint64                            `json:"work_revision"`
	CreateUnixNano           int64                             `json:"create_unix_nano"`
	UpdateUnixNano           int64                             `json:"update_unix_nano"`
	SecurityBindingSHA256    string                            `json:"security_binding_sha256"`
	ExpireUnix               int64                             `json:"expire_unix"`
}

func NewTokenManager(key []byte, security SecurityBindingProvider) (*TokenManager, error) {
	if len(key) < sha256.Size {
		return nil, fmt.Errorf("derived evidence integrity key must contain at least %d bytes", sha256.Size)
	}
	if security == nil {
		return nil, fmt.Errorf("derived security binding provider is required")
	}
	return &TokenManager{key: append([]byte(nil), key...), security: security, now: func() time.Time { return time.Now().UTC() }, ttl: 2 * time.Minute}, nil
}

func (m *TokenManager) WithClock(now func() time.Time) *TokenManager {
	if now != nil {
		m.now = now
	}
	return m
}

func (m *TokenManager) WithTTL(ttl time.Duration) *TokenManager {
	if ttl > 0 {
		m.ttl = ttl
	}
	return m
}

func (m *TokenManager) IssueInvalidationCursor(ctx context.Context, spaceID, domainID string, afterRevision uint64, afterKey string, sequence uint64, filterDigest string) ([]byte, time.Time, error) {
	binding, err := m.security.CurrentDerivedSecurityBinding(ctx, spaceID, domainID)
	if err != nil {
		return nil, time.Time{}, err
	}
	if strings.TrimSpace(filterDigest) == "" || strings.TrimSpace(binding) == "" {
		return nil, time.Time{}, ErrInvalidEvidence
	}
	expireAt := m.timestamp().Add(15 * time.Minute)
	claims := invalidationCursorClaims{Version: tokenVersion, Kind: "derived-invalidation-cursor", SpaceID: spaceID, DomainID: domainID, AfterRevision: afterRevision, AfterKey: afterKey, Sequence: sequence, FilterSHA256: filterDigest, SecurityBindingSHA256: bindingDigest(binding), ExpireUnix: expireAt.Unix()}
	raw, err := m.encodeValue(claims)
	return raw, expireAt, err
}

func (m *TokenManager) ParseInvalidationCursor(ctx context.Context, raw []byte, spaceID, domainID, filterDigest string) (InvalidationCursorEvidence, error) {
	var claims invalidationCursorClaims
	if len(raw) == 0 || m.decodeValue(raw, &claims) != nil || claims.Version != tokenVersion || claims.Kind != "derived-invalidation-cursor" || claims.SpaceID != spaceID || claims.DomainID != domainID || claims.FilterSHA256 != filterDigest || claims.ExpireUnix <= m.timestamp().Unix() {
		return InvalidationCursorEvidence{}, ErrInvalidEvidence
	}
	binding, err := m.security.CurrentDerivedSecurityBinding(ctx, spaceID, domainID)
	if err != nil {
		return InvalidationCursorEvidence{}, err
	}
	if subtle.ConstantTimeCompare([]byte(claims.SecurityBindingSHA256), []byte(bindingDigest(binding))) != 1 {
		return InvalidationCursorEvidence{}, ErrInvalidEvidence
	}
	return InvalidationCursorEvidence{AfterRevision: claims.AfterRevision, AfterKey: claims.AfterKey, Sequence: claims.Sequence, ExpireTime: time.Unix(claims.ExpireUnix, 0).UTC()}, nil
}

func (m *TokenManager) IssueWorkPageToken(ctx context.Context, spaceID, domainID string, revision uint64, filterDigest, afterKey string) (string, error) {
	binding, err := m.security.CurrentDerivedSecurityBinding(ctx, spaceID, domainID)
	if err != nil {
		return "", err
	}
	if revision == 0 || strings.TrimSpace(filterDigest) == "" || strings.TrimSpace(binding) == "" || strings.TrimSpace(afterKey) == "" {
		return "", ErrInvalidEvidence
	}
	claims := workPageClaims{Version: tokenVersion, Kind: "derived-work-page", SpaceID: spaceID, DomainID: domainID, Revision: revision, FilterSHA256: filterDigest, AfterKey: afterKey, SecurityBindingSHA256: bindingDigest(binding), ExpireUnix: m.timestamp().Add(m.ttl).Unix()}
	raw, err := m.encodeValue(claims)
	return string(raw), err
}

func (m *TokenManager) ParseWorkPageToken(ctx context.Context, raw, spaceID, domainID, filterDigest string) (WorkPageEvidence, error) {
	var claims workPageClaims
	if m.decodeValue([]byte(raw), &claims) != nil || claims.Version != tokenVersion || claims.Kind != "derived-work-page" || claims.SpaceID != spaceID || claims.DomainID != domainID || claims.FilterSHA256 != filterDigest || claims.Revision == 0 || claims.AfterKey == "" || claims.ExpireUnix <= m.timestamp().Unix() {
		return WorkPageEvidence{}, ErrInvalidEvidence
	}
	binding, err := m.security.CurrentDerivedSecurityBinding(ctx, spaceID, domainID)
	if err != nil {
		return WorkPageEvidence{}, err
	}
	if subtle.ConstantTimeCompare([]byte(claims.SecurityBindingSHA256), []byte(bindingDigest(binding))) != 1 {
		return WorkPageEvidence{}, ErrInvalidEvidence
	}
	return WorkPageEvidence{Revision: claims.Revision, AfterKey: claims.AfterKey}, nil
}

func (m *TokenManager) IssueWorkEpoch(ctx context.Context, value WorkEvidence) (string, time.Time, error) {
	claims, err := m.claims(ctx, tokenKindWorkEpoch, "", value)
	if err != nil {
		return "", time.Time{}, err
	}
	raw, err := m.encode(claims)
	return string(raw), time.Unix(claims.ExpireUnix, 0).UTC(), err
}

func (m *TokenManager) ParseWorkEpoch(ctx context.Context, raw string, spaceID, domainID string) (WorkEvidence, time.Time, error) {
	claims, err := m.validate(ctx, []byte(raw), tokenKindWorkEpoch, spaceID, domainID)
	if err != nil {
		return WorkEvidence{}, time.Time{}, err
	}
	return workEvidenceFromClaims(claims), time.Unix(claims.ExpireUnix, 0).UTC(), nil
}

func (m *TokenManager) IssueSourceSnapshotToken(ctx context.Context, workEpochID string, value WorkEvidence) ([]byte, time.Time, error) {
	if strings.TrimSpace(workEpochID) == "" {
		return nil, time.Time{}, ErrInvalidEvidence
	}
	claims, err := m.claims(ctx, tokenKindSourceSnapshot, workEpochID, value)
	if err != nil {
		return nil, time.Time{}, err
	}
	raw, err := m.encode(claims)
	return raw, time.Unix(claims.ExpireUnix, 0).UTC(), err
}

// ValidateSourceSnapshotToken implements embedding/service.SourceSnapshotTokenValidator.
func (m *TokenManager) ValidateSourceSnapshotToken(ctx context.Context, raw []byte, set embeddingmodel.Set) error {
	claims, err := m.validate(ctx, raw, tokenKindSourceSnapshot, set.SpaceID, set.DomainID)
	if err != nil {
		return err
	}
	if claims.WorkEpochID != string(set.WorkEpochID) || claims.Owner != set.Owner || claims.DefinitionVersionID != set.DefinitionVersionID || claims.EmbeddingTypeID != string(set.EmbeddingTypeID) || claims.EmbeddingTypeFingerprint != set.EmbeddingTypeFingerprint || claims.NextGeneration != set.Generation || !equalSources(claims.Sources, set.Sources) || claims.SourceFingerprint != hex.EncodeToString(set.SourceFingerprint) {
		return ErrInvalidEvidence
	}
	return nil
}

func (m *TokenManager) claims(ctx context.Context, kind, workEpochID string, value WorkEvidence) (evidenceClaims, error) {
	if strings.TrimSpace(value.SpaceID) == "" || strings.TrimSpace(value.DomainID) == "" || value.NextGeneration == 0 || value.WorkRevision == 0 {
		return evidenceClaims{}, ErrInvalidEvidence
	}
	if err := value.Owner.Validate(); err != nil {
		return evidenceClaims{}, ErrInvalidEvidence
	}
	binding, err := m.security.CurrentDerivedSecurityBinding(ctx, value.SpaceID, value.DomainID)
	if err != nil {
		return evidenceClaims{}, err
	}
	if strings.TrimSpace(binding) == "" {
		return evidenceClaims{}, ErrInvalidEvidence
	}
	fingerprint, err := sourceFingerprint(value.Sources)
	if err != nil {
		return evidenceClaims{}, err
	}
	expireAt := m.timestamp().Add(m.ttl)
	return evidenceClaims{Version: tokenVersion, Kind: kind, SpaceID: value.SpaceID, DomainID: value.DomainID, WorkEpochID: workEpochID, Owner: value.Owner, DefinitionVersionID: value.DefinitionVersionID, EmbeddingTypeID: value.EmbeddingTypeID, EmbeddingTypeFingerprint: value.EmbeddingTypeFingerprint, GenerationMode: value.GenerationMode, Cardinality: value.Cardinality, Required: value.Required, Freshness: value.Freshness, Sources: cloneSources(value.Sources), SourceFingerprint: fingerprint, CurrentEmbeddingSetID: value.CurrentEmbeddingSetID, NextGeneration: value.NextGeneration, ExpectedCount: cloneUint64(value.ExpectedCount), WorkRevision: value.WorkRevision, CreateUnixNano: value.CreateTime.UTC().UnixNano(), UpdateUnixNano: value.UpdateTime.UTC().UnixNano(), SecurityBindingSHA256: bindingDigest(binding), ExpireUnix: expireAt.Unix()}, nil
}

func (m *TokenManager) validate(ctx context.Context, raw []byte, kind, spaceID, domainID string) (evidenceClaims, error) {
	var claims evidenceClaims
	if len(raw) == 0 || m.decode(raw, &claims) != nil || claims.Version != tokenVersion || claims.Kind != kind || claims.SpaceID != strings.TrimSpace(spaceID) || claims.DomainID != strings.TrimSpace(domainID) || claims.ExpireUnix <= m.timestamp().Unix() {
		return evidenceClaims{}, ErrInvalidEvidence
	}
	binding, err := m.security.CurrentDerivedSecurityBinding(ctx, claims.SpaceID, claims.DomainID)
	if err != nil {
		return evidenceClaims{}, err
	}
	if subtle.ConstantTimeCompare([]byte(claims.SecurityBindingSHA256), []byte(bindingDigest(binding))) != 1 {
		return evidenceClaims{}, ErrInvalidEvidence
	}
	fingerprint, err := sourceFingerprint(claims.Sources)
	if err != nil || subtle.ConstantTimeCompare([]byte(fingerprint), []byte(claims.SourceFingerprint)) != 1 {
		return evidenceClaims{}, ErrInvalidEvidence
	}
	return claims, nil
}

func (m *TokenManager) encode(value evidenceClaims) ([]byte, error) {
	return m.encodeValue(value)
}

func (m *TokenManager) encodeValue(value any) ([]byte, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, m.key)
	_, _ = mac.Write(payload)
	return []byte(base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))), nil
}

func (m *TokenManager) decode(raw []byte, target *evidenceClaims) error {
	return m.decodeValue(raw, target)
}

func (m *TokenManager) decodeValue(raw []byte, target any) error {
	parts := strings.Split(string(raw), ".")
	if len(parts) != 2 {
		return ErrInvalidEvidence
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return ErrInvalidEvidence
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || len(signature) != sha256.Size {
		return ErrInvalidEvidence
	}
	mac := hmac.New(sha256.New, m.key)
	_, _ = mac.Write(payload)
	if subtle.ConstantTimeCompare(signature, mac.Sum(nil)) != 1 || json.Unmarshal(payload, target) != nil {
		return ErrInvalidEvidence
	}
	return nil
}

func workEvidenceFromClaims(value evidenceClaims) WorkEvidence {
	return WorkEvidence{SpaceID: value.SpaceID, DomainID: value.DomainID, Owner: value.Owner, DefinitionVersionID: value.DefinitionVersionID, EmbeddingTypeID: value.EmbeddingTypeID, EmbeddingTypeFingerprint: value.EmbeddingTypeFingerprint, GenerationMode: value.GenerationMode, Cardinality: value.Cardinality, Required: value.Required, Freshness: value.Freshness, Sources: cloneSources(value.Sources), CurrentEmbeddingSetID: value.CurrentEmbeddingSetID, NextGeneration: value.NextGeneration, ExpectedCount: cloneUint64(value.ExpectedCount), WorkRevision: value.WorkRevision, CreateTime: time.Unix(0, value.CreateUnixNano).UTC(), UpdateTime: time.Unix(0, value.UpdateUnixNano).UTC()}
}

func sourceFingerprint(values []derivedmodel.SourceSnapshot) (string, error) {
	ordered := cloneSources(values)
	for index := range ordered {
		if err := ordered[index].Ref.Validate(); err != nil || ordered[index].Revision.Validate() != nil {
			return "", ErrInvalidEvidence
		}
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Ref.Key() < ordered[j].Ref.Key() })
	payload, err := json.Marshal(struct {
		Version int                           `json:"version"`
		Sources []derivedmodel.SourceSnapshot `json:"sources"`
	}{Version: 1, Sources: ordered})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

func bindingDigest(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func cloneSources(values []derivedmodel.SourceSnapshot) []derivedmodel.SourceSnapshot {
	out := append([]derivedmodel.SourceSnapshot(nil), values...)
	for index := range out {
		out[index].Fingerprint = append([]byte(nil), out[index].Fingerprint...)
	}
	return out
}

func equalSources(left, right []derivedmodel.SourceSnapshot) bool {
	if len(left) != len(right) {
		return false
	}
	leftPayload, _ := json.Marshal(left)
	rightPayload, _ := json.Marshal(right)
	return subtle.ConstantTimeCompare(leftPayload, rightPayload) == 1
}

func cloneUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

func (m *TokenManager) timestamp() time.Time {
	if m.now == nil {
		return time.Now().UTC()
	}
	return m.now().UTC()
}
