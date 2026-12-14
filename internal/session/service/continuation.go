package service

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/fsperm"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

const (
	continuationStateVersion                 = 1
	continuationTokenVersion                 = 1
	defaultContinuationLease                 = 2 * time.Minute
	maximumContinuationLease                 = 10 * time.Minute
	maximumContinuationMetadataBytesPerState = 64 << 10
)

type ContinuationConfig struct {
	MaximumStates        int
	MaximumStateBytes    uint64
	MaximumRetainedBytes uint64
}

func DefaultContinuationConfig() ContinuationConfig {
	return ContinuationConfig{MaximumStates: 4096, MaximumStateBytes: 16 << 20, MaximumRetainedBytes: 128 << 20}
}

func (c ContinuationConfig) validate() error {
	if c.MaximumStates <= 0 || c.MaximumStates > 1_000_000 {
		return errors.New("continuation maximum states must be between 1 and 1000000")
	}
	if c.MaximumStateBytes == 0 || c.MaximumStateBytes > 512<<20 {
		return errors.New("continuation maximum state bytes must be between 1 and 512 MiB")
	}
	if c.MaximumRetainedBytes < c.MaximumStateBytes || c.MaximumRetainedBytes > 2<<30 {
		return errors.New("continuation retained bytes must cover one state and not exceed 2 GiB")
	}
	return nil
}

type persistedContinuation struct {
	ID            string                           `json:"id"`
	Binding       sessionmodel.ContinuationBinding `json:"binding"`
	BindingDigest string                           `json:"binding_digest"`
	Kind          string                           `json:"kind"`
	PayloadDigest string                           `json:"payload_digest"`
	PayloadSize   uint64                           `json:"payload_size"`
	Ciphertext    []byte                           `json:"ciphertext"`
	CreateTime    time.Time                        `json:"create_time"`
	ExpireTime    time.Time                        `json:"expire_time"`
}

type continuationStateFile struct {
	Version uint32                  `json:"version"`
	States  []persistedContinuation `json:"states"`
}

type continuationTokenPayload struct {
	Version       uint32 `json:"version"`
	ID            string `json:"id"`
	BindingDigest string `json:"binding_digest"`
	Position      uint64 `json:"position,omitempty"`
}

type continuationAAD struct {
	Version       uint32                           `json:"version"`
	ID            string                           `json:"id"`
	Binding       sessionmodel.ContinuationBinding `json:"binding"`
	BindingDigest string                           `json:"binding_digest"`
	Kind          string                           `json:"kind"`
	PayloadSize   uint64                           `json:"payload_size"`
	CreateTime    time.Time                        `json:"create_time"`
	ExpireTime    time.Time                        `json:"expire_time"`
}

func (m *Module) WithContinuationKey(key []byte) *Module {
	if m == nil {
		return m
	}
	m.continuationMu.Lock()
	m.continuationKey = append([]byte(nil), key...)
	m.continuationMu.Unlock()
	return m
}

func (m *Module) WithContinuationConfig(cfg ContinuationConfig) *Module {
	if m == nil {
		return m
	}
	m.continuationMu.Lock()
	m.continuationCfg = cfg
	m.continuationMu.Unlock()
	return m
}

func newEphemeralContinuationKey() []byte {
	key := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, key); err == nil {
		return key
	}
	digest := sha256.Sum256([]byte(uuid.NewString()))
	return digest[:]
}

func (m *Module) initContinuationStore(ctx context.Context, dataDir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.continuationMu.Lock()
	defer m.continuationMu.Unlock()
	if len(m.continuationKey) < 32 {
		return errors.New("retained continuation key must contain at least 32 bytes")
	}
	if m.continuationCfg == (ContinuationConfig{}) {
		m.continuationCfg = DefaultContinuationConfig()
	}
	if err := m.continuationCfg.validate(); err != nil {
		return err
	}
	if m.continuationNow == nil {
		m.continuationNow = time.Now
	}
	if m.continuations == nil {
		m.continuations = map[string]persistedContinuation{}
	}
	m.continuationPath = filepath.Join(dataDir, "meta", "session", "retrieval-continuations.json")
	loaded, err := loadContinuationState(ctx, m.continuationPath, m.continuationKey, m.continuationCfg)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		if quarantineErr := quarantineContinuationState(m.continuationPath); quarantineErr != nil {
			return errors.Join(err, quarantineErr)
		}
		m.continuations = map[string]persistedContinuation{}
		return nil
	}
	m.continuations = loaded
	return nil
}

func (m *Module) RetainContinuation(ctx context.Context, input sessionmodel.RetainContinuationInput) (sessionmodel.RetainedContinuation, sessionmodel.ContinuationToken, error) {
	if err := ctx.Err(); err != nil {
		return sessionmodel.RetainedContinuation{}, sessionmodel.ContinuationToken{}, err
	}
	m.continuationMu.Lock()
	defer m.continuationMu.Unlock()
	if err := m.continuationCfg.validate(); err != nil || len(m.continuationKey) < 32 || m.continuationPath == "" {
		return sessionmodel.RetainedContinuation{}, sessionmodel.ContinuationToken{}, errors.Join(ErrContinuationInvalid, err)
	}
	now := m.continuationNow().UTC()
	input.Binding = normalizeContinuationBinding(input.Binding)
	if err := validateContinuationBinding(input.Binding, now); err != nil {
		return sessionmodel.RetainedContinuation{}, sessionmodel.ContinuationToken{}, err
	}
	input.Kind = strings.TrimSpace(input.Kind)
	if input.Kind == "" || len(input.Kind) > 128 || !boundedPrintable(input.Kind) || len(input.Payload) == 0 {
		return sessionmodel.RetainedContinuation{}, sessionmodel.ContinuationToken{}, ErrContinuationInvalid
	}
	if uint64(len(input.Payload)) > m.continuationCfg.MaximumStateBytes {
		return sessionmodel.RetainedContinuation{}, sessionmodel.ContinuationToken{}, ErrContinuationCapacity
	}
	expireTime, err := continuationExpireTime(now, input)
	if err != nil {
		return sessionmodel.RetainedContinuation{}, sessionmodel.ContinuationToken{}, err
	}
	id := strings.TrimSpace(input.ID)
	if id == "" {
		id = uuid.NewString()
	} else if _, err := uuid.Parse(id); err != nil {
		return sessionmodel.RetainedContinuation{}, sessionmodel.ContinuationToken{}, ErrContinuationInvalid
	}
	bindingDigest := continuationBindingDigest(m.continuationKey, input.Binding)
	payloadDigestBytes := sha256.Sum256(input.Payload)
	payloadDigest := hex.EncodeToString(payloadDigestBytes[:])
	if existing, ok := m.continuations[id]; ok {
		if existing.BindingDigest != bindingDigest || existing.Kind != input.Kind || existing.PayloadDigest != payloadDigest || existing.PayloadSize != uint64(len(input.Payload)) || !existing.ExpireTime.Equal(expireTime) || !sameContinuationBinding(existing.Binding, input.Binding) {
			return sessionmodel.RetainedContinuation{}, sessionmodel.ContinuationToken{}, ErrContinuationConflict
		}
		state, err := m.openPersistedContinuation(existing, input.Binding, now)
		if err != nil {
			return sessionmodel.RetainedContinuation{}, sessionmodel.ContinuationToken{}, err
		}
		state.Position = input.Position
		token, err := m.continuationToken(existing, input.Position)
		return state, token, err
	}

	states := clonePersistedContinuations(m.continuations)
	removeExpiredContinuations(states, now)
	if len(states) >= m.continuationCfg.MaximumStates || retainedContinuationBytes(states)+uint64(len(input.Payload)) > m.continuationCfg.MaximumRetainedBytes {
		return sessionmodel.RetainedContinuation{}, sessionmodel.ContinuationToken{}, ErrContinuationCapacity
	}
	item := persistedContinuation{ID: id, Binding: input.Binding, BindingDigest: bindingDigest, Kind: input.Kind, PayloadDigest: payloadDigest, PayloadSize: uint64(len(input.Payload)), CreateTime: now, ExpireTime: expireTime}
	item.Ciphertext, err = encryptContinuationPayload(m.continuationKey, item, input.Payload)
	if err != nil {
		return sessionmodel.RetainedContinuation{}, sessionmodel.ContinuationToken{}, err
	}
	states[id] = item
	if err := persistContinuationState(ctx, m.continuationPath, states); err != nil {
		return sessionmodel.RetainedContinuation{}, sessionmodel.ContinuationToken{}, err
	}
	m.continuations = states
	state := retainedContinuation(item, input.Payload)
	state.Position = input.Position
	token, err := m.continuationToken(item, input.Position)
	return state, token, err
}

func (m *Module) IssueContinuationToken(ctx context.Context, id string, binding sessionmodel.ContinuationBinding, position uint64) (sessionmodel.ContinuationToken, error) {
	if err := ctx.Err(); err != nil {
		return sessionmodel.ContinuationToken{}, err
	}
	m.continuationMu.Lock()
	defer m.continuationMu.Unlock()
	item, ok := m.continuations[strings.TrimSpace(id)]
	if !ok {
		return sessionmodel.ContinuationToken{}, ErrContinuationExpired
	}
	binding = normalizeContinuationBinding(binding)
	if err := validatePersistedContinuationAccess(item, binding, m.continuationNow().UTC()); err != nil {
		return sessionmodel.ContinuationToken{}, err
	}
	return m.continuationToken(item, position)
}

// InspectContinuation authenticates a token and returns only retained binding
// metadata. Callers must re-authorize that binding before opening the payload.
func (m *Module) InspectContinuation(ctx context.Context, token []byte) (sessionmodel.RetainedContinuation, error) {
	if err := ctx.Err(); err != nil {
		return sessionmodel.RetainedContinuation{}, err
	}
	m.continuationMu.Lock()
	defer m.continuationMu.Unlock()
	payload, err := verifyContinuationToken(m.continuationKey, token)
	if err != nil {
		return sessionmodel.RetainedContinuation{}, err
	}
	item, ok := m.continuations[payload.ID]
	if !ok || item.BindingDigest != payload.BindingDigest {
		return sessionmodel.RetainedContinuation{}, ErrContinuationExpired
	}
	now := m.continuationNow().UTC()
	if !now.Before(item.Binding.SnapshotExpireTime) {
		return sessionmodel.RetainedContinuation{}, ErrContinuationSnapshotExpired
	}
	if !now.Before(item.ExpireTime) {
		return sessionmodel.RetainedContinuation{}, ErrContinuationExpired
	}
	return sessionmodel.RetainedContinuation{ID: item.ID, Binding: item.Binding, Kind: item.Kind, PayloadSize: item.PayloadSize, Position: payload.Position, CreateTime: item.CreateTime, ExpireTime: item.ExpireTime}, nil
}

func (m *Module) OpenContinuation(ctx context.Context, token []byte, binding sessionmodel.ContinuationBinding) (sessionmodel.RetainedContinuation, error) {
	if err := ctx.Err(); err != nil {
		return sessionmodel.RetainedContinuation{}, err
	}
	m.continuationMu.Lock()
	defer m.continuationMu.Unlock()
	payload, err := verifyContinuationToken(m.continuationKey, token)
	if err != nil {
		return sessionmodel.RetainedContinuation{}, err
	}
	binding = normalizeContinuationBinding(binding)
	if subtle.ConstantTimeCompare([]byte(payload.BindingDigest), []byte(continuationBindingDigest(m.continuationKey, binding))) != 1 {
		return sessionmodel.RetainedContinuation{}, ErrContinuationBindingChanged
	}
	item, ok := m.continuations[payload.ID]
	if !ok || item.BindingDigest != payload.BindingDigest {
		return sessionmodel.RetainedContinuation{}, ErrContinuationExpired
	}
	state, err := m.openPersistedContinuation(item, binding, m.continuationNow().UTC())
	state.Position = payload.Position
	return state, err
}

func (m *Module) GetContinuation(ctx context.Context, id string, binding sessionmodel.ContinuationBinding) (sessionmodel.RetainedContinuation, error) {
	if err := ctx.Err(); err != nil {
		return sessionmodel.RetainedContinuation{}, err
	}
	m.continuationMu.Lock()
	defer m.continuationMu.Unlock()
	item, ok := m.continuations[strings.TrimSpace(id)]
	if !ok {
		return sessionmodel.RetainedContinuation{}, ErrContinuationExpired
	}
	return m.openPersistedContinuation(item, normalizeContinuationBinding(binding), m.continuationNow().UTC())
}

func (m *Module) DeleteContinuation(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.continuationMu.Lock()
	defer m.continuationMu.Unlock()
	id = strings.TrimSpace(id)
	if _, ok := m.continuations[id]; !ok {
		return nil
	}
	states := clonePersistedContinuations(m.continuations)
	delete(states, id)
	if err := persistContinuationState(ctx, m.continuationPath, states); err != nil {
		return err
	}
	m.continuations = states
	return nil
}

func (m *Module) openPersistedContinuation(item persistedContinuation, binding sessionmodel.ContinuationBinding, now time.Time) (sessionmodel.RetainedContinuation, error) {
	if err := validatePersistedContinuationAccess(item, binding, now); err != nil {
		return sessionmodel.RetainedContinuation{}, err
	}
	plaintext, err := decryptContinuationPayload(m.continuationKey, item)
	if err != nil {
		return sessionmodel.RetainedContinuation{}, errors.Join(ErrContinuationInvalid, err)
	}
	digest := sha256.Sum256(plaintext)
	if hex.EncodeToString(digest[:]) != item.PayloadDigest || uint64(len(plaintext)) != item.PayloadSize {
		return sessionmodel.RetainedContinuation{}, ErrContinuationInvalid
	}
	return retainedContinuation(item, plaintext), nil
}

func validatePersistedContinuationAccess(item persistedContinuation, binding sessionmodel.ContinuationBinding, now time.Time) error {
	if !sameContinuationIdentity(item.Binding, binding) {
		return ErrContinuationNotFound
	}
	if !sameContinuationBinding(item.Binding, binding) {
		return ErrContinuationBindingChanged
	}
	if !now.Before(item.Binding.SnapshotExpireTime) {
		return ErrContinuationSnapshotExpired
	}
	if !now.Before(item.ExpireTime) {
		return ErrContinuationExpired
	}
	return nil
}

func continuationExpireTime(now time.Time, input sessionmodel.RetainContinuationInput) (time.Time, error) {
	if !input.ExpireTime.IsZero() {
		expires := input.ExpireTime.UTC()
		if !now.Before(expires) || expires.After(now.Add(maximumContinuationLease)) || expires.After(input.Binding.SnapshotExpireTime) {
			return time.Time{}, ErrContinuationInvalid
		}
		return expires, nil
	}
	lease := input.Lease
	if lease == 0 {
		lease = defaultContinuationLease
	}
	if lease < 0 || lease > maximumContinuationLease {
		return time.Time{}, ErrContinuationInvalid
	}
	expires := now.Add(lease)
	if input.Binding.SnapshotExpireTime.Before(expires) {
		expires = input.Binding.SnapshotExpireTime
	}
	if !now.Before(expires) {
		return time.Time{}, ErrContinuationSnapshotExpired
	}
	return expires, nil
}

func validateContinuationBinding(binding sessionmodel.ContinuationBinding, now time.Time) error {
	if strings.TrimSpace(binding.PrincipalID) == "" || strings.TrimSpace(binding.SpaceID) == "" || strings.TrimSpace(binding.DomainID) == "" || binding.DataRevision == 0 || strings.TrimSpace(binding.AuthorizationRevision) == "" || strings.TrimSpace(binding.SecurityPopulationID) == "" || strings.TrimSpace(binding.SecurityPopulationVersionID) == "" || strings.TrimSpace(binding.MembershipPolicyFingerprint) == "" || strings.TrimSpace(binding.SecurityClass) == "" || binding.SnapshotExpireTime.IsZero() {
		return ErrContinuationInvalid
	}
	for _, value := range []string{binding.PrincipalID, binding.AuthSessionID, binding.SpaceID, binding.DomainID, binding.AuthorizationRevision, binding.SecurityPopulationID, binding.SecurityPopulationVersionID, binding.MembershipPolicyFingerprint, binding.SecurityClass, binding.RequestDigest, binding.IndexVersionID, binding.AccessPathID, binding.RankingDigest, binding.PlanDigest} {
		if len(value) > 1024 {
			return ErrContinuationInvalid
		}
	}
	evidence := []string{binding.RequestDigest, binding.IndexVersionID, binding.AccessPathID, binding.RankingDigest, binding.PlanDigest}
	present := 0
	for _, value := range evidence {
		if value != "" {
			present++
		}
	}
	if present != 0 && present != len(evidence) {
		return ErrContinuationInvalid
	}
	if present != 0 {
		for _, digest := range []string{binding.RequestDigest, binding.RankingDigest, binding.PlanDigest} {
			decoded, err := hex.DecodeString(digest)
			if err != nil || len(decoded) != sha256.Size {
				return ErrContinuationInvalid
			}
		}
	}
	if !now.Before(binding.SnapshotExpireTime) {
		return ErrContinuationSnapshotExpired
	}
	if binding.SnapshotExpireTime.After(now.Add(maximumContinuationLease)) {
		return ErrContinuationInvalid
	}
	return nil
}

func normalizeContinuationBinding(binding sessionmodel.ContinuationBinding) sessionmodel.ContinuationBinding {
	binding.PrincipalID = strings.TrimSpace(binding.PrincipalID)
	binding.AuthSessionID = strings.TrimSpace(binding.AuthSessionID)
	binding.SpaceID = strings.TrimSpace(binding.SpaceID)
	binding.DomainID = strings.TrimSpace(binding.DomainID)
	binding.AuthorizationRevision = strings.TrimSpace(binding.AuthorizationRevision)
	binding.SecurityPopulationID = strings.TrimSpace(binding.SecurityPopulationID)
	binding.SecurityPopulationVersionID = strings.TrimSpace(binding.SecurityPopulationVersionID)
	binding.MembershipPolicyFingerprint = strings.TrimSpace(binding.MembershipPolicyFingerprint)
	binding.SecurityClass = strings.TrimSpace(binding.SecurityClass)
	binding.RequestDigest = strings.ToLower(strings.TrimSpace(binding.RequestDigest))
	binding.IndexVersionID = strings.TrimSpace(binding.IndexVersionID)
	binding.AccessPathID = strings.TrimSpace(binding.AccessPathID)
	binding.RankingDigest = strings.ToLower(strings.TrimSpace(binding.RankingDigest))
	binding.PlanDigest = strings.ToLower(strings.TrimSpace(binding.PlanDigest))
	binding.SnapshotExpireTime = binding.SnapshotExpireTime.UTC()
	return binding
}

func sameContinuationIdentity(left, right sessionmodel.ContinuationBinding) bool {
	return left.PrincipalID == right.PrincipalID && left.AuthSessionID == right.AuthSessionID && left.SpaceID == right.SpaceID && left.DomainID == right.DomainID
}

func sameContinuationBinding(left, right sessionmodel.ContinuationBinding) bool {
	return sameContinuationIdentity(left, right) && left.DataRevision == right.DataRevision && left.AuthorizationRevision == right.AuthorizationRevision && left.SecurityPopulationID == right.SecurityPopulationID && left.SecurityPopulationVersionID == right.SecurityPopulationVersionID && left.MembershipPolicyFingerprint == right.MembershipPolicyFingerprint && left.SecurityClass == right.SecurityClass && left.RequestDigest == right.RequestDigest && left.IndexVersionID == right.IndexVersionID && left.AccessPathID == right.AccessPathID && left.RankingDigest == right.RankingDigest && left.PlanDigest == right.PlanDigest && left.SnapshotExpireTime.Equal(right.SnapshotExpireTime)
}

func continuationBindingDigest(key []byte, binding sessionmodel.ContinuationBinding) string {
	raw, _ := json.Marshal(normalizeContinuationBinding(binding))
	mac := hmac.New(sha256.New, deriveContinuationKey(key, "binding"))
	_, _ = mac.Write(raw)
	return hex.EncodeToString(mac.Sum(nil))
}

func (m *Module) continuationToken(item persistedContinuation, position uint64) (sessionmodel.ContinuationToken, error) {
	payload := continuationTokenPayload{Version: continuationTokenVersion, ID: item.ID, BindingDigest: item.BindingDigest, Position: position}
	raw, err := json.Marshal(payload)
	if err != nil {
		return sessionmodel.ContinuationToken{}, err
	}
	payloadText := base64.RawURLEncoding.EncodeToString(raw)
	mac := hmac.New(sha256.New, deriveContinuationKey(m.continuationKey, "token"))
	_, _ = mac.Write([]byte(payloadText))
	signature := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return sessionmodel.ContinuationToken{Token: []byte(payloadText + "." + signature), ExpireTime: item.ExpireTime}, nil
}

func verifyContinuationToken(key, token []byte) (continuationTokenPayload, error) {
	parts := strings.Split(string(token), ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" || len(parts[0]) > 4096 || len(parts[1]) > 4096 {
		return continuationTokenPayload{}, ErrContinuationInvalid
	}
	provided, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return continuationTokenPayload{}, ErrContinuationInvalid
	}
	mac := hmac.New(sha256.New, deriveContinuationKey(key, "token"))
	_, _ = mac.Write([]byte(parts[0]))
	if !hmac.Equal(provided, mac.Sum(nil)) {
		return continuationTokenPayload{}, ErrContinuationInvalid
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return continuationTokenPayload{}, ErrContinuationInvalid
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var payload continuationTokenPayload
	if err := decoder.Decode(&payload); err != nil || decoder.Decode(&struct{}{}) != io.EOF || payload.Version != continuationTokenVersion || payload.BindingDigest == "" {
		return continuationTokenPayload{}, ErrContinuationInvalid
	}
	if _, err := uuid.Parse(payload.ID); err != nil {
		return continuationTokenPayload{}, ErrContinuationInvalid
	}
	return payload, nil
}

func encryptContinuationPayload(key []byte, item persistedContinuation, plaintext []byte) ([]byte, error) {
	block, err := aes.NewCipher(deriveContinuationKey(key, "payload"))
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	aad, err := continuationAADBytes(item)
	if err != nil {
		return nil, err
	}
	return append(nonce, gcm.Seal(nil, nonce, plaintext, aad)...), nil
}

func decryptContinuationPayload(key []byte, item persistedContinuation) ([]byte, error) {
	block, err := aes.NewCipher(deriveContinuationKey(key, "payload"))
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if len(item.Ciphertext) < gcm.NonceSize()+gcm.Overhead() {
		return nil, ErrContinuationInvalid
	}
	aad, err := continuationAADBytes(item)
	if err != nil {
		return nil, err
	}
	return gcm.Open(nil, item.Ciphertext[:gcm.NonceSize()], item.Ciphertext[gcm.NonceSize():], aad)
}

func continuationAADBytes(item persistedContinuation) ([]byte, error) {
	return json.Marshal(continuationAAD{Version: continuationStateVersion, ID: item.ID, Binding: item.Binding, BindingDigest: item.BindingDigest, Kind: item.Kind, PayloadSize: item.PayloadSize, CreateTime: item.CreateTime, ExpireTime: item.ExpireTime})
}

func deriveContinuationKey(key []byte, purpose string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte("mycel-retrieval-continuation-v1\x00" + purpose))
	return mac.Sum(nil)
}

func retainedContinuation(item persistedContinuation, payload []byte) sessionmodel.RetainedContinuation {
	return sessionmodel.RetainedContinuation{ID: item.ID, Binding: item.Binding, Kind: item.Kind, Payload: append([]byte(nil), payload...), PayloadSize: item.PayloadSize, CreateTime: item.CreateTime, ExpireTime: item.ExpireTime}
}

func clonePersistedContinuations(values map[string]persistedContinuation) map[string]persistedContinuation {
	out := make(map[string]persistedContinuation, len(values))
	for id, value := range values {
		value.Ciphertext = append([]byte(nil), value.Ciphertext...)
		out[id] = value
	}
	return out
}

func removeExpiredContinuations(values map[string]persistedContinuation, now time.Time) {
	for id, value := range values {
		if !now.Before(value.ExpireTime) || !now.Before(value.Binding.SnapshotExpireTime) {
			delete(values, id)
		}
	}
}

func retainedContinuationBytes(values map[string]persistedContinuation) uint64 {
	var total uint64
	for _, value := range values {
		if value.PayloadSize > ^uint64(0)-total {
			return ^uint64(0)
		}
		total += value.PayloadSize
	}
	return total
}

func persistContinuationState(ctx context.Context, path string, values map[string]persistedContinuation) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	items := make([]persistedContinuation, 0, len(values))
	for _, value := range values {
		items = append(items, value)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	raw, err := json.Marshal(continuationStateFile{Version: continuationStateVersion, States: items})
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), fsperm.PrivateDir); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".retrieval-continuations-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if err := tmp.Chmod(fsperm.PrivateFile); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err == nil {
		err = dir.Sync()
		_ = dir.Close()
	}
	return err
}

func loadContinuationState(ctx context.Context, path string, key []byte, cfg ContinuationConfig) (map[string]persistedContinuation, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]persistedContinuation{}, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	maximumFileBytes, err := maximumContinuationStateFileBytes(cfg)
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(file, maximumFileBytes))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) >= maximumFileBytes {
		return nil, errors.New("retained continuation state file exceeds configured bounds")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var stored continuationStateFile
	if err := decoder.Decode(&stored); err != nil || decoder.Decode(&struct{}{}) != io.EOF || stored.Version != continuationStateVersion || len(stored.States) > cfg.MaximumStates {
		return nil, errors.New("retained continuation state file is invalid")
	}
	values := make(map[string]persistedContinuation, len(stored.States))
	for _, item := range stored.States {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, err := uuid.Parse(item.ID); err != nil || item.ID == "" || item.BindingDigest == "" || item.Kind == "" || item.PayloadDigest == "" || item.PayloadSize == 0 || item.PayloadSize > cfg.MaximumStateBytes || item.CreateTime.IsZero() || item.ExpireTime.IsZero() || !item.CreateTime.Before(item.ExpireTime) || validateContinuationBinding(item.Binding, item.CreateTime) != nil || continuationBindingDigest(key, item.Binding) != item.BindingDigest {
			return nil, errors.New("retained continuation state entry is invalid")
		}
		plaintext, err := decryptContinuationPayload(key, item)
		if err != nil || uint64(len(plaintext)) != item.PayloadSize {
			return nil, errors.New("retained continuation state entry failed authentication")
		}
		digest := sha256.Sum256(plaintext)
		if hex.EncodeToString(digest[:]) != item.PayloadDigest {
			return nil, errors.New("retained continuation state entry digest is invalid")
		}
		if _, duplicate := values[item.ID]; duplicate {
			return nil, errors.New("retained continuation state contains duplicate identities")
		}
		values[item.ID] = item
	}
	if retainedContinuationBytes(values) > cfg.MaximumRetainedBytes {
		return nil, errors.New("retained continuation state exceeds configured memory")
	}
	return values, nil
}

func maximumContinuationStateFileBytes(cfg ContinuationConfig) (int64, error) {
	states := uint64(cfg.MaximumStates)
	ciphertextOverhead, ok := checkedContinuationBoundMultiply(states, 32)
	if !ok {
		return 0, errors.New("retained continuation state file bound overflows")
	}
	ciphertextBytes, ok := checkedContinuationBoundAdd(cfg.MaximumRetainedBytes, ciphertextOverhead)
	if !ok {
		return 0, errors.New("retained continuation state file bound overflows")
	}
	encodedCiphertextBytes, ok := checkedContinuationBoundMultiply(ciphertextBytes, 2)
	if !ok {
		return 0, errors.New("retained continuation state file bound overflows")
	}
	metadataBytes, ok := checkedContinuationBoundMultiply(states, maximumContinuationMetadataBytesPerState)
	if !ok {
		return 0, errors.New("retained continuation state file bound overflows")
	}
	maximum, ok := checkedContinuationBoundAdd(encodedCiphertextBytes, metadataBytes)
	if !ok {
		return 0, errors.New("retained continuation state file bound overflows")
	}
	maximum, ok = checkedContinuationBoundAdd(maximum, 4097)
	if !ok || maximum > uint64(1<<63-1) {
		return 0, errors.New("retained continuation state file bound overflows")
	}
	return int64(maximum), nil
}

func checkedContinuationBoundAdd(left, right uint64) (uint64, bool) {
	if right > ^uint64(0)-left {
		return 0, false
	}
	return left + right, true
}

func checkedContinuationBoundMultiply(left, right uint64) (uint64, bool) {
	if left != 0 && right > ^uint64(0)/left {
		return 0, false
	}
	return left * right, true
}

func boundedPrintable(value string) bool {
	for _, r := range value {
		if r < 0x20 || r > 0x7e {
			return false
		}
	}
	return true
}

func quarantineContinuationState(path string) error {
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	quarantine := fmt.Sprintf("%s.corrupt-%d", path, time.Now().UTC().UnixNano())
	return os.Rename(path, quarantine)
}
