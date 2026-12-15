package service

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

func continuationTestBinding(now time.Time) sessionmodel.ContinuationBinding {
	return sessionmodel.ContinuationBinding{
		PrincipalID: "principal-1", AuthSessionID: "auth-session-1", SpaceID: uuid.NewString(), DomainID: uuid.NewString(), DataRevision: 17,
		AuthorizationRevision: "opaque-auth-1", SecurityPopulationID: uuid.NewString(), SecurityPopulationVersionID: uuid.NewString(),
		MembershipPolicyFingerprint: "population-fingerprint", SecurityClass: "HOMOGENEOUS",
		RequestDigest: strings.Repeat("1", 64), IndexVersionID: uuid.NewString(), AccessPathID: "lexical-native-exact", RankingDigest: strings.Repeat("2", 64), PlanDigest: strings.Repeat("3", 64),
		SnapshotExpireTime: now.Add(10 * time.Minute),
	}
}

func newContinuationTestModule(t *testing.T, dir string, key []byte, now *time.Time, cfg ContinuationConfig) *Module {
	t.Helper()
	module := NewModule().WithContinuationKey(key)
	if cfg != (ContinuationConfig{}) {
		module.WithContinuationConfig(cfg)
	}
	module.continuationNow = func() time.Time { return *now }
	if result := module.Init(context.Background(), testHost{dataDir: dir, logger: slog.Default()}); !result.OK {
		t.Fatalf("session init failed: %v", result.Error)
	}
	return module
}

func TestRetainedContinuationIsOpaqueBoundAndDoesNotExtendLease(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	dir := t.TempDir()
	key := bytes.Repeat([]byte{0x41}, 32)
	module := newContinuationTestModule(t, dir, key, &now, ContinuationConfig{})
	binding := continuationTestBinding(now)
	payload := []byte("private query text and raw vector bytes \x00\x00\x80\x3f")

	state, token, err := module.RetainContinuation(context.Background(), sessionmodel.RetainContinuationInput{Binding: binding, Kind: "TEST_QUERY_VECTOR", Payload: payload})
	if err != nil {
		t.Fatalf("RetainContinuation() error = %v", err)
	}
	if got, want := token.ExpireTime, now.Add(defaultContinuationLease); !got.Equal(want) {
		t.Fatalf("expire time = %v, want %v", got, want)
	}
	if bytes.Contains(token.Token, []byte("private query")) || bytes.Contains(token.Token, payload) {
		t.Fatal("token exposes retained payload")
	}
	stored, err := os.ReadFile(filepath.Join(dir, "meta", "session", "retrieval-continuations.json"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(stored, payload) || bytes.Contains(stored, []byte("private query")) {
		t.Fatal("retained continuation file exposes plaintext payload")
	}

	now = now.Add(time.Minute)
	opened, err := module.OpenContinuation(context.Background(), token.Token, binding)
	if err != nil {
		t.Fatalf("OpenContinuation() error = %v", err)
	}
	if opened.ID != state.ID || !bytes.Equal(opened.Payload, payload) || !opened.ExpireTime.Equal(token.ExpireTime) {
		t.Fatalf("opened continuation id_match=%v payload_bytes=%d expiry_match=%v", opened.ID == state.ID, len(opened.Payload), opened.ExpireTime.Equal(token.ExpireTime))
	}
	if !token.ExpireTime.Equal(state.ExpireTime) {
		t.Fatal("opening continuation changed the fixed lease")
	}

	changed := binding
	changed.AuthorizationRevision = "opaque-auth-2"
	if _, err := module.OpenContinuation(context.Background(), token.Token, changed); !errors.Is(err, ErrContinuationBindingChanged) {
		t.Fatalf("authorization-changed error = %v", err)
	}
	wrongPrincipal := binding
	wrongPrincipal.PrincipalID = "principal-2"
	if _, err := module.OpenContinuation(context.Background(), token.Token, wrongPrincipal); !errors.Is(err, ErrContinuationBindingChanged) {
		t.Fatalf("principal-changed error = %v", err)
	}
	changedPlan := binding
	changedPlan.PlanDigest = strings.Repeat("4", 64)
	if _, err := module.OpenContinuation(context.Background(), token.Token, changedPlan); !errors.Is(err, ErrContinuationBindingChanged) {
		t.Fatalf("plan-changed error = %v", err)
	}
}

func TestRetainedContinuationDistinguishesCursorAndSnapshotExpiry(t *testing.T) {
	start := time.Unix(1_800_100_000, 0).UTC()
	now := start
	module := newContinuationTestModule(t, t.TempDir(), bytes.Repeat([]byte{0x42}, 32), &now, ContinuationConfig{})

	cursorBinding := continuationTestBinding(start)
	_, cursorToken, err := module.RetainContinuation(context.Background(), sessionmodel.RetainContinuationInput{Binding: cursorBinding, Kind: "TEST", Payload: []byte("cursor"), Lease: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	now = start.Add(11 * time.Second)
	if _, err := module.OpenContinuation(context.Background(), cursorToken.Token, cursorBinding); !errors.Is(err, ErrContinuationExpired) {
		t.Fatalf("cursor expiry error = %v", err)
	}

	now = start
	snapshotBinding := continuationTestBinding(start)
	snapshotBinding.SnapshotExpireTime = start.Add(15 * time.Second)
	_, snapshotToken, err := module.RetainContinuation(context.Background(), sessionmodel.RetainContinuationInput{Binding: snapshotBinding, Kind: "TEST", Payload: []byte("snapshot")})
	if err != nil {
		t.Fatal(err)
	}
	if !snapshotToken.ExpireTime.Equal(snapshotBinding.SnapshotExpireTime) {
		t.Fatalf("snapshot-bounded expiry = %v, want %v", snapshotToken.ExpireTime, snapshotBinding.SnapshotExpireTime)
	}
	now = start.Add(16 * time.Second)
	if _, err := module.OpenContinuation(context.Background(), snapshotToken.Token, snapshotBinding); !errors.Is(err, ErrContinuationSnapshotExpired) {
		t.Fatalf("snapshot expiry error = %v", err)
	}
}

func TestRetainedContinuationSurvivesRestartWithPersistentKey(t *testing.T) {
	now := time.Unix(1_800_200_000, 0).UTC()
	dir := t.TempDir()
	key := bytes.Repeat([]byte{0x43}, 32)
	first := newContinuationTestModule(t, dir, key, &now, ContinuationConfig{})
	binding := continuationTestBinding(now)
	payload := []byte("restart-safe encrypted payload")
	_, token, err := first.RetainContinuation(context.Background(), sessionmodel.RetainContinuationInput{Binding: binding, Kind: "TEST_RESTART", Payload: payload})
	if err != nil {
		t.Fatal(err)
	}

	second := newContinuationTestModule(t, dir, key, &now, ContinuationConfig{})
	opened, err := second.OpenContinuation(context.Background(), token.Token, binding)
	if err != nil || !bytes.Equal(opened.Payload, payload) {
		t.Fatalf("restart open payload_bytes=%d err=%v", len(opened.Payload), err)
	}
}

func TestRetainedContinuationNearCapacitySurvivesRestart(t *testing.T) {
	now := time.Unix(1_800_225_000, 0).UTC()
	dir := t.TempDir()
	key := bytes.Repeat([]byte{0x46}, 32)
	cfg := ContinuationConfig{MaximumStates: 1, MaximumStateBytes: 64 << 10, MaximumRetainedBytes: 64 << 10}
	first := newContinuationTestModule(t, dir, key, &now, cfg)
	binding := continuationTestBinding(now)
	payload := bytes.Repeat([]byte{0x7a}, 64<<10)
	_, token, err := first.RetainContinuation(context.Background(), sessionmodel.RetainContinuationInput{Binding: binding, Kind: "TEST_NEAR_CAPACITY", Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	second := newContinuationTestModule(t, dir, key, &now, cfg)
	opened, err := second.OpenContinuation(context.Background(), token.Token, binding)
	if err != nil || !bytes.Equal(opened.Payload, payload) {
		t.Fatalf("near-capacity restart payload_bytes=%d err=%v", len(opened.Payload), err)
	}
}

func TestCorruptRetainedContinuationFileIsQuarantined(t *testing.T) {
	now := time.Unix(1_800_250_000, 0).UTC()
	dir := t.TempDir()
	path := filepath.Join(dir, "meta", "session", "retrieval-continuations.json")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("corrupt local cursor state"), 0o600); err != nil {
		t.Fatal(err)
	}
	module := newContinuationTestModule(t, dir, bytes.Repeat([]byte{0x45}, 32), &now, ContinuationConfig{})
	matches, err := filepath.Glob(path + ".corrupt-*")
	if err != nil || len(matches) != 1 {
		t.Fatalf("quarantined files=%d err=%v", len(matches), err)
	}
	binding := continuationTestBinding(now)
	if _, _, err := module.RetainContinuation(context.Background(), sessionmodel.RetainContinuationInput{Binding: binding, Kind: "TEST", Payload: []byte("new")}); err != nil {
		t.Fatalf("retain after quarantine error = %v", err)
	}
}

func TestContinuationStoreDoesNotHoldSessionMutexDuringPersistence(t *testing.T) {
	now := time.Unix(1_800_275_000, 0).UTC()
	module := newContinuationTestModule(t, t.TempDir(), bytes.Repeat([]byte{0x47}, 32), &now, ContinuationConfig{})
	binding := continuationTestBinding(now)
	module.mu.Lock()
	locked := true
	defer func() {
		if locked {
			module.mu.Unlock()
		}
	}()
	done := make(chan error, 1)
	go func() {
		_, _, err := module.RetainContinuation(context.Background(), sessionmodel.RetainContinuationInput{Binding: binding, Kind: "TEST_LOCK_ISOLATION", Payload: []byte("payload")})
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("continuation persistence blocked on the session mutex")
	}
	module.mu.Unlock()
	locked = false
}

func TestRetainedContinuationCapacityAndExactReplay(t *testing.T) {
	now := time.Unix(1_800_300_000, 0).UTC()
	cfg := ContinuationConfig{MaximumStates: 2, MaximumStateBytes: 4, MaximumRetainedBytes: 8}
	module := newContinuationTestModule(t, t.TempDir(), bytes.Repeat([]byte{0x44}, 32), &now, cfg)
	binding := continuationTestBinding(now)
	id := uuid.NewString()
	input := sessionmodel.RetainContinuationInput{ID: id, Binding: binding, Kind: "TEST", Payload: []byte("1234")}
	first, firstToken, err := module.RetainContinuation(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	replayed, replayToken, err := module.RetainContinuation(context.Background(), input)
	if err != nil || replayed.ID != first.ID || !bytes.Equal(replayToken.Token, firstToken.Token) {
		t.Fatalf("exact replay id_match=%v token_match=%v err=%v", replayed.ID == first.ID, bytes.Equal(replayToken.Token, firstToken.Token), err)
	}
	positionToken, err := module.IssueContinuationToken(context.Background(), first.ID, binding, 7)
	if err != nil || bytes.Equal(positionToken.Token, firstToken.Token) {
		t.Fatalf("position token changed=%v err=%v", !bytes.Equal(positionToken.Token, firstToken.Token), err)
	}
	positioned, err := module.OpenContinuation(context.Background(), positionToken.Token, binding)
	if err != nil || positioned.Position != 7 || !bytes.Equal(positioned.Payload, input.Payload) {
		t.Fatalf("positioned continuation position=%d payload_match=%v err=%v", positioned.Position, bytes.Equal(positioned.Payload, input.Payload), err)
	}
	conflict := input
	conflict.Payload = []byte("4321")
	if _, _, err := module.RetainContinuation(context.Background(), conflict); !errors.Is(err, ErrContinuationConflict) {
		t.Fatalf("conflicting replay error = %v", err)
	}
	if _, _, err := module.RetainContinuation(context.Background(), sessionmodel.RetainContinuationInput{Binding: binding, Kind: "TEST", Payload: []byte("5678")}); err != nil {
		t.Fatalf("second state error = %v", err)
	}
	if _, _, err := module.RetainContinuation(context.Background(), sessionmodel.RetainContinuationInput{Binding: binding, Kind: "TEST", Payload: []byte("abcd")}); !errors.Is(err, ErrContinuationCapacity) {
		t.Fatalf("capacity error = %v", err)
	}
}
