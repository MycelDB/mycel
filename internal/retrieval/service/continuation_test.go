package service

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	runtime "github.com/myceldb/mycel/internal/runtime"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	sessionservice "github.com/myceldb/mycel/internal/session/service"
)

type retrievalContinuationHost struct {
	dir string
}

func (h retrievalContinuationHost) Log() *slog.Logger { return slog.Default() }
func (h retrievalContinuationHost) DataDir() string   { return h.dir }

var _ runtime.Host = retrievalContinuationHost{}

func newRetrievalContinuationManager(t *testing.T) (*RetrievalContinuationManager, *sessionservice.Module) {
	t.Helper()
	return newRetrievalContinuationManagerAt(t, t.TempDir(), bytes.Repeat([]byte{0x51}, 32))
}

func newRetrievalContinuationManagerAt(t *testing.T, dir string, key []byte) (*RetrievalContinuationManager, *sessionservice.Module) {
	t.Helper()
	sessions := sessionservice.NewModule().WithContinuationKey(key)
	if result := sessions.Init(context.Background(), retrievalContinuationHost{dir: dir}); !result.OK {
		t.Fatalf("session continuation init: %v", result.Error)
	}
	manager, err := NewRetrievalContinuationManager(sessions)
	if err != nil {
		t.Fatal(err)
	}
	return manager, sessions
}

func retrievalContinuationBinding(input QueryEmbeddingInput) ContinuationBinding {
	return ContinuationBinding{Scope: input.Scope, PrincipalID: input.PrincipalID, AuthSessionID: "auth-session", DataRevision: input.DataRevision, Security: input.Security, SnapshotExpireTime: time.Now().UTC().Add(5 * time.Minute)}
}

func materializedResult(count int) retrievalmodel.ExecuteResult {
	results := make([]retrievalmodel.SearchResult, count)
	for index := range results {
		results[index] = retrievalmodel.SearchResult{Entity: retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: string(rune('a' + index))}, Score: float64(count - index), Rank: uint32(index + 1)}
	}
	return retrievalmodel.ExecuteResult{Results: results, Evidence: retrievalmodel.ReadEvidence{ServedRevision: 23, VisibleRevision: 23}, Statistics: retrievalmodel.ExecutionStatistics{VectorsScored: uint64(count)}}
}

func TestMaterializedContinuationPagesAreReplayStable(t *testing.T) {
	manager, _ := newRetrievalContinuationManager(t)
	_, _, input, _ := queryEmbeddingFixture(t)
	binding := retrievalContinuationBinding(input)
	cursor, err := manager.RetainMaterializedOrder(context.Background(), binding, materializedResult(5), 2, 0)
	if err != nil || cursor == nil {
		t.Fatalf("retain materialized order cursor_present=%v err=%v", cursor != nil, err)
	}
	first, err := manager.PageMaterializedOrder(context.Background(), binding, cursor.Token, 2)
	if err != nil || len(first.Results) != 2 || first.Results[0].Rank != 3 || first.Results[1].Rank != 4 || first.Next == nil {
		t.Fatalf("first continuation page results=%d first_rank=%d next_present=%v err=%v", len(first.Results), firstResultRank(first.Results), first.Next != nil, err)
	}
	replayed, err := manager.PageMaterializedOrder(context.Background(), binding, cursor.Token, 2)
	if err != nil || len(replayed.Results) != 2 || replayed.Next == nil || !bytes.Equal(replayed.Next.Token, first.Next.Token) {
		t.Fatalf("replayed continuation page results=%d next_present=%v err=%v", len(replayed.Results), replayed.Next != nil, err)
	}
	last, err := manager.PageMaterializedOrder(context.Background(), binding, first.Next.Token, 2)
	if err != nil || len(last.Results) != 1 || last.Results[0].Rank != 5 || last.Next != nil || last.Statistics.VectorsScored != 5 {
		t.Fatalf("last continuation page results=%d first_rank=%d next_present=%v vectors_scored=%d err=%v", len(last.Results), firstResultRank(last.Results), last.Next != nil, last.Statistics.VectorsScored, err)
	}
}

func TestMaterializedContinuationSurvivesServerRestart(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{0x52}, 32)
	first, _ := newRetrievalContinuationManagerAt(t, dir, key)
	_, _, input, _ := queryEmbeddingFixture(t)
	binding := retrievalContinuationBinding(input)
	cursor, err := first.RetainMaterializedOrder(context.Background(), binding, materializedResult(3), 1, 0)
	if err != nil || cursor == nil {
		t.Fatalf("retain restart continuation cursor_present=%v err=%v", cursor != nil, err)
	}
	second, _ := newRetrievalContinuationManagerAt(t, dir, key)
	page, err := second.PageMaterializedOrder(context.Background(), binding, cursor.Token, 2)
	if err != nil || len(page.Results) != 2 || page.Results[0].Rank != 2 || page.Results[1].Rank != 3 || page.Next != nil {
		t.Fatalf("restart continuation results=%d next_present=%v err=%v", len(page.Results), page.Next != nil, err)
	}
}

func TestMaterializedContinuationUsesOneRetainedStateAcrossManyPages(t *testing.T) {
	dir := t.TempDir()
	sessions := sessionservice.NewModule().WithContinuationKey(bytes.Repeat([]byte{0x53}, 32)).WithContinuationConfig(sessionservice.ContinuationConfig{MaximumStates: 1, MaximumStateBytes: 1 << 20, MaximumRetainedBytes: 1 << 20})
	if result := sessions.Init(context.Background(), retrievalContinuationHost{dir: dir}); !result.OK {
		t.Fatalf("session continuation init: %v", result.Error)
	}
	manager, err := NewRetrievalContinuationManager(sessions)
	if err != nil {
		t.Fatal(err)
	}
	_, _, input, _ := queryEmbeddingFixture(t)
	binding := retrievalContinuationBinding(input)
	cursor, err := manager.RetainMaterializedOrder(context.Background(), binding, materializedResult(20), 0, 0)
	if err != nil || cursor == nil {
		t.Fatalf("retain bounded-state continuation cursor_present=%v err=%v", cursor != nil, err)
	}
	count := 0
	for cursor != nil {
		page, pageErr := manager.PageMaterializedOrder(context.Background(), binding, cursor.Token, 1)
		if pageErr != nil || len(page.Results) != 1 {
			t.Fatalf("bounded-state page=%d results=%d err=%v", count, len(page.Results), pageErr)
		}
		count++
		cursor = page.Next
	}
	if count != 20 {
		t.Fatalf("paged results = %d, want 20", count)
	}
}

func TestNaturalLanguageMaterializedPagesDoNotRepeatProvider(t *testing.T) {
	resolver, inference, input, _ := queryEmbeddingFixture(t)
	resolved, err := resolver.NewExecution().ResolveQueryEmbedding(context.Background(), input)
	if err != nil || len(resolved.VectorFloat32LE) == 0 {
		t.Fatalf("resolve query embedding vector_bytes=%d err=%v", len(resolved.VectorFloat32LE), err)
	}
	manager, _ := newRetrievalContinuationManager(t)
	binding := retrievalContinuationBinding(input)
	cursor, err := manager.RetainMaterializedOrder(context.Background(), binding, materializedResult(4), 1, 0)
	if err != nil || cursor == nil {
		t.Fatalf("retain continuation cursor_present=%v err=%v", cursor != nil, err)
	}
	for cursor != nil {
		page, pageErr := manager.PageMaterializedOrder(context.Background(), binding, cursor.Token, 1)
		if pageErr != nil || len(page.Results) != 1 {
			t.Fatalf("continuation page results=%d err=%v", len(page.Results), pageErr)
		}
		cursor = page.Next
	}
	_, invokeHits := inference.hits()
	if invokeHits != 1 {
		t.Fatalf("provider hits across result pages = %d, want 1", invokeHits)
	}
}

func TestRetainedQueryVectorNeverAppearsInCursorToken(t *testing.T) {
	manager, _ := newRetrievalContinuationManager(t)
	_, _, input, typeItem := queryEmbeddingFixture(t)
	binding := retrievalContinuationBinding(input)
	vector := []byte{0, 0, 128, 63, 0, 0, 0, 0}
	cursor, err := manager.RetainQueryVector(context.Background(), binding, RetainedQueryVector{EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, VectorFloat32LE: vector, DefinitionVersionID: string(input.EmbeddingDefinitionVersionID), InferenceProfileVersionID: input.InferenceProfileVersionID}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(cursor.Token, vector) || bytes.Contains(cursor.Token, []byte(input.QueryText)) {
		t.Fatal("cursor token exposes query input")
	}
	opened, err := manager.OpenQueryVector(context.Background(), binding, cursor.Token)
	if err != nil || !bytes.Equal(opened.VectorFloat32LE, vector) || opened.InferenceProfileVersionID != input.InferenceProfileVersionID {
		t.Fatalf("opened retained vector bytes=%d profile_match=%v err=%v", len(opened.VectorFloat32LE), opened.InferenceProfileVersionID == input.InferenceProfileVersionID, err)
	}
}

type failingContinuationStore struct{ err error }

func (s failingContinuationStore) RetainContinuation(context.Context, sessionmodel.RetainContinuationInput) (sessionmodel.RetainedContinuation, sessionmodel.ContinuationToken, error) {
	return sessionmodel.RetainedContinuation{}, sessionmodel.ContinuationToken{}, s.err
}
func (s failingContinuationStore) IssueContinuationToken(context.Context, string, sessionmodel.ContinuationBinding, uint64) (sessionmodel.ContinuationToken, error) {
	return sessionmodel.ContinuationToken{}, s.err
}
func (s failingContinuationStore) InspectContinuation(context.Context, []byte) (sessionmodel.RetainedContinuation, error) {
	return sessionmodel.RetainedContinuation{}, s.err
}
func (s failingContinuationStore) OpenContinuation(context.Context, []byte, sessionmodel.ContinuationBinding) (sessionmodel.RetainedContinuation, error) {
	return sessionmodel.RetainedContinuation{}, s.err
}
func (s failingContinuationStore) GetContinuation(context.Context, string, sessionmodel.ContinuationBinding) (sessionmodel.RetainedContinuation, error) {
	return sessionmodel.RetainedContinuation{}, s.err
}
func (s failingContinuationStore) DeleteContinuation(context.Context, string) error { return nil }

func TestContinuationFailuresMapToStableRetrievalReasons(t *testing.T) {
	_, _, input, _ := queryEmbeddingFixture(t)
	binding := retrievalContinuationBinding(input)
	tests := []struct {
		err    error
		reason retrievalmodel.Reason
	}{
		{sessionservice.ErrContinuationExpired, retrievalmodel.ReasonCursorExpired},
		{sessionservice.ErrContinuationSnapshotExpired, retrievalmodel.ReasonSnapshotExpired},
		{sessionservice.ErrContinuationBindingChanged, retrievalmodel.ReasonAuthorizationChanged},
		{sessionservice.ErrContinuationCapacity, retrievalmodel.ReasonCoverageMemoryLimitExceeded},
	}
	for _, testCase := range tests {
		manager, err := NewRetrievalContinuationManager(failingContinuationStore{err: testCase.err})
		if err != nil {
			t.Fatal(err)
		}
		_, openErr := manager.OpenQueryVector(context.Background(), binding, []byte("opaque"))
		var typed *retrievalmodel.Error
		if !errors.As(openErr, &typed) || typed.Reason != testCase.reason {
			t.Fatalf("mapped error=%v, want reason %s", openErr, testCase.reason)
		}
	}
}

func firstResultRank(values []retrievalmodel.SearchResult) uint32 {
	if len(values) == 0 {
		return 0
	}
	return values[0].Rank
}

func TestContinuationBindingRequiresOneFixedSnapshot(t *testing.T) {
	_, _, input, _ := queryEmbeddingFixture(t)
	binding := retrievalContinuationBinding(input)
	binding.Scope = indexservice.Scope{}
	if err := binding.validate(); err == nil {
		t.Fatal("expected incomplete continuation scope to fail")
	}
}
