package service

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
)

func TestBlobRaftSnapshotPreservesSharedContentAcrossDomains(t *testing.T) {
	ctx := context.Background()
	newStore := func() *Module {
		t.Helper()
		m := NewModule(nil)
		host := &runtimetest.Runtime{Config: runtimetest.Config{DataDir: t.TempDir()}, LoggerValue: slog.New(slog.NewTextHandler(io.Discard, nil))}
		if result := m.Init(ctx, host); !result.OK {
			t.Fatal(result.Error)
		}
		return m
	}
	source, target := newStore(), newStore()
	spaceID, domainA, domainB := uuid.NewString(), uuid.NewString(), uuid.NewString()
	data := []byte("same content in two domains")
	var blobID string
	for _, domain := range []string{domainA, domainB} {
		m, err := source.UploadBlob(ctx, UploadInput{SpaceID: spaceID, DomainID: domain, Reader: bytes.NewReader(data), OriginalFilename: domain + ".txt"})
		if err != nil {
			t.Fatal(err)
		}
		if blobID != "" && m.BlobID != blobID {
			t.Fatal("content identity changed by domain")
		}
		blobID = m.BlobID
	}
	if _, err := target.UploadBlob(ctx, UploadInput{SpaceID: spaceID, Reader: bytes.NewReader(data)}); err != nil {
		t.Fatal(err)
	}
	producer, receiver := RaftStateMachine{Module: source, PartitionCount: 1}, RaftStateMachine{Module: target, PartitionCount: 1}
	base, err := producer.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := receiver.RestoreSnapshot(base); err != nil {
		t.Fatal(err)
	}
	for _, domain := range []string{domainA, domainB} {
		m, r, err := target.OpenBlobInDomain(ctx, spaceID, domain, blobID)
		if err != nil {
			t.Fatalf("open domain-scoped blob after restore: %v", err)
		}
		p, err := io.ReadAll(r)
		closeErr := r.Close()
		if err != nil || closeErr != nil || !bytes.Equal(p, data) || m.DomainID != domain || m.OriginalFilename != domain+".txt" {
			t.Fatalf("domain-scoped metadata or bytes differ: read=%v close=%v", err, closeErr)
		}
	}
	got, err := receiver.Snapshot()
	if err != nil || !bytes.Equal(base, got) {
		t.Fatalf("domain-scoped metadata did not round-trip: %v", err)
	}
	var malformed blobRaftSnapshot
	if err := json.Unmarshal(base, &malformed); err != nil {
		t.Fatal(err)
	}
	malformed.Metas = append(malformed.Metas, malformed.Metas[0])
	bad, err := json.Marshal(malformed)
	if err != nil {
		t.Fatal(err)
	}
	if err := receiver.RestoreSnapshot(bad); err == nil || !strings.Contains(err.Error(), "duplicate blob metadata key") {
		t.Fatalf("did not refuse duplicate domain metadata: %v", err)
	}
	got, err = receiver.Snapshot()
	if err != nil || !bytes.Equal(base, got) {
		t.Fatalf("duplicate validation changed active state: %v", err)
	}
}
