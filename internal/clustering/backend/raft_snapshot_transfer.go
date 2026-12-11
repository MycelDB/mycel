package backend

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
)

const (
	RaftSnapshotTransferChunkSize             = 4 * 1024 * 1024
	DefaultRaftSnapshotTransferBytesPerSecond = 64 * 1024 * 1024
	DefaultRaftSnapshotChunkSendTimeout       = 30 * time.Second
	raftSnapshotTransferIdleTimeout           = 5 * time.Minute
	hardMaximumRaftSnapshotTransferBytes      = 64 * 1024 * 1024 * 1024
	maximumConcurrentRaftSnapshotTransfers    = 8
)

type raftSnapshotTransfer struct {
	path       string
	chunkCount uint32
	totalSize  uint64
	nextChunk  uint32
	received   uint64
	updatedAt  time.Time
}

func (s *Service) acceptRaftSnapshotChunk(ctx context.Context, message *clusterpb.RaftMessageEnvelope) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	transferID := message.GetTransferId()
	if len(transferID) != sha256.Size*2 || message.GetChunkCount() == 0 || message.GetChunkIndex() >= message.GetChunkCount() || message.GetTotalSizeBytes() == 0 || message.GetTotalSizeBytes() > hardMaximumRaftSnapshotTransferBytes || len(message.GetMessage()) == 0 || len(message.GetMessage()) > RaftSnapshotTransferChunkSize || len(message.GetChunkSha256()) != sha256.Size*2 {
		return nil, false, errors.New("invalid raft snapshot transfer chunk")
	}
	expectedChunkCount := uint32((message.GetTotalSizeBytes() + RaftSnapshotTransferChunkSize - 1) / RaftSnapshotTransferChunkSize)
	expectedChunkSize := uint64(RaftSnapshotTransferChunkSize)
	if message.GetChunkIndex()+1 == message.GetChunkCount() {
		expectedChunkSize = message.GetTotalSizeBytes() - uint64(message.GetChunkIndex())*RaftSnapshotTransferChunkSize
	}
	if message.GetChunkCount() != expectedChunkCount || uint64(len(message.GetMessage())) != expectedChunkSize {
		return nil, false, errors.New("raft snapshot transfer chunk boundary is invalid")
	}
	chunkDigest := sha256.Sum256(message.GetMessage())
	if hex.EncodeToString(chunkDigest[:]) != message.GetChunkSha256() {
		return nil, false, errors.New("raft snapshot transfer chunk checksum mismatch")
	}
	key := fmt.Sprintf("%s:%d:%s", message.GetGroupId(), message.GetFromNodeId(), transferID)
	now := time.Now().UTC()
	s.raftTransferMu.Lock()
	if s.raftTransfers == nil {
		s.raftTransfers = make(map[string]*raftSnapshotTransfer)
	}
	for staleKey, transfer := range s.raftTransfers {
		if now.Sub(transfer.updatedAt) > raftSnapshotTransferIdleTimeout {
			_ = os.Remove(transfer.path)
			delete(s.raftTransfers, staleKey)
		}
	}
	transfer := s.raftTransfers[key]
	if transfer == nil {
		if message.GetChunkIndex() != 0 {
			s.raftTransferMu.Unlock()
			return nil, false, errors.New("raft snapshot transfer must begin at chunk zero")
		}
		if len(s.raftTransfers) >= maximumConcurrentRaftSnapshotTransfers {
			s.raftTransferMu.Unlock()
			return nil, false, errors.New("too many concurrent raft snapshot transfers")
		}
		file, err := os.CreateTemp("", "mycel-raft-snapshot-*.part")
		if err != nil {
			s.raftTransferMu.Unlock()
			return nil, false, err
		}
		path := file.Name()
		if err := file.Close(); err != nil {
			_ = os.Remove(path)
			s.raftTransferMu.Unlock()
			return nil, false, err
		}
		transfer = &raftSnapshotTransfer{path: path, chunkCount: message.GetChunkCount(), totalSize: message.GetTotalSizeBytes(), updatedAt: now}
		s.raftTransfers[key] = transfer
	}
	if transfer.chunkCount != message.GetChunkCount() || transfer.totalSize != message.GetTotalSizeBytes() {
		s.removeRaftTransferLocked(key, transfer)
		s.raftTransferMu.Unlock()
		return nil, false, errors.New("raft snapshot transfer metadata changed")
	}
	if message.GetChunkIndex() < transfer.nextChunk {
		file, err := os.Open(transfer.path)
		if err != nil {
			s.removeRaftTransferLocked(key, transfer)
			s.raftTransferMu.Unlock()
			return nil, false, err
		}
		existing := make([]byte, len(message.GetMessage()))
		_, readErr := file.ReadAt(existing, int64(message.GetChunkIndex())*RaftSnapshotTransferChunkSize)
		_ = file.Close()
		existingDigest := sha256.Sum256(existing)
		if readErr != nil || hex.EncodeToString(existingDigest[:]) != message.GetChunkSha256() {
			s.removeRaftTransferLocked(key, transfer)
			s.raftTransferMu.Unlock()
			return nil, false, errors.New("raft snapshot transfer duplicate chunk mismatch")
		}
		transfer.updatedAt = now
		s.raftTransferMu.Unlock()
		return nil, false, nil
	}
	if message.GetChunkIndex() != transfer.nextChunk {
		s.raftTransferMu.Unlock()
		return nil, false, errors.New("raft snapshot transfer chunk is out of order")
	}
	if transfer.received+uint64(len(message.GetMessage())) > transfer.totalSize {
		s.removeRaftTransferLocked(key, transfer)
		s.raftTransferMu.Unlock()
		return nil, false, errors.New("raft snapshot transfer exceeds declared size")
	}
	file, err := os.OpenFile(transfer.path, os.O_WRONLY, 0o600)
	if err != nil {
		s.removeRaftTransferLocked(key, transfer)
		s.raftTransferMu.Unlock()
		return nil, false, err
	}
	_, err = file.WriteAt(message.GetMessage(), int64(message.GetChunkIndex())*RaftSnapshotTransferChunkSize)
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		s.removeRaftTransferLocked(key, transfer)
		s.raftTransferMu.Unlock()
		return nil, false, err
	}
	transfer.received += uint64(len(message.GetMessage()))
	transfer.nextChunk++
	transfer.updatedAt = now
	if transfer.nextChunk != transfer.chunkCount {
		s.raftTransferMu.Unlock()
		return nil, false, nil
	}
	if transfer.received != transfer.totalSize {
		s.removeRaftTransferLocked(key, transfer)
		s.raftTransferMu.Unlock()
		return nil, false, errors.New("raft snapshot transfer size mismatch")
	}
	path := transfer.path
	delete(s.raftTransfers, key)
	s.raftTransferMu.Unlock()
	data, err := os.ReadFile(path)
	_ = os.Remove(path)
	if err != nil {
		return nil, false, err
	}
	digest := sha256.Sum256(data)
	if hex.EncodeToString(digest[:]) != transferID {
		return nil, false, errors.New("raft snapshot transfer checksum mismatch")
	}
	return data, true, nil
}

func (s *Service) removeRaftTransferLocked(key string, transfer *raftSnapshotTransfer) {
	delete(s.raftTransfers, key)
	_ = os.Remove(transfer.path)
}

func raftSnapshotTransferChunks(env consensus.MessageEnvelope) (string, [][]byte) {
	digest := sha256.Sum256(env.Message)
	chunks := make([][]byte, 0, (len(env.Message)+RaftSnapshotTransferChunkSize-1)/RaftSnapshotTransferChunkSize)
	for offset := 0; offset < len(env.Message); offset += RaftSnapshotTransferChunkSize {
		end := offset + RaftSnapshotTransferChunkSize
		if end > len(env.Message) {
			end = len(env.Message)
		}
		chunks = append(chunks, env.Message[offset:end])
	}
	return hex.EncodeToString(digest[:]), chunks
}

func limitRaftSnapshotTransferRate(ctx context.Context, started time.Time, sentBytes uint64) error {
	expected := time.Duration(float64(sentBytes) / float64(DefaultRaftSnapshotTransferBytesPerSecond) * float64(time.Second))
	wait := expected - time.Since(started)
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
