package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"time"

	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
)

const (
	VectorSnapshotVersion                = 1
	DefaultSnapshotChunkSize             = 4 * 1024 * 1024
	HardMaximumSnapshotChunkSize         = 16 * 1024 * 1024
	DefaultSnapshotInstallBytesPerSecond = 64 * 1024 * 1024
)

type SnapshotChunk struct {
	Offset int64  `json:"offset"`
	Length uint32 `json:"length"`
	SHA256 string `json:"sha256"`
	Data   []byte `json:"data,omitempty"`
}

type SegmentSnapshot struct {
	Header   SegmentHeader   `json:"header"`
	Manifest SegmentManifest `json:"manifest"`
	Chunks   []SnapshotChunk `json:"chunks"`
}

type VectorSnapshot struct {
	Version      int               `json:"version"`
	ChunkSize    uint32            `json:"chunk_size"`
	MappingTable MappingTable      `json:"mapping_table"`
	Segments     []SegmentSnapshot `json:"segments"`
}

type SnapshotInstallOptions struct {
	BytesPerSecond uint64
}

type snapshotInstallProgress struct {
	Version       int    `json:"version"`
	SegmentID     string `json:"segment_id"`
	CompletedSize int64  `json:"completed_size"`
}

func (s *Store) CaptureSnapshot(revision uint64, mappings map[embeddingmodel.EmbeddingID]Location, chunkSize uint32) (VectorSnapshot, error) {
	return s.CaptureSnapshotWithContext(context.Background(), revision, mappings, chunkSize)
}

func (s *Store) CaptureSnapshotWithContext(ctx context.Context, revision uint64, mappings map[embeddingmodel.EmbeddingID]Location, chunkSize uint32) (VectorSnapshot, error) {
	if chunkSize == 0 {
		chunkSize = DefaultSnapshotChunkSize
	}
	if chunkSize > HardMaximumSnapshotChunkSize {
		return VectorSnapshot{}, fmt.Errorf("vector snapshot chunk size %d exceeds hard ceiling %d", chunkSize, HardMaximumSnapshotChunkSize)
	}
	if chunkSize == 0 {
		return VectorSnapshot{}, errors.New("vector snapshot chunk size is required")
	}
	required := make(map[SegmentID]uint64)
	for _, location := range mappings {
		if watermark := location.Slot + 1; watermark > required[location.SegmentID] {
			required[location.SegmentID] = watermark
		}
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return VectorSnapshot{}, errors.New("authoritative vector store is closed")
	}
	segments := make(map[SegmentID]*Segment, len(required))
	for id := range required {
		segment, ok := s.segments[id]
		if !ok {
			s.mu.Unlock()
			return VectorSnapshot{}, fmt.Errorf("authoritative vector segment %s not found", id)
		}
		segments[id] = segment
	}
	pinned := make(map[SegmentID]struct{}, len(required))
	for id := range required {
		s.pins[id]++
		pinned[id] = struct{}{}
	}
	s.mu.Unlock()
	defer func() { s.releasePins(pinned) }()
	table, err := s.mappingTableForSnapshot(revision, mappings)
	if err != nil {
		return VectorSnapshot{}, err
	}
	ids := make([]SegmentID, 0, len(segments))
	for id := range segments {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := VectorSnapshot{Version: VectorSnapshotVersion, ChunkSize: chunkSize, MappingTable: table, Segments: make([]SegmentSnapshot, 0, len(ids))}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return VectorSnapshot{}, err
		}
		segment := segments[id]
		header := segment.Header()
		currentManifest := segment.Manifest()
		segment.mu.RLock()
		if err := verifySegmentManifestPrefix(segment.file, header, currentManifest); err != nil {
			segment.mu.RUnlock()
			return VectorSnapshot{}, err
		}
		manifest, err := buildSnapshotSegmentManifest(segment.file, header, required[id], currentManifest.State)
		segment.mu.RUnlock()
		if err != nil {
			return VectorSnapshot{}, err
		}
		captured := SegmentSnapshot{Header: header, Manifest: manifest}
		for offset := int64(0); offset < manifest.FileSize; offset += int64(chunkSize) {
			if err := ctx.Err(); err != nil {
				return VectorSnapshot{}, err
			}
			length := int64(chunkSize)
			if remaining := manifest.FileSize - offset; remaining < length {
				length = remaining
			}
			data := make([]byte, length)
			segment.mu.RLock()
			_, err := segment.file.ReadAt(data, offset)
			segment.mu.RUnlock()
			if err != nil {
				return VectorSnapshot{}, err
			}
			digest := sha256.Sum256(data)
			captured.Chunks = append(captured.Chunks, SnapshotChunk{Offset: offset, Length: uint32(length), SHA256: hex.EncodeToString(digest[:]), Data: data})
		}
		out.Segments = append(out.Segments, captured)
	}
	if err := ValidateVectorSnapshot(out); err != nil {
		return VectorSnapshot{}, err
	}
	return out, nil
}

func buildSnapshotSegmentManifest(file *os.File, header SegmentHeader, slotCount uint64, state SegmentState) (SegmentManifest, error) {
	if slotCount == 0 || slotCount > header.SlotCapacity {
		return SegmentManifest{}, errors.New("authoritative vector snapshot segment watermark is invalid")
	}
	fileSize := int64(header.DataOffset + slotCount*uint64(header.SlotStride))
	checksums, err := checksumDataBlocks(file, header, fileSize)
	if err != nil {
		return SegmentManifest{}, err
	}
	digest, err := hashFilePrefix(file, fileSize)
	if err != nil {
		return SegmentManifest{}, err
	}
	return SegmentManifest{Version: 1, SegmentID: header.SegmentID, State: state, FileSize: fileSize, SlotCount: slotCount, ChecksumBlockSize: header.ChecksumBlockSize, BlockCRC32C: checksums, SegmentSHA256: hex.EncodeToString(digest[:])}, nil
}

func ValidateVectorSnapshot(snapshot VectorSnapshot) error {
	if snapshot.Version != VectorSnapshotVersion || snapshot.ChunkSize == 0 || snapshot.ChunkSize > HardMaximumSnapshotChunkSize {
		return errors.New("authoritative vector snapshot header is invalid")
	}
	if err := ValidateMappingTable(snapshot.MappingTable); err != nil {
		return err
	}
	seen := make(map[SegmentID]SegmentSnapshot, len(snapshot.Segments))
	for _, segment := range snapshot.Segments {
		rawHeader, err := segment.Header.Encode()
		if err != nil {
			return err
		}
		decodedHeader, err := DecodeSegmentHeader(rawHeader)
		if err != nil || decodedHeader != segment.Header {
			return errors.New("authoritative vector snapshot segment header is invalid")
		}
		if _, exists := seen[segment.Header.SegmentID]; exists {
			return errors.New("authoritative vector snapshot contains a duplicate segment")
		}
		if err := validateSegmentManifestShape(segment.Header, segment.Manifest); err != nil {
			return err
		}
		expectedOffset := int64(0)
		for _, chunk := range segment.Chunks {
			if chunk.Offset != expectedOffset || chunk.Length == 0 || chunk.Length > HardMaximumSnapshotChunkSize || int(chunk.Length) != len(chunk.Data) || len(chunk.SHA256) != sha256.Size*2 {
				return errors.New("authoritative vector snapshot chunk boundary is invalid")
			}
			digest := sha256.Sum256(chunk.Data)
			if hex.EncodeToString(digest[:]) != chunk.SHA256 {
				return errors.New("authoritative vector snapshot chunk checksum mismatch")
			}
			expectedOffset += int64(chunk.Length)
		}
		if expectedOffset != segment.Manifest.FileSize {
			return errors.New("authoritative vector snapshot does not cover its segment watermark")
		}
		seen[segment.Header.SegmentID] = segment
	}
	for _, entry := range snapshot.MappingTable.Entries {
		segment, ok := seen[entry.Location.SegmentID]
		if !ok || entry.Location.Slot >= segment.Manifest.SlotCount {
			return errors.New("authoritative vector snapshot mapping is outside its segment watermark")
		}
	}
	return nil
}

func InstallSnapshot(directory string, snapshot VectorSnapshot) error {
	return InstallSnapshotWithOptions(context.Background(), directory, snapshot, SnapshotInstallOptions{})
}

func InstallSnapshotWithOptions(ctx context.Context, directory string, snapshot VectorSnapshot, options SnapshotInstallOptions) error {
	if err := ValidateVectorSnapshot(snapshot); err != nil {
		return err
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return err
	}
	if current, present, err := readMappingTable(filepath.Join(directory, mappingTableFilename)); err != nil {
		return err
	} else if present && current.SHA256 == snapshot.MappingTable.SHA256 {
		return verifyInstalledSnapshot(directory, snapshot.MappingTable)
	}
	progressPath := filepath.Join(directory, "install-progress.json")
	started := time.Now()
	var installedBytes uint64
	for _, segment := range snapshot.Segments {
		path := filepath.Join(directory, string(segment.Header.SegmentID)+".vec")
		manifestPath := filepath.Join(directory, string(segment.Header.SegmentID)+".manifest.json")
		if existing, err := readSegmentManifest(manifestPath); err == nil {
			if !reflect.DeepEqual(existing, segment.Manifest) {
				return errors.New("authoritative vector snapshot resumed segment manifest mismatch")
			}
			installed, err := openSegment(path, manifestPath)
			if err != nil {
				return err
			}
			if installed.Header() != segment.Header {
				_ = installed.Close()
				return errors.New("authoritative vector snapshot resumed segment header mismatch")
			}
			if err := installed.Close(); err != nil {
				return err
			}
			continue
		} else if !os.IsNotExist(err) {
			return err
		}
		file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return err
		}
		completed := int64(0)
		if progress, ok := readSnapshotInstallProgress(progressPath); ok && progress.SegmentID == string(segment.Header.SegmentID) {
			completed = progress.CompletedSize
		}
		for _, chunk := range segment.Chunks {
			if err := ctx.Err(); err != nil {
				_ = file.Close()
				return err
			}
			if chunk.Offset < completed {
				if chunk.Offset+int64(chunk.Length) > completed {
					_ = file.Close()
					return errors.New("authoritative vector snapshot resume watermark splits a chunk")
				}
				existing := make([]byte, chunk.Length)
				if _, err := file.ReadAt(existing, chunk.Offset); err != nil {
					_ = file.Close()
					return err
				}
				digest := sha256.Sum256(existing)
				if hex.EncodeToString(digest[:]) != chunk.SHA256 {
					_ = file.Close()
					return errors.New("authoritative vector snapshot resumed chunk checksum mismatch")
				}
				continue
			}
			if chunk.Offset != completed {
				_ = file.Close()
				return errors.New("authoritative vector snapshot resume boundary is invalid")
			}
			if _, err := file.WriteAt(chunk.Data, chunk.Offset); err != nil {
				_ = file.Close()
				return err
			}
			if err := file.Sync(); err != nil {
				_ = file.Close()
				return err
			}
			completed += int64(chunk.Length)
			installedBytes += uint64(chunk.Length)
			if err := limitSnapshotInstallRate(ctx, started, installedBytes, options.BytesPerSecond); err != nil {
				_ = file.Close()
				return err
			}
			if err := writeSnapshotInstallProgress(progressPath, snapshotInstallProgress{Version: 1, SegmentID: string(segment.Header.SegmentID), CompletedSize: completed}); err != nil {
				_ = file.Close()
				return err
			}
		}
		if err := file.Truncate(segment.Manifest.FileSize); err != nil {
			_ = file.Close()
			return err
		}
		if err := file.Sync(); err != nil {
			_ = file.Close()
			return err
		}
		if err := file.Close(); err != nil {
			return err
		}
		if err := writeSegmentManifest(manifestPath, segment.Manifest); err != nil {
			return err
		}
		_ = os.Remove(progressPath)
	}
	if err := writeMappingTable(filepath.Join(directory, mappingTableFilename), snapshot.MappingTable); err != nil {
		return err
	}
	_ = os.Remove(progressPath)
	return verifyInstalledSnapshot(directory, snapshot.MappingTable)
}

func verifyInstalledSnapshot(directory string, table MappingTable) error {
	store, err := Open(Config{Directory: directory})
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.VerifyAll(); err != nil {
		return err
	}
	for _, entry := range table.Entries {
		vector, err := store.Read(entry.Location)
		if err != nil {
			return err
		}
		digest := sha256.Sum256(vector)
		if hex.EncodeToString(digest[:]) != entry.VectorSHA256 {
			return errors.New("authoritative vector snapshot mapping checksum mismatch")
		}
	}
	return nil
}

func limitSnapshotInstallRate(ctx context.Context, started time.Time, installedBytes, bytesPerSecond uint64) error {
	if bytesPerSecond == 0 || installedBytes == 0 {
		return nil
	}
	expected := time.Duration(float64(installedBytes) / float64(bytesPerSecond) * float64(time.Second))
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

func (s *Store) mappingTableForSnapshot(revision uint64, mappings map[embeddingmodel.EmbeddingID]Location) (MappingTable, error) {
	if revision == 0 {
		return MappingTable{}, errors.New("vector snapshot revision is required")
	}
	entries := make([]MappingEntry, 0, len(mappings))
	for id, location := range mappings {
		vector, err := s.Read(location)
		if err != nil {
			return MappingTable{}, err
		}
		digest := sha256.Sum256(vector)
		entries = append(entries, MappingEntry{EmbeddingID: id, Location: location, VectorSHA256: hex.EncodeToString(digest[:])})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].EmbeddingID < entries[j].EmbeddingID })
	generation := uint64(1)
	if current, present, err := s.LoadMappingTable(); err != nil {
		return MappingTable{}, err
	} else if present {
		generation = current.Generation
	}
	table := MappingTable{Version: mappingTableVersion, Generation: generation, Revision: revision, Entries: entries}
	var err error
	table.SHA256, err = mappingTableSHA256(table)
	return table, err
}

func readSnapshotInstallProgress(path string) (snapshotInstallProgress, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return snapshotInstallProgress{}, false
	}
	var progress snapshotInstallProgress
	if json.Unmarshal(raw, &progress) != nil || progress.Version != 1 || progress.CompletedSize < 0 {
		return snapshotInstallProgress{}, false
	}
	return progress, true
}

func writeSnapshotInstallProgress(path string, progress snapshotInstallProgress) error {
	raw, err := json.Marshal(progress)
	if err != nil {
		return err
	}
	temporary := path + ".tmp"
	if err := os.WriteFile(temporary, raw, 0o600); err != nil {
		return err
	}
	file, err := os.OpenFile(temporary, os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporary, path); err != nil {
		return err
	}
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}
