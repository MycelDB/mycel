package storage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

type Segment struct {
	mu           sync.RWMutex
	file         *os.File
	path         string
	manifestPath string
	header       SegmentHeader
	manifest     SegmentManifest
	slotCount    uint64
	closed       bool
}

func createSegment(path, manifestPath string, header SegmentHeader) (*Segment, error) {
	rawHeader, err := header.Encode()
	if err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	cleanup := func() {
		_ = file.Close()
		_ = os.Remove(path)
		_ = os.Remove(manifestPath)
	}
	if _, err := file.Write(rawHeader); err != nil {
		cleanup()
		return nil, err
	}
	if err := file.Sync(); err != nil {
		cleanup()
		return nil, err
	}
	manifest, err := buildSegmentManifest(file, header, 0, SegmentStateWritable)
	if err != nil {
		cleanup()
		return nil, err
	}
	if err := writeSegmentManifest(manifestPath, manifest); err != nil {
		cleanup()
		return nil, err
	}
	return &Segment{file: file, path: path, manifestPath: manifestPath, header: header, manifest: manifest}, nil
}

func openSegment(path, manifestPath string) (*Segment, error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*Segment, error) {
		_ = file.Close()
		return nil, err
	}
	rawHeader := make([]byte, HeaderSize)
	if _, err := io.ReadFull(file, rawHeader); err != nil {
		return fail(fmt.Errorf("read authoritative vector header: %w", err))
	}
	header, err := DecodeSegmentHeader(rawHeader)
	if err != nil {
		return fail(err)
	}
	manifest, err := readSegmentManifest(manifestPath)
	if err != nil {
		return fail(fmt.Errorf("read authoritative vector manifest: %w", err))
	}
	info, err := file.Stat()
	if err != nil {
		return fail(err)
	}
	if info.Size() < manifest.FileSize {
		return fail(errors.New("authoritative vector segment is shorter than its committed manifest"))
	}
	// Verify the committed prefix before modifying any uncommitted tail. A
	// corrupt manifest must never cause destructive truncation of authoritative
	// bytes.
	if err := verifySegmentManifestPrefix(file, header, manifest); err != nil {
		return fail(err)
	}
	if info.Size() > manifest.FileSize {
		// Bytes beyond the durable manifest watermark are an uncommitted prepared
		// tail and remain invisible after restart.
		if err := file.Truncate(manifest.FileSize); err != nil {
			return fail(fmt.Errorf("truncate uncommitted vector tail: %w", err))
		}
		if err := file.Sync(); err != nil {
			return fail(fmt.Errorf("sync truncated vector tail: %w", err))
		}
	}
	return &Segment{file: file, path: path, manifestPath: manifestPath, header: header, manifest: manifest, slotCount: manifest.SlotCount}, nil
}

func (s *Segment) Header() SegmentHeader {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.header
}

func (s *Segment) Manifest() SegmentManifest {
	s.mu.RLock()
	defer s.mu.RUnlock()
	manifest := s.manifest
	manifest.BlockCRC32C = append([]uint32(nil), s.manifest.BlockCRC32C...)
	return manifest
}

func (s *Segment) Append(vectorFloat32LE []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, errors.New("authoritative vector segment is closed")
	}
	if s.manifest.State != SegmentStateWritable {
		return 0, fmt.Errorf("authoritative vector segment is %s", s.manifest.State)
	}
	if len(vectorFloat32LE) != int(s.header.RawVectorBytes()) {
		return 0, fmt.Errorf("vector has %d bytes; expected %d", len(vectorFloat32LE), s.header.RawVectorBytes())
	}
	if s.slotCount >= s.header.SlotCapacity {
		return 0, errors.New("authoritative vector segment is full")
	}
	slot := s.slotCount
	padded := make([]byte, s.header.SlotStride)
	copy(padded, vectorFloat32LE)
	offset := int64(s.header.DataOffset + slot*uint64(s.header.SlotStride))
	if _, err := s.file.WriteAt(padded, offset); err != nil {
		return 0, err
	}
	s.slotCount++
	return slot, nil
}

// Checkpoint syncs vector bytes before atomically publishing a checksummed
// manifest watermark. Callers must complete this before the shared authoritative
// transaction commit record can become durable.
func (s *Segment) Checkpoint() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.checkpointLocked(s.manifest.State)
}

func (s *Segment) Seal() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("authoritative vector segment is closed")
	}
	if s.manifest.State != SegmentStateWritable {
		return fmt.Errorf("authoritative vector segment is %s", s.manifest.State)
	}
	return s.checkpointLocked(SegmentStateSealed)
}

func (s *Segment) Retire() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("authoritative vector segment is closed")
	}
	if s.manifest.State != SegmentStateSealed {
		return fmt.Errorf("only SEALED vector segments may retire, got %s", s.manifest.State)
	}
	return s.checkpointLocked(SegmentStateRetired)
}

func (s *Segment) checkpointLocked(state SegmentState) error {
	if s.closed {
		return errors.New("authoritative vector segment is closed")
	}
	if err := s.file.Sync(); err != nil {
		return err
	}
	manifest, err := buildSegmentManifest(s.file, s.header, s.slotCount, state)
	if err != nil {
		return err
	}
	if err := writeSegmentManifest(s.manifestPath, manifest); err != nil {
		return err
	}
	s.manifest = manifest
	return nil
}

func (s *Segment) Read(slot uint64) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, errors.New("authoritative vector segment is closed")
	}
	if slot >= s.manifest.SlotCount {
		return nil, errors.New("authoritative vector slot is outside the committed manifest watermark")
	}
	vector := make([]byte, s.header.RawVectorBytes())
	offset := int64(s.header.DataOffset + slot*uint64(s.header.SlotStride))
	if _, err := s.file.ReadAt(vector, offset); err != nil {
		return nil, err
	}
	return vector, nil
}

func (s *Segment) Verify() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return errors.New("authoritative vector segment is closed")
	}
	if s.slotCount != s.manifest.SlotCount {
		return errors.New("authoritative vector segment has uncheckpointed slots")
	}
	return verifySegmentManifest(s.file, s.header, s.manifest)
}

func (s *Segment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.file.Close()
}
