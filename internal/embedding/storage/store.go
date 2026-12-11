package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/google/uuid"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
)

type Config struct {
	Directory          string
	TargetSegmentBytes int64
	ChecksumBlockSize  uint32
}

type Location struct {
	SegmentID SegmentID `json:"segment_id"`
	Slot      uint64    `json:"slot"`
}

type Store struct {
	mu                 sync.RWMutex
	directory          string
	targetSegmentBytes int64
	checksumBlockSize  uint32
	segments           map[SegmentID]*Segment
	pins               map[SegmentID]uint64
	retirePending      map[SegmentID]struct{}
	closed             bool
}

func Open(config Config) (*Store, error) {
	directory := filepath.Clean(config.Directory)
	if strings.TrimSpace(config.Directory) == "" || directory == "." {
		return nil, errors.New("authoritative vector directory is required")
	}
	targetBytes := config.TargetSegmentBytes
	if targetBytes == 0 {
		targetBytes = DefaultTargetSegmentSize
	}
	if targetBytes > HardMaximumSegmentSize {
		return nil, fmt.Errorf("target segment size %d exceeds hard ceiling %d", targetBytes, HardMaximumSegmentSize)
	}
	checksumBlockSize := config.ChecksumBlockSize
	if checksumBlockSize == 0 {
		checksumBlockSize = DefaultChecksumBlockSize
	}
	if checksumBlockSize < MinimumChecksumBlockSize || checksumBlockSize > MaximumChecksumBlockSize {
		return nil, fmt.Errorf("checksum block size must be between %d and %d bytes", MinimumChecksumBlockSize, MaximumChecksumBlockSize)
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return nil, err
	}
	store := &Store{
		directory:          directory,
		targetSegmentBytes: targetBytes,
		checksumBlockSize:  checksumBlockSize,
		segments:           make(map[SegmentID]*Segment),
		pins:               make(map[SegmentID]uint64),
		retirePending:      make(map[SegmentID]struct{}),
	}
	if err := store.load(); err != nil {
		_ = store.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) load() error {
	entries, err := os.ReadDir(s.directory)
	if err != nil {
		return err
	}
	vectorFiles := make(map[string]struct{})
	manifestFiles := make(map[string]struct{})
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		switch {
		case strings.HasSuffix(name, ".vec"):
			vectorFiles[strings.TrimSuffix(name, ".vec")] = struct{}{}
		case strings.HasSuffix(name, ".manifest.json"):
			manifestFiles[strings.TrimSuffix(name, ".manifest.json")] = struct{}{}
		case strings.HasSuffix(name, ".manifest.json.tmp"), name == mappingTableFilename+".tmp":
			_ = os.Remove(filepath.Join(s.directory, name))
		case name == mappingTableFilename:
			if _, _, err := readMappingTable(filepath.Join(s.directory, name)); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unknown file %s in authoritative vector segment directory", name)
		}
	}
	for base := range manifestFiles {
		if _, ok := vectorFiles[base]; !ok {
			return fmt.Errorf("authoritative vector manifest %s has no segment", base)
		}
	}
	bases := make([]string, 0, len(vectorFiles))
	for base := range vectorFiles {
		if _, ok := manifestFiles[base]; !ok {
			return fmt.Errorf("authoritative vector segment %s has no manifest", base)
		}
		bases = append(bases, base)
	}
	sort.Strings(bases)
	for _, base := range bases {
		segment, err := openSegment(s.segmentPath(SegmentID(base)), s.manifestPath(SegmentID(base)))
		if err != nil {
			return fmt.Errorf("open authoritative vector segment %s: %w", base, err)
		}
		if string(segment.header.SegmentID) != base {
			_ = segment.Close()
			return fmt.Errorf("authoritative vector filename %s does not match header identity %s", base, segment.header.SegmentID)
		}
		if _, exists := s.segments[segment.header.SegmentID]; exists {
			_ = segment.Close()
			return fmt.Errorf("duplicate authoritative vector segment %s", segment.header.SegmentID)
		}
		s.segments[segment.header.SegmentID] = segment
	}
	return nil
}

// Append chooses replica-local physical placement and writes exact logical
// Float32 bytes. The returned location must remain hidden until Checkpoint has
// completed and the shared authoritative transaction commits.
func (s *Store) Append(descriptor TypeDescriptor, vectorFloat32LE []byte) (Location, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Location{}, errors.New("authoritative vector store is closed")
	}
	segment, err := s.writableSegmentLocked(descriptor)
	if err != nil {
		return Location{}, err
	}
	if segment == nil {
		segment, err = s.createSegmentLocked(descriptor)
		if err != nil {
			return Location{}, err
		}
	}
	slot, err := segment.Append(vectorFloat32LE)
	if err != nil {
		return Location{}, err
	}
	return Location{SegmentID: segment.header.SegmentID, Slot: slot}, nil
}

func (s *Store) Checkpoint(segmentIDs []SegmentID) error {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return errors.New("authoritative vector store is closed")
	}
	unique := make(map[SegmentID]*Segment, len(segmentIDs))
	for _, id := range segmentIDs {
		segment, ok := s.segments[id]
		if !ok {
			s.mu.RUnlock()
			return fmt.Errorf("authoritative vector segment %s not found", id)
		}
		unique[id] = segment
	}
	s.mu.RUnlock()
	ids := make([]string, 0, len(unique))
	for id := range unique {
		ids = append(ids, string(id))
	}
	sort.Strings(ids)
	for _, rawID := range ids {
		if err := unique[SegmentID(rawID)].Checkpoint(); err != nil {
			return err
		}
	}
	return nil
}

// Descriptor returns the immutable homogeneous type contract for a location.
func (s *Store) Descriptor(location Location) (TypeDescriptor, error) {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return TypeDescriptor{}, errors.New("authoritative vector store is closed")
	}
	segment, ok := s.segments[location.SegmentID]
	s.mu.RUnlock()
	if !ok {
		return TypeDescriptor{}, fmt.Errorf("authoritative vector segment %s not found", location.SegmentID)
	}
	return segment.Header().Descriptor(), nil
}

func (s *Store) Read(location Location) ([]byte, error) {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, errors.New("authoritative vector store is closed")
	}
	segment, ok := s.segments[location.SegmentID]
	s.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("authoritative vector segment %s not found", location.SegmentID)
	}
	return segment.Read(location.Slot)
}

func (s *Store) VerifyAll() error {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return errors.New("authoritative vector store is closed")
	}
	segments := make([]*Segment, 0, len(s.segments))
	for _, segment := range s.segments {
		segments = append(segments, segment)
	}
	s.mu.RUnlock()
	for _, segment := range segments {
		if err := segment.Verify(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) SealSegment(id SegmentID) error {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return errors.New("authoritative vector store is closed")
	}
	segment, ok := s.segments[id]
	s.mu.RUnlock()
	if !ok {
		return fmt.Errorf("authoritative vector segment %s not found", id)
	}
	return segment.Seal()
}

func (s *Store) RetireSegment(id SegmentID) error {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return errors.New("authoritative vector store is closed")
	}
	segment, ok := s.segments[id]
	s.mu.RUnlock()
	if !ok {
		return fmt.Errorf("authoritative vector segment %s not found", id)
	}
	return segment.Retire()
}

func (s *Store) SegmentIDs() []SegmentID {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]SegmentID, 0, len(s.segments))
	for id := range s.segments {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func (s *Store) DeleteRetiredSegment(id SegmentID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("authoritative vector store is closed")
	}
	segment, ok := s.segments[id]
	if !ok {
		return fmt.Errorf("authoritative vector segment %s not found", id)
	}
	if s.pins[id] != 0 {
		return errors.New("authoritative vector segment is pinned")
	}
	if segment.Manifest().State != SegmentStateRetired {
		return errors.New("only RETIRED authoritative vector segments may be deleted")
	}
	if err := segment.Close(); err != nil {
		return err
	}
	if err := os.Remove(s.segmentPath(id)); err != nil {
		return err
	}
	if err := os.Remove(s.manifestPath(id)); err != nil {
		return err
	}
	delete(s.segments, id)
	delete(s.pins, id)
	directory, err := os.Open(s.directory)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func (s *Store) createSegmentLocked(descriptor TypeDescriptor) (*Segment, error) {
	id := SegmentID(uuid.NewString())
	header, err := NewSegmentHeader(id, descriptor, s.targetSegmentBytes, s.checksumBlockSize)
	if err != nil {
		return nil, err
	}
	segment, err := createSegment(s.segmentPath(id), s.manifestPath(id), header)
	if err != nil {
		return nil, err
	}
	s.segments[id] = segment
	return segment, nil
}

func (s *Store) writableSegmentLocked(descriptor TypeDescriptor) (*Segment, error) {
	ids := make([]SegmentID, 0, len(s.segments))
	for id := range s.segments {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		segment := s.segments[id]
		segment.mu.RLock()
		matches := segment.manifest.State == SegmentStateWritable && segment.header.Descriptor() == descriptor
		full := matches && segment.slotCount >= segment.header.SlotCapacity
		segment.mu.RUnlock()
		if !matches {
			continue
		}
		if full {
			if err := segment.Seal(); err != nil {
				return nil, err
			}
			continue
		}
		return segment, nil
	}
	return nil, nil
}

func (s *Store) segmentPath(id SegmentID) string {
	return filepath.Join(s.directory, string(id)+".vec")
}

func (s *Store) manifestPath(id SegmentID) string {
	return filepath.Join(s.directory, string(id)+".manifest.json")
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var first error
	for _, segment := range s.segments {
		if err := segment.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (s *Store) NewReadHandle(revision uint64, mappings map[embeddingmodel.EmbeddingID]Location) (*ReadHandle, error) {
	if revision == 0 {
		return nil, errors.New("vector read handle revision must be nonzero")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errors.New("authoritative vector store is closed")
	}
	copied := make(map[embeddingmodel.EmbeddingID]Location, len(mappings))
	pinned := make(map[SegmentID]struct{})
	for id, location := range mappings {
		if _, err := uuid.Parse(string(id)); err != nil {
			return nil, errors.New("embedding mapping identity must be a UUID")
		}
		segment, ok := s.segments[location.SegmentID]
		if !ok {
			return nil, fmt.Errorf("authoritative vector segment %s not found", location.SegmentID)
		}
		segment.mu.RLock()
		committed := location.Slot < segment.manifest.SlotCount
		segment.mu.RUnlock()
		if !committed {
			return nil, fmt.Errorf("authoritative vector slot %d is outside segment %s committed watermark", location.Slot, location.SegmentID)
		}
		copied[id] = location
		pinned[location.SegmentID] = struct{}{}
	}
	for id := range pinned {
		s.pins[id]++
	}
	return &ReadHandle{store: s, revision: revision, mappings: copied, pinned: pinned}, nil
}

func (s *Store) releasePins(pinned map[SegmentID]struct{}) {
	s.mu.Lock()
	retire := make([]SegmentID, 0)
	for id := range pinned {
		if s.pins[id] <= 1 {
			delete(s.pins, id)
			if _, pending := s.retirePending[id]; pending {
				delete(s.retirePending, id)
				retire = append(retire, id)
			}
		} else {
			s.pins[id]--
		}
	}
	s.mu.Unlock()
	if len(retire) > 0 {
		_, _ = s.RetireSegments(retire)
	}
}
