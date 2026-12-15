package merge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/encryption"
	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
	lexicalstatistics "github.com/myceldb/mycel/internal/search/lexical/statistics"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

const (
	ManifestFormatVersion   = uint16(1)
	MaximumManifestSegments = 4096
	manifestFormatVersion   = ManifestFormatVersion
	maximumManifestBytes    = int64(16 << 20)
)

type SegmentReference struct {
	SegmentID       string `json:"segment_id"`
	FileName        string `json:"file_name"`
	SHA256          string `json:"sha256"`
	PlaintextSHA256 string `json:"plaintext_sha256"`
	Bytes           uint64 `json:"bytes"`
	Encrypted       bool   `json:"encrypted"`
}

type Manifest struct {
	FormatVersion     uint16                   `json:"format_version"`
	GenerationID      string                   `json:"generation_id"`
	IndexVersionID    string                   `json:"index_version_id"`
	Binding           lexicaltarget.Binding    `json:"binding"`
	SourceRevision    uint64                   `json:"source_revision"`
	PredecessorDigest string                   `json:"predecessor_digest,omitempty"`
	Segments          []SegmentReference       `json:"segments"`
	Statistics        lexicaltarget.Statistics `json:"statistics"`
	ContentDigest     string                   `json:"content_digest"`
	Digest            string                   `json:"digest"`
}

type currentPointer struct {
	FormatVersion uint16 `json:"format_version"`
	ManifestFile  string `json:"manifest_file"`
	Digest        string `json:"digest"`
}

type Store struct {
	mu             sync.Mutex
	indexDirectory string
	manifestDir    string
	indexVersionID string
	binding        lexicaltarget.Binding
	encryption     *encryption.Service
	current        *Manifest
	pins           map[string]int
	fault          func(string) error
}

type StoreOptions struct {
	Encryption *encryption.Service
}

type PinnedGeneration struct {
	store    *Store
	Manifest Manifest
	Readers  []*lexicaltarget.Reader
	once     sync.Once
}

func OpenStore(ctx context.Context, dataRoot, indexVersionID string, binding lexicaltarget.Binding) (*Store, error) {
	return OpenStoreWithOptions(ctx, dataRoot, indexVersionID, binding, StoreOptions{})
}

func OpenStoreWithOptions(ctx context.Context, dataRoot, indexVersionID string, binding lexicaltarget.Binding, options StoreOptions) (*Store, error) {
	id, err := uuid.Parse(indexVersionID)
	if err != nil || id == uuid.Nil {
		return nil, ErrIncompatible
	}
	binding = binding.Normalized()
	if err := binding.Validate(); err != nil {
		return nil, err
	}
	indexDirectory := filepath.Join(dataRoot, filepath.FromSlash(lexicalsegment.TargetRoot), id.String())
	manifestDir := filepath.Join(indexDirectory, "manifests")
	for _, directory := range []string{indexDirectory, manifestDir} {
		if err := ensurePrivateDirectory(directory); err != nil {
			return nil, err
		}
	}
	store := &Store{indexDirectory: indexDirectory, manifestDir: manifestDir, indexVersionID: id.String(), binding: binding, encryption: options.Encryption, pins: make(map[string]int)}
	if err := store.Recover(ctx); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *Store) PublishSegment(ctx context.Context, input lexicaltarget.BuildInput) (SegmentReference, lexicaltarget.Statistics, error) {
	if s == nil {
		return SegmentReference{}, lexicaltarget.Statistics{}, ErrCorrupt
	}
	if canonicalUUID(input.IndexVersionID) != s.indexVersionID || input.Binding.Normalized() != s.binding {
		return SegmentReference{}, lexicaltarget.Statistics{}, ErrIncompatible
	}
	segmentID := canonicalUUID(input.SegmentID)
	if segmentID == "" {
		return SegmentReference{}, lexicaltarget.Statistics{}, ErrCorrupt
	}
	plaintext, metadata, err := lexicaltarget.BuildBytes(ctx, input)
	if err != nil {
		return SegmentReference{}, lexicaltarget.Statistics{}, err
	}
	payload := plaintext
	encrypted := false
	if s.encryption != nil && s.encryption.Enabled() {
		payload, err = s.encryption.EncryptRecord(ctx, plaintext, s.segmentAAD(segmentID))
		if err != nil {
			return SegmentReference{}, lexicaltarget.Statistics{}, err
		}
		encrypted = true
	}
	payloadDigest := sha256.Sum256(payload)
	reference := SegmentReference{SegmentID: segmentID, FileName: segmentID + ".mycllex", SHA256: hex.EncodeToString(payloadDigest[:]), PlaintextSHA256: metadata.SHA256, Bytes: uint64(len(payload)), Encrypted: encrypted}
	temporaryPath := filepath.Join(s.indexDirectory, "."+segmentID+".tmp-"+uuid.NewString())
	if err := writePrivateFile(ctx, temporaryPath, payload); err != nil {
		return SegmentReference{}, lexicaltarget.Statistics{}, err
	}
	finalPath := filepath.Join(s.indexDirectory, reference.FileName)
	if err := renameManifestNoReplace(temporaryPath, finalPath); err != nil {
		_ = os.Remove(temporaryPath)
		return SegmentReference{}, lexicaltarget.Statistics{}, err
	}
	if err := syncDirectory(s.indexDirectory); err != nil {
		return SegmentReference{}, lexicaltarget.Statistics{}, err
	}
	reader, err := s.openSegment(ctx, reference)
	if err != nil {
		return SegmentReference{}, lexicaltarget.Statistics{}, err
	}
	statistics, statisticsErr := reader.Statistics()
	closeErr := reader.Close()
	if err := errors.Join(statisticsErr, closeErr); err != nil {
		return SegmentReference{}, lexicaltarget.Statistics{}, err
	}
	return reference, statistics, nil
}

func (s *Store) Publish(ctx context.Context, manifest Manifest, expectedPredecessorDigest string) (Manifest, error) {
	if s == nil {
		return Manifest{}, ErrCorrupt
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Manifest{}, err
	}
	currentDigest := ""
	if s.current != nil {
		currentDigest = s.current.Digest
	}
	if strings.ToLower(strings.TrimSpace(expectedPredecessorDigest)) != currentDigest {
		return Manifest{}, ErrConflict
	}
	manifest.FormatVersion = manifestFormatVersion
	manifest.IndexVersionID = s.indexVersionID
	manifest.Binding = s.binding
	manifest.SourceRevision = s.binding.SourceRevision
	manifest.PredecessorDigest = currentDigest
	normalized, err := s.validateManifest(ctx, manifest, false)
	if err != nil {
		return Manifest{}, err
	}
	manifest = normalized
	manifestFile := manifest.GenerationID + ".json"
	finalPath := filepath.Join(s.manifestDir, manifestFile)
	temporaryPath := filepath.Join(s.manifestDir, "."+manifest.GenerationID+".tmp-"+uuid.NewString())
	payload, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return Manifest{}, err
	}
	payload = append(payload, '\n')
	if err := writePrivateFile(ctx, temporaryPath, payload); err != nil {
		return Manifest{}, err
	}
	if err := s.inject("manifest-fsynced"); err != nil {
		_ = os.Remove(temporaryPath)
		return Manifest{}, err
	}
	if err := renameManifestNoReplace(temporaryPath, finalPath); err != nil {
		_ = os.Remove(temporaryPath)
		return Manifest{}, err
	}
	if err := syncDirectory(s.manifestDir); err != nil {
		return Manifest{}, err
	}
	if err := s.inject("manifest-renamed"); err != nil {
		return Manifest{}, err
	}
	pointer := currentPointer{FormatVersion: manifestFormatVersion, ManifestFile: manifestFile, Digest: manifest.Digest}
	pointerPayload, _ := json.Marshal(pointer)
	pointerPayload = append(pointerPayload, '\n')
	pointerTemporary := filepath.Join(s.indexDirectory, ".CURRENT.tmp-"+uuid.NewString())
	if err := writePrivateFile(ctx, pointerTemporary, pointerPayload); err != nil {
		return Manifest{}, err
	}
	if err := s.inject("pointer-fsynced"); err != nil {
		_ = os.Remove(pointerTemporary)
		return Manifest{}, err
	}
	if err := os.Rename(pointerTemporary, filepath.Join(s.indexDirectory, "CURRENT")); err != nil {
		_ = os.Remove(pointerTemporary)
		return Manifest{}, err
	}
	if err := syncDirectory(s.indexDirectory); err != nil {
		return Manifest{}, err
	}
	s.current = cloneManifest(manifest)
	if err := s.inject("pointer-renamed"); err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

func (s *Store) Recover(ctx context.Context) error {
	if s == nil {
		return ErrCorrupt
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, directory := range []string{s.indexDirectory, s.manifestDir} {
		entries, err := os.ReadDir(directory)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if strings.Contains(entry.Name(), ".tmp-") {
				_ = os.Remove(filepath.Join(directory, entry.Name()))
			}
		}
	}
	pointerPath := filepath.Join(s.indexDirectory, "CURRENT")
	payload, err := readPrivateFile(pointerPath, maximumManifestBytes)
	if errors.Is(err, os.ErrNotExist) {
		s.current = nil
		return s.reclaimLocked()
	}
	if err != nil {
		return err
	}
	var pointer currentPointer
	if err := decodeStrictJSON(payload, &pointer); err != nil || pointer.FormatVersion != manifestFormatVersion || filepath.Base(pointer.ManifestFile) != pointer.ManifestFile || !validDigest(pointer.Digest) {
		return ErrCorrupt
	}
	manifest, err := s.readManifest(ctx, filepath.Join(s.manifestDir, pointer.ManifestFile))
	if err != nil {
		return err
	}
	if manifest.Digest != pointer.Digest {
		return ErrCorrupt
	}
	s.current = &manifest
	return s.reclaimLocked()
}

// AdvanceBinding moves one open store to a newer source fence while retaining
// its in-process generation pins. Immutable population and plan bindings cannot
// change; callers must publish a replacement generation before serving the new
// source revision.
func (s *Store) AdvanceBinding(binding lexicaltarget.Binding) error {
	if s == nil {
		return ErrCorrupt
	}
	binding = binding.Normalized()
	if err := binding.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.binding.CompatiblePopulation(binding) || binding.SourceRevision < s.binding.SourceRevision {
		return ErrIncompatible
	}
	if s.current != nil && !s.current.Binding.Normalized().CompatibleAtOrBefore(binding) {
		return ErrIncompatible
	}
	s.binding = binding
	return nil
}

func (s *Store) Current() (Manifest, bool) {
	if s == nil {
		return Manifest{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current == nil {
		return Manifest{}, false
	}
	return *cloneManifest(*s.current), true
}

func (s *Store) Pin(ctx context.Context) (*PinnedGeneration, error) {
	if s == nil {
		return nil, ErrCorrupt
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current == nil {
		return nil, ErrCorrupt
	}
	manifest := cloneManifest(*s.current)
	readers := make([]*lexicaltarget.Reader, 0, len(manifest.Segments))
	for _, segment := range manifest.Segments {
		reader, err := s.openSegmentAt(ctx, segment, manifest.Binding)
		if err != nil {
			for _, opened := range readers {
				_ = opened.Close()
			}
			return nil, err
		}
		readers = append(readers, reader)
	}
	s.pins[manifest.Digest]++
	return &PinnedGeneration{store: s, Manifest: *manifest, Readers: readers}, nil
}

func (p *PinnedGeneration) Close() error {
	if p == nil {
		return nil
	}
	var result error
	p.once.Do(func() {
		for _, reader := range p.Readers {
			result = errors.Join(result, reader.Close())
		}
		p.store.mu.Lock()
		defer p.store.mu.Unlock()
		if p.store.pins[p.Manifest.Digest] <= 1 {
			delete(p.store.pins, p.Manifest.Digest)
		} else {
			p.store.pins[p.Manifest.Digest]--
		}
	})
	return result
}

func (s *Store) Reclaim() error {
	if s == nil {
		return ErrCorrupt
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reclaimLocked()
}

func (s *Store) reclaimLocked() error {
	entries, err := os.ReadDir(s.manifestDir)
	if err != nil {
		return err
	}
	retained := make(map[string]struct{})
	if s.current != nil {
		retained[s.current.Digest] = struct{}{}
	}
	for digest := range s.pins {
		retained[digest] = struct{}{}
	}
	retainedSegments := make(map[string]struct{})
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		path := filepath.Join(s.manifestDir, entry.Name())
		payload, readErr := readPrivateFile(path, maximumManifestBytes)
		var manifest Manifest
		decodeErr := decodeStrictJSON(payload, &manifest)
		digest := strings.ToLower(strings.TrimSpace(manifest.Digest))
		_, keep := retained[digest]
		if keep {
			if readErr != nil || decodeErr != nil {
				return ErrCorrupt
			}
			validated, err := s.validateManifest(context.Background(), manifest, true)
			if err != nil {
				return err
			}
			for _, segment := range validated.Segments {
				retainedSegments[segment.FileName] = struct{}{}
			}
			continue
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	segmentEntries, err := os.ReadDir(s.indexDirectory)
	if err != nil {
		return err
	}
	for _, entry := range segmentEntries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".mycllex" {
			continue
		}
		if _, keep := retainedSegments[entry.Name()]; keep {
			continue
		}
		if err := os.Remove(filepath.Join(s.indexDirectory, entry.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return errors.Join(syncDirectory(s.manifestDir), syncDirectory(s.indexDirectory))
}

func (s *Store) readManifest(ctx context.Context, path string) (Manifest, error) {
	payload, err := readPrivateFile(path, maximumManifestBytes)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Manifest{}, ErrCorrupt
		}
		return Manifest{}, err
	}
	var manifest Manifest
	if err := decodeStrictJSON(payload, &manifest); err != nil {
		return Manifest{}, ErrCorrupt
	}
	return s.validateManifest(ctx, manifest, true)
}

func (s *Store) validateManifest(ctx context.Context, manifest Manifest, requireDigest bool) (Manifest, error) {
	manifestBinding := manifest.Binding.Normalized()
	bindingCompatible := manifestBinding == s.binding
	if requireDigest {
		bindingCompatible = manifestBinding.CompatibleAtOrBefore(s.binding)
	}
	if manifest.FormatVersion != manifestFormatVersion || canonicalUUID(manifest.GenerationID) == "" || canonicalUUID(manifest.IndexVersionID) != s.indexVersionID || !bindingCompatible || manifest.SourceRevision != manifestBinding.SourceRevision || len(manifest.Segments) == 0 || len(manifest.Segments) > MaximumManifestSegments {
		return Manifest{}, ErrIncompatible
	}
	manifest.GenerationID = canonicalUUID(manifest.GenerationID)
	manifest.IndexVersionID = s.indexVersionID
	manifest.Binding = manifestBinding
	manifest.PredecessorDigest = strings.ToLower(strings.TrimSpace(manifest.PredecessorDigest))
	if manifest.PredecessorDigest != "" && !validDigest(manifest.PredecessorDigest) {
		return Manifest{}, ErrCorrupt
	}
	manifest.Segments = append([]SegmentReference(nil), manifest.Segments...)
	sort.Slice(manifest.Segments, func(i, j int) bool { return uuidLess(manifest.Segments[i].SegmentID, manifest.Segments[j].SegmentID) })
	seenSegments := make(map[string]struct{}, len(manifest.Segments))
	accumulator, err := lexicalstatistics.New(manifestBinding)
	if err != nil {
		return Manifest{}, err
	}
	seenDocuments := make(map[string]struct{})
	for index := range manifest.Segments {
		if err := ctx.Err(); err != nil {
			return Manifest{}, err
		}
		segmentID := canonicalUUID(manifest.Segments[index].SegmentID)
		if segmentID == "" || manifest.Segments[index].FileName != segmentID+".mycllex" || !validDigest(manifest.Segments[index].SHA256) || !validDigest(manifest.Segments[index].PlaintextSHA256) || manifest.Segments[index].Bytes == 0 {
			return Manifest{}, ErrCorrupt
		}
		if _, duplicate := seenSegments[segmentID]; duplicate {
			return Manifest{}, ErrCorrupt
		}
		seenSegments[segmentID] = struct{}{}
		manifest.Segments[index].SegmentID = segmentID
		manifest.Segments[index].SHA256 = strings.ToLower(manifest.Segments[index].SHA256)
		manifest.Segments[index].PlaintextSHA256 = strings.ToLower(manifest.Segments[index].PlaintextSHA256)
		reader, err := s.openSegmentAt(ctx, manifest.Segments[index], manifestBinding)
		if err != nil {
			return Manifest{}, err
		}
		snapshot, snapshotErr := reader.Snapshot()
		closeErr := reader.Close()
		if err := errors.Join(snapshotErr, closeErr); err != nil {
			return Manifest{}, err
		}
		contributions, err := lexicalstatistics.Contributions(snapshot)
		if err != nil {
			return Manifest{}, err
		}
		for _, contribution := range contributions {
			if _, duplicate := seenDocuments[contribution.DocumentID]; duplicate {
				return Manifest{}, ErrIncompatible
			}
			seenDocuments[contribution.DocumentID] = struct{}{}
			contribution.Binding = manifestBinding
			if err := accumulator.Apply(contribution); err != nil {
				return Manifest{}, err
			}
		}
	}
	manifest.Statistics.Binding = manifest.Statistics.Binding.Normalized()
	if !statisticsEqual(manifest.Statistics, accumulator.Snapshot()) {
		return Manifest{}, ErrIncompatible
	}
	providedContentDigest := strings.ToLower(strings.TrimSpace(manifest.ContentDigest))
	providedDigest := strings.ToLower(strings.TrimSpace(manifest.Digest))
	manifest.ContentDigest = ""
	manifest.Digest = ""
	type contentSegment struct {
		SegmentID       string `json:"segment_id"`
		PlaintextSHA256 string `json:"plaintext_sha256"`
	}
	type generationContent struct {
		FormatVersion  uint16                   `json:"format_version"`
		GenerationID   string                   `json:"generation_id"`
		IndexVersionID string                   `json:"index_version_id"`
		Binding        lexicaltarget.Binding    `json:"binding"`
		SourceRevision uint64                   `json:"source_revision"`
		Segments       []contentSegment         `json:"segments"`
		Statistics     lexicaltarget.Statistics `json:"statistics"`
	}
	content := generationContent{FormatVersion: manifest.FormatVersion, GenerationID: manifest.GenerationID, IndexVersionID: manifest.IndexVersionID, Binding: manifest.Binding, SourceRevision: manifest.SourceRevision, Statistics: manifest.Statistics, Segments: make([]contentSegment, len(manifest.Segments))}
	for index, segment := range manifest.Segments {
		content.Segments[index] = contentSegment{SegmentID: segment.SegmentID, PlaintextSHA256: segment.PlaintextSHA256}
	}
	canonicalContent, err := json.Marshal(content)
	if err != nil {
		return Manifest{}, err
	}
	contentDigest := sha256.Sum256(canonicalContent)
	manifest.ContentDigest = hex.EncodeToString(contentDigest[:])
	canonical, err := json.Marshal(manifest)
	if err != nil {
		return Manifest{}, err
	}
	digest := sha256.Sum256(canonical)
	manifest.Digest = hex.EncodeToString(digest[:])
	if requireDigest && (providedContentDigest != manifest.ContentDigest || providedDigest != manifest.Digest) {
		return Manifest{}, ErrCorrupt
	}
	return manifest, nil
}

func (s *Store) openSegment(ctx context.Context, reference SegmentReference) (*lexicaltarget.Reader, error) {
	return s.openSegmentAt(ctx, reference, s.binding)
}

func (s *Store) openSegmentAt(ctx context.Context, reference SegmentReference, aggregateBinding lexicaltarget.Binding) (*lexicaltarget.Reader, error) {
	path := filepath.Join(s.indexDirectory, reference.FileName)
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0o077 != 0 || uint64(info.Size()) != reference.Bytes || reference.Bytes > lexicaltarget.MaximumInMemorySegmentBytes+(1<<20) {
		return nil, ErrCorrupt
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	openedInfo, err := file.Stat()
	if err != nil || !os.SameFile(info, openedInfo) || openedInfo.Size() != info.Size() {
		return nil, ErrCorrupt
	}
	payload := make([]byte, info.Size())
	for offset := 0; offset < len(payload); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := offset + 1<<20
		if end > len(payload) {
			end = len(payload)
		}
		if _, err := io.ReadFull(file, payload[offset:end]); err != nil {
			return nil, ErrCorrupt
		}
		offset = end
	}
	payloadDigest := sha256.Sum256(payload)
	if hex.EncodeToString(payloadDigest[:]) != strings.ToLower(reference.SHA256) {
		return nil, ErrCorrupt
	}
	plaintext := payload
	if reference.Encrypted {
		if s.encryption == nil || !s.encryption.Enabled() || !encryption.IsEnvelope(payload) {
			return nil, ErrIncompatible
		}
		plaintext, err = s.encryption.DecryptRecord(ctx, payload, s.segmentAAD(reference.SegmentID))
		if err != nil {
			return nil, err
		}
	} else if encryption.IsEnvelope(payload) || s.encryption != nil && s.encryption.Enabled() {
		return nil, ErrIncompatible
	}
	plaintextDigest := sha256.Sum256(plaintext)
	if hex.EncodeToString(plaintextDigest[:]) != strings.ToLower(reference.PlaintextSHA256) {
		return nil, ErrCorrupt
	}
	reader, err := lexicaltarget.OpenBytes(plaintext, lexicaltarget.OpenOptions{ExpectedSegmentID: reference.SegmentID, ExpectedIndexVersionID: s.indexVersionID, ExpectedSHA256: reference.PlaintextSHA256})
	if err != nil {
		return nil, err
	}
	statistics, err := reader.Statistics()
	if err != nil || !statistics.Binding.CompatibleAtOrBefore(aggregateBinding) {
		_ = reader.Close()
		if err != nil {
			return nil, err
		}
		return nil, ErrIncompatible
	}
	return reader, nil
}

func (s *Store) segmentAAD(segmentID string) []byte {
	return []byte("mycel-lexical-target-envelope-v1\x00" + s.indexVersionID + "\x00" + segmentID + "\x00" + s.binding.IndexStructuralFingerprint + "\x00" + s.binding.DocumentPlanFingerprint + "\x00" + s.binding.DomainID + "\x00" + s.binding.SecurityPopulationID + "\x00" + s.binding.SecurityPopulationVersionID + "\x00" + s.binding.MembershipPolicyFingerprint)
}

func (s *Store) inject(stage string) error {
	if s.fault != nil {
		return s.fault(stage)
	}
	return nil
}

func readPrivateFile(path string, maximumBytes int64) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0o077 != 0 || info.Size() < 0 || info.Size() > maximumBytes {
		return nil, ErrCorrupt
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	openedInfo, err := file.Stat()
	if err != nil || !os.SameFile(info, openedInfo) || openedInfo.Size() != info.Size() {
		return nil, ErrCorrupt
	}
	payload := make([]byte, info.Size())
	if _, err := io.ReadFull(file, payload); err != nil {
		return nil, ErrCorrupt
	}
	return payload, nil
}

func writePrivateFile(ctx context.Context, path string, payload []byte) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	complete := false
	defer func() {
		_ = file.Close()
		if !complete {
			_ = os.Remove(path)
		}
	}()
	if err := file.Chmod(0o600); err != nil {
		return err
	}
	for offset := 0; offset < len(payload); {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := offset + 1<<20
		if end > len(payload) {
			end = len(payload)
		}
		written, err := file.Write(payload[offset:end])
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
		offset += written
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	complete = true
	return nil
}

func ensurePrivateDirectory(path string) error {
	if err := os.MkdirAll(path, 0o700); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return ErrCorrupt
	}
	return os.Chmod(path, 0o700)
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}

func decodeStrictJSON(payload []byte, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return ErrCorrupt
	}
	return nil
}

func canonicalUUID(value string) string {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return ""
	}
	return id.String()
}

func validDigest(value string) bool {
	value = strings.ToLower(strings.TrimSpace(value))
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size
}

func cloneManifest(value Manifest) *Manifest {
	out := value
	out.Segments = append([]SegmentReference(nil), value.Segments...)
	out.Statistics.Fields = append([]lexicaltarget.FieldStatistics(nil), value.Statistics.Fields...)
	out.Statistics.GlobalTerms = append([]lexicaltarget.TermStatistics(nil), value.Statistics.GlobalTerms...)
	out.Statistics.FieldTerms = append([]lexicaltarget.FieldTermStatistics(nil), value.Statistics.FieldTerms...)
	return &out
}

func statisticsEqual(left, right lexicaltarget.Statistics) bool {
	left.Binding = left.Binding.Normalized()
	right.Binding = right.Binding.Normalized()
	return reflect.DeepEqual(left, right)
}
