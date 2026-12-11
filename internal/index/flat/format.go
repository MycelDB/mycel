package flat

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

const (
	FormatVersion      = uint32(1)
	FormatName         = "MYCLFLT1"
	fixedHeaderLength  = 96
	entryLength        = 16
	MaximumHeaderBytes = 64 << 10
	MaximumEntries     = 16_000_000
	MaximumFileBytes   = 1 << 30
)

var (
	magic              = [8]byte{'M', 'Y', 'C', 'L', 'F', 'L', 'T', '1'}
	ErrInvalidFormat   = errors.New("flat index: invalid format")
	ErrUnsupported     = errors.New("flat index: unsupported format")
	ErrChecksum        = errors.New("flat index: checksum mismatch")
	ErrDuplicateEntry  = errors.New("flat index: duplicate embedding identity")
	ErrUnsortedEntries = errors.New("flat index: embedding identities are not sorted")
)

type Header struct {
	Version                  uint32                               `json:"version"`
	GenerationID             indexmodel.IndexGenerationID         `json:"generation_id"`
	IndexVersionID           indexmodel.IndexVersionID            `json:"index_version_id"`
	PartitionID              indexmodel.IndexPartitionID          `json:"partition_id"`
	PartitionKey             string                               `json:"partition_key"`
	NodeID                   uint64                               `json:"node_id"`
	BuildEpoch               uint64                               `json:"build_epoch"`
	Algorithm                indexmodel.Algorithm                 `json:"algorithm"`
	BuildRevision            uint64                               `json:"build_revision"`
	AppliedRevision          uint64                               `json:"applied_revision"`
	DurableRevision          uint64                               `json:"durable_revision"`
	EmbeddingTypeID          string                               `json:"embedding_type_id"`
	EmbeddingTypeFingerprint string                               `json:"embedding_type_fingerprint"`
	ConfigurationFingerprint string                               `json:"configuration_fingerprint"`
	SecurityPopulation       indexmodel.SecurityPopulationBinding `json:"security_population"`
	EntryCount               uint64                               `json:"entry_count"`
	CreateTime               time.Time                            `json:"create_time"`
}

type Metadata struct {
	Bytes         uint64
	SHA256        string
	HeaderSHA256  string
	EntriesSHA256 string
}

type Reader struct {
	file          *os.File
	header        Header
	entriesOffset int64
}

func WriteFile(ctx context.Context, path string, header Header, embeddingIDs []string) (Metadata, error) {
	if err := ctx.Err(); err != nil {
		return Metadata{}, err
	}
	entries, err := canonicalEntries(embeddingIDs)
	if err != nil {
		return Metadata{}, err
	}
	header.EntryCount = uint64(len(entries))
	if err := header.Validate(); err != nil {
		return Metadata{}, err
	}
	headerPayload, err := json.Marshal(header)
	if err != nil {
		return Metadata{}, err
	}
	if len(headerPayload) > MaximumHeaderBytes {
		return Metadata{}, fmt.Errorf("%w: header exceeds %d bytes", ErrInvalidFormat, MaximumHeaderBytes)
	}
	entriesPayload := make([]byte, len(entries)*entryLength)
	for index, id := range entries {
		copy(entriesPayload[index*entryLength:(index+1)*entryLength], id[:])
	}
	if uint64(fixedHeaderLength+len(headerPayload)+len(entriesPayload)) > MaximumFileBytes {
		return Metadata{}, fmt.Errorf("%w: file exceeds %d bytes", ErrInvalidFormat, MaximumFileBytes)
	}
	headerDigest := sha256.Sum256(headerPayload)
	entriesDigest := sha256.Sum256(entriesPayload)
	prefix := make([]byte, fixedHeaderLength)
	copy(prefix[:8], magic[:])
	binary.LittleEndian.PutUint32(prefix[8:12], FormatVersion)
	binary.LittleEndian.PutUint32(prefix[12:16], uint32(len(headerPayload)))
	binary.LittleEndian.PutUint64(prefix[16:24], uint64(len(entries)))
	binary.LittleEndian.PutUint64(prefix[24:32], uint64(len(entriesPayload)))
	copy(prefix[32:64], headerDigest[:])
	copy(prefix[64:96], entriesDigest[:])

	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return Metadata{}, err
	}
	ok := false
	defer func() {
		_ = file.Close()
		if !ok {
			_ = os.Remove(path)
		}
	}()
	whole := sha256.New()
	writer := io.MultiWriter(file, whole)
	for _, payload := range [][]byte{prefix, headerPayload, entriesPayload} {
		if err := ctx.Err(); err != nil {
			return Metadata{}, err
		}
		if _, err := writer.Write(payload); err != nil {
			return Metadata{}, err
		}
	}
	if err := file.Sync(); err != nil {
		return Metadata{}, err
	}
	if err := file.Close(); err != nil {
		return Metadata{}, err
	}
	ok = true
	return Metadata{
		Bytes: uint64(fixedHeaderLength + len(headerPayload) + len(entriesPayload)), SHA256: hex.EncodeToString(whole.Sum(nil)),
		HeaderSHA256: hex.EncodeToString(headerDigest[:]), EntriesSHA256: hex.EncodeToString(entriesDigest[:]),
	}, nil
}

func Open(ctx context.Context, path string) (*Reader, Metadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, Metadata{}, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, Metadata{}, err
	}
	reader, metadata, err := validateOpenFile(ctx, file)
	if err != nil {
		_ = file.Close()
		return nil, Metadata{}, err
	}
	return reader, metadata, nil
}

func (r *Reader) Header() Header { return r.header }

func (r *Reader) Count() uint64 { return r.header.EntryCount }

func (r *Reader) Entry(index uint64) (string, error) {
	if r == nil || r.file == nil {
		return "", errors.New("flat index: reader is closed")
	}
	if index >= r.header.EntryCount {
		return "", io.EOF
	}
	var raw [entryLength]byte
	if _, err := r.file.ReadAt(raw[:], r.entriesOffset+int64(index*entryLength)); err != nil {
		return "", err
	}
	id, err := uuid.FromBytes(raw[:])
	if err != nil {
		return "", fmt.Errorf("%w: invalid embedding identity", ErrInvalidFormat)
	}
	return id.String(), nil
}

func (r *Reader) Iterate(ctx context.Context, visit func(string) error) error {
	if visit == nil {
		return errors.New("flat index: visitor is required")
	}
	for index := uint64(0); index < r.Count(); index++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		id, err := r.Entry(index)
		if err != nil {
			return err
		}
		if err := visit(id); err != nil {
			return err
		}
	}
	return nil
}

func (r *Reader) Close() error {
	if r == nil || r.file == nil {
		return nil
	}
	err := r.file.Close()
	r.file = nil
	return err
}

func (h Header) Validate() error {
	if h.Version != FormatVersion {
		return fmt.Errorf("%w: version %d", ErrUnsupported, h.Version)
	}
	if _, err := uuid.Parse(string(h.GenerationID)); err != nil {
		return fmt.Errorf("%w: generation id", ErrInvalidFormat)
	}
	if _, err := uuid.Parse(string(h.IndexVersionID)); err != nil {
		return fmt.Errorf("%w: index version id", ErrInvalidFormat)
	}
	partitionKey := strings.TrimSpace(h.PartitionKey)
	if partitionKey == "" {
		partitionKey = indexmodel.SinglePartitionKey
	}
	if h.PartitionID != indexmodel.StablePartitionID(h.IndexVersionID, partitionKey) || h.GenerationID != indexmodel.StableGenerationID(h.IndexVersionID, partitionKey, h.NodeID, h.BuildEpoch, h.Algorithm) {
		return fmt.Errorf("%w: stable generation identity mismatch", ErrInvalidFormat)
	}
	if h.NodeID == 0 || h.BuildEpoch == 0 || h.Algorithm != indexmodel.AlgorithmFlat || h.BuildRevision == 0 || h.AppliedRevision < h.BuildRevision || h.DurableRevision > h.AppliedRevision || h.DurableRevision == 0 {
		return fmt.Errorf("%w: generation configuration or revisions", ErrInvalidFormat)
	}
	if _, err := uuid.Parse(strings.TrimSpace(h.EmbeddingTypeID)); err != nil || !digest(h.EmbeddingTypeFingerprint) || !digest(h.ConfigurationFingerprint) {
		return fmt.Errorf("%w: embedding or configuration contract", ErrInvalidFormat)
	}
	if _, err := uuid.Parse(string(h.SecurityPopulation.SecurityPopulationID)); err != nil {
		return fmt.Errorf("%w: security population id", ErrInvalidFormat)
	}
	if _, err := uuid.Parse(string(h.SecurityPopulation.SecurityPopulationVersionID)); err != nil || !digest(h.SecurityPopulation.MembershipPolicyFingerprint) {
		return fmt.Errorf("%w: security population version", ErrInvalidFormat)
	}
	if h.EntryCount > MaximumEntries || h.CreateTime.IsZero() {
		return fmt.Errorf("%w: entry count or create time", ErrInvalidFormat)
	}
	return nil
}

func validateOpenFile(ctx context.Context, file *os.File) (*Reader, Metadata, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, Metadata{}, err
	}
	if info.Size() < fixedHeaderLength || info.Size() > MaximumFileBytes {
		return nil, Metadata{}, fmt.Errorf("%w: invalid file length %d", ErrInvalidFormat, info.Size())
	}
	prefix := make([]byte, fixedHeaderLength)
	if _, err := io.ReadFull(file, prefix); err != nil {
		return nil, Metadata{}, err
	}
	if !bytes.Equal(prefix[:8], magic[:]) {
		return nil, Metadata{}, fmt.Errorf("%w: magic", ErrInvalidFormat)
	}
	if version := binary.LittleEndian.Uint32(prefix[8:12]); version != FormatVersion {
		return nil, Metadata{}, fmt.Errorf("%w: version %d", ErrUnsupported, version)
	}
	headerLength := binary.LittleEndian.Uint32(prefix[12:16])
	entryCount := binary.LittleEndian.Uint64(prefix[16:24])
	entriesLength := binary.LittleEndian.Uint64(prefix[24:32])
	if headerLength == 0 || headerLength > MaximumHeaderBytes || entryCount > MaximumEntries || entriesLength != entryCount*entryLength {
		return nil, Metadata{}, fmt.Errorf("%w: section lengths", ErrInvalidFormat)
	}
	wantSize := int64(fixedHeaderLength) + int64(headerLength) + int64(entriesLength)
	if info.Size() != wantSize {
		return nil, Metadata{}, fmt.Errorf("%w: file length %d want %d", ErrInvalidFormat, info.Size(), wantSize)
	}
	var headerDigest [32]byte
	copy(headerDigest[:], prefix[32:64])
	var entriesDigest [32]byte
	copy(entriesDigest[:], prefix[64:96])
	headerPayload := make([]byte, headerLength)
	if _, err := io.ReadFull(file, headerPayload); err != nil {
		return nil, Metadata{}, err
	}
	if got := sha256.Sum256(headerPayload); got != headerDigest {
		return nil, Metadata{}, fmt.Errorf("%w: header", ErrChecksum)
	}
	var header Header
	decoder := json.NewDecoder(bytes.NewReader(headerPayload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&header); err != nil {
		return nil, Metadata{}, fmt.Errorf("%w: decode header: %v", ErrInvalidFormat, err)
	}
	if err := requireJSONEOF(decoder); err != nil {
		return nil, Metadata{}, fmt.Errorf("%w: decode header: %v", ErrInvalidFormat, err)
	}
	if err := header.Validate(); err != nil {
		return nil, Metadata{}, err
	}
	if header.EntryCount != entryCount {
		return nil, Metadata{}, fmt.Errorf("%w: entry count mismatch", ErrInvalidFormat)
	}
	entriesOffset := int64(fixedHeaderLength + int(headerLength))
	if _, err := file.Seek(entriesOffset, io.SeekStart); err != nil {
		return nil, Metadata{}, err
	}
	hasher := sha256.New()
	if err := validateEntryStream(ctx, io.TeeReader(io.LimitReader(file, int64(entriesLength)), hasher), entryCount); err != nil {
		return nil, Metadata{}, err
	}
	if !bytes.Equal(hasher.Sum(nil), entriesDigest[:]) {
		return nil, Metadata{}, fmt.Errorf("%w: entries", ErrChecksum)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, Metadata{}, err
	}
	whole := sha256.New()
	if _, err := io.Copy(whole, contextReader{ctx: ctx, reader: file}); err != nil {
		return nil, Metadata{}, err
	}
	return &Reader{file: file, header: header, entriesOffset: entriesOffset}, Metadata{
		Bytes: uint64(info.Size()), SHA256: hex.EncodeToString(whole.Sum(nil)), HeaderSHA256: hex.EncodeToString(headerDigest[:]), EntriesSHA256: hex.EncodeToString(entriesDigest[:]),
	}, nil
}

func validateEntryStream(ctx context.Context, reader io.Reader, count uint64) error {
	var previous [entryLength]byte
	for index := uint64(0); index < count; index++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var current [entryLength]byte
		if _, err := io.ReadFull(reader, current[:]); err != nil {
			return err
		}
		if _, err := uuid.FromBytes(current[:]); err != nil {
			return fmt.Errorf("%w: invalid embedding identity", ErrInvalidFormat)
		}
		if index != 0 {
			comparison := bytes.Compare(previous[:], current[:])
			if comparison == 0 {
				return ErrDuplicateEntry
			}
			if comparison > 0 {
				return ErrUnsortedEntries
			}
		}
		previous = current
	}
	return nil
}

func canonicalEntries(values []string) ([][entryLength]byte, error) {
	if len(values) > MaximumEntries {
		return nil, fmt.Errorf("%w: entry count exceeds %d", ErrInvalidFormat, MaximumEntries)
	}
	entries := make([][entryLength]byte, 0, len(values))
	for _, value := range values {
		id, err := uuid.Parse(strings.TrimSpace(value))
		if err != nil || id == uuid.Nil {
			return nil, fmt.Errorf("%w: embedding identity must be a UUID", ErrInvalidFormat)
		}
		var raw [entryLength]byte
		copy(raw[:], id[:])
		entries = append(entries, raw)
	}
	sort.Slice(entries, func(i, j int) bool { return bytes.Compare(entries[i][:], entries[j][:]) < 0 })
	for index := 1; index < len(entries); index++ {
		if entries[index] == entries[index-1] {
			return nil, ErrDuplicateEntry
		}
	}
	return entries, nil
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextReader) Read(payload []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(payload)
}

func requireJSONEOF(decoder *json.Decoder) error {
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("trailing JSON value")
		}
		return err
	}
	return nil
}

func digest(value string) bool {
	decoded, err := hex.DecodeString(strings.TrimSpace(value))
	return err == nil && len(decoded) == sha256.Size
}
