package hnsw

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
	"math"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

const (
	LegacyFormatVersion   = uint32(1)
	TopologyFormatVersion = uint32(2)
	FormatVersion         = uint32(3)
	FormatName            = "MYCLHNW1"
	fixedHeaderLength     = 176
	identityLength        = 16
	MaximumHeaderBytes    = 64 << 10
	MaximumEntries        = 16_000_000
	MaximumSegments       = 1_000_000
	MaximumFileBytes      = uint64(8 << 30)
)

type NavigationMode string

const (
	NavigationModeDirectMetric     NavigationMode = "DIRECT_METRIC"
	NavigationModeNormalizedCosine NavigationMode = "NORMALIZED_COSINE"
	NavigationModeMIPSAugmentedL2  NavigationMode = "MIPS_AUGMENTED_L2"
)

var (
	formatMagic      = [8]byte{'M', 'Y', 'C', 'L', 'H', 'N', 'W', '1'}
	ErrInvalidFormat = errors.New("hnsw: invalid format")
	ErrUnsupported   = errors.New("hnsw: unsupported format")
	ErrChecksum      = errors.New("hnsw: checksum mismatch")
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
	Dimensions               uint32                               `json:"dimensions"`
	Metric                   indexmodel.Metric                    `json:"metric"`
	MaximumConnections       uint32                               `json:"maximum_connections"`
	MaximumBaseConnections   uint32                               `json:"maximum_base_connections,omitempty"`
	ConstructionEffort       uint32                               `json:"construction_effort"`
	NavigationMode           NavigationMode                       `json:"navigation_mode,omitempty"`
	NavigationNormalization  float64                              `json:"navigation_normalization,omitempty"`
	NeighborSelectionMode    NeighborSelectionMode                `json:"neighbor_selection_mode,omitempty"`
	CandidateExtension       bool                                 `json:"candidate_extension,omitempty"`
	SegmentID                string                               `json:"segment_id,omitempty"`
	SegmentOrdinal           uint32                               `json:"segment_ordinal,omitempty"`
	SegmentCount             uint32                               `json:"segment_count,omitempty"`
	EntryPoint               uint32                               `json:"entry_point"`
	MaximumLevel             uint8                                `json:"maximum_level"`
	EntryCount               uint64                               `json:"entry_count"`
	CreateTime               time.Time                            `json:"create_time"`
}

type WriteOptions struct {
	NavigationMode NavigationMode
	SegmentOrdinal uint32
	SegmentCount   uint32
}

type Metadata struct {
	Bytes         uint64
	SHA256        string
	HeaderSHA256  string
	IDsSHA256     string
	VectorsSHA256 string
	GraphSHA256   string
}

type Reader struct {
	mu                 sync.RWMutex
	file               *os.File
	header             Header
	nodes              []persistedNode
	vectorsOffset      int64
	vectorBytes        int
	vectorSectionBytes uint64
}

type persistedNode struct {
	id        uuid.UUID
	level     uint8
	neighbors [][]uint32
}

func StableSegmentID(generationID indexmodel.IndexGenerationID, ordinal, count uint32) string {
	generation, err := uuid.Parse(string(generationID))
	if err != nil || generation == uuid.Nil || count == 0 || ordinal >= count {
		return ""
	}
	identity := fmt.Sprintf("hnsw-segment/%d/%d", ordinal, count)
	return uuid.NewSHA1(generation, []byte(identity)).String()
}

func WriteFile(ctx context.Context, path string, header Header, graph *Graph) (Metadata, error) {
	return WriteSegmentFile(ctx, path, header, graph, WriteOptions{})
}

func WriteSegmentFile(ctx context.Context, path string, header Header, graph *Graph, options WriteOptions) (Metadata, error) {
	return writeFileVersion(ctx, path, header, graph, FormatVersion, options)
}

// WriteLegacyFileV1 exists only for compatibility fixtures and controlled
// migration validation. New physical generations must use WriteFile or
// WriteSegmentFile.
func WriteLegacyFileV1(ctx context.Context, path string, header Header, graph *Graph) (Metadata, error) {
	return writeFileVersion(ctx, path, header, graph, LegacyFormatVersion, WriteOptions{})
}

// WriteLegacyFileV2 preserves the Phase 6H.2 topology-header contract for
// compatibility fixtures. Version 2 supports M0, direct navigation and segment
// identity but predates persisted standardized-construction metadata.
func WriteLegacyFileV2(ctx context.Context, path string, header Header, graph *Graph) (Metadata, error) {
	return writeFileVersion(ctx, path, header, graph, TopologyFormatVersion, WriteOptions{})
}

func writeFileVersion(ctx context.Context, path string, header Header, graph *Graph, version uint32, options WriteOptions) (Metadata, error) {
	if err := ctx.Err(); err != nil {
		return Metadata{}, err
	}
	if graph == nil {
		return Metadata{}, errors.New("hnsw: graph is required")
	}
	header.Version = version
	header.Algorithm = indexmodel.AlgorithmHNSW
	header.Dimensions = graph.configuration.Dimensions
	header.Metric = graph.configuration.Metric
	header.MaximumConnections = graph.configuration.MaximumConnections
	header.ConstructionEffort = graph.configuration.ConstructionEffort
	header.EntryCount = uint64(len(graph.nodes))
	header.EntryPoint = graph.entryPoint
	header.MaximumLevel = graph.maximumLevel
	switch version {
	case LegacyFormatVersion:
		header.MaximumBaseConnections = 0
		header.NavigationMode = ""
		header.NavigationNormalization = 0
		header.NeighborSelectionMode = ""
		header.CandidateExtension = false
		header.SegmentID = ""
		header.SegmentOrdinal = 0
		header.SegmentCount = 0
	case TopologyFormatVersion:
		if graph.configuration.NavigationMode != NavigationModeDirectMetric {
			return Metadata{}, fmt.Errorf("%w: version 2 supports direct navigation only", ErrInvalidFormat)
		}
		if options.SegmentCount == 0 {
			options.SegmentCount = 1
		}
		header.MaximumBaseConnections = graph.configuration.MaximumBaseConnections()
		header.NavigationMode = NavigationModeDirectMetric
		header.NavigationNormalization = 0
		header.NeighborSelectionMode = ""
		header.CandidateExtension = false
		header.SegmentOrdinal = options.SegmentOrdinal
		header.SegmentCount = options.SegmentCount
		header.SegmentID = StableSegmentID(header.GenerationID, options.SegmentOrdinal, options.SegmentCount)
	case FormatVersion:
		if options.NavigationMode == "" {
			options.NavigationMode = graph.configuration.NavigationMode
		}
		if options.NavigationMode != graph.configuration.NavigationMode {
			return Metadata{}, fmt.Errorf("%w: navigation mode does not match constructed graph", ErrInvalidFormat)
		}
		if options.SegmentCount == 0 {
			options.SegmentCount = 1
		}
		header.MaximumBaseConnections = graph.configuration.MaximumBaseConnections()
		header.NavigationMode = options.NavigationMode
		header.NavigationNormalization = graph.navigationNormalization
		header.NeighborSelectionMode = graph.configuration.NeighborSelectionMode
		header.CandidateExtension = graph.configuration.CandidateExtension
		header.SegmentOrdinal = options.SegmentOrdinal
		header.SegmentCount = options.SegmentCount
		header.SegmentID = StableSegmentID(header.GenerationID, options.SegmentOrdinal, options.SegmentCount)
	default:
		return Metadata{}, fmt.Errorf("%w: version %d", ErrUnsupported, version)
	}
	if err := header.Validate(); err != nil {
		return Metadata{}, err
	}
	if err := validateGraphForWrite(graph, header); err != nil {
		return Metadata{}, err
	}
	headerPayload, err := json.Marshal(header)
	if err != nil {
		return Metadata{}, err
	}
	if len(headerPayload) > MaximumHeaderBytes {
		return Metadata{}, fmt.Errorf("%w: header exceeds %d bytes", ErrInvalidFormat, MaximumHeaderBytes)
	}
	idsLength := uint64(len(graph.nodes) * identityLength)
	vectorsLength, ok := multiplyUint64(uint64(len(graph.nodes)), uint64(graph.configuration.Dimensions)*4)
	if !ok {
		return Metadata{}, fmt.Errorf("%w: vector section overflow", ErrInvalidFormat)
	}
	graphLength, err := encodedGraphLength(graph)
	if err != nil {
		return Metadata{}, err
	}
	fileLength := uint64(fixedHeaderLength) + uint64(len(headerPayload)) + idsLength + vectorsLength + graphLength
	if fileLength > MaximumFileBytes {
		return Metadata{}, fmt.Errorf("%w: file exceeds %d bytes", ErrInvalidFormat, MaximumFileBytes)
	}

	headerDigest := sha256.Sum256(headerPayload)
	idsDigest, err := digestSection(ctx, func(writer io.Writer) error { return writeIDs(ctx, writer, graph) })
	if err != nil {
		return Metadata{}, err
	}
	vectorsDigest, err := digestSection(ctx, func(writer io.Writer) error { return writeVectors(ctx, writer, graph) })
	if err != nil {
		return Metadata{}, err
	}
	graphDigest, err := digestSection(ctx, func(writer io.Writer) error { return writeGraph(ctx, writer, graph) })
	if err != nil {
		return Metadata{}, err
	}
	prefix := make([]byte, fixedHeaderLength)
	copy(prefix[:8], formatMagic[:])
	binary.LittleEndian.PutUint32(prefix[8:12], version)
	binary.LittleEndian.PutUint32(prefix[12:16], uint32(len(headerPayload)))
	binary.LittleEndian.PutUint64(prefix[16:24], uint64(len(graph.nodes)))
	binary.LittleEndian.PutUint64(prefix[24:32], idsLength)
	binary.LittleEndian.PutUint64(prefix[32:40], vectorsLength)
	binary.LittleEndian.PutUint64(prefix[40:48], graphLength)
	copy(prefix[48:80], headerDigest[:])
	copy(prefix[80:112], idsDigest[:])
	copy(prefix[112:144], vectorsDigest[:])
	copy(prefix[144:176], graphDigest[:])

	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return Metadata{}, err
	}
	complete := false
	defer func() {
		_ = file.Close()
		if !complete {
			_ = os.Remove(path)
		}
	}()
	whole := sha256.New()
	writer := io.MultiWriter(file, whole)
	for _, payload := range [][]byte{prefix, headerPayload} {
		if _, err := writer.Write(payload); err != nil {
			return Metadata{}, err
		}
	}
	for _, writeSection := range []func(io.Writer) error{
		func(section io.Writer) error { return writeIDs(ctx, section, graph) },
		func(section io.Writer) error { return writeVectors(ctx, section, graph) },
		func(section io.Writer) error { return writeGraph(ctx, section, graph) },
	} {
		if err := writeSection(writer); err != nil {
			return Metadata{}, err
		}
	}
	if err := file.Sync(); err != nil {
		return Metadata{}, err
	}
	if err := file.Close(); err != nil {
		return Metadata{}, err
	}
	complete = true
	return Metadata{
		Bytes: fileLength, SHA256: hex.EncodeToString(whole.Sum(nil)), HeaderSHA256: hex.EncodeToString(headerDigest[:]),
		IDsSHA256: hex.EncodeToString(idsDigest[:]), VectorsSHA256: hex.EncodeToString(vectorsDigest[:]), GraphSHA256: hex.EncodeToString(graphDigest[:]),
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

func (r *Reader) Header() Header {
	if r == nil {
		return Header{}
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.header
}

func (r *Reader) Count() uint64 {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return uint64(len(r.nodes))
}

func (r *Reader) Iterate(ctx context.Context, visit func(string) error) error {
	if r == nil {
		return errors.New("hnsw: reader is nil")
	}
	if visit == nil {
		return errors.New("hnsw: identity visitor is required")
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.file == nil {
		return errors.New("hnsw: reader is closed")
	}
	for _, node := range r.nodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(node.id.String()); err != nil {
			return err
		}
	}
	return nil
}

func (r *Reader) Search(query []float32, options SearchOptions) (SearchResult, error) {
	return r.SearchContext(context.Background(), query, options)
}

func (r *Reader) SearchContext(ctx context.Context, query []float32, options SearchOptions) (SearchResult, error) {
	if r == nil {
		return SearchResult{}, errors.New("hnsw: reader is nil")
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.file == nil {
		return SearchResult{}, errors.New("hnsw: reader is closed")
	}
	source := &fileSearchSource{reader: r}
	release, admitted := vectorSearchMappingAdmission.tryAcquire(r.vectorSectionBytes)
	if admitted && r.vectorSectionBytes <= uint64(^uint(0)>>1) {
		mapped, unmap, mapErr := mapReadOnly(r.file, r.vectorsOffset, int(r.vectorSectionBytes))
		if mapErr == nil && len(mapped) != 0 {
			source.mapped = mapped
			result, searchErr := search(ctx, source, query, options)
			unmapErr := unmap()
			release()
			return result, errors.Join(searchErr, unmapErr)
		}
	}
	release()
	source.raw = make([]byte, r.vectorBytes)
	return search(ctx, source, query, options)
}

func (r *Reader) VectorSectionBytes() uint64 {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.vectorSectionBytes
}

func (r *Reader) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.file == nil {
		return nil
	}
	err := r.file.Close()
	r.file = nil
	return err
}

func (header Header) Configuration() Configuration {
	configuration := Configuration{
		Dimensions: header.Dimensions, Metric: header.Metric,
		MaximumConnections: header.MaximumConnections, ConstructionEffort: header.ConstructionEffort,
		NeighborSelectionMode: header.NeighborSelectionMode, CandidateExtension: header.CandidateExtension, NavigationMode: header.NavigationMode,
	}
	if header.Version >= TopologyFormatVersion {
		configuration = configuration.WithMaximumBaseConnections(header.MaximumBaseConnections)
	}
	return configuration
}

func (header Header) degreeLimit(level int) uint32 {
	if level == 0 && header.Version >= TopologyFormatVersion {
		return header.MaximumBaseConnections
	}
	return header.MaximumConnections
}

func (header Header) Validate() error {
	if header.Version != LegacyFormatVersion && header.Version != TopologyFormatVersion && header.Version != FormatVersion {
		return fmt.Errorf("%w: version %d", ErrUnsupported, header.Version)
	}
	if _, err := uuid.Parse(string(header.GenerationID)); err != nil {
		return fmt.Errorf("%w: generation id", ErrInvalidFormat)
	}
	if _, err := uuid.Parse(string(header.IndexVersionID)); err != nil {
		return fmt.Errorf("%w: index version id", ErrInvalidFormat)
	}
	partitionKey := strings.TrimSpace(header.PartitionKey)
	if partitionKey == "" {
		partitionKey = indexmodel.SinglePartitionKey
	}
	if header.PartitionID != indexmodel.StablePartitionID(header.IndexVersionID, partitionKey) || header.GenerationID != indexmodel.StableGenerationID(header.IndexVersionID, partitionKey, header.NodeID, header.BuildEpoch, header.Algorithm) {
		return fmt.Errorf("%w: stable generation identity mismatch", ErrInvalidFormat)
	}
	if header.NodeID == 0 || header.BuildEpoch == 0 || header.Algorithm != indexmodel.AlgorithmHNSW || header.BuildRevision == 0 || header.AppliedRevision < header.BuildRevision || header.DurableRevision > header.AppliedRevision || header.DurableRevision == 0 {
		return fmt.Errorf("%w: generation configuration or revisions", ErrInvalidFormat)
	}
	if _, err := uuid.Parse(strings.TrimSpace(header.EmbeddingTypeID)); err != nil || !formatDigest(header.EmbeddingTypeFingerprint) || !formatDigest(header.ConfigurationFingerprint) {
		return fmt.Errorf("%w: embedding or configuration contract", ErrInvalidFormat)
	}
	if _, err := uuid.Parse(string(header.SecurityPopulation.SecurityPopulationID)); err != nil {
		return fmt.Errorf("%w: security population id", ErrInvalidFormat)
	}
	if _, err := uuid.Parse(string(header.SecurityPopulation.SecurityPopulationVersionID)); err != nil || !formatDigest(header.SecurityPopulation.MembershipPolicyFingerprint) {
		return fmt.Errorf("%w: security population version", ErrInvalidFormat)
	}
	switch header.Version {
	case LegacyFormatVersion:
		if header.MaximumBaseConnections != 0 || header.NavigationMode != "" || header.NavigationNormalization != 0 || header.NeighborSelectionMode != "" || header.CandidateExtension || header.SegmentID != "" || header.SegmentOrdinal != 0 || header.SegmentCount != 0 {
			return fmt.Errorf("%w: legacy header contains version-2 topology", ErrInvalidFormat)
		}
	case TopologyFormatVersion:
		if header.MaximumBaseConnections != header.Configuration().MaximumBaseConnections() {
			return fmt.Errorf("%w: level-zero connection bound", ErrInvalidFormat)
		}
		if header.NavigationMode != NavigationModeDirectMetric || header.NavigationNormalization != 0 || header.NeighborSelectionMode != "" || header.CandidateExtension {
			return fmt.Errorf("%w: version-2 construction metadata", ErrInvalidFormat)
		}
		if header.SegmentCount == 0 || header.SegmentCount > MaximumSegments || header.SegmentOrdinal >= header.SegmentCount || header.SegmentID != StableSegmentID(header.GenerationID, header.SegmentOrdinal, header.SegmentCount) {
			return fmt.Errorf("%w: segment identity", ErrInvalidFormat)
		}
	case FormatVersion:
		if header.MaximumBaseConnections != header.Configuration().MaximumBaseConnections() {
			return fmt.Errorf("%w: level-zero connection bound", ErrInvalidFormat)
		}
		switch header.NavigationMode {
		case NavigationModeDirectMetric, NavigationModeNormalizedCosine:
			if header.NavigationNormalization != 0 {
				return fmt.Errorf("%w: unexpected navigation normalization", ErrInvalidFormat)
			}
		case NavigationModeMIPSAugmentedL2:
			if math.IsNaN(header.NavigationNormalization) || math.IsInf(header.NavigationNormalization, 0) || header.NavigationNormalization <= 0 {
				return fmt.Errorf("%w: navigation normalization", ErrInvalidFormat)
			}
		default:
			return fmt.Errorf("%w: navigation mode %q", ErrUnsupported, header.NavigationMode)
		}
		switch header.NeighborSelectionMode {
		case NeighborSelectionNearest, NeighborSelectionDiversified:
		default:
			return fmt.Errorf("%w: neighbor selection mode %q", ErrUnsupported, header.NeighborSelectionMode)
		}
		if header.SegmentCount == 0 || header.SegmentCount > MaximumSegments || header.SegmentOrdinal >= header.SegmentCount || header.SegmentID != StableSegmentID(header.GenerationID, header.SegmentOrdinal, header.SegmentCount) {
			return fmt.Errorf("%w: segment identity", ErrInvalidFormat)
		}
	}
	if err := header.Configuration().Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	if header.EntryCount > MaximumEntries || header.MaximumLevel > maximumLevel || header.CreateTime.IsZero() {
		return fmt.Errorf("%w: entry count, level or create time", ErrInvalidFormat)
	}
	if header.EntryCount == 0 {
		if header.EntryPoint != 0 || header.MaximumLevel != 0 {
			return fmt.Errorf("%w: empty graph topology", ErrInvalidFormat)
		}
	} else if uint64(header.EntryPoint) >= header.EntryCount {
		return fmt.Errorf("%w: entry point", ErrInvalidFormat)
	}
	return nil
}

func validateOpenFile(ctx context.Context, file *os.File) (*Reader, Metadata, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, Metadata{}, err
	}
	if info.Size() < fixedHeaderLength || uint64(info.Size()) > MaximumFileBytes {
		return nil, Metadata{}, fmt.Errorf("%w: invalid file length %d", ErrInvalidFormat, info.Size())
	}
	prefix := make([]byte, fixedHeaderLength)
	if _, err := io.ReadFull(file, prefix); err != nil {
		return nil, Metadata{}, err
	}
	if !bytes.Equal(prefix[:8], formatMagic[:]) {
		return nil, Metadata{}, fmt.Errorf("%w: magic", ErrInvalidFormat)
	}
	version := binary.LittleEndian.Uint32(prefix[8:12])
	if version != LegacyFormatVersion && version != TopologyFormatVersion && version != FormatVersion {
		return nil, Metadata{}, fmt.Errorf("%w: version %d", ErrUnsupported, version)
	}
	headerLength := uint64(binary.LittleEndian.Uint32(prefix[12:16]))
	entryCount := binary.LittleEndian.Uint64(prefix[16:24])
	idsLength := binary.LittleEndian.Uint64(prefix[24:32])
	vectorsLength := binary.LittleEndian.Uint64(prefix[32:40])
	graphLength := binary.LittleEndian.Uint64(prefix[40:48])
	if headerLength == 0 || headerLength > MaximumHeaderBytes || entryCount > MaximumEntries || idsLength != entryCount*identityLength {
		return nil, Metadata{}, fmt.Errorf("%w: section lengths", ErrInvalidFormat)
	}
	wantSize := uint64(fixedHeaderLength) + headerLength + idsLength + vectorsLength + graphLength
	if wantSize != uint64(info.Size()) {
		return nil, Metadata{}, fmt.Errorf("%w: file length %d want %d", ErrInvalidFormat, info.Size(), wantSize)
	}
	headerDigest := arrayDigest(prefix[48:80])
	idsDigest := arrayDigest(prefix[80:112])
	vectorsDigest := arrayDigest(prefix[112:144])
	graphDigest := arrayDigest(prefix[144:176])

	headerPayload := make([]byte, headerLength)
	if _, err := io.ReadFull(file, headerPayload); err != nil {
		return nil, Metadata{}, err
	}
	if sha256.Sum256(headerPayload) != headerDigest {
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
	if header.Version != version {
		return nil, Metadata{}, fmt.Errorf("%w: prefix/header version mismatch", ErrInvalidFormat)
	}
	if header.EntryCount != entryCount {
		return nil, Metadata{}, fmt.Errorf("%w: entry count mismatch", ErrInvalidFormat)
	}
	expectedVectorsLength, ok := multiplyUint64(entryCount, uint64(header.Dimensions)*4)
	if !ok || vectorsLength != expectedVectorsLength {
		return nil, Metadata{}, fmt.Errorf("%w: vector section length", ErrInvalidFormat)
	}
	perEntryGraphLength := uint64(4 + 4 + header.degreeLimit(0)*4)
	if header.MaximumLevel != 0 {
		upperLength, upperOK := multiplyUint64(uint64(header.MaximumLevel), 4+uint64(header.MaximumConnections)*4)
		if !upperOK || math.MaxUint64-perEntryGraphLength < upperLength {
			return nil, Metadata{}, fmt.Errorf("%w: graph section length overflow", ErrInvalidFormat)
		}
		perEntryGraphLength += upperLength
	}
	maximumGraphLength, ok := multiplyUint64(entryCount, perEntryGraphLength)
	if !ok || graphLength > maximumGraphLength {
		return nil, Metadata{}, fmt.Errorf("%w: graph section length", ErrInvalidFormat)
	}

	headerOffset := int64(fixedHeaderLength)
	idsOffset := headerOffset + int64(headerLength)
	vectorsOffset := idsOffset + int64(idsLength)
	graphOffset := vectorsOffset + int64(vectorsLength)
	ids, err := readIDs(ctx, io.NewSectionReader(file, idsOffset, int64(idsLength)), entryCount, idsDigest)
	if err != nil {
		return nil, Metadata{}, err
	}
	if err := validateVectors(ctx, io.NewSectionReader(file, vectorsOffset, int64(vectorsLength)), header.Configuration(), entryCount, vectorsDigest); err != nil {
		return nil, Metadata{}, err
	}
	nodes, err := readGraph(ctx, io.NewSectionReader(file, graphOffset, int64(graphLength)), ids, header, graphLength, graphDigest)
	if err != nil {
		return nil, Metadata{}, err
	}
	if err := validateTopology(nodes, header); err != nil {
		return nil, Metadata{}, err
	}
	whole := sha256.New()
	if _, err := io.Copy(whole, contextReader{ctx: ctx, reader: io.NewSectionReader(file, 0, info.Size())}); err != nil {
		return nil, Metadata{}, err
	}
	return &Reader{file: file, header: header, nodes: nodes, vectorsOffset: vectorsOffset, vectorBytes: int(header.Dimensions) * 4, vectorSectionBytes: vectorsLength}, Metadata{
		Bytes: uint64(info.Size()), SHA256: hex.EncodeToString(whole.Sum(nil)), HeaderSHA256: hex.EncodeToString(headerDigest[:]),
		IDsSHA256: hex.EncodeToString(idsDigest[:]), VectorsSHA256: hex.EncodeToString(vectorsDigest[:]), GraphSHA256: hex.EncodeToString(graphDigest[:]),
	}, nil
}

func writeIDs(ctx context.Context, writer io.Writer, graph *Graph) error {
	for _, node := range graph.nodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := writer.Write(node.id[:]); err != nil {
			return err
		}
	}
	return nil
}

func writeVectors(ctx context.Context, writer io.Writer, graph *Graph) error {
	var raw [4]byte
	for _, node := range graph.nodes {
		for _, component := range node.vector {
			if err := ctx.Err(); err != nil {
				return err
			}
			binary.LittleEndian.PutUint32(raw[:], math.Float32bits(component))
			if _, err := writer.Write(raw[:]); err != nil {
				return err
			}
		}
	}
	return nil
}

func writeGraph(ctx context.Context, writer io.Writer, graph *Graph) error {
	var raw [4]byte
	for _, node := range graph.nodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw = [4]byte{node.level, 0, 0, 0}
		if _, err := writer.Write(raw[:]); err != nil {
			return err
		}
		for _, neighbors := range node.neighbors {
			binary.LittleEndian.PutUint16(raw[:2], uint16(len(neighbors)))
			raw[2], raw[3] = 0, 0
			if _, err := writer.Write(raw[:]); err != nil {
				return err
			}
			for _, neighbor := range neighbors {
				binary.LittleEndian.PutUint32(raw[:], neighbor)
				if _, err := writer.Write(raw[:]); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func encodedGraphLength(graph *Graph) (uint64, error) {
	length := uint64(0)
	for _, node := range graph.nodes {
		length += 4
		for _, neighbors := range node.neighbors {
			addition := uint64(4 + len(neighbors)*4)
			if math.MaxUint64-length < addition {
				return 0, fmt.Errorf("%w: graph section overflow", ErrInvalidFormat)
			}
			length += addition
		}
	}
	return length, nil
}

func readIDs(ctx context.Context, reader io.Reader, count uint64, expected [sha256.Size]byte) ([]uuid.UUID, error) {
	hasher := sha256.New()
	tee := io.TeeReader(reader, hasher)
	ids := make([]uuid.UUID, count)
	var previous uuid.UUID
	for index := uint64(0); index < count; index++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, err := io.ReadFull(tee, ids[index][:]); err != nil {
			return nil, err
		}
		if ids[index] == uuid.Nil {
			return nil, fmt.Errorf("%w: nil identity", ErrInvalidFormat)
		}
		if index != 0 {
			comparison := bytes.Compare(previous[:], ids[index][:])
			if comparison >= 0 {
				return nil, fmt.Errorf("%w: identities are duplicate or unsorted", ErrInvalidFormat)
			}
		}
		previous = ids[index]
	}
	if !bytes.Equal(hasher.Sum(nil), expected[:]) {
		return nil, fmt.Errorf("%w: identities", ErrChecksum)
	}
	return ids, nil
}

func validateVectors(ctx context.Context, reader io.Reader, configuration Configuration, count uint64, expected [sha256.Size]byte) error {
	hasher := sha256.New()
	tee := io.TeeReader(reader, hasher)
	raw := make([]byte, int(configuration.Dimensions)*4)
	vector := make([]float32, configuration.Dimensions)
	for index := uint64(0); index < count; index++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := io.ReadFull(tee, raw); err != nil {
			return err
		}
		for dimension := range vector {
			vector[dimension] = math.Float32frombits(binary.LittleEndian.Uint32(raw[dimension*4 : dimension*4+4]))
		}
		if err := validateVector(vector, configuration); err != nil {
			return fmt.Errorf("%w: vector %d: %v", ErrInvalidFormat, index, err)
		}
	}
	if !bytes.Equal(hasher.Sum(nil), expected[:]) {
		return fmt.Errorf("%w: vectors", ErrChecksum)
	}
	return nil
}

func readGraph(ctx context.Context, reader io.Reader, ids []uuid.UUID, header Header, length uint64, expected [sha256.Size]byte) ([]persistedNode, error) {
	hasher := sha256.New()
	tee := io.TeeReader(reader, hasher)
	counting := &countingReader{reader: tee}
	nodes := make([]persistedNode, len(ids))
	var raw [4]byte
	for index := range nodes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, err := io.ReadFull(counting, raw[:]); err != nil {
			return nil, err
		}
		if raw[1] != 0 || raw[2] != 0 || raw[3] != 0 || raw[0] > header.MaximumLevel {
			return nil, fmt.Errorf("%w: node level encoding", ErrInvalidFormat)
		}
		nodes[index] = persistedNode{id: ids[index], level: raw[0], neighbors: make([][]uint32, int(raw[0])+1)}
		for level := range nodes[index].neighbors {
			if _, err := io.ReadFull(counting, raw[:]); err != nil {
				return nil, err
			}
			degree := binary.LittleEndian.Uint16(raw[:2])
			if raw[2] != 0 || raw[3] != 0 || uint32(degree) > header.degreeLimit(level) {
				return nil, fmt.Errorf("%w: node degree encoding", ErrInvalidFormat)
			}
			neighbors := make([]uint32, degree)
			for neighborIndex := range neighbors {
				if _, err := io.ReadFull(counting, raw[:]); err != nil {
					return nil, err
				}
				neighbors[neighborIndex] = binary.LittleEndian.Uint32(raw[:])
				if uint64(neighbors[neighborIndex]) >= header.EntryCount || neighbors[neighborIndex] == uint32(index) {
					return nil, fmt.Errorf("%w: invalid neighbor identity", ErrInvalidFormat)
				}
				if neighborIndex != 0 && neighbors[neighborIndex-1] >= neighbors[neighborIndex] {
					return nil, fmt.Errorf("%w: neighbors are duplicate or unsorted", ErrInvalidFormat)
				}
			}
			nodes[index].neighbors[level] = neighbors
		}
	}
	if counting.count != length {
		return nil, fmt.Errorf("%w: graph section trailing bytes", ErrInvalidFormat)
	}
	if !bytes.Equal(hasher.Sum(nil), expected[:]) {
		return nil, fmt.Errorf("%w: graph", ErrChecksum)
	}
	return nodes, nil
}

func validateGraphForWrite(graph *Graph, header Header) error {
	if header.Version >= FormatVersion && (header.NavigationMode != graph.configuration.NavigationMode || header.NavigationNormalization != graph.navigationNormalization || header.NeighborSelectionMode != graph.configuration.NeighborSelectionMode || header.CandidateExtension != graph.configuration.CandidateExtension) {
		return fmt.Errorf("%w: graph construction metadata mismatch", ErrInvalidFormat)
	}
	if len(graph.nodes) > MaximumEntries {
		return fmt.Errorf("%w: entry count exceeds %d", ErrInvalidFormat, MaximumEntries)
	}
	nodes := make([]persistedNode, len(graph.nodes))
	var previous uuid.UUID
	for index, value := range graph.nodes {
		if value.id == uuid.Nil || index != 0 && bytes.Compare(previous[:], value.id[:]) >= 0 {
			return fmt.Errorf("%w: identities are nil, duplicate or unsorted", ErrInvalidFormat)
		}
		if err := validateVector(value.vector, graph.configuration); err != nil {
			return fmt.Errorf("%w: vector %d: %v", ErrInvalidFormat, index, err)
		}
		if value.level > maximumLevel || len(value.neighbors) != int(value.level)+1 {
			return fmt.Errorf("%w: node %d level", ErrInvalidFormat, index)
		}
		nodes[index] = persistedNode{id: value.id, level: value.level, neighbors: make([][]uint32, len(value.neighbors))}
		for level, neighbors := range value.neighbors {
			if len(neighbors) > int(header.degreeLimit(level)) {
				return fmt.Errorf("%w: node %d level %d degree", ErrInvalidFormat, index, level)
			}
			nodes[index].neighbors[level] = append([]uint32(nil), neighbors...)
		}
		previous = value.id
	}
	return validateTopology(nodes, header)
}

func validateTopology(nodes []persistedNode, header Header) error {
	if len(nodes) == 0 {
		return nil
	}
	if nodes[header.EntryPoint].level != header.MaximumLevel {
		return fmt.Errorf("%w: entry point level", ErrInvalidFormat)
	}
	observedMaximum := uint8(0)
	for index, node := range nodes {
		if node.level > observedMaximum {
			observedMaximum = node.level
		}
		if len(node.neighbors) != int(node.level)+1 {
			return fmt.Errorf("%w: node %d level count", ErrInvalidFormat, index)
		}
		for level, neighbors := range node.neighbors {
			if len(neighbors) > int(header.degreeLimit(level)) {
				return fmt.Errorf("%w: node %d level %d degree", ErrInvalidFormat, index, level)
			}
			for neighborIndex, neighbor := range neighbors {
				if int(neighbor) >= len(nodes) || neighbor == uint32(index) || neighborIndex != 0 && neighbors[neighborIndex-1] >= neighbor {
					return fmt.Errorf("%w: invalid neighbor %d for node %d", ErrInvalidFormat, neighbor, index)
				}
				if int(nodes[neighbor].level) < level {
					return fmt.Errorf("%w: neighbor %d is absent from level %d for node %d", ErrInvalidFormat, neighbor, level, index)
				}
			}
		}
	}
	if observedMaximum != header.MaximumLevel {
		return fmt.Errorf("%w: maximum level mismatch", ErrInvalidFormat)
	}
	visited := make([]bool, len(nodes))
	queue := []uint32{header.EntryPoint}
	visited[header.EntryPoint] = true
	for len(queue) != 0 {
		current := queue[0]
		queue = queue[1:]
		for _, neighbor := range nodes[current].neighbors[0] {
			if !visited[neighbor] {
				visited[neighbor] = true
				queue = append(queue, neighbor)
			}
		}
	}
	for index, ok := range visited {
		if !ok {
			return fmt.Errorf("%w: node %d is unreachable at level zero", ErrInvalidFormat, index)
		}
	}
	return nil
}

type fileSearchSource struct {
	reader *Reader
	raw    []byte
	mapped []byte
}

func (source *fileSearchSource) searchConfiguration() Configuration {
	return source.reader.header.Configuration()
}
func (source *fileSearchSource) searchCount() int         { return len(source.reader.nodes) }
func (source *fileSearchSource) searchEntryPoint() uint32 { return source.reader.header.EntryPoint }
func (source *fileSearchSource) searchMaximumLevel() uint8 {
	return source.reader.header.MaximumLevel
}
func (source *fileSearchSource) searchID(index uint32) string {
	return source.reader.nodes[index].id.String()
}
func (source *fileSearchSource) searchLevel(index uint32) uint8 {
	return source.reader.nodes[index].level
}
func (source *fileSearchSource) searchNeighbors(index uint32, level int) []uint32 {
	return source.reader.nodes[index].neighbors[level]
}
func (source *fileSearchSource) searchScore(query []float32, index uint32, budget *searchBudget) (float64, error) {
	if budget != nil {
		if budget.examined >= budget.maximum {
			return 0, ErrCandidateLimit
		}
		budget.examined++
	}
	vectorOffset := uint64(index) * uint64(source.reader.vectorBytes)
	if len(source.mapped) != 0 {
		start := int(vectorOffset)
		return encodedVectorScore(source.reader.header.Metric, query, source.mapped[start:start+source.reader.vectorBytes]), nil
	}
	offset := source.reader.vectorsOffset + int64(vectorOffset)
	if _, err := source.reader.file.ReadAt(source.raw, offset); err != nil {
		return 0, err
	}
	return encodedVectorScore(source.reader.header.Metric, query, source.raw), nil
}

func encodedVectorScore(metric indexmodel.Metric, query []float32, encoded []byte) float64 {
	switch metric {
	case indexmodel.MetricInnerProduct:
		total := 0.0
		for index, queryValue := range query {
			candidate := float64(math.Float32frombits(binary.LittleEndian.Uint32(encoded[index*4 : index*4+4])))
			total = math.FMA(float64(queryValue), candidate, total)
		}
		return total
	case indexmodel.MetricSquaredL2:
		total := 0.0
		for index, queryValue := range query {
			candidate := float64(math.Float32frombits(binary.LittleEndian.Uint32(encoded[index*4 : index*4+4])))
			difference := float64(queryValue) - candidate
			total = math.FMA(difference, difference, total)
		}
		return -total
	case indexmodel.MetricCosine:
		dot, queryNorm, candidateNorm := 0.0, 0.0, 0.0
		for index, queryValue := range query {
			queryComponent := float64(queryValue)
			candidate := float64(math.Float32frombits(binary.LittleEndian.Uint32(encoded[index*4 : index*4+4])))
			dot = math.FMA(queryComponent, candidate, dot)
			queryNorm = math.FMA(queryComponent, queryComponent, queryNorm)
			candidateNorm = math.FMA(candidate, candidate, candidateNorm)
		}
		return dot / math.Sqrt(queryNorm*candidateNorm)
	default:
		panic("hnsw: unsupported metric")
	}
}

func digestSection(ctx context.Context, write func(io.Writer) error) ([sha256.Size]byte, error) {
	hasher := sha256.New()
	if err := write(&contextWriter{ctx: ctx, writer: hasher}); err != nil {
		return [sha256.Size]byte{}, err
	}
	var digest [sha256.Size]byte
	copy(digest[:], hasher.Sum(nil))
	return digest, nil
}

func arrayDigest(value []byte) [sha256.Size]byte {
	var digest [sha256.Size]byte
	copy(digest[:], value)
	return digest
}

func formatDigest(value string) bool {
	decoded, err := hex.DecodeString(strings.TrimSpace(value))
	return err == nil && len(decoded) == sha256.Size
}

func multiplyUint64(left, right uint64) (uint64, bool) {
	if left != 0 && right > math.MaxUint64/left {
		return 0, false
	}
	return left * right, true
}

func requireJSONEOF(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("trailing JSON value")
		}
		return err
	}
	return nil
}

type contextWriter struct {
	ctx    context.Context
	writer io.Writer
}

func (writer *contextWriter) Write(value []byte) (int, error) {
	if err := writer.ctx.Err(); err != nil {
		return 0, err
	}
	return writer.writer.Write(value)
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (reader contextReader) Read(value []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	return reader.reader.Read(value)
}

type countingReader struct {
	reader io.Reader
	count  uint64
}

func (reader *countingReader) Read(value []byte) (int, error) {
	count, err := reader.reader.Read(value)
	reader.count += uint64(count)
	return count, err
}
