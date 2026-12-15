package ivf

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

const (
	pqFormatMagic          = "MYCLIVP1"
	pqFormatVersion        = uint32(1)
	pqFormatHeaderBytes    = uint32(144)
	pqFormatTrailerBytes   = 32
	pqMaximumArtifactBytes = uint64(512 << 20)
)

var (
	errPQFormatCorrupt      = errors.New("ivf-pq: corrupt artifact")
	errPQFormatIncompatible = errors.New("ivf-pq: incompatible artifact")
	errPQBindingMismatch    = errors.New("ivf-pq: aggregate binding mismatch")
)

type pqFormatHeader struct {
	metric                   uint32
	dimensions               uint32
	navigationDimensions     uint32
	lists                    uint32
	subquantizers            uint32
	coarseTrainingSamples    uint32
	coarseTrainingIterations uint32
	pqTrainingSamples        uint32
	pqTrainingIterations     uint32
	population               uint64
	offsetsCount             uint64
	idsBytes                 uint64
	centroidCount            uint64
	codebookCount            uint64
	codeCount                uint64
	binding                  [32]byte
}

func writePQFile(ctx context.Context, path string, graph *pqGraph, binding [32]byte) error {
	if graph == nil {
		return errors.New("ivf-pq: graph is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := validatePQGraph(graph); err != nil {
		return err
	}
	if graph.routingMode != pqRoutingMIPSAugmented {
		return errPQFormatIncompatible
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	payload, err := marshalPQArtifact(ctx, graph, binding)
	if err != nil {
		return err
	}
	if uint64(len(payload)) > pqMaximumArtifactBytes {
		return errors.New("ivf-pq: artifact exceeds maximum bytes")
	}
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return err
	}
	temporary, err := os.CreateTemp(directory, ".ivf-pq-*.tmp")
	if err != nil {
		return err
	}
	temporaryPath := temporary.Name()
	committed := false
	defer func() {
		_ = temporary.Close()
		if !committed {
			_ = os.Remove(temporaryPath)
		}
	}()
	if err := temporary.Chmod(0o600); err != nil {
		return err
	}
	if _, err := temporary.Write(payload); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := temporary.Sync(); err != nil {
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporaryPath, path); err != nil {
		return err
	}
	committed = true
	directoryHandle, err := os.Open(directory)
	if err != nil {
		return err
	}
	defer directoryHandle.Close()
	return directoryHandle.Sync()
}

func marshalPQArtifact(ctx context.Context, graph *pqGraph, binding [32]byte) ([]byte, error) {
	header := pqFormatHeader{
		metric: 1, dimensions: uint32(graph.dimensions), navigationDimensions: uint32(graph.navigationDimensions), lists: graph.coarse.Lists,
		subquantizers: graph.configuration.Subquantizers, coarseTrainingSamples: graph.coarse.TrainingSamples, coarseTrainingIterations: graph.coarse.TrainingIterations,
		pqTrainingSamples: graph.configuration.TrainingSamples, pqTrainingIterations: graph.configuration.TrainingIterations,
		population: uint64(len(graph.ids)), offsetsCount: uint64(len(graph.offsets)), idsBytes: uint64(len(graph.ids)) * 16,
		centroidCount: uint64(len(graph.centroids)), codebookCount: uint64(len(graph.codebooks)), codeCount: uint64(len(graph.codes)), binding: binding,
	}
	total, err := pqArtifactBytes(header)
	if err != nil {
		return nil, err
	}
	if total > pqMaximumArtifactBytes {
		return nil, errors.New("ivf-pq: artifact exceeds maximum bytes")
	}
	if graph.estimatedResidentBytes()+total+feasibilityWorkspaceBytes > maximumFeasibilityBytes {
		return nil, errors.New("ivf-pq: artifact write working memory ceiling exceeded")
	}
	buffer := bytes.NewBuffer(make([]byte, 0, total))
	buffer.WriteString(pqFormatMagic)
	writeU32(buffer, pqFormatVersion)
	writeU32(buffer, 0)
	writeU32(buffer, pqFormatHeaderBytes)
	writeU32(buffer, header.metric)
	writeU32(buffer, header.dimensions)
	writeU32(buffer, header.navigationDimensions)
	writeU32(buffer, header.lists)
	writeU32(buffer, header.subquantizers)
	writeU32(buffer, pqCodewords)
	writeU32(buffer, 8)
	writeU32(buffer, header.coarseTrainingSamples)
	writeU32(buffer, header.coarseTrainingIterations)
	writeU32(buffer, header.pqTrainingSamples)
	writeU32(buffer, header.pqTrainingIterations)
	writeU64(buffer, header.population)
	writeU64(buffer, header.offsetsCount)
	writeU64(buffer, header.idsBytes)
	writeU64(buffer, header.centroidCount)
	writeU64(buffer, header.codebookCount)
	writeU64(buffer, header.codeCount)
	buffer.Write(header.binding[:])
	if buffer.Len() != int(pqFormatHeaderBytes) {
		return nil, errors.New("ivf-pq: internal header length mismatch")
	}
	for index, offset := range graph.offsets {
		if index%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		writeU32(buffer, offset)
	}
	for index, id := range graph.ids {
		if index%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		buffer.Write(id[:])
	}
	writeFloat32Slice(buffer, graph.centroids)
	writeFloat32Slice(buffer, graph.codebooks)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	buffer.Write(graph.codes)
	checksum := sha256.Sum256(buffer.Bytes())
	buffer.Write(checksum[:])
	return buffer.Bytes(), nil
}

func openPQFile(path string, expectedBinding [32]byte) (*pqGraph, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if info.Size() < int64(pqFormatHeaderBytes+pqFormatTrailerBytes) || uint64(info.Size()) > pqMaximumArtifactBytes {
		return nil, errPQFormatCorrupt
	}
	artifactBytes := uint64(info.Size())
	if artifactBytes > (maximumFeasibilityBytes-feasibilityWorkspaceBytes)/3 {
		return nil, errors.New("ivf-pq: artifact open working memory ceiling exceeded")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return unmarshalPQArtifact(raw, expectedBinding)
}

func unmarshalPQArtifact(raw []byte, expectedBinding [32]byte) (*pqGraph, error) {
	if len(raw) < int(pqFormatHeaderBytes+pqFormatTrailerBytes) || uint64(len(raw)) > pqMaximumArtifactBytes {
		return nil, errPQFormatCorrupt
	}
	payload := raw[:len(raw)-pqFormatTrailerBytes]
	expectedChecksum := sha256.Sum256(payload)
	if !bytes.Equal(expectedChecksum[:], raw[len(raw)-pqFormatTrailerBytes:]) {
		return nil, errPQFormatCorrupt
	}
	reader := bytes.NewReader(payload)
	magic := make([]byte, len(pqFormatMagic))
	if _, err := reader.Read(magic); err != nil || string(magic) != pqFormatMagic {
		return nil, errPQFormatIncompatible
	}
	version, ok := readU32(reader)
	if !ok || version != pqFormatVersion {
		return nil, errPQFormatIncompatible
	}
	flags, ok := readU32(reader)
	if !ok || flags != 0 {
		return nil, errPQFormatIncompatible
	}
	headerBytes, ok := readU32(reader)
	if !ok || headerBytes != pqFormatHeaderBytes {
		return nil, errPQFormatIncompatible
	}
	header := pqFormatHeader{}
	if header.metric, ok = readU32(reader); !ok || header.metric != 1 {
		return nil, errPQFormatIncompatible
	}
	fields := []*uint32{&header.dimensions, &header.navigationDimensions, &header.lists, &header.subquantizers}
	for _, field := range fields {
		if *field, ok = readU32(reader); !ok {
			return nil, errPQFormatCorrupt
		}
	}
	codewords, ok := readU32(reader)
	if !ok || codewords != pqCodewords {
		return nil, errPQFormatIncompatible
	}
	bits, ok := readU32(reader)
	if !ok || bits != 8 {
		return nil, errPQFormatIncompatible
	}
	trainingFields := []*uint32{&header.coarseTrainingSamples, &header.coarseTrainingIterations, &header.pqTrainingSamples, &header.pqTrainingIterations}
	for _, field := range trainingFields {
		if *field, ok = readU32(reader); !ok {
			return nil, errPQFormatCorrupt
		}
	}
	counts := []*uint64{&header.population, &header.offsetsCount, &header.idsBytes, &header.centroidCount, &header.codebookCount, &header.codeCount}
	for _, count := range counts {
		if *count, ok = readU64(reader); !ok {
			return nil, errPQFormatCorrupt
		}
	}
	if _, err := reader.Read(header.binding[:]); err != nil {
		return nil, errPQFormatCorrupt
	}
	if header.binding != expectedBinding {
		return nil, errPQBindingMismatch
	}
	if err := validatePQFormatHeader(header, uint64(len(raw))); err != nil {
		return nil, err
	}

	offsets := make([]uint32, int(header.offsetsCount))
	for index := range offsets {
		if offsets[index], ok = readU32(reader); !ok {
			return nil, errPQFormatCorrupt
		}
	}
	ids := make([]uuid.UUID, int(header.population))
	for index := range ids {
		if _, err := reader.Read(ids[index][:]); err != nil {
			return nil, errPQFormatCorrupt
		}
	}
	centroids, err := readFloat32Slice(reader, int(header.centroidCount))
	if err != nil {
		return nil, err
	}
	codebooks, err := readFloat32Slice(reader, int(header.codebookCount))
	if err != nil {
		return nil, err
	}
	codes := make([]byte, int(header.codeCount))
	if _, err := reader.Read(codes); err != nil || reader.Len() != 0 {
		return nil, errPQFormatCorrupt
	}
	graph := &pqGraph{
		configuration: pqConfiguration{Subquantizers: header.subquantizers, TrainingSamples: header.pqTrainingSamples, TrainingIterations: header.pqTrainingIterations},
		coarse:        configuration{Dimensions: header.dimensions, Metric: indexmodel.MetricInnerProduct, Lists: header.lists, TrainingSamples: header.coarseTrainingSamples, TrainingIterations: header.coarseTrainingIterations},
		routingMode:   pqRoutingMIPSAugmented,
		dimensions:    int(header.dimensions), navigationDimensions: int(header.navigationDimensions), subvectorSize: int(header.dimensions / header.subquantizers),
		ids: ids, offsets: offsets, centroids: centroids, codebooks: codebooks, codes: codes,
	}
	graph.searchScratchPool.New = func() any {
		return newPQSearchScratch(graph.navigationDimensions, int(graph.coarse.Lists), len(graph.ids), int(graph.configuration.Subquantizers))
	}
	if err := validatePQGraph(graph); err != nil {
		return nil, err
	}
	return graph, nil
}

func validatePQFormatHeader(header pqFormatHeader, actualBytes uint64) error {
	if header.dimensions == 0 || header.navigationDimensions != header.dimensions+1 || header.lists < minimumLists || header.lists > maximumLists || header.subquantizers < pqMinimumSubquantizers || header.subquantizers > pqMaximumSubquantizers || header.dimensions%header.subquantizers != 0 {
		return errPQFormatIncompatible
	}
	if header.population == 0 || header.population > maximumEntries || header.offsetsCount != uint64(header.lists)+1 || header.idsBytes != header.population*16 {
		return errPQFormatCorrupt
	}
	if header.centroidCount != uint64(header.lists)*uint64(header.navigationDimensions) || header.codebookCount != uint64(header.subquantizers)*pqCodewords*uint64(header.dimensions/header.subquantizers) || header.codeCount != header.population*uint64(header.subquantizers) {
		return errPQFormatCorrupt
	}
	expected, err := pqArtifactBytes(header)
	if err != nil || expected != actualBytes {
		return errPQFormatCorrupt
	}
	coarse := configuration{Dimensions: header.dimensions, Metric: indexmodel.MetricInnerProduct, Lists: header.lists, TrainingSamples: header.coarseTrainingSamples, TrainingIterations: header.coarseTrainingIterations}
	if err := coarse.validate(int(header.population)); err != nil {
		return errPQFormatIncompatible
	}
	return nil
}

func validatePQGraph(graph *pqGraph) error {
	if graph == nil {
		return errPQFormatCorrupt
	}
	validNavigationDimensions := graph.routingMode == pqRoutingMIPSAugmented && graph.navigationDimensions == graph.dimensions+1 || graph.routingMode == pqRoutingSphericalIP && graph.navigationDimensions == graph.dimensions
	if graph.coarse.Metric != indexmodel.MetricInnerProduct || graph.dimensions != int(graph.coarse.Dimensions) || !validNavigationDimensions || graph.subvectorSize != graph.dimensions/int(graph.configuration.Subquantizers) {
		return errPQFormatCorrupt
	}
	population := len(graph.ids)
	if population == 0 || len(graph.offsets) != int(graph.coarse.Lists)+1 || graph.offsets[0] != 0 || int(graph.offsets[len(graph.offsets)-1]) != population {
		return errPQFormatCorrupt
	}
	if len(graph.centroids) != int(graph.coarse.Lists)*graph.navigationDimensions || len(graph.codebooks) != int(graph.configuration.Subquantizers)*pqCodewords*graph.subvectorSize || len(graph.codes) != population*int(graph.configuration.Subquantizers) {
		return errPQFormatCorrupt
	}
	for index := 1; index < len(graph.offsets); index++ {
		if graph.offsets[index] < graph.offsets[index-1] {
			return errPQFormatCorrupt
		}
	}
	for list := 0; list < int(graph.coarse.Lists); list++ {
		for entry := int(graph.offsets[list]) + 1; entry < int(graph.offsets[list+1]); entry++ {
			if compareUUID(graph.ids[entry-1], graph.ids[entry]) >= 0 {
				return errPQFormatCorrupt
			}
		}
	}
	orderedIDs := append([]uuid.UUID(nil), graph.ids...)
	sort.Slice(orderedIDs, func(left, right int) bool { return compareUUID(orderedIDs[left], orderedIDs[right]) < 0 })
	for index, id := range orderedIDs {
		if id == uuid.Nil || index > 0 && id == orderedIDs[index-1] {
			return errPQFormatCorrupt
		}
	}
	for _, values := range [][]float32{graph.centroids, graph.codebooks} {
		for _, value := range values {
			if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
				return errPQFormatCorrupt
			}
		}
	}
	if graph.estimatedResidentBytes()+feasibilityWorkspaceBytes > maximumFeasibilityBytes {
		return errors.New("ivf-pq: artifact exceeds working memory ceiling")
	}
	return nil
}

func pqArtifactBytes(header pqFormatHeader) (uint64, error) {
	sections := []uint64{uint64(pqFormatHeaderBytes), header.offsetsCount * 4, header.idsBytes, header.centroidCount * 4, header.codebookCount * 4, header.codeCount, pqFormatTrailerBytes}
	total := uint64(0)
	for _, section := range sections {
		if math.MaxUint64-total < section {
			return 0, errPQFormatCorrupt
		}
		total += section
	}
	return total, nil
}

func writeU32(buffer *bytes.Buffer, value uint32) {
	var raw [4]byte
	binary.LittleEndian.PutUint32(raw[:], value)
	buffer.Write(raw[:])
}
func writeU64(buffer *bytes.Buffer, value uint64) {
	var raw [8]byte
	binary.LittleEndian.PutUint64(raw[:], value)
	buffer.Write(raw[:])
}
func readU32(reader *bytes.Reader) (uint32, bool) {
	var raw [4]byte
	_, err := reader.Read(raw[:])
	return binary.LittleEndian.Uint32(raw[:]), err == nil
}
func readU64(reader *bytes.Reader) (uint64, bool) {
	var raw [8]byte
	_, err := reader.Read(raw[:])
	return binary.LittleEndian.Uint64(raw[:]), err == nil
}
func writeFloat32Slice(buffer *bytes.Buffer, values []float32) {
	var raw [4]byte
	for _, value := range values {
		binary.LittleEndian.PutUint32(raw[:], math.Float32bits(value))
		buffer.Write(raw[:])
	}
}
func readFloat32Slice(reader *bytes.Reader, count int) ([]float32, error) {
	values := make([]float32, count)
	var raw [4]byte
	for index := range values {
		if _, err := reader.Read(raw[:]); err != nil {
			return nil, errPQFormatCorrupt
		}
		values[index] = math.Float32frombits(binary.LittleEndian.Uint32(raw[:]))
	}
	return values, nil
}
