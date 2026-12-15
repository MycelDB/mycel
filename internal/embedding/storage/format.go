package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/google/uuid"
)

const (
	HeaderSize               = 4 * 1024
	SlotAlignment            = 64
	MinimumChecksumBlockSize = 64 * 1024
	DefaultChecksumBlockSize = 1 * 1024 * 1024
	MaximumChecksumBlockSize = 16 * 1024 * 1024
	DefaultTargetSegmentSize = 256 * 1024 * 1024
	HardMaximumSegmentSize   = 1 * 1024 * 1024 * 1024
	MaximumDimensions        = 8192
	ComponentWidthBytes      = 4
	formatVersion            = 1
	componentFormatFloat32   = 1
	checksumAlgorithmCRC32C  = 1
	headerChecksumOffset     = HeaderSize - 4
)

var (
	segmentMagic = [8]byte{'M', 'Y', 'C', 'L', 'V', 'E', 'C', '1'}
	crcTable     = crc32.MakeTable(crc32.Castagnoli)
)

type SegmentID string

type TypeDescriptor struct {
	EmbeddingTypeID          string   `json:"embedding_type_id"`
	EmbeddingTypeFingerprint [32]byte `json:"embedding_type_fingerprint"`
	Dimensions               uint32   `json:"dimensions"`
}

type SegmentHeader struct {
	SegmentID                SegmentID
	EmbeddingTypeID          string
	EmbeddingTypeFingerprint [32]byte
	Dimensions               uint32
	SlotStride               uint32
	SlotCapacity             uint64
	DataOffset               uint64
	ChecksumBlockSize        uint32
}

func NewSegmentHeader(segmentID SegmentID, descriptor TypeDescriptor, maximumSegmentBytes int64, checksumBlockSize uint32) (SegmentHeader, error) {
	if _, err := uuid.Parse(string(segmentID)); err != nil {
		return SegmentHeader{}, errors.New("segment id must be a UUID")
	}
	if _, err := uuid.Parse(descriptor.EmbeddingTypeID); err != nil {
		return SegmentHeader{}, errors.New("embedding type id must be a UUID")
	}
	if descriptor.EmbeddingTypeFingerprint == ([32]byte{}) {
		return SegmentHeader{}, errors.New("embedding type fingerprint is required")
	}
	if descriptor.Dimensions == 0 || descriptor.Dimensions > MaximumDimensions {
		return SegmentHeader{}, fmt.Errorf("dimensions must be between 1 and %d", MaximumDimensions)
	}
	if maximumSegmentBytes > HardMaximumSegmentSize {
		return SegmentHeader{}, fmt.Errorf("segment size %d exceeds hard ceiling %d", maximumSegmentBytes, HardMaximumSegmentSize)
	}
	if checksumBlockSize == 0 {
		checksumBlockSize = DefaultChecksumBlockSize
	}
	if checksumBlockSize < MinimumChecksumBlockSize || checksumBlockSize > MaximumChecksumBlockSize {
		return SegmentHeader{}, fmt.Errorf("checksum block size must be between %d and %d bytes", MinimumChecksumBlockSize, MaximumChecksumBlockSize)
	}
	rawBytes := uint64(descriptor.Dimensions) * ComponentWidthBytes
	stride := alignUp(rawBytes, SlotAlignment)
	if maximumSegmentBytes < HeaderSize+int64(stride) {
		return SegmentHeader{}, errors.New("segment size cannot hold one vector slot")
	}
	capacity := uint64(maximumSegmentBytes-HeaderSize) / stride
	return SegmentHeader{
		SegmentID:                segmentID,
		EmbeddingTypeID:          descriptor.EmbeddingTypeID,
		EmbeddingTypeFingerprint: descriptor.EmbeddingTypeFingerprint,
		Dimensions:               descriptor.Dimensions,
		SlotStride:               uint32(stride),
		SlotCapacity:             capacity,
		DataOffset:               HeaderSize,
		ChecksumBlockSize:        checksumBlockSize,
	}, nil
}

func (h SegmentHeader) Descriptor() TypeDescriptor {
	return TypeDescriptor{
		EmbeddingTypeID:          h.EmbeddingTypeID,
		EmbeddingTypeFingerprint: h.EmbeddingTypeFingerprint,
		Dimensions:               h.Dimensions,
	}
}

func (h SegmentHeader) RawVectorBytes() uint32 { return h.Dimensions * ComponentWidthBytes }

func (h SegmentHeader) Encode() ([]byte, error) {
	segmentUUID, err := uuid.Parse(string(h.SegmentID))
	if err != nil {
		return nil, errors.New("segment id must be a UUID")
	}
	typeUUID, err := uuid.Parse(h.EmbeddingTypeID)
	if err != nil {
		return nil, errors.New("embedding type id must be a UUID")
	}
	if h.DataOffset != HeaderSize || h.SlotStride == 0 || h.SlotStride%SlotAlignment != 0 || h.SlotCapacity == 0 {
		return nil, errors.New("invalid segment header layout")
	}
	out := make([]byte, HeaderSize)
	copy(out[0:8], segmentMagic[:])
	binary.LittleEndian.PutUint32(out[8:12], formatVersion)
	binary.LittleEndian.PutUint32(out[12:16], HeaderSize)
	copy(out[16:32], segmentUUID[:])
	copy(out[32:48], typeUUID[:])
	copy(out[48:80], h.EmbeddingTypeFingerprint[:])
	binary.LittleEndian.PutUint32(out[80:84], h.Dimensions)
	binary.LittleEndian.PutUint16(out[84:86], componentFormatFloat32)
	binary.LittleEndian.PutUint16(out[86:88], ComponentWidthBytes)
	binary.LittleEndian.PutUint32(out[88:92], h.SlotStride)
	binary.LittleEndian.PutUint64(out[92:100], h.SlotCapacity)
	binary.LittleEndian.PutUint64(out[100:108], h.DataOffset)
	binary.LittleEndian.PutUint32(out[108:112], h.ChecksumBlockSize)
	binary.LittleEndian.PutUint16(out[112:114], checksumAlgorithmCRC32C)
	checksum := crc32.Checksum(out[:headerChecksumOffset], crcTable)
	binary.LittleEndian.PutUint32(out[headerChecksumOffset:], checksum)
	return out, nil
}

func DecodeSegmentHeader(raw []byte) (SegmentHeader, error) {
	if len(raw) != HeaderSize {
		return SegmentHeader{}, fmt.Errorf("segment header length %d, want %d", len(raw), HeaderSize)
	}
	if string(raw[:8]) != string(segmentMagic[:]) {
		return SegmentHeader{}, errors.New("unknown authoritative vector segment magic")
	}
	if version := binary.LittleEndian.Uint32(raw[8:12]); version != formatVersion {
		return SegmentHeader{}, fmt.Errorf("unsupported authoritative vector segment version %d", version)
	}
	if length := binary.LittleEndian.Uint32(raw[12:16]); length != HeaderSize {
		return SegmentHeader{}, fmt.Errorf("segment header length field %d, want %d", length, HeaderSize)
	}
	storedChecksum := binary.LittleEndian.Uint32(raw[headerChecksumOffset:])
	if actual := crc32.Checksum(raw[:headerChecksumOffset], crcTable); actual != storedChecksum {
		return SegmentHeader{}, errors.New("authoritative vector segment header checksum mismatch")
	}
	segmentUUID, err := uuid.FromBytes(raw[16:32])
	if err != nil {
		return SegmentHeader{}, errors.New("invalid segment UUID")
	}
	typeUUID, err := uuid.FromBytes(raw[32:48])
	if err != nil {
		return SegmentHeader{}, errors.New("invalid embedding type UUID")
	}
	var fingerprint [32]byte
	copy(fingerprint[:], raw[48:80])
	header := SegmentHeader{
		SegmentID:                SegmentID(segmentUUID.String()),
		EmbeddingTypeID:          typeUUID.String(),
		EmbeddingTypeFingerprint: fingerprint,
		Dimensions:               binary.LittleEndian.Uint32(raw[80:84]),
		SlotStride:               binary.LittleEndian.Uint32(raw[88:92]),
		SlotCapacity:             binary.LittleEndian.Uint64(raw[92:100]),
		DataOffset:               binary.LittleEndian.Uint64(raw[100:108]),
		ChecksumBlockSize:        binary.LittleEndian.Uint32(raw[108:112]),
	}
	if binary.LittleEndian.Uint16(raw[84:86]) != componentFormatFloat32 || binary.LittleEndian.Uint16(raw[86:88]) != ComponentWidthBytes {
		return SegmentHeader{}, errors.New("unsupported authoritative vector component format")
	}
	if binary.LittleEndian.Uint16(raw[112:114]) != checksumAlgorithmCRC32C {
		return SegmentHeader{}, errors.New("unsupported authoritative vector checksum algorithm")
	}
	if header.EmbeddingTypeFingerprint == ([32]byte{}) {
		return SegmentHeader{}, errors.New("authoritative vector type fingerprint is missing")
	}
	if header.Dimensions == 0 || header.Dimensions > MaximumDimensions {
		return SegmentHeader{}, errors.New("invalid authoritative vector dimensions")
	}
	expectedStride := alignUp(uint64(header.Dimensions)*ComponentWidthBytes, SlotAlignment)
	if header.SlotStride != uint32(expectedStride) || header.SlotCapacity == 0 || header.DataOffset != HeaderSize {
		return SegmentHeader{}, errors.New("invalid authoritative vector segment layout")
	}
	if header.ChecksumBlockSize < MinimumChecksumBlockSize || header.ChecksumBlockSize > MaximumChecksumBlockSize {
		return SegmentHeader{}, errors.New("invalid authoritative vector checksum block size")
	}
	maximumCapacity := uint64(HardMaximumSegmentSize-HeaderSize) / uint64(header.SlotStride)
	if header.SlotCapacity > maximumCapacity {
		return SegmentHeader{}, errors.New("authoritative vector segment capacity exceeds hard size ceiling")
	}
	return header, nil
}

func alignUp(value, alignment uint64) uint64 {
	return (value + alignment - 1) / alignment * alignment
}
