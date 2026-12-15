package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

type SegmentState string

const (
	SegmentStateWritable SegmentState = "WRITABLE"
	SegmentStateSealed   SegmentState = "SEALED"
	SegmentStateRetired  SegmentState = "RETIRED"
)

type SegmentManifest struct {
	Version           uint32       `json:"version"`
	SegmentID         SegmentID    `json:"segment_id"`
	State             SegmentState `json:"state"`
	FileSize          int64        `json:"file_size"`
	SlotCount         uint64       `json:"slot_count"`
	ChecksumBlockSize uint32       `json:"checksum_block_size"`
	BlockCRC32C       []uint32     `json:"block_crc32c"`
	SegmentSHA256     string       `json:"segment_sha256"`
}

func buildSegmentManifest(file *os.File, header SegmentHeader, slotCount uint64, state SegmentState) (SegmentManifest, error) {
	if state != SegmentStateWritable && state != SegmentStateSealed && state != SegmentStateRetired {
		return SegmentManifest{}, fmt.Errorf("unsupported segment state %q", state)
	}
	if slotCount > header.SlotCapacity {
		return SegmentManifest{}, errors.New("segment slot count exceeds capacity")
	}
	expectedSize := int64(header.DataOffset + slotCount*uint64(header.SlotStride))
	info, err := file.Stat()
	if err != nil {
		return SegmentManifest{}, err
	}
	if info.Size() != expectedSize {
		return SegmentManifest{}, fmt.Errorf("segment size %d, want %d for %d slots", info.Size(), expectedSize, slotCount)
	}
	blockChecksums, err := checksumDataBlocks(file, header, expectedSize)
	if err != nil {
		return SegmentManifest{}, err
	}
	segmentDigest, err := hashFilePrefix(file, expectedSize)
	if err != nil {
		return SegmentManifest{}, err
	}
	return SegmentManifest{
		Version:           1,
		SegmentID:         header.SegmentID,
		State:             state,
		FileSize:          expectedSize,
		SlotCount:         slotCount,
		ChecksumBlockSize: header.ChecksumBlockSize,
		BlockCRC32C:       blockChecksums,
		SegmentSHA256:     hex.EncodeToString(segmentDigest[:]),
	}, nil
}

func verifySegmentManifest(file *os.File, header SegmentHeader, manifest SegmentManifest) error {
	if err := verifySegmentManifestPrefix(file, header, manifest); err != nil {
		return err
	}
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() != manifest.FileSize {
		return fmt.Errorf("vector segment size %d does not match manifest %d", info.Size(), manifest.FileSize)
	}
	return nil
}

func verifySegmentManifestPrefix(file *os.File, header SegmentHeader, manifest SegmentManifest) error {
	if err := validateSegmentManifestShape(header, manifest); err != nil {
		return err
	}
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() < manifest.FileSize {
		return fmt.Errorf("vector segment size %d is shorter than manifest %d", info.Size(), manifest.FileSize)
	}
	checksums, err := checksumDataBlocks(file, header, manifest.FileSize)
	if err != nil {
		return err
	}
	if len(checksums) != len(manifest.BlockCRC32C) {
		return errors.New("vector manifest block count mismatch")
	}
	for index := range checksums {
		if checksums[index] != manifest.BlockCRC32C[index] {
			return fmt.Errorf("authoritative vector block %d checksum mismatch", index)
		}
	}
	digest, err := hashFilePrefix(file, manifest.FileSize)
	if err != nil {
		return err
	}
	if hex.EncodeToString(digest[:]) != manifest.SegmentSHA256 {
		return errors.New("authoritative vector segment SHA-256 mismatch")
	}
	return nil
}

func validateSegmentManifestShape(header SegmentHeader, manifest SegmentManifest) error {
	if manifest.Version != 1 {
		return fmt.Errorf("unsupported vector manifest version %d", manifest.Version)
	}
	if manifest.SegmentID != header.SegmentID {
		return errors.New("vector manifest segment identity mismatch")
	}
	if manifest.State != SegmentStateWritable && manifest.State != SegmentStateSealed && manifest.State != SegmentStateRetired {
		return fmt.Errorf("unsupported vector segment state %q", manifest.State)
	}
	if manifest.ChecksumBlockSize != header.ChecksumBlockSize {
		return errors.New("vector manifest checksum block size mismatch")
	}
	if manifest.SlotCount > header.SlotCapacity {
		return errors.New("vector manifest slot count exceeds segment capacity")
	}
	expectedSize := int64(header.DataOffset + manifest.SlotCount*uint64(header.SlotStride))
	if manifest.FileSize != expectedSize {
		return errors.New("vector manifest file size does not match slot watermark")
	}
	if len(manifest.SegmentSHA256) != sha256.Size*2 {
		return errors.New("vector manifest SHA-256 is invalid")
	}
	return nil
}

func checksumDataBlocks(file *os.File, header SegmentHeader, fileSize int64) ([]uint32, error) {
	dataLength := fileSize - int64(header.DataOffset)
	if dataLength < 0 {
		return nil, errors.New("vector segment is shorter than its data offset")
	}
	if dataLength == 0 {
		return nil, nil
	}
	blockSize := int64(header.ChecksumBlockSize)
	checksums := make([]uint32, 0, (dataLength+blockSize-1)/blockSize)
	buffer := make([]byte, blockSize)
	for offset := int64(0); offset < dataLength; offset += blockSize {
		length := blockSize
		if remaining := dataLength - offset; remaining < length {
			length = remaining
		}
		if _, err := file.ReadAt(buffer[:length], int64(header.DataOffset)+offset); err != nil {
			return nil, err
		}
		checksums = append(checksums, crc32.Checksum(buffer[:length], crcTable))
	}
	return checksums, nil
}

func hashFilePrefix(file *os.File, length int64) ([32]byte, error) {
	hash := sha256.New()
	buffer := make([]byte, DefaultChecksumBlockSize)
	if _, err := io.CopyBuffer(hash, io.NewSectionReader(file, 0, length), buffer); err != nil {
		return [32]byte{}, err
	}
	var result [32]byte
	copy(result[:], hash.Sum(nil))
	return result, nil
}

func readSegmentManifest(path string) (SegmentManifest, error) {
	info, err := os.Stat(path)
	if err != nil {
		return SegmentManifest{}, err
	}
	if info.Size() <= 0 || info.Size() > 1024*1024 {
		return SegmentManifest{}, errors.New("authoritative vector manifest size is invalid")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return SegmentManifest{}, err
	}
	var manifest SegmentManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return SegmentManifest{}, fmt.Errorf("decode vector manifest: %w", err)
	}
	return manifest, nil
}

func writeSegmentManifest(path string, manifest SegmentManifest) error {
	raw, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	temporary := path + ".tmp"
	file, err := os.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := file.Write(raw); err != nil {
		_ = file.Close()
		_ = os.Remove(temporary)
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		_ = os.Remove(temporary)
		return err
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	if err := os.Rename(temporary, path); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}
