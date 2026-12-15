package graphstorage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"github.com/google/uuid"

	"github.com/myceldb/mycel/internal/encryption"
	"github.com/myceldb/mycel/internal/fsperm"
)

var segmentMagic = [4]byte{'K', 'S', 'E', 'G'}
var recordMagic = [4]byte{'K', 'R', 'E', 'C'}

const segmentVersion uint16 = 1
const recordVersion uint16 = 1

const (
	magicLen    = 4
	versionLen  = 2
	kindLen     = 1
	reservedLen = 1
	uuidLen     = 16
	uint32Len   = 4
)

const (
	segmentMagicOffset   = 0
	segmentVersionOffset = segmentMagicOffset + magicLen
	segmentKindOffset    = segmentVersionOffset + versionLen
	segmentHeaderLen     = segmentKindOffset + kindLen + reservedLen
)

const (
	recordMagicOffset      = 0
	recordVersionOffset    = recordMagicOffset + magicLen
	recordKindOffset       = recordVersionOffset + versionLen
	recordTxnIDOffset      = recordKindOffset + kindLen + reservedLen
	recordEntityIDOffset   = recordTxnIDOffset + uuidLen
	recordPayloadLenOffset = recordEntityIDOffset + uuidLen
	recordCRCOffset        = recordPayloadLenOffset + uint32Len
	recordHeaderLen        = recordCRCOffset + uint32Len
)

type segment struct {
	id         string
	path       string
	kind       SegmentKind
	file       *os.File
	encryption *encryption.Service
}
type recordHeader struct {
	kind       RecordKind
	txnID      uuid.UUID
	entityID   uuid.UUID
	payloadLen uint32
	crc        uint32
}
type scannedRecord struct {
	header   recordHeader
	location RecordLocation
	payload  []byte
}

func openSegment(path string, kind SegmentKind, enc ...*encryption.Service) (*segment, error) {
	if err := os.MkdirAll(filepath.Dir(path), fsperm.PrivateDir); err != nil {
		return nil, err
	}
	exists := true
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			exists = false
		} else {
			return nil, err
		}
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, fsperm.PrivateFile)
	if err != nil {
		return nil, err
	}
	var svc *encryption.Service
	if len(enc) > 0 {
		svc = enc[0]
	}
	s := &segment{id: filepath.Base(path), path: path, kind: kind, file: f, encryption: svc}
	if !exists || fileSize(f) == 0 {
		if err := s.writeHeader(); err != nil {
			_ = f.Close()
			return nil, err
		}
	} else if err := s.verifyHeader(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return s, nil
}

func (s *segment) writeHeader() error {
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	buf := make([]byte, segmentHeaderLen)
	copy(buf[segmentMagicOffset:segmentVersionOffset], segmentMagic[:])
	binary.BigEndian.PutUint16(buf[segmentVersionOffset:segmentKindOffset], segmentVersion)
	buf[segmentKindOffset] = byte(s.kind)
	_, err := s.file.Write(buf)
	return err
}
func (s *segment) verifyHeader() error {
	f, err := os.Open(s.path)
	if err != nil {
		return err
	}
	defer f.Close()
	buf := make([]byte, segmentHeaderLen)
	if _, err := io.ReadFull(f, buf); err != nil {
		return err
	}
	if string(buf[segmentMagicOffset:segmentVersionOffset]) != string(segmentMagic[:]) || binary.BigEndian.Uint16(buf[segmentVersionOffset:segmentKindOffset]) != segmentVersion || buf[segmentKindOffset] != byte(s.kind) {
		return fmt.Errorf("%w: bad segment header %s", ErrInvalidRecord, s.path)
	}
	return nil
}
func (s *segment) appendRecord(kind RecordKind, txnID, entityID uuid.UUID, payload []byte) (RecordLocation, error) {
	off, err := s.file.Seek(0, io.SeekEnd)
	if err != nil {
		return RecordLocation{}, err
	}
	if s.encryption != nil && s.encryption.Enabled() {
		payload, err = s.encryption.EncryptRecord(context.Background(), payload, graphRecordAAD(s.id, s.kind, kind, txnID, entityID))
		if err != nil {
			return RecordLocation{}, err
		}
	}
	header := make([]byte, recordHeaderLen)
	copy(header[recordMagicOffset:recordVersionOffset], recordMagic[:])
	binary.BigEndian.PutUint16(header[recordVersionOffset:recordKindOffset], recordVersion)
	header[recordKindOffset] = byte(kind)
	copy(header[recordTxnIDOffset:recordEntityIDOffset], txnID[:])
	copy(header[recordEntityIDOffset:recordPayloadLenOffset], entityID[:])
	binary.BigEndian.PutUint32(header[recordPayloadLenOffset:recordCRCOffset], uint32(len(payload)))
	binary.BigEndian.PutUint32(header[recordCRCOffset:recordHeaderLen], crc32.ChecksumIEEE(payload))
	if _, err := s.file.Write(header); err != nil {
		return RecordLocation{}, err
	}
	if len(payload) > 0 {
		if _, err := s.file.Write(payload); err != nil {
			return RecordLocation{}, err
		}
	}
	return RecordLocation{Segment: s.id, Offset: off, Length: uint32(recordHeaderLen + len(payload))}, nil
}
func (s *segment) sync() error { return s.file.Sync() }
func (s *segment) size() (int64, error) {
	st, err := s.file.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}
func (s *segment) close() error { return s.file.Close() }

func scanSegment(path string, kind SegmentKind, enc *encryption.Service, visit func(scannedRecord) error) error {
	return scanSegmentFrom(path, kind, enc, segmentHeaderLen, visit)
}

func scanSegmentFrom(path string, kind SegmentKind, enc *encryption.Service, startOffset int64, visit func(scannedRecord) error) error {
	return scanSegmentFromContext(context.Background(), path, kind, enc, startOffset, visit)
}

func scanSegmentFromContext(ctx context.Context, path string, kind SegmentKind, enc *encryption.Service, startOffset int64, visit func(scannedRecord) error) error {
	return scanSegmentFromContextFilter(ctx, path, kind, enc, startOffset, nil, visit)
}

// scanSegmentFromFilter may skip payload validation and decoding for records the
// caller proves are uncommitted. This lets recovery ignore corrupt prepared
// payloads that have no authoritative commit record while retaining strict
// validation for every visible record.
func scanSegmentFromFilter(path string, kind SegmentKind, enc *encryption.Service, startOffset int64, accept func(recordHeader) bool, visit func(scannedRecord) error) error {
	return scanSegmentFromContextFilter(context.Background(), path, kind, enc, startOffset, accept, visit)
}

func scanSegmentFromContextFilter(ctx context.Context, path string, kind SegmentKind, enc *encryption.Service, startOffset int64, accept func(recordHeader) bool, visit func(scannedRecord) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := make([]byte, segmentHeaderLen)
	if _, err := io.ReadFull(f, h); err != nil {
		return err
	}
	if string(h[segmentMagicOffset:segmentVersionOffset]) != string(segmentMagic[:]) || binary.BigEndian.Uint16(h[segmentVersionOffset:segmentKindOffset]) != segmentVersion || h[segmentKindOffset] != byte(kind) {
		return fmt.Errorf("%w: bad segment header %s", ErrInvalidRecord, path)
	}
	if startOffset < segmentHeaderLen {
		startOffset = segmentHeaderLen
	}
	if _, err := f.Seek(startOffset, io.SeekStart); err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		off, _ := f.Seek(0, io.SeekCurrent)
		buf := make([]byte, recordHeaderLen)
		_, err := io.ReadFull(f, buf)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil
			}
			return err
		}
		if string(buf[recordMagicOffset:recordVersionOffset]) != string(recordMagic[:]) || binary.BigEndian.Uint16(buf[recordVersionOffset:recordKindOffset]) != recordVersion {
			return fmt.Errorf("%w: bad record header at %s:%d", ErrInvalidRecord, path, off)
		}
		var txnID, entityID uuid.UUID
		copy(txnID[:], buf[recordTxnIDOffset:recordEntityIDOffset])
		copy(entityID[:], buf[recordEntityIDOffset:recordPayloadLenOffset])
		l := binary.BigEndian.Uint32(buf[recordPayloadLenOffset:recordCRCOffset])
		crc := binary.BigEndian.Uint32(buf[recordCRCOffset:recordHeaderLen])
		payload := make([]byte, l)
		if l > 0 {
			if _, err := io.ReadFull(f, payload); err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					return nil
				}
				return err
			}
		}
		recordKind := RecordKind(buf[recordKindOffset])
		header := recordHeader{kind: recordKind, txnID: txnID, entityID: entityID, payloadLen: l, crc: crc}
		if accept != nil && !accept(header) {
			continue
		}
		if crc32.ChecksumIEEE(payload) != crc {
			return fmt.Errorf("%w: bad crc at %s:%d", ErrInvalidRecord, path, off)
		}
		if enc != nil {
			var err error
			payload, err = enc.DecryptRecord(ctx, payload, graphRecordAAD(filepath.Base(path), kind, recordKind, txnID, entityID))
			if err != nil {
				return err
			}
		}
		if err := visit(scannedRecord{header: header, location: RecordLocation{Segment: filepath.Base(path), Offset: off, Length: uint32(recordHeaderLen) + l}, payload: payload}); err != nil {
			return err
		}
	}
}
func graphRecordAAD(segmentID string, segmentKind SegmentKind, recordKind RecordKind, txnID, entityID uuid.UUID) []byte {
	return []byte(fmt.Sprintf("graph-segment:v1:segment=%s:segment_kind=%d:record_kind=%d:txn=%s:entity=%s", segmentID, segmentKind, recordKind, txnID, entityID))
}

func fileSize(f *os.File) int64 {
	st, err := f.Stat()
	if err != nil {
		return 0
	}
	return st.Size()
}
