package model

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sort"

	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
)

// CanonicalBatchDigest binds one set and a canonical ordering of logical
// instance identities, represented sources and exact Float32 bytes. Physical
// vector locations and request ordering are deliberately excluded.
func CanonicalBatchDigest(setID SetID, instances []Instance) ([32]byte, error) {
	return canonicalInstanceDigest("myceldb.embedding-batch.v1", setID, instances)
}

// CanonicalSetDigest binds the complete immutable contents of one finalized
// set. It deliberately uses a distinct domain separator from a transport batch
// even when the complete set was uploaded in one batch.
func CanonicalSetDigest(setID SetID, instances []Instance) ([32]byte, error) {
	return canonicalInstanceDigest("myceldb.embedding-set.v1", setID, instances)
}

func canonicalInstanceDigest(domain string, setID SetID, instances []Instance) ([32]byte, error) {
	if setID == "" {
		return [32]byte{}, errors.New("embedding set id is required")
	}
	ordered := append([]Instance(nil), instances...)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].InstanceKey != ordered[j].InstanceKey {
			return ordered[i].InstanceKey < ordered[j].InstanceKey
		}
		return ordered[i].ID < ordered[j].ID
	})
	var out bytes.Buffer
	writeBytes(&out, []byte(domain))
	writeBytes(&out, []byte(setID))
	writeUint64(&out, uint64(len(ordered)))
	for _, instance := range ordered {
		if instance.SetID != setID {
			return [32]byte{}, errors.New("embedding instance belongs to a different set")
		}
		if err := instance.ValidateIdentity(); err != nil {
			return [32]byte{}, err
		}
		writeBytes(&out, []byte(instance.ID))
		writeBytes(&out, []byte(instance.InstanceKey))
		writeSourceSegment(&out, instance.SourceSegment)
		writeDataRefs(&out, instance.RepresentedSources)
		writeBytes(&out, instance.VectorFloat32LE)
	}
	return sha256.Sum256(out.Bytes()), nil
}

func writeSourceSegment(out *bytes.Buffer, segment *SourceSegment) {
	if segment == nil {
		out.WriteByte(0)
		return
	}
	out.WriteByte(1)
	writeBytes(out, []byte(segment.SegmentKey))
	writeUint64(out, segment.Ordinal)
	writeDataRefs(out, segment.Sources)
	writeBytes(out, segment.SourceFingerprint)
}

func writeDataRefs(out *bytes.Buffer, refs []derivedmodel.DataRef) {
	keys := make([]string, 0, len(refs))
	for _, ref := range refs {
		keys = append(keys, ref.Key())
	}
	sort.Strings(keys)
	writeUint64(out, uint64(len(keys)))
	for _, key := range keys {
		writeBytes(out, []byte(key))
	}
}

func writeBytes(out *bytes.Buffer, value []byte) {
	_ = binary.Write(out, binary.BigEndian, uint64(len(value)))
	_, _ = out.Write(value)
}

func writeUint64(out *bytes.Buffer, value uint64) {
	_ = binary.Write(out, binary.BigEndian, value)
}
