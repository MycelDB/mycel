package graphstorage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/graph/model"
)

func TestDecodeNodeSupportsLegacyPayloadWithoutTimestamps(t *testing.T) {
	node := graph.Node{ID: graph.NodeID(uuid.New()), Content: "legacy", Props: map[string]any{"journal_day": 20260102}}

	payload, err := encodeLegacyNodeWithoutTimestamps(node)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeNode(payload)
	if err != nil {
		t.Fatalf("decode legacy node failed: %v", err)
	}
	if got.ID != node.ID || got.Content != node.Content {
		t.Fatalf("unexpected decoded node: %+v", got)
	}
	if got.Props["journal_day"] != int64(20260102) || !got.CreatedAt.IsZero() || !got.UpdatedAt.IsZero() {
		t.Fatalf("unexpected decoded props/timestamps: %+v", got)
	}
}

func TestNodeCodecRoundTripWithNewShape(t *testing.T) {
	node := graph.Node{
		ID:         graph.NodeID(uuid.New()),
		DomainID:   graph.DomainID(uuid.New()),
		Labels:     []string{"Person", "Employee"},
		Properties: map[string]any{"name": "Alice", "age": int64(42)},
		Payload:    map[string]any{"text": "profile"},
		Meta:       map[string]any{"summary": "person profile"},
		CreatedAt:  time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		UpdatedAt:  time.Date(2026, 1, 2, 4, 5, 6, 0, time.UTC),
	}
	encoded, err := encodeNode(node)
	if err != nil {
		t.Fatalf("encodeNode: %v", err)
	}
	got, err := decodeNode(encoded)
	if err != nil {
		t.Fatalf("decodeNode: %v", err)
	}
	if !reflect.DeepEqual(got.Labels, node.Labels) || !reflect.DeepEqual(got.Properties, node.Properties) || !reflect.DeepEqual(got.Payload, node.Payload) || !reflect.DeepEqual(got.Meta, node.Meta) {
		t.Fatalf("new node shape mismatch: got %+v want %+v", got, node)
	}
}

func TestEdgeCodecRoundTripWithNewShape(t *testing.T) {
	edge := graph.Edge{
		ID:         graph.EdgeID(uuid.New()),
		DomainID:   graph.DomainID(uuid.New()),
		FromID:     graph.NodeID(uuid.New()),
		ToID:       graph.NodeID(uuid.New()),
		Labels:     []string{"REFERENCES", "CITES"},
		Properties: map[string]any{"confidence": 0.92, "source": "manual"},
		Payload:    map[string]any{"text": "relationship annotation", "blob_id": "blob_1"},
		Meta:       map[string]any{"created_by": "user_1"},
		CreatedAt:  time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC),
		UpdatedAt:  time.Date(2026, 2, 3, 5, 6, 7, 0, time.UTC),
	}
	encoded, err := encodeEdge(edge)
	if err != nil {
		t.Fatalf("encodeEdge: %v", err)
	}
	got, err := decodeEdge(encoded)
	if err != nil {
		t.Fatalf("decodeEdge: %v", err)
	}
	if got.ID != edge.ID || got.DomainID != edge.DomainID || got.FromID != edge.FromID || got.ToID != edge.ToID || !got.CreatedAt.Equal(edge.CreatedAt) || !got.UpdatedAt.Equal(edge.UpdatedAt) {
		t.Fatalf("edge identity/connectivity mismatch: got %+v want %+v", got, edge)
	}
	if !reflect.DeepEqual(got.Labels, edge.Labels) || !reflect.DeepEqual(got.Properties, edge.Properties) || !reflect.DeepEqual(got.Payload, edge.Payload) || !reflect.DeepEqual(got.Meta, edge.Meta) {
		t.Fatalf("edge shape mismatch: got %+v want %+v", got, edge)
	}
}

func TestNodeCodecRoundTripWithBlobRef(t *testing.T) {
	blobID := graph.BlobID("a665a45920422f9d417e4867efdc4fb8a04a1f3fff1fa07e998e86f7f7a27ae3")
	node := graph.Node{
		ID:        graph.NodeID(uuid.New()),
		BlobRef:   &blobID,
		Content:   "caption",
		Props:     map[string]any{"mime_type": "image/png", "size_bytes": int64(42)},
		CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		UpdatedAt: time.Date(2026, 1, 2, 3, 4, 6, 0, time.UTC),
	}
	payload, err := encodeNode(node)
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}
	got, err := decodeNode(payload)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if got.BlobRef == nil || *got.BlobRef != blobID {
		t.Fatalf("blob ref mismatch: %+v", got.BlobRef)
	}
	if got.ID != node.ID || got.Content != node.Content || !got.CreatedAt.Equal(node.CreatedAt) || !got.UpdatedAt.Equal(node.UpdatedAt) {
		t.Fatalf("unexpected decoded node: %+v", got)
	}
}

func TestNodeCodecRoundTripWithoutBlobRef(t *testing.T) {
	node := graph.Node{ID: graph.NodeID(uuid.New()), Content: "plain", Props: map[string]any{}}
	payload, err := encodeNode(node)
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}
	got, err := decodeNode(payload)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if got.BlobRef != nil {
		t.Fatalf("expected nil blob ref, got %v", *got.BlobRef)
	}
}

func TestDecodeNodeSupportsPreBlobRecords(t *testing.T) {
	// Records written before blob support end right after the props map.
	node := graph.Node{ID: graph.NodeID(uuid.New()), Content: "old", Props: map[string]any{"k": "v"}, CreatedAt: time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC), UpdatedAt: time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC)}
	payload, err := encodePreBlobNode(node)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeNode(payload)
	if err != nil {
		t.Fatalf("decode pre-blob node failed: %v", err)
	}
	if got.BlobRef != nil {
		t.Fatalf("expected nil blob ref, got %v", *got.BlobRef)
	}
	if got.Content != node.Content || !got.CreatedAt.Equal(node.CreatedAt) {
		t.Fatalf("unexpected decoded node: %+v", got)
	}
}

func TestGraphCodecRejectsTruncatedLengthsBeforeReadingElements(t *testing.T) {
	tests := []struct {
		name    string
		element []byte // one element on disk; the count declares two
		decode  func(*bytes.Reader) error
	}{
		{"string", []byte{'x'}, func(r *bytes.Reader) error { _, err := readString(r); return err }},
		{"string slice", []byte{0, 0, 0, 1, 'x'}, func(r *bytes.Reader) error { _, err := readStringSlice(r); return err }},
		{"map", []byte{0, 0, 0, 1, 'x', valueNil}, func(r *bytes.Reader) error { _, err := readMap(r); return err }},
		{"array", []byte{valueNil}, func(r *bytes.Reader) error { _, err := readValue(r, 1); return err }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var data []byte
			if tt.name == "array" {
				data = append(data, valueArray)
			}
			data = binary.BigEndian.AppendUint32(data, 2)
			data = append(data, tt.element...)
			r := bytes.NewReader(data)
			if err := tt.decode(r); !errors.Is(err, ErrInvalidRecord) || !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("expected a truncated record error, got %v", err)
			}
			if got := r.Len(); got != len(tt.element) {
				t.Fatalf("decoded element bytes before validating length: %d bytes remain, want %d", got, len(tt.element))
			}
		})
	}
}

func TestGraphCodecReadsStringEndingAtRecordBoundary(t *testing.T) {
	for _, str := range []string{"", "text"} {
		var data bytes.Buffer
		writeString(&data, str)
		r := bytes.NewReader(data.Bytes())
		if got, err := readString(r); err != nil || got != str || r.Len() != 0 {
			t.Fatalf("string at boundary: got %q, remaining=%d, err=%v", got, r.Len(), err)
		}
	}
}

func TestGraphCodecAcceptsCollectionsBeyondInitialCapacity(t *testing.T) {
	n := maxInitialCollectionCapacity + 2
	labels, items := make([]string, n), make([]any, n)
	fields := make(map[string]any, n)
	for i := range labels {
		labels[i] = string(rune('A' + i))
		items[i] = int64(i)
		fields[labels[i]] = items[i]
	}
	node := graph.Node{ID: uuid.New(), Labels: labels, Properties: fields, Payload: map[string]any{"items": items}}
	raw, err := encodeNode(node)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeNode(raw)
	if err != nil || !reflect.DeepEqual(got.Labels, labels) || !reflect.DeepEqual(got.Properties, fields) || !reflect.DeepEqual(got.Payload, node.Payload) {
		t.Fatalf("collections did not round-trip across the initial capacity: %v", err)
	}
}

func TestGraphCodecNestingLimit(t *testing.T) {
	var nested any = "leaf"
	// Put both maps and arrays on one path; the field map itself counts.
	for i := 1; i < maxEncodedValueNesting; i++ {
		if i%2 == 0 {
			nested = map[string]any{"child": nested}
		} else {
			nested = []any{nested}
		}
	}
	fields := map[string]any{"value": nested}
	node := graph.Node{ID: uuid.New(), Props: fields}
	edge := graph.Edge{ID: uuid.New(), FromID: uuid.New(), ToID: uuid.New(), Properties: fields}
	nodeRaw, err := encodeNode(node)
	if err != nil {
		t.Fatalf("node at nesting limit: %v", err)
	}
	if got, err := decodeNode(nodeRaw); err != nil || !reflect.DeepEqual(got.Props, fields) {
		t.Fatalf("node at nesting limit did not round-trip: %v", err)
	}
	edgeRaw, err := encodeEdge(edge)
	if err != nil {
		t.Fatalf("edge at nesting limit: %v", err)
	}
	if got, err := decodeEdge(edgeRaw); err != nil || !reflect.DeepEqual(got.Properties, fields) {
		t.Fatalf("edge at nesting limit did not round-trip: %v", err)
	}

	var mapRaw bytes.Buffer
	if err := writeMap(&mapRaw, fields); err != nil {
		t.Fatal(err)
	}
	// Model an existing record one container beyond the new limit by adding
	// an outer map to the valid, bounded encoding rather than using the encoder.
	var wrapped bytes.Buffer
	wrapped.Write(binary.BigEndian.AppendUint32(nil, 1))
	writeString(&wrapped, "outer")
	wrapped.WriteByte(valueMap)
	wrapped.Write(mapRaw.Bytes())
	const timestampBytes = 16
	_, _, nodeFields, err := decodeNodePrefix(nodeRaw)
	if err != nil {
		t.Fatal(err)
	}
	propsStart := len(nodeRaw) - nodeFields.Len() + timestampBytes
	tooDeep := append(bytes.Clone(nodeRaw[:propsStart]), wrapped.Bytes()...)
	tooDeep = append(tooDeep, nodeRaw[propsStart+mapRaw.Len():]...)
	if _, err := decodeNode(tooDeep); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("timestamped node beyond nesting limit: got %v, want ErrUnsupported", err)
	}
	if _, err := readMap(bytes.NewReader(wrapped.Bytes())); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("map beyond nesting limit: got %v, want ErrUnsupported", err)
	}

	node.Props = map[string]any{"outer": fields}
	edge.Properties = map[string]any{"outer": fields}
	if raw, err := encodeNode(node); raw != nil || !errors.Is(err, ErrUnsupported) {
		t.Fatalf("encoder should refuse a node the decoder would reject: %v", err)
	}
	if raw, err := encodeEdge(edge); raw != nil || !errors.Is(err, ErrUnsupported) {
		t.Fatalf("encoder should refuse an edge the decoder would reject: %v", err)
	}
}

func encodePreBlobNode(node graph.Node) ([]byte, error) {
	var b bytes.Buffer
	writeUUID(&b, node.ID)
	b.WriteByte(0)
	writeString(&b, node.Content)
	writeTime(&b, node.CreatedAt)
	writeTime(&b, node.UpdatedAt)
	if err := writeMap(&b, node.Props); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

func encodeLegacyNodeWithoutTimestamps(node graph.Node) ([]byte, error) {
	var b bytes.Buffer
	writeUUID(&b, node.ID)
	b.WriteByte(0)
	writeString(&b, node.Content)
	if err := writeMap(&b, node.Props); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}
