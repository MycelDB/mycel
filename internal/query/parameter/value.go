// Package parameter defines transport-neutral query parameter values shared by
// adapters, GQL analysis, logical planning, and execution.
package parameter

// TypedVector retains canonical Float32 bytes and immutable embedding-type
// identity without converting components through JSON or Float64.
type TypedVector struct {
	EmbeddingTypeID string `json:"embedding_type_id"`
	Float32LE       []byte `json:"vector_float32_le"`
}
