package logical

// RetrievalOperatorKind identifies transport-neutral vector retrieval stages.
// The existing GQL path remains transitional until the replacement SEARCH
// grammar is implemented in its owning tranche.
type RetrievalOperatorKind string

const (
	RetrievalResolveEmbeddings  RetrievalOperatorKind = "resolve_embeddings"
	RetrievalVectorExactSearch  RetrievalOperatorKind = "vector_exact_search"
	RetrievalVectorDeltaSearch  RetrievalOperatorKind = "vector_delta_search"
	RetrievalVectorRerank       RetrievalOperatorKind = "vector_rerank"
	RetrievalCandidateIntersect RetrievalOperatorKind = "candidate_intersect"
	RetrievalCandidateUnion     RetrievalOperatorKind = "candidate_union"
	RetrievalEntityAggregate    RetrievalOperatorKind = "entity_aggregate"
	RetrievalTopK               RetrievalOperatorKind = "top_k"
)

type VectorRetrieval struct {
	IndexID                       string
	IndexVersionID                string
	EmbeddingDefinitionVersionIDs []string
	EmbeddingTypeID               string
	EligibleEntityIDs             []string
	Limit                         uint32
	MinimumScore                  *float64
	Freshness                     string
	Coverage                      string
	Accuracy                      string
	PartialResults                string
}
