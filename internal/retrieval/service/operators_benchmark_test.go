package service

import (
	"context"
	"fmt"
	"testing"

	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
)

func BenchmarkVectorExactSearch(b *testing.B) {
	for _, count := range []int{100, 1_000, 10_000} {
		b.Run(fmt.Sprintf("vectors_%d", count), func(b *testing.B) {
			binding := retrievalmodel.CandidateBinding{
				DataRevision:   1,
				IdentityDomain: retrievalmodel.IdentityDomainEmbedding,
				Security: retrievalmodel.SecurityBinding{
					PrincipalID:                 "benchmark-principal",
					AuthorizationRevision:       "benchmark-authorization",
					SecurityPopulationID:        "benchmark-population",
					SecurityPopulationVersionID: "benchmark-population-version",
					MembershipPolicyFingerprint: "benchmark-membership",
					Class:                       indexmodel.SecurityPopulationHomogeneous,
				},
			}
			ids := make([]retrievalmodel.CandidateID, count)
			references := make(map[string]retrievalmodel.EmbeddingReference, count)
			vectors := make(map[string][]byte, count)
			for index := 0; index < count; index++ {
				id := fmt.Sprintf("embedding-%08d", index)
				ids[index] = retrievalmodel.CandidateID(id)
				references[id] = retrievalmodel.EmbeddingReference{
					EmbeddingID: id,
					Entity: retrievalmodel.EntityRef{
						Kind: derivedmodel.EntityKindNode,
						ID:   fmt.Sprintf("node-%08d", index),
					},
				}
				vectors[id] = vectorBytesNoTest(float64(index%17+1), float64(index%11+1))
			}
			candidates, err := retrievalmodel.NewCandidateSet(binding, ids)
			if err != nil {
				b.Fatal(err)
			}
			handle := &fakeVectorHandle{revision: 1, vectors: vectors}
			query := vectorBytesNoTest(1, 1)
			embeddingType := testEmbeddingType()

			b.ReportAllocs()
			b.SetBytes(int64(count * len(query)))
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				scored, err := VectorExactSearch(context.Background(), candidates, references, handle, embeddingType, query, nil, nil, nil)
				if err != nil {
					b.Fatal(err)
				}
				if len(scored) != count {
					b.Fatalf("scored %d vectors, want %d", len(scored), count)
				}
			}
		})
	}
}
