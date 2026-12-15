package execution

import (
	"testing"

	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
)

func TestProjectAndFuseAppliesMandatoryConstraintBeforeFusion(t *testing.T) {
	version := profilemodel.Version{RetrievalPaths: []profilemodel.RetrievalPath{{ID: "lexical"}, {ID: "semantic"}}, GraphTraversals: []profilemodel.GraphTraversal{{ID: "allowed", Role: profilemodel.GraphRoleConstraint, InputPathIDs: []string{"semantic"}, EdgeTypeID: "edge"}}, Projection: profilemodel.Projection{Target: profilemodel.ProjectionMatchedEntity, Deduplicate: true}, Fusion: profilemodel.Fusion{Algorithm: profilemodel.FusionWeightedReciprocalRank, ReciprocalRankConstant: 60, Inputs: []profilemodel.FusionInput{{PathID: "lexical", Weight: 1}, {PathID: "semantic", Weight: 1}}, ResultLimit: 10}}
	nodeA := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "a"}
	nodeB := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "b"}
	target := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "target"}
	results, err := ProjectAndFuse(Input{Version: version, Paths: map[string][]Candidate{"lexical": {{Entity: nodeB, Score: 3, Rank: 1}}, "semantic": {{Entity: nodeA, Score: .9, Rank: 1}, {Entity: nodeB, Score: .8, Rank: 2}}}, Traversals: map[string]map[string][]TraversalTarget{"allowed": {nodeA.Key(): {{Entity: target, Depth: 1}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 {
		t.Fatalf("results=%+v", results)
	}
	for _, result := range results {
		for _, evidence := range result.PathEvidence {
			if evidence.PathID == "semantic" && evidence.SourceEntity.ID == "b" {
				t.Fatalf("constraint did not remove semantic b: %+v", results)
			}
		}
	}
}

func TestDiscoveryAddsCandidatesWithoutInheritingSourceScore(t *testing.T) {
	version := profilemodel.Version{RetrievalPaths: []profilemodel.RetrievalPath{{ID: "lexical"}}, GraphTraversals: []profilemodel.GraphTraversal{{ID: "discover", Role: profilemodel.GraphRoleDiscovery, InputPathIDs: []string{"lexical"}, EdgeTypeID: "edge"}}, Projection: profilemodel.Projection{Target: profilemodel.ProjectionMatchedEntity, Deduplicate: true}, Fusion: profilemodel.Fusion{Algorithm: profilemodel.FusionWeightedReciprocalRank, ReciprocalRankConstant: 60, Inputs: []profilemodel.FusionInput{{PathID: "lexical", Weight: 1}}, ResultLimit: 10}}
	source := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "source"}
	target := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "target"}
	results, err := ProjectAndFuse(Input{Version: version, Paths: map[string][]Candidate{"lexical": {{Entity: source, Score: 5, Rank: 1}}}, Traversals: map[string]map[string][]TraversalTarget{"discover": {source.Key(): {{Entity: target, Depth: 2}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 {
		t.Fatalf("results=%+v", results)
	}
	for _, result := range results {
		if result.Entity.ID == "target" {
			if len(result.PathEvidence) != 1 || result.PathEvidence[0].RawScore != 0 || len(result.PathEvidence[0].GraphEvidence) != 1 || result.PathEvidence[0].GraphEvidence[0].Role != string(profilemodel.GraphRoleDiscovery) {
				t.Fatalf("target evidence=%+v", result)
			}
		}
	}
}

func TestProjectionDoesNotInheritSourceScoreAndDeduplicatesByMaximum(t *testing.T) {
	version := profilemodel.Version{RetrievalPaths: []profilemodel.RetrievalPath{{ID: "semantic"}}, GraphTraversals: []profilemodel.GraphTraversal{{ID: "project", Role: profilemodel.GraphRoleExpansion, InputPathIDs: []string{"semantic"}, EdgeTypeID: "edge"}}, Projection: profilemodel.Projection{Target: profilemodel.ProjectionTraversalTarget, TraversalID: "project", Deduplicate: true}, Fusion: profilemodel.Fusion{Algorithm: profilemodel.FusionWeightedReciprocalRank, ReciprocalRankConstant: 60, Inputs: []profilemodel.FusionInput{{PathID: "semantic", Weight: 1}}, ResultLimit: 10}}
	sourceA := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "a"}
	sourceB := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "b"}
	target := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: "target"}
	results, err := ProjectAndFuse(Input{Version: version, Paths: map[string][]Candidate{"semantic": {{Entity: sourceA, Score: .4, Rank: 2}, {Entity: sourceA, Score: .9, Rank: 1}, {Entity: sourceB, Score: .8, Rank: 3}}}, Traversals: map[string]map[string][]TraversalTarget{"project": {sourceA.Key(): {{Entity: target, Depth: 1}}, sourceB.Key(): {{Entity: target, Depth: 1}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].Entity.ID != "target" {
		t.Fatalf("results=%+v", results)
	}
	if len(results[0].PathEvidence) != 1 || results[0].PathEvidence[0].RawScore != 0 {
		t.Fatalf("projected score inherited source score: %+v", results[0])
	}
}
