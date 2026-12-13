package model

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
)

func TestStructuralFingerprintCanonicalizesSetLikeConfiguration(t *testing.T) {
	version := validVersion(t)
	left, err := StructuralFingerprint(version)
	if err != nil {
		t.Fatalf("StructuralFingerprint() error = %v", err)
	}
	version.Membership.EmbeddingDefinitionVersionIDs = []string{version.Membership.EmbeddingDefinitionVersionIDs[1], version.Membership.EmbeddingDefinitionVersionIDs[0], version.Membership.EmbeddingDefinitionVersionIDs[0]}
	version.VectorConfiguration.PermittedAlgorithms = []Algorithm{AlgorithmFlat, AlgorithmFlat}
	right, err := StructuralFingerprint(version)
	if err != nil {
		t.Fatalf("StructuralFingerprint(reordered) error = %v", err)
	}
	if left != right {
		t.Fatalf("fingerprints differ: %q != %q", left, right)
	}
	version.VectorConfiguration.Metric = MetricSquaredL2
	changed, err := StructuralFingerprint(version)
	if err != nil {
		t.Fatalf("StructuralFingerprint(changed) error = %v", err)
	}
	if changed == left {
		t.Fatal("metric change did not change structural fingerprint")
	}
}

func TestVersionValidateAcceptsBoundedHNSWAndRejectsInvalidConfiguration(t *testing.T) {
	version := validVersion(t)
	if err := version.Validate(); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
	version.VectorConfiguration.PermittedAlgorithms = []Algorithm{AlgorithmHNSW, AlgorithmFlat}
	version.VectorConfiguration.Dimensions = 768
	version = version.Normalized()
	if version.VectorConfiguration.HNSW == nil || version.VectorConfiguration.HNSW.MaximumConnections != HNSWDefaultMaximumConnections || version.VectorConfiguration.HNSW.ConstructionEffort != HNSWDefaultConstructionEffort {
		t.Fatalf("HNSW defaults = %+v", version.VectorConfiguration.HNSW)
	}
	version.StructuralFingerprint, _ = StructuralFingerprint(version)
	version.ETag, _ = VersionETag(version)
	if err := version.Validate(); err != nil {
		t.Fatalf("Validate(HNSW) error = %v", err)
	}
	baseline := version.StructuralFingerprint
	version.VectorConfiguration.HNSW.ConstructionEffort++
	version.StructuralFingerprint, _ = StructuralFingerprint(version)
	version.ETag, _ = VersionETag(version)
	if version.StructuralFingerprint == baseline {
		t.Fatal("HNSW construction change did not change structural fingerprint")
	}
	if err := version.Validate(); err != nil {
		t.Fatalf("Validate(changed HNSW) error = %v", err)
	}

	invalid := validVersion(t)
	invalid.VectorConfiguration.PermittedAlgorithms = []Algorithm{"IVF"}
	invalid.StructuralFingerprint, _ = StructuralFingerprint(invalid)
	invalid.ETag, _ = VersionETag(invalid)
	if err := invalid.Validate(); err == nil {
		t.Fatal("Validate() accepted an unsupported algorithm")
	}
	invalid = validVersion(t)
	invalid.VectorConfiguration.HNSW = &HNSWConstructionConfiguration{MaximumConnections: HNSWDefaultMaximumConnections, ConstructionEffort: HNSWDefaultConstructionEffort}
	invalid.StructuralFingerprint, _ = StructuralFingerprint(invalid)
	invalid.ETag, _ = VersionETag(invalid)
	if err := invalid.Validate(); err == nil {
		t.Fatal("Validate() accepted HNSW construction without HNSW permission")
	}
	invalid = validVersion(t)
	invalid.StructuralFingerprint = digestOf("wrong")
	if err := invalid.Validate(); err == nil {
		t.Fatal("Validate() accepted a mismatched structural fingerprint")
	}
}

func TestLexicalVersionValidationAndCanonicalFingerprint(t *testing.T) {
	version := validLexicalVersion(t)
	if err := version.Validate(); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
	left := version.StructuralFingerprint
	version.Membership.LexicalProjections[0].Fields[0], version.Membership.LexicalProjections[0].Fields[1] = version.Membership.LexicalProjections[0].Fields[1], version.Membership.LexicalProjections[0].Fields[0]
	version.LexicalConfiguration.DefaultRanking.Fields[0], version.LexicalConfiguration.DefaultRanking.Fields[1] = version.LexicalConfiguration.DefaultRanking.Fields[1], version.LexicalConfiguration.DefaultRanking.Fields[0]
	right, err := StructuralFingerprint(version)
	if err != nil {
		t.Fatal(err)
	}
	if left != right {
		t.Fatalf("lexical fingerprint is not canonical: %q != %q", left, right)
	}
	caseVariant := version
	caseVariant.Membership.LexicalProjections = append([]LexicalDocumentProjection(nil), version.Membership.LexicalProjections...)
	caseVariant.Membership.LexicalProjections[0].ProjectionID = strings.ToUpper(caseVariant.Membership.LexicalProjections[0].ProjectionID)
	caseVariant.Membership.LexicalProjections[0].Fields = append([]LexicalFieldConfiguration(nil), version.Membership.LexicalProjections[0].Fields...)
	for index := range caseVariant.Membership.LexicalProjections[0].Fields {
		field := &caseVariant.Membership.LexicalProjections[0].Fields[index]
		field.LexicalFieldID = strings.ToUpper(field.LexicalFieldID)
		field.SourceFieldID = strings.ToUpper(field.SourceFieldID)
		field.IndexAnalyzerVersionID = strings.ToUpper(field.IndexAnalyzerVersionID)
		field.SearchAnalyzerVersionID = strings.ToUpper(field.SearchAnalyzerVersionID)
	}
	ranking := *version.LexicalConfiguration
	ranking.DefaultRanking.Fields = append([]LexicalFieldRanking(nil), version.LexicalConfiguration.DefaultRanking.Fields...)
	for index := range ranking.DefaultRanking.Fields {
		ranking.DefaultRanking.Fields[index].LexicalFieldID = strings.ToUpper(ranking.DefaultRanking.Fields[index].LexicalFieldID)
	}
	caseVariant.LexicalConfiguration = &ranking
	caseFingerprint, err := StructuralFingerprint(caseVariant)
	if err != nil {
		t.Fatal(err)
	}
	if left != caseFingerprint {
		t.Fatalf("lexical UUID case changed the fingerprint: %q != %q", left, caseFingerprint)
	}

	invalid := validLexicalVersion(t)
	invalid.VectorConfiguration.EmbeddingTypeID = uuid.NewString()
	invalid.StructuralFingerprint, _ = StructuralFingerprint(invalid)
	invalid.ETag, _ = VersionETag(invalid)
	if err := invalid.Validate(); err == nil {
		t.Fatal("Validate() accepted vector configuration on a lexical version")
	}
	invalid = validLexicalVersion(t)
	invalid.LexicalConfiguration.DefaultRanking.Fields[1].LexicalFieldID = invalid.LexicalConfiguration.DefaultRanking.Fields[0].LexicalFieldID
	invalid.StructuralFingerprint, _ = StructuralFingerprint(invalid)
	invalid.ETag, _ = VersionETag(invalid)
	if err := invalid.Validate(); err == nil {
		t.Fatal("Validate() accepted duplicate BM25F field configuration")
	}
	invalid = validLexicalVersion(t)
	invalid.Membership.LexicalProjections = append(invalid.Membership.LexicalProjections, invalid.Membership.LexicalProjections[0])
	invalid.StructuralFingerprint, _ = StructuralFingerprint(invalid)
	invalid.ETag, _ = VersionETag(invalid)
	if err := invalid.Validate(); err == nil {
		t.Fatal("Validate() accepted duplicate lexical projection identity")
	}
}

func TestValidateCatalogChecksActivePointerAndPopulationBinding(t *testing.T) {
	version := validVersion(t)
	index := Index{
		ID: version.IndexID, SpaceID: version.SpaceID, DomainID: version.DomainID, Key: "primary", DisplayName: "Primary",
		Kind: KindVector, ActiveVersionID: version.ID, Revision: 7, CreateTime: version.CreateTime, UpdateTime: version.UpdateTime,
	}
	index.ETag, _ = IndexETag(index)
	populationVersion := SecurityPopulationVersion{
		ID: version.SecurityPopulation.SecurityPopulationVersionID, SecurityPopulationID: version.SecurityPopulation.SecurityPopulationID,
		Version: 1, SpaceID: version.SpaceID, DomainID: version.DomainID, Class: SecurityPopulationHomogeneous,
		MembershipPolicyFingerprint: version.SecurityPopulation.MembershipPolicyFingerprint,
		Revision:                    5, CreateTime: version.CreateTime,
	}
	population := SecurityPopulation{
		ID: populationVersion.SecurityPopulationID, SpaceID: version.SpaceID, DomainID: version.DomainID,
		CurrentVersionID: populationVersion.ID, Revision: 5, CreateTime: version.CreateTime, UpdateTime: version.UpdateTime,
	}
	if err := ValidateCatalog(
		map[IndexID]Index{index.ID: index},
		map[IndexVersionID]Version{version.ID: version},
		map[SecurityPopulationID]SecurityPopulation{population.ID: population},
		map[SecurityPopulationVersionID]SecurityPopulationVersion{populationVersion.ID: populationVersion},
		map[OperationID]OperationIntent{}, map[string]IdempotencyRecord{},
	); err != nil {
		t.Fatalf("ValidateCatalog() error = %v", err)
	}
	version.SecurityPopulation.MembershipPolicyFingerprint = digestOf("other")
	version.StructuralFingerprint, _ = StructuralFingerprint(version)
	version.ETag, _ = VersionETag(version)
	if err := ValidateCatalog(
		map[IndexID]Index{index.ID: index},
		map[IndexVersionID]Version{version.ID: version},
		map[SecurityPopulationID]SecurityPopulation{population.ID: population},
		map[SecurityPopulationVersionID]SecurityPopulationVersion{populationVersion.ID: populationVersion},
		map[OperationID]OperationIntent{}, map[string]IdempotencyRecord{},
	); err == nil {
		t.Fatal("ValidateCatalog() accepted a mismatched population binding")
	}
}

func TestLifecycleTransitionsAreClosed(t *testing.T) {
	allowed := [][2]VersionLifecycle{
		{VersionLifecyclePreparing, VersionLifecycleActive},
		{VersionLifecycleActive, VersionLifecycleDeprecated},
		{VersionLifecycleDeprecated, VersionLifecycleActive},
		{VersionLifecycleDeprecated, VersionLifecycleRetired},
		{VersionLifecycleRetired, VersionLifecycleDeleted},
	}
	for _, transition := range allowed {
		if err := ValidateLifecycleTransition(transition[0], transition[1]); err != nil {
			t.Fatalf("ValidateLifecycleTransition(%s, %s) error = %v", transition[0], transition[1], err)
		}
	}
	if err := ValidateLifecycleTransition(VersionLifecycleActive, VersionLifecycleRetired); err == nil {
		t.Fatal("active version retired without deprecation")
	}
	if err := ValidateLifecycleTransition(VersionLifecycleRetired, VersionLifecycleActive); err == nil {
		t.Fatal("retired version reactivated")
	}
}

func validVersion(t *testing.T) Version {
	t.Helper()
	now := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	version := Version{
		ID: IndexVersionID(uuid.NewString()), IndexID: IndexID(uuid.NewString()), Version: 1,
		SpaceID: "space-a", DomainID: uuid.NewString(), Kind: KindVector,
		Membership:   MembershipDefinition{EmbeddingDefinitionVersionIDs: []string{uuid.NewString(), uuid.NewString()}},
		Partitioning: PartitionDefinition{Mode: PartitionModeSingle, MissingValuePolicy: MissingPartitionValueReject},
		VectorConfiguration: VectorConfiguration{
			EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: digestOf("type"), Metric: MetricCosine,
			PermittedAlgorithms: []Algorithm{AlgorithmFlat},
		},
		SecurityPopulation: SecurityPopulationBinding{
			SecurityPopulationID: SecurityPopulationID(uuid.NewString()), SecurityPopulationVersionID: SecurityPopulationVersionID(uuid.NewString()),
			MembershipPolicyFingerprint: digestOf("policy"),
		},
		ResolvedDependencies: []catalogmodel.ResolvedDependency{{
			Identity:              catalogmodel.ResourceIdentity{ResourceType: "embedding_definition", ResourceID: uuid.NewString(), VersionID: uuid.NewString()},
			StructuralFingerprint: digestOf("dependency"), DependencyKind: "INDEX_MEMBERSHIP",
		}},
		Lifecycle: VersionLifecycleActive, Readiness: catalogmodel.ReadinessReady, ActivationRevision: 7,
		Revision: 7, CreateTime: now, UpdateTime: now,
	}
	var err error
	version.StructuralFingerprint, err = StructuralFingerprint(version)
	if err != nil {
		t.Fatal(err)
	}
	version.ETag, err = VersionETag(version)
	if err != nil {
		t.Fatal(err)
	}
	return version
}

func validLexicalVersion(t *testing.T) Version {
	t.Helper()
	version := validVersion(t)
	firstFieldID := uuid.NewString()
	secondFieldID := uuid.NewString()
	version.Kind = KindLexical
	version.Membership = MembershipDefinition{LexicalProjections: []LexicalDocumentProjection{{
		ProjectionID: uuid.NewString(),
		EntityKind:   derivedmodel.EntityKindNode,
		Fields: []LexicalFieldConfiguration{
			{LexicalFieldID: firstFieldID, SourceFieldID: uuid.NewString(), IndexAnalyzerVersionID: uuid.NewString(), SearchAnalyzerVersionID: uuid.NewString(), EmitPositions: true, EmitOffsets: true},
			{LexicalFieldID: secondFieldID, SourceFieldID: uuid.NewString(), IndexAnalyzerVersionID: uuid.NewString(), SearchAnalyzerVersionID: uuid.NewString(), EmitPositions: true},
		},
	}}}
	version.VectorConfiguration = VectorConfiguration{}
	version.LexicalConfiguration = &LexicalConfiguration{DefaultRanking: LexicalRankingConfiguration{
		Algorithm: LexicalRankingBM25F,
		Fields: []LexicalFieldRanking{
			{LexicalFieldID: firstFieldID, Weight: 2},
			{LexicalFieldID: secondFieldID, Weight: 1},
		},
	}}
	version.ResolvedDependencies = []catalogmodel.ResolvedDependency{
		{Identity: catalogmodel.ResourceIdentity{ResourceType: "schema_field", ResourceID: uuid.NewString()}, StructuralFingerprint: digestOf("field"), DependencyKind: "LEXICAL_SOURCE"},
		{Identity: catalogmodel.ResourceIdentity{ResourceType: "analyzer_version", ResourceID: uuid.NewString(), VersionID: uuid.NewString()}, StructuralFingerprint: digestOf("analyzer"), DependencyKind: "LEXICAL_ANALYZER"},
	}
	version.StructuralFingerprint, _ = StructuralFingerprint(version)
	version.ETag, _ = VersionETag(version)
	return version
}

func digestOf(value string) string {
	digest, _ := RequestDigest(value)
	return digest
}
