package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
)

var (
	ErrInvalid             = errors.New("index model: invalid value")
	ErrLifecycleTransition = errors.New("index model: invalid lifecycle transition")
)

func (v Version) Normalized() Version {
	v.SpaceID = strings.TrimSpace(v.SpaceID)
	v.DomainID = strings.TrimSpace(v.DomainID)
	v.Membership.EmbeddingDefinitionVersionIDs = sortedUniqueStrings(v.Membership.EmbeddingDefinitionVersionIDs)
	v.Membership.LexicalProjections = normalizedLexicalProjections(v.Membership.LexicalProjections)
	v.Partitioning.FieldID = strings.TrimSpace(v.Partitioning.FieldID)
	v.Partitioning.DefaultPartitionKey = strings.TrimSpace(v.Partitioning.DefaultPartitionKey)
	v.VectorConfiguration.EmbeddingTypeID = strings.TrimSpace(v.VectorConfiguration.EmbeddingTypeID)
	v.VectorConfiguration.EmbeddingTypeFingerprint = strings.ToLower(strings.TrimSpace(v.VectorConfiguration.EmbeddingTypeFingerprint))
	v.VectorConfiguration.PermittedAlgorithms = sortedUniqueAlgorithms(v.VectorConfiguration.PermittedAlgorithms)
	if v.LexicalConfiguration != nil {
		configuration := *v.LexicalConfiguration
		configuration.DefaultRanking = normalizedLexicalRanking(configuration.DefaultRanking)
		v.LexicalConfiguration = &configuration
	}
	if v.VectorConfiguration.HNSW != nil {
		configuration := *v.VectorConfiguration.HNSW
		if configuration.MaximumConnections == 0 {
			configuration.MaximumConnections = HNSWDefaultMaximumConnections
		}
		if configuration.ConstructionEffort == 0 {
			configuration.ConstructionEffort = HNSWDefaultConstructionEffort
		}
		v.VectorConfiguration.HNSW = &configuration
	} else if containsAlgorithm(v.VectorConfiguration.PermittedAlgorithms, AlgorithmHNSW) {
		v.VectorConfiguration.HNSW = &HNSWConstructionConfiguration{MaximumConnections: HNSWDefaultMaximumConnections, ConstructionEffort: HNSWDefaultConstructionEffort}
	}
	v.SecurityPopulation.MembershipPolicyFingerprint = strings.ToLower(strings.TrimSpace(v.SecurityPopulation.MembershipPolicyFingerprint))
	sort.Slice(v.ResolvedDependencies, func(i, j int) bool {
		left, right := v.ResolvedDependencies[i], v.ResolvedDependencies[j]
		if left.Identity.ResourceType != right.Identity.ResourceType {
			return left.Identity.ResourceType < right.Identity.ResourceType
		}
		if left.Identity.ResourceID != right.Identity.ResourceID {
			return left.Identity.ResourceID < right.Identity.ResourceID
		}
		if left.Identity.VersionID != right.Identity.VersionID {
			return left.Identity.VersionID < right.Identity.VersionID
		}
		return left.DependencyKind < right.DependencyKind
	})
	return v
}

func (i Index) Validate() error {
	if !validUUID(string(i.ID)) || strings.TrimSpace(i.SpaceID) == "" || !validUUID(i.DomainID) {
		return fmt.Errorf("%w: index identity and scope are required", ErrInvalid)
	}
	if strings.TrimSpace(i.Key) == "" || strings.TrimSpace(i.DisplayName) == "" {
		return fmt.Errorf("%w: index key and display name are required", ErrInvalid)
	}
	if i.Kind != KindVector && i.Kind != KindLexical {
		return fmt.Errorf("%w: unsupported index kind %q", ErrInvalid, i.Kind)
	}
	if i.Revision == 0 || i.CreateTime.IsZero() || i.UpdateTime.IsZero() || !validDigest(i.ETag) {
		return fmt.Errorf("%w: index revision, timestamps, and etag are required", ErrInvalid)
	}
	etag, err := IndexETag(i)
	if err != nil || etag != i.ETag {
		return fmt.Errorf("%w: index etag mismatch", ErrInvalid)
	}
	if i.ActiveVersionID != "" && !validUUID(string(i.ActiveVersionID)) {
		return fmt.Errorf("%w: active index version id must be a UUID", ErrInvalid)
	}
	if !i.DeleteTime.IsZero() && i.ActiveVersionID != "" {
		return fmt.Errorf("%w: deleted index cannot retain an active version", ErrInvalid)
	}
	return nil
}

func (v Version) Validate() error {
	v = v.Normalized()
	if !validUUID(string(v.ID)) || !validUUID(string(v.IndexID)) || strings.TrimSpace(v.SpaceID) == "" || !validUUID(v.DomainID) {
		return fmt.Errorf("%w: index version identity and scope are required", ErrInvalid)
	}
	if v.Version == 0 || v.Revision == 0 || v.CreateTime.IsZero() || v.UpdateTime.IsZero() {
		return fmt.Errorf("%w: index version number, revision, and timestamps are required", ErrInvalid)
	}
	switch v.Partitioning.Mode {
	case PartitionModeSingle:
		if v.Partitioning.FieldID != "" || v.Partitioning.DefaultPartitionKey != "" {
			return fmt.Errorf("%w: single partition mode cannot specify field partition metadata", ErrInvalid)
		}
		if v.Partitioning.MissingValuePolicy != "" && v.Partitioning.MissingValuePolicy != MissingPartitionValueReject {
			return fmt.Errorf("%w: single partition mode has an invalid missing-value policy", ErrInvalid)
		}
	case PartitionModeField:
		if !validUUID(v.Partitioning.FieldID) {
			return fmt.Errorf("%w: field partition mode requires a field UUID", ErrInvalid)
		}
		switch v.Partitioning.MissingValuePolicy {
		case MissingPartitionValueReject:
			if v.Partitioning.DefaultPartitionKey != "" {
				return fmt.Errorf("%w: reject partition policy cannot specify a default key", ErrInvalid)
			}
		case MissingPartitionValueDefault:
			if v.Partitioning.DefaultPartitionKey == "" {
				return fmt.Errorf("%w: default partition policy requires a key", ErrInvalid)
			}
		default:
			return fmt.Errorf("%w: field partition missing-value policy is required", ErrInvalid)
		}
	default:
		return fmt.Errorf("%w: partition mode is required", ErrInvalid)
	}
	switch v.Kind {
	case KindVector:
		if err := validateVectorVersion(v); err != nil {
			return err
		}
	case KindLexical:
		if err := validateLexicalVersion(v); err != nil {
			return err
		}
	default:
		return fmt.Errorf("%w: unsupported index version kind %q", ErrInvalid, v.Kind)
	}
	if !validUUID(string(v.SecurityPopulation.SecurityPopulationID)) || !validUUID(string(v.SecurityPopulation.SecurityPopulationVersionID)) || !validDigest(v.SecurityPopulation.MembershipPolicyFingerprint) {
		return fmt.Errorf("%w: security population binding is incomplete", ErrInvalid)
	}
	switch v.Lifecycle {
	case VersionLifecyclePreparing, VersionLifecycleActive, VersionLifecycleDeprecated, VersionLifecycleRetired, VersionLifecycleDeleted:
	default:
		return fmt.Errorf("%w: invalid index version lifecycle %q", ErrInvalid, v.Lifecycle)
	}
	if v.Lifecycle == VersionLifecycleActive && v.ActivationRevision == 0 {
		return fmt.Errorf("%w: active index version requires an activation revision", ErrInvalid)
	}
	if v.Lifecycle != VersionLifecycleActive && v.ActivationRevision != 0 && v.Lifecycle == VersionLifecyclePreparing {
		return fmt.Errorf("%w: preparing index version cannot have an activation revision", ErrInvalid)
	}
	if !validDigest(v.StructuralFingerprint) || !validDigest(v.ETag) {
		return fmt.Errorf("%w: index version fingerprint and etag are required", ErrInvalid)
	}
	dependencyKeys := map[string]string{}
	for _, dependency := range v.ResolvedDependencies {
		identity := dependency.Identity
		if strings.TrimSpace(identity.ResourceType) == "" || strings.TrimSpace(identity.ResourceID) == "" || !validDigest(dependency.StructuralFingerprint) || strings.TrimSpace(dependency.DependencyKind) == "" {
			return fmt.Errorf("%w: index version dependency is incomplete", ErrInvalid)
		}
		key := strings.Join([]string{identity.ResourceType, identity.SpaceID, identity.DomainID, identity.ResourceID, identity.VersionID}, "\x00")
		if fingerprint, ok := dependencyKeys[key]; ok && fingerprint != dependency.StructuralFingerprint {
			return fmt.Errorf("%w: index version dependency fingerprint conflict", ErrInvalid)
		}
		dependencyKeys[key] = dependency.StructuralFingerprint
	}
	for _, diagnostic := range v.Diagnostics {
		if strings.TrimSpace(diagnostic.Code) == "" || strings.TrimSpace(diagnostic.Message) == "" || len([]rune(diagnostic.Message)) > 4096 {
			return fmt.Errorf("%w: index version diagnostic is invalid", ErrInvalid)
		}
	}
	fingerprint, err := StructuralFingerprint(v)
	if err != nil || fingerprint != v.StructuralFingerprint {
		return fmt.Errorf("%w: index version structural fingerprint mismatch", ErrInvalid)
	}
	etag, err := VersionETag(v)
	if err != nil || etag != v.ETag {
		return fmt.Errorf("%w: index version etag mismatch", ErrInvalid)
	}
	return nil
}

func validateVectorVersion(v Version) error {
	if len(v.Membership.LexicalProjections) != 0 || v.LexicalConfiguration != nil {
		return fmt.Errorf("%w: vector index version cannot contain lexical configuration", ErrInvalid)
	}
	if len(v.Membership.EmbeddingDefinitionVersionIDs) == 0 {
		return fmt.Errorf("%w: vector index membership is required", ErrInvalid)
	}
	for _, id := range v.Membership.EmbeddingDefinitionVersionIDs {
		if !validUUID(id) {
			return fmt.Errorf("%w: embedding definition version id must be a UUID", ErrInvalid)
		}
	}
	if !validUUID(v.VectorConfiguration.EmbeddingTypeID) || !validDigest(v.VectorConfiguration.EmbeddingTypeFingerprint) {
		return fmt.Errorf("%w: vector configuration requires an embedding type and SHA-256 fingerprint", ErrInvalid)
	}
	switch v.VectorConfiguration.Metric {
	case MetricCosine, MetricInnerProduct, MetricSquaredL2:
	default:
		return fmt.Errorf("%w: vector metric is required", ErrInvalid)
	}
	if len(v.VectorConfiguration.PermittedAlgorithms) == 0 {
		return fmt.Errorf("%w: at least one vector index algorithm is required", ErrInvalid)
	}
	for _, algorithm := range v.VectorConfiguration.PermittedAlgorithms {
		if algorithm != AlgorithmFlat && algorithm != AlgorithmHNSW {
			return fmt.Errorf("%w: unsupported vector index algorithm %q", ErrInvalid, algorithm)
		}
	}
	if v.VectorConfiguration.Dimensions > 8192 {
		return fmt.Errorf("%w: vector dimensions exceed 8192", ErrInvalid)
	}
	hnswPermitted := containsAlgorithm(v.VectorConfiguration.PermittedAlgorithms, AlgorithmHNSW)
	if !hnswPermitted && v.VectorConfiguration.HNSW != nil {
		return fmt.Errorf("%w: HNSW construction requires HNSW to be permitted", ErrInvalid)
	}
	if hnswPermitted {
		configuration := v.VectorConfiguration.HNSW
		if v.VectorConfiguration.Dimensions == 0 {
			return fmt.Errorf("%w: HNSW construction requires vector dimensions", ErrInvalid)
		}
		if configuration == nil || configuration.MaximumConnections < HNSWMinimumMaximumConnections || configuration.MaximumConnections > HNSWMaximumMaximumConnections || configuration.ConstructionEffort < HNSWMinimumConstructionEffort || configuration.ConstructionEffort > HNSWMaximumConstructionEffort || configuration.ConstructionEffort < configuration.MaximumConnections {
			return fmt.Errorf("%w: HNSW construction configuration is outside accepted bounds", ErrInvalid)
		}
	}
	return nil
}

func validateLexicalVersion(v Version) error {
	if len(v.Membership.EmbeddingDefinitionVersionIDs) != 0 || !emptyVectorConfiguration(v.VectorConfiguration) {
		return fmt.Errorf("%w: lexical index version cannot contain vector configuration", ErrInvalid)
	}
	if len(v.Membership.LexicalProjections) == 0 {
		return fmt.Errorf("%w: lexical index membership is required", ErrInvalid)
	}
	projectionIDs := make(map[string]struct{}, len(v.Membership.LexicalProjections))
	fieldIDs := make(map[string]struct{})
	for _, projection := range v.Membership.LexicalProjections {
		if !validUUID(projection.ProjectionID) {
			return fmt.Errorf("%w: lexical projection id must be a UUID", ErrInvalid)
		}
		if _, exists := projectionIDs[projection.ProjectionID]; exists {
			return fmt.Errorf("%w: duplicate lexical projection id %s", ErrInvalid, projection.ProjectionID)
		}
		projectionIDs[projection.ProjectionID] = struct{}{}
		if projection.EntityKind != derivedmodel.EntityKindNode && projection.EntityKind != derivedmodel.EntityKindEdge {
			return fmt.Errorf("%w: lexical projection entity kind is required", ErrInvalid)
		}
		if len(projection.Fields) == 0 {
			return fmt.Errorf("%w: lexical projection fields are required", ErrInvalid)
		}
		for _, field := range projection.Fields {
			if !validUUID(field.LexicalFieldID) || !validUUID(field.SourceFieldID) || !validUUID(field.IndexAnalyzerVersionID) || !validUUID(field.SearchAnalyzerVersionID) {
				return fmt.Errorf("%w: lexical field identities and analyzer versions must be UUIDs", ErrInvalid)
			}
			if _, exists := fieldIDs[field.LexicalFieldID]; exists {
				return fmt.Errorf("%w: duplicate lexical field id %s", ErrInvalid, field.LexicalFieldID)
			}
			fieldIDs[field.LexicalFieldID] = struct{}{}
		}
	}
	if v.LexicalConfiguration == nil {
		return fmt.Errorf("%w: lexical configuration is required", ErrInvalid)
	}
	ranking := v.LexicalConfiguration.DefaultRanking
	if ranking.K1 == nil || math.IsNaN(*ranking.K1) || math.IsInf(*ranking.K1, 0) || *ranking.K1 <= 0 {
		return fmt.Errorf("%w: lexical ranking k1 must be finite and greater than zero", ErrInvalid)
	}
	if ranking.B == nil || math.IsNaN(*ranking.B) || math.IsInf(*ranking.B, 0) || *ranking.B < 0 || *ranking.B > 1 {
		return fmt.Errorf("%w: lexical ranking b must be finite and between zero and one", ErrInvalid)
	}
	switch ranking.Algorithm {
	case LexicalRankingBM25:
		if len(ranking.Fields) != 0 {
			return fmt.Errorf("%w: BM25 ranking cannot specify BM25F field weights", ErrInvalid)
		}
	case LexicalRankingBM25F:
		if len(ranking.Fields) == 0 {
			return fmt.Errorf("%w: BM25F ranking requires field weights", ErrInvalid)
		}
		rankedFields := make(map[string]struct{}, len(ranking.Fields))
		positiveWeight := false
		for _, field := range ranking.Fields {
			if !validUUID(field.LexicalFieldID) {
				return fmt.Errorf("%w: BM25F lexical field id must be a UUID", ErrInvalid)
			}
			if _, ok := fieldIDs[field.LexicalFieldID]; !ok {
				return fmt.Errorf("%w: BM25F field is not in lexical membership", ErrInvalid)
			}
			if _, exists := rankedFields[field.LexicalFieldID]; exists {
				return fmt.Errorf("%w: duplicate BM25F lexical field id %s", ErrInvalid, field.LexicalFieldID)
			}
			rankedFields[field.LexicalFieldID] = struct{}{}
			if math.IsNaN(field.Weight) || math.IsInf(field.Weight, 0) || field.Weight < 0 {
				return fmt.Errorf("%w: BM25F weight must be finite and nonnegative", ErrInvalid)
			}
			positiveWeight = positiveWeight || field.Weight > 0
			if field.B != nil && (math.IsNaN(*field.B) || math.IsInf(*field.B, 0) || *field.B < 0 || *field.B > 1) {
				return fmt.Errorf("%w: BM25F b must be finite and between zero and one", ErrInvalid)
			}
		}
		if !positiveWeight {
			return fmt.Errorf("%w: BM25F requires at least one positive field weight", ErrInvalid)
		}
	default:
		return fmt.Errorf("%w: lexical ranking algorithm is required", ErrInvalid)
	}
	return nil
}

func emptyVectorConfiguration(configuration VectorConfiguration) bool {
	return configuration.EmbeddingTypeID == "" && configuration.EmbeddingTypeFingerprint == "" && configuration.Dimensions == 0 && configuration.Metric == "" && len(configuration.PermittedAlgorithms) == 0 && configuration.HNSW == nil
}

func (p SecurityPopulation) Validate() error {
	if !validUUID(string(p.ID)) || strings.TrimSpace(p.SpaceID) == "" || !validUUID(p.DomainID) || !validUUID(string(p.CurrentVersionID)) || p.Revision == 0 || p.CreateTime.IsZero() || p.UpdateTime.IsZero() {
		return fmt.Errorf("%w: security population is incomplete", ErrInvalid)
	}
	return nil
}

func (p SecurityPopulationVersion) Validate() error {
	if !validUUID(string(p.ID)) || !validUUID(string(p.SecurityPopulationID)) || p.Version == 0 || strings.TrimSpace(p.SpaceID) == "" || !validUUID(p.DomainID) || p.Revision == 0 || p.CreateTime.IsZero() {
		return fmt.Errorf("%w: security population version identity is incomplete", ErrInvalid)
	}
	switch p.Class {
	case SecurityPopulationHomogeneous, SecurityPopulationMixed, SecurityPopulationFineGrained:
	default:
		return fmt.Errorf("%w: invalid security population class %q", ErrInvalid, p.Class)
	}
	if !validDigest(p.MembershipPolicyFingerprint) {
		return fmt.Errorf("%w: security population policy evidence is incomplete", ErrInvalid)
	}
	return nil
}

func (o OperationIntent) Validate() error {
	if !validUUID(string(o.ID)) || o.LogicalRevision == 0 || o.CreateTime.IsZero() || o.UpdateTime.IsZero() || len(o.Diagnostic) > 4096 {
		return fmt.Errorf("%w: index operation intent is incomplete", ErrInvalid)
	}
	switch o.Kind {
	case OperationBuildVersion:
		if !validUUID(string(o.TargetVersionID)) || !validUUID(string(o.TargetIndexID)) {
			return fmt.Errorf("%w: build operation requires index and version ids", ErrInvalid)
		}
	case OperationRetireVersion:
		if !validUUID(string(o.TargetVersionID)) {
			return fmt.Errorf("%w: retire operation requires a version id", ErrInvalid)
		}
	case OperationDeleteIndex:
		if !validUUID(string(o.TargetIndexID)) {
			return fmt.Errorf("%w: delete operation requires an index id", ErrInvalid)
		}
	default:
		return fmt.Errorf("%w: invalid index operation kind %q", ErrInvalid, o.Kind)
	}
	switch o.State {
	case OperationPending, OperationSucceeded, OperationFailed, OperationCancelled:
	default:
		return fmt.Errorf("%w: invalid index operation state %q", ErrInvalid, o.State)
	}
	return nil
}

func (o MaintenanceOperation) Validate() error {
	if !validUUID(string(o.ID)) || !validDigest(o.RequestDigest) || !validUUID(o.OwnerEpoch) || o.Kind == "" || len(o.Kind) > 64 || o.Attempt == 0 || o.LogicalRevision == 0 || o.CreateTime.IsZero() || o.UpdateTime.IsZero() || o.UpdateTime.Before(o.CreateTime) {
		return fmt.Errorf("%w: maintenance operation identity is incomplete", ErrInvalid)
	}
	switch o.Kind {
	case "RETRIEVAL_MAINTENANCE_KIND_INDEX_REBUILD", "RETRIEVAL_MAINTENANCE_KIND_INDEX_COMPACTION", "RETRIEVAL_MAINTENANCE_KIND_VECTOR_COMPACTION", "RETRIEVAL_MAINTENANCE_KIND_MANAGED_GENERATION", "RETRIEVAL_MAINTENANCE_KIND_EMBEDDING_BACKFILL", "RETRIEVAL_MAINTENANCE_KIND_RECONCILIATION":
	default:
		return fmt.Errorf("%w: maintenance operation kind is invalid", ErrInvalid)
	}
	if o.OwnerNodeID == 0 && o.OwnerTerm != 0 || o.OwnerNodeID != 0 && o.OwnerTerm == 0 {
		return fmt.Errorf("%w: maintenance operation owner identity is incomplete", ErrInvalid)
	}
	if o.Target.IndexID != "" && !validUUID(string(o.Target.IndexID)) || o.Target.IndexVersionID != "" && !validUUID(string(o.Target.IndexVersionID)) || o.Target.IndexGenerationID != "" && !validUUID(string(o.Target.IndexGenerationID)) || o.Target.EmbeddingDefinitionVersionID != "" && !validUUID(o.Target.EmbeddingDefinitionVersionID) || len(o.Target.PartitionKey) > 512 {
		return fmt.Errorf("%w: maintenance operation target is invalid", ErrInvalid)
	}
	switch o.State {
	case MaintenanceOperationRunning:
		if !o.Cancellable || o.TerminalErrorReason != "" || o.TerminalErrorRetryDisposition != "" || len(o.TerminalErrorMetadata) != 0 {
			return fmt.Errorf("%w: running maintenance operation state is invalid", ErrInvalid)
		}
	case MaintenanceOperationSucceeded, MaintenanceOperationCancelled:
		if o.Cancellable || o.TerminalErrorReason != "" || o.TerminalErrorRetryDisposition != "" || len(o.TerminalErrorMetadata) != 0 {
			return fmt.Errorf("%w: terminal maintenance operation state is invalid", ErrInvalid)
		}
	case MaintenanceOperationFailed:
		if o.Cancellable || !validMaintenanceReason(o.TerminalErrorReason) || !validMaintenanceRetryDisposition(o.TerminalErrorRetryDisposition) {
			return fmt.Errorf("%w: failed maintenance operation error is invalid", ErrInvalid)
		}
	default:
		return fmt.Errorf("%w: invalid maintenance operation state %q", ErrInvalid, o.State)
	}
	if len(o.TerminalErrorMetadata) > 16 {
		return fmt.Errorf("%w: maintenance operation error metadata is too large", ErrInvalid)
	}
	for key, value := range o.TerminalErrorMetadata {
		if key == "" || len(key) > 64 || len(value) > 64 {
			return fmt.Errorf("%w: maintenance operation error metadata is invalid", ErrInvalid)
		}
		for index := range key {
			character := key[index]
			if (character < 'a' || character > 'z') && (character < '0' || character > '9') && character != '_' {
				return fmt.Errorf("%w: maintenance operation error metadata key is invalid", ErrInvalid)
			}
		}
		for index := range value {
			character := value[index]
			if (character < 'a' || character > 'z') && (character < 'A' || character > 'Z') && (character < '0' || character > '9') && character != '_' && character != '-' && character != '.' {
				return fmt.Errorf("%w: maintenance operation error metadata value is invalid", ErrInvalid)
			}
		}
	}
	return nil
}

func validMaintenanceReason(value string) bool {
	if value == "" || len(value) > 64 {
		return false
	}
	for index := range value {
		character := value[index]
		if (character < 'A' || character > 'Z') && (character < '0' || character > '9') && character != '_' {
			return false
		}
	}
	return true
}

func validMaintenanceRetryDisposition(value string) bool {
	switch value {
	case "SAME_IDENTITY", "AFTER_STATE_CHANGE", "OPERATOR_ACTION", "NEW_IDENTITY", "NO_RETRY":
		return true
	default:
		return false
	}
}

func (g Generation) Validate() error {
	if !validUUID(string(g.ID)) || !validUUID(string(g.IndexVersionID)) || !validUUID(string(g.PartitionID)) || g.NodeID == 0 || g.BuildEpoch == 0 || g.CreateTime.IsZero() || g.UpdateTime.IsZero() {
		return fmt.Errorf("%w: index generation identity is incomplete", ErrInvalid)
	}
	partitionKey := strings.TrimSpace(g.PartitionKey)
	if partitionKey == "" {
		partitionKey = SinglePartitionKey
	}
	if g.PartitionID != StablePartitionID(g.IndexVersionID, partitionKey) || g.ID != StableGenerationID(g.IndexVersionID, partitionKey, g.NodeID, g.BuildEpoch, g.Algorithm) {
		return fmt.Errorf("%w: index generation stable identity mismatch", ErrInvalid)
	}
	if g.Algorithm != AlgorithmFlat && g.Algorithm != AlgorithmHNSW && g.Algorithm != AlgorithmLexicalNative {
		return fmt.Errorf("%w: unsupported generation algorithm %q", ErrInvalid, g.Algorithm)
	}
	switch g.State {
	case GenerationStateBuilding, GenerationStateCatchingUp, GenerationStateReady, GenerationStateServing, GenerationStateSuperseded, GenerationStateFailed:
	default:
		return fmt.Errorf("%w: invalid index generation state %q", ErrInvalid, g.State)
	}
	if g.AppliedRevision < g.BuildRevision || g.DurableRevision > g.AppliedRevision {
		return fmt.Errorf("%w: index generation revision watermarks are invalid", ErrInvalid)
	}
	if g.State == GenerationStateReady || g.State == GenerationStateServing || g.State == GenerationStateSuperseded {
		if g.BuildRevision == 0 || g.DurableRevision == 0 || !validDigest(g.ManifestDigest) {
			return fmt.Errorf("%w: ready index generation requires durable manifest evidence", ErrInvalid)
		}
	}
	if !validUUID(string(g.SecurityPopulation.SecurityPopulationID)) || !validUUID(string(g.SecurityPopulation.SecurityPopulationVersionID)) || !validDigest(g.SecurityPopulation.MembershipPolicyFingerprint) {
		return fmt.Errorf("%w: index generation security population binding is incomplete", ErrInvalid)
	}
	return nil
}

func ValidateGenerationTransition(from, to GenerationState) error {
	allowed := false
	switch from {
	case GenerationStateBuilding:
		allowed = to == GenerationStateCatchingUp || to == GenerationStateFailed
	case GenerationStateCatchingUp:
		allowed = to == GenerationStateReady || to == GenerationStateFailed
	case GenerationStateReady:
		allowed = to == GenerationStateServing || to == GenerationStateSuperseded || to == GenerationStateFailed
	case GenerationStateServing:
		allowed = to == GenerationStateSuperseded || to == GenerationStateFailed
	}
	if !allowed {
		return fmt.Errorf("%w: generation %s -> %s", ErrLifecycleTransition, from, to)
	}
	return nil
}

func ValidateLifecycleTransition(from, to VersionLifecycle) error {
	allowed := false
	switch from {
	case VersionLifecyclePreparing:
		allowed = to == VersionLifecycleActive
	case VersionLifecycleActive:
		allowed = to == VersionLifecycleDeprecated
	case VersionLifecycleDeprecated:
		allowed = to == VersionLifecycleActive || to == VersionLifecycleRetired
	case VersionLifecycleRetired:
		allowed = to == VersionLifecycleDeleted
	}
	if !allowed {
		return fmt.Errorf("%w: %s -> %s", ErrLifecycleTransition, from, to)
	}
	return nil
}

func StructuralFingerprint(v Version) (string, error) {
	v = v.Normalized()
	payload := struct {
		Kind                 Kind                      `json:"kind"`
		Membership           MembershipDefinition      `json:"membership"`
		Partitioning         PartitionDefinition       `json:"partitioning"`
		VectorConfiguration  VectorConfiguration       `json:"vector_configuration"`
		LexicalConfiguration *LexicalConfiguration     `json:"lexical_configuration,omitempty"`
		SecurityPopulation   SecurityPopulationBinding `json:"security_population"`
	}{v.Kind, v.Membership, v.Partitioning, v.VectorConfiguration, v.LexicalConfiguration, v.SecurityPopulation}
	return digestJSON(payload)
}

func IndexETag(value Index) (string, error) {
	value.ETag = ""
	return digestJSON(struct {
		Type  string `json:"type"`
		Value Index  `json:"value"`
	}{"index.etag.v1", value})
}

func VersionETag(value Version) (string, error) {
	value = value.Normalized()
	value.ETag = ""
	return digestJSON(struct {
		Type  string  `json:"type"`
		Value Version `json:"value"`
	}{"index-version.etag.v1", value})
}

func RequestDigest(value any) (string, error) {
	return digestJSON(struct {
		Type  string `json:"type"`
		Value any    `json:"value"`
	}{"index-request.v1", value})
}

func ValidateMaintenanceOperations(operations map[OperationID]MaintenanceOperation, catalogRevision uint64) error {
	for id, operation := range operations {
		if operation.LogicalRevision > catalogRevision {
			return fmt.Errorf("%w: maintenance operation revision exceeds its catalog", ErrInvalid)
		}
		if id != operation.ID {
			return fmt.Errorf("%w: maintenance operation map identity mismatch", ErrInvalid)
		}
		if err := operation.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func ValidateCatalog(indexes map[IndexID]Index, versions map[IndexVersionID]Version, populations map[SecurityPopulationID]SecurityPopulation, populationVersions map[SecurityPopulationVersionID]SecurityPopulationVersion, operations map[OperationID]OperationIntent, idempotency map[string]IdempotencyRecord) error {
	keys := map[string]IndexID{}
	for id, index := range indexes {
		if id != index.ID {
			return fmt.Errorf("%w: index map identity mismatch", ErrInvalid)
		}
		if err := index.Validate(); err != nil {
			return err
		}
		key := index.SpaceID + "\x00" + index.DomainID + "\x00" + strings.ToLower(index.Key)
		if existing, ok := keys[key]; ok && existing != id {
			return fmt.Errorf("%w: duplicate index key %q", ErrInvalid, index.Key)
		}
		keys[key] = id
		if index.ActiveVersionID != "" {
			version, ok := versions[index.ActiveVersionID]
			if !ok || version.IndexID != index.ID || version.Lifecycle != VersionLifecycleActive {
				return fmt.Errorf("%w: active index version pointer is invalid", ErrInvalid)
			}
		}
	}
	versionNumbers := map[string]IndexVersionID{}
	for id, version := range versions {
		if id != version.ID {
			return fmt.Errorf("%w: index version map identity mismatch", ErrInvalid)
		}
		if err := version.Validate(); err != nil {
			return err
		}
		index, ok := indexes[version.IndexID]
		if !ok || index.SpaceID != version.SpaceID || index.DomainID != version.DomainID || index.Kind != version.Kind {
			return fmt.Errorf("%w: index version owner mismatch", ErrInvalid)
		}
		key := fmt.Sprintf("%s\x00%d", version.IndexID, version.Version)
		if existing, ok := versionNumbers[key]; ok && existing != id {
			return fmt.Errorf("%w: duplicate index version number", ErrInvalid)
		}
		versionNumbers[key] = id
		populationVersion, ok := populationVersions[version.SecurityPopulation.SecurityPopulationVersionID]
		if !ok || populationVersion.SecurityPopulationID != version.SecurityPopulation.SecurityPopulationID || populationVersion.Class != SecurityPopulationHomogeneous || populationVersion.MembershipPolicyFingerprint != version.SecurityPopulation.MembershipPolicyFingerprint {
			return fmt.Errorf("%w: index version security population binding mismatch", ErrInvalid)
		}
	}
	for id, population := range populations {
		if id != population.ID {
			return fmt.Errorf("%w: security population map identity mismatch", ErrInvalid)
		}
		if err := population.Validate(); err != nil {
			return err
		}
		version, ok := populationVersions[population.CurrentVersionID]
		if !ok || version.SecurityPopulationID != population.ID {
			return fmt.Errorf("%w: current security population version pointer is invalid", ErrInvalid)
		}
	}
	for id, version := range populationVersions {
		if id != version.ID {
			return fmt.Errorf("%w: security population version map identity mismatch", ErrInvalid)
		}
		if err := version.Validate(); err != nil {
			return err
		}
		if _, ok := populations[version.SecurityPopulationID]; !ok {
			return fmt.Errorf("%w: security population version owner is missing", ErrInvalid)
		}
	}
	for id, operation := range operations {
		if id != operation.ID {
			return fmt.Errorf("%w: index operation map identity mismatch", ErrInvalid)
		}
		if err := operation.Validate(); err != nil {
			return err
		}
	}
	for key, record := range idempotency {
		if strings.TrimSpace(key) == "" || strings.TrimSpace(record.PrincipalID) == "" || strings.TrimSpace(record.Key) == "" || !validDigest(record.RequestDigest) || strings.TrimSpace(record.CommandID) == "" || record.CommittedRevision == 0 || strings.TrimSpace(record.ResultKind) == "" || strings.TrimSpace(record.ResultID) == "" {
			return fmt.Errorf("%w: index idempotency record is incomplete", ErrInvalid)
		}
	}
	return nil
}

func digestJSON(value any) (string, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}

func validUUID(value string) bool {
	id, err := uuid.Parse(strings.TrimSpace(value))
	return err == nil && id != uuid.Nil
}

func validDigest(value string) bool {
	decoded, err := hex.DecodeString(strings.TrimSpace(value))
	return err == nil && len(decoded) == sha256.Size
}

func sortedUniqueStrings(values []string) []string {
	out := make([]string, 0, len(values))
	seen := map[string]struct{}{}
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func normalizedLexicalProjections(values []LexicalDocumentProjection) []LexicalDocumentProjection {
	out := make([]LexicalDocumentProjection, len(values))
	for i, projection := range values {
		projection.ProjectionID = normalizedUUIDString(projection.ProjectionID)
		projection.Fields = append([]LexicalFieldConfiguration(nil), projection.Fields...)
		for j := range projection.Fields {
			projection.Fields[j].LexicalFieldID = normalizedUUIDString(projection.Fields[j].LexicalFieldID)
			projection.Fields[j].SourceFieldID = normalizedUUIDString(projection.Fields[j].SourceFieldID)
			projection.Fields[j].IndexAnalyzerVersionID = normalizedUUIDString(projection.Fields[j].IndexAnalyzerVersionID)
			projection.Fields[j].SearchAnalyzerVersionID = normalizedUUIDString(projection.Fields[j].SearchAnalyzerVersionID)
		}
		sort.Slice(projection.Fields, func(left, right int) bool {
			return projection.Fields[left].LexicalFieldID < projection.Fields[right].LexicalFieldID
		})
		out[i] = projection
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ProjectionID < out[j].ProjectionID })
	return out
}

func normalizedLexicalRanking(value LexicalRankingConfiguration) LexicalRankingConfiguration {
	if value.Algorithm == "" {
		value.Algorithm = LexicalRankingBM25
	}
	if value.K1 == nil {
		defaultK1 := LexicalDefaultK1
		value.K1 = &defaultK1
	} else {
		k1 := *value.K1
		value.K1 = &k1
	}
	if value.B == nil {
		defaultB := LexicalDefaultB
		value.B = &defaultB
	} else {
		b := *value.B
		value.B = &b
	}
	value.Fields = append([]LexicalFieldRanking(nil), value.Fields...)
	for i := range value.Fields {
		value.Fields[i].LexicalFieldID = normalizedUUIDString(value.Fields[i].LexicalFieldID)
		if value.Fields[i].B != nil {
			b := *value.Fields[i].B
			value.Fields[i].B = &b
		}
	}
	sort.Slice(value.Fields, func(i, j int) bool { return value.Fields[i].LexicalFieldID < value.Fields[j].LexicalFieldID })
	return value
}

func normalizedUUIDString(value string) string {
	value = strings.TrimSpace(value)
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return value
	}
	return id.String()
}

func containsAlgorithm(values []Algorithm, target Algorithm) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func sortedUniqueAlgorithms(values []Algorithm) []Algorithm {
	out := make([]Algorithm, 0, len(values))
	seen := map[Algorithm]struct{}{}
	for _, value := range values {
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
