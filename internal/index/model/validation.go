package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/google/uuid"
)

var (
	ErrInvalid             = errors.New("index model: invalid value")
	ErrLifecycleTransition = errors.New("index model: invalid lifecycle transition")
)

func (v Version) Normalized() Version {
	v.SpaceID = strings.TrimSpace(v.SpaceID)
	v.DomainID = strings.TrimSpace(v.DomainID)
	v.Membership.EmbeddingDefinitionVersionIDs = sortedUniqueStrings(v.Membership.EmbeddingDefinitionVersionIDs)
	v.Partitioning.FieldID = strings.TrimSpace(v.Partitioning.FieldID)
	v.Partitioning.DefaultPartitionKey = strings.TrimSpace(v.Partitioning.DefaultPartitionKey)
	v.VectorConfiguration.EmbeddingTypeID = strings.TrimSpace(v.VectorConfiguration.EmbeddingTypeID)
	v.VectorConfiguration.EmbeddingTypeFingerprint = strings.ToLower(strings.TrimSpace(v.VectorConfiguration.EmbeddingTypeFingerprint))
	v.VectorConfiguration.PermittedAlgorithms = sortedUniqueAlgorithms(v.VectorConfiguration.PermittedAlgorithms)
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
	if v.Kind != KindVector {
		return fmt.Errorf("%w: Phase 5 supports vector index versions only", ErrInvalid)
	}
	if len(v.Membership.EmbeddingDefinitionVersionIDs) == 0 {
		return fmt.Errorf("%w: vector index membership is required", ErrInvalid)
	}
	for _, id := range v.Membership.EmbeddingDefinitionVersionIDs {
		if !validUUID(id) {
			return fmt.Errorf("%w: embedding definition version id must be a UUID", ErrInvalid)
		}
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
	if g.Algorithm != AlgorithmFlat && g.Algorithm != AlgorithmHNSW {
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
		Kind                Kind                      `json:"kind"`
		Membership          MembershipDefinition      `json:"membership"`
		Partitioning        PartitionDefinition       `json:"partitioning"`
		VectorConfiguration VectorConfiguration       `json:"vector_configuration"`
		SecurityPopulation  SecurityPopulationBinding `json:"security_population"`
	}{v.Kind, v.Membership, v.Partitioning, v.VectorConfiguration, v.SecurityPopulation}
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
