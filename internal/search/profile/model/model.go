package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
)

type (
	ProfileID        string
	VersionID        string
	ValidationPlanID string
)

type VersionLifecycle string

const (
	VersionLifecyclePreparing  VersionLifecycle = "PREPARING"
	VersionLifecycleActive     VersionLifecycle = "ACTIVE"
	VersionLifecycleDeprecated VersionLifecycle = "DEPRECATED"
	VersionLifecycleRetired    VersionLifecycle = "RETIRED"
	VersionLifecycleDeleted    VersionLifecycle = "DELETED"
)

type PathStage string

const (
	PathStageDiscovery  PathStage = "DISCOVERY"
	PathStageRefinement PathStage = "REFINEMENT"
)

type PathFailurePolicy string

const (
	PathFailureRequired         PathFailurePolicy = "REQUIRED"
	PathFailureAllowDegradation PathFailurePolicy = "ALLOW_DEGRADATION"
)

type GraphRole string

const (
	GraphRoleConstraint GraphRole = "CONSTRAINT"
	GraphRoleDiscovery  GraphRole = "DISCOVERY"
	GraphRoleExpansion  GraphRole = "EXPANSION"
	GraphRoleRefinement GraphRole = "REFINEMENT"
)

type GraphDirection string

const (
	GraphDirectionOutgoing   GraphDirection = "OUTGOING"
	GraphDirectionIncoming   GraphDirection = "INCOMING"
	GraphDirectionUndirected GraphDirection = "UNDIRECTED"
)

type ProjectionTarget string

const (
	ProjectionMatchedEntity   ProjectionTarget = "MATCHED_ENTITY"
	ProjectionTraversalTarget ProjectionTarget = "TRAVERSAL_TARGET"
)

type FusionAlgorithm string

const FusionWeightedReciprocalRank FusionAlgorithm = "WEIGHTED_RECIPROCAL_RANK"

const (
	DefaultReciprocalRankConstant = uint32(60)
	MaximumCandidateLimit         = uint32(100_000)
	MaximumResultLimit            = uint32(100_000)
	MaximumPathCount              = 32
	MaximumGraphTraversalCount    = 32
	MaximumTraversalDepth         = uint32(32)
	MaximumParameterCount         = 1_000
)

var (
	ErrInvalidProfile             = errors.New("search profile: invalid profile")
	ErrInvalidVersion             = errors.New("search profile: invalid version")
	ErrInvalidLifecycleTransition = errors.New("search profile: invalid lifecycle transition")
	parameterNamePattern          = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)
)

type ParameterDefinition struct {
	Name                     string                        `json:"name"`
	DisplayName              string                        `json:"display_name,omitempty"`
	Description              string                        `json:"description,omitempty"`
	ValueType                string                        `json:"value_type"`
	Required                 bool                          `json:"required,omitempty"`
	Sensitive                bool                          `json:"sensitive,omitempty"`
	DefaultValue             *catalogmodel.ParameterValue  `json:"default_value,omitempty"`
	AllowedValues            []catalogmodel.ParameterValue `json:"allowed_values,omitempty"`
	MinimumNumber            float64                       `json:"minimum_number,omitempty"`
	MaximumNumber            float64                       `json:"maximum_number,omitempty"`
	MaximumLength            uint32                        `json:"maximum_length,omitempty"`
	EmbeddingTypeID          string                        `json:"embedding_type_id,omitempty"`
	EmbeddingTypeFingerprint string                        `json:"embedding_type_fingerprint,omitempty"`
}

type LexicalPath struct {
	IndexID        indexmodel.IndexID                     `json:"index_id"`
	IndexVersionID indexmodel.IndexVersionID              `json:"index_version_id"`
	QueryParameter string                                 `json:"query_parameter"`
	ProjectionIDs  []string                               `json:"projection_ids,omitempty"`
	Ranking        indexmodel.LexicalRankingConfiguration `json:"ranking"`
	CandidateLimit uint32                                 `json:"candidate_limit"`
	MinimumScore   *float64                               `json:"minimum_score,omitempty"`
}

type VectorPath struct {
	IndexID                      indexmodel.IndexID        `json:"index_id"`
	IndexVersionID               indexmodel.IndexVersionID `json:"index_version_id"`
	QueryTextParameter           string                    `json:"query_text_parameter,omitempty"`
	QueryVectorParameter         string                    `json:"query_vector_parameter,omitempty"`
	EmbeddingDefinitionVersionID string                    `json:"embedding_definition_version_id,omitempty"`
	InferenceProfileVersionID    string                    `json:"inference_profile_version_id,omitempty"`
	EmbeddingTypeID              string                    `json:"embedding_type_id"`
	EmbeddingTypeFingerprint     string                    `json:"embedding_type_fingerprint"`
	CandidateLimit               uint32                    `json:"candidate_limit"`
	MinimumScore                 *float64                  `json:"minimum_score,omitempty"`
}

type RetrievalPath struct {
	ID            string            `json:"id"`
	DisplayName   string            `json:"display_name,omitempty"`
	Stage         PathStage         `json:"stage"`
	InputPathIDs  []string          `json:"input_path_ids,omitempty"`
	FailurePolicy PathFailurePolicy `json:"failure_policy"`
	Lexical       *LexicalPath      `json:"lexical,omitempty"`
	Vector        *VectorPath       `json:"vector,omitempty"`
}

type GraphTraversal struct {
	ID                       string         `json:"id"`
	Role                     GraphRole      `json:"role"`
	InputPathIDs             []string       `json:"input_path_ids,omitempty"`
	EdgeTypeID               string         `json:"edge_type_id"`
	Direction                GraphDirection `json:"direction"`
	MinimumDepth             uint32         `json:"minimum_depth"`
	MaximumDepth             uint32         `json:"maximum_depth"`
	TargetNodeTypeID         string         `json:"target_node_type_id,omitempty"`
	MaximumExpandedEntities  uint32         `json:"maximum_expanded_entities"`
	ResolvedEdgeLabels       []string       `json:"resolved_edge_labels,omitempty"`
	ResolvedTargetNodeLabels []string       `json:"resolved_target_node_labels,omitempty"`
}

type Projection struct {
	Target      ProjectionTarget `json:"target"`
	TraversalID string           `json:"traversal_id,omitempty"`
	Deduplicate bool             `json:"deduplicate"`
}

type FusionInput struct {
	PathID string  `json:"path_id"`
	Weight float64 `json:"weight"`
}

type Fusion struct {
	Algorithm              FusionAlgorithm `json:"algorithm"`
	ReciprocalRankConstant uint32          `json:"reciprocal_rank_constant"`
	Inputs                 []FusionInput   `json:"inputs"`
	ResultLimit            uint32          `json:"result_limit"`
}

type ExecutionLimits struct {
	MaximumRetrievalPaths         uint64        `json:"maximum_retrieval_paths,omitempty"`
	MaximumTermExpansions         uint64        `json:"maximum_term_expansions,omitempty"`
	MaximumPostingsOrIndexEntries uint64        `json:"maximum_postings_or_index_entries,omitempty"`
	MaximumCandidatesExamined     uint64        `json:"maximum_candidates_examined,omitempty"`
	MaximumVectorsScored          uint64        `json:"maximum_vectors_scored,omitempty"`
	MaximumGraphStartNodes        uint64        `json:"maximum_graph_start_nodes,omitempty"`
	MaximumNodesLoaded            uint64        `json:"maximum_nodes_loaded,omitempty"`
	MaximumEdgesLoaded            uint64        `json:"maximum_edges_loaded,omitempty"`
	MaximumAdjacencyCalls         uint64        `json:"maximum_adjacency_calls,omitempty"`
	MaximumIntermediateRows       uint64        `json:"maximum_intermediate_rows,omitempty"`
	MaximumOutputRows             uint64        `json:"maximum_output_rows,omitempty"`
	MaximumRetainedMemoryBytes    uint64        `json:"maximum_retained_memory_bytes,omitempty"`
	MaximumParallelWorkers        uint32        `json:"maximum_parallel_workers,omitempty"`
	MaximumTraversalDepth         uint32        `json:"maximum_traversal_depth,omitempty"`
	MaximumExecutionTime          time.Duration `json:"maximum_execution_time,omitempty"`
}

func DefaultExecutionLimits() ExecutionLimits {
	return ExecutionLimits{MaximumRetrievalPaths: 32, MaximumTermExpansions: 100_000, MaximumPostingsOrIndexEntries: 10_000_000, MaximumCandidatesExamined: 1_000_000, MaximumVectorsScored: 1_000_000, MaximumGraphStartNodes: 100_000, MaximumNodesLoaded: 1_000_000, MaximumEdgesLoaded: 2_000_000, MaximumAdjacencyCalls: 100_000, MaximumIntermediateRows: 1_000_000, MaximumOutputRows: 100_000, MaximumRetainedMemoryBytes: 64 << 20, MaximumParallelWorkers: 16, MaximumTraversalDepth: MaximumTraversalDepth, MaximumExecutionTime: 30 * time.Second}
}

func (v ExecutionLimits) Normalized() ExecutionLimits {
	defaults := DefaultExecutionLimits()
	if v.MaximumRetrievalPaths == 0 {
		v.MaximumRetrievalPaths = defaults.MaximumRetrievalPaths
	}
	if v.MaximumTermExpansions == 0 {
		v.MaximumTermExpansions = defaults.MaximumTermExpansions
	}
	if v.MaximumPostingsOrIndexEntries == 0 {
		v.MaximumPostingsOrIndexEntries = defaults.MaximumPostingsOrIndexEntries
	}
	if v.MaximumCandidatesExamined == 0 {
		v.MaximumCandidatesExamined = defaults.MaximumCandidatesExamined
	}
	if v.MaximumVectorsScored == 0 {
		v.MaximumVectorsScored = defaults.MaximumVectorsScored
	}
	if v.MaximumGraphStartNodes == 0 {
		v.MaximumGraphStartNodes = defaults.MaximumGraphStartNodes
	}
	if v.MaximumNodesLoaded == 0 {
		v.MaximumNodesLoaded = defaults.MaximumNodesLoaded
	}
	if v.MaximumEdgesLoaded == 0 {
		v.MaximumEdgesLoaded = defaults.MaximumEdgesLoaded
	}
	if v.MaximumAdjacencyCalls == 0 {
		v.MaximumAdjacencyCalls = defaults.MaximumAdjacencyCalls
	}
	if v.MaximumIntermediateRows == 0 {
		v.MaximumIntermediateRows = defaults.MaximumIntermediateRows
	}
	if v.MaximumOutputRows == 0 {
		v.MaximumOutputRows = defaults.MaximumOutputRows
	}
	if v.MaximumRetainedMemoryBytes == 0 {
		v.MaximumRetainedMemoryBytes = defaults.MaximumRetainedMemoryBytes
	}
	if v.MaximumParallelWorkers == 0 {
		v.MaximumParallelWorkers = defaults.MaximumParallelWorkers
	}
	if v.MaximumTraversalDepth == 0 {
		v.MaximumTraversalDepth = defaults.MaximumTraversalDepth
	}
	if v.MaximumExecutionTime == 0 {
		v.MaximumExecutionTime = defaults.MaximumExecutionTime
	}
	return v
}

func (v ExecutionLimits) Validate() error {
	v = v.Normalized()
	hard := DefaultExecutionLimits()
	if v.MaximumRetrievalPaths > hard.MaximumRetrievalPaths || v.MaximumTermExpansions > hard.MaximumTermExpansions || v.MaximumPostingsOrIndexEntries > hard.MaximumPostingsOrIndexEntries || v.MaximumCandidatesExamined > hard.MaximumCandidatesExamined || v.MaximumVectorsScored > hard.MaximumVectorsScored || v.MaximumGraphStartNodes > hard.MaximumGraphStartNodes || v.MaximumNodesLoaded > hard.MaximumNodesLoaded || v.MaximumEdgesLoaded > hard.MaximumEdgesLoaded || v.MaximumAdjacencyCalls > hard.MaximumAdjacencyCalls || v.MaximumIntermediateRows > hard.MaximumIntermediateRows || v.MaximumOutputRows > hard.MaximumOutputRows || v.MaximumRetainedMemoryBytes > hard.MaximumRetainedMemoryBytes || v.MaximumParallelWorkers > hard.MaximumParallelWorkers || v.MaximumTraversalDepth > hard.MaximumTraversalDepth || v.MaximumExecutionTime > hard.MaximumExecutionTime {
		return fmt.Errorf("execution limits exceed accepted hard ceilings")
	}
	return nil
}

type Profile struct {
	ID              ProfileID         `json:"id"`
	SpaceID         string            `json:"space_id"`
	DomainID        string            `json:"domain_id"`
	Key             string            `json:"key"`
	DisplayName     string            `json:"display_name"`
	Description     string            `json:"description,omitempty"`
	ActiveVersionID VersionID         `json:"active_version_id,omitempty"`
	ETag            string            `json:"etag"`
	Labels          map[string]string `json:"labels,omitempty"`
	Revision        uint64            `json:"revision"`
	CreateTime      time.Time         `json:"create_time"`
	UpdateTime      time.Time         `json:"update_time"`
	DeleteTime      time.Time         `json:"delete_time,omitempty"`
}

type Version struct {
	ID                             VersionID                           `json:"id"`
	ProfileID                      ProfileID                           `json:"profile_id"`
	Version                        uint64                              `json:"version"`
	SpaceID                        string                              `json:"space_id"`
	DomainID                       string                              `json:"domain_id"`
	Parameters                     []ParameterDefinition               `json:"parameters"`
	RetrievalPaths                 []RetrievalPath                     `json:"retrieval_paths"`
	GraphTraversals                []GraphTraversal                    `json:"graph_traversals,omitempty"`
	Projection                     Projection                          `json:"projection"`
	Fusion                         Fusion                              `json:"fusion"`
	Policy                         retrievalmodel.RetrievalPolicy      `json:"policy"`
	ExecutionLimits                ExecutionLimits                     `json:"execution_limits"`
	InferenceBudgetPolicyVersionID string                              `json:"inference_budget_policy_version_id,omitempty"`
	ResolvedDependencies           []catalogmodel.ResolvedDependency   `json:"resolved_dependencies"`
	StructuralFingerprint          string                              `json:"structural_fingerprint"`
	Lifecycle                      VersionLifecycle                    `json:"lifecycle"`
	Readiness                      catalogmodel.Readiness              `json:"readiness"`
	Diagnostics                    []catalogmodel.ValidationDiagnostic `json:"diagnostics,omitempty"`
	ActivationRevision             uint64                              `json:"activation_revision,omitempty"`
	ETag                           string                              `json:"etag"`
	Revision                       uint64                              `json:"revision"`
	CreateTime                     time.Time                           `json:"create_time"`
	UpdateTime                     time.Time                           `json:"update_time"`
}

type IdempotencyRecord struct {
	PrincipalID       string `json:"principal_id"`
	Key               string `json:"key"`
	RequestDigest     string `json:"request_digest"`
	CommandID         string `json:"command_id"`
	CommittedRevision uint64 `json:"committed_revision"`
	ResultKind        string `json:"result_kind"`
	ResultID          string `json:"result_id"`
	SecondaryResultID string `json:"secondary_result_id,omitempty"`
}

type ValidationPlan struct {
	ID                    ValidationPlanID                    `json:"id"`
	VersionID             VersionID                           `json:"version_id"`
	SpaceID               string                              `json:"space_id"`
	DomainID              string                              `json:"domain_id"`
	BaseRevision          uint64                              `json:"base_revision"`
	StructuralFingerprint string                              `json:"structural_fingerprint"`
	ResolvedDependencies  []catalogmodel.ResolvedDependency   `json:"resolved_dependencies"`
	Diagnostics           []catalogmodel.ValidationDiagnostic `json:"diagnostics,omitempty"`
	Valid                 bool                                `json:"valid"`
	Digest                string                              `json:"digest"`
	ExpireTime            time.Time                           `json:"expire_time"`
}

func ValidateCatalog(profiles map[ProfileID]Profile, versions map[VersionID]Version, idempotency map[string]IdempotencyRecord) error {
	for id, profile := range profiles {
		if id != profile.ID {
			return fmt.Errorf("%w: profile map key does not match identity", ErrInvalidProfile)
		}
		if err := profile.Validate(); err != nil {
			return err
		}
		if profile.ActiveVersionID != "" {
			version, ok := versions[profile.ActiveVersionID]
			if !ok || version.ProfileID != profile.ID || version.Lifecycle != VersionLifecycleActive {
				return fmt.Errorf("%w: profile %q active version is invalid", ErrInvalidProfile, profile.ID)
			}
		}
	}
	for id, version := range versions {
		if id != version.ID {
			return fmt.Errorf("%w: version map key does not match identity", ErrInvalidVersion)
		}
		profile, ok := profiles[version.ProfileID]
		if !ok || profile.SpaceID != version.SpaceID || profile.DomainID != version.DomainID {
			return fmt.Errorf("%w: version %q profile is missing or out of scope", ErrInvalidVersion, version.ID)
		}
		if err := version.Validate(); err != nil {
			return err
		}
		fingerprint, err := StructuralFingerprint(version)
		if err != nil || fingerprint != version.StructuralFingerprint {
			return fmt.Errorf("%w: version %q structural fingerprint is invalid", ErrInvalidVersion, version.ID)
		}
	}
	for key, record := range idempotency {
		if strings.TrimSpace(key) == "" || record.Key == "" || record.RequestDigest == "" || record.CommandID == "" || record.CommittedRevision == 0 {
			return fmt.Errorf("%w: idempotency record is incomplete", ErrInvalidProfile)
		}
	}
	return nil
}

func (p Profile) Validate() error {
	if _, err := uuid.Parse(string(p.ID)); err != nil {
		return fmt.Errorf("%w: profile id must be a UUID", ErrInvalidProfile)
	}
	if strings.TrimSpace(p.SpaceID) == "" || strings.TrimSpace(p.DomainID) == "" || strings.TrimSpace(p.Key) == "" || strings.TrimSpace(p.DisplayName) == "" {
		return fmt.Errorf("%w: scope, key, and display name are required", ErrInvalidProfile)
	}
	return nil
}

func (v Version) Validate() error {
	if _, err := uuid.Parse(string(v.ID)); err != nil {
		return fmt.Errorf("%w: version id must be a UUID", ErrInvalidVersion)
	}
	if _, err := uuid.Parse(string(v.ProfileID)); err != nil {
		return fmt.Errorf("%w: profile id must be a UUID", ErrInvalidVersion)
	}
	if v.Version == 0 || strings.TrimSpace(v.SpaceID) == "" || strings.TrimSpace(v.DomainID) == "" {
		return fmt.Errorf("%w: version number and scope are required", ErrInvalidVersion)
	}
	if len(v.Parameters) > MaximumParameterCount || len(v.RetrievalPaths) == 0 || len(v.RetrievalPaths) > MaximumPathCount || len(v.GraphTraversals) > MaximumGraphTraversalCount {
		return fmt.Errorf("%w: parameter, path, or graph traversal count is outside bounds", ErrInvalidVersion)
	}
	parameters := make(map[string]ParameterDefinition, len(v.Parameters))
	for i, parameter := range v.Parameters {
		parameter.Name = strings.TrimSpace(parameter.Name)
		if !parameterNamePattern.MatchString(parameter.Name) {
			return fmt.Errorf("%w: parameter %d has an invalid name", ErrInvalidVersion, i)
		}
		if _, exists := parameters[parameter.Name]; exists {
			return fmt.Errorf("%w: duplicate parameter %q", ErrInvalidVersion, parameter.Name)
		}
		if err := validateParameter(parameter); err != nil {
			return err
		}
		parameters[parameter.Name] = parameter
	}
	paths := make(map[string]RetrievalPath, len(v.RetrievalPaths))
	for i, path := range v.RetrievalPaths {
		if err := validatePath(path, parameters); err != nil {
			return fmt.Errorf("path %d: %w", i, err)
		}
		if _, exists := paths[path.ID]; exists {
			return fmt.Errorf("%w: duplicate path %q", ErrInvalidVersion, path.ID)
		}
		paths[path.ID] = path
	}
	for _, path := range v.RetrievalPaths {
		if path.Stage == PathStageDiscovery && len(path.InputPathIDs) != 0 {
			return fmt.Errorf("%w: discovery path %q cannot declare input paths", ErrInvalidVersion, path.ID)
		}
		if path.Stage == PathStageRefinement && len(path.InputPathIDs) == 0 {
			return fmt.Errorf("%w: refinement path %q requires input paths", ErrInvalidVersion, path.ID)
		}
		for _, input := range path.InputPathIDs {
			if input == path.ID {
				return fmt.Errorf("%w: path %q cannot depend on itself", ErrInvalidVersion, path.ID)
			}
			if _, ok := paths[input]; !ok {
				return fmt.Errorf("%w: path %q references unknown input %q", ErrInvalidVersion, path.ID, input)
			}
		}
	}
	traversals := make(map[string]GraphTraversal, len(v.GraphTraversals))
	for i, traversal := range v.GraphTraversals {
		if err := validateTraversal(traversal, paths); err != nil {
			return fmt.Errorf("graph traversal %d: %w", i, err)
		}
		if _, exists := traversals[traversal.ID]; exists {
			return fmt.Errorf("%w: duplicate graph traversal %q", ErrInvalidVersion, traversal.ID)
		}
		traversals[traversal.ID] = traversal
	}
	if v.Projection.Target == "" {
		return fmt.Errorf("%w: projection target is required", ErrInvalidVersion)
	}
	if v.Projection.Target == ProjectionTraversalTarget {
		if _, ok := traversals[v.Projection.TraversalID]; !ok {
			return fmt.Errorf("%w: projection traversal is missing", ErrInvalidVersion)
		}
	} else if v.Projection.Target != ProjectionMatchedEntity {
		return fmt.Errorf("%w: projection target is unsupported", ErrInvalidVersion)
	}
	if err := validateFusion(v.Fusion, paths); err != nil {
		return err
	}
	resolvedPolicy, _, err := v.Policy.Resolve(nil)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidVersion, err)
	}
	if resolvedPolicy.Accuracy == retrievalmodel.AccuracyApproximate {
		return fmt.Errorf("%w: approximate profile execution is not production-authorized", ErrInvalidVersion)
	}
	if err := v.ExecutionLimits.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidVersion, err)
	}
	if uint64(len(v.RetrievalPaths)) > v.ExecutionLimits.Normalized().MaximumRetrievalPaths {
		return fmt.Errorf("%w: retrieval path count exceeds execution limits", ErrInvalidVersion)
	}
	return nil
}

func validateParameter(value ParameterDefinition) error {
	switch value.ValueType {
	case "STRING", "INTEGER", "NUMBER", "BOOLEAN", "STRING_LIST":
		if value.EmbeddingTypeID != "" || value.EmbeddingTypeFingerprint != "" {
			return fmt.Errorf("%w: non-vector parameter %q has a vector contract", ErrInvalidVersion, value.Name)
		}
	case "TYPED_VECTOR":
		if strings.TrimSpace(value.EmbeddingTypeID) == "" || !isDigest(value.EmbeddingTypeFingerprint) {
			return fmt.Errorf("%w: vector parameter %q requires type identity and fingerprint", ErrInvalidVersion, value.Name)
		}
		if value.DefaultValue != nil || len(value.AllowedValues) != 0 {
			return fmt.Errorf("%w: vector parameter %q cannot persist defaults or allowed values", ErrInvalidVersion, value.Name)
		}
	default:
		return fmt.Errorf("%w: parameter %q has unsupported type %q", ErrInvalidVersion, value.Name, value.ValueType)
	}
	if value.Required && value.DefaultValue != nil {
		return fmt.Errorf("%w: required parameter %q cannot have a default", ErrInvalidVersion, value.Name)
	}
	if value.MinimumNumber != 0 || value.MaximumNumber != 0 {
		if !finite(value.MinimumNumber) || !finite(value.MaximumNumber) || value.MinimumNumber > value.MaximumNumber {
			return fmt.Errorf("%w: parameter %q has invalid numeric bounds", ErrInvalidVersion, value.Name)
		}
	}
	return nil
}

func validatePath(path RetrievalPath, parameters map[string]ParameterDefinition) error {
	if !parameterNamePattern.MatchString(path.ID) {
		return fmt.Errorf("%w: path id %q is invalid", ErrInvalidVersion, path.ID)
	}
	if path.Stage != PathStageDiscovery && path.Stage != PathStageRefinement {
		return fmt.Errorf("%w: path %q has invalid stage", ErrInvalidVersion, path.ID)
	}
	if path.FailurePolicy != PathFailureRequired && path.FailurePolicy != PathFailureAllowDegradation {
		return fmt.Errorf("%w: path %q has invalid failure policy", ErrInvalidVersion, path.ID)
	}
	if (path.Lexical == nil) == (path.Vector == nil) {
		return fmt.Errorf("%w: path %q requires exactly one retrieval kind", ErrInvalidVersion, path.ID)
	}
	if path.Lexical != nil {
		value := path.Lexical
		if _, err := uuid.Parse(string(value.IndexID)); err != nil {
			return fmt.Errorf("%w: lexical path %q index id is invalid", ErrInvalidVersion, path.ID)
		}
		if _, err := uuid.Parse(string(value.IndexVersionID)); err != nil {
			return fmt.Errorf("%w: lexical path %q index version id is invalid", ErrInvalidVersion, path.ID)
		}
		parameter, ok := parameters[value.QueryParameter]
		if !ok || parameter.ValueType != "STRING" {
			return fmt.Errorf("%w: lexical path %q requires a string query parameter", ErrInvalidVersion, path.ID)
		}
		if value.CandidateLimit == 0 || value.CandidateLimit > MaximumCandidateLimit || !finitePointer(value.MinimumScore) {
			return fmt.Errorf("%w: lexical path %q candidate limit or score is invalid", ErrInvalidVersion, path.ID)
		}
		return nil
	}
	value := path.Vector
	if _, err := uuid.Parse(string(value.IndexID)); err != nil {
		return fmt.Errorf("%w: vector path %q index id is invalid", ErrInvalidVersion, path.ID)
	}
	if _, err := uuid.Parse(string(value.IndexVersionID)); err != nil {
		return fmt.Errorf("%w: vector path %q index version id is invalid", ErrInvalidVersion, path.ID)
	}
	if (value.QueryTextParameter == "") == (value.QueryVectorParameter == "") {
		return fmt.Errorf("%w: vector path %q requires exactly one query binding", ErrInvalidVersion, path.ID)
	}
	if value.QueryTextParameter != "" {
		parameter, ok := parameters[value.QueryTextParameter]
		if !ok || parameter.ValueType != "STRING" || value.EmbeddingDefinitionVersionID == "" || value.InferenceProfileVersionID == "" {
			return fmt.Errorf("%w: vector text path %q has an incomplete inference binding", ErrInvalidVersion, path.ID)
		}
	} else {
		parameter, ok := parameters[value.QueryVectorParameter]
		if !ok || parameter.ValueType != "TYPED_VECTOR" || parameter.EmbeddingTypeID != value.EmbeddingTypeID || parameter.EmbeddingTypeFingerprint != value.EmbeddingTypeFingerprint {
			return fmt.Errorf("%w: vector path %q typed-vector contract does not match its parameter", ErrInvalidVersion, path.ID)
		}
	}
	if value.EmbeddingTypeID == "" || !isDigest(value.EmbeddingTypeFingerprint) || value.CandidateLimit == 0 || value.CandidateLimit > MaximumCandidateLimit || !finitePointer(value.MinimumScore) {
		return fmt.Errorf("%w: vector path %q contract, limit, or score is invalid", ErrInvalidVersion, path.ID)
	}
	return nil
}

func validateTraversal(value GraphTraversal, paths map[string]RetrievalPath) error {
	if !parameterNamePattern.MatchString(value.ID) || strings.TrimSpace(value.EdgeTypeID) == "" {
		return fmt.Errorf("%w: traversal id and edge type are required", ErrInvalidVersion)
	}
	switch value.Role {
	case GraphRoleConstraint, GraphRoleDiscovery, GraphRoleExpansion, GraphRoleRefinement:
	default:
		return fmt.Errorf("%w: traversal %q has invalid role", ErrInvalidVersion, value.ID)
	}
	switch value.Direction {
	case GraphDirectionOutgoing, GraphDirectionIncoming, GraphDirectionUndirected:
	default:
		return fmt.Errorf("%w: traversal %q has invalid direction", ErrInvalidVersion, value.ID)
	}
	if value.MinimumDepth == 0 || value.MaximumDepth < value.MinimumDepth || value.MaximumDepth > MaximumTraversalDepth || value.MaximumExpandedEntities == 0 {
		return fmt.Errorf("%w: traversal %q has invalid bounds", ErrInvalidVersion, value.ID)
	}
	if len(value.ResolvedEdgeLabels) == 0 || value.TargetNodeTypeID != "" && len(value.ResolvedTargetNodeLabels) == 0 {
		return fmt.Errorf("%w: traversal %q schema labels are unresolved", ErrInvalidVersion, value.ID)
	}
	for _, input := range value.InputPathIDs {
		if _, ok := paths[input]; !ok {
			return fmt.Errorf("%w: traversal %q references unknown path %q", ErrInvalidVersion, value.ID, input)
		}
	}
	return nil
}

func validateFusion(value Fusion, paths map[string]RetrievalPath) error {
	if value.Algorithm != FusionWeightedReciprocalRank || value.ReciprocalRankConstant == 0 || value.ResultLimit == 0 || value.ResultLimit > MaximumResultLimit || len(value.Inputs) == 0 {
		return fmt.Errorf("%w: weighted RRF configuration is incomplete", ErrInvalidVersion)
	}
	seen := map[string]struct{}{}
	positive := false
	for _, input := range value.Inputs {
		if _, ok := paths[input.PathID]; !ok || !finite(input.Weight) || input.Weight < 0 {
			return fmt.Errorf("%w: fusion input %q is invalid", ErrInvalidVersion, input.PathID)
		}
		if _, ok := seen[input.PathID]; ok {
			return fmt.Errorf("%w: duplicate fusion input %q", ErrInvalidVersion, input.PathID)
		}
		seen[input.PathID] = struct{}{}
		positive = positive || input.Weight > 0
	}
	if !positive {
		return fmt.Errorf("%w: at least one fusion weight must be positive", ErrInvalidVersion)
	}
	return nil
}

func (v Version) Normalized() Version {
	v.ExecutionLimits = v.ExecutionLimits.Normalized()
	if resolved, budget, err := v.Policy.Resolve(nil); err == nil {
		resolved.CoverageBudget = &budget
		v.Policy = resolved
	}
	v.Parameters = append([]ParameterDefinition(nil), v.Parameters...)
	sort.Slice(v.Parameters, func(i, j int) bool { return v.Parameters[i].Name < v.Parameters[j].Name })
	v.RetrievalPaths = append([]RetrievalPath(nil), v.RetrievalPaths...)
	for i := range v.RetrievalPaths {
		sort.Strings(v.RetrievalPaths[i].InputPathIDs)
		if v.RetrievalPaths[i].Lexical != nil {
			copy := *v.RetrievalPaths[i].Lexical
			copy.ProjectionIDs = append([]string(nil), copy.ProjectionIDs...)
			sort.Strings(copy.ProjectionIDs)
			v.RetrievalPaths[i].Lexical = &copy
		}
	}
	sort.Slice(v.RetrievalPaths, func(i, j int) bool { return v.RetrievalPaths[i].ID < v.RetrievalPaths[j].ID })
	v.GraphTraversals = append([]GraphTraversal(nil), v.GraphTraversals...)
	for i := range v.GraphTraversals {
		sort.Strings(v.GraphTraversals[i].InputPathIDs)
		sort.Strings(v.GraphTraversals[i].ResolvedEdgeLabels)
		sort.Strings(v.GraphTraversals[i].ResolvedTargetNodeLabels)
	}
	sort.Slice(v.GraphTraversals, func(i, j int) bool { return v.GraphTraversals[i].ID < v.GraphTraversals[j].ID })
	v.Fusion.Inputs = append([]FusionInput(nil), v.Fusion.Inputs...)
	sort.Slice(v.Fusion.Inputs, func(i, j int) bool { return v.Fusion.Inputs[i].PathID < v.Fusion.Inputs[j].PathID })
	v.ResolvedDependencies = append([]catalogmodel.ResolvedDependency(nil), v.ResolvedDependencies...)
	sort.Slice(v.ResolvedDependencies, func(i, j int) bool {
		a, b := v.ResolvedDependencies[i].Identity, v.ResolvedDependencies[j].Identity
		if a.ResourceType != b.ResourceType {
			return a.ResourceType < b.ResourceType
		}
		if a.ResourceID != b.ResourceID {
			return a.ResourceID < b.ResourceID
		}
		return a.VersionID < b.VersionID
	})
	if v.Fusion.ReciprocalRankConstant == 0 {
		v.Fusion.ReciprocalRankConstant = DefaultReciprocalRankConstant
	}
	return v
}

func StructuralFingerprint(value Version) (string, error) {
	value = value.Normalized()
	payload := struct {
		ProfileID                      ProfileID
		Parameters                     []ParameterDefinition
		RetrievalPaths                 []RetrievalPath
		GraphTraversals                []GraphTraversal
		Projection                     Projection
		Fusion                         Fusion
		Policy                         retrievalmodel.RetrievalPolicy
		ExecutionLimits                ExecutionLimits
		InferenceBudgetPolicyVersionID string
		ResolvedDependencies           []catalogmodel.ResolvedDependency
	}{value.ProfileID, value.Parameters, value.RetrievalPaths, value.GraphTraversals, value.Projection, value.Fusion, value.Policy, value.ExecutionLimits, value.InferenceBudgetPolicyVersionID, value.ResolvedDependencies}
	return digestJSON(payload)
}

func ProfileETag(value Profile) (string, error) {
	return digestJSON(struct {
		ID       ProfileID
		Active   VersionID
		Revision uint64
		Deleted  bool
	}{value.ID, value.ActiveVersionID, value.Revision, !value.DeleteTime.IsZero()})
}

func VersionETag(value Version) (string, error) {
	return digestJSON(struct {
		ID          VersionID
		Fingerprint string
		Lifecycle   VersionLifecycle
		Readiness   catalogmodel.Readiness
		Revision    uint64
	}{value.ID, value.StructuralFingerprint, value.Lifecycle, value.Readiness, value.Revision})
}

func ValidationDigest(value ValidationPlan) (string, error) {
	value.Digest = ""
	return digestJSON(value)
}

func RequestDigest(value any) (string, error) { return digestJSON(value) }

func ValidateLifecycleTransition(from, to VersionLifecycle) error {
	allowed := false
	switch from {
	case VersionLifecyclePreparing:
		allowed = to == VersionLifecycleActive || to == VersionLifecycleRetired
	case VersionLifecycleActive:
		allowed = to == VersionLifecycleDeprecated
	case VersionLifecycleDeprecated:
		allowed = to == VersionLifecycleActive || to == VersionLifecycleRetired
	case VersionLifecycleRetired:
		allowed = to == VersionLifecycleDeleted
	}
	if !allowed {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidLifecycleTransition, from, to)
	}
	return nil
}

func StableProfileID(identity string) ProfileID {
	return ProfileID(uuid.NewSHA1(uuid.MustParse("eedbda5c-9cd0-54d1-b9f5-4f0e41690347"), []byte(identity)).String())
}
func StableVersionID(identity string) VersionID {
	return VersionID(uuid.NewSHA1(uuid.MustParse("f451972e-6b8b-5c0e-893f-ea9667d5ce44"), []byte(identity)).String())
}
func StableValidationPlanID(identity string) ValidationPlanID {
	return ValidationPlanID(uuid.NewSHA1(uuid.MustParse("b9ac9afd-80bc-5c7f-8153-7b43d4ee0d03"), []byte(identity)).String())
}

func digestJSON(value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(digest[:]), nil
}

func isDigest(value string) bool {
	value = strings.TrimSpace(value)
	if strings.HasPrefix(value, "sha256:") {
		value = strings.TrimPrefix(value, "sha256:")
	}
	if len(value) != 64 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}
func finite(value float64) bool         { return !math.IsNaN(value) && !math.IsInf(value, 0) }
func finitePointer(value *float64) bool { return value == nil || finite(*value) }
