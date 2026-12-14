package acquisition

import (
	"context"
	"errors"
	"math"
	"sort"
	"strconv"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalsecurity "github.com/myceldb/mycel/internal/retrieval/security"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

// EntityMaterialization is canonical source state captured at one retained
// graph revision. Catch-up captures contain the latest live form of every
// changed lexical entity; ordinary update/delete suppressions remain owned by
// the pinned serving state. Authorized fallback captures contain exactly the
// requested authorized entities and no others.
type EntityMaterialization struct {
	CompleteThrough        uint64
	Nodes                  []graphmodel.Node
	Edges                  []graphmodel.Edge
	SourceBytes            uint64
	WorkingMemoryBytes     uint64
	MissingRepresentations uint64
}

// EntitySource reads canonical graph entities without analyzing or indexing
// them. CaptureAuthorizedFallback must read only AuthorizedEntities from the
// request and return each of those entities exactly once.
type EntitySource interface {
	CurrentRevision(context.Context, retrievalsecurity.Scope) (uint64, error)
	SecurityOverlay(context.Context, retrievalsecurity.Scope, string, retrievalmodel.SecurityBinding) (SecurityOverlay, error)
	CaptureCatchup(context.Context, CatchupRequest) (EntityMaterialization, error)
	CaptureAuthorizedFallback(context.Context, FallbackRequest) (EntityMaterialization, error)
}

// MaterializingSource owns the Phase 8C graph-identity to logical-document
// mapping and native query-local analysis. It keeps canonical source reads
// behind EntitySource so daemon graph/session adapters remain a later wiring
// concern rather than a dependency of the lexical core.
type MaterializingSource struct {
	indexVersionID string
	binding        lexicaltarget.Binding
	plan           *lexicaldocument.Plan
	source         EntitySource
}

func NewMaterializingSource(indexVersionID string, binding lexicaltarget.Binding, plan *lexicaldocument.Plan, source EntitySource) (*MaterializingSource, error) {
	indexVersionID = canonicalUUID(indexVersionID)
	binding = binding.Normalized()
	if indexVersionID == "" || binding.Validate() != nil || plan == nil || source == nil || canonicalUUID(string(plan.IndexVersionID)) != indexVersionID || canonicalUUID(plan.DomainID) != binding.DomainID || plan.CompatibilityFingerprint != binding.DocumentPlanFingerprint {
		return nil, ErrInvalid
	}
	return &MaterializingSource{indexVersionID: indexVersionID, binding: binding, plan: plan, source: source}, nil
}

func (s *MaterializingSource) CurrentRevision(ctx context.Context, scope retrievalsecurity.Scope) (uint64, error) {
	if s == nil || s.source == nil {
		return 0, ErrInvalid
	}
	return s.source.CurrentRevision(ctx, scope)
}

func (s *MaterializingSource) SecurityOverlay(ctx context.Context, scope retrievalsecurity.Scope, indexVersionID string, security retrievalmodel.SecurityBinding) (SecurityOverlay, error) {
	if s == nil || s.source == nil || canonicalUUID(indexVersionID) != s.indexVersionID {
		return SecurityOverlay{}, ErrInvalid
	}
	return s.source.SecurityOverlay(ctx, scope, s.indexVersionID, security)
}

func (s *MaterializingSource) MaterializeCatchup(ctx context.Context, request CatchupRequest) (Materialization, error) {
	budget, err := s.validateCatchupRequest(request)
	if err != nil {
		return Materialization{}, err
	}
	captured, err := s.source.CaptureCatchup(ctx, request)
	if err != nil {
		return Materialization{}, err
	}
	return s.materialize(ctx, captured, request.AfterRevision, request.ThroughRevision, false, nil, budget)
}

func (s *MaterializingSource) MaterializeAuthorizedFallback(ctx context.Context, request FallbackRequest) (Materialization, error) {
	budget, err := s.validateFallbackRequest(request)
	if err != nil {
		return Materialization{}, err
	}
	expected := append([]retrievalmodel.EntityRef(nil), request.AuthorizedEntities...)
	request.AuthorizedEntities = append([]retrievalmodel.EntityRef(nil), expected...)
	captured, err := s.source.CaptureAuthorizedFallback(ctx, request)
	if err != nil {
		return Materialization{}, err
	}
	return s.materialize(ctx, captured, 0, request.Revision, true, expected, budget)
}

func (s *MaterializingSource) validateCatchupRequest(request CatchupRequest) (retrievalmodel.CoverageBudget, error) {
	if s == nil || s.source == nil || canonicalUUID(request.IndexVersionID) != s.indexVersionID || request.AfterRevision == 0 || request.ThroughRevision <= request.AfterRevision || request.Security.Validate() != nil || canonicalUUID(request.Security.DomainID) != s.binding.DomainID {
		return retrievalmodel.CoverageBudget{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "materialize lexical catch-up", "catch-up source request is invalid", nil)
	}
	budget, err := retrievalmodel.ResolveCoverageBudget(nil, &request.Budget)
	if err != nil {
		return retrievalmodel.CoverageBudget{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "materialize lexical catch-up", "catch-up coverage budget is invalid", err)
	}
	if request.ThroughRevision-request.AfterRevision > budget.MaximumPendingRevisionSpan {
		return retrievalmodel.CoverageBudget{}, limitError(retrievalmodel.ReasonPendingRevisionSpanLimitExceeded, "materialize lexical catch-up", "pending lexical revision span exceeds the effective limit")
	}
	return budget, nil
}

func (s *MaterializingSource) validateFallbackRequest(request FallbackRequest) (retrievalmodel.CoverageBudget, error) {
	if s == nil || s.source == nil || canonicalUUID(request.IndexVersionID) != s.indexVersionID || request.Revision == 0 || request.Security.Validate() != nil || canonicalUUID(request.Security.DomainID) != s.binding.DomainID {
		return retrievalmodel.CoverageBudget{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "materialize authorized lexical fallback", "fallback source request is invalid", nil)
	}
	authorized, err := normalizeEntities(request.AuthorizedEntities)
	if err != nil {
		return retrievalmodel.CoverageBudget{}, err
	}
	budget, err := retrievalmodel.ResolveCoverageBudget(nil, &request.Budget)
	if err != nil {
		return retrievalmodel.CoverageBudget{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "materialize authorized lexical fallback", "fallback coverage budget is invalid", err)
	}
	if uint64(len(authorized)) > budget.MaximumFullFallbackPopulation {
		return retrievalmodel.CoverageBudget{}, limitError(retrievalmodel.ReasonAuthorizedFallbackPopulationLimitExceeded, "materialize authorized lexical fallback", "authorized entity population exceeds the effective fallback population limit")
	}
	return budget, nil
}

func (s *MaterializingSource) materialize(ctx context.Context, captured EntityMaterialization, after, through uint64, fallback bool, expected []retrievalmodel.EntityRef, budget retrievalmodel.CoverageBudget) (Materialization, error) {
	if err := ctx.Err(); err != nil {
		return Materialization{}, err
	}
	if captured.CompleteThrough != through {
		return Materialization{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexCoverageUnavailable, "materialize lexical source", "canonical source capture is incomplete", nil)
	}
	result := Materialization{
		CompleteThrough:        through,
		SourceBytes:            captured.SourceBytes,
		WorkingMemoryBytes:     captured.WorkingMemoryBytes,
		MissingRepresentations: captured.MissingRepresentations,
	}
	if captured.SourceBytes > budget.MaximumLexicalSourceBytes {
		return Materialization{}, limitError(retrievalmodel.ReasonLexicalCatchupByteLimitExceeded, "materialize lexical source", "lexical source bytes exceed the effective limit")
	}
	if captured.WorkingMemoryBytes > budget.MaximumWorkingMemoryBytes {
		return Materialization{}, limitError(retrievalmodel.ReasonCoverageMemoryLimitExceeded, "materialize lexical source", "canonical source capture exceeds the effective working-memory limit")
	}
	if captured.MissingRepresentations != 0 {
		return result, nil
	}

	expectedSet, err := materializationEntitySet(expected)
	if err != nil {
		return Materialization{}, err
	}
	observed := make(map[string]struct{}, len(captured.Nodes)+len(captured.Edges))
	documents := make([]lexicaldocument.Document, 0, len(captured.Nodes)+len(captured.Edges))
	documentMemory := uint64(0)
	admitDocuments := func(built []lexicaldocument.Document) error {
		count := uint64(len(documents) + len(built))
		if fallback && count > budget.MaximumLexicalFallbackDocuments {
			return limitError(retrievalmodel.ReasonLexicalFallbackDocumentLimitExceeded, "materialize authorized lexical fallback", "authorized lexical document count exceeds the effective limit")
		}
		if !fallback && count > budget.MaximumQueryLocalLexicalDocuments {
			return limitError(retrievalmodel.ReasonLexicalCatchupDocumentLimitExceeded, "materialize lexical catch-up", "query-local lexical document count exceeds the effective limit")
		}
		documentMemory = saturatingAdd64(documentMemory, estimateMaterializedDocuments(built))
		if saturatingAdd64(result.WorkingMemoryBytes, documentMemory) > budget.MaximumWorkingMemoryBytes {
			return limitError(retrievalmodel.ReasonCoverageMemoryLimitExceeded, "materialize lexical source", "analyzed lexical documents exceed the effective working-memory limit")
		}
		documents = append(documents, built...)
		return nil
	}

	nodes := append([]graphmodel.Node(nil), captured.Nodes...)
	sort.Slice(nodes, func(i, j int) bool { return uuidLess(nodes[i].ID.String(), nodes[j].ID.String()) })
	for _, node := range nodes {
		if err := ctx.Err(); err != nil {
			return Materialization{}, err
		}
		entity := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindNode, ID: node.ID.String()}.Normalize()
		if err := validateMaterializedEntity(entity, node.DomainID.String(), node.EntityRevision, s.binding.DomainID, after, through, fallback, expectedSet, observed); err != nil {
			return Materialization{}, err
		}
		built, err := s.plan.BuildNode(node)
		if err != nil {
			return Materialization{}, materializationDocumentError(err)
		}
		if err := admitDocuments(built); err != nil {
			return Materialization{}, err
		}
	}

	edges := append([]graphmodel.Edge(nil), captured.Edges...)
	sort.Slice(edges, func(i, j int) bool { return uuidLess(edges[i].ID.String(), edges[j].ID.String()) })
	for _, edge := range edges {
		if err := ctx.Err(); err != nil {
			return Materialization{}, err
		}
		entity := retrievalmodel.EntityRef{Kind: derivedmodel.EntityKindEdge, ID: edge.ID.String()}.Normalize()
		if err := validateMaterializedEntity(entity, edge.DomainID.String(), edge.EntityRevision, s.binding.DomainID, after, through, fallback, expectedSet, observed); err != nil {
			return Materialization{}, err
		}
		built, err := s.plan.BuildEdge(edge)
		if err != nil {
			return Materialization{}, materializationDocumentError(err)
		}
		if err := admitDocuments(built); err != nil {
			return Materialization{}, err
		}
	}
	if fallback && len(observed) != len(expectedSet) {
		result.MissingRepresentations = uint64(len(expectedSet) - len(observed))
		return result, nil
	}
	sort.Slice(documents, func(i, j int) bool { return uuidLess(documents[i].ID, documents[j].ID) })
	binding := s.binding
	binding.SourceRevision = through
	kind := "catchup"
	if fallback {
		kind = "fallback"
	}
	preBuildMemory := saturatingAdd64(result.WorkingMemoryBytes, documentMemory)
	snapshots, artifactMemory, err := buildMaterializedSnapshots(ctx, s.indexVersionID, binding, kind, documents, budget.MaximumWorkingMemoryBytes-preBuildMemory)
	if err != nil {
		return Materialization{}, err
	}
	result.Snapshots = snapshots
	result.WorkingMemoryBytes = saturatingAdd64(preBuildMemory, artifactMemory)
	return result, nil
}

func materializationEntitySet(values []retrievalmodel.EntityRef) (map[string]struct{}, error) {
	normalized, err := normalizeEntities(values)
	if err != nil {
		return nil, err
	}
	out := make(map[string]struct{}, len(normalized))
	for _, value := range normalized {
		out[value.Key()] = struct{}{}
	}
	return out, nil
}

func validateMaterializedEntity(entity retrievalmodel.EntityRef, domainID string, revision uint64, expectedDomain string, after, through uint64, fallback bool, expected, observed map[string]struct{}) error {
	if err := entity.Validate(); err != nil || canonicalUUID(domainID) != expectedDomain || revision == 0 || revision > through || !fallback && revision <= after {
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "materialize lexical source", "canonical lexical source entity is invalid", err)
	}
	key := entity.Key()
	if _, duplicate := observed[key]; duplicate {
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "materialize lexical source", "canonical lexical source entity is duplicated", nil)
	}
	if fallback {
		if _, ok := expected[key]; !ok {
			return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "materialize authorized lexical fallback", "source capture returned an unauthorized entity", nil)
		}
	}
	observed[key] = struct{}{}
	return nil
}

func buildMaterializedSnapshots(ctx context.Context, indexVersionID string, binding lexicaltarget.Binding, kind string, documents []lexicaldocument.Document, maximumArtifactMemory uint64) ([]lexicaltarget.Snapshot, uint64, error) {
	ordinal := 0
	var snapshots []lexicaltarget.Snapshot
	var admitted uint64
	var build func([]lexicaldocument.Document) error
	build = func(chunk []lexicaldocument.Document) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		estimated := saturatingAdd64(64<<10, saturatingMultiply64(estimateMaterializedDocuments(chunk), 2))
		if estimated > maximumArtifactMemory-admitted {
			if len(chunk) > 1 {
				middle := len(chunk) / 2
				if err := build(chunk[:middle]); err != nil {
					return err
				}
				return build(chunk[middle:])
			}
			return limitError(retrievalmodel.ReasonCoverageMemoryLimitExceeded, "build query-local lexical segment", "query-local lexical artifacts exceed the effective working-memory limit")
		}
		segmentID := uuid.NewSHA1(uuid.NameSpaceURL, []byte(indexVersionID+"/acquisition/"+kind+"/"+strconv.FormatUint(binding.SourceRevision, 10)+"/"+strconv.Itoa(ordinal))).String()
		payload, metadata, err := lexicaltarget.BuildBytes(ctx, lexicaltarget.BuildInput{SegmentID: segmentID, IndexVersionID: indexVersionID, Binding: binding, Documents: chunk})
		if errors.Is(err, lexicaltarget.ErrAdmission) && len(chunk) > 1 {
			middle := len(chunk) / 2
			if err := build(chunk[:middle]); err != nil {
				return err
			}
			return build(chunk[middle:])
		}
		if err != nil {
			return materializationTargetError(err)
		}
		working := saturatingMultiply64(metadata.Bytes, 2)
		if working > maximumArtifactMemory-admitted {
			if len(chunk) > 1 {
				middle := len(chunk) / 2
				if err := build(chunk[:middle]); err != nil {
					return err
				}
				return build(chunk[middle:])
			}
			return limitError(retrievalmodel.ReasonCoverageMemoryLimitExceeded, "build query-local lexical segment", "query-local lexical artifacts exceed the effective working-memory limit")
		}
		reader, err := lexicaltarget.OpenBytes(payload, lexicaltarget.OpenOptions{ExpectedSegmentID: segmentID, ExpectedIndexVersionID: indexVersionID, ExpectedSHA256: metadata.SHA256, ExpectedBinding: &binding})
		if err != nil {
			return materializationTargetError(err)
		}
		snapshot, snapshotErr := reader.Snapshot()
		closeErr := reader.Close()
		if err := errors.Join(snapshotErr, closeErr); err != nil {
			return materializationTargetError(err)
		}
		snapshots = append(snapshots, snapshot)
		ordinal++
		admitted = saturatingAdd64(admitted, working)
		return nil
	}
	if err := build(documents); err != nil {
		return nil, 0, err
	}
	return snapshots, admitted, nil
}

func estimateMaterializedDocuments(documents []lexicaldocument.Document) uint64 {
	var total uint64
	for _, document := range documents {
		total = saturatingAdd64(total, 512)
		for _, field := range document.Fields {
			total = saturatingAdd64(total, 512)
			for _, value := range field.Values {
				total = saturatingAdd64(total, 128)
				for _, token := range value.Tokens {
					total = saturatingAdd64(total, uint64(len(token.Term))+512)
				}
			}
		}
	}
	return total
}

func materializationDocumentError(err error) error {
	if errors.Is(err, lexicaldocument.ErrInvalidPlan) {
		return retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "materialize lexical document", "lexical document plan is incompatible", err)
	}
	return retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "materialize lexical document", "canonical source cannot be analyzed by the certified lexical plan", err)
}

func materializationTargetError(err error) error {
	switch {
	case errors.Is(err, lexicaltarget.ErrAdmission):
		return retrievalmodel.NewError(retrievalmodel.ReasonCoverageMemoryLimitExceeded, "build query-local lexical segment", "query-local lexical analysis exceeded native segment admission", err)
	case errors.Is(err, lexicaltarget.ErrIncompatible):
		return retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "build query-local lexical segment", "query-local lexical segment binding is incompatible", err)
	case errors.Is(err, lexicaltarget.ErrCorrupt):
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "build query-local lexical segment", "query-local lexical analysis produced corrupt state", err)
	default:
		return err
	}
}

func saturatingAdd64(left, right uint64) uint64 {
	if right > math.MaxUint64-left {
		return math.MaxUint64
	}
	return left + right
}

func saturatingMultiply64(value, multiplier uint64) uint64 {
	if value != 0 && multiplier > math.MaxUint64/value {
		return math.MaxUint64
	}
	return value * multiplier
}

var _ Source = (*MaterializingSource)(nil)
