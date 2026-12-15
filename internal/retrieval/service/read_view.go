package service

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	indexhnsw "github.com/myceldb/mycel/internal/index/hnsw"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	indexstorage "github.com/myceldb/mycel/internal/index/storage"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalsecurity "github.com/myceldb/mycel/internal/retrieval/security"
)

const (
	estimatedCandidateWorkingBytes    = uint64(96)
	maximumReadViewWorkingMemoryBytes = uint64(512 << 20)
)

type ExecuteRequest struct {
	Scope                indexservice.Scope
	PrincipalID          string
	AuthSessionID        string
	DataRevision         uint64
	IndexID              indexmodel.IndexID
	IndexVersionID       indexmodel.IndexVersionID
	DefinitionVersionIDs []string
	EmbeddingTypeID      string
	EligibleEntities     []retrievalmodel.EntityRef
	QueryVectorFloat32LE []byte
	Limit                uint32
	MinimumScore         *float64
	Policy               retrievalmodel.RetrievalPolicy
	DisableFullFallback  bool
	ExecutionBudget      *retrievalmodel.ExecutionBudget
}

type vectorANNSegment struct {
	reader         *indexhnsw.Reader
	generationID   indexmodel.IndexGenerationID
	segmentOrdinal uint32
	vectorCount    uint64
}

type VectorReadView struct {
	Scope               indexservice.Scope
	DataRevision        uint64
	Index               indexmodel.Index
	Version             indexmodel.Version
	EmbeddingType       catalogmodel.EmbeddingType
	Security            retrievalmodel.SecurityBinding
	SecurityRevision    uint64
	References          map[string]retrievalmodel.EmbeddingReference
	TraversalReferences map[string]retrievalmodel.EmbeddingReference
	BaseCandidates      *retrievalmodel.SortedCandidateSet
	FlatBaseCandidates  *retrievalmodel.SortedCandidateSet
	PendingCandidates   *retrievalmodel.SortedCandidateSet
	CandidateFallback   map[string]retrievalmodel.Fallback
	CandidateGeneration map[string]indexmodel.IndexGenerationID
	VectorHandle        VectorReadHandle
	GenerationHandles   []*indexstorage.Handle
	annSegments         []vectorANNSegment
	Evidence            retrievalmodel.ReadEvidence
	Statistics          retrievalmodel.ExecutionStatistics
}

func (v *VectorReadView) Close() error {
	if v == nil {
		return nil
	}
	var errs []error
	if v.VectorHandle != nil {
		errs = append(errs, v.VectorHandle.Close())
		v.VectorHandle = nil
	}
	for _, handle := range v.GenerationHandles {
		if handle != nil {
			errs = append(errs, handle.Close())
		}
	}
	v.GenerationHandles = nil
	return errors.Join(errs...)
}

type resolvedPopulation struct {
	index    indexmodel.Index
	version  indexmodel.Version
	typeItem catalogmodel.EmbeddingType
	selector graphservice.EmbeddingPopulationSelector
	expected *retrievalmodel.SecurityBinding
	direct   bool
}

type baseSnapshot struct {
	handles        []*indexstorage.Handle
	ids            map[string]indexmodel.IndexGenerationID
	flatIDs        map[string]indexmodel.IndexGenerationID
	evidence       []retrievalmodel.PathEvidence
	annSegments    []vectorANNSegment
	searchable     uint64
	annUnavailable bool
}

// CaptureSecurityBinding resolves the authoritative snapshot and logical
// population contract without opening physical generations, reading vector
// bytes, consuming retrieval budgets, or invoking inference.
func (m *Module) CaptureSecurityBinding(ctx context.Context, request ExecuteRequest) (uint64, retrievalmodel.SecurityBinding, error) {
	request.Scope.SpaceID = strings.TrimSpace(request.Scope.SpaceID)
	request.Scope.DomainID = strings.TrimSpace(request.Scope.DomainID)
	request.PrincipalID = strings.TrimSpace(request.PrincipalID)
	if request.Scope.SpaceID == "" || request.Scope.DomainID == "" || request.PrincipalID == "" || strings.TrimSpace(request.EmbeddingTypeID) == "" {
		return 0, retrievalmodel.SecurityBinding{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "capture retrieval security", "space, domain, principal, and embedding type are required", nil)
	}
	revision := request.DataRevision
	var err error
	if revision == 0 {
		revision, err = m.population.CurrentRevision(ctx, request.Scope)
		if err != nil {
			return 0, retrievalmodel.SecurityBinding{}, err
		}
	}
	population, err := m.resolvePopulation(ctx, request, revision)
	if err != nil {
		return 0, retrievalmodel.SecurityBinding{}, err
	}
	binding, err := m.security.Capture(ctx, retrievalsecurity.CaptureRequest{
		Scope:       retrievalsecurity.Scope{SpaceID: request.Scope.SpaceID, DomainID: request.Scope.DomainID},
		PrincipalID: request.PrincipalID, AuthSessionID: request.AuthSessionID, Expected: population.expected,
	})
	if err != nil {
		return 0, retrievalmodel.SecurityBinding{}, err
	}
	return revision, binding, nil
}

func (m *Module) OpenVectorReadView(ctx context.Context, request ExecuteRequest) (*VectorReadView, error) {
	policy, coverageBudget, err := request.Policy.Resolve(m.coverageCeiling)
	if err != nil {
		return nil, err
	}
	effectiveCoverageBudget := coverageBudget
	policy.CoverageBudget = &effectiveCoverageBudget
	requestedPolicy := policy
	executionAccuracy := policy.Accuracy
	request.Policy = policy
	if err := validateExecuteRequest(request); err != nil {
		return nil, err
	}
	revision := request.DataRevision
	if revision == 0 {
		revision, err = m.population.CurrentRevision(ctx, request.Scope)
		if err != nil {
			return nil, err
		}
	}
	population, err := m.resolvePopulation(ctx, request, revision)
	if err != nil {
		return nil, err
	}

	securityBinding, err := m.security.Capture(ctx, retrievalsecurity.CaptureRequest{
		Scope:         retrievalsecurity.Scope{SpaceID: request.Scope.SpaceID, DomainID: request.Scope.DomainID},
		PrincipalID:   request.PrincipalID,
		AuthSessionID: request.AuthSessionID,
		Expected:      population.expected,
	})
	if err != nil {
		return nil, err
	}
	if population.direct {
		if policy.Accuracy == retrievalmodel.AccuracyApproximate {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonRetrievalAccuracyUnsupported, "open vector read view", "APPROXIMATE requires a compatible HNSW generation", nil)
		}
		if policy.Accuracy == retrievalmodel.AccuracyAuto {
			executionAccuracy = retrievalmodel.AccuracyExact
		}
		switch policy.Coverage {
		case retrievalmodel.CoverageIndexOnly:
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonIndexCoverageUnavailable, "open vector read view", "INDEX_ONLY requires a compatible secure index generation", nil)
		case retrievalmodel.CoverageWaitForIndex:
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "wait for vector index", "no compatible index was selected", nil)
		}
	}

	eligibleEntities := normalizeEntities(request.EligibleEntities)
	if securityBinding.Class != indexmodel.SecurityPopulationHomogeneous {
		if policy.Accuracy == retrievalmodel.AccuracyApproximate {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonSecurityPopulationUnsupported, "open vector read view", "APPROXIMATE requires one homogeneous security population", nil)
		}
		executionAccuracy = retrievalmodel.AccuracyExact
		eligibleEntities, err = m.security.AuthorizeEntities(ctx, securityBinding, retrievalsecurity.EntityAuthorizationRequest{
			Revision: revision, EligibleEntities: eligibleEntities, MaximumEntities: coverageBudget.MaximumFullFallbackPopulation,
		})
		if err != nil {
			return nil, err
		}
		if policy.PartialResults == retrievalmodel.PartialResultsAllow {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonSecurityPopulationUnsupported, "open vector read view", "mixed-security exact fallback does not permit partial results", nil)
		}
	}
	population.selector.EligibleEntities = entityDataRefs(eligibleEntities)
	annTraversalPopulation := !population.direct && securityBinding.Class == indexmodel.SecurityPopulationHomogeneous && policy.Accuracy != retrievalmodel.AccuracyExact
	population.selector.RestrictToEligibleEntities = (len(request.EligibleEntities) != 0 || securityBinding.Class != indexmodel.SecurityPopulationHomogeneous) && !annTraversalPopulation
	// Capture both current and stale published representations so MISSING
	// evidence remains distinct from freshness-policy exclusion.
	population.selector.AllowStale = true
	references, servedRevision, securityRevision, err := m.population.CapturePopulation(ctx, request.Scope, population.selector, revision)
	if err != nil {
		return nil, err
	}
	if servedRevision != revision {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonIndexCoverageUnavailable, "open vector read view", "population source served a different data revision", nil)
	}
	currentSecurityRevision, err := m.population.SecurityRevision(ctx, request.Scope)
	if err != nil {
		return nil, err
	}
	if currentSecurityRevision != securityRevision {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "open vector read view", "security invalidation changed while acquiring the read view", nil)
	}

	referenceMap := make(map[string]retrievalmodel.EmbeddingReference, len(references))
	traversalReferences := make(map[string]retrievalmodel.EmbeddingReference, len(references))
	eligibleIDs := make(map[string]struct{}, len(references))
	representedEntities := make(map[string]struct{})
	requestedEntityKeys := make(map[string]struct{}, len(eligibleEntities))
	for _, entity := range eligibleEntities {
		requestedEntityKeys[entity.Key()] = struct{}{}
	}
	for _, reference := range references {
		representedEntities[reference.Entity.Key()] = struct{}{}
		freshness := reference.Freshness
		if freshness == "" {
			freshness = derivedmodel.FreshnessCurrent
			reference.Freshness = freshness
		}
		if _, duplicate := traversalReferences[reference.EmbeddingID]; duplicate {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "open vector read view", "duplicate embedding identity in authoritative population", nil)
		}
		traversalReferences[reference.EmbeddingID] = reference
		if len(request.EligibleEntities) != 0 {
			if _, allowed := requestedEntityKeys[reference.Entity.Key()]; !allowed {
				continue
			}
		}
		if policy.Freshness == retrievalmodel.FreshnessCurrentOnly && freshness != derivedmodel.FreshnessCurrent {
			continue
		}
		referenceMap[reference.EmbeddingID] = reference
		eligibleIDs[reference.EmbeddingID] = struct{}{}
	}
	missing := uint64(0)
	for _, entity := range eligibleEntities {
		if _, ok := representedEntities[entity.Key()]; !ok {
			missing++
		}
	}

	binding := retrievalmodel.CandidateBinding{DataRevision: revision, IdentityDomain: retrievalmodel.IdentityDomainEmbedding, Security: securityBinding}
	expectedPartitions := populationPartitions(references)
	base := baseSnapshot{ids: map[string]indexmodel.IndexGenerationID{}}
	if !population.direct {
		base, err = m.openBase(ctx, population, expectedPartitions)
		if err != nil {
			return nil, err
		}
	}
	closeBaseOnError := true
	defer func() {
		if closeBaseOnError {
			for _, handle := range base.handles {
				_ = handle.Close()
			}
		}
	}()

	if policy.Coverage == retrievalmodel.CoverageWaitForIndex {
		base, err = m.waitForCompleteBase(ctx, population, expectedPartitions, eligibleIDs, base, coverageBudget.MaximumWait, policy.Accuracy == retrievalmodel.AccuracyApproximate)
		if err != nil {
			return nil, err
		}
	}
	if securityBinding.Class == indexmodel.SecurityPopulationHomogeneous && !population.direct {
		switch policy.Accuracy {
		case retrievalmodel.AccuracyAuto:
			if len(base.annSegments) != 0 {
				executionAccuracy = retrievalmodel.AccuracyApproximate
			} else {
				executionAccuracy = retrievalmodel.AccuracyExact
			}
		case retrievalmodel.AccuracyApproximate:
			if len(eligibleIDs) == 0 {
				executionAccuracy = retrievalmodel.AccuracyExact
			} else if (policy.Coverage == retrievalmodel.CoverageIndexOnly || policy.Coverage == retrievalmodel.CoverageWaitForIndex) && base.annUnavailable {
				return nil, retrievalmodel.NewError(retrievalmodel.ReasonRetrievalAccuracyUnsupported, "open vector read view", "compatible HNSW generations are unavailable for every non-empty partition", nil)
			} else if len(base.annSegments) == 0 {
				executionAccuracy = retrievalmodel.AccuracyExact
			}
		}
	}

	baseIDs := intersectIDs(base.ids, eligibleIDs)
	flatBaseIDs := intersectIDs(base.flatIDs, eligibleIDs)
	pendingIDs := differenceIDs(eligibleIDs, base.ids)
	uncoveredCount := uint64(len(pendingIDs))
	fallbackByID := make(map[string]retrievalmodel.Fallback, len(eligibleIDs))
	generationByID := make(map[string]indexmodel.IndexGenerationID, len(baseIDs))
	partial := false
	fallback := retrievalmodel.FallbackNone

	switch policy.Coverage {
	case retrievalmodel.CoverageIndexOnly:
		pendingIDs = nil
	case retrievalmodel.CoverageWaitForIndex:
		pendingIDs = nil
	case retrievalmodel.CoverageSnapshotComplete:
		if len(pendingIDs) != 0 {
			fallback, err = selectSnapshotFallback(population.direct, securityBinding.Class, base.searchable, revision, uint64(len(pendingIDs)), uint64(len(eligibleIDs)), uint64(population.typeItem.Dimensions)*4, coverageBudget, request.DisableFullFallback)
			if err != nil {
				if policy.PartialResults == retrievalmodel.PartialResultsAllow && securityBinding.Class == indexmodel.SecurityPopulationHomogeneous {
					partial = true
					pendingIDs = nil
					fallback = retrievalmodel.FallbackNone
				} else {
					return nil, err
				}
			}
			if fallback == retrievalmodel.FallbackFullExactScan || fallback == retrievalmodel.FallbackAuthorizedExactScan {
				baseIDs = nil
				flatBaseIDs = nil
				pendingIDs = sortedIDKeys(eligibleIDs)
				executionAccuracy = retrievalmodel.AccuracyExact
				base.annSegments = nil
				for _, handle := range base.handles {
					_ = handle.Close()
				}
				base.handles = nil
				base.evidence = nil
			}
		}
	}
	for _, id := range baseIDs {
		fallbackByID[id] = retrievalmodel.FallbackNone
		generationByID[id] = base.ids[id]
	}
	for _, id := range pendingIDs {
		fallbackByID[id] = fallback
	}
	retainedEntries := uint64(len(base.ids)) + uint64(len(traversalReferences))
	workingEntries := retainedEntries
	if executionAccuracy == retrievalmodel.AccuracyApproximate {
		annEntries := m.executionBudget.MaximumCandidatesExamined + uint64(maximumConcurrentANNSegmentSearches*maximumANNSearchEffort*2)
		if annEntries > ^uint64(0)-workingEntries {
			workingEntries = ^uint64(0)
		} else {
			workingEntries += annEntries
		}
	}
	if exceedsProduct(workingEntries, estimatedCandidateWorkingBytes, maximumReadViewWorkingMemoryBytes) {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonQueryResourceLimitExceeded, "open vector read view", "retained index, security population, and ANN execution state exceeds the execution memory ceiling", nil)
	}
	baseCandidates, err := retrievalmodel.NewCandidateSet(binding, candidateIDs(baseIDs))
	if err != nil {
		return nil, err
	}
	flatBaseCandidates, err := retrievalmodel.NewCandidateSet(binding, candidateIDs(flatBaseIDs))
	if err != nil {
		return nil, err
	}
	pendingCandidates, err := retrievalmodel.NewCandidateSet(binding, candidateIDs(pendingIDs))
	if err != nil {
		return nil, err
	}
	vectorHandle, err := m.population.OpenVectorReadHandle(ctx, request.Scope, revision)
	if err != nil {
		return nil, err
	}

	paths := append([]retrievalmodel.PathEvidence(nil), base.evidence...)
	for index := range paths {
		paths[index].MissingDerivedData = missing
		if policy.Coverage == retrievalmodel.CoverageIndexOnly {
			paths[index].OutstandingWork = uncoveredCount
		}
	}
	if partial {
		for index := range paths {
			paths[index].Partial = true
			paths[index].OutstandingWork = uncoveredCount
		}
		paths = append(paths, retrievalmodel.PathEvidence{
			PathID: "vector-uncovered", IndexID: population.index.ID, IndexVersionID: population.version.ID,
			Fallback: retrievalmodel.FallbackNone, MissingDerivedData: missing, OutstandingWork: uncoveredCount, Partial: true, Truncated: true,
		})
	}
	if len(pendingIDs) != 0 {
		paths = append(paths, retrievalmodel.PathEvidence{
			PathID: "vector-authoritative-fallback", IndexID: population.index.ID, IndexVersionID: population.version.ID,
			Fallback: fallback, MissingDerivedData: missing, OutstandingWork: uint64(len(pendingIDs)), Partial: partial,
		})
	} else if len(paths) == 0 {
		paths = append(paths, retrievalmodel.PathEvidence{PathID: "vector-index-view", IndexID: population.index.ID, IndexVersionID: population.version.ID, Fallback: retrievalmodel.FallbackNone, MissingDerivedData: missing, OutstandingWork: uncoveredCount, Partial: partial})
	}
	achieved := policy
	achieved.Accuracy = executionAccuracy
	if partial {
		achieved.Coverage = retrievalmodel.CoverageIndexOnly
	}
	view := &VectorReadView{
		Scope: request.Scope, DataRevision: revision, Index: population.index, Version: population.version, EmbeddingType: population.typeItem,
		Security: securityBinding, SecurityRevision: securityRevision, References: referenceMap, TraversalReferences: traversalReferences,
		BaseCandidates: baseCandidates, FlatBaseCandidates: flatBaseCandidates, PendingCandidates: pendingCandidates, CandidateFallback: fallbackByID, CandidateGeneration: generationByID,
		VectorHandle: vectorHandle, GenerationHandles: base.handles, annSegments: base.annSegments,
		Evidence: retrievalmodel.ReadEvidence{
			RequestedRevision: request.DataRevision, ServedRevision: revision, VisibleRevision: revision,
			AuthorizationRevision: securityBinding.AuthorizationRevision, SecurityPopulationID: securityBinding.SecurityPopulationID,
			SecurityPopulationVersionID: securityBinding.SecurityPopulationVersionID, RequestedPolicy: requestedPolicy, AchievedPolicy: achieved,
			AccessPaths: paths, MissingDerivedData: missing, Partial: partial, Truncated: partial,
		},
		Statistics: retrievalmodel.ExecutionStatistics{
			PendingRevisionsProcessed: pendingRevisionSpan(base.searchable, revision, len(pendingIDs) != 0),
			RetainedMemoryBytes:       retainedEntries * estimatedCandidateWorkingBytes,
		},
	}
	closeBaseOnError = false
	return view, nil
}

func entityDataRefs(values []retrievalmodel.EntityRef) []derivedmodel.DataRef {
	out := make([]derivedmodel.DataRef, 0, len(values))
	for _, value := range values {
		out = append(out, value.DataRef())
	}
	return out
}

func (m *Module) resolvePopulation(ctx context.Context, request ExecuteRequest, revision uint64) (resolvedPopulation, error) {
	requestedTypeID := catalogmodel.EmbeddingTypeID(strings.TrimSpace(request.EmbeddingTypeID))
	typeItem, err := m.types.GetEmbeddingType(ctx, requestedTypeID)
	if err != nil {
		return resolvedPopulation{}, err
	}
	if typeItem.ID != requestedTypeID || typeItem.SpaceID != request.Scope.SpaceID || strings.TrimSpace(typeItem.StructuralFingerprint) == "" || (typeItem.Lifecycle != catalogmodel.LifecycleActive && typeItem.Lifecycle != catalogmodel.LifecycleDeprecated) {
		return resolvedPopulation{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "resolve vector population", "embedding type is unavailable or incompatible in the selected scope", nil)
	}
	if request.IndexID == "" {
		if len(request.DefinitionVersionIDs) == 0 {
			return resolvedPopulation{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "resolve vector population", "an index or embedding definition membership is required", nil)
		}
		return resolvedPopulation{
			typeItem: typeItem,
			selector: graphservice.EmbeddingPopulationSelector{
				DefinitionVersionIDs: uniqueStrings(request.DefinitionVersionIDs), EmbeddingTypeID: string(typeItem.ID),
				EmbeddingTypeFingerprint: typeItem.StructuralFingerprint,
				Partitioning:             indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle, MissingValuePolicy: indexmodel.MissingPartitionValueReject},
			},
			direct: true,
		}, nil
	}
	index, _, err := m.catalog.GetIndex(ctx, request.Scope, request.IndexID, revision)
	if err != nil {
		return resolvedPopulation{}, normalizeSnapshotError("resolve index", err)
	}
	versionID := request.IndexVersionID
	if versionID == "" {
		versionID = index.ActiveVersionID
	}
	if versionID == "" || versionID != index.ActiveVersionID {
		return resolvedPopulation{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "resolve vector population", "selected index version is not active at the data snapshot", nil)
	}
	version, _, err := m.catalog.GetVersion(ctx, request.Scope, versionID, revision)
	if err != nil {
		return resolvedPopulation{}, normalizeSnapshotError("resolve index version", err)
	}
	if version.IndexID != index.ID || version.Lifecycle != indexmodel.VersionLifecycleActive || version.Kind != indexmodel.KindVector {
		return resolvedPopulation{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "resolve vector population", "selected index version is not an active vector version", nil)
	}
	if version.VectorConfiguration.EmbeddingTypeID != string(typeItem.ID) || !strings.EqualFold(version.VectorConfiguration.EmbeddingTypeFingerprint, typeItem.StructuralFingerprint) {
		return resolvedPopulation{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "resolve vector population", "index vector contract does not match the query embedding type", nil)
	}
	populationVersion, _, err := m.catalog.GetSecurityPopulationVersion(ctx, request.Scope, version.SecurityPopulation.SecurityPopulationVersionID, revision)
	if err != nil {
		return resolvedPopulation{}, normalizeSnapshotError("resolve security population", err)
	}
	if populationVersion.ID != version.SecurityPopulation.SecurityPopulationVersionID ||
		populationVersion.SecurityPopulationID != version.SecurityPopulation.SecurityPopulationID ||
		populationVersion.MembershipPolicyFingerprint != version.SecurityPopulation.MembershipPolicyFingerprint {
		return resolvedPopulation{}, retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "resolve security population", "index security-population binding is inconsistent", nil)
	}
	definitions := version.Membership.EmbeddingDefinitionVersionIDs
	if len(request.DefinitionVersionIDs) != 0 {
		definitions, err = intersectStrings(definitions, request.DefinitionVersionIDs)
		if err != nil {
			return resolvedPopulation{}, err
		}
	}
	expected := retrievalmodel.SecurityBinding{
		PrincipalID: request.PrincipalID, AuthorizationRevision: "pending",
		SecurityPopulationID:        version.SecurityPopulation.SecurityPopulationID,
		SecurityPopulationVersionID: version.SecurityPopulation.SecurityPopulationVersionID,
		MembershipPolicyFingerprint: version.SecurityPopulation.MembershipPolicyFingerprint,
		Class:                       populationVersion.Class,
	}
	return resolvedPopulation{
		index: index, version: version, typeItem: typeItem, expected: &expected,
		selector: graphservice.EmbeddingPopulationSelector{
			DefinitionVersionIDs: definitions, EmbeddingTypeID: version.VectorConfiguration.EmbeddingTypeID,
			EmbeddingTypeFingerprint: version.VectorConfiguration.EmbeddingTypeFingerprint, Partitioning: version.Partitioning,
		},
	}, nil
}

func (m *Module) openBase(ctx context.Context, population resolvedPopulation, expectedPartitionKeys []string) (baseSnapshot, error) {
	manifests, err := m.generations.ActiveManifests(ctx)
	if err != nil {
		return baseSnapshot{}, m.generationOpenError(ctx, "active generation metadata is unavailable", err)
	}
	selected := make([]indexstorage.Manifest, 0)
	selectedPartitions := make(map[indexmodel.IndexPartitionID]struct{})
	selectedAlgorithms := make(map[indexmodel.IndexPartitionID]indexmodel.Algorithm)
	for _, manifest := range manifests {
		header := manifest.Header
		if header.IndexVersionID != population.version.ID {
			continue
		}
		if header.EmbeddingTypeID != population.version.VectorConfiguration.EmbeddingTypeID ||
			!strings.EqualFold(header.EmbeddingTypeFingerprint, population.version.VectorConfiguration.EmbeddingTypeFingerprint) ||
			header.ConfigurationFingerprint != population.version.StructuralFingerprint ||
			header.SecurityPopulation != population.version.SecurityPopulation {
			return baseSnapshot{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "open vector index base", "active generation contract does not match the logical version", nil)
		}
		if !algorithmPermitted(population.version.VectorConfiguration.PermittedAlgorithms, header.Algorithm) {
			return baseSnapshot{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "open vector index base", "active generation algorithm is not permitted by the logical version", nil)
		}
		selected = append(selected, manifest)
		selectedPartitions[header.PartitionID] = struct{}{}
		selectedAlgorithms[header.PartitionID] = header.Algorithm
	}
	for _, partitionKey := range expectedPartitionKeys {
		partitionID := indexmodel.StablePartitionID(population.version.ID, partitionKey)
		if _, ok := selectedPartitions[partitionID]; ok {
			continue
		}
		handle, openErr := m.generations.OpenActive(ctx, population.version.ID, partitionID)
		if errors.Is(openErr, indexstorage.ErrGenerationNotFound) {
			continue
		}
		if openErr != nil {
			return baseSnapshot{}, m.generationOpenError(ctx, "required active partition is unavailable", openErr)
		}
		selected = append(selected, handle.Manifest())
		selectedPartitions[partitionID] = struct{}{}
		selectedAlgorithms[partitionID] = handle.Manifest().Header.Algorithm
		_ = handle.Close()
	}
	sort.Slice(selected, func(i, j int) bool { return selected[i].Header.PartitionID < selected[j].Header.PartitionID })
	base := baseSnapshot{ids: map[string]indexmodel.IndexGenerationID{}, flatIDs: map[string]indexmodel.IndexGenerationID{}}
	for _, partitionKey := range expectedPartitionKeys {
		partitionID := indexmodel.StablePartitionID(population.version.ID, partitionKey)
		if selectedAlgorithms[partitionID] != indexmodel.AlgorithmHNSW {
			base.annUnavailable = true
		}
	}
	closeOnError := true
	defer func() {
		if closeOnError {
			for _, handle := range base.handles {
				_ = handle.Close()
			}
		}
	}()
	for index, manifest := range selected {
		handle, err := m.generations.OpenActive(ctx, population.version.ID, manifest.Header.PartitionID)
		if err != nil {
			return baseSnapshot{}, m.generationOpenError(ctx, "active generation could not be pinned", err)
		}
		if handle.Manifest().Header.GenerationID != manifest.Header.GenerationID {
			_ = handle.Close()
			return baseSnapshot{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexGenerationLost, "open vector index base", "active generation changed while acquiring the read view", nil)
		}
		base.handles = append(base.handles, handle)
		if manifest.Header.Algorithm == indexmodel.AlgorithmHNSW {
			readers := handle.HNSWReaders()
			if len(readers) == 0 || len(manifest.Segments) != 0 && len(readers) != len(manifest.Segments) {
				return baseSnapshot{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexGenerationLost, "open vector index base", "active HNSW generation readers are unavailable", nil)
			}
			for readerIndex, reader := range readers {
				header := reader.Header()
				expectedSegmentCount := uint32(len(readers))
				if header.Version == indexhnsw.LegacyFormatVersion {
					expectedSegmentCount = 0
				}
				if header.GenerationID != manifest.Header.GenerationID || header.SegmentOrdinal != uint32(readerIndex) || header.SegmentCount != expectedSegmentCount {
					return baseSnapshot{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexGenerationLost, "open vector index base", "active HNSW segment binding is inconsistent", nil)
				}
				base.annSegments = append(base.annSegments, vectorANNSegment{
					reader: reader, generationID: manifest.Header.GenerationID, segmentOrdinal: header.SegmentOrdinal, vectorCount: reader.Count(),
				})
			}
		}
		if index == 0 || manifest.Header.AppliedRevision < base.searchable {
			base.searchable = manifest.Header.AppliedRevision
		}
		base.evidence = append(base.evidence, retrievalmodel.PathEvidence{
			PathID: fmt.Sprintf("vector-%s-%d", strings.ToLower(string(manifest.Header.Algorithm)), index+1), IndexID: population.index.ID, IndexVersionID: population.version.ID,
			IndexGenerationID: manifest.Header.GenerationID, BaseRevision: manifest.Header.BuildRevision,
			SearchableRevision: manifest.Header.AppliedRevision, DurableRevision: manifest.Header.DurableRevision, Fallback: retrievalmodel.FallbackNone,
		})
		err = handle.Iterate(ctx, func(id string) error {
			if _, duplicate := base.ids[id]; duplicate {
				return retrievalmodel.NewError(retrievalmodel.ReasonIndexGenerationLost, "open vector index base", "embedding identity occurs in multiple active partitions", nil)
			}
			base.ids[id] = manifest.Header.GenerationID
			if manifest.Header.Algorithm == indexmodel.AlgorithmFlat {
				base.flatIDs[id] = manifest.Header.GenerationID
			}
			return nil
		})
		if err != nil {
			return baseSnapshot{}, err
		}
	}
	closeOnError = false
	return base, nil
}

func (m *Module) generationOpenError(ctx context.Context, message string, cause error) error {
	if errors.Is(cause, indexstorage.ErrCorruptArtifact) {
		cause = errors.Join(cause, m.generations.FenceCorruptActive(ctx))
	}
	return retrievalmodel.NewError(retrievalmodel.ReasonIndexGenerationLost, "open vector index base", message, cause)
}

func (m *Module) waitForCompleteBase(ctx context.Context, population resolvedPopulation, expectedPartitionKeys []string, eligible map[string]struct{}, base baseSnapshot, maximumWait time.Duration, requireANN bool) (baseSnapshot, error) {
	deadline := time.Now().Add(maximumWait)
	if contextDeadline, ok := ctx.Deadline(); ok && contextDeadline.Before(deadline) {
		deadline = contextDeadline
	}
	for {
		if containsAll(base.ids, eligible) && (!requireANN || !base.annUnavailable) {
			return base, nil
		}
		for _, handle := range base.handles {
			_ = handle.Close()
		}
		base.handles = nil
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return baseSnapshot{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexWaitTimeout, "wait for vector index", "compatible complete generation was not available before the wait deadline", nil)
		}
		delay := 25 * time.Millisecond
		if remaining < delay {
			delay = remaining
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return baseSnapshot{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexWaitTimeout, "wait for vector index", "request deadline expired before a compatible complete generation was available", ctx.Err())
			}
			return baseSnapshot{}, ctx.Err()
		case <-timer.C:
		}
		var err error
		base, err = m.openBase(ctx, population, expectedPartitionKeys)
		if err != nil {
			return baseSnapshot{}, err
		}
	}
}

func selectSnapshotFallback(direct bool, class indexmodel.SecurityPopulationClass, searchable, visible, pending, population, vectorBytes uint64, budget retrievalmodel.CoverageBudget, disableFull bool) (retrievalmodel.Fallback, error) {
	if class != indexmodel.SecurityPopulationHomogeneous {
		if population > budget.MaximumFullFallbackPopulation {
			return "", retrievalmodel.NewError(retrievalmodel.ReasonAuthorizedFallbackPopulationLimitExceeded, "select authorized vector fallback", "authorized exact fallback population exceeds its limit", nil)
		}
		if exceedsProduct(population, estimatedCandidateWorkingBytes, budget.MaximumWorkingMemoryBytes) {
			return "", retrievalmodel.NewError(retrievalmodel.ReasonAuthorizedFallbackMemoryLimitExceeded, "select authorized vector fallback", "authorized exact fallback working memory exceeds its limit", nil)
		}
		if exceedsProduct(population, vectorBytes, budget.MaximumAuthoritativeVectorBytes) {
			return "", retrievalmodel.NewError(retrievalmodel.ReasonAuthorizedFallbackLimitExceeded, "select authorized vector fallback", "authorized exact fallback vector bytes exceed their limit", nil)
		}
		return retrievalmodel.FallbackAuthorizedExactScan, nil
	}
	span := pendingRevisionSpan(searchable, visible, pending != 0)
	if !direct && span <= budget.MaximumPendingRevisionSpan && pending <= budget.MaximumPendingExactVectors &&
		!exceedsProduct(pending, vectorBytes, budget.MaximumAuthoritativeVectorBytes) &&
		!exceedsProduct(pending, estimatedCandidateWorkingBytes, budget.MaximumWorkingMemoryBytes) {
		return retrievalmodel.FallbackPendingExactScan, nil
	}
	if disableFull {
		switch {
		case pending > budget.MaximumPendingExactVectors:
			return "", retrievalmodel.NewError(retrievalmodel.ReasonPendingExactVectorLimitExceeded, "select pending vector scan", "pending exact vector count exceeds its limit", nil)
		case span > budget.MaximumPendingRevisionSpan:
			return "", retrievalmodel.NewError(retrievalmodel.ReasonPendingRevisionSpanLimitExceeded, "select pending vector scan", "pending revision span exceeds its limit", nil)
		case exceedsProduct(pending, vectorBytes, budget.MaximumAuthoritativeVectorBytes):
			return "", retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeVectorBytesLimitExceeded, "select pending vector scan", "pending authoritative vector bytes exceed their limit", nil)
		default:
			return "", retrievalmodel.NewError(retrievalmodel.ReasonCoverageMemoryLimitExceeded, "select pending vector scan", "pending vector working memory exceeds its limit", nil)
		}
	}
	if population > budget.MaximumFullFallbackPopulation {
		return "", retrievalmodel.NewError(retrievalmodel.ReasonVectorFullFallbackPopulationLimitExceeded, "select full vector fallback", "full exact fallback population exceeds its limit", nil)
	}
	if exceedsProduct(population, vectorBytes, budget.MaximumAuthoritativeVectorBytes) {
		return "", retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeVectorBytesLimitExceeded, "select full vector fallback", "full exact fallback vector bytes exceed their limit", nil)
	}
	if exceedsProduct(population, estimatedCandidateWorkingBytes, budget.MaximumWorkingMemoryBytes) {
		return "", retrievalmodel.NewError(retrievalmodel.ReasonVectorFullFallbackMemoryLimitExceeded, "select full vector fallback", "full exact fallback working memory exceeds its limit", nil)
	}
	return retrievalmodel.FallbackFullExactScan, nil
}

func validateExecuteRequest(request ExecuteRequest) error {
	request.Scope.SpaceID = strings.TrimSpace(request.Scope.SpaceID)
	request.Scope.DomainID = strings.TrimSpace(request.Scope.DomainID)
	if request.Scope.SpaceID == "" || request.Scope.DomainID == "" || strings.TrimSpace(request.PrincipalID) == "" {
		return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "validate retrieval request", "space, domain and principal are required", nil)
	}
	if strings.TrimSpace(request.EmbeddingTypeID) == "" || len(request.QueryVectorFloat32LE) == 0 {
		return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "validate retrieval request", "embedding type and typed query vector are required", nil)
	}
	if request.Limit == 0 {
		return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "validate retrieval request", "result limit must be positive", nil)
	}
	for _, entity := range request.EligibleEntities {
		if err := entity.Validate(); err != nil {
			return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "validate retrieval request", err.Error(), err)
		}
	}
	return nil
}

func normalizeEntities(values []retrievalmodel.EntityRef) []retrievalmodel.EntityRef {
	seen := map[string]retrievalmodel.EntityRef{}
	for _, value := range values {
		value = value.Normalize()
		seen[value.Key()] = value
	}
	out := make([]retrievalmodel.EntityRef, 0, len(seen))
	for _, value := range seen {
		out = append(out, value)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key() < out[j].Key() })
	return out
}

func uniqueStrings(values []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(values))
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

func intersectStrings(available, requested []string) ([]string, error) {
	allowed := make(map[string]struct{}, len(available))
	for _, value := range available {
		allowed[value] = struct{}{}
	}
	out := make([]string, 0)
	for _, value := range uniqueStrings(requested) {
		if _, ok := allowed[value]; !ok {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "resolve vector population", "requested embedding definition is outside the selected index membership", nil)
		}
		out = append(out, value)
	}
	if len(out) == 0 {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "resolve vector population", "embedding definition membership is empty", nil)
	}
	return out, nil
}

func algorithmPermitted(values []indexmodel.Algorithm, target indexmodel.Algorithm) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func populationPartitions(references []retrievalmodel.EmbeddingReference) []string {
	seen := map[string]struct{}{}
	for _, reference := range references {
		if reference.PartitionKey != "" {
			seen[reference.PartitionKey] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for key := range seen {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

func intersectIDs(base map[string]indexmodel.IndexGenerationID, eligible map[string]struct{}) []string {
	out := make([]string, 0)
	for id := range eligible {
		if _, ok := base[id]; ok {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

func differenceIDs(eligible map[string]struct{}, base map[string]indexmodel.IndexGenerationID) []string {
	out := make([]string, 0)
	for id := range eligible {
		if _, ok := base[id]; !ok {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

func sortedIDKeys(values map[string]struct{}) []string {
	out := make([]string, 0, len(values))
	for value := range values {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func candidateIDs(values []string) []retrievalmodel.CandidateID {
	out := make([]retrievalmodel.CandidateID, len(values))
	for index, value := range values {
		out[index] = retrievalmodel.CandidateID(value)
	}
	return out
}

func containsAll(base map[string]indexmodel.IndexGenerationID, eligible map[string]struct{}) bool {
	for id := range eligible {
		if _, ok := base[id]; !ok {
			return false
		}
	}
	return true
}

func pendingRevisionSpan(searchable, visible uint64, hasPending bool) uint64 {
	if !hasPending || searchable >= visible {
		return 0
	}
	return visible - searchable
}

func exceedsProduct(count, size, limit uint64) bool {
	if count == 0 || size == 0 {
		return false
	}
	return count > limit/size
}
