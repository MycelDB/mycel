package service

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	embeddingstorage "github.com/myceldb/mycel/internal/embedding/storage"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// EmbeddingPopulationSelector identifies the immutable vector contract and
// published definition versions eligible for one retrieval population.
type EmbeddingPopulationSelector struct {
	DefinitionVersionIDs       []string
	EmbeddingTypeID            string
	EmbeddingTypeFingerprint   string
	Partitioning               indexmodel.PartitionDefinition
	EligibleEntities           []derivedmodel.DataRef
	RestrictToEligibleEntities bool
	AllowStale                 bool
}

// IndexEmbeddingReference binds one authoritative embedding identity to its
// owning graph entity without exposing vector bytes or physical locations.
type IndexEmbeddingReference struct {
	EmbeddingID         embeddingmodel.EmbeddingID
	SetID               embeddingmodel.SetID
	DefinitionVersionID string
	Entity              derivedmodel.DataRef
	PartitionKey        string
	Freshness           derivedmodel.Freshness
}

// CaptureEmbeddingPopulation enumerates published, revision-visible and
// currently security-visible embedding identities for exact retrieval. Raw
// vectors are not read or copied.
func (m *Module) CaptureEmbeddingPopulation(ctx context.Context, spaceID, domainID string, selector EmbeddingPopulationSelector, revision uint64) ([]IndexEmbeddingReference, uint64, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, 0, err
	}
	store, err := m.embeddingStore(ctx, spaceID, domainID)
	if err != nil {
		return nil, 0, 0, err
	}
	current := store.Revision()
	if revision == 0 {
		revision = current
	}
	if revision > current {
		return nil, current, store.SecurityRevision(), graphstorage.ErrNotFound
	}
	definitionIDs := make(map[string]struct{}, len(selector.DefinitionVersionIDs))
	for _, id := range selector.DefinitionVersionIDs {
		id = strings.TrimSpace(id)
		if id != "" {
			definitionIDs[id] = struct{}{}
		}
	}
	if len(definitionIDs) == 0 {
		return nil, current, store.SecurityRevision(), errors.New("embedding population: definition version membership is required")
	}
	selector.EmbeddingTypeID = strings.TrimSpace(selector.EmbeddingTypeID)
	selector.EmbeddingTypeFingerprint = strings.TrimSpace(selector.EmbeddingTypeFingerprint)
	if selector.EmbeddingTypeID == "" || selector.EmbeddingTypeFingerprint == "" {
		return nil, current, store.SecurityRevision(), errors.New("embedding population: vector contract is required")
	}
	if selector.Partitioning.Mode == "" {
		selector.Partitioning = indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle, MissingValuePolicy: indexmodel.MissingPartitionValueReject}
	}

	eligible := make(map[string]struct{}, len(selector.EligibleEntities))
	for _, ref := range selector.EligibleEntities {
		ref = ref.Normalize()
		if ref.Kind == "" {
			ref.Kind = derivedmodel.DataKindEntity
		}
		if err := ref.Validate(); err != nil || ref.Kind != derivedmodel.DataKindEntity {
			return nil, current, store.SecurityRevision(), errors.New("embedding population: eligible entity reference is invalid")
		}
		eligible[ref.Key()] = struct{}{}
	}

	schema, _, err := store.GetDomainSchemaAt(ctx, revision)
	schemaAvailable := true
	if err != nil {
		notFound := errors.Is(err, schemamodel.ErrNotFound) || errors.Is(err, graphstorage.ErrNotFound) || status.Code(err) == codes.NotFound
		if notFound && m.schemaValidator != nil {
			parsedDomain, parseErr := uuid.Parse(domainID)
			if parseErr == nil {
				schema, err = m.schemaValidator.GetDomainSchema(ctx, graphmodel.DomainID(parsedDomain))
			}
		}
		notFound = errors.Is(err, schemamodel.ErrNotFound) || errors.Is(err, graphstorage.ErrNotFound) || status.Code(err) == codes.NotFound
		if err != nil && selector.Partitioning.Mode == indexmodel.PartitionModeSingle && notFound {
			schemaAvailable = false
		} else if err != nil {
			return nil, current, store.SecurityRevision(), fmt.Errorf("embedding population schema lookup mode=%q: %w", selector.Partitioning.Mode, err)
		}
	}
	if schemaAvailable {
		for id := range definitionIDs {
			version, ok := schema.Catalog.EmbeddingDefinitionVersions[definitionmodel.VersionID(id)]
			if !ok || version.SpaceID != spaceID || version.DomainID != domainID {
				return nil, current, store.SecurityRevision(), errors.New("embedding population: definition version is unavailable at the requested revision")
			}
			if version.EmbeddingTypeID != selector.EmbeddingTypeID || !strings.EqualFold(version.EmbeddingTypeFingerprint, selector.EmbeddingTypeFingerprint) {
				return nil, current, store.SecurityRevision(), errors.New("embedding population: definition version vector contract is incompatible")
			}
			if (version.Lifecycle != catalogmodel.LifecycleActive && version.Lifecycle != catalogmodel.LifecycleDeprecated) || version.Readiness != catalogmodel.ReadinessReady {
				return nil, current, store.SecurityRevision(), errors.New("embedding population: definition version is not retained and ready")
			}
		}
	}
	var field schemamodel.FieldSpec
	if selector.Partitioning.Mode == indexmodel.PartitionModeField {
		var partitionFieldFound bool
		field, partitionFieldFound = findIndexPartitionField(schema, selector.Partitioning.FieldID)
		if !partitionFieldFound {
			return nil, current, store.SecurityRevision(), errors.New("embedding population: configured partition field is unavailable at the requested revision")
		}
	}

	sets, err := store.ListEmbeddingSetsAt(ctx, revision)
	if err != nil {
		return nil, current, store.SecurityRevision(), err
	}
	out := make([]IndexEmbeddingReference, 0)
	seen := map[embeddingmodel.EmbeddingID]struct{}{}
	for _, set := range sets {
		if set.State != embeddingmodel.SetStatePublished {
			continue
		}
		if _, ok := definitionIDs[string(set.DefinitionVersionID)]; !ok {
			continue
		}
		if string(set.EmbeddingTypeID) != selector.EmbeddingTypeID || !strings.EqualFold(set.EmbeddingTypeFingerprint, selector.EmbeddingTypeFingerprint) {
			continue
		}
		entity := derivedmodel.DataRef{EntityKind: set.Owner.EntityKind, EntityID: set.Owner.EntityID, Kind: derivedmodel.DataKindEntity}.Normalize()
		if selector.RestrictToEligibleEntities {
			if _, ok := eligible[entity.Key()]; !ok {
				continue
			}
		}
		visible, err := m.EmbeddingSetSecurityVisible(ctx, spaceID, domainID, set)
		if err != nil {
			return nil, current, store.SecurityRevision(), err
		}
		if !visible {
			continue
		}
		freshness, err := embeddingSetFreshnessAt(ctx, store, set, revision)
		if err != nil {
			return nil, current, store.SecurityRevision(), err
		}
		if freshness != derivedmodel.FreshnessCurrent && !selector.AllowStale {
			continue
		}
		partitionKey, err := indexPartitionKey(ctx, store, set, revision, selector.Partitioning, field)
		if errors.Is(err, errIndexOwnerUnavailable) {
			continue
		}
		if err != nil {
			return nil, current, store.SecurityRevision(), err
		}
		ids, err := store.ListEmbeddingInstanceIDsAt(ctx, set.ID, revision)
		if err != nil {
			return nil, current, store.SecurityRevision(), err
		}
		for _, id := range ids {
			if _, duplicate := seen[id]; duplicate {
				return nil, current, store.SecurityRevision(), errors.New("embedding population: duplicate embedding identity")
			}
			seen[id] = struct{}{}
			out = append(out, IndexEmbeddingReference{
				EmbeddingID:         id,
				SetID:               set.ID,
				DefinitionVersionID: string(set.DefinitionVersionID),
				Entity:              entity,
				PartitionKey:        partitionKey,
				Freshness:           freshness,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].EmbeddingID < out[j].EmbeddingID })
	return out, revision, store.SecurityRevision(), nil
}

func embeddingSetFreshnessAt(ctx context.Context, store *graphstorage.LocalStore, set embeddingmodel.Set, revision uint64) (derivedmodel.Freshness, error) {
	for _, source := range set.Sources {
		current, ok, err := store.DataRevisionAt(ctx, source.Ref, revision)
		if err != nil {
			return "", err
		}
		if !ok || source.Revision.Revision != current {
			return derivedmodel.FreshnessStale, nil
		}
	}
	return derivedmodel.FreshnessCurrent, nil
}

// NewEmbeddingReadHandleAt pins authoritative vectors at one retained domain
// snapshot without exposing replica-local mappings.
func (m *Module) NewEmbeddingReadHandleAt(ctx context.Context, spaceID, domainID string, revision uint64) (*embeddingstorage.ReadHandle, error) {
	store, err := m.embeddingStore(ctx, spaceID, domainID)
	if err != nil {
		return nil, err
	}
	return store.NewEmbeddingReadHandleAt(ctx, revision)
}

// IndexSecurityRevision returns the current non-historical security-overlay
// revision used to fence retrieval finalization.
func (m *Module) IndexSecurityRevision(ctx context.Context, spaceID, domainID string) (uint64, error) {
	store, err := m.embeddingStore(ctx, spaceID, domainID)
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return store.SecurityRevision(), nil
}

// IndexEntitySecurityVisible applies the current security-invalidation and
// erasure overlay independently of ordinary historical visibility.
func (m *Module) IndexEntitySecurityVisible(ctx context.Context, spaceID, domainID string, entity derivedmodel.DataRef) (bool, error) {
	store, err := m.embeddingStore(ctx, spaceID, domainID)
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	entity = entity.Normalize()
	if entity.Kind == "" {
		entity.Kind = derivedmodel.DataKindEntity
	}
	denied, err := store.EntitySecurityDenied(entity)
	return !denied, err
}
