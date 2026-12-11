package service

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/google/uuid"
	graph "github.com/myceldb/mycel/internal/graph/model"
	schema "github.com/myceldb/mycel/internal/schema/model"
)

// DomainTransactionAuthority owns the complete schema/catalog aggregate inside
// the graph consistency-domain transaction log.
type DomainTransactionAuthority interface {
	EnsureLinearizableDomainSchemaRead(ctx context.Context, spaceID string) error
	ReadDomainSchemaTransaction(ctx context.Context, spaceID string, domainID graph.DomainID) (schema.DomainSchema, uint64, uint64, error)
	CommitDomainSchemaTransaction(ctx context.Context, spaceID string, value schema.DomainSchema, deleteSchema bool, expectedDomainRevision uint64, expectedCatalogRevision *uint64, commandID string) (uint64, error)
}

// DomainSpaceResolver resolves the owning space required to route a domain
// transaction to the correct graph partition.
type DomainSpaceResolver interface {
	GetDomain(ctx context.Context, domainID string) (graph.Domain, error)
}

func (m *SchemaManager) SetDomainTransactionAuthority(authority DomainTransactionAuthority) {
	m.domainAuthority = authority
}

func (m *SchemaManager) SetDomainSpaceResolver(resolver DomainSpaceResolver) {
	m.domainResolver = resolver
}

func (m *SchemaManager) resolveDomainSpace(ctx context.Context, explicitSpaceID string, domainID graph.DomainID) (string, error) {
	if domainID == uuid.Nil {
		return "", fmt.Errorf("domain_id is required")
	}
	if explicitSpaceID = strings.TrimSpace(explicitSpaceID); explicitSpaceID != "" {
		if _, err := uuid.Parse(explicitSpaceID); err != nil {
			return "", fmt.Errorf("space_id must be a UUID")
		}
		return explicitSpaceID, nil
	}
	if m.domainResolver == nil {
		return "", fmt.Errorf("domain space resolver is required for authoritative schema transactions")
	}
	domain, err := m.domainResolver.GetDomain(ctx, domainID.String())
	if err != nil {
		return "", err
	}
	if domain.ID != domainID || domain.SpaceID == uuid.Nil {
		return "", fmt.Errorf("resolved domain does not match the requested domain")
	}
	return domain.SpaceID.String(), nil
}

func (m *SchemaManager) readDomainSchemaState(ctx context.Context, explicitSpaceID string, domainID graph.DomainID) (schema.DomainSchema, uint64, uint64, error) {
	if m.domainAuthority == nil {
		value, err := m.store.GetDomainSchema(ctx, domainID)
		if err != nil {
			return schema.DomainSchema{}, 0, 0, err
		}
		return value, value.Catalog.Revision, value.Catalog.Revision, nil
	}
	spaceID, err := m.resolveDomainSpace(ctx, explicitSpaceID, domainID)
	if err != nil {
		return schema.DomainSchema{}, 0, 0, err
	}
	return m.domainAuthority.ReadDomainSchemaTransaction(ctx, spaceID, domainID)
}

func (m *SchemaManager) commitAuthoritativeDomainSchema(ctx context.Context, explicitSpaceID string, value schema.DomainSchema, deleteSchema bool, expectedDomainRevision uint64, expectedCatalogRevision *uint64, commandID string) (uint64, error) {
	if m.domainAuthority == nil {
		return 0, fmt.Errorf("domain transaction authority is not configured")
	}
	spaceID, err := m.resolveDomainSpace(ctx, explicitSpaceID, value.DomainID)
	if err != nil {
		return 0, err
	}
	revision, err := m.domainAuthority.CommitDomainSchemaTransaction(ctx, spaceID, value, deleteSchema, expectedDomainRevision, expectedCatalogRevision, commandID)
	if err != nil {
		return 0, err
	}
	if deleteSchema {
		if err := m.applyDeleteDomainSchema(ctx, value.DomainID); err != nil && !errors.Is(err, schema.ErrNotFound) {
			return revision, err
		}
		return revision, nil
	}
	if err := m.applyDomainSchema(ctx, value); err != nil {
		return revision, err
	}
	return revision, nil
}

// MigrateLegacyDomainSchemas installs unambiguous legacy schema-store values
// into an empty authoritative graph schema family. Existing authoritative values
// win and refresh the legacy projection.
func (m *SchemaManager) MigrateLegacyDomainSchemas(ctx context.Context) error {
	if m.domainAuthority == nil {
		return nil
	}
	items, err := m.store.ListDomainSchemas(ctx)
	if err != nil {
		return err
	}
	for _, legacy := range items {
		spaceID, err := m.resolveDomainSpace(ctx, "", legacy.DomainID)
		if err != nil {
			return err
		}
		authoritative, domainRevision, schemaRevision, readErr := m.domainAuthority.ReadDomainSchemaTransaction(ctx, spaceID, legacy.DomainID)
		if readErr == nil {
			if !reflect.DeepEqual(authoritative, legacy) {
				if err := m.applyDomainSchema(ctx, authoritative); err != nil {
					return err
				}
			}
			continue
		}
		if !errors.Is(readErr, schema.ErrNotFound) {
			return readErr
		}
		if schemaRevision > 0 {
			if err := m.applyDeleteDomainSchema(ctx, legacy.DomainID); err != nil && !errors.Is(err, schema.ErrNotFound) {
				return err
			}
			continue
		}
		legacy.Catalog.Revision = domainRevision + 1
		commandID := "schema-authority-migrate-v1:" + legacy.DomainID.String() + ":" + activeSchemaFingerprint(legacy)
		expectedCatalogRevision := uint64(0)
		if _, err := m.commitAuthoritativeDomainSchema(ctx, spaceID, legacy, false, domainRevision, &expectedCatalogRevision, commandID); err != nil {
			return err
		}
	}
	return nil
}
