package service

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	graph "github.com/myceldb/mycel/internal/graph/model"
	schema "github.com/myceldb/mycel/internal/schema/model"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	recordTypeSchemaPut    wal.RecordType = "schema.put.v1"
	recordTypeSchemaDelete wal.RecordType = "schema.delete.v1"
)

type schemaPutRecord struct {
	Schema                  schema.DomainSchema `json:"schema"`
	ExpectedCatalogRevision *uint64             `json:"expected_catalog_revision,omitempty"`
}

type schemaDeleteRecord struct {
	DomainID graph.DomainID `json:"domain_id"`
}

func (m *SchemaManager) WithWAL(manager *wal.Manager, progress wal.AppliedLSNStore, waiter *wal.ApplyWaiter) *SchemaManager {
	m.wal = manager
	m.walProgress = progress
	m.walWaiter = waiter
	return m
}

func (m *SchemaManager) applySchemaPut(ctx context.Context, rec wal.Record) error {
	var payload schemaPutRecord
	if err := json.Unmarshal(rec.Payload, &payload); err != nil {
		return err
	}
	if payload.ExpectedCatalogRevision != nil {
		currentRevision := uint64(0)
		current, err := m.store.GetDomainSchema(ctx, payload.Schema.DomainID)
		if err == nil {
			currentRevision = current.Catalog.Revision
			if current.ID == payload.Schema.ID && currentRevision == payload.Schema.Catalog.Revision {
				return nil
			}
		} else if !errors.Is(err, schema.ErrNotFound) {
			return err
		}
		if currentRevision != *payload.ExpectedCatalogRevision {
			return status.Error(codes.Aborted, "domain catalog revision precondition changed")
		}
		incomingRevision := payload.Schema.Catalog.Revision
		if incomingRevision != currentRevision && incomingRevision != currentRevision+1 {
			return status.Error(codes.FailedPrecondition, "domain catalog revision must remain stable or advance by one")
		}
	}
	return m.applyDomainSchema(ctx, payload.Schema)
}

func (m *SchemaManager) applySchemaDelete(ctx context.Context, rec wal.Record) error {
	var payload schemaDeleteRecord
	if err := json.Unmarshal(rec.Payload, &payload); err != nil {
		return err
	}
	return m.applyDeleteDomainSchema(ctx, payload.DomainID)
}

func (m *SchemaManager) commitDomainSchema(ctx context.Context, value schema.DomainSchema) error {
	return m.commitDomainSchemaExpected(ctx, value, nil)
}

func (m *SchemaManager) commitDomainSchemaExpected(ctx context.Context, value schema.DomainSchema, expectedCatalogRevision *uint64) error {
	_, domainRevision, _, err := m.readDomainSchemaState(ctx, "", value.DomainID)
	if err != nil && !errors.Is(err, schema.ErrNotFound) {
		return err
	}
	_, err = m.commitDomainSchemaExpectedAt(ctx, "", value, expectedCatalogRevision, domainRevision, "schema-put-"+value.DomainID.String()+"-"+uuid.NewString())
	return err
}

func (m *SchemaManager) commitDomainSchemaExpectedAt(ctx context.Context, spaceID string, value schema.DomainSchema, expectedCatalogRevision *uint64, expectedDomainRevision uint64, commandID string) (uint64, error) {
	value = value.Normalize()
	value.Catalog.AffectedIndexes = compileAffectedIndexes(value)
	if m.domainAuthority != nil {
		return m.commitAuthoritativeDomainSchema(ctx, spaceID, value, false, expectedDomainRevision, expectedCatalogRevision, commandID)
	}
	record := schemaPutRecord{Schema: value, ExpectedCatalogRevision: expectedCatalogRevision}
	if m.wal == nil && m.raftGroups == nil {
		payload, err := json.Marshal(record)
		if err != nil {
			return 0, err
		}
		if err := m.applySchemaPut(ctx, wal.Record{Type: recordTypeSchemaPut, SchemaVersion: 1, Encoding: wal.PayloadEncodingJSON, Payload: payload}); err != nil {
			return 0, err
		}
		return value.Catalog.Revision, nil
	}
	if m.raftGroups != nil {
		cmd, err := m.buildSchemaPutRaftCommand(record, m.raftPartitionCount, commandID)
		if err != nil {
			return 0, err
		}
		if err := m.proposeSchemaRaftCommand(ctx, cmd); err != nil {
			return 0, err
		}
		return value.Catalog.Revision, nil
	}
	payload, err := json.Marshal(record)
	if err != nil {
		return 0, err
	}
	timestamp := value.UpdatedAt
	if timestamp.IsZero() {
		timestamp = time.Now().UTC()
	}
	lsn, err := m.wal.Append(ctx, wal.PendingRecord{Type: recordTypeSchemaPut, SchemaVersion: 1, Timestamp: timestamp, Encoding: wal.PayloadEncodingJSON, Payload: payload})
	if err != nil {
		return 0, err
	}
	if err := m.wal.Sync(ctx, lsn); err != nil {
		return 0, err
	}
	if err := m.applySchemaPut(ctx, wal.Record{Type: recordTypeSchemaPut, SchemaVersion: 1, Encoding: wal.PayloadEncodingJSON, Payload: payload}); err != nil {
		return 0, err
	}
	if m.walProgress != nil {
		if err := m.walProgress.SetAppliedLSN(ctx, lsn); err != nil {
			return 0, err
		}
	}
	if m.walWaiter != nil {
		m.walWaiter.SetApplied(lsn)
	}
	return value.Catalog.Revision, nil
}

func (m *SchemaManager) commitDeleteDomainSchema(ctx context.Context, domainID graph.DomainID) error {
	current, domainRevision, _, err := m.readDomainSchemaState(ctx, "", domainID)
	if err != nil {
		return err
	}
	if m.domainAuthority != nil {
		expectedCatalogRevision := current.Catalog.Revision
		_, err := m.commitAuthoritativeDomainSchema(ctx, "", schema.DomainSchema{DomainID: domainID}, true, domainRevision, &expectedCatalogRevision, "schema-delete-"+domainID.String()+"-"+uuid.NewString())
		return err
	}
	if m.wal == nil && m.raftGroups == nil {
		return m.applyDeleteDomainSchema(ctx, domainID)
	}
	record := schemaDeleteRecord{DomainID: domainID}
	if m.raftGroups != nil {
		cmd, err := m.buildSchemaDeleteRaftCommand(record, m.raftPartitionCount, "schema-delete-"+domainID.String()+"-"+uuid.NewString())
		if err != nil {
			return err
		}
		return m.proposeSchemaRaftCommand(ctx, cmd)
	}
	payload, err := json.Marshal(record)
	if err != nil {
		return err
	}
	lsn, err := m.wal.Append(ctx, wal.PendingRecord{Type: recordTypeSchemaDelete, SchemaVersion: 1, Timestamp: time.Now().UTC(), Encoding: wal.PayloadEncodingJSON, Payload: payload})
	if err != nil {
		return err
	}
	if err := m.wal.Sync(ctx, lsn); err != nil {
		return err
	}
	if err := m.applyDeleteDomainSchema(ctx, domainID); err != nil {
		return err
	}
	if m.walProgress != nil {
		if err := m.walProgress.SetAppliedLSN(ctx, lsn); err != nil {
			return err
		}
	}
	if m.walWaiter != nil {
		m.walWaiter.SetApplied(lsn)
	}
	return nil
}
