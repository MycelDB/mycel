package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type localRaftApplyContextKey struct{}

func withLocalRaftApply(ctx context.Context) context.Context {
	return context.WithValue(ctx, localRaftApplyContextKey{}, true)
}

func isLocalRaftApply(ctx context.Context) bool {
	value, _ := ctx.Value(localRaftApplyContextKey{}).(bool)
	return value
}

// ReadDomainSchemaTransaction returns the authoritative schema/catalog value,
// the current consistency-domain transaction revision, and the revision that
// last changed the schema family.
func (m *Module) ReadDomainSchemaTransaction(ctx context.Context, spaceID string, domainID graphmodel.DomainID) (schemamodel.DomainSchema, uint64, uint64, error) {
	spaceID = strings.TrimSpace(spaceID)
	if spaceID == "" || domainID == uuid.Nil {
		return schemamodel.DomainSchema{}, 0, 0, fmt.Errorf("space_id and domain_id are required")
	}
	if !isLocalRaftApply(ctx) {
		if leader, forward, err := m.shouldForwardRaftGraphRead(spaceID); err != nil {
			return schemamodel.DomainSchema{}, 0, 0, err
		} else if forward {
			var response raftGraphSchemaResponse
			if err := m.forwardRaftGraphRead(ctx, leader, raftGraphReadRequest{Op: "get_domain_schema", SpaceID: spaceID, DomainID: domainID.String()}, &response); err != nil {
				if status.Code(err) == codes.NotFound {
					return schemamodel.DomainSchema{}, 0, 0, schemamodel.ErrNotFound
				}
				return schemamodel.DomainSchema{}, 0, 0, err
			}
			return response.Schema, response.Revision, response.SchemaRevision, nil
		}
	}
	store, err := m.store(ctx, spaceID, domainID.String())
	if err != nil {
		if errors.Is(err, graphstorage.ErrNotFound) {
			return schemamodel.DomainSchema{}, 0, 0, schemamodel.ErrNotFound
		}
		return schemamodel.DomainSchema{}, 0, 0, err
	}
	value, schemaRevision, err := store.GetDomainSchema(ctx)
	if err != nil {
		if errors.Is(err, graphstorage.ErrNotFound) {
			return schemamodel.DomainSchema{}, store.Revision(), schemaRevision, schemamodel.ErrNotFound
		}
		return schemamodel.DomainSchema{}, 0, 0, mapStorageError(err)
	}
	return value, store.Revision(), schemaRevision, nil
}

// ReadDomainSchemaAtTransaction returns the authoritative schema/catalog value
// visible at one retained domain transaction revision.
func (m *Module) ReadDomainSchemaAtTransaction(ctx context.Context, spaceID string, domainID graphmodel.DomainID, revision uint64) (schemamodel.DomainSchema, uint64, error) {
	spaceID = strings.TrimSpace(spaceID)
	if spaceID == "" || domainID == uuid.Nil || revision == 0 {
		return schemamodel.DomainSchema{}, 0, fmt.Errorf("space_id, domain_id, and revision are required")
	}
	if !isLocalRaftApply(ctx) {
		if leader, forward, err := m.shouldForwardRaftGraphRead(spaceID); err != nil {
			return schemamodel.DomainSchema{}, 0, err
		} else if forward {
			var response raftGraphSchemaResponse
			if err := m.forwardRaftGraphRead(ctx, leader, raftGraphReadRequest{Op: "get_domain_schema", SpaceID: spaceID, DomainID: domainID.String(), Revision: revision}, &response); err != nil {
				if status.Code(err) == codes.NotFound {
					return schemamodel.DomainSchema{}, 0, schemamodel.ErrNotFound
				}
				return schemamodel.DomainSchema{}, 0, err
			}
			return response.Schema, response.SchemaRevision, nil
		}
	}
	store, err := m.store(ctx, spaceID, domainID.String())
	if err != nil {
		if errors.Is(err, graphstorage.ErrNotFound) {
			return schemamodel.DomainSchema{}, 0, schemamodel.ErrNotFound
		}
		return schemamodel.DomainSchema{}, 0, err
	}
	value, schemaRevision, err := store.GetDomainSchemaAt(ctx, revision)
	if err != nil {
		if errors.Is(err, graphstorage.ErrNotFound) {
			return schemamodel.DomainSchema{}, 0, schemamodel.ErrNotFound
		}
		return schemamodel.DomainSchema{}, 0, mapStorageError(err)
	}
	return value, schemaRevision, nil
}

// EnsureLinearizableDomainSchemaRead fences an authoritative schema/catalog
// read through the owning graph partition leader.
func (m *Module) EnsureLinearizableDomainSchemaRead(ctx context.Context, spaceID string) error {
	spaceID = strings.TrimSpace(spaceID)
	if spaceID == "" {
		return fmt.Errorf("space_id is required")
	}
	if leader, forward, err := m.shouldForwardRaftGraphRead(spaceID); err != nil {
		return err
	} else if forward {
		var response raftGraphOKResponse
		return m.forwardRaftGraphRead(ctx, leader, raftGraphReadRequest{Op: "ensure_linearizable_domain_schema_read", SpaceID: spaceID}, &response)
	}
	_, err := m.strongGraphRead(ctx, spaceID)
	return err
}

// CommitDomainSchemaTransaction commits the complete schema/catalog aggregate
// and its logical ChangeBatch through the same direct, WAL, or Raft graph-domain
// transaction path used by graph mutations.
func (m *Module) CommitDomainSchemaTransaction(ctx context.Context, spaceID string, value schemamodel.DomainSchema, deleteSchema bool, expectedDomainRevision uint64, expectedCatalogRevision *uint64, commandID string) (uint64, error) {
	return m.commitDomainSchemaTransaction(ctx, spaceID, value, deleteSchema, expectedDomainRevision, expectedCatalogRevision, commandID, "", nil)
}

// CommitDomainSchemaTransactionWithChangeBatch commits the complete catalog
// aggregate with one caller-supplied, validated logical ChangeBatch. It is used
// by catalog authorities whose local maintenance workers need an exact logical
// intent stream without exposing physical artifact details.
func (m *Module) CommitDomainSchemaTransactionWithChangeBatch(ctx context.Context, spaceID string, value schemamodel.DomainSchema, deleteSchema bool, expectedDomainRevision uint64, expectedCatalogRevision *uint64, commandID, changeBatchKind string, changeBatchPayload []byte) (uint64, error) {
	return m.commitDomainSchemaTransaction(ctx, spaceID, value, deleteSchema, expectedDomainRevision, expectedCatalogRevision, commandID, changeBatchKind, changeBatchPayload)
}

func (m *Module) commitDomainSchemaTransaction(ctx context.Context, spaceID string, value schemamodel.DomainSchema, deleteSchema bool, expectedDomainRevision uint64, expectedCatalogRevision *uint64, commandID, changeBatchKind string, changeBatchPayload []byte) (uint64, error) {
	spaceID = strings.TrimSpace(spaceID)
	commandID = strings.TrimSpace(commandID)
	if spaceID == "" || commandID == "" || value.DomainID == uuid.Nil {
		return 0, fmt.Errorf("space_id, domain schema identity, and command_id are required")
	}
	if deleteSchema {
		value = schemamodel.DomainSchema{DomainID: value.DomainID}
	} else {
		if err := schemamodel.Validate(value); err != nil {
			return 0, err
		}
		if value.Catalog.Revision != expectedDomainRevision+1 {
			return 0, fmt.Errorf("domain catalog revision %d must equal next domain transaction revision %d", value.Catalog.Revision, expectedDomainRevision+1)
		}
	}
	record := graphCommitRecord{
		Version:                 2,
		CommandID:               commandID,
		TransactionID:           uuid.NewSHA1(uuid.NameSpaceURL, []byte("mycel:domain-schema-transaction:"+commandID)).String(),
		CommittedAt:             time.Now().UTC(),
		SpaceID:                 spaceID,
		DomainID:                value.DomainID.String(),
		BaseRevision:            int64(expectedDomainRevision),
		RevisionFences:          []graphstorage.RevisionFence{{Kind: "domain", ID: value.DomainID, Revision: expectedDomainRevision}},
		DeleteDomainSchema:      deleteSchema,
		ExpectedCatalogRevision: cloneUint64Pointer(expectedCatalogRevision),
		ChangeBatchKind:         strings.TrimSpace(changeBatchKind),
		ChangeBatchPayload:      append([]byte(nil), changeBatchPayload...),
		OperationCount:          1,
	}
	if !deleteSchema {
		cloned := value
		record.DomainSchema = &cloned
	}
	if err := validateCustomChangeBatch(record); err != nil {
		return 0, err
	}
	if err := m.checkGraphCommitRecordBytes(record); err != nil {
		return 0, err
	}
	store, err := m.store(ctx, spaceID, value.DomainID.String())
	if err != nil {
		return 0, err
	}

	if m.raftGroups != nil {
		cmd, err := m.buildGraphCommitRaftCommand(record, m.raftPartitionCount, commandID)
		if err != nil {
			return 0, err
		}
		if err := m.checkGraphCommandBytes(len(cmd.Payload)); err != nil {
			return 0, err
		}
		if _, err := m.proposeGraphRaftCommand(ctx, cmd); err != nil {
			return 0, mapDomainSchemaCommitError(err, expectedCatalogRevision != nil)
		}
	} else if m.wal == nil {
		if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, record, commandID); err != nil {
			return 0, mapDomainSchemaCommitError(err, expectedCatalogRevision != nil)
		}
	} else {
		payload, err := json.Marshal(record)
		if err != nil {
			return 0, err
		}
		if err := m.checkGraphCommandBytes(len(payload)); err != nil {
			return 0, err
		}
		lsn, err := m.wal.Append(ctx, wal.PendingRecord{Type: recordTypeGraphCommit, SchemaVersion: 2, Encoding: wal.PayloadEncodingJSON, Payload: payload})
		if err != nil {
			return 0, err
		}
		if err := m.wal.Sync(ctx, lsn); err != nil {
			return 0, err
		}
		if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, record, commandID); err != nil {
			return 0, mapDomainSchemaCommitError(err, expectedCatalogRevision != nil)
		}
		if err := m.markWALApplied(ctx, lsn); err != nil {
			return 0, err
		}
	}

	store, err = m.store(ctx, spaceID, value.DomainID.String())
	if err != nil {
		return 0, err
	}
	revision, ok, err := store.CommittedRevisionForCommand(ctx, commandID)
	if err != nil {
		return 0, mapStorageError(err)
	}
	if !ok {
		return 0, fmt.Errorf("domain schema command %q committed without a local transaction result", commandID)
	}
	return revision, nil
}

func mapDomainSchemaCommitError(err error, catalogPrecondition bool) error {
	if errors.Is(err, ErrConflict) || errors.Is(err, ErrRevisionFenceConflict) {
		if catalogPrecondition {
			return status.Error(codes.Aborted, "domain catalog or transaction revision precondition changed")
		}
		return status.Error(codes.Aborted, "domain transaction revision precondition changed")
	}
	return err
}

func cloneUint64Pointer(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}
