package graphstorage

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/google/uuid"
	graph "github.com/myceldb/mycel/internal/graph/model"
	schema "github.com/myceldb/mycel/internal/schema/model"
)

func encodeDomainSchema(value schema.DomainSchema) ([]byte, error) {
	if err := schema.Validate(value); err != nil {
		return nil, fmt.Errorf("%w: invalid domain schema: %v", ErrInvalidRecord, err)
	}
	return json.Marshal(value)
}

func decodeDomainSchema(payload []byte) (schema.DomainSchema, error) {
	var value schema.DomainSchema
	if err := json.Unmarshal(payload, &value); err != nil {
		return schema.DomainSchema{}, fmt.Errorf("%w: decode domain schema: %v", ErrInvalidRecord, err)
	}
	if err := schema.Validate(value); err != nil {
		return schema.DomainSchema{}, fmt.Errorf("%w: invalid domain schema: %v", ErrInvalidRecord, err)
	}
	return value, nil
}

func cloneDomainSchema(value schema.DomainSchema) schema.DomainSchema {
	payload, err := json.Marshal(value)
	if err != nil {
		return value
	}
	var cloned schema.DomainSchema
	if err := json.Unmarshal(payload, &cloned); err != nil {
		return value
	}
	return cloned
}

// GetDomainSchema returns the authoritative schema/catalog value and the domain
// transaction revision at which it was last changed.
func (s *LocalStore) GetDomainSchemaAt(ctx context.Context, revision uint64) (schema.DomainSchema, uint64, error) {
	if revision == 0 {
		return s.GetDomainSchema(ctx)
	}
	if err := ctx.Err(); err != nil {
		return schema.DomainSchema{}, 0, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return schema.DomainSchema{}, 0, err
	}
	if err := s.snapshotRevisionErrorLocked(revision); err != nil {
		return schema.DomainSchema{}, 0, err
	}
	if revision > s.revision {
		return schema.DomainSchema{}, 0, ErrNotFound
	}
	index := sort.Search(len(s.domainSchemaHistory), func(index int) bool { return s.domainSchemaHistory[index].Revision > revision }) - 1
	if index < 0 || s.domainSchemaHistory[index].Deleted {
		return schema.DomainSchema{}, 0, ErrNotFound
	}
	version := s.domainSchemaHistory[index]
	return cloneDomainSchema(version.Schema), version.Revision, nil
}

func (s *LocalStore) GetDomainSchema(ctx context.Context) (schema.DomainSchema, uint64, error) {
	if err := ctx.Err(); err != nil {
		return schema.DomainSchema{}, 0, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ensureReady(); err != nil {
		return schema.DomainSchema{}, 0, err
	}
	if s.domainSchema == nil {
		return schema.DomainSchema{}, s.domainSchemaModRev, ErrNotFound
	}
	return cloneDomainSchema(*s.domainSchema), s.domainSchemaModRev, nil
}

func (s *LocalStore) replaySchemaSegmentFrom(path string, offset int64, commitRevision map[uuid.UUID]uint64) error {
	return scanSegmentFromFilter(path, SegmentKindSchema, s.encryption, offset, func(header recordHeader) bool {
		_, ok := commitRevision[header.txnID]
		return ok
	}, func(record scannedRecord) error {
		revision := commitRevision[record.header.txnID]
		payload := record.payload
		if envelope, wrapped, err := decodePreparedRecord(record.payload); err != nil {
			return err
		} else if wrapped {
			payload = envelope.Payload
		}
		switch record.header.kind {
		case RecordKindDomainSchemaPut:
			value, err := decodeDomainSchema(payload)
			if err != nil {
				return err
			}
			if value.DomainID != graph.DomainID(record.header.entityID) {
				return fmt.Errorf("%w: domain schema record identity mismatch", ErrInvalidRecord)
			}
			cloned := cloneDomainSchema(value)
			s.domainSchema = &cloned
			s.domainSchemaHistory = append(s.domainSchemaHistory, domainSchemaVersion{Revision: revision, Schema: cloneDomainSchema(value)})
			s.domainSchemaModRev = revision
		case RecordKindDomainSchemaTombstone:
			s.domainSchema = nil
			s.domainSchemaHistory = append(s.domainSchemaHistory, domainSchemaVersion{Revision: revision, Schema: schema.DomainSchema{DomainID: graph.DomainID(record.header.entityID)}, Deleted: true})
			s.domainSchemaModRev = revision
		default:
			return fmt.Errorf("%w: invalid schema record kind %d", ErrInvalidRecord, record.header.kind)
		}
		return nil
	})
}
