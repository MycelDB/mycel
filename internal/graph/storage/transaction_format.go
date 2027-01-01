package graphstorage

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

const (
	preparedRecordEnvelopeVersion = 1
	transactionCommitVersion      = 1
	changeBatchRecordVersion      = 1
)

// ChangeBatchKindGraph identifies the Phase 1 graph logical journal payload.
const ChangeBatchKindGraph = "graph.change.v1"

// ChangeBatchKindEmbedding identifies bounded logical embedding-set changes.
// Payloads never include raw vectors or replica-local physical locations.
const ChangeBatchKindEmbedding = "embedding.change.v1"

// ChangeBatchKindIndexCatalog identifies authoritative logical index catalog
// changes. Payloads contain logical identities only and never physical paths,
// vector bytes, source values, or authorization policy contents.
const ChangeBatchKindIndexCatalog = "index.catalog.change.v1"

// ChangeBatchKindSearchProfileCatalog identifies authoritative logical Search
// Profile catalog changes. Payloads contain bounded logical identities only.
const ChangeBatchKindSearchProfileCatalog = "search.profile.catalog.change.v1"

var preparedRecordMagic = []byte("KPREP1\n")

// FamilyKind identifies one authoritative record family participating in a
// domain transaction.
type FamilyKind string

const (
	FamilyGraphNode         FamilyKind = "graph.node"
	FamilyGraphEdge         FamilyKind = "graph.edge"
	FamilyJournal           FamilyKind = "journal.change_batch"
	FamilyDomainSchema      FamilyKind = "schema.domain"
	FamilyEmbeddingSet      FamilyKind = "embedding.set"
	FamilyEmbeddingBatch    FamilyKind = "embedding.batch"
	FamilyEmbeddingInstance FamilyKind = "embedding.instance"
	FamilyEmbeddingVector   FamilyKind = "embedding.vector"
	FamilyEmbeddingLocation FamilyKind = "embedding.location"
)

// ChangeBatchInput is the deterministic logical journal input attached before
// commit. Revision and transaction identity are supplied by the transaction
// substrate after validation succeeds.
type ChangeBatchInput struct {
	Kind    string
	Payload []byte
}

// IndexCatalogChangeBatch is the bounded logical intent persisted for one
// authoritative index-catalog mutation. It intentionally excludes physical
// generation locations, policy contents, source values, and vectors.
type IndexCatalogChangeBatch struct {
	Version           uint32 `json:"version"`
	Operation         string `json:"operation"`
	Revision          uint64 `json:"revision"`
	ResultKind        string `json:"result_kind"`
	ResultID          string `json:"result_id"`
	SecondaryResultID string `json:"secondary_result_id,omitempty"`
}

func EncodeIndexCatalogChangeBatch(batch IndexCatalogChangeBatch) ([]byte, error) {
	if err := validateIndexCatalogChangeBatch(batch); err != nil {
		return nil, err
	}
	return json.Marshal(batch)
}

// SearchProfileCatalogChangeBatch is the bounded logical intent persisted for
// one authoritative profile mutation. It excludes parameter values, query text,
// vectors, source values, credentials, and provider output.
type SearchProfileCatalogChangeBatch struct {
	Version           uint32 `json:"version"`
	Operation         string `json:"operation"`
	Revision          uint64 `json:"revision"`
	ResultKind        string `json:"result_kind"`
	ResultID          string `json:"result_id"`
	SecondaryResultID string `json:"secondary_result_id,omitempty"`
}

func EncodeSearchProfileCatalogChangeBatch(batch SearchProfileCatalogChangeBatch) ([]byte, error) {
	if err := validateSearchProfileCatalogChangeBatch(batch); err != nil {
		return nil, err
	}
	return json.Marshal(batch)
}

// CommittedChangeBatch is a logical journal record made visible by one
// authoritative transaction commit.
type CommittedChangeBatch struct {
	Version       int
	Revision      uint64
	TransactionID uuid.UUID
	CommandID     string
	Kind          string
	Payload       []byte
	PayloadSHA256 string
}

// PreparedRecordReference binds a commit record to one hidden family record.
type PreparedRecordReference struct {
	Family        FamilyKind     `json:"family"`
	RecordKind    RecordKind     `json:"record_kind"`
	Ordinal       uint32         `json:"ordinal"`
	EntityID      string         `json:"entity_id,omitempty"`
	Location      RecordLocation `json:"location"`
	PayloadLength uint32         `json:"payload_length"`
	PayloadSHA256 string         `json:"payload_sha256"`
}

// ParticipatingFamilyRange summarizes the contiguous ordinal range owned by a
// family inside a transaction.
type ParticipatingFamilyRange struct {
	Family       FamilyKind `json:"family"`
	FirstOrdinal uint32     `json:"first_ordinal"`
	RecordCount  uint32     `json:"record_count"`
}

// TransactionCommitRecord is the authoritative visibility decision for every
// prepared family record in one consistency-domain transaction.
type TransactionCommitRecord struct {
	Version               int                        `json:"version"`
	TransactionID         string                     `json:"transaction_id"`
	CommandID             string                     `json:"command_id"`
	Revision              uint64                     `json:"revision"`
	PreviousRevision      uint64                     `json:"previous_revision"`
	ParticipatingFamilies []ParticipatingFamilyRange `json:"participating_families"`
	Records               []PreparedRecordReference  `json:"records"`
	ChangeBatch           PreparedRecordReference    `json:"change_batch"`
	IdempotencySHA256     string                     `json:"idempotency_sha256,omitempty"`
	TransactionChecksum   string                     `json:"transaction_checksum"`
}

// TransactionSnapshot contains the committed identity and logical journal data
// needed to restate a complete transaction boundary during snapshot install.
type TransactionSnapshot struct {
	Legacy      bool                    `json:"legacy,omitempty"`
	Commit      TransactionCommitRecord `json:"commit"`
	ChangeBatch CommittedChangeBatch    `json:"change_batch"`
}

type preparedRecordEnvelope struct {
	Version       int        `json:"version"`
	TransactionID string     `json:"transaction_id"`
	CommandID     string     `json:"command_id"`
	Family        FamilyKind `json:"family"`
	Ordinal       uint32     `json:"ordinal"`
	PayloadLength uint32     `json:"payload_length"`
	PayloadSHA256 string     `json:"payload_sha256"`
	Payload       []byte     `json:"payload,omitempty"`
}

type changeBatchRecord struct {
	Version       int    `json:"version"`
	Revision      uint64 `json:"revision"`
	TransactionID string `json:"transaction_id"`
	CommandID     string `json:"command_id"`
	Kind          string `json:"kind"`
	Payload       []byte `json:"payload,omitempty"`
	PayloadSHA256 string `json:"payload_sha256"`
}

func encodePreparedRecord(transactionID uuid.UUID, commandID string, family FamilyKind, ordinal uint32, payload []byte) ([]byte, PreparedRecordReference, error) {
	if transactionID == uuid.Nil {
		return nil, PreparedRecordReference{}, fmt.Errorf("%w: prepared record transaction_id is required", ErrInvalidRecord)
	}
	if strings.TrimSpace(commandID) == "" {
		return nil, PreparedRecordReference{}, fmt.Errorf("%w: prepared record command_id is required", ErrInvalidRecord)
	}
	envelope := preparedRecordEnvelope{
		Version:       preparedRecordEnvelopeVersion,
		TransactionID: transactionID.String(),
		CommandID:     strings.TrimSpace(commandID),
		Family:        family,
		Ordinal:       ordinal,
		PayloadLength: uint32(len(payload)),
		PayloadSHA256: sha256Hex(payload),
		Payload:       append([]byte(nil), payload...),
	}
	encoded, err := json.Marshal(envelope)
	if err != nil {
		return nil, PreparedRecordReference{}, err
	}
	out := make([]byte, 0, len(preparedRecordMagic)+len(encoded))
	out = append(out, preparedRecordMagic...)
	out = append(out, encoded...)
	return out, PreparedRecordReference{Family: family, Ordinal: ordinal, PayloadLength: envelope.PayloadLength, PayloadSHA256: envelope.PayloadSHA256}, nil
}

func decodePreparedRecord(payload []byte) (preparedRecordEnvelope, bool, error) {
	if !bytes.HasPrefix(payload, preparedRecordMagic) {
		return preparedRecordEnvelope{}, false, nil
	}
	var envelope preparedRecordEnvelope
	if err := json.Unmarshal(payload[len(preparedRecordMagic):], &envelope); err != nil {
		return preparedRecordEnvelope{}, true, fmt.Errorf("%w: decode prepared record: %v", ErrInvalidRecord, err)
	}
	if envelope.Version != preparedRecordEnvelopeVersion {
		return preparedRecordEnvelope{}, true, fmt.Errorf("%w: unsupported prepared record version %d", ErrUnsupported, envelope.Version)
	}
	if envelope.PayloadLength != uint32(len(envelope.Payload)) || envelope.PayloadSHA256 != sha256Hex(envelope.Payload) {
		return preparedRecordEnvelope{}, true, fmt.Errorf("%w: prepared record payload checksum mismatch", ErrInvalidRecord)
	}
	if _, err := uuid.Parse(envelope.TransactionID); err != nil {
		return preparedRecordEnvelope{}, true, fmt.Errorf("%w: invalid prepared record transaction_id", ErrInvalidRecord)
	}
	if strings.TrimSpace(envelope.CommandID) == "" || envelope.Family == "" {
		return preparedRecordEnvelope{}, true, fmt.Errorf("%w: incomplete prepared record identity", ErrInvalidRecord)
	}
	return envelope, true, nil
}

func encodeChangeBatchRecord(revision uint64, transactionID uuid.UUID, commandID string, input ChangeBatchInput) ([]byte, CommittedChangeBatch, error) {
	kind := strings.TrimSpace(input.Kind)
	if kind == "" {
		kind = ChangeBatchKindGraph
	}
	if err := validateChangeBatchKind(kind, input.Payload); err != nil {
		return nil, CommittedChangeBatch{}, err
	}
	record := changeBatchRecord{
		Version:       changeBatchRecordVersion,
		Revision:      revision,
		TransactionID: transactionID.String(),
		CommandID:     strings.TrimSpace(commandID),
		Kind:          kind,
		Payload:       append([]byte(nil), input.Payload...),
		PayloadSHA256: sha256Hex(input.Payload),
	}
	payload, err := json.Marshal(record)
	if err != nil {
		return nil, CommittedChangeBatch{}, err
	}
	return payload, CommittedChangeBatch{Version: record.Version, Revision: revision, TransactionID: transactionID, CommandID: record.CommandID, Kind: kind, Payload: append([]byte(nil), input.Payload...), PayloadSHA256: record.PayloadSHA256}, nil
}

// ValidateTransactionSnapshot verifies the checksums and cross-record identity
// carried by one snapshot transaction before restore mutates local state.
func ValidateTransactionSnapshot(snapshot TransactionSnapshot) error {
	if snapshot.Legacy {
		record := snapshot.Commit
		if record.Version != transactionCommitVersion || record.Revision == 0 || record.PreviousRevision+1 != record.Revision || strings.TrimSpace(record.CommandID) == "" {
			return fmt.Errorf("%w: invalid legacy snapshot transaction", ErrInvalidRecord)
		}
		transactionID, err := uuid.Parse(record.TransactionID)
		if err != nil || transactionID == uuid.Nil || len(record.Records) != 0 || len(record.ParticipatingFamilies) != 0 {
			return fmt.Errorf("%w: invalid legacy snapshot transaction identity", ErrInvalidRecord)
		}
		want := record.TransactionChecksum
		validated, err := finalizeTransactionCommit(record)
		if err != nil || want == "" || validated.TransactionChecksum != want {
			return fmt.Errorf("%w: invalid legacy snapshot transaction checksum", ErrInvalidRecord)
		}
	} else if err := validateTransactionCommit(snapshot.Commit); err != nil {
		return err
	}
	batch := snapshot.ChangeBatch
	if batch.Version != changeBatchRecordVersion || batch.Revision == 0 || batch.TransactionID == uuid.Nil || strings.TrimSpace(batch.CommandID) == "" || strings.TrimSpace(batch.Kind) == "" || batch.PayloadSHA256 != sha256Hex(batch.Payload) {
		return fmt.Errorf("%w: invalid snapshot change batch", ErrInvalidRecord)
	}
	if err := validateChangeBatchKind(batch.Kind, batch.Payload); err != nil {
		return err
	}
	if batch.Revision != snapshot.Commit.Revision || batch.TransactionID.String() != snapshot.Commit.TransactionID || batch.CommandID != snapshot.Commit.CommandID {
		return fmt.Errorf("%w: snapshot transaction identity mismatch", ErrInvalidRecord)
	}
	return nil
}

func decodeChangeBatchRecord(payload []byte) (CommittedChangeBatch, error) {
	var record changeBatchRecord
	if err := json.Unmarshal(payload, &record); err != nil {
		return CommittedChangeBatch{}, fmt.Errorf("%w: decode change batch: %v", ErrInvalidRecord, err)
	}
	if record.Version != changeBatchRecordVersion || record.Revision == 0 {
		return CommittedChangeBatch{}, fmt.Errorf("%w: invalid change batch version or revision", ErrInvalidRecord)
	}
	transactionID, err := uuid.Parse(record.TransactionID)
	if err != nil || transactionID == uuid.Nil {
		return CommittedChangeBatch{}, fmt.Errorf("%w: invalid change batch transaction_id", ErrInvalidRecord)
	}
	if strings.TrimSpace(record.CommandID) == "" || strings.TrimSpace(record.Kind) == "" || record.PayloadSHA256 != sha256Hex(record.Payload) {
		return CommittedChangeBatch{}, fmt.Errorf("%w: invalid change batch identity or checksum", ErrInvalidRecord)
	}
	if err := validateChangeBatchKind(record.Kind, record.Payload); err != nil {
		return CommittedChangeBatch{}, err
	}
	return CommittedChangeBatch{Version: record.Version, Revision: record.Revision, TransactionID: transactionID, CommandID: record.CommandID, Kind: record.Kind, Payload: append([]byte(nil), record.Payload...), PayloadSHA256: record.PayloadSHA256}, nil
}

func finalizeTransactionCommit(record TransactionCommitRecord) (TransactionCommitRecord, error) {
	record.TransactionChecksum = ""
	payload, err := json.Marshal(record)
	if err != nil {
		return TransactionCommitRecord{}, err
	}
	record.TransactionChecksum = sha256Hex(payload)
	return record, nil
}

func validateTransactionCommit(record TransactionCommitRecord) error {
	if record.Version != transactionCommitVersion || record.Revision == 0 || record.PreviousRevision+1 != record.Revision {
		return fmt.Errorf("%w: invalid transaction commit revision", ErrInvalidRecord)
	}
	transactionID, err := uuid.Parse(record.TransactionID)
	if err != nil || transactionID == uuid.Nil || strings.TrimSpace(record.CommandID) == "" {
		return fmt.Errorf("%w: invalid transaction commit identity", ErrInvalidRecord)
	}
	want := record.TransactionChecksum
	validated, err := finalizeTransactionCommit(record)
	if err != nil {
		return err
	}
	if want == "" || validated.TransactionChecksum != want {
		return fmt.Errorf("%w: transaction checksum mismatch", ErrInvalidRecord)
	}
	if record.IdempotencySHA256 != "" && len(record.IdempotencySHA256) != sha256.Size*2 {
		return fmt.Errorf("%w: invalid idempotency metadata checksum", ErrInvalidRecord)
	}
	if len(record.Records) == 0 || record.ChangeBatch.Family != FamilyJournal {
		return fmt.Errorf("%w: transaction commit is missing records or change batch", ErrInvalidRecord)
	}
	for index, reference := range record.Records {
		if reference.Ordinal != uint32(index+1) || reference.Family == "" || reference.RecordKind == 0 || reference.EntityID == "" || reference.Location.Segment == "" || len(reference.PayloadSHA256) != sha256.Size*2 {
			return fmt.Errorf("%w: invalid prepared record reference", ErrInvalidRecord)
		}
		if _, err := uuid.Parse(reference.EntityID); err != nil {
			return fmt.Errorf("%w: invalid prepared record entity identity", ErrInvalidRecord)
		}
		if reference.Family == FamilyEmbeddingVector {
			if reference.RecordKind != RecordKindEmbeddingVectorPut || reference.Location.Offset < 0 || reference.Location.Length == 0 || reference.PayloadLength != reference.Location.Length {
				return fmt.Errorf("%w: invalid prepared vector reference", ErrInvalidRecord)
			}
			if _, err := uuid.Parse(reference.Location.Segment); err != nil {
				return fmt.Errorf("%w: invalid prepared vector segment identity", ErrInvalidRecord)
			}
			continue
		}
		if reference.Location.Offset < segmentHeaderLen || reference.Location.Length < recordHeaderLen {
			return fmt.Errorf("%w: invalid prepared record location", ErrInvalidRecord)
		}
	}
	wantRanges := participatingFamilyRanges(record.Records)
	if len(wantRanges) != len(record.ParticipatingFamilies) {
		return fmt.Errorf("%w: participating family range mismatch", ErrInvalidRecord)
	}
	for index := range wantRanges {
		if wantRanges[index] != record.ParticipatingFamilies[index] {
			return fmt.Errorf("%w: participating family range mismatch", ErrInvalidRecord)
		}
	}
	foundBatch := false
	for _, reference := range record.Records {
		if samePreparedRecordReference(reference, record.ChangeBatch) {
			foundBatch = true
			break
		}
	}
	if !foundBatch {
		return fmt.Errorf("%w: change batch reference is not committed", ErrInvalidRecord)
	}
	return nil
}

func samePreparedRecordReference(left, right PreparedRecordReference) bool {
	return left.Family == right.Family && left.RecordKind == right.RecordKind && left.Ordinal == right.Ordinal && left.EntityID == right.EntityID && left.Location == right.Location && left.PayloadLength == right.PayloadLength && left.PayloadSHA256 == right.PayloadSHA256
}

func validateChangeBatchKind(kind string, payload []byte) error {
	switch strings.TrimSpace(kind) {
	case ChangeBatchKindGraph, ChangeBatchKindEmbedding:
		return nil
	case ChangeBatchKindIndexCatalog:
		var batch IndexCatalogChangeBatch
		if len(payload) == 0 || json.Unmarshal(payload, &batch) != nil {
			return fmt.Errorf("%w: invalid index catalog change batch payload", ErrInvalidRecord)
		}
		return validateIndexCatalogChangeBatch(batch)
	case ChangeBatchKindSearchProfileCatalog:
		var batch SearchProfileCatalogChangeBatch
		if len(payload) == 0 || json.Unmarshal(payload, &batch) != nil {
			return fmt.Errorf("%w: invalid search profile catalog change batch payload", ErrInvalidRecord)
		}
		return validateSearchProfileCatalogChangeBatch(batch)
	default:
		return fmt.Errorf("%w: unsupported change batch kind %q", ErrUnsupported, kind)
	}
}

func validateSearchProfileCatalogChangeBatch(batch SearchProfileCatalogChangeBatch) error {
	if batch.Version != 1 || batch.Revision == 0 || strings.TrimSpace(batch.ResultKind) == "" || strings.TrimSpace(batch.ResultID) == "" {
		return fmt.Errorf("%w: incomplete search profile catalog change batch", ErrInvalidRecord)
	}
	switch strings.TrimSpace(batch.Operation) {
	case "CREATE_SEARCH_PROFILE", "CREATE_SEARCH_PROFILE_VERSION", "ACTIVATE_SEARCH_PROFILE_VERSION", "REACTIVATE_SEARCH_PROFILE_VERSION", "DEPRECATE_SEARCH_PROFILE_VERSION", "RETIRE_SEARCH_PROFILE_VERSION", "DELETE_SEARCH_PROFILE":
		return nil
	default:
		return fmt.Errorf("%w: unsupported search profile catalog operation %q", ErrUnsupported, batch.Operation)
	}
}

func validateIndexCatalogChangeBatch(batch IndexCatalogChangeBatch) error {
	if batch.Version != 1 || batch.Revision == 0 || strings.TrimSpace(batch.ResultKind) == "" || strings.TrimSpace(batch.ResultID) == "" {
		return fmt.Errorf("%w: incomplete index catalog change batch", ErrInvalidRecord)
	}
	switch strings.TrimSpace(batch.Operation) {
	case "CREATE_INDEX", "CREATE_INDEX_VERSION", "ACTIVATE_INDEX_VERSION", "REACTIVATE_INDEX_VERSION", "DEPRECATE_INDEX_VERSION", "RETIRE_INDEX_VERSION", "DELETE_INDEX", "FINISH_INDEX_OPERATION", "CREATE_MAINTENANCE_OPERATION", "TRANSITION_MAINTENANCE_OPERATION", "RETRY_MAINTENANCE_OPERATION":
		return nil
	default:
		return fmt.Errorf("%w: unsupported index catalog operation %q", ErrUnsupported, batch.Operation)
	}
}

func sha256Hex(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}
