package model

import (
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
)

type (
	SetID       string
	EmbeddingID string
	BatchID     string
	WorkEpochID string
)

type SetState string

const (
	SetStateBuilding   SetState = "BUILDING"
	SetStateReady      SetState = "READY"
	SetStatePublished  SetState = "PUBLISHED"
	SetStateSuperseded SetState = "SUPERSEDED"
	SetStateAborted    SetState = "ABORTED"
	SetStateDeleted    SetState = "DELETED"
)

type SetOrigin string

const (
	SetOriginMycelManaged   SetOrigin = "MYCEL_MANAGED"
	SetOriginExternalWorker SetOrigin = "EXTERNAL_WORKER"
	SetOriginCallerUpload   SetOrigin = "CALLER_UPLOAD"

	DefaultMaximumSetVectorBytes  uint64 = 1 << 30
	HardMaximumSetVectorBytes     uint64 = 4 << 30
	MaximumBuildingSetsPerScope          = 32
	MaximumUnfinalizedVectorBytes uint64 = 1 << 30
)

type Owner struct {
	EntityKind derivedmodel.EntityKind `json:"entity_kind"`
	EntityID   string                  `json:"entity_id"`
}

type SourceSegment struct {
	SegmentKey        string                 `json:"segment_key,omitempty"`
	Ordinal           uint64                 `json:"ordinal,omitempty"`
	Sources           []derivedmodel.DataRef `json:"sources,omitempty"`
	SourceFingerprint []byte                 `json:"source_fingerprint,omitempty"`
}

type Instance struct {
	ID                 EmbeddingID            `json:"id"`
	SetID              SetID                  `json:"set_id"`
	InstanceKey        string                 `json:"instance_key"`
	SourceSegment      *SourceSegment         `json:"source_segment,omitempty"`
	RepresentedSources []derivedmodel.DataRef `json:"represented_sources,omitempty"`
	VectorFloat32LE    []byte                 `json:"vector_float32_le"`
}

type Set struct {
	ID                       SetID                             `json:"id"`
	SpaceID                  string                            `json:"space_id"`
	DomainID                 string                            `json:"domain_id"`
	Owner                    Owner                             `json:"owner"`
	DefinitionVersionID      definitionmodel.VersionID         `json:"definition_version_id"`
	EmbeddingTypeID          catalogmodel.EmbeddingTypeID      `json:"embedding_type_id"`
	EmbeddingTypeFingerprint string                            `json:"embedding_type_fingerprint"`
	Generation               uint64                            `json:"generation"`
	State                    SetState                          `json:"state"`
	Origin                   SetOrigin                         `json:"origin"`
	Sources                  []derivedmodel.SourceSnapshot     `json:"sources,omitempty"`
	SourcePreconditions      []derivedmodel.SourcePrecondition `json:"source_preconditions,omitempty"`
	SourceFingerprint        []byte                            `json:"source_fingerprint,omitempty"`
	ExpectedCount            *uint64                           `json:"expected_count,omitempty"`
	MaximumVectorBytes       uint64                            `json:"maximum_vector_bytes"`
	PublicationBaseSetID     SetID                             `json:"publication_base_set_id,omitempty"`
	PublicationBaseRevision  uint64                            `json:"publication_base_revision,omitempty"`
	EmbeddingCount           uint64                            `json:"embedding_count"`
	VectorBytes              uint64                            `json:"vector_bytes"`
	CommittedBatchCount      uint64                            `json:"committed_batch_count"`
	WorkEpochID              WorkEpochID                       `json:"work_epoch_id,omitempty"`
	SetDigest                [32]byte                          `json:"set_digest"`
	Revision                 uint64                            `json:"revision"`
	CreateTime               time.Time                         `json:"create_time"`
	UpdateTime               time.Time                         `json:"update_time"`
	FinalizeTime             time.Time                         `json:"finalize_time,omitempty"`
	PublishTime              time.Time                         `json:"publish_time,omitempty"`
	AbortTime                time.Time                         `json:"abort_time,omitempty"`
	DeleteTime               time.Time                         `json:"delete_time,omitempty"`
}

type Batch struct {
	ID                BatchID   `json:"id"`
	SetID             SetID     `json:"set_id"`
	ContentDigest     [32]byte  `json:"content_digest"`
	VectorCount       uint64    `json:"vector_count"`
	VectorBytes       uint64    `json:"vector_bytes"`
	CommittedRevision uint64    `json:"committed_revision"`
	CreateTime        time.Time `json:"create_time"`
}

type BatchProgress struct {
	Batch                Batch  `json:"batch"`
	CommittedBatchCount  uint64 `json:"committed_batch_count"`
	CommittedVectorCount uint64 `json:"committed_vector_count"`
	CommittedVectorBytes uint64 `json:"committed_vector_bytes"`
	AlreadyCommitted     bool   `json:"already_committed"`
}
