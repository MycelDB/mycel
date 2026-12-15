package backup

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/myceldb/mycel/internal/projection"
)

const (
	ManifestVersion          = 1
	RetrievalEvidenceVersion = 1
)

// Manifest describes a completed backup archive. It is written beside the
// archive as <backup-id>.manifest.json after the archive is atomically renamed
// into place.
type Manifest struct {
	Version           int                       `json:"version"`
	BackupID          string                    `json:"backup_id"`
	ArchiveName       string                    `json:"archive_name"`
	CreatedAt         time.Time                 `json:"created_at"`
	CompletedAt       time.Time                 `json:"completed_at"`
	SizeBytes         int64                     `json:"size_bytes"`
	ChecksumSHA256    string                    `json:"checksum_sha256"`
	DaemonVersion     string                    `json:"daemon_version,omitempty"`
	Policy            PolicySummary             `json:"policy"`
	ProjectionCatalog *projection.BackupCatalog `json:"projection_catalog,omitempty"`
	RetrievalEvidence *RetrievalEvidence        `json:"retrieval_evidence,omitempty"`
}

func (m Manifest) Validate() error {
	if m.Version != ManifestVersion {
		return fmt.Errorf("unsupported backup manifest version %d", m.Version)
	}
	if m.ProjectionCatalog != nil {
		if err := m.ProjectionCatalog.Validate(); err != nil {
			return fmt.Errorf("invalid projection backup catalog: %w", err)
		}
	}
	if m.RetrievalEvidence != nil {
		if err := m.RetrievalEvidence.Validate(); err != nil {
			return fmt.Errorf("invalid retrieval backup evidence: %w", err)
		}
	}
	return nil
}

type RetrievalEvidence struct {
	Version            int                           `json:"version"`
	CapturedAt         time.Time                     `json:"captured_at"`
	VectorPools        []RetrievalVectorPoolEvidence `json:"vector_pools"`
	DerivedGenerations []RetrievalGenerationEvidence `json:"derived_generations"`
	EvidenceSHA256     string                        `json:"evidence_sha256"`
}

type RetrievalVectorPoolEvidence struct {
	SpaceID            string                            `json:"space_id"`
	DomainID           string                            `json:"domain_id"`
	Revision           uint64                            `json:"revision"`
	PoolIdentitySHA256 string                            `json:"pool_identity_sha256"`
	MappingCount       uint64                            `json:"mapping_count"`
	ReferencedSegments uint64                            `json:"referenced_segments"`
	PublishedSets      []EmbeddingSetPublicationEvidence `json:"published_sets"`
}

type EmbeddingSetPublicationEvidence struct {
	SetID               string `json:"set_id"`
	DefinitionVersionID string `json:"definition_version_id"`
	Generation          uint64 `json:"generation"`
	State               string `json:"state"`
	SetDigestSHA256     string `json:"set_digest_sha256"`
	Revision            uint64 `json:"revision"`
}

type RetrievalGenerationEvidence struct {
	ProjectionID        string `json:"projection_id"`
	Kind                string `json:"kind"`
	SpaceID             string `json:"space_id"`
	DomainID            string `json:"domain_id"`
	ConfigurationHash   string `json:"configuration_hash"`
	MaterializerVersion string `json:"materializer_version"`
	SourceRevision      uint64 `json:"source_revision"`
	FencingEpoch        uint64 `json:"fencing_epoch"`
	Generation          string `json:"generation"`
	Format              string `json:"format"`
	Checksum            string `json:"checksum"`
}

func FinalizeRetrievalEvidence(value RetrievalEvidence) (RetrievalEvidence, error) {
	value.Version = RetrievalEvidenceVersion
	value.EvidenceSHA256 = ""
	sort.Slice(value.VectorPools, func(i, j int) bool {
		if value.VectorPools[i].SpaceID != value.VectorPools[j].SpaceID {
			return value.VectorPools[i].SpaceID < value.VectorPools[j].SpaceID
		}
		return value.VectorPools[i].DomainID < value.VectorPools[j].DomainID
	})
	for index := range value.VectorPools {
		sort.Slice(value.VectorPools[index].PublishedSets, func(i, j int) bool {
			return value.VectorPools[index].PublishedSets[i].SetID < value.VectorPools[index].PublishedSets[j].SetID
		})
	}
	sort.Slice(value.DerivedGenerations, func(i, j int) bool {
		return value.DerivedGenerations[i].ProjectionID < value.DerivedGenerations[j].ProjectionID
	})
	raw, err := json.Marshal(value)
	if err != nil {
		return RetrievalEvidence{}, err
	}
	digest := sha256.Sum256(raw)
	value.EvidenceSHA256 = hex.EncodeToString(digest[:])
	if err := value.Validate(); err != nil {
		return RetrievalEvidence{}, err
	}
	return value, nil
}

func retrievalGenerationEvidence(catalog *projection.BackupCatalog) []RetrievalGenerationEvidence {
	if catalog == nil {
		return nil
	}
	var out []RetrievalGenerationEvidence
	for _, partition := range catalog.Partitions {
		for _, artifact := range partition.Artifacts {
			out = append(out, RetrievalGenerationEvidence{ProjectionID: string(artifact.ProjectionID), Kind: string(artifact.Kind), SpaceID: artifact.Scope.SpaceID, DomainID: artifact.Scope.DomainID, ConfigurationHash: artifact.ConfigurationHash, MaterializerVersion: artifact.MaterializerVersion, SourceRevision: artifact.Source.Revision, FencingEpoch: artifact.FencingEpoch, Generation: artifact.Generation, Format: artifact.Format, Checksum: artifact.Checksum})
		}
	}
	return out
}

func (e RetrievalEvidence) Validate() error {
	if e.Version != RetrievalEvidenceVersion || e.CapturedAt.IsZero() || !validRetrievalSHA256(e.EvidenceSHA256) {
		return fmt.Errorf("retrieval evidence header is invalid")
	}
	seenPools := map[string]struct{}{}
	for _, pool := range e.VectorPools {
		identity := strings.TrimSpace(pool.SpaceID) + "\x00" + strings.TrimSpace(pool.DomainID)
		if strings.TrimSpace(pool.SpaceID) == "" || strings.TrimSpace(pool.DomainID) == "" || pool.Revision == 0 || !validRetrievalSHA256(pool.PoolIdentitySHA256) {
			return fmt.Errorf("retrieval vector pool evidence is invalid")
		}
		if _, duplicate := seenPools[identity]; duplicate {
			return fmt.Errorf("retrieval vector pool evidence is duplicated")
		}
		seenPools[identity] = struct{}{}
		seenSets := map[string]struct{}{}
		for _, set := range pool.PublishedSets {
			if strings.TrimSpace(set.SetID) == "" || strings.TrimSpace(set.DefinitionVersionID) == "" || set.Generation == 0 || set.Revision == 0 || set.Revision > pool.Revision || set.State != "PUBLISHED" && set.State != "SUPERSEDED" || !validRetrievalSHA256(set.SetDigestSHA256) {
				return fmt.Errorf("embedding-set publication evidence is invalid")
			}
			if _, duplicate := seenSets[set.SetID]; duplicate {
				return fmt.Errorf("embedding-set publication evidence is duplicated")
			}
			seenSets[set.SetID] = struct{}{}
		}
	}
	seenGenerations := map[string]struct{}{}
	for _, generation := range e.DerivedGenerations {
		if strings.TrimSpace(generation.ProjectionID) == "" || strings.TrimSpace(generation.Kind) == "" || strings.TrimSpace(generation.SpaceID) == "" || strings.TrimSpace(generation.MaterializerVersion) == "" || strings.TrimSpace(generation.Generation) == "" || strings.TrimSpace(generation.Format) == "" || strings.TrimSpace(generation.Checksum) == "" {
			return fmt.Errorf("retrieval generation provenance is invalid")
		}
		if _, duplicate := seenGenerations[generation.ProjectionID]; duplicate {
			return fmt.Errorf("retrieval generation provenance is duplicated")
		}
		seenGenerations[generation.ProjectionID] = struct{}{}
	}
	copy := e
	copy.EvidenceSHA256 = ""
	raw, err := json.Marshal(copy)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(raw)
	if hex.EncodeToString(digest[:]) != e.EvidenceSHA256 {
		return fmt.Errorf("retrieval evidence checksum mismatch")
	}
	return nil
}

func validRetrievalSHA256(value string) bool {
	if len(value) != sha256.Size*2 || value != strings.ToLower(value) {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

type PolicySummary struct {
	IncludeLogs            bool   `json:"include_logs"`
	Compression            string `json:"compression"`
	ArchiveFormat          string `json:"archive_format"`
	RetentionCount         int    `json:"retention_count"`
	AllowReadsDuringBackup bool   `json:"allow_reads_during_backup"`
}

func policySummary(policy Policy) PolicySummary {
	policy = EffectivePolicy("", policy)
	return PolicySummary{IncludeLogs: policy.IncludeLogs, Compression: policy.Compression, ArchiveFormat: string(policy.ArchiveFormat), RetentionCount: policy.RetentionCount, AllowReadsDuringBackup: policy.AllowReadsDuringBackup}
}
