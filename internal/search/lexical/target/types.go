// Package target implements the immutable native lexical segment qualified in
// Phase 7 and pinned by coherent Phase 8 read views.
package target

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	lexicalcodec "github.com/myceldb/mycel/internal/search/lexical/codec"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
)

const MaximumInMemorySegmentBytes = uint64(64 << 20)

var (
	ErrCorrupt         = errors.New("lexical target: corrupt artifact")
	ErrIncompatible    = errors.New("lexical target: incompatible artifact")
	ErrAdmission       = errors.New("lexical target: admission limit exceeded")
	ErrClosed          = errors.New("lexical target: reader is closed")
	ErrInvalidArgument = errors.New("lexical target: invalid argument")
	ErrIteratorState   = errors.New("lexical target: iterator is not positioned")
)

type Binding struct {
	IndexStructuralFingerprint  string `json:"index_structural_fingerprint"`
	DocumentPlanFingerprint     string `json:"document_plan_fingerprint"`
	DomainID                    string `json:"domain_id"`
	SecurityPopulationID        string `json:"security_population_id"`
	SecurityPopulationVersionID string `json:"security_population_version_id"`
	MembershipPolicyFingerprint string `json:"membership_policy_fingerprint"`
	SourceRevision              uint64 `json:"source_revision"`
}

func (b Binding) Normalized() Binding {
	b.IndexStructuralFingerprint = strings.ToLower(strings.TrimSpace(b.IndexStructuralFingerprint))
	b.DocumentPlanFingerprint = strings.ToLower(strings.TrimSpace(b.DocumentPlanFingerprint))
	b.DomainID = canonicalUUIDString(b.DomainID)
	b.SecurityPopulationID = canonicalUUIDString(b.SecurityPopulationID)
	b.SecurityPopulationVersionID = canonicalUUIDString(b.SecurityPopulationVersionID)
	b.MembershipPolicyFingerprint = strings.ToLower(strings.TrimSpace(b.MembershipPolicyFingerprint))
	return b
}

// CompatiblePopulation reports whether two bindings describe the same logical
// index, document plan, domain, and homogeneous security population. Source
// revisions are intentionally excluded.
func (b Binding) CompatiblePopulation(other Binding) bool {
	b = b.Normalized()
	other = other.Normalized()
	b.SourceRevision = 0
	other.SourceRevision = 0
	return b == other
}

// CompatibleAtOrBefore reports population compatibility and requires the
// receiver's source fence not to exceed the aggregate generation fence.
func (b Binding) CompatibleAtOrBefore(aggregate Binding) bool {
	b = b.Normalized()
	aggregate = aggregate.Normalized()
	return b.SourceRevision != 0 && b.SourceRevision <= aggregate.SourceRevision && b.CompatiblePopulation(aggregate)
}

func (b Binding) Validate() error {
	b = b.Normalized()
	if !validDigest(b.IndexStructuralFingerprint) || !validDigest(b.DocumentPlanFingerprint) || !validDigest(b.MembershipPolicyFingerprint) || b.SourceRevision == 0 {
		return fmt.Errorf("%w: compatibility fingerprints and source revision are required", ErrIncompatible)
	}
	for _, value := range []string{b.DomainID, b.SecurityPopulationID, b.SecurityPopulationVersionID} {
		id, err := uuid.Parse(value)
		if err != nil || id == uuid.Nil {
			return fmt.Errorf("%w: domain and security population identities must be UUIDs", ErrIncompatible)
		}
	}
	return nil
}

type BuildInput struct {
	SegmentID      string
	IndexVersionID string
	Binding        Binding
	Documents      []lexicaldocument.Document
}

type Snapshot struct {
	SegmentID      string
	IndexVersionID string
	Documents      []DocumentRecord
	Fields         []FieldRecord
	Index          lexicalcodec.Index
	Statistics     Statistics
}

type Metadata struct {
	Bytes           uint64
	SHA256          string
	PreFooterSHA256 string
	SectionSHA256   map[lexicalsegment.SectionID]string
	DocumentCount   uint64
	TermCount       uint64
	PostingCount    uint64
	PositionCount   uint64
	OffsetCount     uint64
}

type DocumentRecord struct {
	LocalID        uint32
	DocumentID     string
	ProjectionID   string
	OwnerKind      string
	OwnerID        string
	DomainID       string
	SourceRevision uint64
	Deleted        bool
}

type ValueRecord struct {
	Ordinal        uint32
	SourceRevision uint64
	TokenCount     uint32
}

type FieldRecord struct {
	DocumentID                             uint32
	LexicalFieldID                         string
	SourceFieldID                          string
	IndexAnalyzerVersionID                 string
	SearchAnalyzerVersionID                string
	IndexAnalyzerCompatibilityFingerprint  string
	SearchAnalyzerCompatibilityFingerprint string
	EmitPositions                          bool
	EmitOffsets                            bool
	Length                                 uint32
	Values                                 []ValueRecord
}

type FieldStatistics struct {
	LexicalFieldID string
	DocumentCount  uint64
	TotalLength    uint64
}

type TermStatistics struct {
	Term              string
	DocumentFrequency uint64
	TermFrequency     uint64
}

type FieldTermStatistics struct {
	LexicalFieldID    string
	Term              string
	DocumentFrequency uint64
	TermFrequency     uint64
}

type Statistics struct {
	Binding       Binding
	LiveDocuments uint64
	FieldRecords  uint64
	Terms         uint64
	Postings      uint64
	Positions     uint64
	Offsets       uint64
	Fields        []FieldStatistics
	GlobalTerms   []TermStatistics
	FieldTerms    []FieldTermStatistics
}

func validDigest(value string) bool {
	decoded, err := hex.DecodeString(strings.TrimSpace(value))
	return err == nil && len(decoded) == sha256.Size
}

func canonicalUUIDString(value string) string {
	id, err := uuid.Parse(strings.TrimSpace(value))
	if err != nil || id == uuid.Nil {
		return strings.TrimSpace(value)
	}
	return id.String()
}
