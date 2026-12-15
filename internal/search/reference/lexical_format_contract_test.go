package reference_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
)

func TestLexicalTargetPhysicalFormatContract(t *testing.T) {
	path := filepath.Join("testdata", "lexical_format_contract_v1.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var fixture struct {
		SchemaVersion       int    `json:"schema_version"`
		TargetRoot          string `json:"target_root"`
		Magic               string `json:"magic"`
		FooterMagic         string `json:"footer_magic"`
		FormatVersion       uint16 `json:"format_version"`
		ByteOrder           string `json:"byte_order"`
		ChecksumAlgorithm   string `json:"checksum_algorithm"`
		HeaderBytes         uint16 `json:"header_bytes"`
		FooterBytes         uint16 `json:"footer_bytes"`
		DirectoryEntryBytes uint16 `json:"directory_entry_bytes"`
		SectionAlignment    uint64 `json:"section_alignment"`
		PostingBlockSize    uint32 `json:"posting_block_size"`
		Limits              struct {
			SegmentBytes         uint64 `json:"maximum_segment_bytes"`
			SectionBytes         uint64 `json:"maximum_section_bytes"`
			Sections             uint16 `json:"maximum_sections"`
			Documents            uint32 `json:"maximum_documents"`
			LexicalFields        uint32 `json:"maximum_lexical_fields"`
			FieldsPerDocument    uint32 `json:"maximum_fields_per_document"`
			ValuesPerField       uint32 `json:"maximum_values_per_field"`
			TokensPerDocument    uint32 `json:"maximum_tokens_per_document"`
			TermBytes            uint32 `json:"maximum_normalized_term_bytes"`
			Postings             uint64 `json:"maximum_postings"`
			Positions            uint64 `json:"maximum_positions"`
			PositionsPerPosting  uint32 `json:"maximum_positions_per_posting"`
			UnsignedVarintBytes  uint8  `json:"maximum_unsigned_varint_bytes"`
			SourceValueBytes     uint32 `json:"maximum_source_value_bytes"`
			MutableDocumentBytes uint64 `json:"maximum_mutable_document_bytes"`
			MappedSegmentBytes   uint64 `json:"maximum_mapped_segment_bytes"`
		} `json:"limits"`
		Sections []struct {
			ID       lexicalsegment.SectionID `json:"id"`
			Name     string                   `json:"name"`
			Required bool                     `json:"required"`
		} `json:"sections"`
		Iterator struct {
			States              []lexicalsegment.IteratorState `json:"states"`
			AdvanceMonotonic    bool                           `json:"advance_is_monotonic"`
			AdvanceAtTargetNoop bool                           `json:"advance_at_or_beyond_target_is_noop"`
			ExhaustionSticky    bool                           `json:"exhaustion_is_sticky"`
			FailureSticky       bool                           `json:"failure_is_sticky"`
		} `json:"iterator"`
		ValidationOrder []string `json:"validation_order"`
		Publication     struct {
			PrivateTemporary       bool `json:"private_temporary_file"`
			FsyncFile              bool `json:"fsync_file_before_validation"`
			ValidateBeforeRename   bool `json:"reopen_and_validate_before_rename"`
			AtomicRename           bool `json:"atomic_rename"`
			FsyncDirectory         bool `json:"fsync_directory_before_manifest"`
			ValidatedManifestFiles bool `json:"manifest_references_only_validated_files"`
			PartialEligible        bool `json:"partial_generation_eligible"`
			LegacyRootMutated      bool `json:"legacy_root_mutated"`
		} `json:"publication"`
		FailureClassification map[string]lexicalsegment.FailureClassification `json:"failure_classification"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	if fixture.SchemaVersion != 1 || fixture.TargetRoot != lexicalsegment.TargetRoot || fixture.Magic != lexicalsegment.MagicString || fixture.FooterMagic != lexicalsegment.FooterMagicString || fixture.FormatVersion != lexicalsegment.FormatVersion || fixture.ByteOrder != lexicalsegment.ByteOrder || fixture.ChecksumAlgorithm != lexicalsegment.ChecksumAlgorithm || fixture.HeaderBytes != lexicalsegment.HeaderBytes || fixture.FooterBytes != lexicalsegment.FooterBytes || fixture.DirectoryEntryBytes != lexicalsegment.DirectoryEntryBytes || fixture.SectionAlignment != lexicalsegment.SectionAlignment || fixture.PostingBlockSize != lexicalsegment.PostingBlockSize {
		t.Fatal("lexical target physical identity drifted")
	}
	limits := fixture.Limits
	if limits.SegmentBytes != lexicalsegment.MaximumSegmentBytes || limits.SectionBytes != lexicalsegment.MaximumSectionBytes || limits.Sections != lexicalsegment.MaximumSections || limits.Documents != lexicalsegment.MaximumDocuments || limits.LexicalFields != lexicalsegment.MaximumLexicalFields || limits.FieldsPerDocument != lexicalsegment.MaximumFieldsPerDocument || limits.ValuesPerField != lexicalsegment.MaximumValuesPerField || limits.TokensPerDocument != lexicalsegment.MaximumTokensPerDocument || limits.TermBytes != lexicalsegment.MaximumNormalizedTermBytes || limits.Postings != lexicalsegment.MaximumPostings || limits.Positions != lexicalsegment.MaximumPositions || limits.PositionsPerPosting != lexicalsegment.MaximumPositionsPerPosting || limits.UnsignedVarintBytes != lexicalsegment.MaximumUnsignedVarintBytes || limits.SourceValueBytes != lexicalsegment.MaximumSourceValueBytes || limits.MutableDocumentBytes != lexicalsegment.MaximumMutableDocumentBytes || limits.MappedSegmentBytes != lexicalsegment.MaximumMappedSegmentBytes {
		t.Fatal("lexical target physical limits drifted")
	}
	required := make([]lexicalsegment.SectionID, 0, len(fixture.Sections))
	optional := make([]lexicalsegment.SectionID, 0, len(fixture.Sections))
	for _, section := range fixture.Sections {
		if section.Name == "" {
			t.Fatal("lexical target section name is empty")
		}
		if section.Required {
			required = append(required, section.ID)
		} else {
			optional = append(optional, section.ID)
		}
	}
	if !reflect.DeepEqual(required, lexicalsegment.RequiredSectionIDs()) || !reflect.DeepEqual(optional, lexicalsegment.OptionalSectionIDs()) {
		t.Fatalf("lexical target sections drifted: required=%v optional=%v", required, optional)
	}
	requiredCopy := lexicalsegment.RequiredSectionIDs()
	requiredCopy[0] = lexicalsegment.SectionOffsets
	if lexicalsegment.RequiredSectionIDs()[0] != lexicalsegment.SectionDocuments {
		t.Fatal("lexical target section contract is externally mutable")
	}
	if !reflect.DeepEqual(fixture.Iterator.States, []lexicalsegment.IteratorState{lexicalsegment.IteratorBeforeFirst, lexicalsegment.IteratorPositioned, lexicalsegment.IteratorExhausted, lexicalsegment.IteratorFailed}) || !fixture.Iterator.AdvanceMonotonic || !fixture.Iterator.AdvanceAtTargetNoop || !fixture.Iterator.ExhaustionSticky || !fixture.Iterator.FailureSticky {
		t.Fatal("lexical iterator contract drifted")
	}
	if len(fixture.ValidationOrder) != 8 || !fixture.Publication.PrivateTemporary || !fixture.Publication.FsyncFile || !fixture.Publication.ValidateBeforeRename || !fixture.Publication.AtomicRename || !fixture.Publication.FsyncDirectory || !fixture.Publication.ValidatedManifestFiles || fixture.Publication.PartialEligible || fixture.Publication.LegacyRootMutated {
		t.Fatal("lexical publication contract drifted")
	}
	for key, want := range map[string]lexicalsegment.FailureClassification{
		"unknown_format_version":         lexicalsegment.FailureIncompatible,
		"unknown_required_section":       lexicalsegment.FailureIncompatible,
		"aggregate_binding_mismatch":     lexicalsegment.FailureIncompatible,
		"missing_required_section":       lexicalsegment.FailureCorrupt,
		"checksum_mismatch":              lexicalsegment.FailureCorrupt,
		"truncation_overlap_or_overflow": lexicalsegment.FailureCorrupt,
	} {
		if fixture.FailureClassification[key] != want {
			t.Fatalf("failure classification %s = %q, want %q", key, fixture.FailureClassification[key], want)
		}
	}
}
