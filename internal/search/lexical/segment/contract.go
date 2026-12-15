// Package segment owns the frozen, non-serving Phase 7 target lexical segment
// contract. Readers and writers are implemented in Phase 7D; these constants
// prevent the codec from silently selecting a physical format.
package segment

const (
	MagicString       = "MYCLLEX1"
	FooterMagicString = "MYCLLXF1"
	FormatVersion     = uint16(1)
	TargetRoot        = "search/lexical-target"
	ByteOrder         = "LITTLE_ENDIAN"
	ChecksumAlgorithm = "SHA-256"

	HeaderBytes         = uint16(64)
	FooterBytes         = uint16(64)
	DirectoryEntryBytes = uint16(80)
	SectionAlignment    = uint64(8)
	PostingBlockSize    = uint32(128)

	MaximumSegmentBytes          = uint64(2 << 30)
	MaximumSectionBytes          = uint64(1 << 30)
	MaximumSections              = uint16(32)
	MaximumDocuments             = uint32(1 << 24)
	MaximumLexicalFields         = uint32(1 << 16)
	MaximumFieldsPerDocument     = uint32(4096)
	MaximumValuesPerField        = uint32(1 << 16)
	MaximumTokensPerDocument     = uint32(1 << 20)
	MaximumNormalizedTermBytes   = uint32(32 << 10)
	MaximumPostings              = uint64(100_000_000)
	MaximumPositions             = uint64(250_000_000)
	MaximumPositionsPerPosting   = uint32(1 << 20)
	MaximumUnsignedVarintBytes   = uint8(10)
	MaximumSourceValueBytes      = uint32(16 << 20)
	MaximumMutableDocumentBytes  = uint64(64 << 20)
	MaximumMappedSegmentBytes    = uint64(512 << 20)
	RequiredPrivateFileMode      = uint32(0o600)
	RequiredPrivateDirectoryMode = uint32(0o700)
)

type SectionID uint16

const (
	SectionDocuments        SectionID = 1
	SectionFields           SectionID = 2
	SectionDictionary       SectionID = 3
	SectionPostings         SectionID = 4
	SectionPositions        SectionID = 5
	SectionOffsets          SectionID = 6
	SectionForwardInventory SectionID = 7
	SectionStatistics       SectionID = 8
)

const (
	SectionFlagRequired = uint16(1 << 0)
)

var requiredSections = [...]SectionID{
	SectionDocuments,
	SectionFields,
	SectionDictionary,
	SectionPostings,
	SectionPositions,
	SectionForwardInventory,
	SectionStatistics,
}

var optionalSections = [...]SectionID{SectionOffsets}

func RequiredSectionIDs() []SectionID {
	return append([]SectionID(nil), requiredSections[:]...)
}

func OptionalSectionIDs() []SectionID {
	return append([]SectionID(nil), optionalSections[:]...)
}

type IteratorState string

const (
	IteratorBeforeFirst IteratorState = "BEFORE_FIRST"
	IteratorPositioned  IteratorState = "POSITIONED"
	IteratorExhausted   IteratorState = "EXHAUSTED"
	IteratorFailed      IteratorState = "FAILED"
)

type FailureClassification string

const (
	FailureCorrupt      FailureClassification = "CORRUPT"
	FailureIncompatible FailureClassification = "INCOMPATIBLE"
)
