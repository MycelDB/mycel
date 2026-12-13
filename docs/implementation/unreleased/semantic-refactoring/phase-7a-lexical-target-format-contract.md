# Phase 7A lexical target format contract

Status: Frozen for target implementation version 1

Authority: Technical Design Baseline 2.1 and
[`phase-7-native-lexical-core-implementation-plan.md`](phase-7-native-lexical-core-implementation-plan.md)

Machine-readable contract:
`internal/search/reference/testdata/lexical_format_contract_v1.json`

Implementation constants:
`internal/search/lexical/segment/contract.go`

## Boundary

This contract defines the non-serving Phase 7 target lexical artifact. It does
not change the current lexical serving path, open or rewrite legacy
`search/lexical/` files, or add lexical execution to `RetrievalService`.

Target artifacts live only below `search/lexical-target/`. The root, magic and
format version are intentionally distinct from the legacy directory format.

## File identity

- Segment magic: `MYCLLEX1` (eight bytes).
- Footer magic: `MYCLLXF1` (eight bytes).
- Format version: unsigned little-endian `uint16`, value `1`.
- Fixed-width integers: little-endian.
- Variable integers: bounded unsigned varints, at most ten bytes.
- Segment-local document IDs: `uint32`; zero is reserved.
- Stable document, owner, projection, field, index-version and segment
  identities: canonical 16-byte UUID values.
- Section payload starts are aligned to eight bytes. Padding bytes are zero and
  are covered by the whole-file checksum.
- Normalized terms are UTF-8 byte strings. Dictionary order is unsigned
  lexicographic byte order over `lexical_field_id || term`.

The 64-byte header contains, in order:

| Offset | Width | Value |
|---:|---:|---|
| 0 | 8 | segment magic |
| 8 | 2 | format version |
| 10 | 2 | header size |
| 12 | 4 | flags; unknown set bits are incompatible |
| 16 | 16 | segment UUID |
| 32 | 16 | immutable index-version UUID |
| 48 | 2 | section count |
| 50 | 6 | zero reserved bytes |
| 56 | 8 | section-directory offset |

The 64-byte footer contains footer magic, version, footer size, zero reserved
flags, directory offset, directory length and a 32-byte SHA-256 digest of every
byte before the footer.

Each 80-byte directory entry contains section ID, flags, ordinal, offset,
length, item count, a SHA-256 digest of the exact section payload and zero
reserved bytes. Entries are sorted by `(section_id, ordinal)`. Offsets and
lengths must not overflow, overlap the header/directory/footer, overlap another
section, or exceed the declared limits.

## Sections

| ID | Name | Requirement | Contract |
|---:|---|---|---|
| 1 | `DOCUMENTS` | required | Stable logical document ID, owner kind/ID, projection ID, source revision and deletion state. |
| 2 | `FIELDS` | required | Stable lexical/source field IDs, analyzer-version bindings, value boundaries and field lengths. |
| 3 | `DICTIONARY` | required | Sorted field-aware term keys and bounded stream references. |
| 4 | `POSTINGS` | required | Delta-coded document IDs, term frequency, position/offset counts and independent 128-posting blocks. |
| 5 | `POSITIONS` | required | Delta-coded positions scoped to one lexical field and value; phrases cannot cross value or field boundaries. |
| 6 | `OFFSETS` | optional | UTF-8 source-byte start/end pairs. It is present when any configured field emits offsets. |
| 7 | `FORWARD_INVENTORY` | required | Per document/field/value field length and sorted term-frequency inventory sufficient to subtract and add corpus contributions without source text. |
| 8 | `STATISTICS` | required | Live-document, per-field document/length, term DF/TF, per-field DF/TF and BM25F union-DF values bound to generation compatibility. |

Unknown required sections are incompatible. Unknown optional sections may be
ignored only after their bounds and checksum validate. Missing known required
sections are corruption. Duplicate singleton sections are corruption.

No section stores authoritative source text. Forward inventories store normalized
term identity/frequency and value boundaries, not source values.

## Limits

Version 1 rejects input before allocation or decoding when any limit in the
machine-readable contract would be exceeded. Important ceilings are:

- 2 GiB segment file;
- 1 GiB section;
- 32 sections;
- 16,777,216 documents per segment;
- 65,536 lexical fields per index version;
- 4,096 fields per document;
- 65,536 values per field;
- 1,048,576 tokens per document or positions per posting;
- 32 KiB normalized term;
- 100,000,000 postings and 250,000,000 positions per segment;
- 16 MiB source value admitted to one analyzer invocation;
- 64 MiB transient logical-document representation;
- 512 MiB mapped segment admission, with ordinary bounded reads as fallback.

These are safety ceilings, not target operating sizes or performance claims.

## Posting blocks and iterators

Posting blocks contain at most 128 postings and are independently decodable.
Every block records first/last document ID, posting count, encoded byte lengths,
and the maximum term-frequency/field-length ingredients needed by later safe
bounds. Phase 7 exact evaluation does not rely on block maxima for correctness.

Iterators have four states: `BEFORE_FIRST`, `POSITIONED`, `EXHAUSTED` and
`FAILED`.

- `Next` from `BEFORE_FIRST` positions on the first value or becomes exhausted.
- `Next` from `POSITIONED` advances strictly; from `EXHAUSTED` it remains
  exhausted.
- `Advance(target)` is monotonic. If already positioned at or beyond `target`,
  it is a no-op that reports the current value. Otherwise it moves to the first
  document ID at or beyond `target` or becomes exhausted.
- Decode, checksum, overflow or cancellation errors enter sticky `FAILED` state.
- Accessors are valid only while positioned and never expose partially decoded
  values.

## Analyzer and logical-document compatibility

A generation compatibility record binds:

- index version and structural fingerprint;
- projection and lexical/source field identities;
- exact index/search analyzer version IDs and structural fingerprints;
- analyzer runtime contract and Unicode version;
- security-population identity, version and membership-policy fingerprint;
- domain/source revision and target format version.

The stable logical document UUID is derived from projection UUID, owner entity
kind and owner entity UUID. It does not include a display path or mutable label.
Repeated values retain explicit value ordinals so phrase matching cannot cross
value boundaries.

The accepted permissive wildcard source is a deterministic domain/entity-kind
UUID. It is valid only for a permissive schema and reads canonical dynamic data
references; it never falls back to legacy node `Content`, `Props`, display paths
or direct bucket traversal.

## Checksums, validation and failure classification

SHA-256 is used for each section and the complete pre-footer byte sequence.
Readers validate in this order:

1. file size and private permissions;
2. header magic/version/reserved bits;
3. footer bounds and whole-file checksum;
4. directory order, bounds and non-overlap;
5. required and unknown-section rules;
6. per-section checksums;
7. section-local counts, varints and identities;
8. aggregate binding and statistics compatibility.

Unknown versions, unknown required sections and aggregate-binding mismatches are
`INCOMPATIBLE`. Missing required sections, checksum failures, truncation,
overlap, malformed varints and count/offset overflow are `CORRUPT`. Both fence
the complete generation; neither permits partial evidence.

## Publication, recovery and permissions

Writers create private files with mode `0600` beneath directories with mode
`0700`. They write a private temporary file, fsync it, reopen and fully validate
it, atomically rename it, and fsync the containing directory before a manifest
may reference it. A manifest references only checksum-validated immutable files.

Manifest publication is conditional on the same index version, security
population, source fence and predecessor generation observed at build start.
Readers pin the manifest and all referenced files. Reclamation waits until pins
are released. Startup discards or quarantines unpublished temporary files;
missing or invalid referenced files fence the complete generation for rebuild.

When storage encryption is configured, the immutable file is encrypted by the
replica-local storage envelope. AAD binds space, domain, index version,
generation and segment identities. Keys, plaintext source values and local paths
never appear in manifests or diagnostics.

Phase 7 does not delete, migrate or reinterpret files below `search/lexical/`.

## Development reference baseline

[`baselines/phase7a-legacy-lexical-development-arm64.json`](baselines/phase7a-legacy-lexical-development-arm64.json)
records five allocation, byte and latency samples for the existing 10,000-document
broad-term reference benchmark at source revision `af6498a3`. It is explicitly a
development-only legacy-path baseline: it did not exercise `MYCLLEX1`, was not
run on an isolated qualification host, changes no serving authority, and makes
no production performance or Phase 7 target qualification claim.
