# Phase 7D lexical target segment implementation

Status: Implemented as a non-serving immutable target

Authority: [`phase-7a-lexical-target-format-contract.md`](phase-7a-lexical-target-format-contract.md)
and [`phase-7-native-lexical-core-implementation-plan.md`](phase-7-native-lexical-core-implementation-plan.md)

Permanent golden:
`internal/search/lexical/target/testdata/target_segment_v1.json`

Implementation packages:

- `internal/search/lexical/codec`
- `internal/search/lexical/target`
- `internal/search/lexical/segment`

## Boundary

Phase 7D implements immutable `MYCLLEX1` files only. It does not publish a
serving manifest, change `RetrievalService`, replace legacy lexical search,
remove `search/lexical/` artifacts, or authorize Phase 8 cutover.

Published target files remain below
`search/lexical-target/<index-version-uuid>/<segment-uuid>.mycllex`. The low-level
publisher is not registered with generation orchestration. Phase 7F now applies
the configured replica-local encryption envelope before any generation manifest
references an artifact; see
[`phase-7f-lexical-generation-recovery-contract.md`](phase-7f-lexical-generation-recovery-contract.md). The writer
uses private temporary files, mode `0600`, private directories, file fsync,
full reopen/validation, native atomic no-replace rename and directory fsync.
Linux and macOS use their no-replace rename primitives; other platforms fail
closed rather than emulate publication unsafely. Cancellation removes
unpublished temporary files. Existing target files are never overwritten.

## Codec model

The codec model is field-aware and sorted by canonical lexical-field UUID bytes
then unsigned UTF-8 term bytes. Segment-local document ID zero remains reserved.
Postings are strictly ordered by local document ID and contain field length,
term frequency, and references to independent position and optional offset
streams.

The checked-in uncompressed reference codec stores deterministic separate
JSON arrays for dictionary, posting, position, offset and forward-inventory
records. It is an oracle only. The production codec uses bounded unsigned
varints, UUID bytes and delta coding. Tests require both codecs to reconstruct
identical canonical term/posting/occurrence and forward-inventory models.

Production postings are divided into independently decodable blocks of at most
128 postings. Every block records:

- first and last local document ID;
- posting count;
- maximum term frequency;
- minimum field length;
- exact encoded block length.

Document deltas restart at each block. Position deltas restart at value
boundaries. Offset start deltas also restart at value boundaries. Position and
offset records are independently bounded and referenced by exact offset/length
pairs.

## Section payloads

All section payloads have an internal version-one header and checked counts.
The outer file directory remains the Phase 7A 80-byte directory contract.

- `DOCUMENTS` stores local/stable document IDs, projection, owner kind/ID,
  domain, source revision and deletion flag. Phase 7D emits live records only.
- `FIELDS` stores stable lexical/source field IDs, exact index/search analyzer
  version IDs and compatibility fingerprints, position/offset flags, field
  length, and value ordinal/revision/token-count boundaries.
- `DICTIONARY` stores sorted field/term keys and exact posting-stream ranges.
- `POSTINGS` stores delta-coded independent blocks and occurrence-stream
  references.
- `POSITIONS` stores value-aware delta-coded positions.
- `OFFSETS` is present when any configured field emits offsets, including an
  empty checked stream when no token was emitted.
- `FORWARD_INVENTORY` stores per document/field/value field length and sorted
  term frequencies without source text.
- `STATISTICS` stores the domain and generation compatibility binding, live/field/term/
  posting/position/offset counts, per-field document/length totals, global
  union document frequency/term frequency, and per-field DF/TF. Phase 7D uses
  these values for exact reopen validation; ranking remains Phase 7E scope.

## Validation and readers

Open validates private permissions, identity/version/reserved bytes, footer and
whole-file checksum, directory order/bounds/non-overlap, required/unknown
sections, zero padding, every section checksum, every section-local codec, an
optional manifest-provided complete-file SHA-256, and cross-section bindings. Missing, malformed or corrupt content returns
`lexical target: corrupt artifact`. Unknown required sections, unknown versions,
or expected aggregate-binding mismatches return
`lexical target: incompatible artifact`. Neither permits partial evidence.

The current version-one implementation intentionally admits at most 64 MiB for
one in-memory build or reader, below the frozen 2 GiB file ceiling. A conservative
preflight estimate rejects builds before codec allocation when that working set
would be exceeded. This is a working-memory admission limit, not a format
change. It uses ordinary bounded reads and therefore does not use mmap. Larger compatible version-one files fail
with an admission error rather than being classified as corrupt or
incompatible. Phase 7F may add streaming/pinned readers without changing the
format.

Posting iterators implement `BEFORE_FIRST`, `POSITIONED`, `EXHAUSTED` and sticky
`FAILED` states. `Advance(target)` is monotonic and is a no-op when already at
or beyond the target. Cancellation enters sticky `FAILED`. Accessors are valid
only while positioned and return copies of occurrence data.

## Qualification boundary

Permanent tests pin complete file and section SHA-256 digests, compare reference
and production codecs, validate block bounds and iterators, exercise
corruption/incompatibility and permissions, verify isolated publication, and
seed fuzz tests for malformed/truncated/overflow inputs. These tests do not
claim production performance, ranking correctness, merge/recovery, serving
readiness or operational qualification.
