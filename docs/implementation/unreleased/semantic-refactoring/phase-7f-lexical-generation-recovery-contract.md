# Phase 7F lexical generation and recovery contract

Status: Implemented on `refactor_retrieval_phase7`

Authority: [Phase 7 implementation plan](phase-7-native-lexical-core-implementation-plan.md),
[Phase 7D target segment contract](phase-7d-lexical-target-segment-contract.md),
and [Phase 7E ranking/statistics contract](phase-7e-lexical-ranking-statistics-contract.md).

## Boundary

Phase 7F manages replica-local, non-serving target generations. Logical indexes,
immutable index versions, source revisions and security-population bindings
remain authoritative replicated state. Segment files and generation manifests
remain rebuildable local projections.

Implementation package: `internal/search/lexical/merge`.

## Mutable buffering and merge

Mutable buffers enforce admitted document, byte, age and source-revision-lag
limits. Freezing returns canonical stable-UUID order and resets the buffer.
Oversized documents fail before publication.

Immutable snapshots merge without source reanalysis. The latest source revision
for a stable document wins. Revision-bound deletion overlays remove only a
version at or below the overlay revision. Posting, occurrence and forward-
inventory local IDs are remapped and statistics are recomputed from inventories.

Size-tier selection chooses the smallest tier with the configured fan-in,
orders candidates by bytes then stable segment UUID, and never mixes tiers.

## Manifest

Manifest format version 1 binds:

- generation and index-version UUIDs;
- the complete target compatibility binding and source revision;
- predecessor digest;
- sorted immutable segment references;
- artifact and plaintext SHA-256 digests;
- artifact byte lengths and encryption-envelope state;
- exact aggregate statistics;
- a deterministic plaintext-content generation digest;
- the canonical physical manifest digest.

A generation may reuse an older immutable segment only when its structural,
document-plan, domain and security-population bindings match and its source
fence is at or before the manifest source fence. Aggregate statistics are bound
to the manifest fence.

Publication validates every referenced artifact and recomputes aggregate
statistics before writing the manifest. A predecessor digest is mandatory for
replacement and stale writers receive `lexical merge: predecessor changed`.

The commit sequence is:

1. write the private temporary manifest;
2. fsync it;
3. atomically rename without replacement;
4. fsync the manifest directory;
5. write and fsync a private temporary `CURRENT` pointer;
6. atomically replace `CURRENT`;
7. fsync the index directory.

The `CURRENT` rename is the generation commit point. A durable manifest without
a durable current pointer is unpublished and is removed during recovery.

## Encryption envelope

`Store.PublishSegment` builds target bytes in bounded memory and, when at-rest
encryption is enabled, encrypts them through the existing MycelDB envelope
service before the immutable artifact is published or referenced by a
manifest. Envelope AAD binds the index version, segment UUID, structural and
document-plan fingerprints, domain, security-population identity/version, and
membership-policy fingerprint.

The manifest retains both ciphertext-artifact and plaintext-target SHA-256
digests. Its content digest excludes randomized envelope bytes and therefore
remains stable across equivalent encrypted rebuilds; the physical manifest
digest still authenticates the exact local artifacts and predecessor. Encrypted
artifacts cannot be reopened without the configured key
provider. Plaintext artifacts in an encrypted store, envelope/manifest state
mismatch, authentication failure, or checksum mismatch fail closed.

## Readers and reclamation

Pinning opens and validates the complete current generation before incrementing
the manifest pin. Replacement publication does not invalidate pinned readers.
Reclamation retains all current and pinned manifests and all segments they
reference. Obsolete manifests and unreferenced segments are deleted only after
the last pin is released, followed by directory fsync.

## Recovery

Startup removes temporary files, strictly decodes `CURRENT`, validates its
manifest and every required segment, and fences the complete generation on any
missing, corrupt, incompatible or undecryptable artifact. It then removes
unpublished manifests and unreferenced segments.

Snapshot plus committed-journal replay is idempotent at the orchestration
boundary. Physical checkpoints never advance past the durable source revision.

## Failure evidence

Tests cover stale predecessors, manifest and current-pointer crash boundaries,
no-overwrite publication, cold reopen, pinned-reader reclamation, orphan
cleanup, encrypted reopen, source-free merge, deletion overlays, mutable-buffer
limits and deterministic size-tier selection. Race qualification covers
concurrent pin/publication/reclamation paths.
