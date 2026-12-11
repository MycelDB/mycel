# Phase 4 embedding sets and authoritative vector storage implementation plan

Status: Complete; approved under [`phase-4-exit-review.md`](phase-4-exit-review.md)

Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.0, sections 2–6, 8 and 26, plus ADR-SR-001/002/004/005/008/010/011

## Outcome and boundaries

Phase 4 delivers independently addressable embedding sets and authoritative
Float32 vectors. Managed generation, external workers and direct caller uploads
converge on one source-preconditioned set publication protocol. Embedding metadata,
logical vector bytes and the corresponding `ChangeBatch` participate in the owning
consistency domain's authoritative transaction substrate. Search indexes remain
optional access paths and are not introduced by this phase.

This phase registers `EmbeddingService` and `DerivedDataService` only after every
method, resumability contract, authorization check and structured failure is
functional. Existing semantic search and maintenance remain operational through
the transitional stack. Phase 4 does not register `RetrievalService`, introduce
HNSW or replacement lexical indexes, or switch existing semantic reads to the new
vector store.

Public sequencing remains `mycel-api` → generated daemon bindings → daemon → Go
SDK → Rust SDK → Console → Mycel Lab. Every tranche must preserve existing graph,
schema, catalog, inference and semantic behavior.

## Delivery tranches

### Tranche 4A — Public contracts and generated bindings

Add additive target contracts under `mycel.client.v1`:

- `embedding.proto`: set create, resumable batch put, finalize, publish, abort,
  get/list/export/delete and atomic single-vector replacement;
- `derived_data.proto`: missing/stale work discovery, authorized source snapshots,
  publication against opaque source evidence and resumable invalidation streams;
- Phase 4 capability enum values for embedding-set and derived-data read/write
  operations.

Contract rules:

- all resource IDs, page tokens, publication tokens, source-snapshot tokens,
  revision tokens and cursors are opaque;
- clients never construct, parse, compare or order opaque evidence;
- raw vectors cross the API only as exact little-endian IEEE-754 Float32 bytes;
- vector-bearing requests and responses never expose replica-local segment IDs,
  slots, paths or physical locations;
- every mutation has an idempotency key, and vector batches additionally have a
  stable batch ID plus caller-supplied SHA-256 canonical-content digest;
- set and batch progress uses domain revisions rather than Raft indexes;
- JavaScript-visible revisions, generations, counts, byte totals and stream
  sequences remain represented as opaque decimal strings by Console adapters;
- source values and vectors are forbidden from tokens, errors, diagnostics and
  logs;
- list and stream continuation evidence is request-, scope-, read-context- and
  current-security-bound;
- existing legacy semantic RPCs remain available during the transitional period.

Extend descriptor assertions for every Phase 4 service, RPC, request/response,
stream shape, idempotency field, pagination field, capability and exact Float32
byte contract. Regenerate daemon, Go and Rust bindings without hand edits.

Implementation status: complete. The additive API contracts, Phase 4 capability
enums and descriptor assertions are green. Go and Rust bindings are regenerated
from `mycel-api`; the daemon API pin is aligned. The services remain intentionally
unregistered until Tranche 4E is complete.

### Tranche 4B — Numerical contract and logical set model

Packages:

- new `internal/embedding/model`
- new `internal/embedding/numerical`
- `internal/catalog/model`
- deterministic reference fixtures under `internal/search/reference`

Implement:

- stable embedding-set, embedding-instance, batch and work-epoch identities;
- lifecycle `BUILDING -> READY -> PUBLISHED -> SUPERSEDED`, with `BUILDING` or
  `READY` abortable and published/superseded contents immutable;
- uniqueness of owner/definition-version/generation, set/instance key and stable
  embedding identity;
- single-cardinality zero-or-one and multiple-cardinality zero-or-many, including
  valid finalized empty multiple sets;
- exact Float64-to-Float32 round-to-nearest, ties-to-even conversion after pinned
  preprocessing and before validation, hashing, storage or scoring;
- rejection of NaN, infinity, Float32 overflow, dimension mismatch,
  incompatible spaces, invalid normalization and zero vectors where forbidden;
- preservation of finite subnormals and signed-zero bytes;
- canonical ascending-dimension Float64-FMA cosine, squared-L2 and inner-product
  reference kernels, higher-is-better score orientation, bounded cosine clamp,
  inclusive thresholds and stable logical-identity tie ordering.

No provider call, scan or physical storage operation is permitted in deterministic
apply or publication-critical graph locks.

Implementation status: foundation complete. Stable set/instance/batch/work-epoch
models, lifecycle/cardinality validation, canonical content digests, accepted
Float64-to-Float32 conversion, numerical validation and canonical scalar metric
kernels are implemented and tested. Catalog registration now rejects numerical
contracts that do not preserve finite subnormals and signed-zero bytes. The model
is not yet attached to the authoritative transaction family.

### Tranche 4C — Authoritative vector segments and read handles

Packages:

- new `internal/embedding/storage`
- new `internal/embedding/vectorstore`
- storage integration in `internal/graph/storage`

Implement homogeneous pools per exact embedding type with:

- 4 KiB versioned headers;
- little-endian dense Float32 components;
- 64-byte-aligned padded fixed-width slots;
- approximately 1 MiB CRC32C data blocks;
- whole-segment SHA-256 manifests;
- 256 MiB target segments and a 1 GiB hard segment ceiling;
- checked offset/length arithmetic;
- a durable logical embedding-ID-to-replica-local-location table separate from
  numerical bytes.

Initial storage APIs provide snapshot-pinned read handles, exact ID and batch
retrieval, streaming scans and read-only views valid only until handle close.
Physical segment IDs and slots are replica-local, never replicated and never
public. Existing legacy `KEMBSEG2` or semantic vector files are not opened as the
replacement format and do not establish migration authority.

Implementation status: foundation complete. The replacement store now has 4 KiB
versioned/checksummed headers, exact little-endian Float32 slots, 64-byte padding,
bounded CRC32C blocks, SHA-256 manifests, committed manifest watermarks,
fail-closed startup verification, uncommitted-tail truncation, homogeneous segment
rollover and snapshot-pinned logical read handles. Transaction-family integration
is complete in Tranche 4D, and durable location-table publication, bounded
snapshot/install, backup capture and compaction are complete in Tranche 4F.

### Tranche 4D — Bounded authoritative vector transactions and Raft

Packages:

- `internal/graph/service`
- `internal/graph/storage`
- `internal/graph/journal`
- `internal/clustering/consensus`

Add vector metadata, vector bytes and location mappings as participating families
in the Phase 1 authoritative transaction protocol:

1. validate against committed set, definition, type, quota and source state;
2. append hidden vector bytes, metadata and mapping records;
3. sync every participating family;
4. append and sync one checksummed authoritative transaction commit record;
5. publish one domain revision and one visible commit watermark.

Raft commands carry only logical identities, set ID, batch ID, SHA-256 canonical
content digest, dimensions and raw Float32 bytes. Physical placement remains local
and replayable. Admission occurs before proposal and enforces:

- 4 MiB default and 8 MiB hard serialized command size;
- 256 default and 1,024 hard vectors per command;
- 8,192 dimensions and 32 KiB raw bytes per vector;
- eight pending vector proposals per partition by default;
- stable `RESOURCE_EXHAUSTED` reasons without consuming a domain revision.

Deterministic apply has no wall-clock timeout. Rejected commands consume no domain
revision. Replaying the same command or batch identity returns its original
revision and progress. Conflicting batch identities, digests, instance keys or
payloads fail closed without partial writes.

`ChangeBatch` records logical set publication/supersession/abort/delete events but
never duplicates raw vectors or physical locations.

Implementation status: authoritative transaction foundation complete. Graph store
manifest version 4 adds an embedding metadata/mapping family and opens one
replica-local `MYCLVEC1` pool per consistency domain. Set metadata, exact type
descriptors, batch metadata, instance metadata, exact vector-byte references,
replica-local mappings and one vector-free logical `ChangeBatch` now commit under
one checksummed domain transaction record and visible revision. Vector manifests
checkpoint before the shared commit; committed references are reverified against
exact bytes, set/type contracts and mappings during restart. Same command or batch
replay returns the original domain revision, while conflicting batch, instance,
key, digest or type identities consume no revision. Direct, WAL and Raft apply
produce equivalent logical state while choosing independent physical placement.
Admission enforces the 4/8 MiB command, 256/1,024 vector, 8,192-dimension,
32 KiB-vector and eight-pending-proposal boundaries with stable
`RESOURCE_EXHAUSTED` reasons. The temporary authoritative-embedding Raft snapshot
fence was removed only after Tranche 4F added vector-family transport,
installation and validation; Raft compaction still advances only after successful
durable state-machine snapshot creation.

### Tranche 4E — Set lifecycle, publication and derived-data APIs

Packages:

- new `internal/embedding/service`
- `internal/derived/dependency`
- `internal/daemon/api/client`
- `internal/daemon/app`

Implement the common set protocol:

- create captures owner, exact definition version/type fingerprint, origin,
  generation, source snapshots, work epoch, expected count and an opaque
  publication precondition;
- batch put validates dimensions, numerical contracts, source references, stable
  identities, canonical digest and quotas, then returns durable resumable
  progress;
- finalize validates cardinality, expected count, unique keys and complete set
  digest and freezes the set as `READY`;
- publish revalidates owner, definition/version, source revisions, upstream
  validity, work epoch, current publication and generation ordering in one
  authoritative commit, atomically publishes the new set and supersedes the old;
- abort commits an authoritative tombstone; elapsed time alone never deletes
  authoritative `BUILDING` data;
- delete requires no active publication or retained snapshot/dependency reference;
- atomic single-vector replacement performs equivalent validation and publication
  without exposing an intermediate searchable state.

Initial limits are 32 active `BUILDING` sets and 1 GiB total unfinalized bytes per
explicit authorization/accounting scope, with a 1 GiB default and 4 GiB hard
single-set limit. Exhaustion blocks embedding ingestion, never ordinary graph
writes.

`DerivedDataService` exposes authorized missing/stale work, returns source values
at one fixed snapshot with an opaque publication token, publishes an already
finalized set against that evidence and streams current-security-bound
invalidations. Raw source values never enter cursor tokens, durable work evidence,
errors or diagnostics. `MYCEL_MANAGED`, `EXTERNAL` and `EITHER` definitions use the
same correctness path; leases reduce duplicate work but are not publication
authority. For `EITHER`, the first valid publication for a work epoch wins.

Thin authenticated adapters are added, but neither service is registered until
all Phase 4 RPCs and structured errors are complete.

Implementation status: complete. The embedding lifecycle covers create,
resumable batch upload, complete-set digest finalization, atomic
publish/supersede, abort, delete, retained reads, opaque revision/publication and
pagination evidence, exact export, and atomic single-vector replacement. It
revalidates immutable definition/type contracts, source revisions, generation
ordering, current-security overlays, quotas and commit-time authorization fences.
Atomic replacement is one authoritative transaction across the published set,
prior supersession, batch metadata, exact vector bytes, mappings and vector-free
change events, with direct/WAL/Raft equivalence tests. `DerivedDataService`
discovers revision-pinned missing/stale/invalid work, returns current-security-
bound fixed source snapshots, validates opaque work/source evidence before
publication, and streams resumable filter- and security-bound invalidations from
authoritative change batches without source values in tokens or diagnostics.
Both authenticated services use the exact capability registry names, principal-
scoped idempotency, persistent purpose-separated token keys and server-derived
security evidence, and are registered together only when both modules construct
successfully.

### Tranche 4F — Recovery, snapshots, backup/restore and compaction

Add authoritative vector families to restart, Raft snapshot/install and user
backup/restore:

- graph snapshot manifests bind the transaction watermark, committed vector-batch
  watermark, segment lengths/digests, block checksums and location-table boundary;
- snapshot transfer uses 4 MiB default chunks with a 16 MiB hard ceiling,
  persists verified progress and resumes at verified boundaries;
- installation remains bounded-memory and rate-limited;
- a replica remains unready until every committed transaction, segment, block,
  mapping and watermark validates;
- missing or corrupt committed bytes/mappings fail closed as authoritative data
  loss; corrupt uncommitted prepared bytes remain invisible and reclaimable;
- backup/restore preserves one complete committed watermark across graph, schema,
  dependency, embedding metadata and vector families;
- compaction copies live/retained vectors, syncs replacements, conditionally
  publishes new mappings and retains old mappings/files until pinned readers and
  snapshots release them;
- crash before mapping publication leaves reclaimable orphan output; crash after
  publication recovers the new mapping.

Raft log compaction cannot pass a vector batch until a durable snapshot covers it.
Vector segments are authoritative and cannot be discarded or rebuilt like index
artifacts.

Implementation status: complete. Graph Raft snapshot format 9 binds the domain
transaction watermark, vector-batch watermark, exact set/batch/instance state,
location-table boundary and `MYCLVEC1` segment manifests. Vector payloads are
captured and verified in 4 MiB chunks with a 16 MiB ceiling. Installation writes
and syncs one chunk at a time, persists verified progress, resumes only at verified
chunk boundaries, defaults to a 64 MiB/s recovery limit and leaves the replica
unready until the complete logical and physical embedding snapshot validates.
Oversized Raft `MsgSnap` envelopes are also split into checksummed 4 MiB backend
chunks, staged one verified chunk at a time and rate-limited without blocking the
Raft ready loop. Snapshot restore replays logical embedding transactions into fresh replica-local
placement and verifies exact vector hashes before atomic store replacement.

The durable `locations.json` table publishes checksummed compaction generations
without changing domain revisions. Recovery applies those replica-local overrides
to original transaction references, so a crash after table publication recovers
new placement while output created before publication remains reclaimable.
Compaction rewrites every live or retained mapping, checkpoints replacement
segments, conditionally publishes only if mappings are unchanged, and defers old
segment reclamation while read handles pin them. User backup staging includes
segment manifests, exact vector files and the location table under the existing
quiesced complete-data snapshot, and restore startup validates them fail closed.
The previous authoritative-embedding snapshot fence is removed.

### Tranche 4G — Managed generation and schema backfill execution

Connect the Phase 3 backfill and managed-inference foundations:

- embedding backfill workers retain exact lease owner/generation and partition
  leadership fencing;
- workers obtain authorized fixed source snapshots outside Raft apply, reserve
  inference budget/attempts through `internal/inference`, invoke providers only
  after durable provider-start fencing, validate/convert output and publish
  through the common set path;
- ambiguous provider outcomes never publish speculative vectors;
- external workers receive no managed credentials and use the same source and
  publication preconditions;
- stale source or upstream derived data rejects publication without mutating the
  current set;
- a successful publication checkpoints/completes the corresponding durable
  backfill action idempotently;
- restart, lease expiry and leader failover resume from committed set/batch and
  backfill progress without duplicate provider effects for the same attempt ID.

Only embedding generation and authoritative set publication execute here. Physical
search indexes and replacement retrieval execution remain Phase 5.

Implementation status: complete. The Phase 3 leased schema worker now dispatches
embedding actions while preserving exact lease owner/generation, expiry and local
partition-leader fences before source reads, provider access and every embedding
commit. Managed workers discover current missing/stale/invalid work, obtain one
authorized fixed source snapshot, render definition-ordered provider input without
persisting source values, and create a deterministic `BUILDING` set through the
common source-preconditioned lifecycle. Managed inference attempts use stable
request/attempt identities, authoritative budget admission and provider-start
fencing. A successful embedding response must durably put and finalize exact
Float32 bytes before the attempt can become `SUCCEEDED`; persistence failure is a
known failed attempt, while post-start uncertainty remains `AMBIGUOUS` and cannot
publish. Publication then reissues current-security-bound source evidence and uses
the same atomic publish/supersede path as external workers.

Checkpoints persist only bounded identities and digests, never source values or
vectors. Restart, lease reclaim and leader failover reuse committed sets, batches
and attempt IDs; a finalized set with durable successful attempt evidence resumes
publication without another provider call. Definitive failures advance to a new
budgeted retry attempt while retaining the same empty building set, and changed
source/publication obligations abort obsolete non-published sets before continuing.
Derived work generation now allocates after every retained generation,
so interrupted, competing `EITHER`, and external publication paths preserve
monotonic generation ordering. External-only schema backfills remain durably
running until common-path publication satisfies all work, without receiving
managed credentials. Focused derived, inference, embedding, schema, daemon and
server suites are green; physical index or replacement retrieval work is not
introduced.

### Tranche 4H — SDKs, Console and Mycel Lab

Go and Rust SDKs:

- native Float32 builders and exact little-endian byte import/export;
- explicit checked Float64 convenience conversion only where documented;
- resumable bounded batch upload helpers preserving caller requests and stable
  batch identities/digests;
- set builders, source/publication preconditions, export streams and typed
  obsolete/source-precondition errors;
- repeated-page-token and repeated-cursor rejection;
- no helpers that construct, parse, compare or order opaque server evidence.

Console:

- feature-oriented embedding-set inspection, upload/finalize/publish/abort/export
  and deletion workflows;
- explicit review for publish, abort and delete;
- Tauri retains opaque evidence and handles raw vector bytes outside browser
  persistence and diagnostics;
- all JavaScript-visible revisions, generations, counts and byte totals are
  decimal strings;
- no physical locations, structural fingerprints, source-snapshot tokens or
  publication tokens are exposed to TypeScript.

Mycel Lab:

- non-destructive contract scenarios for set lifecycle/idempotency, source-stale
  publication rejection, restart/replay, bounded snapshot/rejoin and client
  operability;
- exact source/image provenance, bounded/redacted artifacts and clean-source
  qualification;
- destructive multi-node failover, backup/restore and compaction runs remain
  separately approval-bound and require `--confirm-destructive`.

Implementation status: complete. Go and Rust SDKs now provide exact Float32
encoding/decoding, explicitly checked Float64 conversion, canonical digests,
deterministic replay-safe bounded batches, resumable uploads, request-preserving
pagination, validated export/invalidation streams and opaque evidence handles.
Console exposes the capability-gated set lifecycle through narrow Tauri commands;
raw vector bytes and publication/source evidence stay outside browser state,
JavaScript-visible integers remain decimal strings, and publish, abort and delete
require explicit review. Mycel Lab provides four clean-source, bounded and
redacted non-destructive scenarios covering lifecycle/idempotency, recovery,
snapshot/rejoin and client operability. All four scenarios passed against the
published revisions recorded in [`phase-4-exit-review.md`](phase-4-exit-review.md).

## Storage and publication invariants

- Embedding metadata, authoritative vector bytes, mappings and `ChangeBatch`
  commit atomically with one domain transaction revision.
- Public revisions are domain transaction revisions, never Raft indexes.
- Rejected commands consume no revision; replay returns the original revision.
- Uncommitted prepared bytes and mappings remain invisible.
- Physical placement is replica-local and never part of Raft or public identity.
- A set becomes searchable only after one atomic publication commit; readers never
  observe mixed generations.
- Finalized set contents are immutable. Failed replacement leaves the prior
  publication intact.
- Older generations cannot overwrite newer published generations.
- Source and upstream freshness preconditions are revalidated at publication.
- No provider call, remote catalog call, graph scan, segment compaction or index
  work occurs in deterministic apply.
- Ordinary deletion remains revisioned MVCC data. Current security invalidation
  and erasure exclude affected vectors from every snapshot immediately.
- Time alone never deletes authoritative `BUILDING` data.
- Snapshot/restore preserves one complete committed watermark across all
  authoritative families.
- Unknown or corrupt authoritative formats fail closed. No migration guesses an
  embedding type, definition, source or vector-space relationship.

## Migration

- Inventory legacy semantic records and vector files without opening them as the
  replacement authoritative format.
- Automatically migrate only records with an unambiguous owner, definition/type,
  dimensions, numerical contract, source revision and generation relationship.
- Convert accepted values once to the Phase 4 Float32 contract and publish through
  normal set transactions with deterministic identities and audit evidence.
- Ambiguous provider/model/type, source, preprocessing, generation or publication
  relationships remain explicit operator blockers.
- Existing semantic search stays on the transitional store until Phase 5 has a
  qualified replacement retrieval path; Phase 4 migration must not silently
  switch reads or delete legacy vectors.

## Executable acceptance

### API and bindings

```sh
make -C mycel-api format
make -C mycel-api test
MYCEL_API_ROOT=../mycel-api ./mycel/scripts/generate-proto.sh
MYCEL_API_ROOT=../mycel-api ./mycel-go-sdk/scripts/generate-proto.sh
make -C mycel-rust-sdk generate
```

### Daemon focused suites

```sh
cd mycel
GOWORK=off go test ./internal/embedding/... ./internal/derived/... ./internal/graph/storage ./internal/graph/service ./internal/daemon/api/client ./internal/clustering/consensus
GOWORK=off make test
git diff --check
```

Required coverage includes:

- set lifecycle, cardinality and completed empty multiple sets;
- batch/command replay and conflicting duplicate identities/digests;
- concurrent publishers, `EITHER` work-epoch races and obsolete generations;
- source changes after worker read and upstream invalidation;
- exact byte preservation through Raft replay, restart, snapshot/rejoin,
  backup/restore and compaction;
- every command/count/dimension/set/quota/backpressure boundary and stable reason;
- crash before/after commit and before/after location-map publication;
- leader failover during `BUILDING` and interrupted upload resume/abort;
- malformed/truncated/unknown segments and fail-closed readiness;
- pinned handle survival through compaction and rejection after close;
- Float32 conversion, signed zero, subnormals, normalization, zero vectors,
  cancellation and maximum dimensions;
- canonical score, threshold and identity/tie equivalence on AMD64 and ARM64;
- SDK upload/export/idempotency/pagination helpers;
- Console evidence isolation and destructive-action review;
- Lab non-destructive Phase 4 contract evidence.

### Cross-repository

Run every repository's documented non-destructive validation after generated
alignment. Serial `GOWORK=off make test` remains authoritative for Mycel. Do not
run destructive Compose/k3d qualification without separate explicit approval,
immutable image digests, dedicated artifact roots and cleanup intent.

## Exit criteria

- `EmbeddingService` and `DerivedDataService` are fully functional, registered and
  usable through the daemon, both SDKs and the compatibility-pinned Console;
- managed, external and caller-uploaded vectors share one preconditioned
  authoritative publication path;
- set state, vector bytes, mappings and change records are atomic at one domain
  revision;
- exact Float32 bytes survive replay, restart, snapshots, backup/restore and
  compaction;
- source-stale, obsolete-generation, incompatible-type and quota failures are
  structured, fail closed and leave the prior publication intact;
- embedding schema backfills execute with lease, leadership, attempt and source
  fencing;
- existing semantic search remains functional and no replacement retrieval/index
  service is enabled early;
- clean-source non-destructive qualification is green and the Phase 4 exit review
  is recorded before Phase 5 begins.
