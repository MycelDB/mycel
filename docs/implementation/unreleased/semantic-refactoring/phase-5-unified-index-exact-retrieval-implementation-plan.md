# Phase 5 unified index catalog and exact vector retrieval implementation plan

Status: In progress

Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.0, sections 1–10, 18–23, 25–27 and 29–32, plus ADR-SR-001/002/004/005/008/010/011

## Outcome and boundaries

Phase 5 delivers replicated logical vector-index definitions and versions,
replica-local Flat exact generations, bounded maintenance, snapshot-complete exact
vector read views and production-functional typed-vector and managed
natural-language retrieval.

This phase does not add HNSW, lexical retrieval, Search Profiles, hybrid fusion or
a replacement GQL `SEARCH` execution path. Those remain Phases 6–10. Existing
semantic search remains available during the transition. `RetrievalService` is
registered only when every advertised Phase 5 vector operation, coverage policy,
security check, structured failure and continuation contract is functional.

Public sequencing remains `mycel-api` → generated daemon bindings → daemon → Go
SDK → Rust SDK → Console → Mycel Lab. Every tranche preserves Phase 1–4 graph,
schema, catalog, inference, embedding, snapshot and compatibility behavior.

## Current implementation audit

### Reusable foundations

- `internal/graph/storage` owns the authoritative transaction log, retained graph
  and embedding versions, current security invalidation/erasure overlays,
  committed change batches and snapshot/recovery boundary.
- `internal/embedding/storage` provides exact authoritative Float32 bytes,
  snapshot-pinned mapping handles, stable scan ordering, compaction pinning and
  canonical storage validation.
- `internal/embedding/numerical` provides the accepted canonical scalar cosine,
  inner-product and squared-L2 kernels and numerical validation.
- `internal/embedding/service` and `internal/derived/service` provide immutable
  type/definition/set evidence, freshness/source validation and common
  publication semantics.
- `internal/inference/service` owns exact profile/route/authorization/budget,
  provider-start fencing, attempt evidence and conservative ambiguity.
- `internal/projection` already provides replicated definitions, desired
  frontiers, local checkpoints, fencing, replica status, source replay,
  checksummed artifact manifests and compare-and-swap publication.
- `internal/query/logical`, `internal/query/physical` and
  `internal/query/execution` provide neutral planning/execution package
  boundaries that can host vector operators without coupling them to the daemon
  API.
- `internal/daemon/api/client/query_service.go` already rejects retrieval-backed
  read-write execution with structured reason
  `TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED` before side effects.
- `internal/search/reference` contains exact numerical, coverage-policy and GQL
  retrieval fixtures that remain permanent references.

### Remaining Phase 5 functionality

- `internal/projection` has generic control primitives but no vector-index
  materializer or shared storage-maintenance scheduler.
- No Flat index generation format, generation manifest, online build/catch-up or
  activation coordinator exists.
- Embedding read handles currently pin the latest mapping table; Phase 5 needs a
  coherent data-revision/set-membership/security view above that handle.
- No neutral vector exact-search, delta-search, rerank, candidate-set,
  aggregation or Top-K operators exist.
- No replacement retrieval planner/service, managed query-embedding execution,
  retained continuation state or retrieval-specific authorization finalization
  exists.
- Go/Rust SDK, Console and Lab have no Phase 5 client/qualification surfaces.

## Fixed implementation decisions

- Logical index definitions, immutable versions, active pointers and
  security-population versions are authoritative consistency-domain catalog
  records and participate in the existing graph transaction substrate. They are
  not stored only in replica-local projection state.
- Replica-local generation definitions, desired frontiers, checkpoints and
  status reuse `internal/projection`. Physical Flat files and manifests remain
  rebuildable and outside authoritative transaction families.
- The initial catalog creates one homogeneous population per domain only when
  current policy proves all-or-none domain access. Fine-grained or mixed ACL
  populations use authorized-ID-first exact authoritative fallback or fail
  closed. Partitioning is never accepted as authorization evidence.
- Flat generation identity is stable logical metadata; local file/segment/offset
  details never enter public, Raft or idempotency identities.
- Exact retrieval always canonically scores authoritative Float32 bytes. Flat
  generations are candidate/access artifacts, not alternative vector authority.
- `INDEX_ONLY`, `SNAPSHOT_COMPLETE` and `WAIT_FOR_INDEX` remain independent of
  `EXACT`, `APPROXIMATE` and `AUTO`. Phase 5 supports exact execution; an
  unsupported approximate requirement fails explicitly.
- `SNAPSHOT_COMPLETE + EXACT` either proves complete eligible published-vector
  coverage within all budgets or returns a structured failure. It never silently
  becomes `INDEX_ONLY` or approximate.
- Natural-language continuation invokes the provider once. Bounded retained
  server cursor state owns the ephemeral query vector and final order; tokens
  contain only opaque handles/binding digests. If state cannot be retained, no
  resumable cursor is returned.
- Provider, graph scan, physical build, validation, compaction and catch-up work
  never occurs inside deterministic Raft apply or graph publication-critical
  sections.

## Delivery tranches

### Tranche 5A — Public contracts and generated bindings

Repositories:

- `mycel-api`
- generated daemon bindings under `mycel/internal/gen`
- `mycel-go-sdk/gen/go`
- `mycel-rust-sdk/crates/mycel/gen/rust`

Deliver:

- `mycel.common.v1` freshness, coverage, accuracy, partial-result, coverage-budget,
  fallback, metric and per-path revision-evidence contracts;
- `AdminIndexService` logical definition/version lifecycle and local generation
  inspection;
- the initial `AdminRetrievalMaintenanceService` inspect, validate, rebuild,
  compact, operation watch and cancellation contracts;
- vector-only `RetrievalService.ExecuteRetrieval` and `ExplainRetrieval`, with an
  exclusive text/typed-vector input and exact Float32 bytes;
- typed retrieval/limit/inference error details and stable Phase 5 reasons;
- index, retrieval, explain and retrieval-maintenance capabilities;
- descriptor assertions that reject early lexical/composed/Search Profile
  advertisement, client fingerprints and public physical locations.

The source contract may contain future maintenance operation envelopes needed for
one stable service family, but the daemon registers only operations that are
fully functional. `ExecuteSearchProfile` and `ExplainSearchProfile` are not
advertised in Phase 5.

Implementation status: complete. Source protobuf contracts are published at
`mycel-api` `406f5eabe899ca7918fb4f455a9278ff6c7bfbe9`; the additive daemon
error-reason registry extension is published at
`96193aec0800a2cadda987ff7b9cf8ede9a6b976`. Daemon, Go SDK and Rust SDK
generated bindings remain aligned because the extension changes no descriptors.

### Tranche 5B — Authoritative index and security-population catalog

Packages:

- new `internal/index/model`
- new `internal/index/service`
- `internal/graph/storage`
- `internal/graph/service`
- `internal/catalog/model`
- `internal/identity/service/principal`

Implement:

- stable index, version, partition, generation and security-population IDs;
- immutable structural fingerprints over membership, partitioning, type, metric,
  algorithm policy and population contract;
- index version lifecycle `PREPARING → ACTIVE → DEPRECATED → RETIRED → DELETED`;
- generated local lifecycle `BUILDING → CATCHING_UP → READY → SERVING →
  SUPERSEDED`, plus `FAILED`;
- optimistic opaque etags, principal-scoped idempotency and exact replay;
- one authoritative catalog transaction family covering definitions, versions,
  active pointers, population versions, dependency usage and logical operation
  intent with one domain revision and `ChangeBatch`;
- domain-homogeneous population derivation and fail-closed mixed/fine-grained ACL
  classification;
- retained historical catalog versions and snapshot/restore coverage.

Activation remains impossible until Tranche 5D proves one compatible READY
local generation for every existing non-empty logical partition. Rejected or
stale catalog commands consume no revision.

Implementation status: complete. `internal/index/model` and
`internal/index/service` now provide stable logical/local identities, canonical
fingerprints, opaque etags, lifecycle validation, exact principal-scoped replay,
immutable definition/type resolution, homogeneous population classification and
fail-closed fine-grained policy handling. The complete catalog aggregate is
persisted through the existing authoritative domain-schema family with a
versioned `index.catalog.change.v1` ChangeBatch, optimistic domain/catalog
preconditions, historical reads, restart and graph snapshot/restore coverage.
Ordinary grant/revocation changes authorization evidence without changing the
physical population contract. Unknown ChangeBatch versions/operations, corrupt
catalog values, stale etags and mixed/fine-grained populations fail closed.
Runtime construction is all-or-nothing through the internal Phase 5 index-catalog
holder; public API registration remains deferred to Tranche 5G. Validation passed
with serial `GOWORK=off make test` and focused index, identity, graph, schema and
daemon-app suites. Tranche 5C is next.

### Tranche 5C — Shared maintenance scheduler and Flat generation storage

Packages:

- new `internal/maintenance/scheduler`
- new `internal/index/storage`
- new `internal/index/flat`
- `internal/projection`
- `internal/daemon/runtime`

Implement:

- a bounded storage-maintenance scheduler with independent CPU, memory, I/O,
  concurrency and per-domain admission;
- work classes for build, catch-up, validation, rebuild, merge/compaction and
  authoritative-vector compaction;
- no provider or automation work on storage-maintenance permits;
- Flat generation files with versioned headers, bounded sections, checksums,
  logical embedding identities, type/population/configuration evidence and no
  duplicate authoritative vector bytes;
- crash-safe private build, validation, conditional manifest publication,
  predecessor pinning and orphan cleanup;
- projection definitions/frontiers/checkpoints/replica status for each logical
  version/partition/local generation;
- fail-closed startup for unknown/corrupt manifests and rebuildable-artifact
  quarantine without deleting authoritative data.

Implementation status: complete. `internal/maintenance/scheduler` now admits only
explicit storage work classes under independent global, per-domain, CPU, memory
and I/O ceilings; authoritative vector compaction uses the same scheduler and no
provider or automation work is admitted. `MYCLFLT1` generation files contain
strictly versioned/checksummed headers and sorted logical embedding UUIDs only,
with exact embedding-type, configuration, security-population and revision
evidence and no copied authoritative vectors. `internal/index/storage` performs
private durable builds, strict manifest/file validation, deterministic exact
replay, conditional local activation with rollback, active-generation fencing,
pinned predecessor retirement, orphan cleanup, restart recovery and durable
quarantine/fence evidence for corrupt active artifacts. Active generation
manifests participate in projection artifact and backup evidence without exposing
replica-local paths. Vector-index projection kind/definition/frontier/replica
status helpers are validated through the common registry and artifact publication
CAS path. The daemon constructs the Flat store and shared scheduler all-or-nothing;
public retrieval and maintenance API registration remains deferred. Focused race
suites, documentation checks and the authoritative serial `GOWORK=off make test`
pass. Two preceding full-suite attempts encountered transient Raft no-leader
failures in different existing daemon integration tests; each immediate focused
three-run rerun passed before the complete serial suite passed. Tranche 5D is
next.

### Tranche 5D — Online build, catch-up, activation and recovery

Packages:

- `internal/index/service`
- `internal/index/storage`
- `internal/projection`
- `internal/graph/journal`
- `internal/daemon/app`

Implement:

1. pin authoritative snapshot B and exact catalog/population contracts;
2. enumerate eligible published embedding instances at B;
3. build and validate a private Flat generation outside Raft apply;
4. replay committed logical changes after B idempotently;
5. publish a contiguous durable checkpoint without gaps or duplicates;
6. report READY only after configuration, integrity, population and revision
   validation;
7. atomically activate the replicated logical version only when every non-empty
   logical partition has qualifying readiness evidence;
8. transition compatible local generations to SERVING and retain predecessors
   for pinned readers/rollback.

Cover concurrent publication/supersession/deletion, partition moves, replay
repetition, crash before checkpoint, leader promotion without baseline, total
local generation loss, restart and snapshot installation. Exact fallback alone
never certifies first activation.

Implementation status: complete. The graph authority now captures exact eligible
published embedding UUID membership at a retained domain revision without reading
or copying authoritative vector bytes. Field partition values are converted to
stable typed digests so source values never enter artifacts, tokens, diagnostics
or logs. The leader-fenced index worker takes baseline B, validates contiguous
committed transaction changes through a target revision, falls back to a fresh
exact rebuild when the retained journal window has a gap, and performs all scans,
Flat writes, integrity validation and maintenance admission outside deterministic
Raft apply and graph publication-critical sections. Projection definitions,
frontiers, checkpoints and node status are published through deterministic
Raft-routed command identities and checkpoint CAS; a failed checkpoint rolls back
the local active mapping and exposes no partial generation.

Activation readiness is now concrete and fail-closed: every current non-empty
logical partition must have a compatible integrity-validated local READY
checkpoint and replica status at the current fencing epoch through the required
revision; empty partitions need no file and fallback alone cannot qualify first
activation. Successful build intents complete through the authoritative index
catalog transaction family, while replacement generations remain private until
publication, pinned predecessors remain available until readers drain, and local
states reconcile from READY to SERVING or SUPERSEDED as replicated lifecycle
state changes. Runtime corruption or total artifact loss is quarantined and
fenced before exact rebuild. Retire/delete intents wait for pins, restart
reconstructs projection evidence from validated manifests, promoted leaders
rebuild under a new fence, and snapshot reload only wakes background work rather
than performing physical work inline. Focused recovery, partition-move,
idempotent replay, stale-fence, checkpoint-rollback, pinning, corruption,
operation-completion, race, graph, storage and daemon-app suites pass. Two broad
daemon-app aggregate runs encountered existing transient Raft leader-change
failures in different Phase 3D integration tests; each focused failing test
passed three immediate reruns, followed by a successful authoritative serial
`GOWORK=off make test`. Documentation checks and
`git diff --check` also pass. Public retrieval and maintenance API registration
remains deferred.

### Tranche 5E — Exact operators, read views and coverage policies

Packages:

- new `internal/retrieval/model`
- new `internal/retrieval/service`
- new `internal/retrieval/security`
- `internal/query/logical`
- `internal/query/physical`
- `internal/query/execution`
- `internal/embedding/numerical`
- `internal/graph/service`

Implement:

- typed candidate sets bound to data revision, principal, current authorization
  revision and security population;
- `ResolveEmbeddings`, `VectorExactSearch`, `VectorDeltaSearch`,
  `VectorRerank`, candidate intersect/union, entity aggregation and stable Top-K;
- coherent vector read views binding data snapshot, active logical version,
  local generation, exact pending authoritative scan, ordinary MVCC visibility,
  current security overlay and pinned resources;
- `INDEX_ONLY` with no wait/catch-up/fallback;
- `WAIT_FOR_INDEX` with bounded wait only;
- `SNAPSHOT_COMPLETE` with bounded base/delta/wait/pending scan or full exact
  authoritative fallback;
- all accepted default/hard coverage ceilings, explicit failures and optional
  caller-lowered limits;
- missing embeddings as authorized `MISSING` evidence distinct from index lag;
- canonical score, raw metric/orientation, inclusive threshold and stable tie
  ordering identical to exhaustive scalar reference;
- current-security recheck around finalization and authorized-ID-first mixed-ACL
  exact fallback without unrestricted search/post-filtering.

Implementation status: complete. `internal/retrieval/model` now owns typed sorted
candidate sets bound to the data revision, principal, opaque authorization
revision and security-population version, plus independent retrieval policies,
accepted coverage/execution budgets, structured reasons and per-path evidence.
`internal/retrieval/service` implements `ResolveEmbeddings`, exact and delta
search, authoritative reranking, candidate intersection/union, maximum-score
entity aggregation and deterministic Top-K. Canonical scoring uses one validated
query scorer and authoritative Float32 candidates with inclusive thresholds, raw
metric/orientation evidence and stable entity-identity ties.

Vector read views resolve the active catalog version at the selected domain
revision, capture retained MVCC membership, pin local Flat generations and an
exact revision-filtered authoritative vector handle, and fence both current
principal authorization and the graph security-overlay revision around
finalization. `INDEX_ONLY` never waits or adds pending vectors;
`WAIT_FOR_INDEX` only polls within the lowered wait bound; and
`SNAPSHOT_COMPLETE` proves the exact eligible identity set through bounded
pending scans, full authoritative fallback or authorized-ID-first mixed/fine-
grained fallback. Every accepted pending-span, pending-vector, full-population,
authoritative-byte, working-memory, wait and execution limit has an explicit
failure. Caller limits can only lower configured ceilings. Missing authorized
embeddings are counted separately from index lag and freshness exclusion.
Current-only and allow-stale policies are enforced independently from coverage,
accuracy and partial-result policy.

Historical vector handles now pin only mappings committed through the selected
revision while safely following compaction-relocated immutable bytes. Active
Flat generations remain pinned until read views close, generation loss/corruption
fails closed, current security changes abort finalization, and mixed-security
fallback never fetches or scores an embedding before authorized entity IDs are
resolved. Query logical/physical vocabularies and execution budgets include the
new exact retrieval operators, vector-score count and authoritative-vector-byte
bounds. Focused policy, numerical, lifecycle, historical-read, security,
coverage-limit and race suites pass. Public service registration remains
deferred. Tranche 5F is next.

### Tranche 5F — Managed query embeddings and retained continuation state

Packages:

- `internal/retrieval/service`
- `internal/inference/service`
- `internal/daemon/auth`
- `internal/session/service`

Implement:

- `ResolveQueryEmbedding` through one exact pinned query inference-profile
  version and compatible definition/type contract;
- atomic attempt admission and conservative budget reservation, current
  authorization/revocation recheck, durable provider-start fence, provider call
  outside deterministic/graph locks, durable terminal evidence and exact Float32
  validation;
- execution-local reuse only for exact profile/type/preprocessing/parameters,
  principal/security and budget context, with independent authorization per
  consuming path;
- no provider effect for caller-supplied typed vectors;
- bounded principal/security/snapshot-bound cursor state containing an ephemeral
  query vector or materialized final order, with two-minute default lease and no
  heartbeat extension;
- one provider attempt across all natural-language pages; explicit
  `CURSOR_EXPIRED`/`SNAPSHOT_EXPIRED` rather than recomputation;
- cancellation/deadline and post-provider-start ambiguity that never receives an
  automatic retry disposition.

Implementation status: complete. `internal/retrieval/service` now resolves typed
vectors without inference access and managed text through one exact immutable
embedding-definition, embedding-type and inference-profile contract. Managed
query attempts use the existing authoritative atomic admission, conservative
budget reservation, current authorization recheck, durable provider-start fence
and terminal accounting path. The query completion fence converts provider
output exactly once to little-endian Float32 and validates the immutable
numerical contract before an attempt can succeed. Execution-local reuse is
single-flight and is keyed by the query digest, fixed data revision, principal,
current security population/revision, exact definition/type/profile,
preprocessing/output fingerprints and budget context; every consuming path still
performs its own current authorization decision. Cancellation, denial, budget
exhaustion, provider rate limiting and post-start ambiguity remain explicit, and
a fenced or ambiguous attempt is never automatically repeated. Infrastructure
failures without authoritative denial evidence remain availability failures.

`internal/session/service` now owns bounded encrypted local continuation state
with HMAC-authenticated opaque handle/binding-digest tokens, a two-minute default
lease, ten-minute maximum, fixed snapshot ceiling and no heartbeat extension.
State is principal, auth-session, scope, data-revision, authorization-revision and
security-population bound. It persists across daemon restart under a key derived
from the persistent access-token authority, accounts for encrypted JSON encoding
at the configured retained-byte ceiling, quarantines corrupt rebuildable local
state, isolates continuation persistence from the session/transaction mutex, and
distinguishes cursor from snapshot expiry. The retrieval continuation layer
retains either an exact ephemeral query vector or one materialized final order;
page handles authenticate only the retained root identity, binding and offset,
so replay is deterministic without consuming one retained state per page. Tokens
never contain query text or raw vectors. Focused restart, near-capacity recovery,
replay, expiry, authorization-change, bounded-state pagination, ambiguity, budget,
rate-limit, one-provider-attempt and race tests pass. Public service registration
remains deferred. Tranche 5G is next.

### Tranche 5G — Daemon APIs, authorization and structured errors

Packages:

- new `internal/daemon/api/admin/index_service.go`
- new `internal/daemon/api/admin/retrieval_maintenance_service.go`
- new `internal/daemon/api/client/retrieval_service.go`
- `internal/daemon/server`
- `internal/identity/service/principal`

Implement thin authenticated adapters for all functional Phase 5 operations.
Use exact capability registry names and domain/space scopes. Normalize expected
failures through gRPC status, `google.rpc.ErrorInfo` domain `myceldb.io`, standard
Google details and bounded typed Mycel details without message parsing or
sensitive metadata. Register index, maintenance and retrieval services only after
all advertised methods construct successfully.

`ExecuteRetrieval` rejects every read-write transaction, including an empty
overlay, before index/vector/provider/budget work. `ExplainRetrieval` remains
side-effect free and reports the read-only execution precondition.

Implementation status: complete. The daemon now registers the complete index,
retrieval-maintenance and retrieval services only after their full dependency
sets construct successfully. Index adapters expose authoritative logical
catalog/version/operation state separately from bounded local generation
evidence, use exact `index.read`/`index.manage` authorization, and encrypt
scope/filter-bound page tokens. Retrieval adapters enforce exact
`retrieval.execute`/`retrieval.explain` authorization, resolve read contexts,
reject read-write transactions before continuation inspection or any retrieval
work, perform current principal/auth-session/security-population decisions before
execution and continuation opening, recheck current authorization before result
publication, and page retained materialized order without repeating retrieval
input or provider invocation. Explanation resolves only immutable contracts and
reports the read-only transaction precondition without scoring, provider,
budget, continuation or graph effects.

Maintenance adapters use exact `retrieval.maintenance.read` and
`retrieval.maintenance.manage` capabilities. Explicit rebuild, reconciliation
and schema embedding work is restricted to the authorized domain; embedding work
is further restricted to the requested immutable definition version. Physical
index rebuild/merge and authoritative vector compaction remain outside Raft apply
and use the shared maintenance admission path. Replicated index operation intents
and node-local maintenance operations are exposed through one bounded operation
surface with authenticated watch cursors, idempotent retry identities and
fail-closed cancellation semantics. Structured expected failures carry
`google.rpc.ErrorInfo` domain `myceldb.io`, standard Google details and bounded
typed Mycel details without copying internal causes or sensitive values.

Focused authorization, early-rejection, side-effect-free explanation,
continuation, opaque-pagination, maintenance idempotency/cancellation, structured
error, race and architecture tests pass. The authoritative serial
`GOWORK=off make test` validation also passes. Tranche 5H is next.

### Tranche 5H — SDKs, Console and Mycel Lab

Go and Rust SDKs:

- typed independent policy and caller-lowered budget builders;
- exact typed-vector and natural-language helpers;
- validated exact Float32 inputs with no client fingerprint channel;
- explain, maintenance operation watch/reconnect/cancel and request-preserving
  pagination helpers;
- one normalized structured-error model preserving unknown reasons, typed
  details and retry disposition without parsing human messages;
- continuation helpers that never expose or resend provider-generated vectors
  and reject repeated tokens.

Console:

- feature-oriented index/version/generation inspection and lifecycle controls;
- typed-vector and natural-language exact retrieval with exclusive inputs;
- query text and numeric vector drafts memory-only and cleared after completion,
  cancellation or navigation;
- readiness, fallback, missing-derived, per-path revision and structured-error
  rendering with decimal-string-safe integers;
- explicit review for activation, rebuild, compaction, cancellation and other
  restrictive/destructive operations;
- Tauri retains opaque cursors, etags, fingerprints and provider/query-vector
  state; TypeScript receives no opaque evidence or raw Float32 bytes.

Mycel Lab:

- non-destructive exact-reference equivalence through both SDKs;
- typed-vector/natural-language equivalence with deterministic fake provider;
- one-provider-attempt continuation and cursor expiry;
- mixed-ACL authorized fallback and authorization-revision races;
- every coverage limit and missing-derived/index-lag distinction;
- online build, lag, failed replacement, promoted-leader fencing and rebuild;
- exact source/image provenance, bounded/redacted artifacts and clean-source
  qualification;
- destructive cluster disruption remains separately approval-bound and requires
  `--confirm-destructive`.

Implementation status: complete and published. The Go and Rust SDKs now provide
exact typed-vector and natural-language builders, independent policy
and caller-lowered budget validation, exact little-endian Float32 encoding,
request-preserving pagination, typed structured errors, opaque-etag index
lifecycle helpers, and complete retrieval-maintenance inspect/validate/start/
retry/get/watch/cancel helpers. The Console exposes exact-capability-gated
retrieval and index workflows, retains daemon continuations and raw vector bytes
inside Tauri/Rust, clears query/vector drafts after execution, renders
string-safe coverage/path/limit evidence, and requires explicit review for
lifecycle, rebuild, compaction, reconciliation, deletion and cancellation.
Mycel Lab pins a Phase 5 contract and four non-destructive clean-source scenarios
covering index authority/recovery, exact retrieval/security/continuations,
maintenance/restart/race behavior, and SDK/Console operability with bounded,
redacted, path-free evidence. The published Tranche 5H revisions are Go SDK
`ad19573b9d3d28a67f8a38856c67420466e815ec`, Rust SDK
`131ae7ebf2e5700f2e9b732a7428d29a43ddd365`, Console
`563e9983b4585bf4fae6919b4a86b8369dadf10f`, and Mycel Lab
`67f6d4288dc1e59afb59f77d5adeeadf1f6800ac`. Authoritative SDK test/build
trains, all 100 Console Jest suites (566 tests), the Console production build,
compatibility validation, all 76 Tauri tests, Mycel Lab tests/docs checks, and
all four non-destructive Phase 5 source scenarios pass. Tranche 5I exit
qualification is next; destructive Compose/k3d qualification remains separately
approval-bound.

### Tranche 5I — Exit qualification

Run the complete non-destructive validation train, clean-source Lab scenarios and
controlled exact-retrieval benchmarks. Record exact source revisions, generated
API pins, report digests, no-generated-drift checks and the Phase 5 exit review.
Phase 6 cannot begin until exact reference/security/coverage correctness is green.

Implementation status: complete and approved. The full non-destructive
cross-repository validation train, generated-binding drift checks, controlled
exact-scan benchmark and all four clean-source Phase 5 Lab scenarios pass. Exact
source revisions, contract/report digests, benchmark evidence and the destructive
qualification exclusion are recorded in
[`phase-5-exit-review.md`](phase-5-exit-review.md).

## Coverage limits

Initial defaults/hard ceilings:

| Resource | Default | Hard ceiling |
|---|---:|---:|
| Pending revision span | 10,000 | 100,000 |
| Pending exact vectors | 50,000 | 200,000 |
| Full vector fallback population | 100,000 | 500,000 |
| Authoritative vector bytes scanned | 512 MiB | 2 GiB |
| Coverage working memory | 128 MiB | 512 MiB |
| Index wait | 2 seconds | 30 seconds |

All applicable limits apply simultaneously. Zero never means unbounded. Callers
may lower but cannot raise effective policy. Limit failures reveal no unauthorized
population counts.

## Persistence, migration and rollback

- Logical catalog/population records are authoritative and use additive
  transaction-family formats with fail-closed version handling.
- Flat generations are new rebuildable artifacts. Unknown or corrupt generation
  formats are fenced/quarantined and rebuilt side-by-side; they never trigger
  authoritative embedding deletion.
- Existing schema equality/ordered indexes remain graph query indexes and are not
  silently reinterpreted as replacement retrieval indexes.
- Existing semantic/vector files remain transitional. `KEMBSEG2` is never opened
  as a Phase 5 generation or authoritative vector source.
- A failed new version/build leaves the active logical version and predecessor
  generation intact.
- Rollback disables/unregisters Phase 5 serving and rebuilds local generations;
  it does not down-convert or delete Phase 4 authoritative vectors.

## Executable acceptance

### API and generated bindings

```sh
cd mycel-api && make format && make test
cd mycel && MYCEL_API_ROOT=../mycel-api ./scripts/generate-proto.sh
cd mycel-go-sdk && MYCEL_API_ROOT=../mycel-api make generate
cd mycel-rust-sdk && MYCEL_API_ROOT=../mycel-api make generate
```

### Daemon

```sh
cd mycel
GOWORK=off go test ./internal/index/... ./internal/retrieval/... \
  ./internal/projection ./internal/embedding/... ./internal/graph/storage \
  ./internal/graph/service ./internal/query/... ./internal/daemon/api/admin \
  ./internal/daemon/api/client
GOWORK=off make test
git diff --check
```

### Cross-repository

```sh
cd mycel-go-sdk && GOWORK=off make test
cd mycel-rust-sdk && make ci
cd mycel-console && npm test -- --runInBand && npm run build
cd mycel-console && cargo test --manifest-path src-tauri/Cargo.toml
cd mycel-lab && GOWORK=off make test && make check-docs
cd mycel && make docs-check
```

Do not run destructive Compose or k3d qualification without separate explicit
approval, immutable image digests, dedicated artifact roots and cleanup intent.

## Exit criteria

- logical index/security-population catalogs are authoritative, revisioned,
  replayable and snapshot-safe;
- Flat exact generations build online, catch up contiguously, activate safely,
  recover/rebuild locally and retain predecessors for pinned readers;
- exact typed-vector and managed natural-language retrieval are functional
  through daemon, both SDKs and Console;
- natural-language continuation performs one provider attempt and never exposes
  query text or generated vectors in tokens/evidence;
- exact identities/order/scores equal exhaustive canonical Float32 reference;
- every coverage/security/authorization/retention/limit boundary fails closed
  with structured evidence and no unauthorized statistics;
- read-write retrieval fails before index/provider/budget/mutation effects;
- maintenance operations are bounded, reconnectable, cancellable where safe and
  distinguish logical intent from local progress;
- clean-source Lab exact/security/recovery/client scenarios pass;
- existing semantic search remains functional and HNSW/lexical/hybrid services
  are not enabled early;
- Phase 5 exit review is approved before Phase 6 begins.
