# Semantic refactoring architecture decision register

Status: Accepted  
Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.0

This register translates accepted Gates 1–12 into implementation-facing ADRs.
It does not replace the normative design or reopen the decisions. Final protobuf
field numbers, transaction-envelope bytes, lexical codecs, benchmark-derived
adaptive thresholds and scoring weights remain implementation details within
these decisions.

## ADR-SR-001 — One authoritative transaction substrate

**Decision.** Each consistency domain has one commit authority over graph,
catalog, dependencies, embedding metadata, authoritative vector bytes and the
logical `ChangeBatch`. Deterministic Raft apply validates, writes hidden family
records, syncs them, writes and syncs one commit record, then publishes one
visible watermark. Readers only resolve committed records.

**Rejected.** Independent authoritative stores coordinated by local two-phase
commit; Raft ordering without a durable cross-family commit record; emitting the
journal before all participating state is durable.

**Consequences.** Recovery and snapshots preserve one boundary. Rejected commands
consume no domain revision. Family-specific physical storage is allowed but has
no independent visibility decision.

**Validation.** Crash matrix around family append/sync, commit append/sync,
watermark publication, replay and snapshot installation.

## ADR-SR-002 — Domain revisions and current security revisions

**Decision.** Public data revisions are consistency-domain committed-transaction
sequences, never Raft indexes. Security uses separate monotonic scoped revisions
for principal authorization, session, space and domain. Historical data reads
always use current linearizable authorization/security state. Ordinary deletion
uses MVCC; explicit revocation, invalidation and erasure exclude data from every
snapshot.

**Rejected.** Hash-derived authorization revisions; restoring historical access
with a historical data snapshot; treating a Raft index as `DomainRevision`.

**Consequences.** Tokens carry opaque revision evidence and cannot authorize by
themselves. Legacy Raft-index tokens require explicit bootstrap/invalidation.

**Validation.** Change-away-and-back races, unrelated-principal changes,
historical deletion versus erasure, follower minimum-revision reads and cursor
binding.

## ADR-SR-003 — Stable schema identities

**Decision.** Declared entity types and fields receive durable IDs. Renames
preserve identity only through an explicit existing ID/rename operation.
Declared values are canonicalized by field identity. Undeclared permissive fields
remain path-keyed and cannot silently enter durable dependency, uniqueness,
ordered-index or field-ranking contracts. Nested selectors use root `FieldID`
plus canonical JSON Pointer with conservative root invalidation initially.

**Rejected.** Name-based rename inference; iteration-order field resolution;
using dynamic fields as stable contract inputs without promotion.

**Consequences.** Bootstrap must detect ambiguous multi-type bindings. Explicit
promotion/backfill is required before a dynamic field becomes stable.

**Validation.** Rename/delete-add/name-reuse cases, canonical no-op revisions,
ambiguity rejection, permissive-field fences and nested invalidation.

## ADR-SR-004 — Global embedding-type authority and usage claims

**Decision.** One DBMS-scoped authority owns durable embedding types. Every
partition-owned root resource that directly pins a type holds a durable global
usage claim and immutable fingerprint. Creation follows global reservation,
local binding and global binding. Retirement fences owning partitions and blocks
on unresolved/unavailable claims; deletion requires zero unresolved claims and
leaves tombstones.

**Rejected.** Per-partition type authorities; remote catalog reads during
partition apply; best-effort retirement that ignores unavailable partitions.

**Consequences.** Claim reconciliation is conservative. Sets below a claimed
definition use local references rather than one global claim per set.

**Validation.** Lost acknowledgements, delayed creates, orphan reconciliation,
unavailable partitions, release failure and permanent tombstones.

## ADR-SR-005 — Authoritative Float32 vectors through bounded Raft commands

**Decision.** Authoritative vectors use homogeneous embedding-type pools and a
versioned little-endian Float32 segment format. Logical vector bytes are
replicated in deterministic bounded Raft commands. BUILDING sets are resumable,
authoritative and quota-controlled; finalize/publication is a small atomic
transaction. Snapshot transfer is chunked, verified and resumable. Existing
`KEMBSEG2` files are never opened as the new format.

**Rejected.** Out-of-band authoritative payloads; a separate vector Raft group;
quantized bytes as authority; time-based silent deletion of BUILDING data.

**Consequences.** Initial limits are 4/8 MiB command size, 256/1,024 vectors,
8,192 dimensions, 32 active BUILDING sets and bounded unfinalized/set bytes.
Physical slot assignment is replica-local and replayable.

**Validation.** Byte preservation across replay/snapshot/backup/compaction,
quota/backpressure boundaries, resumable batches and malformed segment checks.

## ADR-SR-006 — Explicit readiness, coverage and retention contracts

**Decision.** Freshness, coverage and accuracy are independent. `INDEX_ONLY`
never waits/catches up; `WAIT_FOR_INDEX` never falls back;
`SNAPSHOT_COMPLETE` proves bounded coverage or fails. Missing derived data is
not index lag. Every non-empty logical partition requires a compatible READY
generation before activation. Historical coverage pins compatible data/index/
statistics versions within bounded retention.

**Rejected.** Silent exact-to-approximate or complete-to-index-only degradation;
using a high current watermark as historical proof; unbounded catch-up.

**Consequences.** Requests expose per-path base/searchable/durable/statistics and
fallback evidence. Accepted vector/lexical pending, fallback, memory and wait
limits apply with explicit ceiling errors.

**Validation.** Immediate writes/deletes, lag/retention gaps, total generation
loss, partition moves and every default/hard coverage boundary.

## ADR-SR-007 — Certified security populations or authorized-first exact fallback

**Decision.** Shared lexical statistics and ANN generations require a certified
homogeneous security population. Mixed/fine-grained ACL queries enumerate
currently authorized identities first and perform bounded exact scoring with
query-local authorized statistics. If bounded proof is impossible, fail closed.

**Rejected.** Searching an unrestricted ANN/statistics population and
post-filtering; exposing unauthorized population counts; partial mixed-ACL
fallback.

**Consequences.** Structural policy changes fence incompatible generations.
Grant/revocation updates current authorization and the erasure overlay without
rewriting historical data.

**Validation.** Mixed-ACL limits, authorization races, population-policy changes,
erasure during traversal/scoring and diagnostic redaction.

## ADR-SR-008 — One managed inference control plane

**Decision.** `internal/inference` is the sole provider invocation authority for
retrieval, maintenance, automation and procedures. Immutable profile/endpoint/
model/capability/budget versions pin exact embedding contracts. Budget
reservation and attempt admission precede provider access; a durable start fence
precedes the external effect; post-start uncertainty remains conservatively
charged. Generation mode is immutable per definition version:
`MYCEL_MANAGED`, `EXTERNAL` or `EITHER`.

**Rejected.** Semantic-specific provider routing; provider calls in Raft apply or
publication-critical locks; client-created public budget scopes; automatic retry
of ambiguous external outcomes.

**Consequences.** Query-vector reuse is execution-local and context-identical.
External publication and caller-supplied typed vectors remain first-class paths.

**Validation.** Authorization/revocation races, duplicate attempts, ambiguous
outcomes, budget exhaustion, provider failures and managed/external publication
races.

## ADR-SR-009 — Retrieval is unsupported in read-write transactions initially

**Decision.** Pure graph reads retain the bounded private overlay. Any lexical,
vector, semantic, hybrid, Search Profile or retrieval-bearing GQL operation in a
read-write transaction fails with
`TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED` before index, provider, budget or
mutation access, even when the overlay is empty.

**Rejected.** Silently searching committed state while ignoring private writes;
partially applying an overlay to retrieval candidates; invoking a provider before
rejecting execution.

**Consequences.** Commit followed by a read-only transaction is the supported
initial workflow. Explain may report non-executability without performing reads.

**Validation.** Empty/non-empty overlays, retrieval-bearing mutations, provider
and budget no-effect assertions, and preserved pure-graph overlay behavior.

## ADR-SR-010 — Replacement v1 APIs, structured errors and explicit storage action

**Decision.** Replacement services remain in existing `mycel.*.v1` packages and
use authoritative IDs, immutable versions, etags and idempotency keys. Retrieval
owns execute/explain/profile RPCs; GQL remains in QueryService. Each vector path
uses an exclusive text-or-typed-vector `oneof`. Errors use gRPC status,
`google.rpc.ErrorInfo` domain `myceldb.io`, stable reasons, standard details,
bounded typed Mycel details and explicit retry disposition. Unknown/ambiguous
storage roots block readiness and require digest-bound inspect/plan/apply.

**Rejected.** Parallel v2 packages; message parsing; vectors/query text in cursor
tokens; silent deletion/opening of unknown formats; Console-specific APIs.

**Consequences.** Natural-language continuation never reinvokes the provider.
Compatibility/capability/resource introspection and common operations are public
client-operability contracts. Intentional breaking reports are archived.

**Validation.** Descriptor/error registries, unknown-reason preservation,
redaction, stale-plan confirmation and old-service absence after cutover.

## ADR-SR-011 — Canonical numerical behavior

**Decision.** Provider Float64 values round once to IEEE-754 Float32,
ties-to-even, before validation/storage. Inputs are never silently normalized;
`UNIT_L2` requires `abs(norm - 1) <= 1e-4`. Public scores are higher-is-better.
Exact scoring converts Float32 to Float64 and accumulates in ascending dimension
order with Float64 FMA. Exact ties use stable logical identity; there are no
fuzzy ties. Optimized kernels must preserve canonical Top-K under accepted
metric-specific tolerances on AMD64 and ARM64.

**Rejected.** Implicit normalization; architecture-dependent reduction order;
quantized exact scoring; epsilon-based tie groups.

**Consequences.** Squared-L2 public score is negative squared distance. SIMD must
rescore uncertainty sets and preserve subnormals or route to scalar.

**Validation.** Zero/signed-zero/subnormal/max/cancellation cases, normalization
boundary, all metrics, thresholds, ties and scalar/SIMD cross-platform goldens.

## ADR-SR-012 — Structural GQL SEARCH, bounded plan cache/resources and pinned qualification

**Decision.** Mycel GQL uses structural `SEARCH` forms for lexical, vector text,
typed-vector and Search Profile execution. Retrieval inputs are typed parameters;
`SEMANTIC_SIMILAR` is removed and `TEXT_CONTAINS` remains non-ranked. The plan
cache is daemon-local, non-persistent and retained-byte-aware, with defaults of
4,096 entries, 64 MiB and 15-minute idle expiry and hard ceilings of 65,536 and
512 MiB. Execution uses concrete bounded statement/parameter/candidate/vector/
graph/row/memory/worker/depth/deadline limits. Qualification uses pinned AMD64,
ARM64 and three-node profiles/datasets.

**Rejected.** Textual semantic fallback; sensitive values or authorization state
in cache keys/entries; zero-as-unbounded resources; ad hoc performance waivers.

**Consequences.** Cache hits always rebind authorization, lifecycle, readiness,
read views and budgets. Exact/snapshot/security correctness is 100%; ANN
recall@10 is at least 95%. Warm p95 targets are 20 ms lexical, 50 ms exact vector,
50 ms ANN and 200 ms post-embedding hybrid on controlled runners.

**Validation.** Grammar/AST goldens, cache key/invalidation/LRU tests, every
resource boundary, fixed datasets/seeds and reproducible regression reports.

## Phase 6H.8 implementation clarification — logically global navigation

The accepted ADRs permit replica-local projected or quantized navigation data
when it remains rebuildable and never becomes score authority. Release-scale
evidence rejected searching identity-ordered physical HNSW segments as isolated
graphs. Phase 6H.8A therefore evaluated bounded capture and storage segments
beneath one logically global HNSW topology with cross-boundary adjacency and one
execution-wide frontier. Projected, quantized, full-dimensional, upper-beam and
dense-topology candidates all failed the fixed stress advancement gate. See
[`phase-6h8-global-navigation-feasibility-plan.md`](phase-6h8-global-navigation-feasibility-plan.md).

## ADR-SR-013 — Algorithm-tagged ANN generations and Vamana-first qualification

**Decision.** Large homogeneous vector partitions may use a qualification-approved
ANN family rather than being structurally restricted to HNSW. The ANN family and
family-specific construction contract are immutable logical-index-version fields;
runtime effort remains bounded replica-local policy. HNSW versions 1–3 remain
readable predecessor artifacts. The next source-only quality upper bound is a
deterministic full-dimensional Vamana/DiskANN-style global graph, with IVF-PQ as
the bounded comparator if Vamana fails.

**Rejected.** Further HNSW density, effort, projection or quantization sweeps;
weakening recall, latency, candidate or memory gates; selecting an ANN family
from representative data after stress failure; treating compact navigation
scores as public authority.

**Consequences.** Physical generation lifecycle, read-view compatibility,
corruption fencing and recovery become algorithm-tagged while authoritative
Float32 scoring, exact behavior, security populations and execution-wide budgets
remain unchanged. Qualification-only source does not create a serving format or
public API. A serving family that requires caller-visible immutable construction
fields resumes the full public delivery sequence.

**Validation.** Fixed 100,000-vector stress ground truth and advancement gates;
deterministic graph/codebook and result digests on ARM64 and AMD64; bounded
construction/search memory and candidates; cancellation, corruption, current
revocation/erasure and authoritative reranking; cold million-vector evidence
before representative, repeated-load or operational qualification.

**Implementation evidence.** Full-dimensional Vamana failed the stress gate at
construction `L=200` and `L=400`. IVF-Flat then proved coarse-routing recall at
`nprobe=192` with zero truncation and fewer than 100,000 examined vectors, but
its roughly 70–73 ms p95 full-dimensional scans failed latency. Residual IVF-PQ
with 96 byte codes then passed every 100k advancement gate at `nprobe=160` and
projects below the million-vector memory ceiling. `MYCLIVP1` checksummed
format/recovery validation passes. A bounded scale-oriented list/probe screen is
required before the cold million-vector run because the first 256-list finalist
examines almost the entire 100k population. A 1,024-list augmented-L2 screen
also failed, reaching only 0.977 minimum recall while examining 95.789% of the
population. Deterministic spherical routing balanced lists but reached only
0.479 unfiltered recall at 25.3% work. IVF-PQ million-vector feasibility is
rejected without a dominated million run. No ANN family is selected; a new
explicit architecture review is required.

## Phase 6 closure — no production ANN selection

**Decision.** Close and defer the Phase 6 production ANN objective without
selecting a family. Flat/exact is the only production-vetted vector path. HNSW
remains readable and explicitly configurable for informed experimental use but
has no production recall, latency, scale, recovery or upgrade guarantee. Vamana,
IVF-Flat and IVF-PQ remain qualification-only and are not serving families.
`AUTO` resolves to exact until a future family passes the unchanged gates.

**Consequences.** No family registry, schema abstraction or capability machinery
is added solely to label this status. Explicit family requests never silently
fall back to another algorithm. Production adaptive defaults and benchmark-only
crossovers remain disabled. Existing algorithm-tagged artifacts remain
replica-local and rebuildable, while authoritative Float32 bytes, security
checks, exact semantics and hard resource ceilings remain unchanged. A new
architecture review is mandatory before any further ANN construction, routing,
quantization, format or production-enablement work.

**Sequencing.** Phase 7 may begin because its native lexical core depends on the
completed Phase 0–5 transaction, catalog, projection and exact-retrieval
foundations, not on a successful ANN selection. This closure does not claim the
original Phase 6 production ANN exit gates passed.

**Evidence.** See
[`phase-6-closure-review.md`](phase-6-closure-review.md) and the HNSW, Vamana,
IVF-Flat and IVF-PQ baseline artifacts referenced there.

## Approval and change control

All thirteen ADRs are accepted through Technical Design Baseline 2.1. A change to
an invariant, public contract, performance threshold or security/durability gate
requires an explicit design-baseline amendment. Implementation details may be
resolved without reopening the ADR only when they preserve the stated decision,
consequences and validation obligations.
