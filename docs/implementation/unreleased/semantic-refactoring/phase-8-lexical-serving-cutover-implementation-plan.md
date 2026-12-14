# Phase 8 lexical serving read views and cutover implementation plan

Status: In progress — Phase 8A contract and read-view foundation

Branch: `refactor_retrieval_phase8`

Authority: Technical Design Baseline 2.1, ADR-SR-002, ADR-SR-006,
ADR-SR-007, ADR-SR-009, ADR-SR-010, the
[semantic retrieval/storage refactoring roadmap](../semantic-retrieval-storage-refactoring-plan.md),
and the approved [Phase 7 exit review](phase-7-exit-review.md).

## Outcome

Make the native lexical engine authoritative for typed lexical retrieval and for
legacy lexical requests translated into the same logical model. Phase 8 ends
only when snapshot-complete coverage, current authorization, security
invalidation, historical retention, legacy equivalence, rollback, SDK, Console,
and Lab gates pass.

Starting Phase 8 does not itself flip serving authority. The legacy lexical path
continues serving until the explicit Phase 8F cutover gate.

## Non-negotiable invariants

- One query binds one data snapshot and one current authorization/security
  context.
- Base indexed, contiguous searchable, durable, visible, statistics, and
  authorization revisions remain distinct.
- `SNAPSHOT_COMPLETE` never silently becomes `INDEX_ONLY`.
- `INDEX_ONLY` may omit pending eligible content but never returns obsolete,
  revoked, erased, or unauthorized content.
- Missing derived representation and index coverage lag remain distinct.
- Shared lexical statistics require one certified homogeneous security
  population.
- Mixed/fine-grained ACL fallback enumerates authorized sources first, reads
  only those sources, computes query-local authorized statistics, and never
  returns a partial fallback.
- Current security invalidation overrides every historical data snapshot;
  ordinary deletion retains MVCC semantics.
- A high current watermark does not prove historical coverage.
- Exact lexical scoring uses the Phase 7 BM25/BM25F authority and stable UUID
  ties. DAAT may optimize work but cannot change exhaustive results.
- Physical generations remain replica-local, encrypted when configured,
  rebuildable, pinned for readers, and outside deterministic Raft apply.
- No GQL `SEARCH`, shared Phase 9 planner, Search Profile, hybrid fusion, ANN
  reopening, or removal of the legacy lexical artifacts occurs in Phase 8.

## Accepted bounds

| Resource | Default | Hard ceiling |
| --- | ---: | ---: |
| Pending revision span | 10,000 | 100,000 |
| Query-local lexical documents | 10,000 | 50,000 |
| Lexical source bytes | 64 MiB | 256 MiB |
| Lexical exhaustive fallback documents | 50,000 | 200,000 |
| Coverage working memory | 128 MiB | 512 MiB |
| Wait duration | 2 seconds | 30 seconds |
| Interactive snapshot/cursor lifetime | 2 minutes | 10 minutes |
| Historical read window | 15 minutes | 24 hours |

Callers may lower authorized limits but never raise server policy or hard
ceilings.

## Delivery order

1. `mycel-api`
2. `mycel`
3. Go SDK
4. Rust SDK
5. Console
6. Mycel Lab

Generated protobuf and SDK bindings are regenerated from the preceding API
commit and are never edited by hand.

## Tranches

### Phase 8A — Public contract, approval, and coherent read-view foundation

- approve the clean Phase 7 exit and establish the coordinated Phase 8 branch;
- add `LexicalRetrievalSpec` to the existing execute/explain contract;
- add lexical coverage-budget, work-evidence, result-evidence, and Explain
  operator fields;
- extend daemon coverage-policy defaults/hard ceilings and structured errors;
- add a neutral lexical read-view package that binds pinned generations,
  searchable/query-local snapshots, ordinary suppressions, current security
  invalidations, exact statistics, independent revisions, and authorization
  rechecks;
- keep `RetrievalService` lexical execution disabled until Phase 8D/8E.

Exit gate: API compatibility is additive; read-view unit tests prove base +
delta + catch-up equivalence, current security invalidation, ordinary visible
suppression, mixed-population fallback isolation, expiry, resource bounds,
authorization-race fencing, and pin release.

### Phase 8B — Coherent serving state and retained searchable delta

- introduce one replica-local lexical serving-state owner per immutable index
  version;
- publish generation, remaining searchable delta, revision-bound ordinary
  suppressions, exact statistics, and watermarks coherently;
- rebuild volatile delta from certified snapshot plus committed journal replay;
- retain compatible historical generations, suppressions, statistics, analyzer
  bindings, and graph versions for bounded snapshots/cursors;
- fence missing, corrupt, incompatible, unauthenticated, or unexpectedly
  plaintext state as a complete view.

Exit gate: flush, merge, restart, replay, and old pinned readers preserve exact
matches, scores, evidence, and ordering.

### Phase 8C — Snapshot-complete acquisition and authorized fallback

- acquire current `ReadSecurityContext` and population certification before
  opening shared statistics;
- map graph identities to stable logical documents and projection identities;
- implement `INDEX_ONLY`, `WAIT_FOR_INDEX`, and `SNAPSHOT_COMPLETE` acquisition;
- perform bounded query-local source analysis for homogeneous pending changes;
- perform bounded authorized-first exhaustive fallback for mixed/fine-grained
  populations;
- apply current security invalidation to postings and effective statistics;
- distinguish expiry, wait timeout, lag, each budget, unsupported population,
  and missing representation with structured errors.

Exit gate: every accepted default/hard boundary and every authorization race is
covered; no failure exposes unauthorized counts, terms, source values, paths, or
statistics.

### Phase 8D — Exact serving execution and DAAT

- add serving expression/analyzer binding from public Phase 7 expression shapes;
- implement graph-first eligible-universe and lexical-first execution over one
  read view;
- keep the exhaustive scorer as authority and add DAAT as the first optimized
  scorer;
- preserve phrase value/field boundaries, NOT universe semantics, BM25/BM25F,
  deterministic ties, minimum score, Top-K, cancellation, and work accounting;
- defer WAND/Block-Max until safe upper-bound reference tests pass.

Exit gate: exhaustive, graph-first, lexical-first, one-segment, many-segment,
base+delta, and catch-up paths are exactly equivalent.

### Phase 8E — Typed retrieval execute/explain

- register lexical parsing, validation, execution, pagination, evidence, and
  structured error mapping in `RetrievalService`;
- reject read-write transaction execution before index/source/provider work;
- bind continuation evidence to request digest, snapshot, current authorization,
  index version, access path, ranking, and resolved plan;
- make Explain side-effect-free and report only bounded redacted plan evidence;
- recheck current authorization immediately before publication.

Exit gate: typed execute/explain and continuation tests pass for insert, update,
ordinary delete, erasure, revocation, partition move, historical reads, expiry,
and every coverage policy.

### Phase 8F — Legacy translation, controlled cutover, and rollback

- translate legacy `SearchService` lexical requests into the typed logical
  request without retaining a second execution algorithm;
- run bounded equivalence/shadow qualification;
- build complete target generations before changing the serving pointer;
- flip serving authority only after explicit daemon and Lab cutover gates pass;
- stop old-index writes only after successful cutover;
- retain the old path and artifacts for explicit rollback through Phase 8.

Exit gate: legacy and typed requests are equivalent where semantics overlap;
rollback restores the old serving pointer without affecting authoritative data.

### Phase 8G — SDK and Console delivery

- regenerate Go and Rust bindings from the Phase 8 API commit;
- add typed lexical execute/explain, pagination, coverage, evidence, and error
  helpers in both SDKs;
- replace the qualified Console lexical path with typed retrieval;
- cover expressions, ranking, evidence, coverage errors, historical expiry,
  capability gating, and safe redaction.

Exit gate: no legacy lexical request model remains on the qualified UI path.

### Phase 8H — Lab qualification and exit review

- add source-only deterministic contract scenarios first;
- add approved non-destructive daemon restart/recovery and three-node promotion
  scenarios;
- exercise flush/merge/recovery, authorized query-local statistics, every
  catch-up ceiling, historical ordinary deletion, current security erasure,
  legacy translation, cutover, and rollback;
- record clean-source reports, redaction scans, fixed datasets, and development
  versus release-performance classification.

Exit gate: all six repositories are synchronized and clean, all required Phase
8 scenarios pass, and the Phase 8 exit review explicitly approves Phase 9.

## Phase 8A implementation checkpoint

The first tranche intentionally does not serve lexical requests. It establishes:

- additive API commit `mycel-api` Phase 8 lexical execute/explain shapes;
- daemon-generated bindings pinned to that API revision;
- lexical coverage defaults and hard ceilings in the neutral retrieval model;
- structured lexical limit reasons and typed limit details;
- `internal/search/lexical/readview` with exact source-free snapshot composition,
  current-security suppression, independent revision validation, authorized
  mixed-population fallback isolation, authorization rechecks, and reader-pin
  ownership.

The lexical branch in `RetrievalService.ExecuteRetrieval` remains disabled until
the serving-state, snapshot-complete acquisition, and exact execution tranches
are complete.

## Validation

At every code tranche:

```text
GOWORK=off make test
git diff --check
```

Also run focused race tests for read-view/publication/cutover concurrency, `go
vet`, docs checks, codec/reader fuzzing when formats are touched, and clean-source
Lab scenarios before exit. Destructive Compose/k3d work remains separately
approval-bound and requires its explicit confirmation flag.
