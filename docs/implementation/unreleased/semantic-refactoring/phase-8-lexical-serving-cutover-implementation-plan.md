# Phase 8 lexical serving read views and cutover implementation plan

Status: Implementation complete — synchronized qualification and final exit review pending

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

This was the Phase 8A boundary. Later checkpoints below record the typed runtime
and API activation while preserving fail-closed behavior for unregistered index
versions.

## Phase 8B implementation checkpoint

`internal/search/lexical/serving` now owns one coherent replica-local state per
immutable lexical index version. A successful publication atomically binds:

- one pinned immutable generation and its physical/content digests;
- the remaining immutable searchable delta;
- revision-bound ordinary update/delete suppressions;
- exact effective statistics and independent base, durable, searchable, visible,
  and historical watermarks;
- the complete analyzer-field binding set; and
- one externally pinned compatible graph version.

The owner deep-copies mutable inputs, validates population and analyzer
compatibility, optionally requires encrypted target segments, and does not
replace the current state when any required component is missing, corrupt,
incompatible, unauthenticated, or unexpectedly plaintext. Same-revision flush
or merge replacement is accepted only when the complete logical corpus,
statistics, analyzer bindings, graph version, matches, scores, and ordering are
unchanged.

Historical states use the accepted fifteen-minute default and twenty-four-hour
hard maximum window, with bounded state-count retention. Expired states reject
new pins, while readers that pinned before pruning retain their generation and
graph-version resources until the last close.

Cold reconstruction verifies a certified analyzed snapshot against the pinned
base generation before replaying committed changes. Replay rebuilds the
searchable delta through the searchable watermark and converts later ordinary
updates/deletes into suppressions through the visible watermark, preventing
`INDEX_ONLY` from exposing obsolete content. A replay gap or certified-base
mismatch publishes nothing.

Focused tests cover coherent publication, invalid-state fencing, plaintext
rejection under required encryption, flush/merge equivalence, exact score and
tie preservation, restart/replay determinism, replay gaps, bounded historical
retention, old pinned readers, and concurrent publication/pin/prune behavior.
The serving owner is consumed only through the Phase 8 acquisition/runtime
registry; an unregistered or incomplete version remains unavailable.

## Phase 8C implementation checkpoint

`internal/search/lexical/acquisition` now performs security-first, transport-neutral
read-view acquisition. It captures and validates one current authorization
binding, certifies the exact index/document-plan/security-population contract and
stable projection identities, and only then opens a shared serving state or reads
canonical source entities.

The acquisition path implements the three coverage policies without silent
fallback:

- `INDEX_ONLY` pins the exact retained visible revision, uses only the coherent
  base plus searchable delta, and applies ordinary suppressions plus current
  security invalidations;
- `WAIT_FOR_INDEX` uses publication notifications rather than polling, preserves
  exact revision pinning, and returns a distinct bounded wait-timeout error; and
- `SNAPSHOT_COMPLETE` performs bounded query-local catch-up through the requested
  revision and replaces pending-update suppressions only when an equal-or-newer
  analyzed logical document is present.

`MaterializingSource` owns canonical node/edge to stable logical-document mapping,
certified analyzer execution, deterministic query-local native snapshots, source
byte/document/memory admission, cancellation, and fail-closed source/binding
validation. Its `EntitySource` boundary receives the resolved coverage budget so
a daemon graph/session adapter can bound canonical reads before allocation. The
daemon now supplies the production graph adapter and qualified per-version
registrations for active, ready native versions. The native lexical security
controller now provides bounded, revision-pinned, authorized-ID-first graph
enumeration when the current principal has certifiable domain-wide graph access;
finer entity-policy scopes still fail closed.

Mixed and fine-grained populations cannot open shared generations or statistics.
They enumerate current-authorized, projection-eligible entity identities first,
read exactly that set, require every certified logical representation (including
empty documents), compute statistics only from the authorized query-local
snapshot, and reject extra, duplicate, omitted, raced, or partial materialization.
Current authorization and the complete security-invalidation overlay are
rechecked during acquisition and again before and after search publication.

The serving owner now exposes notification-backed `WaitUntilSearchable`, rejects
same-visible-revision searchable regressions, and retains exact historical pin,
cancellation, and expiry behavior. Structured retrieval mapping now distinguishes
`MISSING_DERIVED_DATA` from coverage lag. Architecture checks include the
acquisition package while preserving the target/legacy/daemon import fences.

Focused and race-enabled tests cover base + delta + catch-up composition,
update-suppression replacement, `INDEX_ONLY`, wait notification and timeout,
stable node/edge projection mapping, authorized-first fallback including an empty
population, omitted/unauthorized representations, every lexical coverage budget,
current-overlay and authorization races, certification changes, historical
expiry, cancellation, and concurrent serving-state behavior. Typed lexical RPCs
now resolve through the Phase 8 runtime registry and fail with `INDEX_NOT_READY`
when a qualified registration is absent. Legacy serving remains authoritative
until the explicit Phase 8F promotion.

## Phase 8D/8E implementation checkpoint

The exact serving path now includes exhaustive-equivalent document-at-a-time
execution for TERM, KEYWORD, PHRASE, FIELD, AND, OR, and NOT. `DAAT_AUTO`
selects graph-first only for a sufficiently small explicit eligible universe;
otherwise it selects lexical-first. Both paths preserve BM25/BM25F scores,
stable UUID ties, phrase positions (including stop-word gaps), and bounded work
evidence across physical segmentations.

Query text is analyzed only after one immutable read view pins the exact lexical
field, source field, index analyzer, search analyzer, and compatibility
fingerprints. Missing analyzers, compatibility drift, invalid keyword expansion,
phrase combinatoric limits, and expression limits fail closed.

`internal/search/lexical/runtime` connects acquisition, analyzer binding, exact
DAAT, bounded evidence, and redacted Explain operators. Runtime tests exercise a
homogeneous shared-statistics execution and an authorized mixed-population
fallback. The daemon installs a registry-backed runtime, while unregistered
versions remain unavailable. A replica-local reconciler now discovers
`PREPARING` and `ACTIVE` lexical versions, builds complete encrypted generations
at retained graph revisions under maintenance admission, completes matching
build operations, and registers only `ACTIVE` plus `READY` versions. Index
selectors atomically advance to replacement active versions; a domain default is
published only when exactly one active, ready native version is unambiguous.
Native generation publication pins the authoritative graph MVCC revision before
snapshot capture and transfers that pin to the serving owner; pruning includes
both active read sessions and native generation pins. Open merge stores can
advance source fences without dropping historical artifact pins.

`RetrievalService` now accepts typed lexical Execute and Explain requests,
returns lexical rather than vector result evidence, maps lexical access paths and
statistics, rejects read-write transactions before retrieval work, rechecks
current security before publication, and binds retained continuations to the
request, snapshot, index version, access path, ranking, and plan digests.
Explain remains side-effect-free and emits bounded plan evidence only.

## Phase 8F implementation checkpoint

Legacy lexical syntax is translated into the typed source expression and then
analyzed by the pinned native search analyzer; the legacy path no longer owns a
second native execution algorithm. The serving-authority controller starts at
revision 1 in `LEGACY`, requires target, equivalence, rollback, qualification,
and complete-version evidence, and uses exact revision compare-and-swap for
promotion and rollback. The authority state is now checksum-protected,
atomically replaced under the daemon data directory, restored on restart, and
reapplies the legacy-write gate before serving begins.

Successful promotion disables legacy graph-change writes through the lexical
module write gate. Rollback performs a bounded full legacy snapshot rebuild for
every promoted scope, quiesces local writes, rechecks every authoritative
revision and fresh legacy cursor, records a deterministic catch-up digest, and
re-enables legacy writes only after its persistent compare-and-swap succeeds.
While native lexical authority is active, the unqualified legacy
hybrid channel and the legacy-only status endpoint fail closed with structured
`INDEX_NOT_READY`; Phase 8 does not introduce a replacement hybrid planner,
fusion algorithm, or misleading legacy status projection.

A local-host operator mailbox and explicit CLI commands are now available for
standalone and single-node Raft deployments:

```text
mycel admin lexical-cutover status --control-dir DATA_DIR/control
mycel admin lexical-cutover promote --control-dir DATA_DIR/control \
  --expected-revision REVISION --equivalence-report REPORT.json
mycel admin lexical-cutover rollback --control-dir DATA_DIR/control \
  --expected-revision REVISION
```

Promotion ingests a bounded, strict `native-lexical-equivalence.v1` report with
`qualified`, `compared_queries`, `mismatch_count`,
`complete_index_version_ids`, one `{index_version_id, space_id, domain_id,
revision}` record per version, and an RFC 3339 `completed_at`. It requires zero
mismatches and at least one comparison, checks the exact complete active-ready
version set and per-scope graph revisions twice with local writes
quiesced for the final check, and stores only its canonical digest. Commands use
private local files and bounded responses; ambiguous client timeouts require a
status read rather than a blind retry.

Multi-node Raft deployments now use the system-Raft
`ReplicatedCutoverAuthority`; a deployment that lacks it still fails closed with
`DISTRIBUTED_CUTOVER_UNAVAILABLE`. A replicated challenge binds the transition
kind, expected authority revision, qualification digest, exact scope revisions,
and deterministic plan digest. Every configured member—not merely a Raft
quorum—must acknowledge replica-local readiness before promotion or verified
legacy catch-up before rollback. An unavailable member blocks the existing
challenge until it recovers and acknowledges.

Serving-authority reads are linearizable. Authority, active challenge, and
acknowledgements are included in system-Raft snapshots, and committed ambiguous
outcomes are resolved by a subsequent authority read rather than by reopening
legacy writes. Distributed rollback catches every replica-local legacy artifact
up without claiming common projection ownership, quiesces with
`ModeLexicalCutover`, verifies exact local freshness, aggregates bounded digest
and revision evidence, and re-enables legacy writes only after the replicated
CAS commits. Recovered challenges are qualified before gRPC ingress starts.

## Phase 8G implementation checkpoint

The Go and Rust SDKs now provide typed lexical request/explain builders,
population and ranking validation, opaque continuation reuse, lexical result and
access-path evidence helpers, and stable structured lexical error-reason
classification. Boolean expression builders require at least two children to
match the daemon contract.

The Console retrieval path now supports typed lexical JSON expressions,
projection narrowing, exact/auto lexical accuracy, lexical evidence and work
statistics, Explain, and retained pagination. `/search` redirects to the typed
retrieval route and the qualified navigation no longer exposes the legacy
lexical request model. Source-only SDK and Console tests pass; complete Phase 8G
repository qualification and compatibility metadata updates remain pending.

## Phase 8H source-qualification checkpoint

Mycel Lab now defines four credential-free, non-destructive Phase 8 source
scenarios:

- `SR-LEXICAL-DAAT-EXECUTION-001`;
- `SR-LEXICAL-TYPED-RETRIEVAL-001`;
- `SR-LEXICAL-CUTOVER-001`; and
- `SR-LEXICAL-CLIENTS-001`.

Clean-head source runs previously passed all four scenarios with redaction
enabled. The synchronized report SHA-256 values were:

- clients: `64c60ad680ab77ed6819978524783bbeb24d94289939ab05f9b4d145838a46b3`;
- cutover: `ffbcc2121f7aaa8f87150430a49e06111e6d070232a6c970c3e603b834c8677a`;
- DAAT execution: `8ae302e4b547ba5e97a9efc48bc27a71016f091af40f4fe907f4bdb24721a6ca`;
- typed retrieval: `502cda068dfbd082c945d1a3a177fb239d1ba06e32342d630b0baf08d2e8a226`.

The cutover scenario now also executes the actual three-node system-Raft CAS
qualification and real-daemon recovery tests. Together they cover promotion,
all-member acknowledgement, blocked transition while a configured member is
unavailable, leader loss and reelection, empty-storage member recovery and
catch-up, retained native authority across abrupt daemon restart, replica-local
rollback catch-up, and successful rollback to legacy authority. A development
run of the expanded four-scenario suite passed with report SHA-256 values:

- clients: `dcfa95afa02a367ee2ddf6400f925d45f3746c88aeb05fd63293661c63399980`;
- cutover: `1a9aa20010b781860bc5a1c0c73358aa431b3a0f5e955c4d018f13918313e85c`;
- DAAT execution: `c8182892a99f5ddb2cbfc7c1555307abdd35edcba6abcc83b4f784612612d3ea`;
- typed retrieval: `cf37830279ea02ec08b4ee465f5f7dbd1d3617a52aff0e5ba8b89b4e261b3e91`.

These remain development/source-contract results, not Phase 13 production
performance evidence. Phase 8H remains open only for the complete synchronized
serial/race/vet/cross-platform/SDK/Console validation, clean-head reruns of the
expanded Lab scenarios, release-evidence refresh, and the final Phase 8 exit
review. Phase 9 implementation remains blocked until that review explicitly
approves it.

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
