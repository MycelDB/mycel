# Phase 11 managed inference, generation cutover and replacement qualification exit review

Status: Approved for the non-destructive Phase 11 replacement scope; destructive storage mutation and operational cutover remain deferred

Branch: `refactor_retrieval_phase11`

Authority: [Phase 11 implementation plan](phase-11-managed-inference-generation-cutover-implementation-plan.md),
[Phase 10 exit review](phase-10-exit-review.md), Technical Design Baseline 2.1,
and ADR-SR-012/013.

## Decision

Phases 11A–11H are implemented and qualified for the approved non-destructive
scope. MycelDB now has authoritative managed/external stored-generation modes,
provider-fenced asynchronous replacement generation, durable replacement
maintenance operations, read-only retrieval-storage inspection, digest-bound
planning, guarded subsystem-owner apply, Go and Rust helpers, capability-gated
Console operation and storage controls, and clean-source Lab qualification.

Phase 11 is approved. This approval does not make ambiguous legacy archive or
authoritative embedding reset applicable, authorize destructive Compose/k3d or
retained-volume qualification, advance compatibility metadata, authorize broad
legacy removal, reopen any ANN family, or establish Phase 13 production-scale
or latency claims.

## Delivered

- authoritative `MYCEL_MANAGED`, `EXTERNAL` and `EITHER` generation modes on
  immutable embedding-definition versions;
- one durable work epoch shared by managed and external origins, with first
  valid publication authority for `EITHER` and no authority assigned to failed
  or merely prepared work;
- managed stored generation through the dedicated
  `managed-generation.worker` service principal with explicit on-behalf-of
  identity, authorization, attempt, budget and provider-start fences;
- asynchronous durable stored generation while query embeddings remain
  synchronous and ephemeral;
- replacement managed-generation, embedding-backfill, reconciliation, rebuild
  and compaction operations with exact scope authorization, deterministic
  idempotency, get/list/watch/cancel/retry and bounded terminal retention;
- node-local maintenance operation persistence under the daemon data directory;
  interrupted pending/running work becomes terminal `DAEMON_RESTARTED` evidence
  and can be retried only through its reconstructed qualified owner;
- read-only retrieval-storage inspection with stable opaque item identities,
  complete deterministic inventory digests and classified authoritative,
  rebuildable, ambiguous and unknown state;
- plans bound to exact scope, action, revision, inventory digest, selected item
  identities, consequences, requirements, expiry and opaque confirmation
  evidence;
- apply-time reinspection, stale-evidence rejection, exact confirmation,
  idempotency, cancellation, durable operation evidence and structured storage
  compatibility errors;
- `SafeExecutor` dispatch through qualified subsystem owners only, with lexical
  derived generation rebuild using `rebuildAsyncLexicalFromGraphSnapshot` and
  no direct filesystem mutation;
- fail-closed non-applicability for ambiguous legacy archive, authoritative
  embedding reset and unowned derived item kinds;
- Go and Rust typed generation, backfill, reconciliation, retrieval-storage and
  operation helpers that preserve daemon evidence rather than synthesizing
  digests, confirmations, cursors or preconditions;
- Console retrieval-storage inspection, complete plan review, exact typed
  confirmation, backup/external-data acknowledgement, apply, polling and cancel
  controls while opaque plan evidence remains inside Tauri;
- Console managed-generation/backfill controls plus retained operation
  reconnect, retry and cancel, gated by `retrieval.maintenance.manage`;
- bounded Console list/get polling for reconnectable status. A separate
  renderer streaming bridge is not required for Phase 11 because daemon and SDK
  watch APIs remain resumable and authoritative, and Console never interprets
  cursors or operation authority;
- five non-destructive Mycel Lab Phase 11 source scenarios, bounded redacted
  reports and separately declared approval-bound operational scenarios.

## Permanent contracts

- `mycel-api/docs/semantic-refactoring/phase-11-api-gap-audit.md`
- `mycel-api/docs/semantic-refactoring/phase-11-buf-breaking-report.md`
- `mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-11-managed-generation-storage-v1.json`
- managed-generation principal `6ba449d3-61a1-57e8-97a8-b053466f14ae`
- managed-generation role `managed-generation.worker`
- planner identity `qrx12`
- GQL retrieval extension `search-v1`
- resource policy `query-resource-v1`
- production vector family `FLAT_EXACT`

## Final storage inventory and action disposition

No Phase 11 qualification run converted, deleted, reclassified or silently
repaired stored data. The accepted disposition is:

| Inventory/action class | Phase 11 disposition |
| --- | --- |
| Authoritative catalog, vector, inference-attempt and graph-transaction state | Preserved; inspection only; never directly mutated by retrieval-storage maintenance |
| Qualified lexical derived generations | Rebuild applicable through the lexical subsystem owner after exact reinspection and plan validation |
| Other derived item kinds without a qualified owner | Non-applicable and fail closed |
| Ambiguous legacy roots | Retained and reported; archive is non-applicable |
| Unknown storage | Blocks readiness or apply; never automatically repaired, overwritten, reclassified or deleted |
| Authoritative embedding reset | Non-applicable until backup verification, quiescence verification, explicit external-data safeguards and replicated logical tombstone/deletion owners are qualified |

`initializeRetrievalStorage` intentionally has no `BackupVerifier` or
`QuiescenceVerifier`. That absence is an enforcement boundary, not permission to
skip those safeguards. Phase 12 removal work must not remove compatibility paths
or formats whose safe retirement depends on any non-applicable action above.

## Qualification

The qualification set included:

- API formatting, lint, semantic contract checks and Buf breaking review against
  `refactor_retrieval_phase10`;
- repeated authoritative serial `GOWORK=off make test` in `mycel`, including
  generated contracts, daemon-only, public-surface and `go test -p 1 ./...`;
- focused race tests for retrieval-storage and retrieval-maintenance operation
  state, restart, idempotency and cancellation;
- daemon documentation and diff checks;
- Go SDK full and race tests for typed maintenance and storage helpers;
- Rust SDK formatting, `make ci`, workspace tests and generated-provenance
  checks;
- Console full Jest suite (105 suites, 580 tests), production TypeScript/Vite
  build, Tauri Rust tests (87 tests), Rust formatting and diff checks;
- complete Mycel Lab tests and clean-source Phase 11 `run-all --require-clean`.

The qualified synchronized implementation heads were:

| Repository | Revision |
| --- | --- |
| `mycel-api` | `bc05cabdf780c0a2e72b630745c0b269405bd9a7` |
| `mycel` | `a01e08950920c0503771354378dfba7b8878f300` |
| `mycel-go-sdk` | `34b5d4755707d0bbe89ddc5918c035759a96357f` |
| `mycel-rust-sdk` | `14c2a477cf043819f869f487813ca6ec7d4daa73` |
| `mycel-console` | `bfdecb7a71064049436fb19ca85b29acaae41bc8` |
| `mycel-lab` | `4fbb5329b985852edc41710f4853c40b08d76ec3` |

Every accepted clean-source report recorded `status=passed`,
`sourceStable=true`, `redactionPassed=true` and `requireClean=true`:

| Scenario | Accepted artifact directory | Report SHA-256 |
| --- | --- | --- |
| `SR-GENERATION-AUTHORITY-001` | `sr-generation-authority-001-20261215-023515.980789000` | `0616783215ef1a7f620629207a621bbd34d0a94ee7132716d0f38d7f122d5e45` |
| `SR-MAINTENANCE-OPS-001` | `sr-maintenance-ops-001-20261215-023528.188313000` | `c9b501a7dd19528ee14a2908ac4dcdabe6379b411e0126f5f02204cb1992be55` |
| `SR-PHASE11-CLIENTS-001` | `sr-phase11-clients-001-20261215-023534.134690000` | `fb32df70075982dc68ed56b0a7b73b2fe38c7e7813f994527de804b286454ec2` |
| `SR-PHASE11-QUALIFICATION-001` | `sr-phase11-qualification-001-20261215-023556.729284000` | `b6dcdd866262dc9663670492cf457d02ff2785fe01cdc628c3870ddc36ae91d4` |
| `SR-STORAGE-GUARDS-001` | `sr-storage-guards-001-20261215-023600.032528000` | `aa222ef2d737e6a68581a6bdea51fc0dd2c96b19fda3b860ffaa57fe776fcb18` |

The accepted reports were produced under the external artifact root
`/tmp/mycel-phase11-final/`; report projections redact that root to
`[ARTIFACT_ROOT]`. These are source-contract and development correctness
reports, not destructive operational or production performance evidence.

## Security and failure review

- graph commits, deterministic Raft apply, backup capture and storage inspection
  do not invoke or wait for providers;
- managed provider access occurs only after authoritative attempt admission,
  budget reservation, current authorization and leader/lease/source fences;
- failed or prepared work cannot replace or block an earlier valid publication;
- maintenance operation state contains only bounded sanitized identifiers and
  status evidence, not idempotency keys, source text, provider bodies,
  credentials or raw vectors;
- retrieval-storage diagnostics and renderer projections expose no absolute
  paths, unrestricted file contents, raw vectors, query/source text,
  credentials, provider bodies, inventory digests, plan digests or confirmation
  tokens;
- apply re-inspects exact scope and item identities and rejects stale plans,
  reused confirmation, wrong action/scope or unsupported owners;
- unknown and ambiguous storage remains preserved and fail closed;
- physical maintenance and provider work remain outside deterministic Raft
  apply;
- operation interruption is explicit terminal evidence, never ambiguous replay.

## Accepted unrelated validation exceptions

- Windows `myceld` compilation remains blocked by the pre-existing Unix-only
  `unix.Statfs_t`/`unix.Statfs` references in cluster restore code;
- daemon `go vet` retains the previously recorded possible `stopServer` context
  leak;
- Rust `cargo clippy --workspace --all-targets -- -D warnings` remains blocked by
  the existing `crates/mycel/build.rs` `unnecessary_map_or` finding;
- Console's separate Sonar gate retains the previously recorded duplication and
  `String.localeCompare` findings;
- one earlier full daemon run transiently reported a lexical-cutover pending
  request; the isolated test and authoritative serial full rerun passed.

No exception applies to generation authority, provider fencing, operation
persistence, storage redaction, exact plan evidence, qualified owner dispatch,
fail-closed unsupported actions or Console capability/confirmation boundaries.

## Deferred approval-bound evidence

The following declared scenarios were not authorized or executed and remain
required before their corresponding operational claim:

- `SR-PHASE11-RAFT-GENERATION-APPROVAL-001`: three-node managed/external
  generation with leader changes;
- `SR-PHASE11-RESTART-APPROVAL-001`: interrupted operation with retained-volume
  restart;
- `SR-PHASE11-RESET-APPROVAL-001`: authoritative storage reset/migration;
- `SR-PHASE11-CUTOVER-APPROVAL-001`: destructive Compose/k3d backup, restore and
  cutover.

Each remains approval-bound and requires `--confirm-destructive`. Source
qualification must not be relabeled as this operational evidence.

## Boundaries retained

Flat/exact remains the only production-vetted vector family. HNSW, Vamana,
IVF-Flat and IVF-PQ remain closed. Archive and authoritative reset remain
non-applicable. Compatibility metadata remains unchanged until every relevant
replacement and retirement path is operationally qualified. Phase 12 may begin
only with a fresh coordinated additive branch and may remove only surfaces whose
replacement is explicitly qualified; deferred storage, backup, quiescence,
replicated-deletion and operational-cutover dependencies remain protected.
Phase 13 distributed hardening, benchmarks, live Console qualification,
operational documentation and release claims remain separately gated.

Every Phase 8–10 snapshot, authorization, exactness, continuation, recovery,
cache, graph, profile, cutover and fail-closed invariant remains authoritative.

## Exit decision

Phase 11 is approved and complete for its non-destructive replacement scope.
The deferred actions and operational scenarios above remain closed rather than
partially implemented. Any Phase 12 work requires its own coordinated additive
branch, implementation plan, qualification evidence and exit decision.
Published history remains additive and must not be rebased or rewritten.
