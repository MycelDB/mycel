# Phase 11 managed inference, generation cutover and replacement qualification implementation plan

Status: Complete; approved for the non-destructive replacement scope under [Phase 11 exit review](phase-11-exit-review.md)

Branch: `refactor_retrieval_phase11`

Authority: [semantic retrieval/storage refactoring plan](../semantic-retrieval-storage-refactoring-plan.md),
[Phase 10 exit review](phase-10-exit-review.md), Technical Design Baseline 2.1,
and ADR-SR-012/013.

## Objective

Make the generic derived-data, embedding-set publication and authorized managed
inference paths authoritative for both Mycel-managed and external stored
embedding generation. Register safe retrieval-storage inspection and
confirmation-gated action planning before Phase 12 removes legacy semantic and
storage components.

Phase 11 is additive. Legacy RPC symbols remain available only as transitional
adapters and are not expanded into a compatibility promise.

## Non-negotiable invariants

- graph commits and deterministic Raft apply never wait for or invoke providers;
- every provider access follows authoritative attempt admission, budget
  reservation, authorization and provider-start fencing;
- query embedding stays synchronous and ephemeral; stored generation stays
  asynchronous and durable;
- immutable definition generation mode is authoritative:
  `MYCEL_MANAGED`, `EXTERNAL`, or `EITHER`;
- `MYCEL_MANAGED` rejects external publication, `EXTERNAL` never invokes a
  stored-generation provider, and `EITHER` allows exactly one valid origin per
  durable work epoch;
- leases only suppress duplicate work; they do not grant publication authority;
- source revision, upstream freshness, work epoch, definition/type/profile,
  attempt and publication preconditions are rechecked before publication;
- failed or ambiguous generation never replaces a prior valid publication;
- retries after provider-start ambiguity do not repeat the same external effect;
- physical maintenance and provider work remain outside deterministic Raft apply;
- storage inspection is read-only and returns no absolute local paths, secrets,
  source text, raw vectors or provider bodies;
- storage plans bind the complete classified inventory and exact digest;
- storage apply requires current plan evidence, an explicit confirmation token,
  idempotency and every applicable quiescence/backup/non-regenerable-data
  safeguard;
- authoritative or ambiguous state is never silently deleted, repaired,
  overwritten or reclassified;
- destructive Compose/k3d and authoritative reset qualification remains
  approval-bound and requires `--confirm-destructive`.

## Delivery order

1. `mycel-api`
2. `mycel`
3. `mycel-go-sdk`
4. `mycel-rust-sdk`
5. `mycel-console`
6. `mycel-lab`

Published branches advance only through additive commits.

## Phase 11A — Public maintenance and retrieval-storage contract

### Paths

- `mycel-api/api/proto/mycel/admin/v1/retrieval_maintenance.proto`
- `mycel-api/api/proto/mycel/admin/v1/retrieval_storage.proto`
- `mycel-api/docs/semantic-refactoring/`

### Contract

- retain and complete managed generation, backfill, reconciliation,
  retry/get/list/watch/cancel maintenance operations;
- add typed generation/reconciliation target and sanitized status evidence;
- add `AdminRetrievalStorageService` inspect, plan, apply and operation APIs;
- classify inventory as authoritative, rebuildable derived or ambiguous legacy;
- bind plans to inventory digest, scope, requested action, consequences,
  requirements and expiry;
- require exact plan digest, opaque confirmation token and idempotency on apply;
- model quiescence, verified backup/export and external-regeneration
  acknowledgement requirements explicitly;
- expose stable `retrieval.storage.inspect` and `retrieval.storage.apply`
  authorization semantics and structured storage compatibility failures.

### Gate

- `make format`, `make test` and Buf breaking review against Phase 10;
- descriptor, operation, capability and error contracts pass;
- no generated bindings are committed in `mycel-api`.

## Phase 11B — Authoritative generation work and origin arbitration

### Paths

- `mycel/internal/derived/`
- `mycel/internal/embedding/`
- `mycel/internal/schema/`
- `mycel/internal/daemon/app/`

### Contract

- stale/missing discovery, source snapshots and invalidations flow through
  `DerivedDataService` ownership;
- stored vectors flow through authoritative embedding-set create/batch/finalize/
  publish/abort ownership;
- one durable work epoch owns one satisfied source snapshot and one origin;
- `EITHER` uses first valid publication wins under authoritative commit
  preconditions;
- explicit regeneration creates a new epoch; duplicate workers cannot supersede
  a satisfied epoch;
- source or dependency change after read rejects obsolete publication;
- managed/external failures preserve the previous active set.

### Gate

- generation-mode matrix and origin race tests;
- stale source, duplicate worker, explicit regeneration and predecessor tests;
- restart, checkpoint, retention-gap and invalidation-subscription tests.

## Phase 11C — Managed generation inference authority

### Paths

- `mycel/internal/inference/`
- `mycel/internal/daemon/app/schema_embedding_backfill.go`
- `mycel/internal/maintenance/`

### Contract

- use a dedicated service principal with explicit on-behalf-of scope;
- atomically reserve attempt identity and provider budget before provider access;
- fence authorization, leadership/lease and source work before provider start and
  before terminal embedding publication;
- preserve duplicate-attempt replay, conservative ambiguity and sanitized
  terminal evidence;
- separate storage/index scheduler admission from provider concurrency and
  budgets while retaining explicit host-resource admission;
- graph writes succeed independently of provider availability.

### Gate

- denied, rate-limited, timed-out, failed and ambiguous provider tests;
- no provider call during graph commit, Raft apply, invalidation, publication,
  index work, compaction, backup or storage inspection;
- attempt/budget/provider-start ordering and retry identity tests.

## Phase 11D — Retrieval maintenance serving

### Paths

- `mycel/internal/daemon/api/admin/retrieval_maintenance_service.go`
- `mycel/internal/daemon/app/`
- `mycel/internal/daemon/server/`

### Contract

- managed generation/backfill/reconciliation operations use replacement owners;
- statuses distinguish logical intent, provider attempt state, work epoch,
  authoritative publication and node-local index progress;
- retry creates or selects safe attempt identity according to external-effect
  state;
- get/list/watch/cancel remain reconnectable, bounded and sanitized;
- transitional semantic maintenance routes only unambiguous requests to the
  replacement owner and otherwise returns replacement-required.

### Gate

- operation idempotency, restart, reconnect, cancel and terminal retention tests;
- authorization and exact-scope tests;
- no raw source/provider/vector data in operation state or diagnostics.

## Phase 11E — Retrieval-storage inventory and guarded actions

### Paths

- `mycel/internal/retrieval/storage/`
- `mycel/internal/daemon/api/admin/retrieval_storage_service.go`
- `mycel/internal/daemon/server/`
- `mycel/internal/cli/cmd/`

### Contract

- inspect the complete scope inventory without mutation;
- classify authoritative catalog/vector/attempt/transaction state, rebuildable
  index artifacts and ambiguous legacy roots;
- emit stable item identities and bounded consequences without local paths;
- plan against one exact inventory digest and retain bounded expiring evidence;
- reject stale digest, stale plan, wrong scope/action and reused confirmation;
- apply only explicit supported actions through subsystem owners;
- authoritative reset requires quiescence, verified backup/export outside
  development, explicit external-data acknowledgement and replicated
  tombstone/deletion transactions;
- unknown or ambiguous roots block readiness and automatic cleanup.

### Gate

- read-only inspection, deterministic digest and redaction tests;
- stale plan/digest, confirmation, authorization and idempotency tests;
- backup/quiescence/non-regenerable-data precondition tests;
- cancellation/restart and no-silent-delete tests.

## Phase 11F — SDKs

### Paths

- `mycel-go-sdk/`
- `mycel-rust-sdk/`

### Contract

- regenerate from the pinned Phase 11 API;
- add typed managed generation/backfill/reconciliation helpers;
- add retrieval-storage inspect/plan/apply and operation helpers;
- preserve opaque plan digests, confirmation tokens, cursors and etags;
- require explicit acknowledgement builders for destructive consequences;
- expose sanitized structured storage errors without message parsing.

### Gate

- full Go and Rust workspace tests;
- generated provenance and compatibility checks;
- examples contain no secrets, source text, raw vectors or unsafe defaults.

## Phase 11G — Console

### Paths

- `mycel-console/src-tauri/src/commands/`
- `mycel-console/src/features/intelligence/`
- `mycel-console/src/features/retrieval/`
- `mycel-console/src/services/`
- `mycel-console/src/types/`

### Contract

- show generation/reconciliation operations with reconnect/cancel;
- expose retrieval-storage inspection as read-only diagnostics;
- review complete plan consequences and requirements before apply;
- keep plan digest, confirmation token and opaque evidence inside Tauri where
  possible;
- require capability checks and explicit typed acknowledgement for apply;
- never expose local paths, raw vectors, provider bodies or secrets;
- add no Console-only repair, classification or authority semantics.

### Gate

- Tauri tests, Jest/controller tests, production build and compatibility check;
- explicit confirmation and stale-plan behavior tests;
- no hidden apply/reset/archive/rebuild behavior.

## Phase 11H — Lab qualification and exit

### Paths

- `mycel-lab/internal/reliability/phase11/`
- `mycel-lab/internal/reliability/spec/`
- `mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-11-*.json`

### Non-destructive scenarios

- generation-mode and origin arbitration source contracts;
- managed attempt/budget/provider fencing;
- graph-write independence from provider failure;
- operation reconnect/cancel/retry and redaction;
- storage inspect/plan/stale-digest/confirmation preconditions;
- API/SDK/Console replacement operability;
- backup/restore and restart source contracts.

### Approval-bound scenarios

- three-node managed and external generation with leader changes;
- interrupted operation and retained-volume restart;
- authoritative storage reset/migration;
- destructive Compose/k3d backup/restore and cutover.

These scenarios are implemented but not executed without explicit approval and
`--confirm-destructive`.

### Exit gate

- synchronized clean heads across all six repositories;
- authoritative serial daemon, docs, race and platform checks;
- complete API/SDK/Rust/Console validation;
- clean-source non-destructive Phase 11 reports with redacted bounded artifacts;
- separately approved destructive evidence where required for final cutover;
- final legacy inventory/conversion result and formal Phase 11 exit review.

## Initial source checkpoint

Phase 11 starts from the approved Phase 10 heads:

| Repository | Revision |
| --- | --- |
| `mycel-api` | `28b3745de044af1cfc69c84f4a91ee0a14b899dc` |
| `mycel` | `2e8c6a94720c7dd0abcf420a09ae165c3e57ae39` |
| `mycel-go-sdk` | `daad5f2ef93f0c26dfbc106f1056d14e7124c285` |
| `mycel-rust-sdk` | `6f5b13a200a543fa4497e3f95a474a5c60a5f068` |
| `mycel-console` | `cbd9c37178ba7c5c19891f3b7c945898bbaf0ea7` |
| `mycel-lab` | `b6bc2523413a079a4553242dfdf6b91c5770b1e8` |
