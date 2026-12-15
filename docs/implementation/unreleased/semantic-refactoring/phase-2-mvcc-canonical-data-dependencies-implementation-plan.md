# Phase 2 MVCC, canonical data and dependency implementation plan

Status: Complete

Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.0, sections 22–24 and ADR-SR-001/002

## Outcome and boundaries

Phase 2 adds the revision, stable identity, snapshot, security-evidence and generic dependency foundations required by later derived-data and retrieval phases. Existing graph and search APIs remain operational. This phase does not register `DerivedDataService`, replacement retrieval RPCs, embedding catalogs, replacement vector storage or full lexical replacement.

The implementation is split into independently testable tranches. Public contracts follow the required repository order: `mycel-api`, generated daemon/SDK bindings, daemon implementation, Go SDK, Rust SDK, Console mappings and Lab fixtures.

## Repository and package map

### `mycel-api`

Additive common contracts under `api/proto/mycel/common/v1`:

- `revision.proto`: `DomainRevision`, exclusive `ReadContext`, opaque authorization token and `ReadSecurityEvidence`;
- `derived.proto`: transport-neutral entity/data references, source snapshots, freshness and source preconditions;
- `compatibility.proto`: authenticated server compatibility and feature-contract declarations;
- `operation.proto`: common long-running operation, progress, terminal status and resumable watch cursor;
- `error.proto`: stable retry disposition and typed Mycel error detail.

Extend:

- `common/v1/auth.proto` with authenticated `GetServerCompatibility`;
- `client/v1/graph.proto` read options/metadata with common read context, domain revisions and security evidence while retaining existing Raft diagnostic fields as transitional diagnostics;
- target contract checks so descriptor ownership, selector exclusivity, compatibility fields and structured-error shapes are executable.

No derived-data service is registered in Phase 2.

### Generated bindings

- regenerate `mycel/internal/gen` using `mycel/scripts/generate-proto.sh`;
- regenerate `mycel-go-sdk/gen/go` using `mycel-go-sdk/scripts/generate-proto.sh`;
- update the `mycel-rust-sdk/third_party/mycel-api` submodule to the Phase 2 API commit and regenerate with `make generate`;
- never hand-edit generated bindings.

### Daemon common API and read contexts

Packages:

- `internal/daemon/api/client`
- `internal/daemon/server`
- `internal/session/model` and `internal/session/service`
- `internal/graph/service`
- `internal/graph/storage`

Changes:

- implement authenticated server compatibility with fixed contract/version identifiers and no topology, credential, provider-body, raw-vector or inventory leakage;
- translate common `ReadContext` to latest, exact, minimum or read-only-transaction graph reads;
- expose `DomainRevision` rather than Raft indexes as public data revision evidence; retain raw indexes only in transitional/admin diagnostics;
- bind read metadata and future cursors to opaque current security evidence;
- add bounded snapshot leases and explicit snapshot-expired errors.

### Stable schema identity and canonical graph values

Packages:

- `internal/schema/model`
- `internal/schema/compile`
- `internal/schema/service`
- `internal/schema/storage`
- `internal/graph/model`
- `internal/graph/service`
- `internal/graph/storage`

Changes:

- add stable `EntityTypeID` and `FieldID` values and explicit entity-type field bindings;
- deterministically bootstrap existing IDs from a versioned namespace and persist them in the active schema;
- preserve IDs only through explicit existing IDs/rename metadata; ambiguous overlapping bindings fail validation;
- resolve a concrete entity plus namespace/name to exactly one declared field ID;
- retain dynamic path-keyed values for undeclared permissive fields;
- add internal identity-keyed canonical values alongside public name-keyed adapters;
- define canonical equality for nulls, numbers, maps, arrays and empty collections;
- track entity, labels/endpoints, payload, declared-field, dynamic-path and collection-membership revisions;
- record field/dynamic identities in authoritative graph `ChangeBatch` data.

### MVCC persistence and snapshots

Packages:

- `internal/graph/storage/checkpoint.go`
- `internal/graph/storage/store.go`
- `internal/graph/storage/txn.go`
- `internal/graph/service/raft_snapshot.go`

Changes:

- retain node/edge version histories and per-data-reference revisions across checkpoint reopen;
- advance graph Raft snapshots to include version histories, revision maps and security-invalidation state;
- restore each historical version at its original domain revision before publishing the restored store;
- add bounded snapshot leases and a retention watermark; Phase 2 does not delete versions still required by active snapshots, cursors, replay or backup boundaries;
- ordinary deletion remains revisioned MVCC data; security invalidation and erasure remain current overlays outside historical visibility.

### Monotonic security revisions

Packages:

- `internal/identity/service/principal`
- `internal/identity/storage/session`
- `internal/session/service`
- `internal/space/service`
- `internal/graph/storage`
- `internal/graph/service`
- `internal/daemon/api/client`

Changes:

- replace hash-derived public authorization revisions with monotonic nonzero counters scoped to principal authorization, auth session, space and domain;
- increment the exact counter in the same authoritative mutation that changes the relevant security state;
- encode the complete tuple as an opaque authenticated token; clients never compare components numerically;
- acquire multi-authority contexts using barrier/evaluate/re-read with bounded retry;
- recheck the tuple before finalized unary return and before each streaming batch;
- unrelated-principal changes do not advance another principal’s counter;
- retain inference authorization counters as separate provider fences.

### Generic derived dependencies

Packages:

- new `internal/derived/model`
- new `internal/derived/dependency`
- `internal/schema/compile`
- `internal/graph/storage`
- `internal/graph/service`
- `internal/graph/journal`

Changes:

- add `DataRef`, `SourceSnapshot`, `DerivationProvenance`, `DependencyEdge`, collection selector and freshness models;
- add a dependency/security record family to the Phase 1 authoritative transaction substrate;
- maintain forward and reverse dependency indexes;
- compile same-entity dependencies from stable schema identities;
- support idempotent explicit cross-entity and collection dependency registration with bounded fan-out;
- detect cycles in the derivation graph while allowing ordinary graph cycles;
- invalidate affected targets in the same authoritative graph/catalog transaction and include invalidations in `ChangeBatch`;
- evaluate transitive `MISSING`, `CURRENT`, `STALE` and `INVALID` against a selected data revision plus current security overlay;
- reject stale publication preconditions atomically.

### Transaction-local retrieval rejection

Packages:

- `internal/daemon/api/client/query_service.go`
- `internal/daemon/api/client/query_engine_semantic.go`
- existing lexical/semantic entry points

Changes:

- keep pure graph overlay behavior unchanged;
- reject lexical, semantic, vector, hybrid/profile and typed-vector execution in every read-write transaction, including an empty overlay;
- return `FAILED_PRECONDITION`, `google.rpc.ErrorInfo` domain `myceldb.io`, reason `TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED`, and typed retry disposition before index, provider, budget or mutation effects;
- permit side-effect-free explain with an explicit typed execution precondition.

### SDKs, Console and Lab

Go and Rust SDKs:

- add generated/common helpers for domain revisions, read-context builders, opaque security evidence, compatibility, operation cursors and structured errors;
- reject ambiguous read-context construction and never coerce revision/security tokens numerically;
- do not expose a derived-data client before its service phase.

Console:

- add thin Tauri mappings and TypeScript models for compatibility, opaque revisions, security evidence, operation status and typed errors;
- perform the authenticated compatibility handshake before enabling mutations;
- keep revision values as strings/opaque objects in JavaScript.

Mycel Lab:

- add non-destructive contract fixtures for compatibility, revision/read-context round trips, field identity migration, pinned MVCC reads, dependency invalidation and structured errors;
- destructive Compose/k3d scenarios remain separately approval-bound.

## Migration and recovery

- Existing schemas receive deterministic UUID bootstrap IDs from a fixed versioned namespace plus domain, entity kind, type, namespace and current name. IDs are persisted immediately and never recomputed after rename.
- Existing string-keyed graph records remain readable. New writes persist canonical identity-keyed values while retaining dynamic undeclared paths and public name adapters.
- Existing graph histories are reconstructed from authoritative append-only records. A checkpoint or snapshot that cannot prove required version/revision correspondence fails closed or falls back to full authoritative replay; it never invents field revisions.
- Scoped security counters bootstrap at revision `1` from authoritative current state. Legacy hash-derived tokens/cursors are rejected after cutover and hashes remain diagnostics only.
- Dependency state is empty at bootstrap unless a schema/published record proves an edge. Existing derived consumers are marked for rebuild rather than receiving guessed provenance.
- No automatic data reset is introduced.

## Executable acceptance

### API and generated bindings

```sh
make -C mycel-api format
make -C mycel-api test
MYCEL_API_ROOT=../mycel-api ./mycel/scripts/generate-proto.sh
MYCEL_API_ROOT=../mycel-api ./mycel-go-sdk/scripts/generate-proto.sh
make -C mycel-rust-sdk generate
```

### Daemon

```sh
cd mycel
GOWORK=off go test ./internal/schema/... ./internal/graph/storage ./internal/graph/service ./internal/derived/... ./internal/identity/service/principal ./internal/session/service ./internal/space/service ./internal/daemon/api/client ./internal/clustering/consensus
GOWORK=off make test
git diff --check
```

Required tests include:

- same-field conflict and independent-field commit;
- no-op canonical equality and selective field revision changes;
- stable-ID bootstrap, explicit rename preservation and ambiguity rejection;
- permissive dynamic-field access and stable-contract rejection;
- pinned read across update/delete, checkpoint reopen and Raft snapshot restore;
- snapshot expiry and minimum-revision route/wait/fail behavior;
- monotonic change-away-and-back counters and unrelated-principal stability;
- current security invalidation/erasure against pinned data revisions;
- selective/transitive/collection invalidation, cycle rejection, bounded fan-out and idempotent publication;
- source-precondition publication race rejection;
- read-write retrieval rejection before side effects;
- compatibility/error/revision round trips through daemon, Go SDK, Rust SDK and Console fixtures.

### Cross-repository

Run each repository’s documented non-destructive test target after generated alignment. Do not run destructive Compose/k3d qualification without separate explicit approval.

## Exit criteria

- public common contracts and generated bindings are synchronized in repository order;
- graph MVCC histories and per-data-reference revisions survive restart, checkpoint and snapshot;
- stable schema IDs and canonical declared values are persisted without breaking existing graph reads;
- security evidence is monotonic, opaque and current rather than hash-derived;
- dependency invalidation is authoritative, transitive and atomic with source commits;
- existing graph/search behavior remains functional;
- all non-flaky repository validation is green and Phase 2 evidence is recorded before Phase 3 begins.
