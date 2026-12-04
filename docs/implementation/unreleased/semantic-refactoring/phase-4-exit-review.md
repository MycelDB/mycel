# Phase 4 exit review: embedding sets and authoritative vector storage

Status: **Approved**

Reviewed: 2026-12-04

Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.0

## Decision

Phase 4 is implementation-complete and approved to exit. Independently
addressable embedding sets, exact authoritative Float32 vectors, common
source-preconditioned publication, managed schema backfills, both SDKs, Console
and non-destructive Mycel Lab qualification are aligned across the six
repositories.

Phase 4 does not introduce a replacement retrieval service, HNSW, replacement
lexical indexes or a read-path switch. Existing semantic search remains on the
transitional stack until Phase 5 qualifies replacement retrieval. Phase 5 must
retain the authoritative set, snapshot, security and publication contracts
approved here.

No destructive Compose or k3d qualification was run. Destructive failover,
backup/restore and compaction scenarios remain separately approval-bound and are
not implied by this approval.

## Implemented evidence

### Authoritative set and vector state

- `EmbeddingService` and `DerivedDataService` are registered together only when
  both construct successfully. The complete create, batch put, finalize,
  publish, abort, delete, replace, get, list and export lifecycle is functional.
- Embedding metadata, exact vector bytes, mappings and vector-free `ChangeBatch`
  evidence commit through one consistency-domain transaction and one domain
  revision. Rejected commands consume no revision and exact replay returns the
  original revision and progress.
- Exact little-endian IEEE-754 Float32 bytes are authoritative. Finite
  subnormals and signed zero are preserved; non-finite values, overflow,
  dimension/type mismatches and invalid numerical contracts fail closed.
- `MYCLVEC1` segments use versioned 4 KiB headers, aligned fixed-width slots,
  CRC32C blocks and SHA-256 manifests. Replica-local placement remains outside
  public and Raft identities. Legacy `KEMBSEG2` files are not interpreted as the
  replacement format.
- Read handles pin one logical mapping snapshot. Exact ID, batch and scan reads
  remain valid through compaction until close, and old segments retire only
  after their final pin is released.

### Publication, security and managed generation

- Managed generation, external workers and caller uploads converge on one
  source-preconditioned publication path. A failed or obsolete replacement
  leaves the prior publication intact.
- Revision, publication, page, work, source-snapshot and invalidation evidence
  is HMAC-protected, expiring, scoped and opaque. Source values and vectors are
  absent from tokens, errors, diagnostics and checkpoints.
- Historical reads still apply current authorization invalidation and erasure.
  Deletion remains blocked while retained snapshots may reference a set.
- Commit-time authorization is rechecked immediately before embedding mutation.
  Domain revisions, generations, work epochs and source obligations are fenced
  without provider, graph-scan or physical work in deterministic Raft apply.
- Phase 3 embedding backfills now execute through deterministic set, batch,
  attempt and request identities. Provider-start fencing precedes provider
  access; exact vectors are staged and finalized before inference success.
- Post-provider-start ambiguity never publishes and is not automatically
  retried. Restart, lease reclaim and leader failover resume from committed
  progress without repeating a successful provider call. External-only work
  receives no managed credentials and waits for common-path publication.

### Recovery, snapshot and backup boundaries

- Graph Raft snapshot format 9 binds one committed domain/vector watermark,
  exact logical set state, mappings and vector manifests.
- Vector snapshot and Raft transfer chunks default to 4 MiB with a 16 MiB hard
  ceiling. Installation is checksum-verified, bounded-memory, rate-limited and
  resumable only at verified boundaries; replicas remain unready until complete
  validation.
- Missing or corrupt committed segments, vectors, mappings or transaction
  records fail closed. Uncommitted prepared tails remain invisible and are
  safely reclaimable.
- Quiesced backup staging preserves authoritative vector segments, manifests
  and location tables. Compaction conditionally publishes a durable
  replica-local mapping generation without changing domain revisions.

### Client operability

- Go and Rust SDKs expose exact Float32 import/export, explicitly checked
  Float64 convenience conversion, canonical set/batch digests, deterministic
  replay-safe batches, resumable uploads, request-preserving pagination,
  validated export streams and invalidation streams.
- Both SDKs reject repeated page tokens or cursor sequences and classify
  obsolete publication and source-precondition failures through structured
  reasons. Opaque evidence handles retain server values only for retransmission
  and do not expose token construction, parsing, comparison or ordering.
- Cross-SDK golden compatibility is fixed at batch digest
  `92d037969a47bf3175a7fdc6cf6dc12357da07535d2d3cad9268fc5fa7b2b673`
  and deterministic batch IDs `81b21e11-8778-57c1-983d-ff05fda6fba1`
  and `f6ef2278-bdc8-56b8-bce5-478a05511aeb`.
- Console provides capability-gated embedding-set inspection, upload,
  finalize, publish, abort, delete and no-overwrite JSONL export. Publish,
  abort and delete require explicit review; abort requires a reason.
- Tauri retains exact vector bytes and opaque evidence outside browser state.
  TypeScript receives neither raw vectors, physical locations, fingerprints,
  publication/source tokens nor revision tokens. JavaScript-visible integers
  remain decimal strings and transient vector input is cleared after upload or
  cancellation.
- Mycel Lab provides four credential-free, non-destructive Phase 4 scenarios
  with clean-tree fencing, exact source revisions, bounded output, redaction
  failure closure and `not_applicable_no_environment_created` image provenance.

## Qualified repository revisions

| Repository | Revision |
|---|---|
| `mycel-api` | `ac3506c60c60ef0f461fc1a32c08bb8bfc10e270` |
| `mycel` | `89b33c21f81c1fc67a77d2363a5313aa688a540d` |
| `mycel-go-sdk` | `88dcc4b66241a02cef0b8a637e729b758c6af468` |
| `mycel-rust-sdk` | `5c9c1a7bdb3f252d85cc6dc0b1dbc2ee9c4a298a` |
| `mycel-console` | `ad10820cbc72dfd39853bfb922b90f483a147629` |
| `mycel-lab` | `5b03f1eaa8fe3b6d42d4c3542e1d3339a5a902cd` |

Before exit, `refactor_semantic` was synchronized with the latest
`origin/develop` without rewriting published history. The final daemon merge
incorporated verified TLS for outbound cluster peer RPCs while retaining Phase 4
service registration, catalog Raft state, 16 MiB public gRPC vector transport
limits and shared peer-client authentication/TLS policy. Serial authoritative
Mycel validation passed after conflict resolution. The Rust SDK submodule was
then aligned to the final Phase 4 API revision; regeneration produced no binding
drift because the final API change added structured error-registry entries only.

## Validation

The final non-destructive validation set passed:

```text
cd mycel-api && make format && make test
cd mycel && GOWORK=off make test
cd mycel-go-sdk && GOWORK=off make test
cd mycel-rust-sdk && make ci
cd mycel-console && npm test -- --runInBand
cd mycel-console && npm run build
cd mycel-console && npm run validate:mycel-compatibility
cd mycel-console && cargo test --manifest-path src-tauri/Cargo.toml
cd mycel-lab && GOWORK=off make test
cd mycel-lab && make check-docs
cd mycel && make docs-check
git diff --check
```

Serial `GOWORK=off make test` remains the authoritative Mycel validation. The
final Rust SDK suite contained 52 SDK unit tests plus integration contracts;
Console contained 98 suites and 560 tests; Tauri contained 72 tests.

The controlled pre-Phase-5 exact-scan/catch-up foundation qualification also
passed:

```text
cd mycel
GOWORK=off go test ./internal/embedding/storage \
  ./internal/embedding/numerical ./internal/search/reference \
  -run '^(TestReadHandlePinsMappingPreservesBatchOrderAndRejectsUseAfterClose|TestCanonicalScoreMetrics|TestCoverageContractFixture)$' \
  -count=1
```

This qualifies exact authoritative scan mechanics, canonical scoring and the
bounded catch-up/fallback decision contract. Phase 5 still owns physical index
construction and end-to-end replacement retrieval equivalence.

## Clean-source Lab qualification

The clean-source Lab command passed:

```text
cd mycel-lab
GOWORK=off go run ./cmd/mycel-lab phase4 run-all \
  --workspace-root .. \
  --require-clean \
  --timeout 20m
```

| Scenario | Checks | Result | Report SHA-256 |
|---|---:|---:|---|
| `SR-EMBEDDING-LIFECYCLE-001` | 6 | passed | `sha256:41e1ec8a27cfced2c0a0a293827bbe00ef6b26f657c7bf854b72a90aa43d7713` |
| `SR-EMBEDDING-RECOVERY-001` | 5 | passed | `sha256:da2c8024015ccd6b1dead7d8d1a10ce2bdbc56b6386c6d39d27267ec0b53981e` |
| `SR-EMBEDDING-SNAPSHOT-001` | 6 | passed | `sha256:51c030ca2587b3608f3110a94c3c112a9023eae20142612e19e8cd466d99a34d` |
| `SR-EMBEDDING-CLIENTS-001` | 7 | passed | `sha256:149d8517b1aa25c48820418c6eda1b6ff1a43e804fb57abc2dd8e9f28d4faa64` |

Every report recorded clean and stable source, complete checks, successful
redaction, bounded logs and no created environment or image provenance
requirement.

## Exit conditions

- [x] Public Phase 4 API contracts and generated daemon/SDK bindings are aligned.
- [x] `EmbeddingService` and `DerivedDataService` are complete and registered as
  one all-or-nothing data-service group.
- [x] Managed, external and caller-uploaded vectors share one authoritative
  source-preconditioned publication path.
- [x] Set metadata, vector bytes, mappings and change evidence commit atomically
  at one domain revision.
- [x] Exact Float32 bytes survive replay, restart, snapshot/rejoin, backup staging
  and compaction tests.
- [x] Source-stale, obsolete-publication, incompatible-type, quota and corruption
  failures are structured and fail closed without replacing a valid publication.
- [x] Managed schema embedding backfills preserve lease, leadership, inference
  attempt, source and commit-time authorization fencing.
- [x] SDK and Console boundaries preserve opaque evidence, exact vector bytes and
  JavaScript-safe integer projections.
- [x] Four executable non-destructive Lab scenarios pass against clean, exact
  published source revisions.
- [x] Full cross-repository non-destructive validation is green.
- [x] Existing semantic search remains transitional and no replacement retrieval
  or physical index service was enabled early.
- [x] No destructive qualification was performed without separate approval.

## Phase 5 boundary

Phase 5 may implement the unified index catalog, exact replacement retrieval and
optional physical vector/lexical access paths. It must prove snapshot-complete
coverage against the exact authoritative scan reference, distinguish missing
derived data from index lag, enforce bounded catch-up/fallback budgets, preserve
current security invalidation on historical reads, and reject retrieval-backed
read-write transactions before index, provider, budget or mutation effects.
