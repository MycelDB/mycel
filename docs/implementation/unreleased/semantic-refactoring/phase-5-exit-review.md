# Phase 5 exit review: unified index catalog and exact vector retrieval

Status: **Approved**

Reviewed: 2026-12-05

Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.0

## Decision

Phase 5 is implementation-complete and approved to exit. The authoritative
logical index and security-population catalog, replica-local crash-safe Flat
generations, online build/catch-up/readiness orchestration, exact retrieval read
views, managed query embeddings, retained continuations, daemon APIs, both SDKs,
Console workflows and non-destructive Mycel Lab qualification are aligned across
the six repositories.

Phase 5 remains exact-vector-only. It does not introduce HNSW, replacement
lexical retrieval, hybrid fusion, Search Profiles or a replacement GQL `SEARCH`
operator. Existing semantic and lexical services retain their prior behavior and
are not advertised through the Phase 5 retrieval surface.

No destructive Compose or k3d qualification was run. Multi-node disruption,
backup/restore and destructive compaction qualification remain separately
approval-bound and require `--confirm-destructive`; they are not implied by this
approval.

## Implemented evidence

### Authoritative index state and local generations

- Logical indexes, immutable versions, security-population versions, lifecycle
  transitions and operation intent are authoritative consistency-domain state.
  Rejected commands consume no revision and idempotent replay returns the
  original revision and operation identity.
- Replica-local Flat generations store sorted embedding identities and bounded
  manifests, never authoritative scores or raw vector authority. Exact scores
  are always recomputed from canonical little-endian Float32 bytes.
- Build, checkpoint, catch-up, replacement and activation remain outside Raft
  apply. Generation publication is atomic; journal gaps force a fresh rebuild;
  corrupt rebuildable artifacts are quarantined and fenced.
- Activation requires compatible local readiness for every non-empty logical
  partition. A failed replacement leaves the active version and predecessor
  generation serving, and pinned readers delay predecessor retirement.
- Leader promotion changes fencing identity and resumes or rebuilds only from
  committed, contiguous state. Physical generations remain node-local and are
  not promoted into public revision or catalog authority.

### Exact retrieval, coverage and security

- Typed vectors use validated finite Float32 bytes and never invoke inference.
  Natural-language requests resolve immutable definition/profile contracts,
  authorize before provider or budget effects, invoke the provider once and
  retain ephemeral continuation state server-side.
- Retrieval freshness, coverage, accuracy and partial-result policy remain
  independent. `INDEX_ONLY` never waits or falls back; `WAIT_FOR_INDEX` waits
  only within its effective deadline; `SNAPSHOT_COMPLETE + EXACT` proves
  complete authorized coverage or fails explicitly.
- Pending exact scan, full exact scan and authorized-ID-first exact fallback are
  bounded independently. Fine-grained populations without authorized-ID-first
  enumeration fail closed with `SECURITY_POPULATION_UNSUPPORTED`.
- Exact candidate identity, score, entity aggregation and deterministic ordering
  are recomputed from authoritative vectors. Current security is checked before
  vector access and rechecked before final publication.
- Read-write retrieval is rejected before continuation inspection, index/vector
  access, provider invocation, budget effects or mutation effects. Explanation
  remains read-only and performs no scoring, provider, continuation, budget or
  graph mutation work.

### Continuations, maintenance and structured errors

- Snapshot and continuation leases are fixed at two minutes by default, bounded
  by ten minutes and linked so a continuation cannot outlive its snapshot.
  `SNAPSHOT_EXPIRED` and `CURSOR_EXPIRED` remain distinct
  `FAILED_PRECONDITION` failures with retry disposition `NEW_IDENTITY`.
- Continuation tokens are authenticated, request-bound and contain no query
  text, raw vectors, prompts, provider bodies or credentials. Restart-safe
  retained state is encrypted, bounded to 4,096 states, 16 MiB per state and
  128 MiB total, and corrupt state is quarantined.
- Replicated operation intent and node-local maintenance progress share one
  bounded API. Inspect, validate, rebuild, compaction, managed generation,
  backfill, reconciliation, retry, watch and safe cancellation preserve domain
  scope and shared maintenance admission.
- Expected failures use `google.rpc.ErrorInfo` domain `myceldb.io`, stable reason
  registration, retry disposition and bounded typed Mycel details. Revisions,
  limits, counts, node IDs and byte sizes crossing JSON/JavaScript boundaries
  remain decimal strings.

### Client operability and evidence isolation

- Go and Rust SDKs expose exact typed-vector and natural-language builders,
  caller-lowered coverage budgets, exact Float32 helpers, request-preserving
  pagination, repeated-token rejection, side-effect-free explain helpers,
  server-preconditioned index lifecycle and the complete maintenance surface.
- Both SDKs preserve unknown structured-error reasons and typed retrieval,
  revision, resource, limit and inference evidence without parsing human error
  messages. Lifecycle identities fail closed before transport and etag bytes are
  copied only from server responses.
- Console provides exact-capability-gated Exact Retrieval and Indexes features.
  It renders logical/version/generation, access-path, fallback, missing-derived,
  revision, limit and operation evidence with string-safe integers.
- Query text and vector drafts are memory-only and cleared after execution.
  Daemon continuation tokens, raw Float32 bytes and opaque preconditions remain
  inside Tauri/Rust. The browser receives only local retrieval-session handles.
- Lifecycle, rebuild, compaction, reconciliation, deletion and cancellation
  require explicit review. Concurrent Tauri retrieval reservations enforce the
  4,096-session cap before provider or retrieval execution.
- Mycel Lab provides four credential-free, non-destructive Phase 5 scenarios
  with clean-source fencing, exact source provenance, bounded logs, fail-closed
  forbidden-token handling and workspace paths represented as `[WORKSPACE]`.

## Qualified repository revisions

| Repository | Revision |
|---|---|
| `mycel-api` | `96193aec0800a2cadda987ff7b9cf8ede9a6b976` |
| `mycel` implementation and benchmark | `f566429a7337d854483c57e0080a827cfd9386e8` |
| `mycel-go-sdk` | `ad19573b9d3d28a67f8a38856c67420466e815ec` |
| `mycel-rust-sdk` | `131ae7ebf2e5700f2e9b732a7428d29a43ddd365` |
| `mycel-console` | `2ac7a0f55f052b787cf00493d558b56e1e48b0d1` |
| `mycel-lab` | `a620697d78e277908116ba1ea9d890d3a4ef2a22` |

The source protobuf contract remains the published Phase 5 API revision
`406f5eabe899ca7918fb4f455a9278ff6c7bfbe9`; the additive stable error-reason
registry revision is `96193aec0800a2cadda987ff7b9cf8ede9a6b976`. The daemon
release pin and Rust SDK API submodule both resolve to the latter revision.
Daemon, Go SDK and Rust SDK regeneration produced no generated binding drift.
The Console CI and macOS release workflows pin the exact Rust SDK Phase 5
revision shown above.

## Validation

The complete non-destructive validation train passed:

```text
cd mycel-api && make format && make test
cd mycel && MYCEL_API_ROOT=../mycel-api ./scripts/generate-proto.sh
cd mycel-go-sdk && MYCEL_API_ROOT=../mycel-api make generate
cd mycel-rust-sdk && MYCEL_API_ROOT=<absolute mycel-api checkout> make generate
cd mycel && GOWORK=off go test ./internal/index/... ./internal/retrieval/... \
  ./internal/projection ./internal/embedding/... ./internal/graph/storage \
  ./internal/graph/service ./internal/query/... ./internal/daemon/api/admin \
  ./internal/daemon/api/client
cd mycel && GOWORK=off make test
cd mycel-go-sdk && GOWORK=off make test
cd mycel-rust-sdk && make ci
cd mycel-console && npm test -- --runInBand
cd mycel-console && npm run build
cd mycel-console && npm run validate:mycel-compatibility
cd mycel-console && cargo test --manifest-path src-tauri/Cargo.toml
cd mycel-console && cargo check --manifest-path src-tauri/Cargo.toml
cd mycel-lab && GOWORK=off make test && make check-docs
cd mycel && make docs-check
git diff --check
```

Serial `GOWORK=off make test` remains the authoritative daemon validation. The
final Rust SDK suite contained 58 SDK unit tests plus integration contracts;
Console contained 100 Jest suites and 566 tests; Tauri contained 76 tests.
Compatibility validation pinned Rust SDK
`131ae7ebf2e5700f2e9b732a7428d29a43ddd365` for CI and macOS release builds.

## Controlled exact-retrieval benchmark

The committed benchmark runs exhaustive canonical scoring over deterministic
2-component Float32 populations and verifies that every candidate is scored:

```text
cd mycel
GOWORK=off go test ./internal/retrieval/service -run '^$' \
  -bench '^BenchmarkVectorExactSearch$' -benchmem -benchtime=200ms -count=5
```

Environment: Darwin arm64, Apple M4 Max, Go benchmark concurrency suffix `-16`.
The benchmark is an informational exact-scan baseline, not a release latency
SLO.

| Population | Median ns/op | Observed throughput | B/op | allocs/op |
|---:|---:|---:|---:|---:|
| 100 | 14,731 | 49.46–55.90 MiB/s | 67,192 | 211 |
| 1,000 | 158,412 | 49.78–52.07 MiB/s | 810,684–810,685 | 2,015 |
| 10,000 | 1,980,242 | 36.82–51.01 MiB/s | 12,308,801–12,308,805 | 20,023 |

The complete benchmark output SHA-256 is
`sha256:dfac17491f15027046f5cfbe166b9cb85da579c325fd78cff7dfd88f03679854`.
The results preserve the expected linear exhaustive-scan shape and establish a
repeatable pre-Phase-6 comparison point without introducing an approximate
index.

## Clean-source Lab qualification

The final clean-source command passed:

```text
cd mycel-lab
GOWORK=off make phase5-contracts
```

Contract SHA-256:
`sha256:2d825113c2693a7ce1b1164855b3a25a1a7e555d9da41ffb98043eb0cf6241cc`.

| Scenario | Checks | Result | Report SHA-256 |
|---|---:|---:|---|
| `SR-RETRIEVAL-INDEX-001` | 7 | passed | `sha256:bc1e93554b023c1fecb22c4897a9ec392ef564113b4f404820b5f522661bdde6` |
| `SR-RETRIEVAL-EXECUTION-001` | 12 | passed | `sha256:d978fb6becfb23c697d4b10a10880bd6826e74c9f5fd17defccb3a8c9582b74e` |
| `SR-RETRIEVAL-RECOVERY-001` | 7 | passed | `sha256:0489cb74e73033aede6974d484498aef964ffd07124c9cdf3e6c39a47de5f01a` |
| `SR-RETRIEVAL-CLIENTS-001` | 13 | passed | `sha256:1cfeb8d6347ce621cb443e588c48b7837d8f4b04990efb1bc0529cc0d1dc1cf4` |

Every report recorded `requireClean: true`, stable exact source revisions,
complete checks, successful redaction, bounded logs, a redacted artifact root
and `not_applicable_no_environment_created` image provenance.

## Exit conditions

- [x] Logical index and security-population catalogs are authoritative,
  revisioned, replayable and snapshot-safe.
- [x] Flat exact generations build online, catch up contiguously, activate
  safely, recover locally and retain predecessors for pinned readers.
- [x] Typed-vector and managed natural-language exact retrieval are functional
  through daemon, both SDKs and Console.
- [x] Natural-language pagination invokes the provider once and exposes neither
  query text nor generated vectors in continuation evidence.
- [x] Exact identities, ordering and scores match exhaustive canonical Float32
  authority.
- [x] Coverage, security, authorization, retention and limit boundaries fail
  closed with structured evidence and no unauthorized statistics.
- [x] Retrieval-backed read-write execution fails before retrieval or mutation
  effects, and explanation remains side-effect free.
- [x] Maintenance is bounded, reconnectable, safe to cancel where advertised and
  distinguishes replicated intent from local physical progress.
- [x] Generated API/daemon/SDK bindings show no drift at the recorded API pin.
- [x] Four clean-source Lab scenarios and the controlled exact benchmark pass.
- [x] Existing semantic behavior remains functional and no Phase 6 retrieval
  feature is advertised early.
- [x] No destructive qualification was performed without separate approval.

## Phase 6 boundary

Phase 6 may add replica-local HNSW acceleration and adaptive Flat/HNSW
generations only on this approved exact/security/coverage baseline. Every ANN
candidate returned publicly must be rescored from authoritative Float32 bytes;
ANN generations remain bound to one homogeneous security population, while
mixed or fine-grained populations retain the bounded authorized-first exact
fallback. `EXACT` behavior must remain unchanged, and Phase 6 must not weaken
current-security finalization, read-write precondition ordering, independent
coverage policy, opaque continuation handling or bounded maintenance admission.
Native lexical replacement begins in Phase 7.
