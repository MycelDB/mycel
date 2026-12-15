# Phase 13 distributed hardening and release-evidence exit review

Status: Approved for the authorized non-destructive correctness, hardening and release-evidence scope; destructive operations, live-cluster qualification, dedicated-host performance, Console live-contract qualification, release publication and v0.27 metadata remain deferred

Branch: `refactor_retrieval_phase13`

Authority: [Phase 13 implementation plan](phase-13-distributed-hardening-release-evidence-implementation-plan.md),
[Phase 12 exit review](phase-12-exit-review.md), [Phase 6 closure review](phase-6-closure-review.md),
Technical Design Baseline 2.1, and ADR-SR-012/013.

## Decision

Phase 13 is complete for the scope authorized at activation: additive source
hardening, bounded metrics, deterministic correctness workloads, backup and
maintenance integrity, SDK interoperability, deterministic Console browser
qualification, Mycel Lab evidence contracts and coordinated correctness-evidence
assembly. The five Phase 13 scenarios passed from six clean synchronized source
trees, and the coordinated correctness-evidence candidate validates against the
Phase 13 release-evidence schema and semantic validator.

This approval is intentionally narrower than a production release decision. No
destructive restore, retained-volume mutation, Compose/k3d disruption, live
three-node recovery, dedicated-host performance, live Console/Tauri mapping,
release publication, ANN advancement or v0.27 package/compatibility update was
executed or inferred. Those lanes remain separately approval-bound or deferred.

## Delivered

- froze and implemented the bounded Phase 13 metric registry for readiness,
  gRPC outcomes and durations, revision/security lag, retrieval coverage and
  execution budgets, managed-generation backlog/retries, maintenance terminals,
  inference-attempt terminals and provider outcomes;
- exposed optional deterministic Prometheus text only on the numeric-loopback
  health listener, with closed labels, cardinality enforcement and no sensitive
  or identifying values;
- hardened retrieval-maintenance state decoding, rebinding, lifecycle checks,
  atomic persistence and restart terminalization for every executable kind;
- qualified leader/term publication fencing and conservative quarantine/rebuild
  behavior for derived index and semantic generations;
- added read-only authoritative-vector integrity validation bound to graph-owned
  logical mappings, physical checksums and one graph revision;
- added checksummed backup evidence for authoritative vector-pool identities,
  published/superseded embedding-set identities and rebuildable projection
  generation provenance;
- propagated retrieval-evidence checksums through node backup results and
  production backup-set node artifacts, and revalidated them before restore;
- hardened production backup-set and COMPLETE JSON decoding against unknown
  fields and trailing content;
- bound preserved-identity restore fencing to the backup source cluster,
  completion time, opaque fence token and unique non-empty fenced endpoints;
- retained the canonical exact-vector, lexical, weighted-RRF, graph-assisted and
  mixed reference fixture with SHA-256
  `991a4b75e85bd110e0f1e1f49c2e5f5404116c86b8f480f660c76930b430e3dd`;
- executed those workloads through production `RetrievalService` and
  `QueryService` adapters on a disposable in-process gRPC daemon and compared
  Retrieval RPC and GQL result IDs, scores, ranks and tie-breaking;
- executed cold/warm repetitions, per-workload opaque continuation paging,
  tampered/expired-unavailable/cross-scope/cross-query token rejection,
  authorization-revision churn and insert/update/delete mutation phases under
  the race detector;
- extended the API-owned canonical SDK fixture with opaque maintenance cursor,
  storage inventory, plan, confirmation and apply evidence without SDK
  synthesis;
- qualified byte-identical Go/Rust fixture copies and daemon-evidence-preserving
  request helpers;
- added deterministic Playwright replacement-surface qualification through an
  explicit loopback-gated sanitized fixture transport while retaining Tauri as
  the production transport;
- added and validated the six-source Phase 13 release-evidence schema, semantic
  validator, file/report hash binding, profile isolation, approval checks and
  ANN closure;
- assembled a fresh correctness-only coordinated evidence candidate from the
  latest clean six-repository qualification.

## Permanent contracts

- [`phase-13-distributed-hardening-release-evidence-implementation-plan.md`](phase-13-distributed-hardening-release-evidence-implementation-plan.md)
- [`phase-13-metric-registry.json`](phase-13-metric-registry.json)
- [`phase-13-gap-inventory.json`](phase-13-gap-inventory.json)
- `mycel/internal/observability/metrics/phase13.go`
- `mycel/internal/embedding/storage/integrity.go`
- `mycel/internal/graph/storage/embedding_integrity.go`
- `mycel/internal/graph/storage/embedding_backup.go`
- `mycel/internal/daemon/api/client/phase13_disposable_daemon_test.go`
- `mycel-api/docs/semantic-refactoring/testdata/phase13_sdk_interoperability_v1.json`
- `mycel-lab/tests/reliability/workloads/semantic-refactoring-phase13-retrieval-workload-v1.json`
- `mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-13-hardening-evidence-v1.json`
- `mycel-lab/tests/reliability/release-evidence/v1.schema.json`
- planner identity `qrx12`
- GQL retrieval extension `search-v1`
- resource policy `query-resource-v1`
- production vector family `FLAT_EXACT`

## Hardening disposition

| Area | Phase 13 disposition |
| --- | --- |
| Bounded metrics and loopback exposition | Implemented and source-qualified |
| Maintenance restart behavior | Every executable kind fails closed as `DAEMON_RESTARTED` |
| Authoritative vector corruption | Read-only validation fails closed; no repair or deletion |
| Derived generation corruption | Quarantine and owner-controlled rebuild; predecessor remains serving |
| Backup retrieval evidence | Vector pools, embedding-set publication and generation provenance are checksum-bound |
| Production backup/COMPLETE parsing | Unknown fields and trailing JSON are rejected |
| Preserved-identity restore fencing | Source cluster, time, token and endpoints are evidence-bound |
| Deterministic retrieval workloads | Exact, lexical, hybrid, graph and mixed execute across Retrieval RPC and GQL |
| Continuation/security matrix | Opaque paging and invalid/security-churn cases fail closed |
| SDK interoperability | Canonical API fixture; Go/Rust copies are byte-identical and do not synthesize evidence |
| Console deterministic browser | Qualified through sanitized explicit fixture transport |
| Console live Rust/Tauri contract | Deferred and approval-bound |
| Three-node disruption/recovery | Deferred and approval-bound |
| Dedicated performance | Deferred; no production performance claim |
| ANN production selection | Closed; no family selected |
| v0.27/release publication | Deferred pending separate coordinated review |

## Qualification

The coordinated qualification included:

- API contract and fixture validation;
- authoritative serial daemon `GOWORK=off make test`, focused backup/vector/
  restore tests, changed-package race tests and disposable-daemon cross-protocol
  workload execution under `-race`;
- Go SDK full tests and canonical interoperability fixture checks;
- Rust workspace tests and canonical interoperability fixture checks from the
  pinned API submodule;
- Console Jest, deterministic Playwright and production TypeScript/Vite build
  through the Phase 13 scenario;
- complete Mycel Lab tests, documentation checks and clean-source Phase 13
  `run-all --require-clean`;
- release-evidence semantic and file-hash validation for the fresh correctness
  candidate.

The synchronized qualified implementation heads and trees were:

| Repository | Revision | Tree |
| --- | --- | --- |
| `mycel-api` | `2b35b04ead47710ebe2d43865505688ac75fe216` | `4308a5b98eac275f6fa836927c21b01485b2b5fa` |
| `mycel` | `53a6ecb29e89dfd370b6e5d91d8e604365120195` | `803a0580ebbcff253cd7e05d3daabc764a8082d8` |
| `mycel-go-sdk` | `0353a8ae3b10d0f983c7ee7e06bea707803fb651` | `bd71490dfb597a30477989ed14114360236885d8` |
| `mycel-rust-sdk` | `c1b8d58f18712dd3f55dd0a66e0a8d7cc16c694a` | `e75975df46b1073b71e8930329ee8770bbc59f63` |
| `mycel-console` | `77c8dafe7530342e0157dd2da420bab6d7e4b669` | `5325599031c8e8064b17dc402372ed4fd6542ee2` |
| `mycel-lab` | `e3713c9cd46970befe15b1b73bae1581ee6b1be8` | `83b918cafd72856999934dd49f8408fce9a9dd6d` |

The daemon and Rust API pins both resolve to
`2b35b04ead47710ebe2d43865505688ac75fe216`. Package and compatibility lines
remain v0.26.

Every accepted Phase 13 report recorded `status=passed`,
`nonDestructive=true`, `requireClean=true`, `sourceStable=true`,
`redactionPassed=true`, the six revisions above and passed steps:

| Scenario | Accepted artifact directory | Report SHA-256 |
| --- | --- | --- |
| `SR-PHASE13-CONSOLE-DETERMINISTIC-001` | `sr-phase13-console-deterministic-001-20261215-161940.351510000` | `dda9f54e2322486ce8339f021b9a72c437bc3fabc7823ac946b36ba1066cb10e` |
| `SR-PHASE13-EVIDENCE-CONTRACT-001` | `sr-phase13-evidence-contract-001-20261215-161949.022555000` | `530feaa98e85d9938b3f576ff6ee8aaa0011621955b4b303b8928856aef61645` |
| `SR-PHASE13-METRICS-001` | `sr-phase13-metrics-001-20261215-161950.332644000` | `a5e32f629d6e9cd41aeaea7dce5415c1e5a139766d96abf1a08e8b991a7d0277` |
| `SR-PHASE13-REFERENCE-WORKLOAD-001` | `sr-phase13-reference-workload-001-20261215-161957.735237000` | `b46f2861a876669ef5f97663ffda8dd82646c0d2c3791f11528f01c1ccd52d43` |
| `SR-PHASE13-SDK-INTEROPERABILITY-001` | `sr-phase13-sdk-interoperability-001-20261215-162002.953621000` | `37926e9f486fcee6369b5d82638bd41f037505e9b4dcee03c7424985b1d84ea3` |

The accepted qualification root is
`/tmp/mycel-phase13-qualification-latest-v5`. The validated coordinated
correctness candidate is
`/tmp/mycel-phase13-correctness-evidence-latest-v8/manifest.json`, SHA-256
`fcc034e4d49e81970b1f27cdba5e7441f0680869d5dc269c689c24b2ed6ab5a6`.
It is a correctness-only candidate and contains no image, performance,
destructive or publication approval.

## Security and failure review

- deterministic Raft apply and graph commits remain provider-free and do not
  invoke diagnostics or physical maintenance;
- query embeddings remain synchronous and ephemeral; stored generation remains
  asynchronous and durable;
- metrics expose only closed bounded labels and no principal, resource, query,
  operation, credential, provider-body or vector values;
- authoritative vector validation and backup evidence expose no paths, source
  text, provider bodies, raw vectors or confirmation evidence;
- SDKs preserve daemon-provided opaque cursors, digests and confirmations and do
  not synthesize authority evidence;
- maintenance state, backup documents, vector mappings and restore fences reject
  malformed, ambiguous or stale evidence before mutation;
- unknown storage remains preserved and cannot be silently repaired,
  reclassified, overwritten, archived, reset or deleted;
- correctness evidence is isolated from performance, destructive and live
  profiles and cannot be promoted into those claims.

## Accepted unrelated validation exceptions

- Windows `myceld` compilation remains blocked by the pre-existing Unix-only
  `unix.Statfs_t`/`unix.Statfs` references in cluster restore code;
- daemon `go vet` retains the previously recorded possible `stopServer` context
  leak;
- Rust `cargo clippy --workspace --all-targets -- -D warnings` remains blocked by
  the existing `crates/mycel/build.rs` `unnecessary_map_or` finding;
- Console's separate Sonar gate retains the previously recorded duplication and
  `String.localeCompare` findings;
- npm installation continues to report 33 dependency vulnerabilities (21
  moderate, 10 high and 2 critical);
- the Vite production build continues to report the existing large-chunk
  advisory;
- `npm run typecheck` is not defined; `npm run build` remains the TypeScript
  production check.

No exception applies to the bounded metric contract, vector/backup integrity,
restore fencing, maintenance fail-closed behavior, cross-protocol workload
results, SDK evidence preservation, deterministic Console replacement contract
or release-evidence validation.

## Deferred approval-bound evidence

The following remain closed and require a separate operator decision and
`--confirm-destructive` where applicable:

- real Rust/Tauri Console live-contract qualification against an exact-revision
  disposable daemon or cluster;
- retained-volume restart, rejoin, migration and journal-exhaustion execution;
- three-node leader loss, follower restart, quorum loss/recovery, snapshot
  installation, rebuild/cancellation and backup/restore execution;
- archive/reset, authoritative deletion or destructive rollback;
- Compose/k3d disruption, crash, network partition or soak;
- dedicated AMD64/AVX2, ARM64/NEON and cluster performance qualification with
  five repetitions, 120-second warmup, 600-second measurement and concurrency
  `1/8/32`;
- release publication and coordinated v0.27 package/compatibility advancement.

HNSW, Vamana, IVF-Flat and IVF-PQ remain closed under the Phase 6 decision and
require a new architecture review before any renewed production qualification.

## Compatibility and release decision

The exact API pins advanced as required for generated daemon and Rust source.
Package versions and `.release/mycel-compatibility.json` intentionally remained
on v0.26 at the time of this exit decision. This exit approval did not publish a
release or authorize a v0.27 metadata update. A subsequent release decision may
prepare v0.27 metadata only after naming the exact six-source candidate,
accepted live/distributed/performance profiles required for its claims and any
separate destructive approvals.

## Exit decision

Phase 13 is approved and complete for its authorized non-destructive hardening,
correctness and release-evidence scope. The validated evidence supports only the
claims stated in this review. At the time of the original decision, production
performance, destructive recovery, live-cluster operability, Console live
mappings, release publication and v0.27 metadata remained deferred rather than
inferred. Published history remains additive and must not be rebased or
rewritten.

## Approved follow-on Stage 1–3 qualification addendum

After the original exit decision, separately approved correctness-only follow-on
work qualified the previously deferred Console, distributed-recovery and
storage-safety paths on newly created disposable infrastructure. This addendum
records those results without converting them into performance, availability,
RTO, packaged-GUI, production-operability or release-publication claims.

### Qualified implementation sources

| Repository | Revision | Tree |
| --- | --- | --- |
| `mycel-api` | `b0af6d385c86b356b7ab87f66a80bbf54777c7a0` | `a2b5794def4cfeaa0546fe82834ec59e78e367e9` |
| `mycel` | `c026b219e045d7cbd4e7eb4ddebe72559c29d479` | `fc222bda1ce0c8519d8a2beb8ba299c72866bc43` |
| `mycel-go-sdk` | `4fd0716adb98ec00b578b71a598bcfecbea02cfa` | `626aa33c9b109332e6b364fcf8d2d3e7eabc787f` |
| `mycel-rust-sdk` | `5992ec56e483780502350e89acd9db3084f04209` | `bc2faceefc67282c3e4bb1e0735553a49874cf72` |
| `mycel-console` | `acf3e7904a2852fa8e6476112aff37361f914793` | `28ea12fafedf38d07ca53cb13b46a802166d6c68` |
| `mycel-lab` | `c99f869c4d84a74a3528fa7150adba5639e37adb` | `bdad961c432dbd8f37e51e04c82f20a664179d5a` |

The daemon and Rust API pins both resolve to
`b0af6d385c86b356b7ab87f66a80bbf54777c7a0`. Package and compatibility metadata
remain on v0.26.

### Follow-on results

- Stage 1 qualified the production Tauri command mappings through `MockRuntime`
  IPC against a real disposable daemon. The accepted manifest is
  `/tmp/mycel-phase13-console-live-latest/20261215T165122Z/manifest.json`,
  SHA-256 `0b02e0cfd826fa5ff0b12b31278942f359bb726c66d8ed29604d2a8dc45344a2`.
- Stage 2 qualified disposable three-node voter crash, bounded quorum loss and
  recovery, and same-Raft-ID PVC/snapshot rejoin. The accepted manifest is
  `/tmp/mycel-phase13-distributed-reliability-latest/20261215T180017Z/manifest.json`,
  SHA-256 `9b4df53ed1000fb163c08331184e292401ca64a4d7c29c1cf5096a8e4854543d`.
- Stage 3 implemented exact target-bound repository-backup verification,
  lease-owning quiescence, post-gate inventory/revision reinspection and
  release-failure handling. The destructive repository backup/restore run
  passed on disposable infrastructure at
  `/tmp/mycel-phase13-stage3/system-backup-restore-v2/k3d-system-backup-restore-20261215-184827`.
- Retained-volume migration passed twice from the official v0.25 image
  `docker.io/myceldb/mycel@sha256:db7070b931e9e639c0cae44441e5846c5ddbadc2ca16fceef22b66f0fa9826da`
  to the exact final multi-platform candidate
  `127.0.0.1:5111/myceld@sha256:9f2a5c21ff55c8025f7ae19db4b3fcb2efff536963e9a1496e50b0b76243eee2`.
  The accepted runs are
  `/tmp/mycel-phase13-stage3/graph-usage-upgrade-v7/k3d-graph-usage-upgrade-20261215-210055`
  and
  `/tmp/mycel-phase13-stage3/graph-usage-upgrade-v8/k3d-graph-usage-upgrade-20261215-210348`;
  their `result.json` SHA-256 values are
  `3738b29a3c0d2d84d73dc7351fea4fe8ee8deac56e89b041f92566c13c2b8dc8`
  and
  `59decef2a7ff271be6cd9f87ab5086f28fa30669b882e7940feeaf0ca8cc1179`.
- The final candidate is bound to daemon revision
  `c026b219e045d7cbd4e7eb4ddebe72559c29d479`, build-context digest
  `61f0c291dba1c2a83101b529e4aab6a37c7aea404451ecf092bf765c630b13e7`,
  AMD64 manifest
  `sha256:79d8f4bd4bcae83f6614a1195ae42a67d46542cf9e5ce51da59d02e4c60223c3`
  and ARM64 manifest
  `sha256:a766ba8eb6656256ead201a37cbd24c2e5c809645bbed5581dedcc00cdaaacd4`.
- The latest validated hermetic bundle is `stage3-release-bundle-v6.yaml`,
  SHA-256 `bf9b7239a9cda1d8b0ec92d946f959a4594ceed0cd1b68d526aac0dbdf0a21c3`.
  The retained-migration scenario used the same immutable candidate directly;
  it is not promoted to release-candidate acceptance because that run did not
  consume the bundle.
- Direct live storage qualification passed validation apply, qualified lexical
  derived rebuild, guaranteed post-plan stale rejection, and fail-closed
  rejection of ambiguous archive and authoritative reset. The accepted
  manifest is
  `/tmp/mycel-phase13-storage-safety-live-v3/20261215T210623Z/manifest.json`,
  SHA-256 `2062a42d637bd44508f5b0583463149cb7a16196b52d1aff0b0da6468b88a1b7`.
- The combined source-bound correctness manifest is
  `/tmp/mycel-phase13-stage1-3-combined-latest/20261215T210756Z/manifest.json`,
  SHA-256 `94df6a47f745852dca1c75b0e49f093b514f7a99397dbe6caaca58e8f03a7031`.

Hostname peer destinations now use gRPC `dns:///` targets so rolling Kubernetes
replacements are re-resolved. Clustered startup exposes authenticated peer
transport before consensus-backed migrations and bootstrap, while public and
forwarded client ingress remains closed. The startup allowlist admits only
Raft, membership and read-only peer inspection methods; forwarded client/blob
writes and backup mutation methods remain unavailable until startup completes.

The storage action boundary remains unchanged: validation and qualified lexical
derived rebuild are supported; other derived kinds fail closed; ambiguous
archive and authoritative embedding reset are non-applicable and were not
executed. All follow-on destructive runs used newly created disposable roots,
clusters and volumes, and cleanup verification found no retained
infrastructure. Production performance, publication, ANN advancement, existing
retained data, ambiguous archive and authoritative reset remain deferred. v0.27
metadata preparation is separately authorized but is not an evidence claim or
publication approval.
