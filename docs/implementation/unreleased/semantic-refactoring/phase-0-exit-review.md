# Semantic refactoring Phase 0 exit review

Status: **approved with recorded non-blocking operational findings**.

Technical Design Baseline 2.0 remains accepted. No architecture gate is open,
no data migration or reset was performed, and production behavior remains
unchanged when the Phase 0 instance-scoped fault controllers are not supplied.
The required operational evidence has now been executed and reviewed.

## Reviewed source snapshot

| Repository | Revision | Tree |
|---|---|---|
| `mycel-api` | `4b29a9b3f69f60a3f50fd9bd17868b5a4152bb1a` | `5f774f27a1b424e474b47a81626cd67fb8b1c44d` |
| `mycel` | `ec64877ab1bf54aa36a3080dc95d9223a822cb12` | `3329e6fc814997c168f952c86d12700cf691e397` |
| `mycel-go-sdk` | `5d022e6b80f5e8a673daaddc14325128ff120deb` | `bedbeebf1792b3b59f36be59f07acc901982599e` |
| `mycel-rust-sdk` | `1e5ba4e9ba25610e78fb76c4c380f2aa14ff2f38` | `2b8bf767f7ef1f2abcef630e53ae5f2f276a8ff3` |
| `mycel-console` | `3c6bdab42dc1ffbab252331ce4a9f2663b3c6ce0` | `21687bfc6419b09a286364e16bb132bf8862c9ed` |
| `mycel-lab` | `3e21fc676f9b30e358dfb7d124b0ec8222fa505d` | `66f91df45e42a6dfeeee32daed532f104334b5ea` |

The review document itself may advance the `mycel` documentation tree without
changing the reviewed daemon/test implementation.

## Completed evidence

- Six-repository source/tree and toolchain baseline.
- Current architecture, API, Console and Lab ownership inventories.
- Gates 1–12 decision register.
- Exact target operation-to-RPC map and descriptor-shape contract.
- Capability, error-reason, compatibility, operation and introspection goldens.
- Generated Go/Rust bindings aligned to the current API protobuf tree; the Rust
  SDK API submodule is aligned to the Phase 0 API commit.
- Lab Go SDK module updated from `v0.25.0` to `v0.26.0`.
- Deterministic Float32/numerical, vector, BM25/BM25F, lexical, graph-filter,
  weighted-RRF, GQL, cache, resource-limit, coverage and stable-field fixtures.
- Instance-scoped disabled-by-default fault injection, including current vector
  append/sync/manifest and inference attempt/start/terminal boundaries.
- Console opaque-revision, compatibility, structured-error, operation and
  sensitive-data fixtures.
- Four qualification runner profiles and deterministic benchmark dataset
  identities, seeds, protocols, provenance requirements and release gates.
- Checked-in ARM64 development-only graph, lexical, vector and hybrid benchmark
  output with raw-output checksums and explicit non-qualification labeling.
- Dry-run resolution of semantic recovery/scaling, Compose restart, k3d Raft
  disruption and k3d backup/restore suites. All ten dry-run scenarios passed
  redaction scanning without starting a daemon or mutating an environment.
- Approved digest-pinned operational execution of all ten scenarios, including
  rolling and all-node restarts, out-of-order semantic publication, k3d Raft
  disruption and a three-node fresh-PVC system backup restore.
- Checked-in sanitized operational reports, checksums, release-bundle evidence,
  benchmark output and cleanup/redaction results in
  `mycel-lab/tests/reliability/baselines/semantic-refactoring-phase-0-operational-execution-v1.json`
  and its evidence directory.

## Validation summary

The following non-destructive checks passed at the reviewed source snapshot:

- `mycel-api`: `make test`
- `mycel`: `GOWORK=off make test`, `make docs-check`, and `git diff --check`
- `mycel-go-sdk`: `GOWORK=off MYCEL_API_ROOT=../mycel-api make test`
- `mycel-rust-sdk`: `make generate && make ci`
- `mycel-console`: compatibility validation, 86 Jest suites / 511 tests, and
  production build from the checked-in Console Phase 0 report
- `mycel-lab`: `GOWORK=off make test build check-docs check-workflows`

The known pre-existing
`TestSemanticRaftSpaceMutationReplicatesAcrossThreeNodes` election race returned
`Unavailable: ... has no leader` in two complete-suite attempts. Its isolated
test and package passed, and a subsequent complete suite passed. This remains a
baseline flake, not a new Phase 0 behavior change.

## Operational execution evidence

The operator authorized temporary local registry/image creation, destructive
Compose/k3d execution, cluster and volume deletion, rolling and all-node
restarts, fresh-PVC restore, sanitized evidence retention and infrastructure
cleanup. Every run used `--confirm-destructive`, immutable digest references and
a dedicated artifact root.

| Evidence ID | Suite | Result |
|---|---|---|
| `P0-OPS-RECOVERY-001` | `semantic-graph-index-recovery` | All three scenarios passed after bounded harness corrections. Restart persistence, pending-work preservation, rebuild/local-baseline recovery and out-of-order publication checks passed. |
| `P0-OPS-SCALING-001` | `semantic-search-scaling` | Both measured phases completed and recorded indexed and graph-only results. The development ARM64 benchmark status is inconclusive; no release latency claim is made. |
| `P0-OPS-RESTART-001` | `compose-cluster-validation` | Passed rolling restart, converged-count and acknowledged-transaction-loss assertions. Expected transient reads during restart did not violate required assertions. |
| `P0-OPS-FAILOVER-001` | `k3d-raft-disruption` | Single-node, all-node and edge-heavy disruption scenarios passed with zero unresolved graph commits and no acknowledged transaction loss. |
| `P0-OPS-BACKUP-001` | `k3d-system-backup-restore` | Passed backup creation/validation, replacement of all three PVC UIDs, endpoint reconnection and restored fixture verification on all three pods. |

The execution used daemon source `ec64877a`, immutable ARM64 and multiarch
local-registry daemon digests, an immutable ARM64 provider-emulator digest, and
immutable multiarch MinIO helper digests. The Compose restart and k3d
backup/restore runs additionally used validated hermetic release bundles.

All ten retained redaction scans passed. Every environment driver deletion and
absence check completed with zero remaining test clusters, containers, networks
or volumes. No Commonfolio container or unrelated pre-existing Docker resource
was modified.

### Non-blocking findings

- The indexed scaling run reached the 1,000-record point but exhausted its
  twelve-minute setup budget at 3,000 records. Both scaling runs had
  one-client samples expire their measurement budgets; eight-client samples
  completed where reached. These are development-host observations only.
- Scaling logical inference-resource cleanup returned `FailedPrecondition`
  after measurement. Compose project deletion and the independent absence
  checks still removed and verified all temporary infrastructure.
- Operational discovery exposed harness defects in deletion thresholds,
  post-restart endpoint settling, local multiarch provenance and k3d digest
  imports. The fixes and regression coverage were committed on
  `refactor_semantic`; affected correctness and recovery scenarios passed on
  rerun.

The canonical report is
`mycel-lab/tests/reliability/baselines/semantic-refactoring-phase-0-operational-execution-v1.json`.
It records the exact source revisions, image and release-bundle digests,
resolved-scenario checksums, report SHA-256 values, findings and cleanup state.
Raw sanitized artifacts remain retained under the dedicated local
`mycel-lab/artifacts/phase0-operational/` root.

## Accepted deferred work

The following items are not Phase 0 blockers because their owning implementation
phases have not introduced the corresponding production boundary:

- authoritative transaction family/commit/watermark fault points;
- checksummed vector snapshot transfer and installation points;
- actual protobuf source descriptor assertions for not-yet-created RPCs;
- benchmark dataset materialization and content checksums, which reports must
  record before Phase 13 qualification;
- Console runtime compatibility cutover from the current v0.26 release-line
  metadata;
- final removal assertions for obsolete `Semantic*` and
  `IntelligenceAccess*` symbols in Phase 12.

## Exit decision

Phase 0 is **approved for exit**. The digest-pinned operational reports show no
acknowledged-data loss, authorization violation, recovery violation or
unredacted artifact. The scaling and logical resource-cleanup observations above
are retained as non-blocking development findings and do not establish release
performance or capacity claims.

Phase 1 may begin from the reviewed contracts and evidence. Later release
qualification must still satisfy the pinned AMD64, ARM64 and distributed
performance/correctness gates in Technical Design Baseline 2.0.
