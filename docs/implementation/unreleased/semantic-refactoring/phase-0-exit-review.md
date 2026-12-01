# Semantic refactoring Phase 0 exit review

Status: **blocked on approved operational execution**.

Technical Design Baseline 2.0 remains accepted. No architecture gate is open,
no data migration or reset was performed, and production behavior remains
unchanged when the Phase 0 instance-scoped fault controllers are not supplied.
Phase 1 must not begin until the operational evidence below is either executed
or explicitly waived by the architecture owner.

## Reviewed source snapshot

| Repository | Revision | Tree |
|---|---|---|
| `mycel-api` | `4b29a9b3f69f60a3f50fd9bd17868b5a4152bb1a` | `5f774f27a1b424e474b47a81626cd67fb8b1c44d` |
| `mycel` | `1ba88c2c55805c21a9d546bdc71a97112292e18b` | `a37fc27baab54bbf52dabc1d34d419b06f81ab2c` |
| `mycel-go-sdk` | `5d022e6b80f5e8a673daaddc14325128ff120deb` | `bedbeebf1792b3b59f36be59f07acc901982599e` |
| `mycel-rust-sdk` | `1e5ba4e9ba25610e78fb76c4c380f2aa14ff2f38` | `2b8bf767f7ef1f2abcef630e53ae5f2f276a8ff3` |
| `mycel-console` | `3c6bdab42dc1ffbab252331ce4a9f2663b3c6ce0` | `21687bfc6419b09a286364e16bb132bf8862c9ed` |
| `mycel-lab` | `2ab1b508664def20af4d224b4f66e5c7501b5e4c` | `7a0bf101b2456e550bb7b0e01f271ad9a69555b6` |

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

## Blocking operational evidence

The following commands have only been dry-run. Actual execution creates or
restarts Compose/k3d environments, mutates retained volumes, and in the backup
case restores fresh PVCs. It therefore requires explicit operator approval and
real immutable image digests.

| Evidence ID | Suite | Purpose |
|---|---|---|
| `P0-OPS-RECOVERY-001` | `semantic-graph-index-recovery` | Retained semantic restart, pending publication recovery and out-of-order publication |
| `P0-OPS-SCALING-001` | `semantic-search-scaling` | Current indexed and graph-only semantic scaling baseline |
| `P0-OPS-RESTART-001` | `compose-cluster-validation` | Graph data-plane rolling restart and post-restart verification |
| `P0-OPS-FAILOVER-001` | `k3d-raft-disruption` | Single-node, all-node and edge-heavy Raft disruption |
| `P0-OPS-BACKUP-001` | `k3d-system-backup-restore` | Repository backup, fresh-PVC restore and workload verification |

Every actual invocation must include:

1. a daemon image referenced by immutable digest;
2. a provider image digest where the scenario uses the emulator;
3. a dedicated artifact root;
4. the harness source revision and resolved-scenario checksum;
5. cleanup/retention intent;
6. `--confirm-destructive` supplied only after approval.

Dry-run evidence is recorded in
`mycel-lab/tests/reliability/baselines/semantic-refactoring-phase-0-operational-dry-run-v1.json`.
It is not correctness, recovery or performance evidence.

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

Phase 0 is **not yet approved for exit**. The only mandatory remaining tranche is
actual digest-pinned operational baseline execution and review. Once those
reports are checked in and show no acknowledged-data loss, authorization leak,
recovery violation or unredacted artifact, this document can be amended to
**approved**, after which Phase 1 may begin.
