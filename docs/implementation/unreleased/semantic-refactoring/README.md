# Semantic refactoring Phase 0 evidence

This directory tracks executable evidence for Phase 0 of
[`semantic-retrieval-storage-refactoring-plan.md`](../semantic-retrieval-storage-refactoring-plan.md).
Technical Design Baseline 2.0 remains authoritative; these artifacts do not
reopen Gates 1–12.

## Current status

| Deliverable | Status | Evidence |
|---|---|---|
| Six-repository source/tree provenance | Complete | `mycel-lab/tests/reliability/baselines/semantic-refactoring-phase-0-v1.json` |
| API/generated SDK alignment at baseline | Complete | Go SDK `5d022e6b`; Rust bindings `67f202d2`; Rust API submodule alignment `1e5ba4e`; target API goldens `4b29a9b` |
| Non-destructive repository validation | Complete | [`baseline-validation-report.md`](baseline-validation-report.md) |
| Current daemon/package inventory | Complete | [`current-architecture-inventory.md`](current-architecture-inventory.md) |
| Console ownership/sensitive fixture inventory | Complete | `mycel-console/docs/implementation_plans/semantic_refactoring_phase_0_inventory.md` |
| Lab suites/provenance/replacement-ID inventory | Complete | `mycel-lab/docs/implementation/semantic-refactoring-phase-0-inventory.md` |
| Baseline performance and restart/failover/backup reports | Partial | Checked-in ARM64 development microbenchmarks cover legacy graph-open/scan, lexical, vector scoring and hybrid fusion; all operational suites pass dry-run/redaction validation, but actual daemon restart, failover and backup/restore still require pinned images and destructive-run approval |
| Architecture import-boundary golden/test | Complete | `internal/architecture/semantic_imports_test.go` and its checked-in cross-zone edge golden |
| Deterministic target reference datasets | Complete | Float32 conversion and edge cases, normalization boundaries, maximum dimensions, exact metrics/ties, BM25/BM25F, Boolean/phrase, graph filtering, RRF, structural GQL `SEARCH`, cache/resource limits and coverage-policy boundaries are checked in under `internal/search/reference/testdata` |
| Reusable disabled-by-default fault injection | Complete for Phase 0 | `internal/runtime/faultinject` is instance-scoped and tested; current vector append/sync/local-manifest and inference attempt/start/terminal boundaries are wired, while new transaction/snapshot boundaries activate in their owning phases |
| ADR register for Gates 1–12 | Complete | [`architecture-decision-register.md`](architecture-decision-register.md) |
| Target API descriptor golden | Complete | `target-api-services.json` plus generated `operation-rpc-map.json` freeze file/service/RPC/message, streaming, pagination, idempotency and capability contracts; source descriptor assertions land with owning API phases |
| Error-reason and capability registries | Complete | `mycel-api/docs/semantic-refactoring/error-reason-registry.json` and `capability-registry.json` |
| Compatibility/common-operation/introspection fixtures | Complete | `mycel-api/docs/semantic-refactoring/client-operability-contract.json` plus API validation script |
| Benchmark dataset/runner manifests | Complete | `mycel-lab/tests/reliability/benchmarks/semantic-refactoring-qualification-v1.json` pins four profiles, deterministic dataset identities/checksums, seeds, protocol, provenance and regression gates |
| Phase 0 exit review | Blocked | [`phase-0-exit-review.md`](phase-0-exit-review.md) records the reviewed snapshot and the remaining approved operational execution gate |

## Baseline rules

- A historical semantic or Lab pass qualifies only its exact pinned contract and
  cannot be relabeled as replacement evidence.
- Source revisions and trees must be full Git object IDs. Images require immutable
  digests. Floating branches, tags or `latest` images are invalid evidence.
- The source baseline is non-destructive. It records no Compose/k3d result or
  performance claim.
- Generated bindings are produced from the pinned API checkout and are never
  hand-edited.
- Phase 0 changes must not alter daemon behavior or migrate/reset user data.

## Next tranche

The remaining operational tranche prepares digest-pinned distributed workload
inputs, runs approved restart/failover/backup baselines, and completes the Phase
0 exit review. Destructive Compose/k3d execution still requires explicit
approval.
