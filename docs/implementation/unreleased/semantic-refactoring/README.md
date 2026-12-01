# Semantic refactoring Phase 0 evidence

This directory tracks executable evidence for Phase 0 of
[`semantic-retrieval-storage-refactoring-plan.md`](../semantic-retrieval-storage-refactoring-plan.md).
Technical Design Baseline 2.0 remains authoritative; these artifacts do not
reopen Gates 1–12.

## Current status

| Deliverable | Status | Evidence |
|---|---|---|
| Six-repository source/tree provenance | Complete | `mycel-lab/tests/reliability/baselines/semantic-refactoring-phase-0-v1.json` |
| API/generated SDK alignment at baseline | Complete | Go SDK `5d022e6b`; Rust SDK `67f202d2` |
| Non-destructive repository validation | Complete | [`baseline-validation-report.md`](baseline-validation-report.md) |
| Current daemon/package inventory | Complete | [`current-architecture-inventory.md`](current-architecture-inventory.md) |
| Console ownership/sensitive fixture inventory | Complete | `mycel-console/docs/implementation_plans/semantic_refactoring_phase_0_inventory.md` |
| Lab suites/provenance/replacement-ID inventory | Complete | `mycel-lab/docs/implementation/semantic-refactoring-phase-0-inventory.md` |
| Baseline performance and restart/failover/backup reports | Pending | Requires pinned runner/image configuration; destructive runs require approval |
| Architecture import-boundary golden/test | Complete | `internal/architecture/semantic_imports_test.go` and its checked-in cross-zone edge golden |
| Deterministic target reference datasets | Partial | Initial Float32/vector, BM25/BM25F, Boolean/phrase, graph filtering, RRF, structural GQL `SEARCH`, plan-cache and resource-limit fixtures are checked in; normalization/max-dimension/coverage datasets remain |
| Reusable disabled-by-default fault injection | Partial | `internal/runtime/faultinject` provides reviewed deterministic points and tests; owning persistence/inference/publication paths still need wiring |
| ADR register for Gates 1–12 | Complete | [`architecture-decision-register.md`](architecture-decision-register.md) |
| Target API descriptor golden | Partial | Service/operation ownership is frozen in `mycel-api/docs/semantic-refactoring/target-api-services.json`; final operation-to-RPC mapping and descriptor assertions remain |
| Error-reason and capability registries | Complete | `mycel-api/docs/semantic-refactoring/error-reason-registry.json` and `capability-registry.json` |
| Compatibility/common-operation/introspection fixtures | Complete | `mycel-api/docs/semantic-refactoring/client-operability-contract.json` plus API validation script |
| Benchmark dataset/runner manifests | Pending | Four profiles, checksums, seeds and regression calculation |
| Phase 0 exit review | Pending | All six reports and mandatory correctness gates |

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

The next implementation tranche adds remaining numerical/coverage datasets,
wires the fault-injection controller into owning boundaries and runs pinned
baseline workloads.
