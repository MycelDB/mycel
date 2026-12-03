# Phase 3F SDK, Console and Lab exit qualification

Status: **qualified for the full Phase 3 exit review**

Reviewed: 2026-12-03

Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.0

This review covers the public Phase 3 client surfaces in the Go SDK, Rust SDK,
Console/Tauri boundary and Mycel Lab. It qualifies managed schema, catalog,
inference and credential/authorization operability. It does not introduce or
qualify Phase 4 physical embedding generation, replacement vector storage or
retrieval execution.

## Qualified invariants

- Go and Rust SDK pagination preserves the original request contract and rejects
  repeated opaque page tokens instead of looping indefinitely.
- ETags, authorization revisions, watch cursors and schema-plan evidence remain
  opaque. Client code does not construct, parse, compare or order them.
- Catalog-version, credential, authorization and other optimistic mutations use
  current server metadata. Caller-supplied optimistic evidence is rejected at
  the supported client boundaries.
- Model kind, embedding-type evidence, preprocessing/output contracts and
  structural fingerprints are installed from an exact server model version.
  TypeScript cannot supply model fingerprints or optimistic evidence.
- Credential secrets remain write-only. SDK-owned or caller-owned transient
  buffers are cleared according to their language contract, Console state is
  cleared after submission and cancellation, and metadata returned to
  TypeScript excludes secret and optimistic evidence.
- JavaScript-visible revisions, versions, limits, token counts, usage counters,
  costs and integer-micros prices remain decimal strings where they may exceed
  JavaScript's safe integer range.
- Console writes are capability-gated for navigation and review only; daemon
  authorization remains authoritative. Restrictive, destructive or irreversible
  actions require explicit review.
- Sensitive inference parameter definitions expose metadata only. Sensitive
  defaults, allowed values and persisted values are not mapped to TypeScript.
- The four reserved Lab scenario IDs execute through allowlisted source-test
  commands only. They create no Compose/k3d environment, use no hosted-provider
  credentials, support clean-tree fencing, bind exact Git revisions, record
  command-output digests and completed checks, and fail closed on forbidden
  artifact tokens.

## Executable evidence

Primary client implementation and tests:

- `mycel-go-sdk/phase3_helpers.go`, `phase3_catalog.go` and their tests;
- `mycel-rust-sdk/crates/mycel-sdk/src/phase3.rs` and `phase3_admin.rs`;
- `mycel-console/src-tauri/src/commands/` managed schema, catalog and inference
  commands;
- `mycel-console/src/features/inference/components/` lifecycle controllers and
  tests;
- `mycel-lab/internal/reliability/phase3/` executable scenario registry, runner,
  provenance, redaction and tests;
- `mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-3-client-operability-v1.json`.

The clean-source Lab qualification bound these revisions:

| Repository | Qualified revision |
|---|---|
| `mycel-api` | `72e1069ba1f0529eee55ce1a9b75b5596ef59a1c` |
| `mycel` | `470540445012f5f2eee5c13670d7db84c620cd65` |
| `mycel-go-sdk` | `8f9bee8828119b805505b50ead92357f3dc6bf38` |
| `mycel-rust-sdk` | `7bd9618f29b7570e3b79b8f85dfe7c01ff063e10` |
| `mycel-console` | `dcecaf62b01d72fa7687e822769815383895a7ac` |
| `mycel-lab` | `59e6e2bba953ad3648510127af21e4d2d37b3efb` |

Every participating checkout was clean before and after each scenario.

| Scenario | Result | Checks | Report SHA-256 |
|---|---:|---:|---|
| `SR-CATALOG-001` | passed | 8 | `sha256:10f2e40d1ed6d3a9ae54966b17a336e19224689170697df24da1848ad2c0930e` |
| `SR-CATALOG-RECOVERY-001` | passed | 5 | `sha256:952912ec7f8e9050ddd8f5b1621206ca9541648c6f3a4efbe4ad0a8565f61501` |
| `SR-INFERENCE-MIGRATION-001` | passed | 6 | `sha256:3fe79ef93dea01567ceb8983aa55196b6c291704cced2b1f701d438abc42f6aa` |
| `SR-CLIENT-OPERABILITY-001` | passed | 8 | `sha256:ac03304ccc3b687417708bd069f1c3bcf5b66cbe89b631b44495c4c30306b37e` |

All four reports recorded `nonDestructive=true`, `requireClean=true`,
`sourceStable=true` and `redactionPassed=true`.

Qualification commands included:

```text
cd mycel && GOWORK=off make test
cd mycel-go-sdk && GOWORK=off make test
cd mycel-rust-sdk && make ci
cd mycel-console && npm test -- --runInBand
cd mycel-console && npm run build
cd mycel-console && npm run validate:mycel-compatibility
cd mycel-console/src-tauri && cargo test --lib
cd mycel-lab && GOWORK=off go test ./...
cd mycel-lab && make check-docs
cd mycel-lab && GOWORK=off go run ./cmd/mycel-lab phase3 run-all --workspace-root .. --require-clean
cd mycel && make docs-check
git diff --check
```

The final client validation contained 48 Rust SDK unit tests, 97 Console test
suites with 555 tests, and 71 Tauri tests. The production Console build retained
only the existing Vite chunk-size warning.

## Deferred work

- Physical embedding generation, embedding-set publication, replacement vector
  storage and retrieval execution begin in Phase 4.
- Destructive Compose and k3d disruption qualification remains separately
  approval-bound and was neither required nor executed for this source-level
  tranche qualification.

## Verdict

Phase 3F satisfies its SDK, Console and Lab operability, optimistic-concurrency,
secret-safety, opaque-evidence, exact-model-contract and non-destructive scenario
gates. The full Phase 3 exit review may approve transition to Phase 4 without
claiming any destructive environment qualification.
