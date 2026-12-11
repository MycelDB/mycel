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
| `mycel-api` | `d005c602a1e1d6ae698a05b06ff368b7f7becaf4` |
| `mycel` | `cfb8b800139123e80aca29aab1a162f5afafb7f3` |
| `mycel-go-sdk` | `afaaa6449fea77f0044b9d548040a82e5797d27a` |
| `mycel-rust-sdk` | `754901220d91e35f81a04ae074ab9ff02e83e459` |
| `mycel-console` | `dcecaf62b01d72fa7687e822769815383895a7ac` |
| `mycel-lab` | `d4ffc625de53ce6a2756edf1cb9d8c6d14244d7b` |

Every participating checkout was clean before and after each scenario.

| Scenario | Result | Checks | Report SHA-256 |
|---|---:|---:|---|
| `SR-CATALOG-001` | passed | 8 | `sha256:0725a26450f55b76c852cec38bdd359f470bc7558b0cdf1426f7d82aa5d2b34a` |
| `SR-CATALOG-RECOVERY-001` | passed | 5 | `sha256:757d80b88ab4c5bd5f2068a3402771e288e1de50811ea6742c9a8845114ab149` |
| `SR-INFERENCE-MIGRATION-001` | passed | 6 | `sha256:a27b5f49945e254ccb32ada4333df3cbac0a5a484fedad540de83852e76d0856` |
| `SR-CLIENT-OPERABILITY-001` | passed | 8 | `sha256:45b3cf536ff2b3e0fe0d0a0c74cf64feb0b9c394f61b193de1675cfdc3af8262` |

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
