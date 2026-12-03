# Phase 3 exit review: schema, catalogs and managed inference

Status: **Approved**

Reviewed: 2026-12-03

Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.0

## Decision

Phase 3 is implementation-complete and approved to exit. Replacement schema
planning, embedding-type authority and claims, domain-managed definitions and
analyzers, the managed inference control plane, both SDKs, Console and
non-destructive Mycel Lab qualification are aligned across the six repositories.
Phase 4 may begin physical embedding generation and replacement vector execution
on this foundation.

Phase 3 does not introduce physical embedding sets, authoritative replacement
vectors, physical retrieval indexes, replacement retrieval execution,
`EmbeddingService` or `DerivedDataService`. Existing semantic search and
maintenance remain operational through the transitional stack.

No destructive Compose or k3d qualification was run. Those scenarios remain
separately approval-bound and are not implied by this approval.

## Implemented evidence

### Authoritative schema and catalog state

- Complete domain schemas are first-class consistency-domain transaction records
  committed atomically with graph data, catalog dependencies, backfill intent,
  idempotency and `ChangeBatch` evidence.
- `PlanSchema` is side-effect free, revision-bound and fingerprints exact managed
  defaults, analyzer/index dependencies and embedding definition intents.
- Global embedding types use immutable structural contracts and durable
  `RESERVED`, `BOUND`, `RELEASED`, `UNRESOLVED`, `ABANDONED` and local deletion
  evidence. Ambiguity leaks conservatively and blocks unsafe retirement.
- Split system/partition leader reconciliation revalidates authoritative roots at
  apply time. Lost reserve, bind and release acknowledgements converge without
  releasing a potentially bound claim.
- Backfill workers use bounded owner/generation leases, fixed two-minute snapshot
  timestamps and partition-leadership fencing. Phase 3 executes canonical
  node/edge promotion only; embedding/vector work remains pending for Phase 4.
- Analyzer and embedding-definition parent/version lifecycles retain exact
  immutable dependencies, usage references, diagnostics and lifecycle fences.

### Managed inference authority

- Endpoint, model, capability, price-definition, profile, budget, credential,
  grant, policy and attempt resources are authoritative, versioned, replayable
  and snapshot-safe.
- Attempt admission pins exact profile, route, credential/grant, authorization,
  price and budget contracts before provider access. A durable provider-start
  fence precedes secret decryption and provider calls.
- Known failures follow deterministic route priority and retry limits. Lost
  provider outcomes become conservative `AMBIGUOUS` attempts and retain unknown
  accounting reservations.
- Attempt cursors are opaque, scope-bound, expiring and reconnectable across
  system-leader failover and restart. Wrong-scope and expired cursors fail closed.
- Credential secrets are encrypted at rest, write-only at public boundaries and
  absent from attempt evidence. Revoked credential deletion erases retained
  secret versions and remains dependency-fenced.
- Exact immutable price versions use integer micros and upward token-rate
  rounding. Cost limits fail closed without an exact authoritative price version
  and three-letter currency.
- Unambiguous legacy endpoints, non-embedding models and capabilities migrate to
  deterministic version-one resources. Embedding ambiguity, secrets,
  credentials, mutable aliases, old budget/usage evidence and conflicts are
  explicit blockers; no partial replacement writes occur.

### Client operability

- Go and Rust SDKs expose typed lifecycle, pagination, capability, schema-plan,
  operation, cursor, credential, authorization and replacement catalog helpers.
- Optimistic evidence comes from server resources. SDK and Tauri mutation paths
  reject or omit caller-supplied ETags and authorization evidence.
- Rust installs model kind, embedding evidence, preprocessing/output contracts
  and fingerprints from an exact server model version.
- Console exposes capability-gated schema, embedding type, analyzer, embedding
  definition, inference catalog, profile, budget, credential, grant and policy
  lifecycle controllers. Destructive or restrictive actions require explicit
  review.
- TypeScript receives neither ETags nor opaque authorization revisions or model
  fingerprints. Large revisions, versions, limits, counters and costs remain
  decimal strings.
- Mycel Lab executes the four stable Phase 3 source scenarios through allowlisted
  commands with clean-tree fencing, exact Git revisions, source-stability checks,
  output digests, bounded redacted logs and completed-check evidence.

## Tranche qualifications

- Phase 3D distributed schema planning, claim reconciliation and backfills:
  [`phase-3d-exit-qualification.md`](phase-3d-exit-qualification.md).
- Phase 3E managed inference attempts, failover, watch resume and migration:
  [`phase-3e-exit-qualification.md`](phase-3e-exit-qualification.md).
- Phase 3F SDK, Console and Lab operability:
  [`phase-3f-exit-qualification.md`](phase-3f-exit-qualification.md).

## Qualified repository revisions

| Repository | Revision |
|---|---|
| `mycel-api` | `72e1069ba1f0529eee55ce1a9b75b5596ef59a1c` |
| `mycel` | `470540445012f5f2eee5c13670d7db84c620cd65` |
| `mycel-go-sdk` | `8f9bee8828119b805505b50ead92357f3dc6bf38` |
| `mycel-rust-sdk` | `7bd9618f29b7570e3b79b8f85dfe7c01ff063e10` |
| `mycel-console` | `dcecaf62b01d72fa7687e822769815383895a7ac` |
| `mycel-lab` | `59e6e2bba953ad3648510127af21e4d2d37b3efb` |

The Rust SDK submodule was pinned to `mycel-api`
`72e1069ba1f0529eee55ce1a9b75b5596ef59a1c`.

## Validation

The final non-destructive validation set passed:

```text
cd mycel-api && make contracts-check
cd mycel && GOWORK=off make test
cd mycel-go-sdk && GOWORK=off make test
cd mycel-rust-sdk && make ci
cd mycel-console && npm test -- --runInBand
cd mycel-console && npm run build
cd mycel-console && npm run validate:mycel-compatibility
cd mycel-console/src-tauri && cargo test --lib
cd mycel-lab && GOWORK=off go test ./...
cd mycel-lab && make check-docs
cd mycel && make docs-check
git diff --check
```

Serial `GOWORK=off make test` remains the authoritative Mycel validation. The
final Rust SDK suite contained 48 unit tests; Console contained 97 suites and 555
tests; Tauri contained 71 tests.

The clean-source Lab command also passed:

```text
cd mycel-lab
GOWORK=off go run ./cmd/mycel-lab phase3 run-all \
  --workspace-root .. \
  --require-clean \
  --timeout 20m
```

| Scenario | Checks | Result | Report SHA-256 |
|---|---:|---:|---|
| `SR-CATALOG-001` | 8 | passed | `sha256:10f2e40d1ed6d3a9ae54966b17a336e19224689170697df24da1848ad2c0930e` |
| `SR-CATALOG-RECOVERY-001` | 5 | passed | `sha256:952912ec7f8e9050ddd8f5b1621206ca9541648c6f3a4efbe4ad0a8565f61501` |
| `SR-INFERENCE-MIGRATION-001` | 6 | passed | `sha256:3fe79ef93dea01567ceb8983aa55196b6c291704cced2b1f701d438abc42f6aa` |
| `SR-CLIENT-OPERABILITY-001` | 8 | passed | `sha256:ac03304ccc3b687417708bd069f1c3bcf5b66cbe89b631b44495c4c30306b37e` |

Every report recorded clean and stable source, complete checks and successful
redaction.

## Exit conditions

- [x] Public Phase 3 API contracts and generated bindings are synchronized.
- [x] Domain schema and catalog changes commit through one authoritative domain
  transaction substrate.
- [x] Global embedding types and claims are authoritative, recoverable and
  conservatively reconciled.
- [x] Managed definitions, analyzers, profiles, budgets, credentials,
  authorization and catalog versions use exact immutable dependencies and
  optimistic fencing.
- [x] Provider calls, scans and remote catalog operations remain outside
  deterministic apply and graph publication-critical sections.
- [x] Attempt admission, provider-start fencing, terminal accounting and watch
  resume are replay/failover safe.
- [x] Legacy inference migration is deterministic for unambiguous resources and
  fail-closed without partial writes for blockers.
- [x] SDK, Console and Lab boundaries preserve opaque evidence, write-only
  secrets and JavaScript-safe integers.
- [x] Four executable non-destructive Lab scenarios pass against clean, exact
  source revisions.
- [x] Full cross-repository non-destructive validation is green.
- [x] No destructive qualification was performed without separate approval.

## Phase 4 boundary

Phase 4 may implement physical embedding generation, managed embedding-set
publication and replacement vector execution. It must retain the Phase 3
contracts and invariants: no provider or physical work in deterministic apply,
exact lease/generation and leadership fencing, authoritative dependency and claim
validation, conservative ambiguous accounting, and no partial publication.
