# Phase 8 lexical serving and cutover exit review

Status: Approved; Phase 9 shared retrieval planning and typed GQL `SEARCH` implementation authorized

Branch: `refactor_retrieval_phase8`

Authority: [Phase 8 implementation plan](phase-8-lexical-serving-cutover-implementation-plan.md),
[Phase 7 exit review](phase-7-exit-review.md), Technical Design Baseline 2.1,
and ADR-SR-013.

## Decision

Phases 8A–8H are implemented and qualified. Native lexical serving is available
only through the explicit evidence-bound promotion protocol; `LEGACY` remains
the initial authority for unpromoted deployments. Standalone authority is
checksum-protected and persistent. Multi-node authority is linearizable,
snapshot-recoverable system-Raft state and requires readiness acknowledgement
from every configured member.

The clean synchronized evidence below passed. Phase 8 is approved and Phase 9
implementation may begin. This decision does not authorize a new ANN family,
Search Profiles, hybrid fusion, managed inference replacement, legacy artifact
removal, or a Phase 13 production-performance claim.

## Delivered

- typed lexical Execute and Explain contracts with stable structured errors;
- immutable analyzer-bound TERM, KEYWORD, PHRASE, FIELD, AND, OR and NOT
  execution;
- exhaustive-equivalent DAAT with BM25/BM25F and stable UUID ties;
- coherent retained read views binding generations, deltas, suppressions,
  statistics, analyzers, graph pins, watermarks and current security;
- distinct `INDEX_ONLY`, `WAIT_FOR_INDEX` and `SNAPSHOT_COMPLETE` coverage;
- certified shared statistics and authorized-ID-first query-local fallback;
- current authorization/security rechecks before unsafe work and publication;
- historical pinning, expiry, pagination and continuation-plan binding;
- production native generation reconciliation and active-ready-only registry;
- legacy request translation into the typed native logical model;
- persistent standalone promotion and rollback with bounded equivalence evidence;
- system-Raft cutover authority, all-member challenges, replicated CAS,
  snapshots, linearizable reads and ambiguous-outcome resolution;
- replica-local rollback catch-up without false common-projection ownership;
- recovered-challenge qualification before gRPC ingress;
- Go SDK, Rust SDK and Console typed lexical delivery;
- expanded non-destructive Mycel Lab Phase 8 source qualification.

## Permanent contracts

- `mycel-api/docs/semantic-refactoring/phase-8-api-gap-audit.md`
- `mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-8-lexical-serving-v1.json`
- `native-lexical-equivalence.v1` operator evidence
- system-Raft records:
  - `search.lexical.cutover.begin`
  - `search.lexical.cutover.ack`
  - `search.lexical.cutover.cancel`
  - `search.lexical.cutover.transition`
- `search/lexical-target/`, `MYCLLEX1` and `MYCLLXF1`

## Qualification

The qualification set included:

- serial `GOWORK=off make test` in `mycel`;
- complete Mycel Lab `GOWORK=off go test ./...`;
- focused race tests for system-Raft cutover, operator coordination,
  three-daemon recovery and concurrent space catalog reads;
- focused `go vet` and documented pre-existing warning review;
- API contract validation and docs checks;
- Go SDK full tests and `go vet`;
- Rust SDK workspace tests;
- Console full Jest suite, production build and compatibility validation;
- Linux amd64/arm64 and Darwin amd64/arm64 daemon cross-builds;
- Windows lexical-service and space-store test-binary compilation;
- clean-source Phase 8 Lab `run-all --require-clean` with redaction.

The qualified synchronized heads were:

| Repository | Revision |
| --- | --- |
| `mycel-api` | `dc2af3d6283be34d9e8695c27cc61e033cc11efc` |
| `mycel` | `2894598a94dc83cbb1435c8c178c0e87bc0c4a1c` |
| `mycel-go-sdk` | `a79661a41ee7e202dde7e4f939d122d644ba636e` |
| `mycel-rust-sdk` | `fd8ea8b2f44709fc2da46b5c08e15d50224f0b32` |
| `mycel-console` | `49c496519325792d0aedbd77fbe4930fea138ff7` |
| `mycel-lab` | `313ac4ca1695236e5ce28b14790a78619b333f43` |

Every clean-source report recorded `status=passed`, `sourceStable=true`,
`redactionPassed=true` and `dirty=false` for every participating repository:

| Scenario | Artifact directory below `mycel-lab/artifacts/phase8-contract/` | Report SHA-256 |
| --- | --- | --- |
| `SR-LEXICAL-CLIENTS-001` | `sr-lexical-clients-001-20261214-201004.427534000` | `3286533637a8e8a6b795fbe8a20a13bd10fc973d1f8656be0b23764c72933ea0` |
| `SR-LEXICAL-CUTOVER-001` | `sr-lexical-cutover-001-20261214-201010.256514000` | `1824a671c7d9f41d5500390d0590a62462747894ec7e94f01c3c59253ef1721e` |
| `SR-LEXICAL-DAAT-EXECUTION-001` | `sr-lexical-daat-execution-001-20261214-201037.769871000` | `3d52acbb49fadc8f7ca854ae5282d960022c05b64655359e3b52b999221f8d13` |
| `SR-LEXICAL-TYPED-RETRIEVAL-001` | `sr-lexical-typed-retrieval-001-20261214-201039.026259000` | `77d956a07a6311d44290d491ad3b3306640f2425fa848ee9487bfb7fd69b2cac` |

These reports are development/source-contract evidence, not production scale or
latency evidence.

## Distributed recovery review

The actual three-node system-Raft qualification proves:

- promotion coordinated from a non-leader;
- linearizable replicated authority reads;
- exact all-member acknowledgement rather than quorum-only readiness;
- leader loss and reelection without reopening legacy writes;
- rollback blocked while one configured member is unavailable;
- empty-storage member rejoin and catch-up of the existing challenge;
- aggregate rollback evidence and successful replicated rollback.

The real-daemon qualification additionally proves:

- active-ready native lexical generation provisioning;
- promotion from `LEGACY@1` to `NATIVE@2`;
- abrupt process stop and restart on retained data;
- restored native authority before serving readiness;
- three-daemon promotion, leader change, member restart and rollback to
  `LEGACY@3`;
- replica-local catch-up that does not require common projection ownership.

## Security and failure review

- authorization and current security invalidation precede shared statistics,
  source reads, scoring and publication;
- mixed/fine-grained fallback enumerates authorized entities first and rejects
  partial, duplicate, extra or raced materialization;
- missing, corrupt, incompatible, unauthenticated, incomplete or unregistered
  generations fail closed;
- historical data never overrides current revocation or erasure;
- `SNAPSHOT_COMPLETE` never degrades to `INDEX_ONLY`;
- Explain is bounded, redacted and side-effect-free;
- operator evidence is bounded, strict, private and replica-local;
- promotion disables legacy writes only after committed CAS;
- rollback re-enables legacy writes only after exact catch-up and committed CAS;
- unavailable cluster members block authority transitions.

## Accepted unrelated validation exceptions

The following pre-existing failures are not introduced by Phase 8 and do not
weaken its qualified contracts:

- Windows `myceld` compilation remains blocked in
  `internal/backup/service/cluster_restore_operation.go` by the Unix-only
  `unix.Statfs_t`/`unix.Statfs` references; Phase 8 Windows package test binaries
  compile;
- full daemon `go vet` retains the existing `stopServer` context-leak warning and
  other previously recorded unrelated warnings;
- Rust `cargo clippy -D warnings` remains blocked by the existing
  `crates/mycel/build.rs` `unnecessary_map_or` warning;
- Console's separate Sonar gate retains previously recorded duplication and
  `String.localeCompare` findings.

No exception applies to lexical authority, authorization, recovery, exactness,
redaction or all-member cutover behavior.

## Boundaries retained for Phase 9 and later

Phase 8 adds no GQL `SEARCH`, shared cross-channel retrieval planner, Search
Profile, graph-assisted retrieval, replacement hybrid fusion, managed inference
replacement or obsolete API/format removal. Flat/exact remains the only
production-vetted vector family and `AUTO` continues to resolve to exact.

## Exit decision

Phase 8 is approved. Phase 9 may begin the shared retrieval planner/executor and
typed GQL `SEARCH` work under a new coordinated additive branch. Phase 9 must
preserve every Phase 8 snapshot, authorization, security, exactness,
continuation, cutover and fail-closed invariant. ANN production work remains
closed pending a new architecture review.
