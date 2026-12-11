# Phase 0 non-destructive baseline validation

Captured: 2026-12-01T14:43:22Z  
Branch: `refactor_semantic`  
Design: Technical Design Baseline 2.0

The machine-readable source/tree, toolchain, dataset and command record is
`mycel-lab/tests/reliability/baselines/semantic-refactoring-phase-0-v1.json`.
The Lab schema rejects floating/missing revisions, dirty sources and images
without immutable digests.

## Environment

- macOS 15.6.1 (24G90), Darwin 24.6.0, ARM64
- Apple M4 Max, 64 GiB memory
- Go 1.26.5
- Rust/Cargo 1.97.0
- Node 22.19.0, npm 10.9.3
- Buf 1.71.0
- No local Java runtime; no Java-dependent result is claimed separately

This developer workstation is a correctness baseline only. It is not one of the
controlled performance runners and establishes no latency or throughput claim.

## Pinned sources

| Repository | Revision | Tree |
|---|---|---|
| `mycel-api` | `538a0808fd1b3ecae505ded84aa6e1ceb53d0c35` | `c1cdedc4d333f57536e70d36d86f8eba704c24b4` |
| `mycel` | `c80ef201c5d15d6881dcd4b3886556a5b116347b` | `7ff3b7dfcb39cef8f46c83ed93d3169c8ba34b77` |
| `mycel-go-sdk` | `5d022e6b80f5e8a673daaddc14325128ff120deb` | `bedbeebf1792b3b59f36be59f07acc901982599e` |
| `mycel-rust-sdk` | `67f202d27198e3f5b0d2e5e75a0bce78dbb21e63` | `3043dd3ee95207617bfbba6c9b1fcba29d4018f0` |
| `mycel-console` | `ee12ff98872472765282a68e82fecc64a25f30bd` | `0572b6ba3ce351100596c27620459088c2fcac50` |
| `mycel-lab` | `5710bb13daa4024d9a1ceb8d91829127678b4167` | `67ea9189f7e62723c790dec7d3f4047429e19668` |

The Go and Rust SDK revisions include generated admin cluster-readiness bindings
from the pinned API revision. Generation was performed through repository scripts.

## Results

| Repository | Command | Result |
|---|---|---|
| `mycel-api` | `make test` | Passed |
| `mycel` | `GOWORK=off make test` | Passed on complete rerun |
| `mycel-go-sdk` | `GOWORK=off MYCEL_API_ROOT=../mycel-api make test` | Passed |
| `mycel-rust-sdk` | `MYCEL_API_ROOT=<absolute-path> make generate && make ci` | Passed |
| `mycel-console` | compatibility validation, Jest, Vite build and Tauri Cargo tests | Passed |
| `mycel-lab` | `GOWORK=off make test build check-docs check-workflows` | Passed |

Detailed counts:

- Console: 85 Jest suites / 508 tests passed.
- Console Tauri: 49 tests passed.
- Lab: all Go packages passed; workflow policy and 36 workflow-script tests
  passed.
- Mycel: the first full run observed a transient semantic Raft test failure
  because the test attempted a mutation before partition group 3 had a leader.
  The isolated test, complete semantic service package and complete repository
  rerun passed. This is baseline flake evidence, not a waived failure.

## Known baseline findings

- `mycel-lab/go.mod` pins Go SDK v0.25.0 rather than the source-aligned refactor
  branch.
- The Rust SDK API submodule is older than the external API checkout used for
  generated bindings.
- Console compatibility metadata is release-line based and has no runtime
  feature-contract discovery.
- `npm ci` reported 23 dependency vulnerabilities: 12 moderate, 9 high and 2
  critical. This is dependency-audit debt and not accepted as semantic release
  evidence.
- The Console production build passed with an oversized-chunk warning.
- Existing semantic datasets and qualification reports describe legacy APIs;
  target reference datasets are still pending.

## Not run

No destructive Compose/k3d scenario, leader disruption, retained-volume restart,
backup/restore, benchmark or provider-backed live suite was run. Those require
pinned image digests, target scenario definitions and explicit operator approval.
Consequently this report makes no distributed durability, recovery or performance
claim.
