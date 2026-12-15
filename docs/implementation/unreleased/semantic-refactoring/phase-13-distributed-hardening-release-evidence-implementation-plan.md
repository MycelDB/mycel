# Phase 13 distributed hardening, benchmarks and release evidence implementation plan

Status: Complete for the authorized non-destructive hardening, correctness and release-evidence scope under [Phase 13 exit review](phase-13-exit-review.md); destructive environments, live contracts, production performance, publication and v0.27 metadata remain separately approval-bound or deferred

Branch: `refactor_retrieval_phase13`

Authority: [semantic retrieval/storage refactoring plan](../semantic-retrieval-storage-refactoring-plan.md),
[Phase 12 exit review](phase-12-exit-review.md), [Phase 6 closure review](phase-6-closure-review.md),
Technical Design Baseline 2.1, and ADR-SR-012/013.

## Objective

Produce bounded, reproducible correctness, recovery, operability and performance
evidence for the replacement retrieval architecture. Phase 13 hardens the
already-authoritative transaction, embedding, index, lexical, retrieval, Search
Profile, inference, maintenance and storage paths; it does not introduce a new
authority or reopen removed compatibility services.

Starting Phase 13 authorizes source work, local tests, deterministic fixtures,
non-destructive harnesses and evidence schemas. It does not authorize
retained-volume mutation, archive/reset, destructive Compose/k3d execution,
dedicated-host performance claims or release publication without a separate
operator decision.

## Reconciled boundaries

- Flat/exact remains the only production-vetted vector family.
- Phase 6 closed HNSW, Vamana, IVF-Flat and IVF-PQ production advancement. The
  ANN portions of the older Phase 13 outline are not active and cannot be used
  as a reason to reopen ANN work without a new architecture review.
- No release report may claim ANN recall or ANN latency. ANN fields in generic
  schemas are `not_applicable` unless a future approved architecture tranche
  supplies new evidence.
- Graph commits and deterministic Raft apply never invoke providers or physical
  maintenance.
- Query embeddings remain synchronous and ephemeral; stored generation remains
  asynchronous and durable.
- Metrics, traces, screenshots, benchmark reports and Lab artifacts must not
  contain credentials, provider bodies, query/source text, raw vectors,
  filesystem paths, opaque confirmations, plan/inventory digests or unbounded
  resource identities.
- Prometheus labels use bounded enums and coarse subsystem/operation outcomes;
  principal, space, domain, resource, query and operation IDs are prohibited.
- Exact requests never silently approximate. Correctness and security failures
  cannot be waived by performance results.
- Historical Phase 0–12 artifacts qualify only their exact pinned contract and
  cannot satisfy a Phase 13 scenario.
- Compatibility/package metadata advances only through a coordinated reviewed
  release train after exact replacement source qualification.

## Required evidence profiles

Phase 13 distinguishes evidence classes rather than combining unlike runs:

1. **Correctness CI** — Linux AMD64 and ARM64; deterministic bounded fixtures;
   establishes correctness only and no latency claim.
2. **Engine performance** — dedicated AMD64/AVX2 and ARM64/NEON hosts with at
   least 16 cores, 64 GiB RAM, local NVMe, disabled swap and recorded host
   isolation; establishes engine latency/resource claims only.
3. **Distributed reliability** — exact three-node topology with immutable
   images, persisted storage and disruption/recovery evidence.
4. **Cluster performance** — three nodes, each 8 vCPU, 32 GiB RAM,
   250 GiB SSD and 10 Gbps networking, with pinned OS/kernel/image/configuration;
   establishes only the declared cluster workload claim.
5. **Console deterministic browser** — sanitized target-shaped fixtures through
   the feature transport seam.
6. **Console live contract** — Playwright plus real Rust/Tauri mappings against
   a disposable exact-revision daemon/cluster.

A report must identify exactly one profile and cannot inherit claims from
another profile.

## Phase 13A — Evidence contracts, inventories and release identity

### Work

- freeze a Phase 13 diagnostic and metric registry with names, types, units,
  bounded labels, cardinality limits, owners and privacy classifications;
- freeze versioned benchmark dataset, runner-profile and report schemas;
- define exact/reference, lexical, hybrid, graph and mixed workload identities,
  checksums, seeds, cache state and expected resource shape;
- define a six-repository release-evidence manifest that binds source revisions,
  API/Rust submodule pins, SDK/Console package lines, immutable image digests,
  dataset checksums, runner profiles, scenario IDs and report hashes;
- add validation that rejects floating refs, dirty sources, mutable image tags,
  missing checksums, mixed source manifests and archived legacy evidence;
- record the current metrics, backup-manifest, maintenance, benchmark, Console
  E2E and Lab scenario gaps before implementation;
- prepare, but do not publish, the coordinated v0.27 compatibility/package line.

The bounded metric contract is frozen in
[`phase-13-metric-registry.json`](phase-13-metric-registry.json). The coordinated
release-evidence schema and semantic validator are owned by Mycel Lab under
`tests/reliability/release-evidence/v1.schema.json` and
`internal/reliability/releaseevidence`; schema validation alone does not approve
any destructive run, dedicated-host performance claim or publication. The
versioned implementation and qualification gap record is
[`phase-13-gap-inventory.json`](phase-13-gap-inventory.json); an item remains open
until its owning tranche supplies fresh exact-revision evidence.

### Gate

- schemas and registries are deterministic, versioned and validated;
- no evidence contract contains secret-bearing or unbounded label channels;
- the release manifest cannot combine revisions from different qualification
  runs;
- no production threshold is claimed by schema creation alone.

## Phase 13B — Bounded daemon diagnostics and Prometheus metrics

### Work

- add a small process-owned metric registry and Prometheus text exposition on
  the loopback-only health listener;
- add readiness, authoritative data/security watermark, snapshot, journal,
  dependency, index, lexical revision, retrieval coverage/budget, generation,
  maintenance, inference and provider outcome instruments;
- add latency histograms only at bounded operation/subsystem boundaries;
- add counters for explicit coverage, fallback, cancellation, authorization,
  rate-limit, retry and terminal error outcomes;
- expose no IDs, query text, source text, provider response or raw vector labels;
- make metrics optional, cheap when unused and independent from Raft apply;
- document stable metric names and compatibility expectations.

### Gate

- registry unit/property tests cover deterministic ordering, concurrency,
  escaping, cardinality rejection and privacy allowlists;
- probe tests verify Prometheus format, loopback-only serving and bounded output;
- race tests cover every changed subsystem adapter;
- metrics do not alter request authority, retries or failure behavior.

## Phase 13C — Maintenance, integrity and backup hardening

### Work

- harden rebuild, validate, compact, inspect, managed-generation,
  reconciliation, retry and cancellation under restart and leader changes;
- preserve replicated logical intent versus node-local progress and make every
  interrupted state explicit;
- add integrity validation for authoritative vectors and conservative
  quarantine/rebuild procedures for derived lexical/vector generations;
- add backup manifest evidence for authoritative vector pools, embedding-set
  publication and rebuildable generation identities/provenance;
- add journal-retention exhaustion and rebuild-required handling;
- add interrupted compaction, merge, build and MVCC-GC tests;
- document operator inspect, validate, rebuild, quarantine and restore flows.

### Gate

- authoritative corruption fails closed and requires restore;
- derived corruption is quarantined and rebuilt only through the owning
  subsystem;
- cancellation and restart never invent success or repeat provider effects;
- backup/restore proves vector durability and explicit derived readiness.

## Phase 13D — Reference and benchmark harness

### Work

- retain exhaustive reference implementations permanently;
- add `test-retrieval-reference`, `benchmark-retrieval-engine` and
  `benchmark-retrieval-cluster` targets;
- add offline generators and manifests for the accepted exact-vector, pinned IR,
  LDBC and Commonfolio-like hybrid workloads;
- require checksummed local datasets; ordinary CI performs no unreviewed network
  download;
- record commit, dataset, checksum, seed, resource/catalog versions, host,
  kernel, CPU/storage mode, cache state, concurrency, warm-up and repetition;
- record p50/p95/p99, throughput, CPU, heap/RSS/mapped memory, allocations, GC,
  page faults, I/O, storage, write amplification, lag, build/merge impact,
  exactness and plan-cache behavior;
- run cold/warm concurrency 1/8/32 with the approved protocol on dedicated
  performance runners only.

### Gate

- exact/reference, snapshot-complete and security-exclusion correctness is 100%;
- performance reports fail when provenance, host isolation, repetition or
  redaction evidence is incomplete;
- two confirmed five-run comparisons trigger the recorded relative-regression
  rules; thresholds are never waived per run;
- correctness CI makes no latency claim;
- no ANN result or threshold is emitted.

## Phase 13E — SDK interoperability and Console qualification

### Work

- add generated Go/Rust client live-daemon smoke covering replacement services
  only;
- add Playwright configuration, sanitized fixtures, accessibility checks,
  traces/screenshots redaction and deterministic transport-seam tests;
- cover compatibility mismatch, effective-capability navigation/actions,
  catalog/schema lifecycle, write-only credentials, embedding sets, exact and
  lexical retrieval, GQL/Search Profiles, evidence/errors, operation
  reconnect/cancel and confirmation-gated storage planning/apply;
- add a live-contract lane through real Rust/Tauri command mappings against a
  disposable exact-revision daemon/cluster;
- ensure browser persistence is not a source for credentials, query text,
  vectors, cursors, plan digests or confirmation evidence.

### Gate

- component, Tauri, accessibility, deterministic Playwright and live-contract
  smoke pass;
- compatibility/capability mismatch fails closed;
- screenshots, traces, videos and reports pass redaction scans;
- mocked browser transport alone cannot satisfy release evidence.

## Phase 13F — Mycel Lab replacement suites and evidence manifest

### Work

- retire legacy semantic scenarios from active catalogs while retaining
  immutable historical artifacts needed for audit;
- add exact-revision replacement Compose/k3d configurations and scenarios for
  three-node validation, leader disruption, restart soak, rejoin, snapshot
  installation, backup/restore, journal exhaustion, interrupted maintenance,
  mixed load and cancellation;
- add source-only dry-run validation for every destructive scenario;
- add release-evidence assembly and validation linking all six repository
  revisions, images, datasets, scenarios and redacted reports;
- add `test-semantic-refactor-compose`, `test-semantic-refactor-k3d`,
  `benchmark-semantic-refactor` and `validate-semantic-refactor-evidence`
  targets that reject mutable or incomplete provenance.

### Gate

- no active Lab scenario invokes a removed service or RPC;
- fresh replacement runs are required; archived legacy runs are rejected;
- dry-run/source validation is credential-free and non-destructive;
- release manifests are complete, exact, bounded and redaction-clean.

## Phase 13G — Approval-bound operational execution

This tranche is declared but not authorized by starting Phase 13.

Separate approval and `--confirm-destructive` are required before executing:

- retained-volume rolling restart/rejoin and storage migration;
- empty-storage rejoin and snapshot installation against a real cluster;
- system backup/restore or destructive rollback;
- archive/reset or authoritative deletion;
- Compose/k3d disruption, crash, network partition or long soak;
- dedicated-host or cluster performance qualification that incurs material
  infrastructure cost.

Each approval must name exact scenario IDs, source/image revisions, environment,
dataset and artifact root. Source-only dry runs do not authorize execution.

## Phase 13H — Exit review and release decision

### Required evidence

- synchronized exact repository heads and generated provenance;
- accepted metric/diagnostic registry;
- race, restart, recovery, integrity and backup evidence;
- reference correctness and dedicated-runner performance reports for every
  claimed workload;
- SDK interoperability and Console deterministic/live qualification;
- Lab replacement scenario and release-manifest reports;
- documented upgrade, readiness, rebuild, backup/restore and rollback procedures;
- explicit list of unexecuted approval-bound scenarios and unclaimed
  performance surfaces.

### Exit rule

Phase 13 can approve only claims directly supported by exact accepted evidence.
Any missing destructive, dedicated-host, live-cluster or Console live-contract
lane remains deferred rather than inferred. Release publication and production
readiness require a separate explicit decision after the exit review.

## Delivery order

For public changes:

1. `mycel-api`
2. `mycel`
3. `mycel-go-sdk`
4. `mycel-rust-sdk`
5. `mycel-console`
6. `mycel-lab`

Internal metrics/evidence work with no public API delta may land in its owning
repository, but cross-repository claims still follow the order above and are not
accepted until the synchronized Lab manifest passes.

The authorized non-destructive scope is complete under
[`phase-13-exit-review.md`](phase-13-exit-review.md). That review does not approve
destructive execution, live-cluster or Console live-contract qualification,
dedicated-host performance, release publication or v0.27 metadata.
