# Cluster readiness contract

Mycel exposes cluster lifecycle as a coarse node state plus explicit readiness
gates. The node state answers "what phase is this daemon in?"; the readiness
gates answer "what is this daemon safe to do right now?"

## Lifecycle state

The local node lifecycle state remains intentionally coarse:

- `initializing`: the daemon is starting or applying cluster authority.
- `standalone`: no clustered Raft runtime is active.
- `clustered`: cluster metadata was applied and partition groups were started.
- `failed`: startup or cluster authority failed.
- `stopped`: the daemon was stopped.

Operators should not infer write safety from the lifecycle state alone. A node can
be `clustered` while Raft groups are still electing leaders.

## Readiness gates

`ClusterReadiness` reports these dimensions:

- `process_ready`: the daemon process is serving authenticated admin API calls.
- `metadata_applied`: authoritative cluster metadata has been applied locally.
- `metadata_validated`: local identity/configuration validated against metadata.
- `metadata_ready`: metadata is applied and validated, and the local node is
  admitted with the expected cluster identity.
- `partition_groups_started`: local Raft partition group processes were started.
- `raft_ready`: started local Raft groups have elected/known leaders.
- `read_ready`: metadata and Raft gates are ready for client read paths.
- `write_ready`: schema and graph-partition writes can route to known Raft
  leaders.
- `client_ready`: top-level readiness-probe signal. In clustered Raft mode this
  is true only when `write_ready` is true.

`partition_groups_started=true` is not sufficient for clustered write readiness.
Readiness probes and write-heavy dependents should wait for `client_ready=true`
or `write_ready=true`.

## Clustered write-ready requirements

For clustered Raft mode, write readiness requires at least:

1. authoritative metadata is applied and validated;
2. the local node is admitted and cluster IDs match;
3. required local Raft groups are started;
4. every local write-relevant Raft group reports a non-zero leader;
5. no readiness blocker is active.

When groups are started but leaders are still missing, status output includes a
blocker such as:

```text
raft groups without leaders: space-partition-0, system
```

## Application readiness for the full graph workload

Application readiness is the responding daemon's ability to serve or route the
full core graph read/write workload, not just accept a connection. It requires
local ingress to accept writes and, in Raft mode, validated and admitted cluster
metadata, local routes, and fresh quorum evidence for the system group and every
graph partition in the metadata. A minority replica outage does not by itself
prevent readiness. With the current graph router, a node that doesn't host a
required partition cannot route it and does not report full readiness.

Each daemon refreshes evidence in the background. A successful probe verifies a
quorum-confirmed Raft read index and waits for that index to apply on the current
leader, using the same barrier as a strong read. Remote checks go through the
cluster-authenticated backend; neither local nor remote checks read client data
or propose writes. The evidence is tied to the local route's leader, term, and
voter placement. It is invalidated on an observed route/configuration change,
failed refresh, or expiry (five seconds from the start of the probe). A refresh
runs one second after the previous sweep completes, with at most eight probes
per daemon in flight and a 750 ms deadline per group. Health requests read this
evidence without initiating new probes.

Set `MYCELD_HEALTH_ADDR=127.0.0.1:9092` to enable the loopback-only HTTP listener
(disabled by default). The three-node Compose fixture uses it without publishing
the port or making one peer's startup depend on another peer's health.

| Endpoint | Result |
| --- | --- |
| `GET /health/live` | `200` while the HTTP server is serving; independent of Raft and ingress quiesce. |
| `GET /health/ready` | `200` with `status: ready` and `ready: true`; otherwise `503` with `ready: false`, a `degraded` or `unknown` status, and a machine-readable `reason`. |
| `GET /metrics` | `200` with Prometheus text exposition for the bounded Phase 13 registry. `mycel_daemon_readiness` is `1` when the application readiness gate is satisfied and `0` otherwise. |

Metrics share the same numeric-loopback-only listener and are disabled when the
listener is disabled. Metric labels are closed enumerations; they do not expose
principal, space, domain or operation IDs, credentials, paths, digests, source
or query text, provider bodies, confirmation evidence or raw vectors. The
versioned registry is
[`phase-13-metric-registry.json`](../../implementation/unreleased/semantic-refactoring/phase-13-metric-registry.json).

For example, an open listener with a partition still electing a leader returns
`{"status":"degraded","ready":false,"reason":"RAFT_GROUP_NO_KNOWN_LEADER"}`.
HTTP does not expose topology or raw errors. Authenticated callers with
`cluster.read` can use `GetClusterHealth.application_readiness` for the same
summary plus blocking group/partition IDs, the known leader, intended replica
placement, and the age of any matching probe observation. Placement is not a
list of reachable voters. `QUORUM_PROBE_FAILED` means the barrier was not
verified, not that quorum loss was proven.

Use a daemon image that supports this probe with the new Compose fixture. In a
mixed-version cluster, a leader that does not support remote readiness proof
cannot supply evidence. The legacy `GetClusterStatus`, existing fields of
`GetClusterHealth`, and `mycel cluster readiness check` retain their previous
semantics. Optional derived/restore readiness remains separate.

Readiness is a bounded, recent observation, not a guarantee that the next
operation will succeed. It does not determine whether quorum would survive the
removal of a specific voter; rollout tooling must make that decision separately.

## Operator guidance

Use JSON status for automation:

```sh
mycel --output json cluster status
```

Use the probe-friendly command for Docker/Kubernetes/local-dev gates:

```sh
mycel cluster readiness check
```

The readiness check exits non-zero until `client_ready`, `read_ready`, and
`write_ready` are true and no blockers remain.
