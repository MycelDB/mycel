# Raft Cluster Operations

## Scope

This guide covers the current static multi-node Raft deployment model for mycel. It assumes the authoritative system Raft metadata work is enabled in the daemon image.

Standalone mode remains local and self-owned. Multi-node Raft mode is different: local files are caches only, and the system Raft metadata record is the authority for cluster identity, membership, partition count, replica factor, and placement.

## TLS for cluster peers

Client gRPC and peer RPCs share the daemon listener. For a multi-voter TLS
cluster, set `MYCELD_TLS_CERT_FILE` and `MYCELD_TLS_KEY_FILE` on each node and
set `MYCELD_CLUSTER_PEER_TLS_CA_FILE` to the PEM bundle that trusts the peer
server certificates. Include the host from each peer's configured address in
its certificate's DNS or IP SAN. Peer clients use only the configured bundle,
verify the destination name, and never downgrade to plaintext after a TLS
failure. The cluster backend auth token is still required.

If the listeners require client certificates (`MYCELD_TLS_REQUIRE_CLIENT_CERT`),
also set `MYCELD_CLUSTER_PEER_TLS_CERT_FILE` and
`MYCELD_CLUSTER_PEER_TLS_KEY_FILE` on each node. These outbound credentials must
be trusted by the peers' `MYCELD_TLS_CLIENT_CA_FILE`. Peer trust and client
credentials are loaded at startup. Leave the TLS settings unset for the
existing plaintext deployment mode; do not mix plaintext and TLS peer listeners.

## Readiness model

A Raft-mode node is client-ready only after all of these are true:

1. system metadata has been applied;
2. system metadata has been validated against bootstrap config and local cache;
3. local identity cache has the authoritative cluster ID;
4. partition groups have started from metadata placement;
5. the node state is `clustered`.

A TCP-open gRPC port is not enough to route client traffic to a pod.

Relevant local cache/storage paths under `MYCELD_DATA_DIR`:

```text
meta/clustering/node.json          # local identity cache
meta/clustering/local_state.json   # local node state cache
meta/clustering/membership.json    # diagnostic membership cache populated from metadata
meta/raft/system/                  # durable system Raft metadata log/state
meta/raft/space-partition-*/       # durable partition Raft log/state
```

## Healthy cluster checks

For each node, run:

```sh
mycel --daemon-addr <host:9091> -u <admin> -p <password> --output json cluster status
mycel --daemon-addr <host:9091> -u <admin> -p <password> --output json cluster health
```

Expected three-node static cluster properties:

- every node reports the same non-empty `cluster.cluster_id`;
- every node reports `node.state = clustered`;
- every node reports `node.admitted = true`;
- `readiness.client_ready = true`;
- `readiness.metadata_applied = true`;
- `readiness.metadata_validated = true`;
- `readiness.partition_groups_started = true`;
- `readiness.authoritative_cluster_id` matches `readiness.local_cluster_id`;
- `cluster.health.status = healthy`;
- `active_members = 3` for a three-node cluster.

Kubernetes example:

```sh
NS=knotbase-dev
for pod in myceld-0 myceld-1 myceld-2; do
  kubectl -n "$NS" exec "$pod" -- \
    mycel --daemon-addr 127.0.0.1:9091 \
      -u "$MYCELD_BOOTSTRAP_ADMIN_USERNAME" \
      -p "$MYCELD_BOOTSTRAP_ADMIN_PASSWORD" \
      --output json cluster status
  kubectl -n "$NS" exec "$pod" -- \
    mycel --daemon-addr 127.0.0.1:9091 \
      -u "$MYCELD_BOOTSTRAP_ADMIN_USERNAME" \
      -p "$MYCELD_BOOTSTRAP_ADMIN_PASSWORD" \
      --output json cluster health
done
```

## Pre-release validation gates

For destructive Compose/K3s validation and raft disruption gates, see [System integration tests](../../system_integration/README.md).

Run the fast focused integration bundles during normal development and before review:

```sh
cd mycel
make test-integration-daemon-cluster
make test-integration-raft-subsystems
make test-integration-routing
make test-integration-client-admin
make test-integration-graph-consistency
go test ./...
```

Historical `test-phase-a`, `test-phase-d`, `test-phase-e`, `test-phase-f`, and `test-phase-g` targets remain as compatibility aliases.

`make test-integration-raft-subsystems` covers the raft command coverage guardrails, composite state-machine dispatch hardening, fail-closed subsystem behavior, and multi-subsystem raft restart/convergence tests.

`make test-integration-routing` covers session/transaction home-node routing, forwarded client request handling, cross-node transaction-overlay workflows, home-node loss/session-lost behavior, backend auth rejection, and leader-change read-write transaction safety.

`make test-integration-client-admin` covers consensus read-index barriers, graph strong reads, read-only transaction snapshot semantics, query/metadata read consistency, read metadata, default stale-read rejection, and admin/CLI read diagnostics.

`make test-integration-graph-consistency` covers deterministic local graph checksums, local/admin/backend consistency diagnostics, cluster consistency classification, forensic export/diff, CLI output, script syntax, and manual repair planning guardrails.

Before publishing a clustering-capable image or release, also run the destructive local cluster gates:

```sh
cd mycel
make test-compose-cluster
make test-k3s-cluster
```

Or use the bundled release gate:

```sh
make test-cluster-release-gate
```

The bundled release gate runs `make test`, the focused integration bundles (`test-integration-raft-subsystems`, `test-integration-routing`, `test-integration-client-admin`, and `test-integration-graph-consistency`), then the destructive compose and K3s validations. `make test-compose-cluster` resets the Mycel-owned Docker Compose fixture under `tests/compose/cluster/`. `make test-k3s-cluster` resets/reuses the local K3s/k3d environment. Treat both as manual/pre-release checks, not default per-PR CI.

## Raft entry log storage format

Starting in v0.16.0, raft groups persist log entries in append-only `entries.log` files instead of rewriting the full legacy `entries.pb` file for every append. New daemons can read existing `entries.pb` files and will continue by writing `entries.log` for the same group. Encrypted deployments encrypt each append-log frame independently.

Downgrade guidance:

- Treat the v0.16.0 `entries.log` format as a storage-format upgrade for each PVC that starts with a v0.16.0 daemon.
- Older daemon versions are not expected to read `entries.log`. Do not roll back binaries against PVCs that have already been started by v0.16.0 unless the rollback has been explicitly validated.
- For a safe downgrade, restore PVCs from a pre-upgrade snapshot/backup taken before any v0.16.0 daemon started on those PVCs.
- If an emergency downgrade is required without a pre-upgrade snapshot, preserve the PVCs first and validate the raft logs offline before attempting service restoration; do not delete `entries.log` or copy raft files between nodes as a repair strategy.

## Semantic rule control upgrade gate

Semantic rule enable/disable operations use the versioned `semantic.space.conditional-mutation.v2` partition record. Do not issue these operations during a mixed-version rolling interval. Before proposing the record, a supporting daemon probes every configured voting peer through the authenticated backend and requires an affirmative capability response. Each peer probe has a two-second upper bound and also honors an earlier caller deadline. An older, unreachable, missing-address, timed-out, or nonaffirming peer causes the operation to fail with `FailedPrecondition`; no conditional record is proposed.

For an upgrade, finish replacing every voting member, wait for all system and partition groups to regain leaders and healthy applied progress, and only then resume semantic rule enable/disable operations. Do not bypass the gate by removing a healthy voter, editing Raft logs, or calling the backend capability operation manually. A downgrade to a daemon that does not support the v2 record requires stopping these operations before the first older member starts.

## Semantic maintenance leader routing

Semantic vector indexes are derived node-local state, while clustered semantic search reads from the partition leader. Backfill, dirty-work processing, and rebuild requests sent to a follower are routed to that leader through the authenticated cluster backend so the acknowledged publication is visible to search. Multi-node routing requires a nonempty shared backend token. Each operation is bound to its starting leader and term and fails if leadership changes before publication, durable completion, or its response; retry only after the partition has a stable healthy leader. A new leader rejects semantic search until a complete unscoped forced backfill or rebuild records a local projection baseline matching the current term, generation, rebuild epoch, and authoritative derived freshness frontier. The forced operation resolves current provenance and reconciles deleted or no-longer-selected records before readiness is recorded; its limit must cover the complete selected corpus, otherwise use rebuild. A new-term rebuild can invalidate an abandoned `running` rebuild owned by an earlier node or term and take it over. Rebuild holds the semantic backup/quiesce gate for the whole baseline and catch-up operation. During a mixed-version interval, an older leader that does not recognize a routed maintenance operation returns an error; the receiving follower must not fall back to local execution. Older binaries also lack projection-readiness checks, so disable semantic search at ingress or exclude every old voter from partition leadership until all voting members run the compatible version. Pausing operator-triggered backfills and rebuilds alone is not sufficient. Resume semantic search only after upgraded leadership is healthy and each promoted partition leader has completed its local baseline.

## Snapshot and compaction policy

B2 snapshot recovery is implemented for current composite children at an initial contract level. Automatic conservative snapshotting is enabled by default for durable Raft groups. Each local group checks its applied-log progress and retained log size; it creates a state-machine snapshot before compacting, and keeps a bounded tail of log entries. Snapshotting is skipped when no new entries have been applied since the existing snapshot. A failed snapshot is not compacted and is retried after a bounded delay. Automatic mode requires state machines to implement both snapshot and restore; startup fails closed if a configured group cannot satisfy that contract.

Defaults are:

```sh
MYCELD_CLUSTER_RAFT_COMPACTION_MODE=conservative # default; automatic snapshots enabled
MYCELD_CLUSTER_RAFT_SNAPSHOT_ENTRIES=1000         # snapshot after this many applied entries
MYCELD_CLUSTER_RAFT_SNAPSHOT_INTERVAL=10m         # snapshot after this much time with new applied entries
MYCELD_CLUSTER_RAFT_SNAPSHOT_MAX_LOG_BYTES=1048576 # snapshot when retained log reaches this size
MYCELD_CLUSTER_RAFT_SNAPSHOT_MIN_RETAIN_ENTRIES=128 # retain this many entries before snapshot index
```

Any configured entry, interval, or log-byte trigger can initiate a snapshot. Set `MYCELD_CLUSTER_RAFT_COMPACTION_MODE=off` only as an explicit operational override; doing so disables automatic snapshot/compaction and allows retained Raft logs to grow until an operator creates snapshots. Review automatic snapshot success/failure logs and local `snapshot_index`/`last_index` diagnostics when investigating retention.

## Raft timing and backend transport

Raft backend message transport reuses long-lived gRPC connections per peer address. This avoids opening and closing a TCP/HTTP2 connection for every raft heartbeat or append message. Each backend raft send also has a bounded timeout so a stuck peer RPC cannot block a raft ready loop indefinitely.

Forwarded graph reads and client RPCs share a different set of channels: one opened on demand per configured peer and closed at daemon shutdown. The two sets of channels keep forwarding traffic separate from the connections used for Raft messages. Reuse does not change route selection, Raft read consistency, or per-RPC deadlines, and does not retry ambiguous writes.

Timing knobs are available for production tuning:

```sh
MYCELD_CLUSTER_RAFT_ELECTION_TICK=25     # default; with 100ms ticks this is roughly a 2.5s election timeout
MYCELD_CLUSTER_RAFT_HEARTBEAT_TICK=1     # default; heartbeat tick must be lower than election tick
MYCELD_CLUSTER_RAFT_SEND_TIMEOUT=500ms   # default per backend raft send
```

Increase `MYCELD_CLUSTER_RAFT_ELECTION_TICK` if a multi-node Kubernetes cluster shows leader churn during otherwise healthy pod-to-pod connectivity. Keep the heartbeat tick lower than the election tick.

Current snapshot capability matrix:

- system metadata: snapshot-capable and covered by snapshot-only restart/catch-up tests;
- identity user/admin: initial system snapshot/restore for users/admins and refresh sessions;
- backup: initial system snapshot/restore for policy only; running jobs and local archives are not authoritative snapshot state;
- space/schema/graph: initial partition snapshot/restore; graph V2 snapshots contain latest state, revision, and live durable transaction-idempotency records, but not full tombstone history; v0.20 can also restore graph V1 snapshots;
- blob: initial metadata snapshot/restore with fail-closed payload availability validation; payload bytes are not embedded in raft snapshots;
- semantic: initial system/partition metadata snapshot/restore; vector indexes are derived/rebuildable, and running maintenance work is restored as pending;
- automation/change-stream: not current composite raft children; local/worker state is not snapshotted as raft-authoritative state.

Use `mycel cluster raft-groups` to inspect each local group's `last_index` and `snapshot_index`. A nonzero `snapshot_index` indicates raft storage has a persisted snapshot for that group. Snapshot catch-up is only for admitted replicas in one authoritative cluster; it is not a divergent-PVC merge or repair workflow.

If snapshot restore fails, keep the node out of service, preserve its PVC, collect daemon logs and `meta/raft/*/snapshot.pb` evidence, and rejoin from a known-good/fresh replica only after Phase G consistency evidence is understood. Do not copy graph/blob/semantic directories between divergent PVCs.

### v0.20 graph snapshot upgrade and downgrade

Mycel v0.20 writes graph Raft snapshot format V2 so live durable transaction-idempotency bindings survive snapshot restore. It can restore V1 or V2 graph snapshots. Daemons before v0.20 are not expected to restore graph V2 snapshots. The explicit `mycel cluster raft-snapshot create` command can write V2 snapshots immediately and compacts through the snapshot index by default, even though automatic compaction is disabled.

Before starting any v0.20 daemon on existing cluster PVCs:

1. Stop application writes and verify cluster health and graph consistency.
2. Create and validate a [coordinated cluster backup](cluster-system-backup-restore.md) with the currently deployed pre-v0.20 daemon.
3. Take storage-provider snapshots or offline copies of every ordinal's PVC while the cluster is stopped. Keep the ordinal-to-PVC mapping and cluster identity evidence with the backup.
4. For an additional logical escape path, export each required domain, including blobs when needed, using the [export workflow](../cli/export.md). Record the space/domain/schema and identity setup needed to recreate the target before using the [domain import workflow](../cli/import.md).
5. Keep those pre-upgrade artifacts immutable until the v0.20 rollback window closes.

To downgrade after any v0.20 daemon has started:

- Stop all daemons and preserve the upgraded PVCs before attempting recovery.
- Do not start an older daemon against an upgraded PVC, delete `snapshot.pb`, remove V2 idempotency records, or mix files from different ordinals.
- Preferred: restore the complete validated pre-upgrade backup or the complete set of pre-upgrade PVC snapshots into fresh/empty PVCs, preserving ordinal placement, then validate identity, Raft groups, health, and application data before reopening writes.
- If no compatible physical backup exists, create a fresh cluster with the older daemon, recreate required principals/spaces/domains/schemas, and import previously exported domain data through normal APIs. Do not treat a post-upgrade V2 Raft snapshot or post-upgrade system backup as an older-daemon restore artifact.
- A downgrade loses the v0.20 retained idempotency ledger. Do not automatically retry unresolved v0.20 commits after downgrade; reconcile their original commit outcome first to avoid duplicate graph effects.

## Graceful daemon shutdown

On graceful shutdown, the daemon closes its health listener (if configured)
and rejects new read-write `BeginTransaction` calls with `Unavailable`. It
keeps commit admission open for 500 milliseconds so already-open transactions
can finish staging or reach their home daemon. This is a bounded opportunity,
not a promise to finish every open transaction.

The daemon then rejects new `CommitTransaction` calls with `Unavailable` and
waits up to three seconds for admitted commits, including forwarded commits.
Raft peer messages can still arrive throughout both windows. After the commit
drain, the daemon cancels semantic dirty-work processing waits and fails
remaining Raft quorum read barriers closed before draining the gRPC listener.
This does not stop Raft apply or undo a work claim that was already submitted;
any committed claim still expires under its normal lease. Strong reads are not
downgraded to stale reads during shutdown. The two windows do not bound the
entire daemon shutdown. A lost reply can still leave a commit outcome ambiguous,
for example after abrupt termination or loss of quorum.

## Resolve an ambiguous graph commit

If `CommitTransaction` times out or loses its reply, persist the original
`transaction_id`, `idempotency_key`, `space_id`, and `domain_id`. From the same
principal, call the client gRPC method `TransactionService.GetCommitOutcome`
with those values. A new authenticated login session for that principal is
sufficient; the original graph session and transaction home are not needed.
The principal must still have domain and graph read access.

Use an upgraded, admitted daemon that hosts a replica of the space partition.
It obtains a fresh quorum ReadIndex from the partition leader, waits for local
apply, and also requires a fresh system-group barrier for authorization. A
survivor can answer while the original home is offline if both groups still
have quorum. A replica with only cached state cannot answer.

- `COMMITTED`: the response contains the exact retained `TransactionCommit`.
- `UNKNOWN`: no exact, unexpired match was found. This includes an expired key,
  a key now bound to a different transaction, and commits for which there is no
  durable receipt. **Do not treat `UNKNOWN` as failure or replay the write
  based on it.**
- An RPC error (including no quorum, authorization failure, cancellation, or
  `UNIMPLEMENTED` on an older daemon) is not an outcome. Another lookup is
  read-only; nothing here changes commit retries, transactions, delivery, or
  idempotency retention. There is no automatic CLI/SDK fallback.

## Existing pinned-pod split-brain migration warning

If an existing three-pod deployment has already diverged and the application service is pinned to one known-good pod/PVC, keep it pinned until a controlled migration. The fixed raft image does **not** automatically rebalance, merge, or repair divergent old PVC contents.

Do **not** roll the new image across all existing divergent PVCs expecting raft to reorganize historical local graph data. Raft can prevent unsafe behavior going forward only after the cluster is formed from a consistent source of truth; it is not a conflict resolver for previously split-brain local stores.

Safe migration path until Phase G repair tooling exists:

1. Keep the service pinned to the working pod.
2. Stop writes and schedule a maintenance window.
3. Snapshot all PVCs before changing images, selectors, or replicas.
4. Capture local evidence from every PVC:
   - `meta/clustering/node.json`;
   - `meta/clustering/local_state.json`;
   - `meta/clustering/membership.json`;
   - `meta/raft/system/`;
   - `meta/raft/space-partition-*/`;
   - graph store directories for affected spaces.
5. Export application data from the pinned authoritative pod through the client import/export API where possible.
6. Bring up a fresh cluster with empty PVCs and the fixed image.
7. Import data through normal raft-owned APIs.
8. Run cluster health, raft-group diagnostics, data-plane validation, and app-level journal/login validation before switching traffic.

If multiple pods contain unique data that is not a strict superset, preserve all PVCs and follow the manual evidence workflow in `raft-cluster-manual-repair-workflows.md`. Do not manually merge segment files or copy graph directories between PVCs.

## Local graph consistency diagnostics

Phase G local diagnostics can report the latest committed graph revision, node/edge counts, and deterministic checksums for one space/domain on the contacted daemon:

```sh
mycel --daemon-addr <host:9091> -u <admin> -p <password> \
  --output json cluster consistency \
  --space-id <space-id> \
  --domain-id <domain-id>
```

The response is local-only evidence. It may include the local raft group status for the relevant partition, but it does not collect from peers or prove cluster-wide consistency. Use it to inspect one pod/PVC at a time and to prepare forensic comparisons.

To collect from expected raft replicas and classify the currently observable latest-state evidence, use the cluster report command:

```sh
mycel --daemon-addr <host:9091> -u <admin> -p <password> \
  --output json cluster consistency-report \
  --space-id <space-id> \
  --domain-id <domain-id>
```

Report statuses are `consistent`, `lagging`, `divergent`, `degraded`, and `unknown`. V1 reports compare latest-state checksums only (`latest_state_graph_v1_sha256_no_historical_compare`) and never repair, merge, delete, overwrite, or rebalance data.

## Forensic export and entity diff

When investigating divergent PVCs, first snapshot/copy all PVCs. Then collect bounded local exports from the pinned-good pod and from isolated archived PVCs. Use an explicit source label so later reports identify the pod/PVC source:

```sh
mycel --daemon-addr <pinned-good:9091> -u <admin> -p <password> \
  --output json cluster forensic-export \
  --space-id <space-id> \
  --domain-id <domain-id> \
  --source-label pinned-good \
  --page-size 1000 > pinned-good.json

mycel --daemon-addr <isolated-archived-pvc:9091> -u <admin> -p <password> \
  --output json cluster forensic-export \
  --space-id <space-id> \
  --domain-id <domain-id> \
  --source-label archived-pvc-b \
  --page-size 1000 > archived-pvc-b.json

mycel cluster forensic-diff --left pinned-good.json --right archived-pvc-b.json
mycel --output json cluster forensic-diff --left pinned-good.json --right archived-pvc-b.json
```

If an export is truncated, repeat with `--page-token <next_page_token>` and keep each page. V1 diff compares the entities present in the supplied export files; it does not automatically fetch all pages. The diff reports IDs only present on one side and entities with differing canonical fields/checksums. It is read-only and never repairs, merges, deletes, overwrites, or rebalances data. Use `raft-cluster-manual-repair-workflows.md` and `scripts/planGraphRepairWorkflow.sh` to choose a manual recovery path after evidence is complete.

## Normal Kubernetes operations

### Rolling restart

```sh
kubectl -n knotbase-dev rollout restart statefulset/myceld
kubectl -n knotbase-dev rollout status statefulset/myceld --timeout=10m
```

After the rollout, verify all pods still report the same cluster ID.

### StatefulSet pod/PVC replacement

If a pod loses its PVC but keeps the same StatefulSet ordinal, the replacement should rejoin as the same raft node ID and recover authoritative identity from system metadata:

```sh
kubectl -n knotbase-dev scale statefulset/myceld --replicas=2
kubectl -n knotbase-dev wait --for=delete pod/myceld-2 --timeout=3m
kubectl -n knotbase-dev delete pvc myceld-data-myceld-2
kubectl -n knotbase-dev scale statefulset/myceld --replicas=3
kubectl -n knotbase-dev rollout status statefulset/myceld --timeout=10m
```

Then validate cluster status and health on all pods. The cluster ID must remain unchanged.

## Readiness fields

The admin cluster status and health APIs expose a `readiness` object:

| Field | Meaning |
| --- | --- |
| `client_ready` | The node is safe for client traffic. |
| `metadata_applied` | The node has applied authoritative system Raft metadata. |
| `metadata_validated` | The metadata matches local bootstrap config and identity cache. |
| `partition_groups_started` | Partition raft groups have started from authoritative placement. |
| `authoritative_cluster_id` | Cluster ID from system Raft metadata. |
| `local_cluster_id` | Cluster ID cached in local identity files. |
| `expected_member_count` | Static cluster member count from authoritative metadata/config. |
| `readiness_blockers` | Operator-facing reasons that `client_ready` is false. |

Use the readiness object before reading logs. Logs are still useful for root cause, but the API should identify common blockers such as missing metadata, validation failures, and partition startup delays.

## Raft group diagnostics

Use the raft group diagnostics command to inspect local group health:

```sh
mycel --daemon-addr <host:9091> -u <admin> -p <password> cluster raft-groups
mycel --daemon-addr <host:9091> -u <admin> -p <password> --output json cluster raft-groups
```

Important fields:

| Field | Meaning |
| --- | --- |
| `group_id` | Raft group name, e.g. `system` or `space-partition-0`. |
| `kind` | `system` or `partition`. |
| `leader_node_id` | Current local view of the leader; `0` means no known leader. |
| `health` / `health_reason` | Local group health summary and reason. |
| `term` | Current raft term seen locally. |
| `commit_index` | Highest committed raft log index known locally. |
| `applied_index` | Highest committed index applied to the local state machine. |
| `apply_lag` | `commit_index - applied_index`; sustained non-zero lag means apply is behind. |
| `last_index` | Highest local raft log index. |
| `snapshot_index` | Snapshot index, when a snapshot is available. |
| `read_diagnostics.read_index_attempts` | Strong-read barriers attempted on this local group. |
| `read_diagnostics.read_index_successes` | Strong-read barriers that completed read-index and local apply wait. |
| `read_diagnostics.read_index_failures` | Strong-read barriers that failed closed. |
| `read_diagnostics.read_index_timeouts` | Failures caused by context cancellation/deadline. |
| `read_diagnostics.read_index_no_leader` | Read barriers rejected because no leader was known. |
| `read_diagnostics.read_index_not_leader` | Local node was not leader; the request should route to the leader instead of serving stale local state. |
| `read_diagnostics.apply_wait_failures` | The read-index quorum check completed but local apply did not reach the read index before failure/deadline. |
| `read_diagnostics.last_failure_reason` | Sanitized reason such as `no_leader`, `not_leader`, `deadline_exceeded`, `canceled`, or `apply_wait_deadline_exceeded`. |
| `read_diagnostics.last_read_index` | Last successful raft read-index safe point. |
| `read_diagnostics.last_applied_wait_index` | Last read index whose apply wait failed. |
| `read_diagnostics.last_applied_wait_success` | Last read index successfully reached by local apply before serving. |
| `read_diagnostics.last_applied_wait_millis` | Duration of the most recent apply wait. Sustained high values indicate apply lag. |

A group with `leader_node_id=0` or `health=no_leader` cannot safely accept writes or strong committed reads for that group. During startup or rolling restart this may be transient; if it persists, check peer reachability, backend auth, and raft transport logs.

Read diagnostics help distinguish read failures:

- `read_index_no_leader > 0`: the group had no leader. Check election stability and transport.
- `read_index_not_leader > 0`: requests reached a follower. Check route metadata and leader routing; the daemon must not serve local stale state.
- `read_index_timeouts > 0` with no transport errors: quorum or local apply may be slow; compare `apply_lag` and `last_applied_wait_millis`.
- `apply_wait_failures > 0`: the leader obtained a read index but local state did not apply through it before deadline; inspect disk/state-machine apply latency.
- `last_failure_reason=apply_wait_deadline_exceeded`: strong reads are failing closed due to local apply lag rather than stale fallback.

Read-index failures and slow apply waits are logged with group ID, local node ID, leader node ID, read index when available, sanitized reason, and duration. Logs must not include request payloads, auth tokens, or user data.

## Backend auth policy

Multi-node raft deployments must set `MYCELD_CLUSTER_BACKEND_AUTH_TOKEN` to the same non-empty secret on every pod/node. Myceld fails configuration validation when `MYCELD_CLUSTER_RAFT_NODE_ADDRS` describes a multi-node raft cluster and the backend auth token is empty.

Use a generated secret, for example:

```sh
openssl rand -base64 32
```

Static V1 clusters do not support coordinated token rotation yet. To rotate, update all node configuration/secrets together and perform a controlled restart. During mismatched rotation, peers with the old/new token mix will reject internode RPCs and raft transport diagnostics will show `auth_failures`.

Single-node raft/dev deployments may omit the token, but production clustered deployments should not.

## Raft transport diagnostics

`GetClusterRuntimeStatus` exposes aggregate raft transport diagnostics under `raft_transport`:

| Field | Meaning |
| --- | --- |
| `send_attempts` | Raft messages the local node attempted to send. |
| `send_failures` | Failed raft message sends. |
| `auth_failures` | Send failures caused by backend authentication/authorization rejection. |
| `missing_sender_failures` | Sends where the target node had no configured sender/address. |
| `last_error_at` / `last_error` | Last transport failure time and sanitized error text. |
| `last_group_id`, `last_source_node_id`, `last_target_node_id`, `last_message_type` | Context for the most recent failure. |
| `targets[]` | Per group/target-node counters and last failure context. |

Transport failures are also logged with group ID, source node, target node, raft message type, reason, and sanitized error text. Logs and diagnostics must not include backend auth tokens.

Common causes:

- `missing_sender_failures`: `MYCELD_CLUSTER_RAFT_NODE_ADDRS` is missing an entry, has the wrong order, or names a peer that is not part of the static V1 cluster.
- connection/refused/DNS errors in `last_error`: pod/service DNS mismatch, peer pod not ready, network policy/firewall, or backend port not serving.
- `auth_failures`: `MYCELD_CLUSTER_BACKEND_AUTH_TOKEN` differs between pods, is missing on one side, or was rotated inconsistently.

## Phase D subsystem ownership and unsupported behavior

In raft mode after Phase D:

| Subsystem/state | Raft-mode behavior |
| --- | --- |
| System cluster metadata | System raft authoritative. |
| Admin/user identity and refresh sessions | System raft authoritative. |
| Spaces, domains, ACL grants, schemas, graph commits, blob metadata, semantic space/maintenance | Partition raft authoritative. |
| Semantic global configuration and accounting/audit | System raft authoritative. |
| Blob payload files | Payload must be locally available or fetched/checksummed from peers before raft metadata apply exposes it. |
| Backup policy/delete | System raft authoritative; scheduled/manual execution is system-leader-only. |
| Automation definitions, invocations, run/audit state, proposals, policies, schedule checkpoints | Unsupported/fail-closed for local durable writes in raft mode until raft ownership or leader-owned scheduling is implemented. Worker scratch state is local/derived. |
| Change-stream durable history/checkpoints/subscriptions | Raft-mode subscriptions fail closed; local publish/history writes are skipped until streams are derived from committed raft graph changes. |
| Legacy embedding provider-key WAL records | Unsupported/superseded in raft-mode daemon by semantic global credentials/config. |
| Vector index files/search materialization | Derived/local and rebuildable from graph plus semantic raft configuration; freshness is not yet a linearizable read guarantee. |

## Client routing and session/transaction behavior

Phase E V1 makes daemon-local client workflows safe across ready pods by routing session- and transaction-scoped unary requests to the encoded home node. In raft mode, newly created session and transaction IDs encode their home node:

```text
s.<raft-node-id>.<uuid>
tx.<raft-node-id>.<uuid>
```

Any ready pod receiving a unary session, transaction, graph, query, or metadata-catalog request with a remote-home ID forwards the protobuf request over the authenticated cluster backend to the home node. The home node executes the normal client API adapter with the forwarded principal and returns the protobuf response.

V1 boundaries:

- in-flight sessions and transaction overlays remain home-node local;
- home-node loss is not transparent failover: existing sessions/transactions return a retryable route error or a documented session-lost/not-found error;
- read-write transactions require their home node to remain the graph partition leader for the target space;
- leader changes during an active read-write transaction fail safely instead of committing local-only state;
- `CreateBlobNode` relays metadata and chunks over one authenticated stream to the encoded transaction home. It never retries a partial upload or changes destination. Remote uploads need support on both the ingress and the home; if either still runs an older daemon, connect directly to the home. Other client streams, including import/export, still fail closed for remote-home IDs;
- Phase F V1 now provides formal read-index/linearizable committed-read semantics by default; stale reads remain disabled unless future explicit config/request opt-in is implemented.

Common client-visible routing failures:

| gRPC code | Typical meaning | Operator/client action |
| --- | --- | --- |
| `Unavailable` | Home node, backend route, graph partition leader, or raft group is unavailable. | Retry after readiness/health recovers; check backend addresses, raft leaders, and transport diagnostics. |
| `NotFound` | Session/transaction ID is unknown on its encoded home node, often after home-node restart/loss of in-flight state. | Treat the in-flight session/transaction as lost; open a new session and retry idempotent work from committed state. |
| `FailedPrecondition` | Session/transaction is closed, home metadata conflicts, route-loop guard fired, or write leadership changed mid-transaction. | Do not fall back to local state. Retry by starting a new transaction/session if appropriate. |
| `Unauthenticated` | Internode backend auth token mismatch or missing token on a protected backend. | Verify `MYCELD_CLUSTER_BACKEND_AUTH_TOKEN` is identical on all nodes. |
| `InvalidArgument` | Malformed route-bearing ID or invalid request payload. | Fix client/request construction. |

Routing diagnostics are local/internal in this tranche. Session diagnostics distinguish local/remote route counts and active local/remote sessions/transactions. Client-router diagnostics count forwarding attempts, successes, failures, route-loop rejections, and sanitized last-failure context. Backend forwarded-request diagnostics count received/dispatched/failure requests, auth/cluster rejections, route-loop rejections, and sanitized last-failure context.

## Graph operation fail-closed behavior

In raft mode, graph operations do not fall back to local file state when the node cannot prove a safe raft route:

- graph reads and transaction base revision lookup require a known partition leader;
- backend local graph reads reject mismatched `space_id` values and reject requests that reach a non-leader node;
- read-write transaction reads and writes run on the transaction home node and require that node to remain the partition leader so overlays are not bypassed;
- graph mutations require the local node to be the target partition leader before local validation/staging;
- graph commits/proposals return retryable unavailable errors when the partition group is missing, leaderless, or no longer local to the transaction home;
- clustered local write paths reject subsystem mutation if the subsystem has not been wired to a raft executor.

Clients may still see retryable `Unavailable` errors during leader changes, home-node loss, backend auth/transport problems, no-leader windows, or read-index/apply-wait failures. Retry via a healthy/ready endpoint only after the route/leader/read-barrier condition recovers; do not retry by forcing local state access.

## Readiness blockers and recovery

### `system metadata not applied`

The node has not applied the authoritative metadata record yet.

Check:

```sh
kubectl -n <ns> logs pod/<pod> --tail=200
kubectl -n <ns> get pods -l app.kubernetes.io/name=myceld
```

Likely causes:

- system Raft quorum is unavailable;
- peer DNS or backend addresses are wrong;
- bootstrap coordinator node `1` did not start;
- network policy or service configuration blocks peer traffic.

Recovery:

- restore quorum;
- verify `MYCELD_CLUSTER_RAFT_NODE_ADDRS` and StatefulSet ordinal mapping;
- do not delete multiple PVCs at once unless intentionally rebuilding the cluster.

### `system metadata validation failed`

The committed metadata conflicts with local config or cache.

Common causes:

- changed partition count or replica factor after bootstrap;
- changed raft node ID / StatefulSet ordinal mapping;
- local cached cluster ID belongs to a different cluster;
- backend advertise address does not match metadata.

Recovery:

1. Stop client writes.
2. Compare local cache files with authoritative configuration.
3. If only one node cache is stale and the node has no unique data to preserve, replace that node/PVC so it rejoins from metadata.
4. If multiple nodes have divergent cluster IDs, do not merge PVCs. Treat the deployment as unsafe and restore/import from a chosen authoritative source.

### `partition groups are not started`

System metadata was accepted, but partition groups are not client-ready.

Check logs for raft group startup errors. Verify partition count, replica factor, and placement in system metadata match configured static cluster values.

### `active member count ... below expected ...`

The node can see fewer active members than the static cluster expects.

Recovery:

- wait briefly during rollout;
- verify all pods are Ready;
- check pod restarts and logs;
- restore missing pods/PVCs before routing client traffic broadly.

### `cluster_id` mismatch

A mismatch means the local cache and system metadata disagree. This is fail-closed by design.

Do not copy files between PVCs and do not edit `node.json` by hand except as a last-resort forensic action on an offline copy. Prefer replacing the bad node/PVC or restoring from backup.

## Unsafe scenarios

Avoid these operations unless intentionally rebuilding the cluster:

- starting three independent raft pods from old images that self-bootstrap local cluster IDs;
- manually combining data from PVCs that report different cluster IDs;
- changing `MYCELD_CLUSTER_RAFT_PARTITION_COUNT` after bootstrap;
- changing `MYCELD_CLUSTER_RAFT_REPLICA_FACTOR` after bootstrap;
- reusing a PVC from another cluster.

## Local validation commands

Fast tests:

```sh
go test ./internal/clustering ./internal/clustering/consensus ./internal/daemon/app ./internal/daemon/api/admin
```

Full tests:

```sh
go test ./...
```

Compose validation:

```sh
make test-compose-cluster
```

Fast cluster identity guard:

```sh
make test-cluster-identity
```

Compose validation:

```sh
make test-compose-cluster
```

K3s/k3d validation:

```sh
make test-k3s-cluster
```

`make test-k3s-cluster` builds a local image from the current checkout, imports it into the `knotbase-dev` k3d cluster when available, deploys the Mycel StatefulSet resources, and validates fresh bootstrap, rolling restart, and one-PVC replacement/rejoin. It is destructive to the target namespace. Useful overrides:

```sh
MYCEL_K3S_CLUSTER=knotbase-dev \
MYCEL_K3S_NAMESPACE=knotbase-dev \
MYCEL_K3S_IMAGE=myceldb/mycel:k3s-local \
MYCEL_K3S_RESET=true \
make test-k3s-cluster
```
