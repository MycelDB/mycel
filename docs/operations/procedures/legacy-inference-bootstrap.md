# Blocked legacy inference bootstrap

`myceld` runs a fail-closed migration from legacy mutable inference resources to the authoritative versioned inference catalog during startup. If a legacy mapping is ambiguous, startup stops before creating any replacement catalog resources. This preserves data and prevents guessed endpoint/model/version relationships.

A blocked startup can report an aggregate message such as `legacy inference migration is blocked by N ambiguous resource(s)`. Newer builds also write a bounded `blocker_categories` summary containing only allow-listed resource types, stable reason codes, and counts. It does not include resource IDs or raw reason text. The summary is diagnostic, not an instruction to edit or delete state. `FAILED_PRECONDITION` blockers are not retried by the bootstrap leader/readiness retry loop; a new process start is not a repair attempt.

## Stop and preserve state

- Stop the rollout or restart loop. A `FAILED_PRECONDITION` migration blocker is not a transient leader/readiness failure; repeating the same start with unchanged local state will not resolve it.
- Keep the affected data directory/PVC intact. Do not reset, replace, clear, hand-edit, or copy migration state between nodes. Do not disable the migration or bypass the failure.
- In a cluster, keep the failed node out of client traffic and follow the cluster's ordinary quorum/availability procedure. Do not perform a PVC reset, leader change, or repair as a diagnostic step.
- Do not infer the affected data or safe remediation from the aggregate total alone.

## Capture bounded triage evidence

For a maintainer review, record only:

- daemon version/image digest and source revision;
- Mycel API pin and node role/name;
- the startup step and aggregate blocker count;
- the emitted `blocker_categories` entries (resource type, reason code, count), if available;
- whether the same sanitized category summary recurs after an ordinary restart already required for operations.

Do not place raw logs, resource IDs, source values, provider data, credentials, or decrypted state in an issue or shared report. If the category summary is unavailable, report that fact; do not attempt to extract raw records to compensate.

## Category guidance and recovery boundary

| Resource/category family | Meaning at a high level | Safe next step |
| --- | --- | --- |
| Space identity (`space_identity_invalid`) | The inventory or storage-directory name is not a valid space identity. | Preserve both inventory and directory state. Have an operator verify the intended identity from trusted deployment records; do not rename or merge state based on this code alone. |
| Endpoint/model/capability contract | Identity, lifecycle, metadata, limits, dependency, embedding, or exact-replacement validation is incomplete or incompatible. | Review the exact legacy and replacement contract for that resource type. Preserve the source record and dependencies; do not guess defaults, enable disabled resources, or select a replacement automatically. |
| Replacement-key/identity conflict | A replacement key is duplicated, already owned, or has a different existing contract. | Establish ownership and exact contract from an approved source before any write. Do not overwrite, delete, or adopt an existing replacement resource based on the category alone. |
| Profiles, grants, and authorization policies (`mutable_alias_mapping`) | Legacy aliases do not prove an exact immutable endpoint/model/version relationship. | Preserve the legacy records and ask for a reviewed type-specific migration plan. Do not invent or auto-select version links. |
| Policy decisions, budget scopes, and usage events | Historical evidence cannot be attached to an exact replacement route, attempt, policy, or price version. | Preserve accounting and authorization evidence. Do not synthesize attempt/version links or replay events as a startup workaround. |
| Secrets and credentials | Legacy secret or credential records do not provide the exact replacement secret-version contract. | Preserve encrypted material and authorization state. Do not print, decrypt, copy, or recreate secrets as a startup workaround. |
| `other` | The resource type or reason was not recognized by the safe summarizer. | Stop and escalate with the bounded summary; do not guess from private records. |

There is no automatic repair path in this procedure. Any remediation must be defined and approved for the specific category and data contract before writes. A passing migration on synthetic fixtures does not establish a safe repair for retained deployment data.
