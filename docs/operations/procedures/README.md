# Operational Procedures

This directory contains operator runbooks and validation procedures.

| Procedure | Purpose |
| --- | --- |
| [Start standalone mode](standalone-start.md) | Start a single-node standalone `myceld`, capture bootstrap credentials, smoke test, and stop it. |
| [Blocked legacy inference bootstrap](legacy-inference-bootstrap.md) | Preserve state and collect sanitized blocker-category evidence when legacy inference migration fails closed at startup. |
| [REPL GQL tutorial](repl-gql-tutorial.md) | Connect to a space/domain in the REPL, insert sample graph data with GQL, and query it. |
| [Backup and restore](backup-restore.md) | Backup/restore options, including daemon/system and principal-scoped export/import. |
| [Backup-critical durable writer inventory](backup-durable-writer-inventory.md) | Data-directory durable writers, quiesce coverage, restore expectations, and validation checklist. |
| [Object-store blob payload storage](s3-blob-storage.md) | Configure S3-compatible object-store storage for immutable blob payload bytes, including AWS S3 and MinIO. |
| [Lexical retrieval operations](lexical-search.md) | Shared retrieval entry points, lexical freshness, guarded maintenance, and troubleshooting. |
| [Retrieval projection readiness](semantic-projection-readiness.md) | Replacement resource, runtime, maintenance, and storage readiness evidence. |
| [Projection materialization operations](projection-materialization.md) | Projection ownership, readiness, recovery, and compatibility boundaries. |
| [Cluster system backup and restore](cluster-system-backup-restore.md) | End-to-end target procedure for coordinated full-cluster backup sets and offline restore. |
| [Split-brain recovery](split-brain-recovery.md) | Trusted-source recovery from an operator-selected authoritative pod. |
| [Raft cluster operations](raft-cluster-operations.md) | Cluster health, readiness, routing, restart, and recovery checks. |
| [Raft manual repair workflows](raft-cluster-manual-repair-workflows.md) | Read-only forensic workflows and manual recovery planning. |
| [System integration tests](../../system_integration/README.md) | Destructive Compose, K3s, backup/restore, release-gate, soak, and raft disruption validation. |
| [Build and test commands](build-test-commands.md) | Common `make` commands for local development and validation. |
