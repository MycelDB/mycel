# Mycel #483 automatic snapshot soak evidence

## Scope

This is local reliability evidence for the conservative automatic Raft snapshot policy. It is not a production-scale or release qualification.

The run used the default policy:

- 1,000 applied entries;
- 10 minutes between snapshots when new entries have been applied;
- 1 MiB retained-log size trigger;
- 128 entries retained before the snapshot index.

The test ran a three-node in-process Raft cluster with one partition and 30 spaces. Semantic fixtures used a local no-call inference implementation. Automation-history scans used synthetic, local terminal history (100 records per space); automation state was not replicated and no provider was called.

The workload included active semantic periods before and after restart, a partition-leader failover, semantic idle periods, and isolated automation-history scans. The test asserted snapshot progress, snapshot-index durability across restart, and bounded retained logs.

## Initial run results

- The default-policy run passed in about 2 hours 23 minutes.
- 287 samples were collected; the sample gap median was 30 seconds and the maximum was 81 seconds.
- All 24 semantic workload cycles passed: 2,880 operations, zero operation retries, and zero operation failures. Cycle duration was 12.9 seconds median, 13.5 seconds p95, and 14.1 seconds maximum.
- Automatic snapshots were observed and persisted across restart for all six active node/group replicas (system and the single active partition on each of three nodes).
- Maximum sampled retained Raft log size was 0.328 MiB, below the 1 MiB trigger. The maximum sampled applied-to-snapshot gap was 247 entries, below the 1,000-entry trigger.
- `work.claim` remained at zero. The applied-command journal contained 762 `history.compact` records per replica at the final sample.
- Process heap after forced GC started at 3.55 MiB, peaked at 9.18 MiB, and ended at 8.32 MiB. The final semantic-idle window stayed around 8.37–8.40 MiB; the final synthetic automation window stayed around 8.31–8.33 MiB.
- Provider calls: zero.

An initial full attempt stopped on a test-only race while sampling a file that was being atomically replaced. The sampler was hardened to tolerate a disappearing file, and the full default-policy rerun passed.

## Post-backmerge confirmation

After merging the updated `develop` into the #483 branch, the default-policy soak was repeated on commit `36d3691` and passed:

- 287 samples, with a 30-second median and 81-second maximum sample gap;
- 24 successful cycles and 2,880 operations, with zero retries or failures;
- snapshots durable across restart for all six active node/group replicas;
- maximum retained log size 0.331 MiB and maximum applied-to-snapshot gap 247 entries;
- zero `work.claim` commands and 773 `history.compact` records per replica;
- post-GC process heap 3.53 MiB initially, 9.63 MiB peak, and 8.36 MiB final; final idle and synthetic automation windows remained flat;
- zero provider calls.

## Limitations

This run covers one partition in an in-process cluster, not a multi-partition deployment or Compose/K3s snapshot-only follower catch-up. The synthetic automation-history phase does not establish production-scale automation CPU impact. Those remain separate qualification questions; this evidence does not authorize a release or deployment.
