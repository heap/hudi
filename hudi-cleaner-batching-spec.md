# Spec: Batched/Paginated Cleaner Plans for Hudi (0.15.0 fork)

## Status

Implemented and available on `release-0.15.0-heap-fork`. This document started as the
design plan; the sections below describe what was built, and where it differs from the
original plan.

| Commit | What |
|---|---|
| `6590f9bc320` | Feature: `hoodie.clean.plan.partitions.batch.size`, `BatchOverride`, `cleanInBatches()` |
| `5a3735b3b21` | Unit tests for chunking, resume parsing and `BatchOverride`; chunking and parsing extracted into package-private helpers |
| `be37a0ab48a` | Integration tests for legacy behavior, multiple instants, and resume |
| `1d2287f9112` | `heapfork.version` bump to 0.2-SNAPSHOT |
| `93725f94d3a` | Only the last batch of a run moves the recorded boundary (see "Interrupted runs") |
| (this change) | The last batch that lands moves it, even when the last chunk has nothing to delete; an interrupted run is finished before a new one starts; `heapfork.version` 0.5 |

The datalake repo enables it for the events cleaner: `EventsCleanerUSE1`
(`datalake_api/internal/cron/datalakecron_definitions.go`) passes
`hoodie.clean.plan.partitions.batch.size=2000`, and the k8s cleaner builder
(`datalake_api/internal/k8s/cleaner.go`) passes `CleanerPlanPartitionsBatchSize`.

## Context

Our MOR table `events-v1` has ~6.7M partitions. A backlog accumulated because the cleaner
ran with an incorrect `hoodie.cleaner.hours.retained=720` for a period before being
reverted to `168`. When the cleaner tries to catch up, it computes a candidate partition
list (currently via a full-table scan, since the incremental-mode checkpoint was
invalidated by an over-aggressive archiver run), and serializes the resulting
`HoodieCleanerPlan` as a single Avro-encoded byte array before persisting it. This blows
past the JVM's hard array-size ceiling (`Integer.MAX_VALUE` bytes):

```
java.lang.OutOfMemoryError: Required array length 2147483639 + 139 is too large
	at java.io.ByteArrayOutputStream.ensureCapacity
	at org.apache.avro.io.DirectBinaryEncoder.writeFixed
	at org.apache.hudi.common.table.timeline.TimelineMetadataUtils.serializeCleanerPlan
	at org.apache.hudi.table.action.clean.CleanPlanActionExecutor.requestClean
```

Working around this by manually ratcheting `hoodie.cleaner.commits.retained` down in small
steps is slow, imprecise (the "N commits" framing doesn't actually bound how much
historical debt gets swept per run), and doesn't fix the underlying limitation for future
incidents.

## Goal

Add native support for **paginating a single logical clean operation into multiple
bounded internal batches**, each going through Hudi's normal request → inflight → execute
→ complete instant lifecycle. This removes the single-giant-plan bottleneck directly,
rather than working around it via retention-window tricks.

This is an **opt-in** capability (new config, defaults to disabled/current behavior)
since this code is shared across many tables in our fork, and we don't want to change
behavior for callers that don't ask for it.

## Non-goals

- Do not change how `partitionsToClean` is computed (incremental vs. full-scan decision
  in `CleanPlanner.getPartitionPathsForCleanByCommits` stays untouched).
- Do not change cleaning *policy* semantics (`KEEP_LATEST_BY_HOURS` /
  `KEEP_LATEST_COMMITS` continue to work exactly as before).
- Do not attempt to fix the incremental-mode/archiver-interaction issue as part of this
  change, that's a separate operational concern. (A later change covers the case of an
  interrupted batched run, see "Interrupted runs".)

## Design overview

1. Compute `earliestCommitToRetain` and the full `partitionsToClean` list **once** per
   invocation, exactly as today.
2. If `hoodie.clean.plan.partitions.batch.size` is a positive value, sort the list and
   split it into deterministic chunks of at most that size.
3. For each chunk, run a **separate** clean instant through the existing
   request/inflight/execute/complete lifecycle, using the *same* `earliestCommitToRetain`
   for every chunk in this run (see "Correctness requirement").
4. Tag each resulting clean instant's `extraMetadata` with batch bookkeeping so a
   restarted job can skip batches that already completed.
5. Everything else (per-file delete idempotency, crash-resume of a single instant) is
   inherited because each batch is a real, independent instant on the timeline.

### Correctness requirement (must enforce)

All batches produced by one "logical" paginated clean run **must** share the same
`earliestCommitToRetain`. If the boundary were allowed to advance between batches, any
partitions not yet covered by an earlier batch could become permanently invisible to
future incremental cleaning (their old debris would never be revisited). See internal
discussion doc for the full reasoning; this is the most important invariant to test for.

### Interrupted runs

Sharing the boundary inside one run is not enough when the run is killed between batches.
Each completed batch is a completed clean, and two readers take the boundary from the
*last completed clean*:

- the incremental planner (`CleanPlanner.getPartitionPathsForCleanByCommits`) starts the
  next run's partition scan from it;
- the archiver (`ClusteringUtils.getOldestInstantToRetainForClustering`) archives the
  replacecommits older than it.

If every batch recorded the run's new boundary, a run killed after batch 1 would move
both readers past the partitions of the batches it never ran. The next run (which has a
different boundary, so the resume scan does not match) would not rescan them, and once
their replacecommits were archived the files of deleted partitions could not be cleaned
any more. This happened on `events-v1` in September and October 2026.

So only the **last** batch of a run that lands on the timeline records the run's
boundary. Every earlier batch records the boundary of the last completed clean again.
A chunk with nothing to delete writes no instant, so "last" cannot mean the last chunk:
each batch is planned before the previous one runs, and the last plan that has files to
delete gets the run's boundary just before it is saved. Delete decisions are unaffected:
they still use the run's boundary in every batch. After an interrupted run the recorded
boundary is where it was before the run, so the next run's incremental scan covers the
interrupted run's window plus its own, and the archiver keeps the replacecommits that
window needs.

Rescanning that window from the first chunk on every run is not enough either: a window
that takes longer to clean than the job's timeout would be restarted every day and never
finished. So an interrupted run is **finished first, with its own boundary**, before a new
run starts. It is detected from the last completed clean: a batch whose
`targetEarliestCommitToRetain` differs from the boundary it recorded belongs to a run whose
last batch never landed. With the held boundary, the planner lists the same partitions
for that target as the interrupted run did, so the chunks and their count match and
resume skips the batches already done. Deleting with the older target is safe, as it
keeps more file versions than the new one would. Once that run's last batch lands, the
same invocation starts a new run from its boundary. A backlog is then worked off over
several invocations, and the archiver keeps its replacecommits until it is.

## Implementation (as built)

### Config

`HoodieCleanConfig.CLEANER_PLAN_PARTITIONS_BATCH_SIZE`

- Key: `hoodie.clean.plan.partitions.batch.size`
- Default `-1` (disabled, legacy single-plan behavior). Any value `> 0` enables batching.
- Advanced config, `sinceVersion("0.15.0-heap-fork")`.
- Builder: `HoodieCleanConfig.Builder#withCleanerPlanPartitionsBatchSize(int)`.
  Getter: `HoodieWriteConfig#getCleanerPlanPartitionsBatchSize()`.

### `CleanPlanActionExecutor`

- New `BatchOverride(List<String> partitions, Option<HoodieInstant> earliestInstant)`.
  When present, `requestClean(HoodieEngineContext)` uses the supplied `earliestInstant`
  and partition list instead of calling `planner.getEarliestCommitToRetain()` and
  `planner.getPartitionPathsToClean(...)`.
- A third, optional argument `earliestInstantToRecord` is the boundary written into the
  plan's `earliestInstantToRetain` (and from there into the clean metadata). It defaults
  to `earliestInstant` and drives no delete decision (see "Interrupted runs").
- The two values travel together because `CleanPlanner.getDeletePaths(partition,
  earliestInstant)` drives per-file delete decisions off `earliestInstant`. Pinning only
  the partitions would let each batch recompute the boundary and break the correctness
  requirement.
- The original five-argument constructor is kept and delegates with
  `Option.empty()`, so existing callers are unaffected.
- `requestClean(String startCleanTime)` is public and is called directly by the
  orchestrator, skipping `execute()`'s trigger gate (see "Behavior notes").
- Also fixes an existing dead-code bug in the same class: the
  `Option<Map<String,String>> extraMetadata` constructor argument was stored but never
  written into the plan. It is now merged into the plan's `extraMetadata` alongside the
  savepointed timestamps. This is what carries the batch bookkeeping.

### `BaseHoodieTableServiceClient#cleanInBatches`

`clean(String, boolean)` runs its usual preamble (table services enabled check, failed
write rollback, `hoodie.cleaner.rollback_only` exit) and then, when the batch size is
`> 0`, delegates to `cleanInBatches(cleanInstantTime, timerContext)`:

1. Create the table. If any `.clean.requested` or `.clean.inflight` instant is pending
   from a prior crashed run, finish it first with `CleanActionExecutor` and reload the
   timeline, so its completion is visible to the resume scan in step 5.
   Then `findUnfinishedBatchedRunTarget`: if the last completed clean is a batch whose
   target differs from the boundary it recorded (`parseUnfinishedBatchedRunTarget`), and
   that target is on the completed commits timeline, run steps 2–7 once pinned to it,
   then recreate the table. Steps 2–7 (`runBatchedClean`) then run once with the
   planner's boundary; release resources and return the metadata of the last batch that
   landed in either.
2. Compute `earliestInstant` (the pinned target, else
   `planner.getEarliestCommitToRetain()`) and the full partition list with
   `planner.getPartitionPathsToClean(earliestInstant)`, once. Also read the boundary
   recorded in the plan of the last completed clean, if any.
3. If the list is empty, return `null`.
4. `chunkForBatchedClean(list, batchSize)`: copy, sort by natural string order, and slice.
   Sorting makes chunk boundaries identical across restarts. Throws
   `IllegalArgumentException` if `batchSize <= 0`.
5. `findCompletedBatchIndices(...)`: scan completed `.clean` instants on the active
   timeline and collect `batchIndex` values from those whose `extraMetadata` matches this
   run's `targetEarliestCommitToRetain` and `totalBatches`.
6. For each chunk index not already done:
   - build `extraMetadata` with the three keys below;
   - build a `CleanPlanActionExecutor` with
     `BatchOverride(chunk, earliestInstant, earliestInstantToRecord)`, where
     `earliestInstantToRecord` is the previous clean's boundary (or `earliestInstant`
     when there is no previous boundary);
   - call `planClean()`, which builds the plan without saving it; if it returns no plan
     (nothing to delete in this chunk) log and continue;
   - otherwise run the plan held from the previous non-empty chunk, if any (see below),
     and hold this one.
7. Set the held plan's `earliestInstantToRetain` to `earliestInstant` and run it. Return
   the metadata of the last batch that produced one.

Running a plan (`runCleanBatch`): create a new instant time, save the plan as its
`.clean.requested` (`saveCleanPlan`), run `CleanActionExecutor.execute()` to move the
instant to inflight and complete it, then update clean metrics and log `batch i/N`, files
deleted, and `earliestCommitToRetain`. Planning chunk `i + 1` before running chunk `i` is
safe because chunks are disjoint sets of partitions.

Bookkeeping keys, written to each batch's `extraMetadata`:

| Key | Value |
|---|---|
| `hoodie.clean.batch.targetEarliestCommitToRetain` | the pinned boundary's timestamp (empty string if none) |
| `hoodie.clean.batch.totalBatches` | number of chunks in this run |
| `hoodie.clean.batch.batchIndex` | zero-based index of this chunk |

`parseCompletedBatchIndex(extra, target, totalBatches)` returns an index only when all
three keys are present, the target and total match, and both numbers parse. Legacy
(non-batched) instants, instants from other runs, and malformed entries are ignored.

### `HoodieCleaner` (utilities)

No change. The new key is read from `--hoodie-conf` or the properties file like other
cleaner configs, and `client.clean()` reaches the batched path through
`clean(String, boolean)`.

## Differences from the original plan

| Original plan | As built |
|---|---|
| `CleanPlanActionExecutor` takes `Option<List<String>> partitionsOverride` | Takes `Option<BatchOverride>` carrying the partitions **and** the pinned `earliestInstant` |
| Batch bookkeeping in `extraMetadata`, with a marker file under `.hoodie/.aux/` as a fallback | `extraMetadata` only. The marker file was not needed |
| Orchestrator method name "TBD" | `cleanInBatches(String, Timer.Context)`, private, in `BaseHoodieTableServiceClient` |
| Resume starts from the completed-batch scan | Also finishes any pending requested/inflight clean instant **before** the scan |
| Chunking and resume parsing inline | Extracted to package-private `chunkForBatchedClean` and `parseCompletedBatchIndex` for unit testing |
| Not mentioned | Fixes the dropped `extraMetadata` constructor argument in `CleanPlanActionExecutor` |

## Behavior notes and limitations

These come from reading the code; they are not all covered by tests.

- **The commits-since-last-clean trigger is bypassed.** `execute()` only plans when
  `commitsSinceLastClean >= hoodie.clean.max.commits` (`needsCleaning`). The orchestrator
  calls `requestClean(String)` directly for every batch, including the first, so with
  batching on, each `clean()` invocation plans and runs regardless of that setting.
  Calling it less often than before is therefore the caller's responsibility.
- **`scheduleInline` is not used** in the batched path, and `hoodie.clean.allow.multiple`
  is not consulted. Pending clean instants are always finished first.
- **Batches with nothing to delete are not recorded.** They are re-planned on a resumed
  run and produce nothing again, which costs a listing, not a delete.
- **Resume identity is `(targetEarliestCommitToRetain, totalBatches)`.** If new commits
  move the boundary, or the partition count changes the chunk count, a re-run is treated
  as a new run and does not skip earlier batches. Deletes are idempotent, so this repeats
  work instead of causing wrong deletes.
- **Resume only sees completed clean instants still on the active timeline.** Batches
  whose instants have been archived are not counted.
- **A run in which no chunk has anything to delete does not move the recorded boundary**,
  as no instant is written at all. This is the same as an unbatched clean with an empty
  plan.
- **Finishing an interrupted run relies on resume matching.** If the partition list for
  its target has changed since (a commit before the target completing late, or a
  full-table scan seeing new partitions), the chunk count differs and the run is redone
  from the first chunk. That repeats work but deletes nothing wrong. A run interrupted
  before any batch landed leaves no trace and is simply started again.
- **The first batched run on a table has no boundary to hold.** Its batches record its
  own target, so if it is interrupted, the partitions it never reached are not rescanned
  incrementally.
- **Deletes that already left the active timeline are not recovered.** Partitions whose
  replacecommits were archived before this change still need a full-scan run
  (`hoodie.cleaner.incremental.mode=false`).
- **The cleaner falls behind if deletes outpace it.** While a backlog is worked off, the
  boundary and the archiver wait for it, and the active timeline grows.
- **The recorded boundary is conservative while a run is incomplete.** The time-travel
  and savepoint checks that read it (`TimelineUtils`, `SavepointActionExecutor`) may
  accept a timestamp between the previous boundary and the run's boundary although
  some partitions are already cleaned up to the latter.
- **Return value:** only the metadata of the last non-empty batch is returned; `null`
  if every batch was empty.
- **Metrics:** the same timer context is stopped once per batch, so the clean duration
  reported for batch *k* is measured from the start of the whole run, not from the start
  of that batch.

## Testing

Unit tests (`hudi-client-common`):

- `TestBatchedCleanHelpers`
  - chunking: empty list, smaller than batch, exactly one batch, even multiples, a
    smaller final chunk, sort-before-chunk (so a restart gives the same layout), no
    mutation of the input, and rejection of batch size `0` or negative;
  - `parseCompletedBatchIndex`: null, empty, missing keys, mismatched target, mismatched
    total, malformed numbers, a matching entry, and a legacy instant with only
    savepoint metadata;
  - the combined case: remaining chunks skip done indices without duplicating any;
  - `parseUnfinishedBatchedRunTarget`: a batch recording another boundary than its
    target, the last batch of a run, a non-batched clean, and a run without a boundary.
- `TestCleanPlanActionExecutorBatchOverride`: `BatchOverride` stores its fields,
  accepts an empty `earliestInstant`, and records its own boundary unless given another.

Integration tests (`TestCleanPlanExecutor`):

- `testCleanInBatchesDisabledPreservesLegacyPath`
- `testCleanInBatchesProducesMultipleInstants`
- `testCleanInBatchesResumeSkipsCompletedBatches`
- `testCleanInBatchesOnlyLastBatchAdvancesEarliestCommitToRetain`
- `testCleanInBatchesAdvancesEarliestCommitToRetainWhenLastBatchIsEmpty`
- `testCleanInBatchesFinishesInterruptedRunBeforeStartingANewOne`

Not covered by tests in this repo:

- A scale test at or near the ~6.7M-partition table size, to confirm the plan-size fix
  avoids the OOM and that per-batch throughput is acceptable.
- The behavior notes above, including the trigger bypass and the cumulative
  per-batch timing.

## Rollout

- Ships with the config defaulted to `-1`, so other tables using this fork are
  unaffected.
- The datalake repo enables it for the events cleaner (`EventsCleanerUSE1`, batch size
  2000). Enable it elsewhere only per table, through that table's cleaner job config.
- Whether to recommend it as a default safeguard for other very-large-partition tables
  (for example, auto-enabling above a partition-count threshold) remains a separate
  follow-up decision.
