# Extreme workloads for long-running Stream deployments

December 18, 2026

These 25 cases are proposed experiments. The sizes are stress targets, not
capacity claims. Measure the first size that fails or falls behind, even
when a machine cannot reach the final size. Keep the last successful size.

Start with **01, 02, 21, 16 and 18**. Together they distinguish the costs
of idle polling, scheduling, monitoring, retained state and recovery. Track
each experiment in a PR and put raw samples in `bench/results/<date>-<id>/`.
Link its report here once measured. Use the same IDs on subsequent runs.

## Safe defaults for future runs

Keep all 25 targets on the list. Start with small fixtures on a developer
machine. Full-scale runs are opt-in. Defer a case if the harness cannot
bound its resource use or the required infrastructure is unavailable.

- Before generating data, budget for inputs, outputs, checkpoints, spill,
  logs and temporary copies. Check free space on each affected volume and
  reserve room for the operating system and other work.
- Use a quota on disposable storage for large writes. Stop generation and
  workers before the reserve is reached. Include file counts in the budget
  because millions of tiny files can exhaust filesystem resources.
- Stream generated input for parser tests. Record which disk operations
  this skips. Use a small isolated volume to simulate disk-full failures.
  Never fill the host drive to test recovery.
- Keep reports and checksums. Clean up only the scratch data created by
  that run, including after cancellation. Record the largest scale actually
  tested and why a run stopped.

## Workload inventory

| ID | Exercise | Potential bottleneck and primary measurement | Correctness check |
|---|---|---|---|
| 01 | 100,000 pipelines watch one local folder, then one file lands | Repeated directory scans. Count listings per tick, idle CPU and time to last commit | Every destination receives the row once |
| 02 | 100,000 pipelines each watch a separate folder. Change only 100 | Scheduler wakeups. Measure CPU per idle pipeline and p99 detection lag | Exactly the selected 100 advance |
| 03 | Schedule 50,000 checks at the same second, then stagger them | Timer contention. Measure overdue checks, queue depth and worst wait | No skipped schedules or overlapping runs of a pipeline |
| 04 | One upstream feeds 10,000 consumers. Run a separate chain 1,000 stages deep | Dependency traversal. Time propagation and count duplicate wakeups | Compare each leaf with a serial reference |
| 05 | Run 1,000 small pipelines beside one 100 GB full refresh | Resource starvation. Measure small pipeline p99 delay, RSS and refresh completion time | All tenants catch up with correct outputs |
| 06 | List 10 million settled files, then add 100 with old timestamps | Directory scans and read sets. Measure stats, bytes of offsets and discovery latency | Find all late files without replaying old ones |
| 07 | Land one million tiny files in a minute, then stop | Ingestion backlog. Measure open calls, files per second and drain time | Match input IDs and counts after restart |
| 08 | Read JSON and CSV files twice the host RAM under a 48 MiB engine target | Decoder buffers and spill. Measure peak RSS, heap and scratch bytes | Compare ordered output bytes with an unrestricted reference on a larger host |
| 09 | List a million remote objects with 100 ms latency, pagination and 1% throttling | S3 and ADLS retries. Count requests, transferred bytes and p99 lag | No skipped pages or duplicated objects. Separate simulation from live evidence |
| 10 | Consume 1,024 Kafka partitions with 90% of traffic on one, then restart | Fetch fairness. Track worst partition lag and catch-up time | Verify each contiguous partition offset and reject retention gaps |
| 11 | Open a Delta table with 100,000 JSON log versions and repeated compactions | Log reconstruction. Measure cold open, warm poll and files reread | Compare with an independent reader. Compaction alone changes no rows |
| 12 | Update 10 million AUTO CDC keys with late events and deletes for 100,000 epochs | Key churn and history. Measure memory per key, allocation rate and checkpoint growth | Compare SCD1 and SCD2 histories with ordered replay |
| 13 | Join 100 million rows to a changing lookup with 95% sharing one key | Skew and retractions. Measure longest batch, CPU per emitted change and skew by partition | Compare weighted row counts and values with a fresh join |
| 14 | Group 100 million changes into 10 million groups, then retract 99% | Retained aggregate state. Track bytes per live group and memory after collection | SUM, AVG and distinct results match recomputation |
| 15 | Run 200 chained SQL filters and projections over 10 million rows | Expression evaluation. Count physical operators, allocations and elapsed time | Compare against unfused output including NULLs and errors |
| 16 | Run a fixed set of keys for one million tiny epochs over at least 72 hours | Leaks. Plot live heap, RSS, descriptors, goroutines and disk growth per hour | Stable cardinality and matching periodic reference snapshots |
| 17 | Recompute a table at 0.8, 1, 1.2 and 2 times its memory share with 0%, 1% and 100% changed rows | Spill threshold. Count temporary writes and bytes, time comparison and commit separately | Unchanged data emits no changes. Changed rows match full rebuild |
| 18 | Restart from one million historical epochs with the latest epoch partially committed | Checkpoint discovery and replay. Measure time to ready and first successful commit | Same URLs, original ranges, no duplicate versions or implicit rebuild |
| 19 | Accumulate 10 million commit and event records, then compact while readers tail the log | Retention and metadata amplification. Measure objects listed, pause time and bytes reclaimed | No missing retained events, resurrected records or double-counted usage |
| 20 | Block writes for 10 minutes, inject disk-full errors, then restore storage | Retry storms. Track retry rate, held memory and recovery time | No false success. Restart converges on the clean output |
| 21 | Keep Metrics open for 24 hours across 100 browsers watching 1,000 idle pipelines | History downloads and redraws. Measure requests, bytes per client, server CPU and browser heap | Verify timestamps, one-core CPU units and prompt refresh after a real update |
| 22 | Connect 10,000 live event clients, slow 10% and reconnect all together | Fan-out and buffering. Measure queue bytes, delivery lag, resets and disconnects | Fast readers keep up. Lagged readers recover a correct snapshot |
| 23 | Browse a catalog of 100,000 tables and a million lineage edges | Metadata traversal. Measure cold and warm search latency, first paint and idle descriptor writes | Correct qualified names and edges. No writes for unchanged metadata |
| 24 | Navigate a 5,000-node editor graph, switch nodes rapidly and type 100 edits | Layout and preview cancellation. Measure interaction latency, requests and time to first sample | Only selected rows appear. Preview writes nothing. Undo and reload preserve SQL |
| 25 | Create and replace 10,000 live pipelines while 100 users validate, save and deploy | Service locks and validation. Measure p99 deploy latency and time until first committed output | Reject stale revisions and verify rollback, restart and running definitions |

## First experiment 01

Use a disposable lake. Give each pipeline a separate name, checkpoint and
output. Use one shared folder with a single seed row, a ten-second trigger
and no dashboard client. Record startup separately. Wait for all first
commits and two unchanged checks before starting the idle timer.

1. Ramp through 10, 100, 1,000, 10,000 and 100,000 real pipelines. Count
   registrations and completed checks. A single source called 100,000
   times is a useful control, but cannot establish scheduler capacity.
2. Observe at least 30 idle intervals. Record process CPU seconds divided
   by wall seconds, CPU per check, GC, RSS, timer lateness, directory reads
   and writes. Assert no data commits while idle.
3. Atomically place one file holding one new ID. Time from publication to
   p50, p95, p99 and last durable destination. Count failures and unfinished
   work in the denominator. Restart, check both IDs at each destination
   and verify that another idle tick leaves each version unchanged.
4. Repeat with independent folders as a control. Compare the number of
   directory reads with the number of distinct locations. If listing
   dominates, test sharing one listing per compatible source per cycle.
   Keep offsets, permissions, filtering and commit state independent.
   If startup or memory fails first, investigate that limit first.

[Idle polling](../../bench/cmd/idlepoll/main.go) measures one source.
[Backdated input](../../bench/cmd/backdated/main.go) isolates late files.
Extend these with a service harness for 01 and 02. Keep the generator and
verification outside timed intervals and record their own resource use.

## Repeatable loop

- Build a small deterministic case first. Prove it detects a missing row,
  skipped update or stale read. Run correctness tests with the race detector.
- Pilot each scale on isolated resources. Set explicit disk, RSS, runtime
  and request-cost limits before launch. Stop safely at the first limit.
  Keep failures, timeouts, saturation and unsupported workloads in the report.
- Measure a pinned baseline with release binaries. Save the command, seed,
  revisions, host, storage, core count, memory settings and cache conditions.
  Profile separately to identify the limiting work. Change one thing.
- Alternate baseline and candidate at least five times each under matching
  conditions. Record per-run latency percentiles and report medians and
  ranges across trials. Mark a one-off soak as exploratory. Treat overlapping
  ranges as inconclusive unless stronger analysis supports the difference.
- Recheck outputs, recovery, resource limits and tail latency before keeping
  a fix. Report regressions and the remaining limiter. Add a small regression
  test and link the raw results. Use [the suite](../../bench/ab.py) for
  collateral effects and [isolated steps](../../bench/targets.py) for attribution.
- At each release review, revisit the first failing scale, rerun cases
  affected by recent changes and rotate in one unmeasured workload.
  Revisit immediately after a related production incident.

| Case and scale | Baseline and candidate | Median and range | Work and errors | Limiter | Verdict and evidence |
|---|---|---|---|---|---|
| [01](../../bench/results/2026-12-18-01/REPORT.md), shared folder, 10 to 10,000 | `62856c8`, one exploratory run per size, no candidate | 1,000 passes with 0.87 idle cores and 18.0s p99. 10,000 fails | 10,000: thread limit crash, failed first updates, lost lease | Event log read for each pipeline every second. No limit on concurrent updates | Exploratory. Raw data in `results.jsonl` and `diag-*.jsonl` |
| 01 after fixes `7ff1161`, `694bfbf`, `2a8f7a7`, `c41af8a`, 3,000 and 10,000 | One run per size, limits of 64 checks and 64 updates | 3,000 passes with 0.29 idle cores. 10,000 idle at 0.53 cores | 10,000: 5,884 of 10,000 did not commit the new file in 100 s | File system work of each update, about one at a time | Exploratory. See the report |
