# plans/development

Implementation plans, one dated Markdown file each: `YYYY-MM-DD-<slug>.md`.
There is no work tracker for this repo yet, so status lives in the MVP
milestone plan, the roadmap and the PRs.

Start with [2026-12-20-mvp-milestone.md](2026-12-20-mvp-milestone.md):
the current goal, what is done, the work left and the owner's decisions.
Then read [2026-12-20-release-candidate.md](2026-12-20-release-candidate.md)
for the latest replay and benchmark evidence. The
[2026-12-15 handoff](2026-12-15-handoff.md) is superseded.

The current roadmap, tying every plan together: [2026-12-14-roadmap.md](2026-12-14-roadmap.md).

## December 21

- [Top N per key and subquery filters](2026-12-21-sql-topn.md)
- [Nested SQL after E3](2026-12-21-nested-functions.md)
- [Delta copy checkpoints and clean-up](2026-12-21-delta-checkpoints.md)
- [A watermark bounds the events of a merge table](2026-12-21-merge-delete-bound.md)
- [Kafka options in the editor](2026-12-21-editor-kafka.md)
- [The lease of a killed process on macOS](2026-12-21-lease-flake.md)
- [Table history during clean-up and editor deployment](2026-12-21-server-flakes.md)
- [Nested columns in the Delta copy](2026-12-21-delta-copy-nested.md)
- [stream's Delta reader starts from the latest checkpoint](2026-12-21-delta-reader-checkpoint.md)
- [Nested columns in stream's Delta reader](2026-12-21-delta-reader-nested.md)
- [Delta copies on object storage](2026-12-21-delta-object-storage.md)
- [Compacted and transactional Kafka topics](2026-12-21-kafka-topics.md)
- [Sliding windows and tied ranks](2026-12-21-sql-windows.md)
- [Neighbouring rows and scalar subqueries](2026-12-21-sql-lag-scalar.md)
- [A watermark bounds every AUTO CDC table](2026-12-21-cdc-watermarks.md)
- [Sequence watermarks in the typed API, and with a state TTL](2026-12-21-cdc-watermark-typed.md)
- [Waiting to resume a failed backfill](2026-12-21-backfill-flake.md)

## December 20

- [The MVP milestone: a single-machine 1.0 release candidate](2026-12-20-mvp-milestone.md)
- [Release-candidate evidence, the docs check and the draft 1.0 promise](2026-12-20-release-candidate.md)
- [Run-as identities, and no secret on disk](2026-12-20-run-as.md)
- [The SQL people port first](2026-12-20-sql-port.md)
- [The Delta copy: other tools read every table](2026-12-20-delta-copy.md)

## December 19

- [Editor: open the SQL people write](2026-12-19-editor-sql-coverage.md)
- [Dashboard information architecture: an overview of jobs, and clear levels](2026-12-19-dashboard-information-architecture.md)
- [Platform tests: Linux, real services, and a clean stop on SIGTERM](2026-12-19-platform-tests.md)

## December 18

- [25 extreme workloads for long-running deployments](2026-12-18-extreme-benchmarks.md)
- [Output choices and recovery requirements](2026-12-18-outputs.md)
- [Pipeline settings, parameters, per-run overrides and compute pools](2026-12-18-pipeline-settings.md)
  and its [review and roadmap](2026-12-18-pipeline-settings-roadmap.md)
- [Features to take from trending and peer projects](2026-12-18-peer-features.md)

## December 17 reviews and experiments

- [Roadmap and release risks](2026-12-17-direction-review.md)
- [Databricks SDP comparison](2026-12-17-sdp-comparison.md)
- [Editor audit](2026-12-17-editor-review.md) and [browser timings](2026-12-17-dashboard-performance.md)
- [Swarm membership and failure simulation](2026-12-17-swarm.md)
