# Parallel implementation and verification

This graph covers the six initially active [roadmap milestones](2026-12-14-roadmap.md).
Each row has a separate worktree and a high-reasoning worker. The coordinator
checks the evidence and integrates prerequisites before starting dependent
work. A worker report alone does not close a milestone.

| Work item | Worker | Deliverable | Depends on |
| --- | --- | --- | --- |
| deploy-ui | Astra 6.3 | M5 · Deploy and watch | Ready at start |
| replace | Opus 5.5 | M5 · Replace a running definition | Ready at start |
| origins | Astra 6.3 | M2 · Capture input positions | Ready at start |
| recompute | Opus 5.5 | M4 · Bound recompute reads | Ready at start |
| scheduler | Astra 6.3 | M5 · Schedule replacement | replace |
| events | Opus 5.5 | M1 · Bound event history | replace, recompute |
| deployment | Astra 6.3 | M5 · Wire editor deployment | scheduler, deploy-ui |
| held-rows | Opus 5.5 | M2 · Preserve quarantine origins | origins, recompute, replace |
| graph | Astra 6.3 | M5 · Round-trip the pipeline graph | deployment |
| listing | Opus 5.5 | M1/M3 · Resume listings after a key | origins |
| workspace | Astra 6.3 | M5 · Complete canvas and sample preview | graph |
| memory | Opus 5.5 | M4 · Share the engine memory budget | held-rows, events |
| conflicts | Astra 6.3 | M5 · Recover concurrent edits | workspace |
| memory-config | Astra 6.3 | M4 · Configure the shared memory target in YAML and the CLI | memory |
| state | Opus 5.5 | M3/M4 · Reduce state and CDC memory | memory |
| tables | Astra 6.3 | M15 · Simplify table APIs | held-rows, deployment |
| network | Opus 5.5 | M1 · Verify durability on network drives | listing |
| options | Astra 6.3 | M15 · Consolidate file source options | tables, network |
| keys | Opus 5.5 | M3 · Reduce key allocation | state |
| reliability | Astra 6.3 | M1 · Exercise triggers and recovery | scheduler, events |
| commit-log | Opus 5.5 | M3 · Verify commit protocol | keys |
| workflow-qa | Astra 6.3 | M5 · Prove browser deployment | conflicts, reliability, options |
| guarantees | Opus 5.5 | M2 · Verify declared guarantees | options, memory |
| lineage repair | Opus 5.5 | M2 · Exclude refused reads from version reports | guarantees |
| freshness-start | Astra 6.3 | M2 · Check declared freshness before serving | guarantees |
| release-review | Astra 6.3 | M15 · Audit remaining release gates | workflow-qa, guarantees, commit-log |
| measure | Opus 5.5 | M3/M4 · Measure against the targets | release-review |
| crash replay | Opus 5.5 | M1 · Verify pending epochs at the original URLs | commit-log |
| recompute-cost | Opus 5.5 | M3 · Reduce the cost of comparing staged rows | measure |
| cdc-report | Astra 6.3 | M4 · Check heap retained by the benchmark itself | measure |

## Integration and verification

- Check affected packages with the race detector. Review changes in dependency
  order and run the full local checks before each push. Keep experimental
  formats separate until their decisions are accepted.
- Keep the two engine branches separate. Combine replacement and recomputation
  only after exercising both paths together, including crash recovery.
- Give each ordinary worker two Go processors, a 768 MiB soft Go memory
  target and one test package at a time. Use smaller fixtures and measure
  peak resident memory. A soft heap target cannot enforce a process cap.
- Reserve large runs through the coordinator. Measure performance separately
  after other workers finish. Record the baseline, machine, resource limits,
  row counts, alternating trials, medians, ranges and bottleneck.
- Leave ADR ratification, release scope, CI policy and version tags to the
  owner. Record missing platform evidence explicitly.
