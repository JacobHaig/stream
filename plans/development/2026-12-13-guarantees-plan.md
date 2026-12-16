# Plan: declared guarantees (issues #1–#8)

Status: in progress, started 2026-12-13. This turns the open GitHub issues
into tracks that run in parallel, says who owns what where they overlap, and
says what each track must prove before it lands. Each issue is the spec; read
it with `gh issue view <n>`. Where this plan and an issue disagree on scope,
the issue wins on *what*, and this plan wins on *who owns it*.

## The issues

| # | Issue | Track | ADR |
|---|---|---|---|
| 1 | Checks run locally; GitHub Actions only builds once a day | done (see below) | — |
| 2 | Move the repo to the uhstray-io org | **not started: waits for Joe's OK** | — |
| 3 | Data contracts: declared input and output schemas | C | ADR-0019 |
| 4 | Lineage as a derived artifact | L | ADR-0017 |
| 5 | Data quality gates: declared pass/fail boundaries | G | ADR-0018 |
| 6 | Cost budgets per pipeline | B | ADR-0020 |
| 7 | Freshness declarations with bounds and alerts | F | ADR-0021 |
| 8 | Bounded-memory ingestion: fast path, chunked fallback | I | ADR-0022, superseded by ADR-0025 |

ADR numbers are reserved up front so parallel tracks cannot take the same
one (ADR-0016 is the table-format draft). Every ADR is written as
**Proposed** and only becomes Accepted when the owner ratifies it.

## Who owns what where issues overlap

Several issues describe the same machinery from different sides. One track
owns each piece; the others use it.

- **Pre-commit audit and the quarantine table — track G (#5).** The
  stage → audit → commit step, run after compute and before
  `commits/<epoch>.json`, and a quarantine table per gated table committed
  atomically with the epoch. Track C's runtime output check and its
  `quarantine` failure mode plug into this hook; they do not build a second
  one. Track I's permissive mode reports skipped input through the same
  quarantine shape.
- **Freshness — track F (#7 and #3 §8).** The freshness declaration, the
  wall-clock checker, warn/breach/recovery, *and* the eager and deferred
  modes from #3 §8 (keeping a table current with its upstream without
  user-set triggers). A contract's "service level" layer refers to the
  freshness declaration; track C does not define its own.
- **Schema and structure — track C (#3).** Declared columns, types,
  nullability and keys; the compatibility checker (reusing the existing
  widening vs. breaking classification); contract versions in the catalog.
  Track I's schema policy (evolve, grow once, locked) is enforced through the
  same classification, and a declared contract overrides it for declared
  columns.
- **The lineage graph — track L (#4).** Plan-level and column-level edges
  and the per-epoch runtime record. Track C stores contract versions beside
  the lineage snapshots in `_catalog/`, and tracks F and G name upstream
  causes using the lineage graph once it lands (until then they walk the
  plan directly).
- **Per-epoch usage records — track B (#6).** Budget dimensions are written
  to the event log by B; F and G add their own event kinds and do not touch
  B's.
- **SQL grammar.** C, G and F all add clauses to table definitions. Each
  track adds its own clauses in `internal/sql`; whoever lands second merges.
  Keep each clause in its own parse function so merges stay mechanical.

## What is not built now

- **#2, the transfer.** Its own text says not to start until Joe confirms.
  The one after-transfer item that can be checked today already holds:
  `go.mod` and every import use `github.com/uhstray-io/stream`.
- **#8's cluster items** (§3 node selection, §6 coordinated chunked reads
  across nodes, and the multi-node fuzz case). There is no cluster yet; they
  depend on distributed phases 1–3 (`plans/development/` distributed plan).
  Track I builds the single-node parts and leaves the per-node memory bound
  shaped so a scheduler can use it later.
- Optional checklist items are built only where they fall out of a required
  one; each track lists what it skipped.

## Rules every track follows

- The engine's existing promises come first: exactly-once, crash safety, ACID
  commits, output independent of core count. Before 1.0 there is no
  compatibility promise (ADR-0023): change an API or format outright rather
  than adding beside it.
  A pipeline that declares none of the new features behaves exactly as today,
  and a test proves it.
- No third-party modules (ADR-0002/0015). That rules out a YAML library:
  any ODCS or YAML support is a stdlib-only subset or is skipped.
- Every runtime check runs at an epoch boundary and before the commit; a
  failed check never advances the commit log, offsets or checkpoints.
- Crash cases: any new write before the commit gets a case in
  `engine/acid_test.go` (`crashfs`).
- `scripts/check.sh` passes before every push (the pre-push hook runs it).
- No AI attribution in commits; Conventional Commits; plain-English docs; no
  1–2 letter names except loop indexes.

## How the tracks run

Six agents, one per track, each on its own branch cut from `origin/main` and
its own worktree. Each merges `origin/main` when it starts and again before it
reports. The orchestrator lands each branch with `scripts/land.sh` as it
reports, and the next merge picks it up. Open questions in an issue are
answered with the safest default, recorded in the track's ADR as proposed,
and listed for the owner.

| Track | Branch | Dashboard port |
|---|---|---|
| L lineage | `feat/lineage` | 8098 |
| G quality gates | `feat/quality-gates` | 8099 |
| C contracts | `feat/contracts` | 8100 |
| B budgets | `feat/budgets` | 8101 |
| F freshness | `feat/freshness` | 8102 |
| I ingestion | `feat/bounded-ingestion` | 8103 |

## #1, done

`scripts/check.sh` is the one gate (gofmt, vet, short names, contrast,
build with no C code, no third-party modules, race tests). `make check`
runs it, `.githooks/pre-push` runs it on each pushed commit (`make hooks`
turns the hooks on), and `scripts/land.sh` runs it before moving main. The
workflow only runs `go build ./...` daily or by hand. One cost: Linux tests
no longer run anywhere automatically; the owner's machine is Windows.
