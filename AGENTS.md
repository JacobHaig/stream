# AGENTS.md

Canonical operating instructions for AI agents (Claude Code, Codex, Gemini,
OpenCode, …) in this repo. `CLAUDE.md` is a pointer here; keep this file the
single source of truth.

## What this is

`stream` is a Go framework for declarative streaming data pipelines in the style
of Databricks Lakeflow: streaming tables, materialized views, AUTO CDC (SCD1 and
SCD2), expectations, joins and aggregates, and an engine that runs many
pipelines at once. Every dataset is a stream of Z-set changes (rows with integer
weights), and the engine runs in micro-batch epochs with exactly-once output.

## Start here

To continue this project, read
[plans/development/2026-12-20-mvp-milestone.md](plans/development/2026-12-20-mvp-milestone.md)
first. It holds the current goal (a single-machine 1.0 release candidate),
what is done, the work left and the decisions only the owner can make. The
[release-candidate results](plans/development/2026-12-20-release-candidate.md)
hold the latest replay and benchmark evidence and the draft compatibility
promise (ADR-0046). The
[2026-12-08 handoff](plans/development/2026-12-08-project-state-and-handoff.md)
has the artifacts, how to measure, the invariants a change must keep and how
the owner works; "the handoff" below means that one. The 2026-12-15 handoff
is superseded. Then read the
[roadmap](plans/development/2026-12-14-roadmap.md), docs/ARCHITECTURE.md and `plans/architecture/DECISIONS.md`.

## Stack & layout

- Stack: Go 1.27, standard library in the core (see rule 1). Module `github.com/uhstray-io/stream`.
- Packages (see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)): the root package `stream`
  (primary struct-free API), `row/`, `plan/`, `internal/sql/...`, `zset/`, `typed/`,
  `typed/typedtest/`, `internal/dataflow/`, `storage/`, `storage/s3/`,
  `format/`, `source/files/`, `source/manual/`, `source/kafka/`, `source/delta/`,
  `storage/adls/`, `budget/`, `freshness/`, `notify/`, `e2e/` (end-to-end
  tests), `internal/partitionexec/` (local execution experiment),
  `internal/swarm/` (local simulation), `table/`, `engine/`, `inspect/`, `lineage/`, `sqlproject/`,
  `examples/` (standalone
  programs, one per folder), `internal/scenario/` (test scenarios). The service
  (`stream serve`) is built from:
  - `observe/`: the run model the dashboard shows, recorded from engine
    events, with update history (`internal/metrics/`: our own metrics library
    and the Prometheus text format);
  - `schedule/`: the long-lived service: triggers, source checks, upstream
    wake-ups, and control (pause, resume, run now, full refresh, cancel);
  - `server/`: the HTTP API, SSE, `/metrics`, health checks and auth
    (`server/internal/ui/`: the embedded dashboard, plain HTML, CSS and JavaScript);
  - `config/`: `stream.yaml`, read by our own strict YAML-subset parser;
  - `internal/sqlproject/`: builds the pipelines of a SQL project, for the
    CLI and `server.FromConfig`;
  - `internal/cli/`: the `stream` commands (`stream --help` lists them);
  - `cmd/stream/`: the `stream` binary, a thin `main` over `internal/cli`.
- Tests: `_test.go` files next to the code. Docs: `plans/`.
- Build and check: `make check`, which runs `scripts/check.sh`: the gofmt
  check, `go vet`, the short-name check, the colour-contrast check, a build
  with no C code, the connector dependency check, and `go test -race ./...`. These
  run on your machine before a push, not on GitHub Actions (issue #1). Turn
  on the pre-push hook that runs them once per clone with `make hooks` (or
  `git config core.hooksPath .githooks`).
- Capture `scripts/check.sh`'s own exit code (`bash scripts/check.sh > /tmp/check.log
  2>&1; echo $?`): piping it through `tail` or `grep` hides a failure.
- Dashboard test pages (`server/internal/ui/tests/*.html`): run them with
  `go run ./internal/tools/uipages` (all) or `go run ./internal/tools/uipages
  deploy canvas` (some). It needs a headless Chromium in `STREAM_CHROMIUM`;
  `check.sh` finds the Playwright one itself and also runs the editor
  walkthroughs (`go test ./e2e -run 'Browser$'`, which need `node`). A page
  writes `PASS` or `FAIL <why>` into its `#result`.
- Benchmarks: `go run ./bench/cmd/report` (1M rows; `-size small` for a quick
  run). Compare two commits with `bench/ab.py` (see the handoff, §6).

## Ground rules

These come from the foundation plan (§2) and apply to every change.

1. **No third-party module without an explicit reason.** The standard
   library is the default. A
   module may be added only when it is fundamental to a feature (a format, a
   wire protocol, a cloud client, a state store), it is used at the edge and
   never by the core (`zset`, `row`, `plan`, the dataflow, the engine), and
   the owner signs off after seeing every module it brings in (`go mod
   graph`). There is no fixed limit, but large frameworks are not wanted.
   **No C, ever:** nothing in the tree may need cgo or a C compiler;
   `CGO_ENABLED=0 go build ./...` must keep working. Record each module
   below with its reason and its full dependency list. Raise it before
   adding it. (ADR-0015, which replaced ADR-0014 and ADR-0002.)

   On 2026-12-17 the owner approved `github.com/twmb/franz-go` for the Kafka
   protocol and `github.com/parquet-go/parquet-go` for reading Delta data
   files at the connector boundary only. The [full module graph](plans/development/2026-12-17-source-modules.txt)
   includes their transitive and test dependencies. Run `bash scripts/check-modules.sh`
   to check the approved graph and the boundary.
2. **Use Go 1.27 features where they help.** Generic methods for the fluent
   API, `iter.Seq` / `iter.Seq2` for row iteration, `encoding/json` (v2-backed),
   `hash/maphash`.
3. **The generic-method rule.** A method on `Stream[T]` may return `Stream[U]`
   for a *new* type parameter `U`, or `Stream[T]` itself. It must **not** return
   a stream whose element type wraps the receiver's `T`, such as
   `Stream[Pair[T, U]]` or `Stream[Windowed[T]]`. Why: instantiating
   `Stream[T]` would then require `Stream[Pair[T, U]]`, which requires
   `Stream[Pair[Pair[T, U], V]]`, and so on without end. The compiler rejects
   this as an *instantiation cycle*. Those operators are **package functions**
   (`stream.Join(a, b, ...)`). Methods on `*Pipeline` (which is not generic) may
   return any `Stream[X]`. (ADR-0005.)
4. **Generic at the edges, erased inside.** Users see typed `Stream[T]`. The
   runtime is a non-generic graph of nodes (`internal/dataflow`), because Go
   interfaces cannot have generic methods. Each typed operator is a generic
   struct that implements the erased `Node` interface. Values cross the
   interface as whole batches (`zset.Batch[T]` boxed in `any`), so a type
   assertion costs once per batch, never once per row.
5. **Correctness is tested against a reference.** Every incremental operator has
   a property test: feed random deltas (with retractions) over several epochs,
   integrate the outputs, and compare with a from-scratch evaluation of the same
   query over the integrated input.
6. **Always use the race detector.** Run tests with `go test -race`.
7. **Package ownership.** During parallel work an agent edits only the packages
   it owns (plan §8). It runs `go test` only on its own packages, because other
   packages may be half-written. `go.mod` is owned by the orchestrator.
8. **Workers commit only on their own short-lived branch**, cut from the
   current `origin/main`. The orchestrator checks each branch (`make check`),
   rebases it onto `main`, fast-forwards `main`, and deletes the branch.
   `main` stays green; no force-push to it; no branch is left dangling.
9. **Exactly-once and durability come first.** Every new write is ordered
   or deferred in the epoch's sync group (ADR-0011); crash tests must pass.
   A speedup that weakens either is not accepted.
10. **Output must not depend on the number of cores.** Parallel parts take
    results in input order (ADR-0012). User functions (`stream.Func`) must be
    pure and safe to call from several goroutines.
11. **Nothing is frozen before 1.0 (ADR-0023).** Break public APIs, SQL,
    config keys, encodings and checkpoint formats whenever the cleaner design
    needs it. Migrate every caller in the same change and delete the old
    path; add no shims, duplicate methods or "keep the bytes identical"
    tricks. A binary that meets data it cannot read refuses it with a clear
    error asking for a full refresh, never misreads it, so keep version
    numbers on formats. ADR-0046 (Proposed) drafts the promise that
    replaces this rule at 1.0. Until the owner accepts it, this rule holds.
12. **Measure before you claim.** A performance claim needs alternating runs
    (5 or more per side), medians with ranges, and the limiting cost named.
    `bench/ab.py` does this.
13. **Port 8080 belongs to the owner.** Never bind it. Use 8081 or another
    free port, and check first.
14. **A name says what the thing is.** No name of one or two characters:
    not a `:=` or `var` local, not a parameter or a named result, not a
    method receiver, not a range key or value, not a package-level var or
    const, not a struct field. Why: a short name sends the reader back up
    the file to find out what it holds, and it gets worse the further the
    name travels. `for _, t := range tables` costs a look-up on every line
    that then uses `t`; `for _, table := range tables` costs none. Three
    characters is enough for a real word (`row`, `key`, `ctx`, `sum`), so
    two is where the line is.

    The only short names allowed are `_`, the counter of a three-clause
    `for` loop, the key of a `range` when it really is an index (a map key
    is data, so it needs a name), `ok` in the comma-ok idiom, and
    `t *testing.T` / `b *testing.B` / `f *testing.F` in test files. A range
    *value* is never one of them. Type parameters are not names for values
    and are left alone.

    `make names-check` enforces this and runs in `make check`. It is a
    ratchet: `internal/tools/shortnames/baseline.txt` records what each
    package still owes, a package may never go above its line, and a
    package with no line must be at zero. `examples/` is at zero and stays
    there. `make names` lists the names behind the counts;
    `make names-baseline` records progress and refuses to record a rise.
    See `internal/tools/shortnames/README.md`.

## Development lifecycle

worktrees (recommended, toggleable) →
branches (`feat/ fix/ docs/ chore/ refactor/` for human-reviewed work;
`<agent>/<task-id>` for orchestrator tasks — only `<agent>/*` is ever
janitored) → one PR per deliverable (stacking sanctioned: base on the
parent, declare it, parents merge first) → human-authorized merge.

Plans are dated Markdown files in `plans/development/`. There is no Plane
project for this repo yet.

The repo is on GitHub at `github.com/JacobHaig/stream`, under the owner's
personal account since 2026-12-08. It is public and has no licence file
yet (MVP owner decision 1). The Go module path is still
`github.com/uhstray-io/stream`; do not change it without asking the owner
(handoff §8).

## Review pipeline

- Non-trivial change → branch → PR. CodeRabbit reviews are wired up
  (`.coderabbit.yaml`); every check runs locally before
  the push (`scripts/check.sh`, through the pre-push hook). Nothing runs on
  GitHub Actions: the owner has switched CI off until further notice, so do
  not add, change or trigger a workflow.
- Cross-review by a different-vendor agent before requesting human review.
- Required reviews on `main`: branch protection is not set up yet on the
  GitHub repo.

## Repo Memory

This block is self-contained on purpose: it has to work in this repo without
reaching for a file that lives in some other repo.

- **Structure store** (codebase-memory-mcp) — what the code **is**. Indexed,
  with a committed artifact at `.codebase-memory/graph.db.zst`. Ask it what calls
  what, what breaks if this changes, where something is defined. Never ask it
  *why*.
- **Experience store** (Hindsight) — **why**, what was rejected and why it
  lost, failures with their root cause, outcomes. Bank id: `stream-5080495f`.
  The id is derived from the planned origin remote `github.com/uhstray-io/stream`
  (not the local path), so every clone resolves to the same bank once the
  remote exists. The bank is in `verbatim` mode — what you send is stored
  unchanged, so keeping code structure out of it is the writer's job, not the
  store's.
- **`plans/architecture/`** (written via the `repo-memory` skill) — ratified
  architecture decisions. The deliberation behind them — what was feared, tried
  first, abandoned, and why the rejected option lost — belongs in the bank. Do
  **not** use the graph tool's own ADR store — it writes into the disposable
  index and any code change deletes it — and keep no second ADR directory.
- **`.claude/memory/`** — retired from routing. Not the write target for new
  knowledge. `.claude/memory/wip/` holds the per-branch commit journal written
  by the post-commit hook; it is a staging buffer, consolidated into one bank
  memory when the PR is opened, then deleted.

A user-scope routing policy, where the operator has one, **takes precedence**
over this section. This block is the repo-level default so the repo works
without one.

### Reading across the two stores — translate, don't substitute

The graph names things with identifiers; memories name things with domain
concepts, because the write rules strip identifiers out. So: query the graph →
**say what that IS, in domain terms** → recall with those terms. Querying
memories with identifiers retrieves almost nothing — measured against a freshly
seeded bank, an identifier query scored the target memory at **0.00043** against
**1.10** for the same memory in domain language, a factor of ~2,500. Example:
the graph shows a function that merges equal rows in a batch; recall with
"consolidation of Z-set changes", not with the function name. Either order is
legal; concepts survive refactors that rename functions, which is what makes
them the better join key.

Activate the repo's git hooks once per clone: `git config core.hooksPath .githooks`.

## Conventions

- Conventional Commits; concise subjects. No AI attribution in commits/PRs.
- Plans live in `plans/`: dated plans in `plans/development/`, ratified
  decisions in `plans/architecture/`.
- Write docs and comments in plain, simple English.
