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

## Stack & layout

- Stack: Go 1.27, standard library only. Module `github.com/uhstray-io/stream`.
- Packages (see [ARCHITECTURE.md](ARCHITECTURE.md)): the root package `stream`
  (primary struct-free API), `row/`, `plan/`, `sql/...`, `zset/`, `typed/`,
  `typed/typedtest/`, `internal/dataflow/`, `storage/`, `storage/s3/`,
  `format/`, `source/files/`, `table/`, `engine/`, `examples/`. The service
  (`stream serve`) is built from:
  - `observe/`: the run model the dashboard shows, recorded from engine
    events, with update history (`observe/metrics/`: our own metrics library
    and the Prometheus text format);
  - `schedule/`: the long-lived service: triggers, source checks, upstream
    wake-ups, and control (pause, resume, run now, full refresh, cancel);
  - `server/`: the HTTP API, SSE, `/metrics`, health checks and auth
    (`server/ui/`: the embedded dashboard, plain HTML, CSS and JavaScript);
  - `config/`: `stream.yaml`, read by our own strict YAML-subset parser;
  - `internal/sqlproject/`: builds the pipelines of a SQL project, for the
    CLI and `server.FromConfig`;
  - `internal/cli/`: the `stream` commands (`run`, `validate`, `show`,
    `serve`);
  - `cmd/stream/`: the `stream` binary, a thin `main` over `internal/cli`.
- Tests: `_test.go` files next to the code. Docs: `plans/`.
- Build and check: `make check` (gofmt check, `go vet`, `go test -race ./...`).

## Ground rules

These come from the foundation plan (§2) and apply to every change.

1. **No third-party modules.** `go.mod` has no `require` block. We write the S3
   client, the formats, the state store and the table format ourselves. Test
   helpers are stdlib too: `testing`, `net/http/httptest`, `testing/synctest`,
   `math/rand/v2`. If you think a dependency is needed, stop and raise it; do
   not add it. (ADR-0002.)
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
8. **No commits by worker agents.** The orchestrator commits.

## Development lifecycle

worktrees (recommended, toggleable) →
branches (`feat/ fix/ docs/ chore/ refactor/` for human-reviewed work;
`<agent>/<task-id>` for orchestrator tasks — only `<agent>/*` is ever
janitored) → one PR per deliverable (stacking sanctioned: base on the
parent, declare it, parents merge first) → human-authorized merge.

Plans are dated Markdown files in `plans/development/`. There is no Plane
project for this repo yet.

## Review pipeline

- Non-trivial change → branch → PR. CodeRabbit reviews are wired up
  (`.coderabbit.yaml`); CI runs gofmt, `go vet` and `go test -race ./...`.
- Cross-review by a different-vendor agent before requesting human review.
- Required reviews on `main` (branch protection to be added once the GitHub
  remote exists).

## Repo Memory

This block is self-contained on purpose: it has to work in this repo without
reaching for a file that lives in some other repo.

- **Structure store** (codebase-memory-mcp) — what the code **is**. Indexed,
  with a committed artifact at `.codebase-memory/graph.db.zst` (first index
  pending: the code was still being written at kickstart). Ask it what calls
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
