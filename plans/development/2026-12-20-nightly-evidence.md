# Evidence on a timer, 2026-12-20

Row E5 of the [MVP milestone](2026-12-20-mvp-milestone.md). Branch
`feat/nightly-evidence`. It follows the [platform tests](2026-12-19-platform-tests.md),
which wrote `test-linux.sh` and `test-services.sh` but left nothing to run
them on a timer.

"Done when": a script and a launchd or systemd unit run the Linux suite and
the service tests nightly and keep dated logs; the flaky
`TestLargeEpochHoldsOnlyAPiece` is fixed; the browser walkthrough runs in
the local checks when a browser is present.

No ADR: nothing here is a format, a config key or an API that 1.0 freezes.

## 1. The nightly run

`scripts/nightly.sh`:

- fetches, and checks out `origin/main` in a git worktree of its own under
  the log folder, so that work in progress in the clone is not tested
  (`STREAM_NIGHTLY_REF=.` tests the files as they are). The worktree is not
  in the system temp folder because podman on macOS shares only the home
  folder with its machine;
- runs `test-linux.sh`, then `test-services.sh` (`STREAM_NIGHTLY_STEPS`
  chooses);
- writes one log per run, `<time>-<commit>-pass.log` or `-fail.log`, in
  `~/Library/Caches/stream/nightly` on macOS and `~/.cache/stream/nightly`
  on Linux (`STREAM_NIGHTLY_DIR`, or `$XDG_CACHE_HOME`);
- keeps every failed log, and deletes passed logs after 30 days
  (`STREAM_NIGHTLY_KEEP_DAYS`);
- prints one summary line and adds it to `history.txt`;
- holds a lock (a folder with its process id) so that two runs do not
  overlap; a lock whose process is gone is taken over;
- starts podman's machine on macOS when podman cannot reach it.

Exit status 0 is a pass, 1 a failed step, 2 a run that could not start, 3
another run in progress.

The units, which nothing installs (the owner chooses the machine):

| File | What |
| --- | --- |
| `deploy/launchd/io.uhstray.stream.nightly.plist` | A macOS user agent at 03:00, with a `PATH` that finds Homebrew's `go` and `podman` |
| `deploy/systemd/stream-nightly.service` | A Linux user service, one shot, three hours at most |
| `deploy/systemd/stream-nightly.timer` | 03:00 with up to 15 minutes of random delay, and at the next boot if the machine was off |

README.md, "Run the tests every night", has the install steps. `plutil
-lint` passes on the plist, and `systemd-analyze verify` passes on the two
units (in an Ubuntu 22.04 container).

Checked by hand:

| Case | Result |
| --- | --- |
| Both steps fail at once (`CONTAINER_ENGINE=false`) | `FAIL (linux FAIL 0m00s, services FAIL 0m00s)`, exit 1, the log kept as `-fail.log`, the worktree removed |
| An old passed log, an old failed log, a new passed log | The old passed log is deleted; the other two stay |
| A lock whose process is gone | Taken over |
| A lock whose process runs | Exit 3, `run <pid> is still going` |
| No known step | Exit 2 |
| The real run, below | |

### The run by hand

On the owner's Mac (arm64; the Linux suite in the podman machine, 5 CPUs
and 6 GiB), started by hand at 17:06 while other streams ran their
suites (load average 18 to 57):

```text
stream nightly 2026-12-20T170613 3afb572: PASS (linux pass 29m47s, services pass 0m45s) ~/Library/Caches/stream/nightly/2026-12-20T170613-3afb572-pass.log
```

`3afb572` was `origin/main` then. Every package passed on Linux; the
engine package took 1,393 s there. The service tests passed on MinIO,
Azurite and Redpanda, with the one known skip (the ADLS listing needs a
real Data Lake account). The containers and the worktree were removed.

## 2. `TestLargeEpochHoldsOnlyAPiece`

The test reads a file of 2 MB and one of 34 MB in pieces of 256 KiB, and
fails if the peak live heap grows by more than a quarter of what the file
grew by (about 8 MB). Alone it measured about 2 MB for both files. In
whole-package runs while several suites ran on the machine it failed five
times in the logs of other streams, with the large file at 11 to 23 MB.

Two things counted memory that the epoch does not hold:

1. **Garbage counted as live.** The old sampler ran a collection every
   2 ms beside the work. A collection counts what is allocated while it
   marks as live, even if it is garbage at once. On a busy machine marking
   takes longer, so more is counted. Run alone in a child process, under a
   load average of 40 to 57 (two other engine suites and other streams),
   the old sampler still failed once in 20 runs, at 10.4 MB.
2. **Other tests.** In a whole-package run, live heap also counts what
   earlier tests leave running.

The fix:

- The test samples only at the engine's hook points (`withHook`): after
  each piece, after exec, after the tables, the state and the commit. There
  the epoch waits for the hook, with its piece, its staged output and its
  operator state still held, and nothing else of the pipeline runs, so the
  collection measures what is held and not what is in flight.
- The test runs itself again in a child process of the same test binary
  (`runAlone`), so the heap is its own. The parent shows the child's output
  and fails if the child fails or does not run the test.

Proof:

| Run | Large file's peak above the small one's | Result |
| --- | --- | --- |
| Alone, `-race` | about 0.4 MB | pass |
| 20 runs in a row under a load average of 25 to 48 | 1.9 to 2.1 MB peaks, all within 0.6 MB of the small file's | 20 of 20 pass |
| The file read whole (`splits` in `source/files/chunk.go` made to return false) | 53 MB | fail |
| The epoch keeps every piece (each piece added to a package slice in `readAll`) | 32 MB | fail |

## 3. Browser checks in `make check`

The editor walkthroughs (`TestServeEditorBrowser`,
`TestServeEditorNewPipelinesBrowser`) skipped unless `STREAM_CHROMIUM` was
set, and no script set it. `check.sh` has a new step, "browser checks". It
takes `STREAM_CHROMIUM`, else the newest Playwright headless shell or
Chromium in the Playwright cache (`~/Library/Caches/ms-playwright` or
`~/.cache/ms-playwright`, or `PLAYWRIGHT_BROWSERS_PATH`), else
`chrome-headless-shell`, `chromium` or `chromium-browser` on `PATH`. It
runs the dashboard test pages and the tests named `*Browser` in `e2e` and
`internal/tools/uipages`. Without a browser, or without `node` for the
walkthroughs, the step prints `SKIPPED` and the last line says so too:
`All checks passed. The browser checks were SKIPPED: no headless Chromium.`
A `STREAM_CHROMIUM` that is not a program fails the step.

When the walkthroughs ran for the first time in weeks, both failed: they
looked for `#/update/` and `#/table/` links, which the nested routes
replaced, and for the old "both write" refusal text. They now follow
`#/pipelines/<p>/updates/` and `#/pipelines/<p>/tables/` and the message
"table names must be unique across pipelines". Both pass with Playwright's
`chrome-headless-shell` 1260.

## 4. The dashboard test pages

`internal/tools/uipages` replaces the Node runner that agents kept in
`/tmp`. It serves `server/internal/ui` on a random loopback port, opens
each page in a new headless browser with its own profile (no page sees
what another stored), waits up to a minute for `#result` to leave
"Checking", and prints `PASS <page>` or `FAIL <page>: <result>` and what
the page threw or logged as an error. It uses the DevTools client already
in `internal/tools/cdp`, so it needs the standard library only.

```sh
go run ./internal/tools/uipages               # every page
go run ./internal/tools/uipages deploy canvas # some pages
```

Six pages wrote `Passed` or a bare error message. They now write `PASS` or
`FAIL <why>` as the other 22 do, and the runner takes only `PASS` or
`PASS <details>` as a pass. All 28 pages pass. Its own test runs four pages
in `testdata` (a pass, a failure that throws, a result that only starts
with PASS, and a page that never answers) and checks each line of the
report.

## Left open

- The owner chooses the machine for the nightly run and installs a unit.
  A Linux machine is the better evidence: it runs the suite natively, with
  no podman machine in between.
- No Windows run (owner decision 5 of the milestone).
- The nightly run tests `origin/main`; it does not post its result
  anywhere. A failed run is found in `history.txt` or the journal.
