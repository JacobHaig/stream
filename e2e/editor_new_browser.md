# Creating a pipeline in the Editor

Run the walkthrough with Node on PATH and STREAM_CHROMIUM set to a Chromium executable. `make check` runs it when it finds a headless Chromium (see scripts/check.sh).

```sh
GOMAXPROCS=2 GOMEMLIMIT=768MiB GOFLAGS=-p=1 \
  go test -race -p 1 ./e2e -run '^TestServeEditorNewPipelinesBrowser$' -count=1 -v
```

The test starts its own service on a loopback port assigned by the OS.
It uses a fresh browser profile and copies two example files to a temporary
project. The project uses folder discovery and manual triggers.

| Pipeline | Input | First filter | Replacement |
| --- | --- | --- | --- |
| sales | Six orders from [sql-medallion](../examples/sql-medallion/landing/orders/1.jsonl) | `amount >= 50` keeps orders 101, 102 and 104, including a missing customer | `amount > 80` keeps only 101 |
| traffic | Four [page views](../cmd/stream/testdata/data/page_views_day1.json) | `page = '/cart'` keeps users 1 and 2 | `page = '/home'` keeps user 1 and one anonymous visit |

The browser opens Editor, names a pipeline, browses local folders, connects
a filter and a materialized view, and tries to save a filter on a missing
column. After correcting the filter it previews the source and output, saves
SQL, reviews changes and clicks Deploy. It follows the update link to the
table and opens Data preview. It then reopens the pipeline, changes the
filter and checks the replacement. Expected rows come from applying the
predicates independently to the input files. Comparing all cells catches a
wrong replacement even when the row count stays the same.

## What happened on 4f2f412

That service needed one SQL pipeline at startup. With a seed pipeline,
both new drafts saved and the review showed a new table. Clicking Deploy
for sales showed “Deployment blocked. No full refresh was requested. deploy
requires a running SQL pipeline with one file named sales/sales.sql”.
The path was correct and the file existed. The message did not say that
the service only discovered pipelines at startup. Restarting the private
service and reopening each draft worked. Both pipelines completed update
1 and their edits completed update 2. All previews matched the committed rows.

The missing-column badge listed the available columns and focused the
filter when clicked. The save status only said “Fix the problems before
saving.” A first-time user had to find the badge to learn which field to fix.

## Live deployment on bde52fc

On December 18, 2026 the race-enabled walkthrough passed three consecutive
runs in headless Chromium at 1600 × 1000 with `-count=3 -failfast`. Each run
started without SQL files. In the same service, both pipelines completed
update 1 as new tables and update 2 as recomputations. The automatic samples,
Show rows and committed table previews all matched the expected rows above.
The saved SQL changed only at the edited filter.

Save now names the invalid column and the available alternatives. For sales
it said “Could not save. column missing_amount does not exist (columns:
order_id, customer_id, amount)”. No SQL file appeared for either invalid draft.

On the first attempt the traffic review stayed open after the automated
Deploy click. The service logged no traffic update. The driver now waits
for a browser frame and checks that the target is under the pointer before
clicking. It never retries a deployment. The missed click did not recur in
the three runs. Its exact cause is unknown.

## Column transformations

The walkthrough also enters two manual rows, cleans the city names, fills a
missing amount, converts date text, extracts the year, renames the amount
and drops the spare columns. It searches for **Double value** and checks
that the preset uses price. It checks the automatic sample, Step SQL and
the committed table after deployment. The integrated Chromium run produced
Berlin at 198 and Oslo at 240, with years 2024 and 2025 respectively.
