### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 61.23 76.27 72.41
- run 1 load average after: 47.58 67.71 69.49
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 1.183s | 845k | 3.05s (2.6×) | 336.6 MiB | 1.11M | 269.2 MiB |  |
| initial load, bronze + silver | 1000000 | 1.665s | 601k | 4.07s (2.4×) | 449.6 MiB | 2.83M | 409.1 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 1.814s | 551k | 4.153s (2.3×) | 541.3 MiB | 2.84M | 418.3 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 2.278s | 439k | 5.887s (2.6×) | 919.7 MiB | 6.18M | 655.6 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 2.558s | 391k | 5.988s (2.3×) | 939.8 MiB | 6.19M | 675.0 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 363ms | 28k | 531ms (1.5×) | 139.0 MiB | 0.18M | 154.6 MiB | median of 5 (280ms–472ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 48ms | 207k | 72ms (1.5×) | 17.6 MiB | 0.05M | 147.2 MiB | median of 5 (45ms–74ms), file appears → epoch committed; epoch itself 43.9ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 27 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 20ms | 49 | 16ms (0.8×) | 353 KiB | 0.00M | 113.1 MiB | median of 10 (14ms–49ms), file appears → epoch committed; epoch itself 16.9ms (median); per update: 15 objects written, 1 full syncs, 6 barriers, 24 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 276ms | 36k | 563ms (2.0×) | 151.6 MiB | 0.21M | 141.0 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 1.862s | 596k | 4.132s (2.2×) | 1.21 GiB | 6.48M | 498.1 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 3.116s | 356k | 6.483s (2.1×) | 983.0 MiB | 6.26M | 727.8 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 1.566s | 971k | 3.316s (2.1×) | 694.8 MiB | 7.09M | 326.1 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 1.048s
- rows written by the last cold update: page_views_raw 10000, page_views 8508, views_per_page 120, users 0, views_per_country 72

Checks:
- [x] gold tables and users equal values computed from the generator (initial load)
- [x] Go and SQL build the same plan
- [x] Go and SQL give the same tables
- [x] gold tables equal the generator after the updates
- [x] schema change: bronze gains campaign, nothing is rewritten
- [x] recompute by difference equals a from-scratch run
- [x] gold tables equal the generator after the edit
- [x] CDC users table equals the latest event per id
