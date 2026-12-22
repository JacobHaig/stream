### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 59.03 71.46 69.25
- run 1 load average after: 55.71 66.74 67.65
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 1.239s | 807k | 3.128s (2.5×) | 335.1 MiB | 1.11M | 267.7 MiB |  |
| initial load, bronze + silver | 1000000 | 1.702s | 587k | 4.095s (2.4×) | 459.6 MiB | 2.83M | 420.8 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 1.694s | 590k | 4.013s (2.4×) | 517.3 MiB | 2.83M | 416.5 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 2.6s | 385k | 6.01s (2.3×) | 936.9 MiB | 6.19M | 665.7 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 2.831s | 353k | 5.956s (2.1×) | 929.5 MiB | 6.19M | 659.7 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 343ms | 29k | 560ms (1.6×) | 139.0 MiB | 0.18M | 154.6 MiB | median of 5 (230ms–534ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 65ms | 153k | 77ms (1.2×) | 20.2 MiB | 0.05M | 146.5 MiB | median of 5 (55ms–79ms), file appears → epoch committed; epoch itself 63.3ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 27 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 24ms | 42 | 25ms (1.0×) | 379 KiB | 0.00M | 112.5 MiB | median of 10 (15ms–77ms), file appears → epoch committed; epoch itself 20.9ms (median); per update: 15 objects written, 1 full syncs, 6 barriers, 24 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 283ms | 35k | 557ms (2.0×) | 151.3 MiB | 0.21M | 162.7 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 3.693s | 301k | 4.443s (1.2×) | 1.21 GiB | 6.47M | 486.3 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 4.747s | 234k | 6.305s (1.3×) | 987.3 MiB | 6.25M | 627.0 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 1.372s | 1.11M | 3.177s (2.3×) | 692.5 MiB | 7.09M | 327.5 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 1.094s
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
