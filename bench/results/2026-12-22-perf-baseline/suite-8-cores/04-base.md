### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 55.71 66.74 67.65
- run 1 load average after: 48.44 60.78 65.22
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 989ms | 1.01M | 3.095s (3.1×) | 350.8 MiB | 1.12M | 273.0 MiB |  |
| initial load, bronze + silver | 1000000 | 1.166s | 858k | 3.983s (3.4×) | 446.1 MiB | 2.83M | 369.7 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 1.319s | 758k | 4.051s (3.1×) | 511.4 MiB | 2.84M | 409.3 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 1.935s | 517k | 5.826s (3.0×) | 936.1 MiB | 6.18M | 679.2 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 2.056s | 486k | 5.919s (2.9×) | 968.0 MiB | 6.19M | 669.8 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 351ms | 28k | 475ms (1.4×) | 137.4 MiB | 0.18M | 154.5 MiB | median of 5 (315ms–371ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 65ms | 153k | 74ms (1.1×) | 17.5 MiB | 0.05M | 143.8 MiB | median of 5 (46ms–117ms), file appears → epoch committed; epoch itself 62.6ms (median); per update: 18 objects written, 1 full syncs, 6 barriers, 27 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 23ms | 44 | 22ms (1.0×) | 377 KiB | 0.00M | 114.6 MiB | median of 10 (14ms–66ms), file appears → epoch committed; epoch itself 21.7ms (median); per update: 15 objects written, 1 full syncs, 6 barriers, 24 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 357ms | 28k | 552ms (1.5×) | 145.6 MiB | 0.21M | 137.1 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 2.089s | 531k | 4.176s (2.0×) | 1.21 GiB | 6.47M | 477.2 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 2.909s | 382k | 6.391s (2.2×) | 983.3 MiB | 6.25M | 718.6 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 3.008s | 505k | 3.812s (1.3×) | 709.1 MiB | 7.09M | 316.4 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 1.079s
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
