### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 2.71 2.81 2.90
- run 1 load average after: 2.30 2.71 2.86
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 260ms | 3.84M | 1.442s (5.5×) | 350.4 MiB | 1.11M | 271.8 MiB |  |
| initial load, bronze + silver | 1000000 | 334ms | 2.99M | 1.896s (5.7×) | 443.7 MiB | 2.83M | 386.2 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 396ms | 2.53M | 1.964s (5.0×) | 503.1 MiB | 2.83M | 396.0 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 550ms | 1.82M | 2.766s (5.0×) | 964.8 MiB | 6.19M | 682.0 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 544ms | 1.84M | 2.758s (5.1×) | 932.5 MiB | 6.19M | 628.2 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 94ms | 107k | 214ms (2.3×) | 138.2 MiB | 0.18M | 154.3 MiB | median of 5 (91ms–100ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 25ms | 394k | 32ms (1.3×) | 19.3 MiB | 0.05M | 145.4 MiB | median of 5 (25ms–26ms), file appears → epoch committed; epoch itself 21.2ms (median); per update: 17 objects written, 1 full syncs, 5 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 12ms | 81 | 7ms (0.6×) | 303 KiB | 0.00M | 111.7 MiB | median of 10 (11ms–13ms), file appears → epoch committed; epoch itself 11.6ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 109ms | 92k | 248ms (2.3×) | 151.5 MiB | 0.22M | 164.5 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 452ms | 2.46M | 1.896s (4.2×) | 1.21 GiB | 6.47M | 451.2 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 576ms | 1.93M | 2.934s (5.1×) | 971.1 MiB | 6.25M | 690.5 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 397ms | 3.83M | 1.339s (3.4×) | 698.0 MiB | 7.09M | 300.6 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 344ms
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
