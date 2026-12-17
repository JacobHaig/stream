### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 1.62 2.58 2.96
- run 1 load average after: 1.90 2.59 2.96
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 269ms | 3.72M | 1.449s (5.4×) | 339.8 MiB | 1.11M | 271.9 MiB |  |
| initial load, bronze + silver | 1000000 | 334ms | 3.00M | 1.889s (5.7×) | 445.1 MiB | 2.83M | 373.3 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 388ms | 2.58M | 1.907s (4.9×) | 525.8 MiB | 2.83M | 411.2 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 540ms | 1.85M | 2.779s (5.1×) | 934.7 MiB | 6.19M | 705.7 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 537ms | 1.86M | 2.677s (5.0×) | 935.8 MiB | 6.19M | 653.1 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 96ms | 104k | 212ms (2.2×) | 138.2 MiB | 0.18M | 154.5 MiB | median of 5 (90ms–100ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 25ms | 394k | 30ms (1.2×) | 19.3 MiB | 0.05M | 150.8 MiB | median of 5 (24ms–28ms), file appears → epoch committed; epoch itself 20.8ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 12ms | 86 | 8ms (0.7×) | 290 KiB | 0.00M | 111.7 MiB | median of 10 (11ms–13ms), file appears → epoch committed; epoch itself 11ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 108ms | 92k | 250ms (2.3×) | 151.6 MiB | 0.22M | 164.7 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 815ms | 1.36M | 2.991s (3.7×) | 1.99 GiB | 8.27M | 518.0 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 564ms | 1.97M | 2.881s (5.1×) | 961.7 MiB | 6.25M | 701.7 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 406ms | 3.74M | 1.325s (3.3×) | 690.7 MiB | 7.09M | 620.1 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 332ms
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
