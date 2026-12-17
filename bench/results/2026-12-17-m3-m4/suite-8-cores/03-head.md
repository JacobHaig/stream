### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 2.61 2.69 2.97
- run 1 load average after: 3.02 2.77 2.99
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 271ms | 3.69M | 1.439s (5.3×) | 340.2 MiB | 1.12M | 252.0 MiB |  |
| initial load, bronze + silver | 1000000 | 333ms | 3.00M | 1.856s (5.6×) | 439.9 MiB | 2.83M | 407.3 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 392ms | 2.55M | 1.903s (4.9×) | 450.4 MiB | 2.83M | 403.1 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 553ms | 1.81M | 2.672s (4.8×) | 944.3 MiB | 6.19M | 617.9 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 576ms | 1.74M | 2.855s (5.0×) | 946.0 MiB | 6.19M | 728.1 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 97ms | 103k | 218ms (2.2×) | 138.6 MiB | 0.18M | 154.3 MiB | median of 5 (94ms–100ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 25ms | 399k | 29ms (1.2×) | 16.2 MiB | 0.04M | 144.9 MiB | median of 5 (23ms–27ms), file appears → epoch committed; epoch itself 20.9ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 12ms | 83 | 8ms (0.7×) | 284 KiB | 0.00M | 111.6 MiB | median of 10 (11ms–17ms), file appears → epoch committed; epoch itself 11.6ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 109ms | 92k | 254ms (2.3×) | 151.5 MiB | 0.22M | 163.6 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 844ms | 1.32M | 3.097s (3.7×) | 1.99 GiB | 8.27M | 508.9 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 553ms | 2.01M | 2.86s (5.2×) | 984.4 MiB | 6.25M | 622.0 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 417ms | 3.64M | 1.396s (3.3×) | 696.1 MiB | 7.09M | 620.0 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 335ms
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
