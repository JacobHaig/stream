### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 2.55 2.67 2.97
- run 1 load average after: 2.61 2.69 2.97
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 268ms | 3.73M | 1.481s (5.5×) | 337.5 MiB | 1.11M | 260.1 MiB |  |
| initial load, bronze + silver | 1000000 | 352ms | 2.84M | 1.909s (5.4×) | 549.8 MiB | 2.83M | 380.3 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 413ms | 2.42M | 2.012s (4.9×) | 618.9 MiB | 3.69M | 426.4 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 568ms | 1.76M | 2.852s (5.0×) | 1.03 GiB | 8.32M | 645.2 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 580ms | 1.72M | 2.861s (4.9×) | 1.05 GiB | 8.33M | 739.4 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 98ms | 102k | 222ms (2.3×) | 137.3 MiB | 0.20M | 153.2 MiB | median of 5 (96ms–99ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 24ms | 416k | 30ms (1.2×) | 16.3 MiB | 0.07M | 145.5 MiB | median of 5 (23ms–28ms), file appears → epoch committed; epoch itself 19.7ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 13ms | 80 | 8ms (0.6×) | 304 KiB | 0.00M | 111.2 MiB | median of 10 (11ms–18ms), file appears → epoch committed; epoch itself 11.9ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 108ms | 93k | 262ms (2.4×) | 153.1 MiB | 0.24M | 162.1 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 459ms | 2.42M | 1.996s (4.4×) | 1.24 GiB | 8.51M | 521.3 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 583ms | 1.90M | 2.984s (5.1×) | 1.07 GiB | 8.36M | 725.1 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 503ms | 3.02M | 1.863s (3.7×) | 1.12 GiB | 7.86M | 655.4 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 341ms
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
