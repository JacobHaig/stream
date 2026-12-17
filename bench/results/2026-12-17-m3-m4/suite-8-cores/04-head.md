### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 2.80 2.73 2.98
- run 1 load average after: 2.42 2.65 2.94
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 279ms | 3.59M | 1.494s (5.4×) | 330.2 MiB | 1.12M | 256.7 MiB |  |
| initial load, bronze + silver | 1000000 | 354ms | 2.83M | 1.947s (5.5×) | 478.7 MiB | 2.83M | 374.9 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 418ms | 2.39M | 1.936s (4.6×) | 510.0 MiB | 2.83M | 416.5 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 560ms | 1.78M | 2.648s (4.7×) | 975.4 MiB | 6.19M | 699.6 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 555ms | 1.80M | 2.837s (5.1×) | 953.0 MiB | 6.19M | 686.6 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 98ms | 102k | 218ms (2.2×) | 137.8 MiB | 0.18M | 153.1 MiB | median of 5 (97ms–101ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 26ms | 382k | 31ms (1.2×) | 21.0 MiB | 0.05M | 156.2 MiB | median of 5 (24ms–26ms), file appears → epoch committed; epoch itself 21.5ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 12ms | 84 | 8ms (0.7×) | 300 KiB | 0.00M | 111.8 MiB | median of 10 (11ms–16ms), file appears → epoch committed; epoch itself 11.3ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 108ms | 92k | 249ms (2.3×) | 151.4 MiB | 0.22M | 164.5 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 800ms | 1.39M | 2.903s (3.6×) | 1.98 GiB | 8.27M | 506.9 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 575ms | 1.93M | 2.916s (5.1×) | 979.2 MiB | 6.25M | 697.9 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 408ms | 3.72M | 1.315s (3.2×) | 696.2 MiB | 7.09M | 620.1 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 336ms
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
