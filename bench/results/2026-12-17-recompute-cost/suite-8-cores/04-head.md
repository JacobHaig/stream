### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 2.01 2.62 2.82
- run 1 load average after: 2.17 2.62 2.82
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 264ms | 3.79M | 1.455s (5.5×) | 335.9 MiB | 1.12M | 253.4 MiB |  |
| initial load, bronze + silver | 1000000 | 334ms | 3.00M | 1.887s (5.7×) | 472.6 MiB | 2.83M | 397.7 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 378ms | 2.64M | 1.953s (5.2×) | 534.9 MiB | 2.83M | 382.9 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 556ms | 1.80M | 2.766s (5.0×) | 974.7 MiB | 6.19M | 585.9 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 546ms | 1.83M | 2.698s (4.9×) | 952.0 MiB | 6.20M | 714.2 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 93ms | 107k | 219ms (2.4×) | 138.5 MiB | 0.18M | 154.3 MiB | median of 5 (86ms–95ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 22ms | 454k | 33ms (1.5×) | 16.7 MiB | 0.04M | 147.8 MiB | median of 5 (22ms–24ms), file appears → epoch committed; epoch itself 17.7ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 10ms | 97 | 7ms (0.7×) | 296 KiB | 0.00M | 111.7 MiB | median of 10 (9ms–11ms), file appears → epoch committed; epoch itself 9.5ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 102ms | 98k | 247ms (2.4×) | 151.6 MiB | 0.22M | 141.3 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 443ms | 2.50M | 1.928s (4.4×) | 1.21 GiB | 6.47M | 414.8 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 552ms | 2.01M | 2.867s (5.2×) | 968.8 MiB | 6.26M | 736.8 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 398ms | 3.82M | 1.317s (3.3×) | 709.0 MiB | 7.09M | 300.7 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 340ms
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
