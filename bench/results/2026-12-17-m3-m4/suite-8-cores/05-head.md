### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 2.73 2.72 2.96
- run 1 load average after: 2.92 2.76 2.96
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 270ms | 3.70M | 1.441s (5.3×) | 341.3 MiB | 1.12M | 254.8 MiB |  |
| initial load, bronze + silver | 1000000 | 354ms | 2.83M | 1.924s (5.4×) | 450.2 MiB | 2.83M | 379.1 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 408ms | 2.45M | 2.013s (4.9×) | 505.2 MiB | 2.83M | 374.5 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 584ms | 1.71M | 3.006s (5.1×) | 947.1 MiB | 6.19M | 680.5 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 579ms | 1.73M | 2.842s (4.9×) | 952.9 MiB | 6.19M | 668.2 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 97ms | 103k | 217ms (2.2×) | 138.6 MiB | 0.18M | 154.0 MiB | median of 5 (93ms–100ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 25ms | 398k | 33ms (1.3×) | 19.1 MiB | 0.04M | 147.5 MiB | median of 5 (24ms–27ms), file appears → epoch committed; epoch itself 21.9ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 12ms | 81 | 7ms (0.6×) | 297 KiB | 0.00M | 111.7 MiB | median of 10 (12ms–14ms), file appears → epoch committed; epoch itself 11.9ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 108ms | 93k | 245ms (2.3×) | 151.6 MiB | 0.22M | 164.5 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 818ms | 1.36M | 2.977s (3.6×) | 1.99 GiB | 8.28M | 501.8 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 571ms | 1.94M | 2.914s (5.1×) | 956.8 MiB | 6.25M | 691.5 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 399ms | 3.81M | 1.313s (3.3×) | 697.7 MiB | 7.09M | 585.4 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 343ms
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
