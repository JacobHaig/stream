### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 1.70 2.51 2.92
- run 1 load average after: 2.55 2.67 2.97
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 270ms | 3.71M | 1.48s (5.5×) | 334.5 MiB | 1.12M | 251.9 MiB |  |
| initial load, bronze + silver | 1000000 | 343ms | 2.91M | 1.888s (5.5×) | 498.7 MiB | 2.83M | 399.0 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 387ms | 2.58M | 1.959s (5.1×) | 506.5 MiB | 2.83M | 425.0 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 550ms | 1.82M | 2.703s (4.9×) | 881.7 MiB | 6.19M | 662.9 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 548ms | 1.82M | 2.772s (5.1×) | 951.6 MiB | 6.19M | 668.3 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 100ms | 100k | 213ms (2.1×) | 138.1 MiB | 0.18M | 154.4 MiB | median of 5 (92ms–102ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 26ms | 391k | 30ms (1.2×) | 16.4 MiB | 0.04M | 145.1 MiB | median of 5 (22ms–31ms), file appears → epoch committed; epoch itself 21.3ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 12ms | 81 | 7ms (0.6×) | 283 KiB | 0.00M | 111.7 MiB | median of 10 (10ms–15ms), file appears → epoch committed; epoch itself 11.6ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 111ms | 90k | 268ms (2.4×) | 151.4 MiB | 0.22M | 164.5 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 812ms | 1.37M | 2.986s (3.7×) | 1.99 GiB | 8.28M | 511.1 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 576ms | 1.93M | 2.948s (5.1×) | 963.0 MiB | 6.25M | 691.2 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 413ms | 3.68M | 1.37s (3.3×) | 690.6 MiB | 7.09M | 620.0 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 339ms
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
