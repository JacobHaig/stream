### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 1.90 2.59 2.96
- run 1 load average after: 1.70 2.51 2.92
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 278ms | 3.60M | 1.496s (5.4×) | 338.2 MiB | 1.12M | 255.0 MiB |  |
| initial load, bronze + silver | 1000000 | 367ms | 2.72M | 1.893s (5.2×) | 565.9 MiB | 2.83M | 361.4 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 398ms | 2.51M | 1.973s (5.0×) | 607.2 MiB | 3.68M | 416.9 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 581ms | 1.72M | 2.885s (5.0×) | 1.05 GiB | 8.32M | 676.2 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 555ms | 1.80M | 2.811s (5.1×) | 1.05 GiB | 8.33M | 694.1 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 96ms | 104k | 214ms (2.2×) | 137.2 MiB | 0.20M | 153.2 MiB | median of 5 (93ms–101ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 24ms | 419k | 31ms (1.3×) | 17.1 MiB | 0.07M | 148.2 MiB | median of 5 (24ms–26ms), file appears → epoch committed; epoch itself 19.6ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 12ms | 81 | 7ms (0.6×) | 297 KiB | 0.00M | 111.2 MiB | median of 10 (10ms–14ms), file appears → epoch committed; epoch itself 11.7ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 106ms | 94k | 255ms (2.4×) | 153.1 MiB | 0.24M | 162.3 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 466ms | 2.38M | 2.062s (4.4×) | 1.24 GiB | 8.51M | 492.9 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 586ms | 1.90M | 2.947s (5.0×) | 1.13 GiB | 8.36M | 605.5 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 494ms | 3.08M | 1.876s (3.8×) | 1.12 GiB | 7.86M | 688.3 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 351ms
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
