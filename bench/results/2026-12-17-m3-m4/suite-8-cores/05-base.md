### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 2.42 2.65 2.94
- run 1 load average after: 2.73 2.72 2.96
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 281ms | 3.56M | 1.47s (5.2×) | 338.3 MiB | 1.12M | 255.1 MiB |  |
| initial load, bronze + silver | 1000000 | 348ms | 2.87M | 1.933s (5.5×) | 548.8 MiB | 2.83M | 432.7 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 411ms | 2.43M | 1.987s (4.8×) | 616.6 MiB | 3.68M | 429.5 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 575ms | 1.74M | 2.875s (5.0×) | 1.04 GiB | 8.32M | 657.2 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 570ms | 1.76M | 2.784s (4.9×) | 1.06 GiB | 8.32M | 719.9 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 94ms | 106k | 215ms (2.3×) | 137.3 MiB | 0.20M | 153.1 MiB | median of 5 (89ms–98ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 25ms | 403k | 33ms (1.3×) | 16.6 MiB | 0.07M | 144.6 MiB | median of 5 (23ms–25ms), file appears → epoch committed; epoch itself 20.4ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 12ms | 84 | 7ms (0.6×) | 293 KiB | 0.00M | 111.3 MiB | median of 10 (12ms–14ms), file appears → epoch committed; epoch itself 11.3ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 108ms | 92k | 258ms (2.4×) | 150.4 MiB | 0.24M | 163.1 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 466ms | 2.38M | 2.029s (4.3×) | 1.24 GiB | 8.51M | 522.3 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 581ms | 1.91M | 2.917s (5.0×) | 1.08 GiB | 8.35M | 758.6 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 506ms | 3.00M | 1.892s (3.7×) | 1.14 GiB | 7.85M | 612.7 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 338ms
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
