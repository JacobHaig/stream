### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 3.29 2.93 2.94
- run 1 load average after: 2.78 2.83 2.91
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 280ms | 3.57M | 1.48s (5.3×) | 334.4 MiB | 1.12M | 245.0 MiB |  |
| initial load, bronze + silver | 1000000 | 338ms | 2.96M | 1.863s (5.5×) | 491.9 MiB | 2.83M | 394.5 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 407ms | 2.46M | 1.968s (4.8×) | 510.8 MiB | 2.83M | 397.8 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 566ms | 1.77M | 2.79s (4.9×) | 988.7 MiB | 6.19M | 581.4 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 553ms | 1.81M | 2.784s (5.0×) | 947.8 MiB | 6.19M | 669.7 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 96ms | 104k | 222ms (2.3×) | 138.7 MiB | 0.18M | 154.3 MiB | median of 5 (91ms–102ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 23ms | 433k | 32ms (1.4×) | 16.5 MiB | 0.05M | 145.8 MiB | median of 5 (23ms–26ms), file appears → epoch committed; epoch itself 19ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 12ms | 81 | 7ms (0.6×) | 305 KiB | 0.00M | 111.7 MiB | median of 10 (11ms–13ms), file appears → epoch committed; epoch itself 11.6ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 109ms | 92k | 249ms (2.3×) | 151.6 MiB | 0.22M | 164.6 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 458ms | 2.42M | 1.911s (4.2×) | 1.21 GiB | 6.47M | 413.1 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 565ms | 1.97M | 2.995s (5.3×) | 970.0 MiB | 6.26M | 590.4 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 406ms | 3.74M | 1.403s (3.5×) | 703.3 MiB | 7.09M | 300.5 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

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
