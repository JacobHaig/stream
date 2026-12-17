### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 2.30 2.71 2.86
- run 1 load average after: 2.01 2.62 2.82
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 272ms | 3.68M | 1.443s (5.3×) | 348.0 MiB | 1.11M | 265.9 MiB |  |
| initial load, bronze + silver | 1000000 | 342ms | 2.92M | 1.879s (5.5×) | 454.1 MiB | 2.83M | 389.7 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 396ms | 2.52M | 1.974s (5.0×) | 518.6 MiB | 2.83M | 408.5 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 545ms | 1.84M | 2.749s (5.0×) | 927.1 MiB | 6.18M | 626.5 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 545ms | 1.84M | 2.652s (4.9×) | 936.0 MiB | 6.18M | 706.0 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 92ms | 108k | 214ms (2.3×) | 138.1 MiB | 0.18M | 153.3 MiB | median of 5 (91ms–97ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 22ms | 463k | 29ms (1.3×) | 16.2 MiB | 0.05M | 144.7 MiB | median of 5 (21ms–23ms), file appears → epoch committed; epoch itself 17.2ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 11ms | 95 | 7ms (0.7×) | 286 KiB | 0.00M | 111.6 MiB | median of 10 (8ms–12ms), file appears → epoch committed; epoch itself 9.9ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 100ms | 100k | 244ms (2.4×) | 151.8 MiB | 0.22M | 164.5 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 808ms | 1.37M | 2.928s (3.6×) | 1.99 GiB | 8.27M | 531.5 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 566ms | 1.96M | 2.92s (5.2×) | 1022.9 MiB | 6.26M | 564.7 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 401ms | 3.79M | 1.323s (3.3×) | 696.2 MiB | 7.09M | 620.2 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 334ms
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
