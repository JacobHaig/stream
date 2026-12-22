### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 125.20 91.72 68.78
- run 1 load average after: 93.28 95.02 73.78
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 1.449s | 690k | 3.123s (2.2×) | 347.1 MiB | 1.12M | 253.2 MiB |  |
| initial load, bronze + silver | 1000000 | 2.028s | 493k | 4.09s (2.0×) | 447.9 MiB | 2.84M | 424.6 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 2.104s | 475k | 4.121s (2.0×) | 533.4 MiB | 2.83M | 426.8 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 3.39s | 295k | 6.232s (1.8×) | 960.2 MiB | 6.19M | 634.3 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 3.76s | 266k | 6.463s (1.7×) | 981.6 MiB | 6.20M | 706.7 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 304ms | 33k | 508ms (1.7×) | 139.2 MiB | 0.18M | 154.6 MiB | median of 5 (225ms–347ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 58ms | 172k | 80ms (1.4×) | 18.9 MiB | 0.05M | 153.9 MiB | median of 5 (50ms–61ms), file appears → epoch committed; epoch itself 53ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 27 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 23ms | 43 | 21ms (0.9×) | 355 KiB | 0.00M | 115.0 MiB | median of 10 (16ms–25ms), file appears → epoch committed; epoch itself 19.6ms (median); per update: 15 objects written, 1 full syncs, 6 barriers, 24 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 304ms | 33k | 619ms (2.0×) | 151.4 MiB | 0.21M | 163.7 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 1.876s | 592k | 4.239s (2.3×) | 1.21 GiB | 6.48M | 429.6 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 3.745s | 296k | 6.781s (1.8×) | 973.0 MiB | 6.26M | 711.3 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 2.549s | 596k | 3.282s (1.3×) | 709.0 MiB | 7.09M | 334.4 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 1.245s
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
