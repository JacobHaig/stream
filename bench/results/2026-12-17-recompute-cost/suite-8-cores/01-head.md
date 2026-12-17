### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 2.66 2.82 2.91
- run 1 load average after: 2.91 2.85 2.92
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 274ms | 3.65M | 1.454s (5.3×) | 338.3 MiB | 1.12M | 252.1 MiB |  |
| initial load, bronze + silver | 1000000 | 334ms | 2.99M | 1.81s (5.4×) | 445.3 MiB | 2.83M | 409.0 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 393ms | 2.54M | 1.886s (4.8×) | 521.0 MiB | 2.83M | 415.9 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 527ms | 1.90M | 2.638s (5.0×) | 936.1 MiB | 6.18M | 669.2 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 548ms | 1.83M | 2.723s (5.0×) | 924.8 MiB | 6.19M | 624.5 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 97ms | 103k | 218ms (2.3×) | 138.7 MiB | 0.18M | 153.2 MiB | median of 5 (92ms–101ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 25ms | 395k | 30ms (1.2×) | 19.8 MiB | 0.05M | 150.3 MiB | median of 5 (24ms–27ms), file appears → epoch committed; epoch itself 20.7ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 12ms | 81 | 8ms (0.7×) | 293 KiB | 0.00M | 111.7 MiB | median of 10 (11ms–13ms), file appears → epoch committed; epoch itself 11.7ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 106ms | 94k | 259ms (2.4×) | 151.5 MiB | 0.22M | 163.7 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 449ms | 2.47M | 1.881s (4.2×) | 1.21 GiB | 6.47M | 468.9 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 561ms | 1.98M | 2.823s (5.0×) | 988.9 MiB | 6.25M | 625.1 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 455ms | 3.34M | 1.569s (3.5×) | 700.1 MiB | 7.09M | 327.0 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 346ms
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
