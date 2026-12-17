### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 2.17 2.62 2.82
- run 1 load average after: 3.08 2.80 2.88
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 260ms | 3.85M | 1.439s (5.5×) | 348.5 MiB | 1.12M | 252.9 MiB |  |
| initial load, bronze + silver | 1000000 | 338ms | 2.96M | 1.88s (5.6×) | 442.9 MiB | 2.83M | 377.5 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 403ms | 2.48M | 1.982s (4.9×) | 511.8 MiB | 2.83M | 375.4 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 550ms | 1.82M | 2.673s (4.9×) | 949.6 MiB | 6.18M | 725.0 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 556ms | 1.80M | 2.75s (4.9×) | 965.0 MiB | 6.19M | 676.0 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 96ms | 105k | 214ms (2.2×) | 138.8 MiB | 0.18M | 153.3 MiB | median of 5 (92ms–98ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 24ms | 423k | 30ms (1.3×) | 16.4 MiB | 0.05M | 147.6 MiB | median of 5 (23ms–25ms), file appears → epoch committed; epoch itself 19.6ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 11ms | 88 | 3ms (0.2×) | 294 KiB | 0.00M | 111.7 MiB | median of 10 (11ms–15ms), file appears → epoch committed; epoch itself 10.8ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 109ms | 92k | 253ms (2.3×) | 151.5 MiB | 0.22M | 164.6 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 870ms | 1.28M | 3.114s (3.6×) | 1.99 GiB | 8.28M | 533.8 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 606ms | 1.83M | 3.044s (5.0×) | 999.8 MiB | 6.25M | 627.6 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 419ms | 3.63M | 1.481s (3.5×) | 694.6 MiB | 7.09M | 643.1 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 333ms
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
