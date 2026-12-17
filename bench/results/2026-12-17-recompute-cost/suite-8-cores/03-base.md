### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 2.78 2.83 2.91
- run 1 load average after: 2.71 2.81 2.90
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 267ms | 3.75M | 1.454s (5.5×) | 330.4 MiB | 1.12M | 259.4 MiB |  |
| initial load, bronze + silver | 1000000 | 340ms | 2.94M | 1.857s (5.5×) | 443.2 MiB | 2.83M | 378.8 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 397ms | 2.52M | 1.973s (5.0×) | 524.4 MiB | 2.84M | 392.2 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 547ms | 1.83M | 2.75s (5.0×) | 938.0 MiB | 6.19M | 656.0 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 552ms | 1.81M | 2.842s (5.2×) | 940.0 MiB | 6.19M | 611.5 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 98ms | 102k | 219ms (2.2×) | 138.7 MiB | 0.18M | 154.4 MiB | median of 5 (91ms–101ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 26ms | 391k | 30ms (1.2×) | 20.2 MiB | 0.05M | 144.3 MiB | median of 5 (23ms–31ms), file appears → epoch committed; epoch itself 21.2ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 12ms | 84 | 7ms (0.6×) | 293 KiB | 0.00M | 111.7 MiB | median of 10 (11ms–15ms), file appears → epoch committed; epoch itself 11.3ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 111ms | 90k | 249ms (2.2×) | 151.5 MiB | 0.22M | 164.6 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 804ms | 1.38M | 2.888s (3.6×) | 1.99 GiB | 8.27M | 535.2 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 570ms | 1.95M | 2.905s (5.1×) | 983.5 MiB | 6.25M | 682.6 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 409ms | 3.71M | 1.317s (3.2×) | 690.7 MiB | 7.09M | 620.1 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 332ms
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
