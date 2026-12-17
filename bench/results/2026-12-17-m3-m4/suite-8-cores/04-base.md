### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 3.02 2.77 2.99
- run 1 load average after: 2.80 2.73 2.98
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 265ms | 3.78M | 1.466s (5.5×) | 344.4 MiB | 1.12M | 259.1 MiB |  |
| initial load, bronze + silver | 1000000 | 342ms | 2.92M | 1.906s (5.6×) | 553.8 MiB | 2.83M | 447.0 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 396ms | 2.52M | 1.963s (5.0×) | 604.8 MiB | 3.68M | 461.1 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 559ms | 1.79M | 2.862s (5.1×) | 1.11 GiB | 8.33M | 616.4 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 568ms | 1.76M | 2.785s (4.9×) | 1.06 GiB | 8.32M | 674.0 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 89ms | 112k | 217ms (2.4×) | 137.3 MiB | 0.20M | 151.4 MiB | median of 5 (88ms–93ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 24ms | 424k | 30ms (1.3×) | 18.3 MiB | 0.07M | 149.0 MiB | median of 5 (23ms–24ms), file appears → epoch committed; epoch itself 19.3ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 11ms | 92 | 8ms (0.7×) | 288 KiB | 0.00M | 111.3 MiB | median of 10 (9ms–11ms), file appears → epoch committed; epoch itself 10ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 109ms | 92k | 248ms (2.3×) | 150.4 MiB | 0.24M | 164.1 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 463ms | 2.40M | 2.059s (4.4×) | 1.24 GiB | 8.51M | 522.3 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 596ms | 1.86M | 3.069s (5.1×) | 1.08 GiB | 8.36M | 723.1 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 509ms | 2.98M | 1.875s (3.7×) | 1.12 GiB | 7.86M | 687.8 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 342ms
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
