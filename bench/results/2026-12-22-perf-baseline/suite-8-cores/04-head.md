### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 48.44 60.78 65.22
- run 1 load average after: 93.04 83.85 74.48
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 1.81s | 552k | 3.346s (1.8×) | 353.3 MiB | 1.12M | 263.8 MiB |  |
| initial load, bronze + silver | 1000000 | 2.08s | 481k | 4.115s (2.0×) | 470.7 MiB | 2.83M | 366.2 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 2.451s | 408k | 4.32s (1.8×) | 521.0 MiB | 2.84M | 389.4 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 3.138s | 319k | 5.876s (1.9×) | 975.0 MiB | 6.18M | 691.3 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 4.632s | 216k | 6.467s (1.4×) | 959.6 MiB | 6.19M | 693.0 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 390ms | 26k | 435ms (1.1×) | 138.3 MiB | 0.18M | 154.6 MiB | median of 5 (341ms–549ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 68ms | 148k | 80ms (1.2×) | 20.7 MiB | 0.05M | 145.8 MiB | median of 5 (49ms–193ms), file appears → epoch committed; epoch itself 64ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 27 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 20ms | 49 | 19ms (0.9×) | 407 KiB | 0.00M | 113.9 MiB | median of 10 (17ms–81ms), file appears → epoch committed; epoch itself 20ms (median); per update: 16 objects written, 1 full syncs, 6 barriers, 24 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 448ms | 22k | 618ms (1.4×) | 151.8 MiB | 0.21M | 164.9 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 2.57s | 432k | 4.116s (1.6×) | 1.21 GiB | 6.47M | 502.7 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 3.913s | 284k | 6.45s (1.6×) | 966.5 MiB | 6.25M | 601.6 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 1.821s | 835k | 3.458s (1.9×) | 705.7 MiB | 7.09M | 343.0 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 1.523s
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
