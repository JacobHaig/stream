### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 63.44 85.96 72.92
- run 1 load average after: 53.83 75.99 70.32
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 1.125s | 889k | 3.11s (2.8×) | 336.4 MiB | 1.12M | 246.1 MiB |  |
| initial load, bronze + silver | 1000000 | 1.33s | 752k | 3.981s (3.0×) | 446.1 MiB | 2.83M | 371.0 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 1.756s | 569k | 4.021s (2.3×) | 512.5 MiB | 2.83M | 409.0 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 2.529s | 395k | 6.067s (2.4×) | 947.9 MiB | 6.19M | 677.1 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 2.37s | 422k | 5.926s (2.5×) | 968.4 MiB | 6.19M | 671.4 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 328ms | 30k | 558ms (1.7×) | 138.4 MiB | 0.18M | 154.5 MiB | median of 5 (236ms–384ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 52ms | 191k | 76ms (1.5×) | 19.3 MiB | 0.05M | 146.5 MiB | median of 5 (45ms–54ms), file appears → epoch committed; epoch itself 49.3ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 21ms | 48 | 20ms (1.0×) | 389 KiB | 0.00M | 112.3 MiB | median of 10 (15ms–28ms), file appears → epoch committed; epoch itself 18.6ms (median); per update: 15 objects written, 1 full syncs, 6 barriers, 24 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 275ms | 36k | 597ms (2.2×) | 151.4 MiB | 0.21M | 164.5 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 1.719s | 646k | 4.052s (2.4×) | 1.21 GiB | 6.47M | 459.4 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 2.445s | 454k | 6.393s (2.6×) | 964.2 MiB | 6.25M | 714.7 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 2.264s | 671k | 3.41s (1.5×) | 703.5 MiB | 7.09M | 300.9 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 1.201s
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
