### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 2.91 2.85 2.92
- run 1 load average after: 3.29 2.93 2.94
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 262ms | 3.82M | 1.446s (5.5×) | 333.0 MiB | 1.11M | 255.3 MiB |  |
| initial load, bronze + silver | 1000000 | 328ms | 3.04M | 1.919s (5.8×) | 459.3 MiB | 2.83M | 376.5 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 389ms | 2.57M | 1.9s (4.9×) | 504.9 MiB | 2.83M | 423.7 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 560ms | 1.78M | 2.739s (4.9×) | 958.1 MiB | 6.18M | 676.5 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 539ms | 1.86M | 2.664s (4.9×) | 933.1 MiB | 6.18M | 703.6 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 96ms | 104k | 221ms (2.3×) | 138.7 MiB | 0.18M | 154.3 MiB | median of 5 (88ms–97ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 22ms | 447k | 32ms (1.5×) | 18.5 MiB | 0.05M | 146.1 MiB | median of 5 (21ms–24ms), file appears → epoch committed; epoch itself 18.2ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 10ms | 97 | 7ms (0.7×) | 290 KiB | 0.00M | 111.7 MiB | median of 10 (10ms–12ms), file appears → epoch committed; epoch itself 9.7ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 106ms | 94k | 250ms (2.4×) | 151.5 MiB | 0.22M | 164.5 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 815ms | 1.36M | 2.969s (3.6×) | 1.99 GiB | 8.27M | 510.3 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 585ms | 1.90M | 2.951s (5.0×) | 966.0 MiB | 6.25M | 694.6 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 423ms | 3.60M | 1.445s (3.4×) | 703.3 MiB | 7.09M | 541.2 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 344ms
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
