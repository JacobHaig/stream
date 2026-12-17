### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 3.08 2.80 2.88
- run 1 load average after: 2.69 2.73 2.85
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 273ms | 3.67M | 1.481s (5.4×) | 338.1 MiB | 1.12M | 244.8 MiB |  |
| initial load, bronze + silver | 1000000 | 339ms | 2.95M | 1.891s (5.6×) | 477.1 MiB | 2.83M | 398.7 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 381ms | 2.63M | 1.921s (5.0×) | 509.9 MiB | 2.83M | 420.9 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 534ms | 1.87M | 2.753s (5.2×) | 938.5 MiB | 6.19M | 629.0 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 543ms | 1.84M | 2.653s (4.9×) | 944.7 MiB | 6.18M | 663.3 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 90ms | 112k | 210ms (2.3×) | 138.6 MiB | 0.18M | 153.2 MiB | median of 5 (88ms–95ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 22ms | 445k | 29ms (1.3×) | 18.7 MiB | 0.05M | 145.7 MiB | median of 5 (22ms–24ms), file appears → epoch committed; epoch itself 18.2ms (median); per update: 17 objects written, 1 full syncs, 5 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 10ms | 98 | 7ms (0.7×) | 269 KiB | 0.00M | 111.6 MiB | median of 10 (9ms–12ms), file appears → epoch committed; epoch itself 9.7ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 104ms | 96k | 257ms (2.5×) | 151.6 MiB | 0.22M | 164.6 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 442ms | 2.51M | 1.908s (4.3×) | 1.21 GiB | 6.47M | 439.6 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 545ms | 2.04M | 2.831s (5.2×) | 968.9 MiB | 6.25M | 604.7 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 411ms | 3.70M | 1.428s (3.5×) | 697.9 MiB | 7.09M | 305.9 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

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
