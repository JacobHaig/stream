### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 1.65 2.66 3.00
- run 1 load average after: 1.62 2.58 2.96
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 262ms | 3.82M | 1.473s (5.6×) | 345.5 MiB | 1.11M | 270.7 MiB |  |
| initial load, bronze + silver | 1000000 | 343ms | 2.92M | 1.914s (5.6×) | 548.9 MiB | 2.83M | 408.8 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 398ms | 2.51M | 1.94s (4.9×) | 602.9 MiB | 3.69M | 398.9 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 557ms | 1.80M | 2.769s (5.0×) | 1.06 GiB | 8.33M | 713.8 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 549ms | 1.82M | 2.75s (5.0×) | 1.05 GiB | 8.33M | 683.1 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 95ms | 105k | 214ms (2.2×) | 137.2 MiB | 0.20M | 153.3 MiB | median of 5 (94ms–111ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 24ms | 419k | 31ms (1.3×) | 20.6 MiB | 0.07M | 146.2 MiB | median of 5 (22ms–27ms), file appears → epoch committed; epoch itself 20.8ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 12ms | 83 | 9ms (0.8×) | 295 KiB | 0.00M | 111.1 MiB | median of 10 (11ms–14ms), file appears → epoch committed; epoch itself 11.4ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 106ms | 94k | 258ms (2.4×) | 153.2 MiB | 0.24M | 162.2 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 457ms | 2.43M | 1.986s (4.3×) | 1.24 GiB | 8.51M | 453.2 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 579ms | 1.92M | 2.872s (5.0×) | 1.08 GiB | 8.35M | 743.0 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 504ms | 3.02M | 1.897s (3.8×) | 1.12 GiB | 7.86M | 652.9 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 348ms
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
