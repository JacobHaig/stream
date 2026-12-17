### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 1.94 2.69 2.87
- run 1 load average after: 2.66 2.82 2.91
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 261ms | 3.83M | 1.459s (5.6×) | 336.7 MiB | 1.12M | 258.4 MiB |  |
| initial load, bronze + silver | 1000000 | 355ms | 2.81M | 1.871s (5.3×) | 494.1 MiB | 2.83M | 396.0 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 395ms | 2.53M | 1.934s (4.9×) | 520.5 MiB | 2.83M | 377.9 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 546ms | 1.83M | 2.603s (4.8×) | 956.8 MiB | 6.18M | 680.7 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 567ms | 1.76M | 2.715s (4.8×) | 937.8 MiB | 6.18M | 638.5 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 96ms | 104k | 217ms (2.3×) | 138.3 MiB | 0.18M | 153.4 MiB | median of 5 (90ms–98ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 27ms | 369k | 33ms (1.2×) | 16.4 MiB | 0.05M | 146.3 MiB | median of 5 (27ms–29ms), file appears → epoch committed; epoch itself 22.9ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 13ms | 80 | 7ms (0.6×) | 291 KiB | 0.00M | 111.7 MiB | median of 10 (11ms–13ms), file appears → epoch committed; epoch itself 11.9ms (median); per update: 15 objects written, 1 full syncs, 5 barriers, 23 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 109ms | 92k | 253ms (2.3×) | 151.5 MiB | 0.22M | 163.7 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 811ms | 1.37M | 2.917s (3.6×) | 1.98 GiB | 8.27M | 532.0 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 575ms | 1.93M | 2.856s (5.0×) | 964.2 MiB | 6.25M | 705.3 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 416ms | 3.66M | 1.348s (3.2×) | 692.3 MiB | 7.09M | 581.1 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 373ms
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
