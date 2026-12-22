### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 93.28 95.02 73.78
- run 1 load average after: 63.44 85.96 72.92
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 1.64s | 610k | 3.104s (1.9×) | 338.0 MiB | 1.12M | 255.0 MiB |  |
| initial load, bronze + silver | 1000000 | 2.214s | 452k | 4.017s (1.8×) | 469.2 MiB | 2.83M | 398.5 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 2.379s | 420k | 4.221s (1.8×) | 507.2 MiB | 2.83M | 426.3 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 2.946s | 339k | 6.003s (2.0×) | 954.7 MiB | 6.19M | 656.3 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 3.191s | 313k | 5.994s (1.9×) | 964.8 MiB | 6.19M | 617.0 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 332ms | 30k | 523ms (1.6×) | 138.8 MiB | 0.18M | 153.5 MiB | median of 5 (318ms–404ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 95ms | 105k | 82ms (0.9×) | 19.0 MiB | 0.05M | 143.3 MiB | median of 5 (51ms–114ms), file appears → epoch committed; epoch itself 81.5ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 27 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 21ms | 47 | 18ms (0.9×) | 341 KiB | 0.00M | 114.0 MiB | median of 10 (19ms–23ms), file appears → epoch committed; epoch itself 19.9ms (median); per update: 15 objects written, 1 full syncs, 6 barriers, 24 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 289ms | 35k | 544ms (1.9×) | 151.7 MiB | 0.21M | 142.2 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 2.316s | 479k | 4.29s (1.9×) | 1.21 GiB | 6.47M | 457.4 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 2.945s | 377k | 6.551s (2.2×) | 977.9 MiB | 6.25M | 733.5 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 1.733s | 877k | 3.366s (1.9×) | 705.6 MiB | 7.09M | 328.6 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 1.217s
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
