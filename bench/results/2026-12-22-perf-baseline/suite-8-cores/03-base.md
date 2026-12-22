### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 54.24 75.71 70.25
- run 1 load average after: 59.03 71.46 69.25
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 1.559s | 641k | 3.249s (2.1×) | 349.6 MiB | 1.12M | 268.3 MiB |  |
| initial load, bronze + silver | 1000000 | 1.816s | 551k | 3.921s (2.2×) | 463.3 MiB | 2.83M | 430.2 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 1.949s | 513k | 4.038s (2.1×) | 484.2 MiB | 2.83M | 390.1 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 3.782s | 264k | 6.149s (1.6×) | 945.5 MiB | 6.19M | 607.3 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 5.28s | 189k | 6.997s (1.3×) | 993.4 MiB | 6.19M | 683.8 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 283ms | 35k | 437ms (1.5×) | 138.5 MiB | 0.18M | 154.5 MiB | median of 5 (235ms–379ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 53ms | 189k | 72ms (1.4×) | 19.7 MiB | 0.05M | 152.5 MiB | median of 5 (48ms–54ms), file appears → epoch committed; epoch itself 47.9ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 17ms | 58 | 20ms (1.1×) | 322 KiB | 0.00M | 112.6 MiB | median of 10 (15ms–21ms), file appears → epoch committed; epoch itself 15.1ms (median); per update: 15 objects written, 1 full syncs, 6 barriers, 24 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 521ms | 19k | 667ms (1.3×) | 151.7 MiB | 0.22M | 165.0 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 1.821s | 610k | 3.824s (2.1×) | 1.21 GiB | 6.48M | 541.0 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 2.904s | 382k | 6.353s (2.2×) | 989.4 MiB | 6.26M | 735.1 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 2.293s | 663k | 3.456s (1.5×) | 704.0 MiB | 7.09M | 321.4 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 1.224s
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
