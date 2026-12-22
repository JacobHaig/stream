### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 93.04 83.85 74.48
- run 1 load average after: 61.23 76.27 72.41
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 1.094s | 914k | 3.129s (2.9×) | 344.9 MiB | 1.12M | 258.7 MiB |  |
| initial load, bronze + silver | 1000000 | 1.581s | 632k | 4.063s (2.6×) | 475.9 MiB | 2.83M | 396.8 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 1.568s | 638k | 4.018s (2.6×) | 519.3 MiB | 2.83M | 435.0 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 2.215s | 452k | 5.909s (2.7×) | 895.8 MiB | 6.19M | 724.4 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 1.997s | 501k | 5.717s (2.9×) | 950.6 MiB | 6.19M | 680.8 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 241ms | 41k | 518ms (2.1×) | 138.9 MiB | 0.18M | 153.2 MiB | median of 5 (232ms–343ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 52ms | 194k | 71ms (1.4×) | 18.1 MiB | 0.05M | 144.3 MiB | median of 5 (46ms–71ms), file appears → epoch committed; epoch itself 48.5ms (median); per update: 17 objects written, 1 full syncs, 5 barriers, 26 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 21ms | 47 | 26ms (1.2×) | 320 KiB | 0.00M | 112.2 MiB | median of 10 (15ms–25ms), file appears → epoch committed; epoch itself 20.2ms (median); per update: 15 objects written, 1 full syncs, 6 barriers, 24 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 297ms | 34k | 587ms (2.0×) | 151.5 MiB | 0.21M | 164.8 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 1.553s | 715k | 3.868s (2.5×) | 1.21 GiB | 6.48M | 502.9 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 2.397s | 463k | 6.376s (2.7×) | 1000.9 MiB | 6.26M | 735.2 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 1.853s | 820k | 3.372s (1.8×) | 703.5 MiB | 7.09M | 300.8 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 1.088s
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
