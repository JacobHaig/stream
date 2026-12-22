### End-to-end benchmarks (full: 1000000 rows in 100 files, 100000 users)

- darwin/arm64, Apple M5, GOMAXPROCS=8, go1.27.4
- run 1 load average before: 101.56 78.75 61.62
- run 1 load average after: 125.20 91.72 68.78
- each figure is the median of 1 runs

| Step | Rows | Wall | Rows/s | CPU | Allocated | Allocs | Peak heap | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| initial load, bronze only (JSON → table) | 1000000 | 1.446s | 691k | 3.208s (2.2×) | 352.5 MiB | 1.12M | 266.4 MiB |  |
| initial load, bronze + silver | 1000000 | 2.183s | 458k | 4.08s (1.9×) | 470.7 MiB | 2.83M | 406.1 MiB |  |
| initial load, bronze + silver + gold GROUP BY | 1000000 | 2.553s | 392k | 4.174s (1.6×) | 508.6 MiB | 2.83M | 411.9 MiB |  |
| initial load, full medallion (Go API) | 1000000 | 5.362s | 187k | 6.929s (1.3×) | 927.0 MiB | 6.18M | 670.4 MiB | +152000 CDC events; state 25.7 MiB, tables 103.8 MiB |
| initial load, full medallion (SQL) | 1000000 | 2.614s | 383k | 6.017s (2.3×) | 983.4 MiB | 6.19M | 715.8 MiB |  |
| +10000 rows in 1 file, new engine per update | 10000 | 369ms | 27k | 535ms (1.5×) | 138.8 MiB | 0.18M | 153.6 MiB | median of 5 (216ms–572ms); state 26.8 MiB |
| +10000 rows in 1 file, running engine (5 ms poll) | 10000 | 59ms | 169k | 87ms (1.5×) | 19.5 MiB | 0.05M | 146.1 MiB | median of 5 (56ms–63ms), file appears → epoch committed; epoch itself 56.7ms (median); per update: 17 objects written, 1 full syncs, 6 barriers, 27 plain fsyncs |
| +1 row in 1 file, running engine (1 ms poll) | 1 | 36ms | 28 | 27ms (0.7×) | 362 KiB | 0.00M | 113.3 MiB | median of 10 (21ms–41ms), file appears → epoch committed; epoch itself 32.2ms (median); per update: 15 objects written, 1 full syncs, 6 barriers, 24 plain fsyncs |
| +10000 rows with a new field `campaign` | 10000 | 273ms | 37k | 567ms (2.1×) | 151.3 MiB | 0.21M | 141.7 MiB | written: page_views_raw 10000, page_views 8548, views_per_page 120, users 0, views_per_country 72 |
| silver filter edited: recompute by difference | 1110010 | 2.665s | 417k | 4.418s (1.7×) | 1.21 GiB | 6.48M | 507.9 MiB | written: page_views 105514 of 841331, views_per_page 120 of 60, views_per_country 72 of 36 |
| same edited pipeline, from scratch (comparison) | 1110010 | 3.458s | 321k | 6.512s (1.9×) | 991.1 MiB | 6.26M | 720.1 MiB |  |
| AUTO CDC only: 1000000 users, 1520000 events | 1520000 | 3.111s | 489k | 3.911s (1.3×) | 700.2 MiB | 7.09M | 325.9 MiB | per 1M users: state 51.0 MiB, table 16.8 MiB |

- data: 1000000 page views in 100 JSON files (212.0 MiB), 100000 users with 152000 CDC events in 10 CSV files; generated in 1.409s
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
