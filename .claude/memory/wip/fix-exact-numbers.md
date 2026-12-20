- 2026-12-19 · fix/exact-numbers · fix(plan): fail the run when BIGINT arithmetic leaves its range (16 files)
  Integer +, -, *, unary minus, abs and round with negative digits wrapped
- 2026-12-19 · fix/exact-numbers · docs: plan exact numbers and propose ADR-0026 for DECIMAL (5 files)
  The plan records what the exact sums already fixed, why DOUBLE aggregates
- 2026-12-19 · fix/exact-numbers · feat(row): add an exact DECIMAL kind, stored in rows and table files (17 files)
  internal/decimal holds the arithmetic of a 128-bit unscaled integer and a
- 2026-12-19 · fix/exact-numbers · feat(sql): compute DECIMAL exactly and refuse bare FLOAT (31 files)
  DECIMAL(p, s) now works in SQL and the Go API from parse to stored
