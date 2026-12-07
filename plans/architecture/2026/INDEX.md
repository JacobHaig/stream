# Architecture decisions — 2026

The year's decision log. One row per ADR, newest last. Detail lives in the monthly
file; this table exists so you can scan a year without opening any of them.

Master index and the rules: [../DECISIONS.md](../DECISIONS.md).
Template: [../TEMPLATE.md](../TEMPLATE.md).

| ADR | Date | Decision | Domain | Status | Confidence | Record |
|-----|------|----------|--------|--------|------------|--------|
| ADR-0001 | 2026-12-07 | Use one Z-set change model (DBSP) for all table kinds | Runtime model | Accepted | High | [2026-12.md](2026-12.md) |
| ADR-0002 | 2026-12-07 | Use the Go standard library only; no third-party modules | Dependencies | Accepted | Medium | [2026-12.md](2026-12.md) |
| ADR-0003 | 2026-12-07 | Get exactly-once output from micro-batch epochs with an offset log and a commit log | Runtime model | Accepted | High | [2026-12.md](2026-12.md) |
| ADR-0004 | 2026-12-07 | Store tables in our own format: a commit log of Z-set delta files | Storage and table format | Accepted | Medium | [2026-12.md](2026-12.md) |
| ADR-0005 | 2026-12-07 | Use generic methods where Go allows, package functions for type-wrapping operators, and an erased runtime graph | API design | Accepted | High | [2026-12.md](2026-12.md) |
| ADR-0006 | 2026-12-07 | Keep operator state in memory with a full snapshot per checkpoint (v1) | Runtime model | Accepted | Medium | [2026-12.md](2026-12.md) |

## Months

- [2026-12](2026-12.md) — ADR-0001 to ADR-0006
