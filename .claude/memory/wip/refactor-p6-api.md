- 2026-12-15 · refactor/p6-api · tools: list the module's public API surface (1 files)
  P6 is a review of everything this module promises the people who import
- 2026-12-15 · refactor/p6-api · refactor(table)!: make rowblock internal (16 files)
  rowblock is how a table writes its columnar data files: block framing,
- 2026-12-15 · refactor/p6-api · refactor(typed)!: make the reference evaluator internal (7 files)
  ref recomputes a query from scratch so this repo's property tests can
- 2026-12-15 · refactor/p6-api · refactor(typed)!: make the reference evaluator internal (8 files)
  ref recomputes a query from scratch so this repo's property tests can
- 2026-12-15 · refactor/p6-api · style(tools): give apisurface's variables real names (1 files)
- 2026-12-15 · refactor/p6-api · refactor(inspect)!: unexport the helpers only the preview uses (6 files)
  The service needs Preview, Graph, the samples and the dropped rows. How a
- 2026-12-15 · refactor/p6-api · refactor(plan)!: keep one public way to print a plan (7 files)
  Format, FormatPipeline and FormatTable print a plan. NodeString was a
- 2026-12-15 · refactor/p6-api · refactor(observe)!: drop the copies of other packages' names (9 files)
  NormalizeLocation and DecisionFullRefresh repeated table's and engine's.
- 2026-12-15 · refactor/p6-api · refactor!: name an option after what it sets (31 files)
  Most options are a bare noun (engine.Logger, server.Opener), yet a few said
- 2026-12-15 · refactor/p6-api · refactor(budget)!: New is NewTracker (4 files)
  budget.New returned a Tracker, not a Budget. freshness already says
- 2026-12-15 · refactor/p6-api · refactor(table)!: one report of a writer's last commit (5 files)
  LastCommitBytes was the sum of two fields LastCommit already returns.
- 2026-12-15 · refactor/p6-api · refactor(row)!: None is NoEvolution (10 files)
  row.None did not say none of what, and package stream already calls the
- 2026-12-15 · refactor/p6-api · refactor(typed)!: one rule for a table's default location (6 files)
  typed.TableLocation was a second copy of the rule, kept equal by a test.
- 2026-12-15 · refactor/p6-api · refactor!: delete exported methods nothing calls (8 files)
  s3.AllUsage and s3.ResetUsage (a test hook; the tests now subtract two
- 2026-12-15 · refactor/p6-api · refactor(server)!: make the embedded dashboard internal (224 files)
  Only server imports it, to serve its files; server.Dashboard is how a
- 2026-12-15 · refactor/p6-api · refactor(server)!: make the embedded dashboard internal (224 files)
  Only server imports it, to serve its files; server.Dashboard is how a
- 2026-12-15 · refactor/p6-api · refactor(plan,lineage)!: keep the compiler's contract checks inside it (5 files)
  How a promise is built and compared is the compiler's work, so Promise,
- 2026-12-15 · refactor/p6-api · docs: mark P1 to P5, P7 and D7 done, and say how to read check.sh (2 files)
  Each was checked against the code on main.
