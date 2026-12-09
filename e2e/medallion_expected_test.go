package e2e

// The expected contents of the six tables of the medallion scenario
// (internal/scenario/pageviews) after each day, worked out by hand from the
// files in internal/scenario/pageviews/days.go. Each string is one row, as
// tableRows prints it.

// medallionTables is the expected contents of every table, by name.
type medallionTables map[string][]string

// medallionAfterDay holds the expected tables after days 1 to 4 (index 0 is
// day 1).
var medallionAfterDay = []medallionTables{
	// Day 1: the view without a user is kept in bronze only.
	{
		"page_views_raw": lines(
			"user_id=1 page=/home day=2026-12-01",
			"user_id=2 page=/cart day=2026-12-01",
			"user_id=3 page=/health day=2026-12-01",
			"user_id=NULL page=/home day=2026-12-01",
		),
		"page_views": lines(
			"user_id=1 page=/home day=2026-12-01",
			"user_id=2 page=/cart day=2026-12-01",
			"user_id=3 page=/health day=2026-12-01",
		),
		"page_views_slim": lines(
			"user_id=1 page=/home day=2026-12-01",
			"user_id=2 page=/cart day=2026-12-01",
			"user_id=3 page=/health day=2026-12-01",
		),
		"users": lines(
			"id=1 name=ann country=nl",
			"id=2 name=bob country=de",
			"id=3 name=monitor country=us",
		),
		"views_per_day": lines(
			"day=2026-12-01 views=3",
		),
		"views_per_country": lines(
			"country=de views=1",
			"country=nl views=1",
			"country=us views=1",
		),
	},

	// Day 2: bronze and page_views gain the seq column; their day 1 rows
	// read seq as NULL. page_views_slim keeps three columns. ann moves to
	// be, so her two views count for be.
	{
		"page_views_raw": lines(
			"user_id=1 page=/home day=2026-12-01 seq=NULL",
			"user_id=2 page=/cart day=2026-12-01 seq=NULL",
			"user_id=3 page=/health day=2026-12-01 seq=NULL",
			"user_id=NULL page=/home day=2026-12-01 seq=NULL",
			"user_id=1 page=/pay day=2026-12-02 seq=1",
			"user_id=2 page=/home day=2026-12-02 seq=2",
			"user_id=3 page=/health day=2026-12-02 seq=3",
		),
		"page_views": lines(
			"user_id=1 page=/home day=2026-12-01 seq=NULL",
			"user_id=2 page=/cart day=2026-12-01 seq=NULL",
			"user_id=3 page=/health day=2026-12-01 seq=NULL",
			"user_id=1 page=/pay day=2026-12-02 seq=1",
			"user_id=2 page=/home day=2026-12-02 seq=2",
			"user_id=3 page=/health day=2026-12-02 seq=3",
		),
		"page_views_slim": lines(
			"user_id=1 page=/home day=2026-12-01",
			"user_id=2 page=/cart day=2026-12-01",
			"user_id=3 page=/health day=2026-12-01",
			"user_id=1 page=/pay day=2026-12-02",
			"user_id=2 page=/home day=2026-12-02",
			"user_id=3 page=/health day=2026-12-02",
		),
		"users": lines(
			"id=1 name=ann country=be",
			"id=2 name=bob country=de",
			"id=3 name=monitor country=us",
		),
		"views_per_day": lines(
			"day=2026-12-01 views=3",
			"day=2026-12-02 views=3",
		),
		"views_per_country": lines(
			"country=be views=2",
			"country=de views=2",
			"country=us views=2",
		),
	},

	// Day 3: page_views leaves out "/health". Its two health views go, and
	// so do the monitor's counts in gold. page_views_slim is not edited.
	{
		"page_views_raw": lines(
			"user_id=1 page=/home day=2026-12-01 seq=NULL",
			"user_id=2 page=/cart day=2026-12-01 seq=NULL",
			"user_id=3 page=/health day=2026-12-01 seq=NULL",
			"user_id=NULL page=/home day=2026-12-01 seq=NULL",
			"user_id=1 page=/pay day=2026-12-02 seq=1",
			"user_id=2 page=/home day=2026-12-02 seq=2",
			"user_id=3 page=/health day=2026-12-02 seq=3",
		),
		"page_views": lines(
			"user_id=1 page=/home day=2026-12-01 seq=NULL",
			"user_id=2 page=/cart day=2026-12-01 seq=NULL",
			"user_id=1 page=/pay day=2026-12-02 seq=1",
			"user_id=2 page=/home day=2026-12-02 seq=2",
		),
		"page_views_slim": lines(
			"user_id=1 page=/home day=2026-12-01",
			"user_id=2 page=/cart day=2026-12-01",
			"user_id=3 page=/health day=2026-12-01",
			"user_id=1 page=/pay day=2026-12-02",
			"user_id=2 page=/home day=2026-12-02",
			"user_id=3 page=/health day=2026-12-02",
		),
		"users": lines(
			"id=1 name=ann country=be",
			"id=2 name=bob country=de",
			"id=3 name=monitor country=us",
		),
		"views_per_day": lines(
			"day=2026-12-01 views=2",
			"day=2026-12-02 views=2",
		),
		"views_per_country": lines(
			"country=be views=2",
			"country=de views=2",
		),
	},

	// Day 4: the new "/health" view reaches bronze and page_views_slim
	// only. bob is deleted, so his views no longer count for de.
	{
		"page_views_raw": lines(
			"user_id=1 page=/home day=2026-12-01 seq=NULL",
			"user_id=2 page=/cart day=2026-12-01 seq=NULL",
			"user_id=3 page=/health day=2026-12-01 seq=NULL",
			"user_id=NULL page=/home day=2026-12-01 seq=NULL",
			"user_id=1 page=/pay day=2026-12-02 seq=1",
			"user_id=2 page=/home day=2026-12-02 seq=2",
			"user_id=3 page=/health day=2026-12-02 seq=3",
			"user_id=1 page=/home day=2026-12-04 seq=4",
			"user_id=3 page=/health day=2026-12-04 seq=5",
		),
		"page_views": lines(
			"user_id=1 page=/home day=2026-12-01 seq=NULL",
			"user_id=2 page=/cart day=2026-12-01 seq=NULL",
			"user_id=1 page=/pay day=2026-12-02 seq=1",
			"user_id=2 page=/home day=2026-12-02 seq=2",
			"user_id=1 page=/home day=2026-12-04 seq=4",
		),
		"page_views_slim": lines(
			"user_id=1 page=/home day=2026-12-01",
			"user_id=2 page=/cart day=2026-12-01",
			"user_id=3 page=/health day=2026-12-01",
			"user_id=1 page=/pay day=2026-12-02",
			"user_id=2 page=/home day=2026-12-02",
			"user_id=3 page=/health day=2026-12-02",
			"user_id=1 page=/home day=2026-12-04",
			"user_id=3 page=/health day=2026-12-04",
		),
		"users": lines(
			"id=1 name=ann country=be",
			"id=3 name=monitor country=us",
		),
		"views_per_day": lines(
			"day=2026-12-01 views=2",
			"day=2026-12-02 views=2",
			"day=2026-12-04 views=1",
		),
		"views_per_country": lines(
			"country=be views=3",
		),
	},
}

// medallionDecisions is the engine's expected decision for each table on
// each day (index 0 is day 1). Decisions are made when the pipeline starts,
// before the day's files are read. Day 2's new column is added while the
// files are read, and the tables that gain it change to schema_grew then.
var medallionDecisions = []map[string]string{
	{"page_views_raw": "new", "page_views": "new", "page_views_slim": "new", "users": "new", "views_per_day": "new", "views_per_country": "new"},
	{"page_views_raw": "schema_grew", "page_views": "schema_grew", "page_views_slim": "unchanged", "users": "unchanged", "views_per_day": "unchanged", "views_per_country": "unchanged"},
	{"page_views_raw": "unchanged", "page_views": "recompute", "page_views_slim": "unchanged", "users": "unchanged", "views_per_day": "recompute", "views_per_country": "recompute"},
	{"page_views_raw": "unchanged", "page_views": "unchanged", "page_views_slim": "unchanged", "users": "unchanged", "views_per_day": "unchanged", "views_per_country": "unchanged"},
}
