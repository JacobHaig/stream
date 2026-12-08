package pageviews

// Day is one day of the example: the files that arrive, and whether the
// silver definition has been edited.
type Day struct {
	Number int
	Title  string
	// Files are the new input files, by name inside the landing folder.
	Files []File
	// SilverSkipsHealthChecks is true from the day the silver table
	// page_views is edited to leave out the "/health" page.
	SilverSkipsHealthChecks bool
}

// File is one input file: its name inside the landing folder, and its text.
type File struct {
	Name    string
	Content string
}

// Days are the four days of the example.
var Days = []Day{day1, day2, day3, day4}

// Day 1: the first files.
//
//   - Three page views have a user. One has no user (user_id is null): the
//     silver tables drop it. User 3 is a monitor that calls "/health".
//   - Three users are created: ann (nl), bob (de) and monitor (us).
var day1 = Day{
	Number: 1,
	Title:  "the first files arrive",
	Files: []File{
		{"page_views/day1.jsonl", `{"user_id":1,"page":"/home","day":"2026-12-01"}
{"user_id":2,"page":"/cart","day":"2026-12-01"}
{"user_id":null,"page":"/home","day":"2026-12-01"}
{"user_id":3,"page":"/health","day":"2026-12-01"}
`},
		{"users/day1.csv", `id,name,country,op,seq
1,ann,nl,upsert,1
2,bob,de,upsert,1
3,monitor,us,upsert,1
`},
	},
}

// Day 2: the page view files gain a new field, seq.
//
//   - Bronze and the "SELECT *" silver table gain a seq column. Their old
//     rows are not rewritten: they read seq as NULL.
//   - The silver table with explicit columns keeps its three columns.
//   - ann moves from nl to be.
var day2 = Day{
	Number: 2,
	Title:  `the page view files gain a "seq" field`,
	Files: []File{
		{"page_views/day2.jsonl", `{"user_id":1,"page":"/pay","day":"2026-12-02","seq":1}
{"user_id":2,"page":"/home","day":"2026-12-02","seq":2}
{"user_id":3,"page":"/health","day":"2026-12-02","seq":3}
`},
		{"users/day2.csv", `id,name,country,op,seq
1,ann,be,upsert,2
`},
	},
}

// Day 3: no new files, but the silver table page_views is edited to leave
// out the "/health" page. The engine recomputes it, compares the result with
// what is stored, and commits only the difference: the two "/health" rows
// are removed. The gold tables follow.
var day3 = Day{
	Number:                  3,
	Title:                   `the silver table is edited to leave out "/health"`,
	SilverSkipsHealthChecks: true,
}

// Day 4: a normal day. New files are processed incrementally.
//
//   - The new "/health" view is left out of page_views (the edit stays),
//     but page_views_slim, which was not edited, keeps it.
//   - bob is deleted.
var day4 = Day{
	Number: 4,
	Title:  "a normal day",
	Files: []File{
		{"page_views/day4.jsonl", `{"user_id":1,"page":"/home","day":"2026-12-04","seq":4}
{"user_id":3,"page":"/health","day":"2026-12-04","seq":5}
`},
		{"users/day4.csv", `id,name,country,op,seq
2,bob,de,delete,2
`},
	},
	SilverSkipsHealthChecks: true,
}
