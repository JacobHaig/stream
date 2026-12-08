package pageviews

import "github.com/uhstray-io/stream"

// The tables, from raw to refined:
//
//	bronze  page_views_raw     every page view, as it arrived
//	silver  page_views         page views with a user, every column ("SELECT *")
//	silver  page_views_slim    page views with a user, three named columns
//	        users              the latest version of each user (AUTO CDC)
//	gold    views_per_day      number of views per day
//	gold    views_per_country  number of views per country of the user
//
// No table has a declared type. Every schema comes from the data.

// Tables lists the tables in the order the example prints them.
var Tables = []string{
	"page_views_raw",
	"page_views",
	"page_views_slim",
	"users",
	"views_per_day",
	"views_per_country",
}

// GoPipeline defines the pipeline in Go. skipHealthChecks is the day 3
// edit: page_views leaves out the "/health" page.
func GoPipeline(layout Layout, skipHealthChecks bool) *stream.Pipeline {
	// 1. A pipeline named "medallion". Its tables are stored in the lake.
	p := stream.NewPipeline("medallion", stream.Storage(layout.Lake()))

	// 2. Bronze: read the page view files and store every row. The schema
	//    comes from the data. With AddNewColumns, a new field in the files
	//    becomes a new column.
	viewFiles := p.ReadFiles("page_views_raw_files", layout.PageViewFiles(), stream.JSON,
		stream.Evolve(stream.AddNewColumns))
	raw := p.StreamingTable("page_views_raw", viewFiles)

	// 3. The rule for both silver tables: a page view must have a user.
	//    Rows without one are dropped (and counted).
	hasUser := stream.Expect("has_user", "user_id IS NOT NULL", stream.Drop)

	// 4. Silver, all columns: "*" follows the columns of bronze, so a new
	//    column in bronze appears here too.
	allColumns := raw.Select("*")
	if skipHealthChecks {
		allColumns = allColumns.Where("page <> '/health'") // the day 3 edit
	}
	views := p.StreamingTable("page_views", allColumns, hasUser)

	// 5. Silver, named columns: a new column in bronze does not appear here.
	slim := raw.Select("user_id", "page", "day")
	p.StreamingTable("page_views_slim", slim, hasUser)

	// 6. Users: apply the change files to one row per user (AUTO CDC,
	//    SCD type 1). The key is id; seq says which change is newer; a row
	//    with op = 'delete' deletes the user. The op and seq columns are not
	//    stored.
	userFiles := p.ReadFiles("users_cdc_files", layout.UserFiles(), stream.CSV)
	users := p.AutoCDC("users", userFiles,
		stream.Keys("id"),
		stream.SequenceBy("seq"),
		stream.DeleteWhen("op = 'delete'"),
		stream.Except("op", "seq"))

	// 7. Gold: count the views of each day.
	perDay := views.GroupBy("day").Agg(stream.Count().As("views"))
	p.MaterializedView("views_per_day", perDay)

	// 8. Gold: join each view with its user, then count the views of each
	//    country. A view whose user does not exist (or was deleted) has no
	//    match, so it is not counted.
	withUser := views.Join(users, "user_id = id")
	perCountry := withUser.GroupBy("country").Agg(stream.Count().As("views"))
	p.MaterializedView("views_per_country", perCountry)

	return p
}
