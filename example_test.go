package stream_test

import (
	"fmt"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/sql/bind"
)

// A bronze, silver and gold pipeline with no Go structs, in small steps.
func Example() {
	// Step 1: a pipeline.
	p := stream.NewPipeline("shop", stream.Storage("mem://lake"))

	// Step 2: read JSON files; the schema comes from the data.
	viewFiles := p.ReadFiles("page_view_files", "mem://landing/page_views/", stream.JSON)

	// Step 3: bronze keeps the raw rows.
	raw := p.StreamingTable("page_views_raw", viewFiles)

	// Step 4: silver keeps three columns and drops rows without a user.
	columns := raw.Select("user_id", "page", "day")
	hasUser := stream.Expect("has_user", stream.Col("user_id").IsNotNull(), stream.Drop)
	views := p.StreamingTable("page_views", columns, hasUser)

	// Step 5: gold counts views per day.
	perDay := views.GroupBy("day").Agg(stream.Count().As("views"))
	p.MaterializedView("views_per_day", perDay)

	// Step 6: check the pipeline and look at its plan.
	pl, err := p.Plan()
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Print(bind.FormatPipeline(pl))
	// Output:
	// table page_views STREAMING TABLE
	//   expect has_user (user_id IS NOT NULL) on violation DROP ROW
	//   project user_id, page, day
	//     scan page_views_raw
	// table page_views_raw STREAMING TABLE
	//   scan source page_view_files = read_files('mem://landing/page_views/', format => 'json')
	// table views_per_day MATERIALIZED VIEW
	//   aggregate keys (day) aggs (count(*) AS views)
	//     scan page_views
}

// SQL text can be used inside Go wherever a condition or a select list is
// expected.
func ExampleDataFrame_Where() {
	p := stream.NewPipeline("shop")
	raw := p.ReadTable("page_views_raw")

	// Keep rows with a user, using SQL text.
	withUser := raw.Where("user_id IS NOT NULL")

	// Compute columns, using SQL text.
	clean := withUser.SelectExpr("lower(page) AS page", "day")

	n, _ := clean.Plan()
	fmt.Print(bind.Format(n))
	// Output:
	// project lower(page) AS page, day
	//   filter (user_id IS NOT NULL)
	//     scan page_views_raw
}

// AutoCDC keeps the latest row per key from change events.
func ExamplePipeline_AutoCDC() {
	p := stream.NewPipeline("shop")

	// The change events: one row per insert, update or delete.
	events := p.ReadFiles("user_files", "mem://landing/users/", stream.CSV)

	// The rules: which column is the key, which orders events, and which
	// events delete.
	key := stream.Keys("id")
	order := stream.SequenceBy("seq")
	isDelete := stream.DeleteWhen(stream.Col("op").Eq("delete"))
	dropColumns := stream.Except("op", "seq")

	p.AutoCDC("users", events, key, order, isDelete, dropColumns)

	pl, _ := p.Plan()
	fmt.Print(bind.FormatPipeline(pl))
	// Output:
	// table users AUTO CDC SCD1
	//   keys (id) sequence by seq delete when (op = 'delete') columns * except (op, seq)
	//   scan source user_files = read_files('mem://landing/users/', format => 'csv')
}

// A Go function used in a query.
func ExampleFunc() {
	p := stream.NewPipeline("shop")
	perCountry := p.ReadTable("views_per_country")

	// Wrap a Go function. Its types are checked when the pipeline is built.
	isVIP := stream.Func("is_vip", func(country string, views int64) bool {
		return views > 100
	})

	// Call it with columns.
	vips := perCountry.Where(isVIP.Call(stream.Col("country"), stream.Col("views")))

	n, _ := vips.Plan()
	fmt.Print(bind.Format(n))
	// Output:
	// filter is_vip(country, views)
	//   scan views_per_country
}

// Where a table is stored: its pipeline's storage joined with its name.
func ExampleTableLocation() {
	fmt.Println(stream.TableLocation("s3://lake/shop", "users"))
	fmt.Println(stream.TableLocation("s3://lake/shop?region=eu", "users"))

	p := stream.NewPipeline("shop", stream.Storage("mem://lake"))
	fmt.Println(p.TableLocation("page_views"))
	// Output:
	// s3://lake/shop/users
	// s3://lake/shop/users?region=eu
	// mem://lake/page_views
}
