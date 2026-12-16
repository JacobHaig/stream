// Package stream builds declarative, incremental data pipelines over rows
// with no declared types, in the style of Databricks Lakeflow.
//
// There are no Go structs to write. Columns are named by strings, the schema
// of every source is inferred from its data, and it evolves when new fields
// appear. Each table is kept up to date incrementally: an update processes
// only the changes since the last one.
//
// # Writing a pipeline, step by step
//
// Step 1. Make a pipeline and say where its tables are stored.
//
//	p := stream.NewPipeline("shop", stream.Storage("s3://lake/shop"))
//
// Step 2. Read files. The schema comes from the data.
//
//	viewFiles := p.ReadFiles("page_view_files", "s3://landing/page_views/", stream.JSON)
//
// Step 3. Store the raw rows in a streaming table (bronze).
//
//	raw := p.StreamingTable("page_views_raw", viewFiles)
//
// Step 4. Keep the columns you need, and drop rows without a user (silver).
//
//	columns := raw.Select("user_id", "page", "day")
//	hasUser := stream.Expect("has_user", stream.Col("user_id").IsNotNull(), stream.Drop)
//	views := p.StreamingTable("page_views", columns, hasUser)
//
// Step 5. Count views per day in a materialized view (gold).
//
//	perDay := views.GroupBy("day").Agg(stream.Count().As("views"))
//	p.MaterializedView("views_per_day", perDay)
//
// Step 6. Build the pipeline. Every mistake is reported now, before any data
// is read: a misspelled column (with the closest name), a type mismatch, a
// bad SQL fragment.
//
//	program, err := p.Compile(ctx)
//
// Step 7. Run it: give the pipeline to the engine (package engine) with
// Engine.Add. The engine keeps every table up to date, exactly once.
//
// # Expressions
//
// Col("x") names a column, Lit(v) is a constant, and F("lower", ...) calls a
// built-in SQL function. Combine them with methods: Eq, Ne, Lt, Le, Gt, Ge,
// Add, Sub, Mul, Div, And, Or, Not, IsNull, IsNotNull, In, Between, Like,
// Cast and As. Go values given to these methods are constants:
// Col("op").Eq("delete") compares with the string "delete".
//
// Where a whole condition or expression is expected (Where, WithColumn,
// Join, Expect, SequenceBy, DeleteWhen), a string is SQL text:
//
//	raw.Where("user_id IS NOT NULL")
//	raw.SelectExpr("lower(page) AS page", "day")
//
// Where a column is expected (Select, GroupBy, Drop, Keys, Sum, Min, ...),
// a string is a column name.
//
// # Reading files
//
// ReadFiles (read_files in SQL) takes these options:
//
//	Go                          SQL option              meaning
//	Evolve(mode)                schemaEvolutionMode     addNewColumns (default), rescue, failOnNewColumns, none
//	IngestMode(mode)            ingestMode              strict (default) or permissive
//	SkipBad(skip)                skipMode                record (default), segment or file in permissive mode
//	ChunkRetries(count)         chunkRetries            retries per failed read (default 2, zero disables retries)
//	WithSchemaPolicy(policy)    schemaPolicy            evolve (default), growOnce or locked
//	MemoryBound(bytes)          memoryBound             positive raw input size (automatic by default, SQL accepts '64m')
//	Glob(pattern)               pathGlobFilter          read only matching file names
//	MaxFilesPerEpoch(n)         maxFilesPerEpoch        new files per epoch (default 1000; 0: no limit)
//	MaxBytesPerEpoch(n)         maxBytesPerEpoch        bytes per epoch (default 128 MiB; 0: no limit; SQL also takes '64m')
//	SettleFor(d)                settleFor               leave a file alone until it stops changing (default 0: read it at once)
//	FileOption("sep", ";")      sep, delimiter          CSV field separator
//	FileOption("inferSchema", "false")  inferSchema     read every CSV column as a string
//
// SQL option names are not case-sensitive.
//
// # Change data capture
//
// AutoCDC keeps the latest row per key from a stream of change events:
//
//	events := p.ReadFiles("user_files", "s3://landing/users/", stream.CSV)
//	isDelete := stream.Col("op").Eq("delete")
//	users := p.AutoCDC("users", events,
//		stream.Keys("id"), stream.SequenceBy("seq"),
//		stream.DeleteWhen(isDelete), stream.Except("op", "seq"))
//
// # Go functions
//
// Func makes a Go function callable in queries. Its argument and result
// types are checked when the pipeline is built:
//
//	isVIP := stream.Func("is_vip", func(country string, views int64) bool { return views > 100 })
//	vips := perCountry.Where(isVIP.Call(stream.Col("country"), stream.Col("views")))
//
// Register it to call it from SQL text too. Get and Record read typed
// values from rows in custom Go code.
//
// # SQL
//
// The same pipelines can be written in SQL, in .sql files (LoadSQLDir) or
// inside Go (p.SQL, p.SQLFile). SQL and Go build the same logical plan
// (package plan), so a pipeline written either way behaves the same.
package stream
