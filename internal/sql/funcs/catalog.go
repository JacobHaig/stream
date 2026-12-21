package funcs

func p(name string, accepts TypeSet) Param { return Param{Name: name, Accepts: accepts} }

func constant(name string, accepts TypeSet) Param {
	return Param{Name: name, Accepts: accepts, Const: true}
}

// catalog lists the built-in functions, sorted by name. It covers plan
// §4.5: the aggregates, COALESCE, the string, date and JSON functions, plus a
// few small helpers that the planner can implement in a line or two.
var catalog = []*Func{
	{
		Name: "abs", Class: Scalar, Params: []Param{p("x", Numeric)}, MinArgs: 1,
		Rule: SameAsFirst, Deterministic: true,
		Doc: "abs(x): the absolute value of x.",
	},
	{
		Name: "array", Class: Scalar, Params: []Param{p("value", AnyType)}, MinArgs: 0, Variadic: true,
		Rule: Fixed, Returns: Array, Deterministic: true,
		Doc: "array(value, ...): an array of values with a common type.",
	},
	{
		Name: "avg", Aliases: []string{"mean"}, Class: Aggregate, Params: []Param{p("x", Numeric)}, MinArgs: 1,
		Rule: AvgRule, Deterministic: true, Distinct: true,
		Doc: "avg(x): the mean of the non-null values; NULL for an empty group. DOUBLE, or DECIMAL for a DECIMAL argument.",
	},
	{
		Name: "coalesce", Class: Scalar, Params: []Param{p("x", AnyType)}, MinArgs: 1, Variadic: true,
		Rule: CommonOfAll, Deterministic: true,
		Doc: "coalesce(x, ...): the first argument that is not NULL.",
	},
	{
		Name: "concat", Class: Scalar, Params: []Param{p("x", AnyType)}, MinArgs: 1, Variadic: true,
		Rule: Fixed, Returns: String, Deterministic: true,
		Doc: "concat(x, ...): the arguments as strings, joined. NULL if any argument is NULL.",
	},
	{
		Name: "concat_ws", Class: Scalar, Params: []Param{p("sep", Text), p("x", AnyType)}, MinArgs: 1, Variadic: true,
		Rule: Fixed, Returns: String, Deterministic: true,
		Doc: "concat_ws(sep, x, ...): the non-null arguments as strings, joined with sep.",
	},
	{
		Name: "count", Class: Aggregate, Params: []Param{p("x", AnyType)}, MinArgs: 1, Variadic: true,
		Rule: Fixed, Returns: Int, Deterministic: true, Star: true, Distinct: true,
		Doc: "count(*): the number of rows. count(x, ...): the number of rows where no argument is NULL. count(DISTINCT x, ...): the number of distinct such values.",
	},
	{
		Name: "count_if", Class: Aggregate, Params: []Param{p("cond", Boolean)}, MinArgs: 1,
		Rule: Fixed, Returns: Int, Deterministic: true,
		Doc: "count_if(cond): the number of rows where cond is TRUE.",
	},
	{
		Name: "current_date", Class: Scalar, Rule: Fixed, Returns: Date, Deterministic: false,
		Doc: "current_date(): the date at the start of the update, in UTC. May also be written without parentheses.",
	},
	{
		Name: "current_timestamp", Aliases: []string{"now"}, Class: Scalar, Rule: Fixed, Returns: Timestamp, Deterministic: false,
		Doc: "current_timestamp(): the time at the start of the update. May also be written without parentheses.",
	},
	{
		Name: "date_add", Class: Scalar, Params: []Param{p("start", Of(Date, Timestamp, String)), p("days", Integer)}, MinArgs: 2,
		Rule: Fixed, Returns: Date, Deterministic: true,
		Doc: "date_add(start, days): the date days after start.",
	},
	{
		Name: "date_part", Class: Scalar, Params: []Param{constant("field", Text), p("source", Temporal)}, MinArgs: 2,
		Rule: Fixed, Returns: Int, Deterministic: true,
		Doc: "date_part(field, source): a part of a date or timestamp as an integer. field is one of YEAR, QUARTER, MONTH, WEEK, DAY, DAYOFWEEK, DAYOFYEAR, HOUR, MINUTE, SECOND. extract(field FROM source) is parsed as this function.",
	},
	{
		Name: "date_sub", Class: Scalar, Params: []Param{p("start", Of(Date, Timestamp, String)), p("days", Integer)}, MinArgs: 2,
		Rule: Fixed, Returns: Date, Deterministic: true,
		Doc: "date_sub(start, days): the date days before start.",
	},
	{
		Name: "date_trunc", Class: Scalar, Params: []Param{constant("unit", Text), p("ts", Of(Date, Timestamp, String))}, MinArgs: 2,
		Rule: Fixed, Returns: Timestamp, Deterministic: true,
		Doc: "date_trunc(unit, ts): ts truncated to unit: YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE, SECOND, MILLISECOND or MICROSECOND.",
	},
	{
		Name: "datediff", Class: Scalar, Params: []Param{p("end", Of(Date, Timestamp, String)), p("start", Of(Date, Timestamp, String))}, MinArgs: 2,
		Rule: Fixed, Returns: Int, Deterministic: true,
		Doc: "datediff(end, start): the number of days from start to end.",
	},
	{
		Name: "day", Aliases: []string{"dayofmonth"}, Class: Scalar, Params: []Param{p("d", Temporal)}, MinArgs: 1,
		Rule: Fixed, Returns: Int, Deterministic: true,
		Doc: "day(d): the day of the month, 1 to 31.",
	},
	{
		Name: "element_at", Class: Scalar, Params: []Param{p("collection", Of(Array, Map)), p("key", Of(Int, String))}, MinArgs: 2,
		Rule: Fixed, Returns: Null, Deterministic: true,
		Doc: "element_at(collection, key): array indices start at 1, negatives count from the end and 0 is an error. Missing indices and map keys give NULL.",
	},
	{
		Name: "explode", Class: Generator, Params: []Param{p("collection", Of(Array, Map))}, MinArgs: 1,
		Rule: Fixed, Returns: Null, Deterministic: true,
		Doc: "explode(collection): one row for each element of an array (column col) or each entry of a map (columns key and value). Write it as a whole select item; no row for a NULL or empty input.",
	},
	{
		Name: "explode_outer", Class: Generator, Params: []Param{p("collection", Of(Array, Map))}, MinArgs: 1,
		Rule: Fixed, Returns: Null, Deterministic: true,
		Doc: "explode_outer(collection): as explode, and one row of NULLs for a NULL or empty input.",
	},
	{
		Name: "from_json", Class: Scalar, Params: []Param{p("json", Text), constant("schema", Text)}, MinArgs: 2,
		Rule: Fixed, Returns: Struct, Deterministic: true,
		Doc: "from_json(json, schema): the JSON text read into the type the schema declares, such as 'a INT, b ARRAY<STRING>' (a STRUCT), 'ARRAY<INT>' or 'MAP<STRING, BIGINT>'; NULL if the text is not valid JSON, and NULL for a field that does not fit its type.",
	},
	{
		Name: "get_json_object", Class: Scalar, Params: []Param{p("json", Text), constant("path", Text)}, MinArgs: 2,
		Rule: Fixed, Returns: String, Deterministic: true,
		Doc: "get_json_object(json, path): the value at a JSONPath such as '$.a.b[0]' in the JSON text, as a string; NULL if the path is missing or the text is not valid JSON.",
	},
	{
		Name: "greatest", Class: Scalar, Params: []Param{p("x", AnyType)}, MinArgs: 2, Variadic: true,
		Rule: CommonOfAll, Deterministic: true,
		Doc: "greatest(x, y, ...): the largest non-null argument.",
	},
	{
		Name: "hour", Class: Scalar, Params: []Param{p("ts", Temporal)}, MinArgs: 1,
		Rule: Fixed, Returns: Int, Deterministic: true,
		Doc: "hour(ts): the hour, 0 to 23.",
	},
	{
		Name: "if", Aliases: []string{"iff"}, Class: Scalar, Params: []Param{p("cond", Boolean), p("then", AnyType), p("else", AnyType)}, MinArgs: 3,
		Rule: CommonOfRest, Deterministic: true,
		Doc: "if(cond, a, b): a if cond is TRUE, else b.",
	},
	{
		Name: "ifnull", Aliases: []string{"nvl"}, Class: Scalar, Params: []Param{p("x", AnyType), p("y", AnyType)}, MinArgs: 2,
		Rule: CommonOfAll, Deterministic: true,
		Doc: "ifnull(x, y): x if it is not NULL, else y.",
	},
	{
		Name: "least", Class: Scalar, Params: []Param{p("x", AnyType)}, MinArgs: 2, Variadic: true,
		Rule: CommonOfAll, Deterministic: true,
		Doc: "least(x, y, ...): the smallest non-null argument.",
	},
	{
		Name: "length", Aliases: []string{"char_length", "character_length", "len"}, Class: Scalar, Params: []Param{p("s", Of(String, Bytes))}, MinArgs: 1,
		Rule: Fixed, Returns: Int, Deterministic: true,
		Doc: "length(s): the number of characters in a string, or of bytes in a BINARY value.",
	},
	{
		Name: "lower", Aliases: []string{"lcase"}, Class: Scalar, Params: []Param{p("s", Text)}, MinArgs: 1,
		Rule: Fixed, Returns: String, Deterministic: true,
		Doc: "lower(s): s in lower case.",
	},
	{
		Name: "ltrim", Class: Scalar, Params: []Param{p("s", Text), p("chars", Text)}, MinArgs: 1,
		Rule: Fixed, Returns: String, Deterministic: true,
		Doc: "ltrim(s [, chars]): s without leading spaces, or without leading characters from chars. trim(LEADING chars FROM s) is parsed as ltrim(s, chars).",
	},
	{
		Name: "map", Class: Scalar, Params: []Param{p("argument", AnyType)}, MinArgs: 0, Variadic: true,
		Rule: Fixed, Returns: Map, Deterministic: true,
		Doc: "map(key, value, ...): a map with distinct, non-null STRING keys and values of a common type.",
	},
	{
		Name: "max", Class: Aggregate, Params: []Param{p("x", AnyType)}, MinArgs: 1,
		Rule: SameAsFirst, Deterministic: true, Distinct: true,
		Doc: "max(x): the largest non-null value; NULL for an empty group.",
	},
	{
		Name: "min", Class: Aggregate, Params: []Param{p("x", AnyType)}, MinArgs: 1,
		Rule: SameAsFirst, Deterministic: true, Distinct: true,
		Doc: "min(x): the smallest non-null value; NULL for an empty group.",
	},
	{
		Name: "minute", Class: Scalar, Params: []Param{p("ts", Temporal)}, MinArgs: 1,
		Rule: Fixed, Returns: Int, Deterministic: true,
		Doc: "minute(ts): the minute, 0 to 59.",
	},
	{
		Name: "month", Class: Scalar, Params: []Param{p("d", Temporal)}, MinArgs: 1,
		Rule: Fixed, Returns: Int, Deterministic: true,
		Doc: "month(d): the month, 1 to 12.",
	},
	{
		Name: "named_struct", Class: Scalar, Params: []Param{p("argument", AnyType)}, MinArgs: 0, Variadic: true,
		Rule: Fixed, Returns: Struct, Deterministic: true,
		Doc: "named_struct(name, value, ...): a struct with constant string field names in argument order.",
	},
	{
		Name: "nullif", Class: Scalar, Params: []Param{p("x", AnyType), p("y", AnyType)}, MinArgs: 2,
		Rule: SameAsFirst, Deterministic: true,
		Doc: "nullif(x, y): NULL if x = y, else x.",
	},
	{
		Name: "posexplode", Class: Generator, Params: []Param{p("collection", Of(Array, Map))}, MinArgs: 1,
		Rule: Fixed, Returns: Null, Deterministic: true,
		Doc: "posexplode(collection): as explode, with a column pos first: the position of the element, from 0.",
	},
	{
		Name: "posexplode_outer", Class: Generator, Params: []Param{p("collection", Of(Array, Map))}, MinArgs: 1,
		Rule: Fixed, Returns: Null, Deterministic: true,
		Doc: "posexplode_outer(collection): as posexplode, and one row of NULLs for a NULL or empty input.",
	},
	{
		Name: "read_files", Class: Table, Params: []Param{constant("path", Text)}, MinArgs: 1,
		NamedOptions: true, Deterministic: true,
		Doc: "read_files(path, format => 'json' | 'csv', option => value, ...): the files under path as a table. Read with STREAM, it is an incremental source of new files.",
	},
	{
		Name: "replace", Class: Scalar, Params: []Param{p("s", Text), p("search", Text), p("replacement", Text)}, MinArgs: 2,
		Rule: Fixed, Returns: String, Deterministic: true,
		Doc: "replace(s, search [, replacement]): s with every search replaced by replacement (by default, removed).",
	},
	{
		Name: "round", Class: Scalar, Params: []Param{p("x", Numeric), constant("digits", Integer)}, MinArgs: 1,
		Rule: SameAsFirst, Deterministic: true,
		Doc: "round(x [, digits]): x rounded half up to digits decimal places (default 0).",
	},
	{
		Name: "rtrim", Class: Scalar, Params: []Param{p("s", Text), p("chars", Text)}, MinArgs: 1,
		Rule: Fixed, Returns: String, Deterministic: true,
		Doc: "rtrim(s [, chars]): s without trailing spaces, or without trailing characters from chars. trim(TRAILING chars FROM s) is parsed as rtrim(s, chars).",
	},
	{
		Name: "second", Class: Scalar, Params: []Param{p("ts", Temporal)}, MinArgs: 1,
		Rule: Fixed, Returns: Int, Deterministic: true,
		Doc: "second(ts): the second, 0 to 59.",
	},
	{
		Name: "size", Class: Scalar, Params: []Param{p("collection", Of(Array, Map))}, MinArgs: 1,
		Rule: Fixed, Returns: Int, Deterministic: true,
		Doc: "size(collection): number of elements or entries, including NULL values. NULL for a NULL collection.",
	},
	{
		Name: "stddev_pop", Class: Aggregate, Params: []Param{p("x", Numeric)}, MinArgs: 1,
		Rule: Fixed, Returns: Float, Deterministic: true, Distinct: true,
		Doc: "stddev_pop(x): the population standard deviation of the non-null values; NULL for an empty group. DOUBLE, worked out from exact sums and rounded once.",
	},
	{
		Name: "stddev_samp", Aliases: []string{"stddev", "std"}, Class: Aggregate, Params: []Param{p("x", Numeric)}, MinArgs: 1,
		Rule: Fixed, Returns: Float, Deterministic: true, Distinct: true,
		Doc: "stddev_samp(x): the sample standard deviation of the non-null values; NULL for a group of fewer than two. DOUBLE, worked out from exact sums and rounded once.",
	},
	{
		Name: "substring", Aliases: []string{"substr"}, Class: Scalar, Params: []Param{p("s", Text), p("pos", Integer), p("len", Integer)}, MinArgs: 2,
		Rule: Fixed, Returns: String, Deterministic: true,
		Doc: "substring(s, pos [, len]): the part of s from the 1-based position pos (negative counts from the end), of at most len characters. substring(s FROM pos FOR len) is parsed as this function.",
	},
	{
		Name: "sum", Class: Aggregate, Params: []Param{p("x", Numeric)}, MinArgs: 1,
		Rule: SumRule, Deterministic: true, Distinct: true,
		Doc: "sum(x): the sum of the non-null values; NULL for an empty group. BIGINT for integers, DOUBLE for floats, DECIMAL for decimals.",
	},
	{
		Name: "to_date", Class: Scalar, Params: []Param{p("x", Of(String, Date, Timestamp)), constant("fmt", Text)}, MinArgs: 1,
		Rule: Fixed, Returns: Date, Deterministic: true,
		Doc: "to_date(x [, fmt]): x as a DATE, parsing a string with the Databricks datetime pattern fmt (default yyyy-MM-dd); NULL if it does not parse.",
	},
	{
		Name: "to_json", Class: Scalar, Params: []Param{p("value", Nested)}, MinArgs: 1,
		Rule: Fixed, Returns: String, Deterministic: true,
		Doc: "to_json(value): an ARRAY, STRUCT or MAP as JSON text; a DECIMAL is written as a string of its digits.",
	},
	{
		Name: "to_timestamp", Class: Scalar, Params: []Param{p("x", Of(String, Date, Timestamp)), constant("fmt", Text)}, MinArgs: 1,
		Rule: Fixed, Returns: Timestamp, Deterministic: true,
		Doc: "to_timestamp(x [, fmt]): x as a TIMESTAMP, parsing a string with the Databricks datetime pattern fmt (default: ISO 8601); NULL if it does not parse.",
	},
	{
		Name: "trim", Aliases: []string{"btrim"}, Class: Scalar, Params: []Param{p("s", Text), p("chars", Text)}, MinArgs: 1,
		Rule: Fixed, Returns: String, Deterministic: true,
		Doc: "trim(s [, chars]): s without leading and trailing spaces, or characters from chars. trim(BOTH chars FROM s) is parsed as trim(s, chars). Note the order: the string comes first.",
	},
	{
		Name: "upper", Aliases: []string{"ucase"}, Class: Scalar, Params: []Param{p("s", Text)}, MinArgs: 1,
		Rule: Fixed, Returns: String, Deterministic: true,
		Doc: "upper(s): s in upper case.",
	},
	{
		Name: "var_pop", Class: Aggregate, Params: []Param{p("x", Numeric)}, MinArgs: 1,
		Rule: Fixed, Returns: Float, Deterministic: true, Distinct: true,
		Doc: "var_pop(x): the population variance of the non-null values; NULL for an empty group. DOUBLE, worked out from exact sums and rounded once.",
	},
	{
		Name: "var_samp", Aliases: []string{"variance"}, Class: Aggregate, Params: []Param{p("x", Numeric)}, MinArgs: 1,
		Rule: Fixed, Returns: Float, Deterministic: true, Distinct: true,
		Doc: "var_samp(x): the sample variance of the non-null values; NULL for a group of fewer than two. DOUBLE, worked out from exact sums and rounded once.",
	},
	{
		Name: "window_end", Class: Scalar, Params: []Param{p("ts", Of(Date, Timestamp, String)), constant("length", Text), constant("start", Text)}, MinArgs: 2,
		Rule: Fixed, Returns: Timestamp, Deterministic: true,
		Doc: "window_end(ts, length[, start]): the end of the tumbling window of length (such as '10 minutes') that holds ts; the end is not in the window. Windows follow each other from 1970-01-01 00:00:00 UTC, moved by start. window(ts, length) in GROUP BY gives it as window.end.",
	},
	{
		Name: "window_start", Class: Scalar, Params: []Param{p("ts", Of(Date, Timestamp, String)), constant("length", Text), constant("start", Text)}, MinArgs: 2,
		Rule: Fixed, Returns: Timestamp, Deterministic: true,
		Doc: "window_start(ts, length[, start]): the start of the tumbling window of length (such as '10 minutes') that holds ts. Windows follow each other from 1970-01-01 00:00:00 UTC, moved by start. window(ts, length) in GROUP BY gives it as window.start.",
	},
	{
		Name: "year", Class: Scalar, Params: []Param{p("d", Temporal)}, MinArgs: 1,
		Rule: Fixed, Returns: Int, Deterministic: true,
		Doc: "year(d): the year.",
	},
}

// unsupported lists Databricks functions the engine does not run, each with
// a hint. The binder reports them as unsupported rather than suggesting a
// built-in whose name happens to look alike (window is not now).
var unsupported = func() map[string]string {
	m := map[string]string{}
	add := func(hint string, names ...string) {
		for _, n := range names {
			m[n] = hint
		}
	}
	add("group by a time window: GROUP BY window(ts, '10 minutes'), and select window.start and window.end",
		"window")
	add("session windows are not supported; group by a tumbling window: GROUP BY window(ts, '10 minutes')",
		"session_window")
	add("select window.end, the end of the window",
		"window_time")
	add("only row_number() OVER (PARTITION BY ... ORDER BY ...) is supported, with a filter that keeps row 1",
		"row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "ntile",
		"lag", "lead", "first_value", "last_value", "nth_value")
	add("use array, map or named_struct to build a nested value",
		"struct", "array_contains",
		"collect_list", "collect_set", "array_agg", "split", "sequence", "map_keys", "map_values")
	add("only explode, explode_outer, posexplode and posexplode_outer are supported",
		"inline", "inline_outer", "stack")
	add("use count(DISTINCT x) for an exact count",
		"approx_count_distinct")
	add("use from_json(column, 'a INT, ...') to read JSON text, or get_json_object(column, '$.path') for one field",
		"schema_of_json", "json_tuple")
	return m
}()
