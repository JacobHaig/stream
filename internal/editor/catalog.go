package editor

import (
	"sort"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/source/kafka"
)

// Group is where a kind sits in the palette.
type Group string

// The groups, in palette order.
const (
	GroupSource    Group = "source"
	GroupTransform Group = "transform"
	GroupSink      Group = "sink"
)

// FieldType says what control the browser draws for a field and how the
// value is read. It is the only thing the browser knows about a field:
// there is no per-kind JavaScript.
type FieldType string

// The field types.
const (
	// FieldText is a line of text.
	FieldText FieldType = "text"
	// FieldNumber is a whole number.
	FieldNumber FieldType = "number"
	// FieldChoice is one of Field.Choices.
	FieldChoice FieldType = "choice"
	// FieldExpression is a scalar expression over the columns that reach
	// the node. The browser autocompletes columns and functions in it and
	// shows its result type and its errors under the exact span.
	FieldExpression FieldType = "expression"
	// FieldColumn is one column name, as the column is called rather than
	// as SQL quotes it: the editor quotes it where it writes it.
	FieldColumn FieldType = "column"
	// FieldColumns is a comma-separated list of column names.
	FieldColumns FieldType = "columns"
	// FieldProjections holds a select list of columns and scalar expressions.
	FieldProjections FieldType = "projections"
	// FieldAggregates is a comma-separated list of aggregate items, such
	// as "count(*) AS n, sum(amount) AS total".
	FieldAggregates FieldType = "aggregates"
	// FieldFolder is a path or URL a source reads.
	FieldFolder FieldType = "folder"
	// FieldCatalogTable is the location of an existing Stream table.
	FieldCatalogTable FieldType = "catalog_table"
	// FieldManualCSV holds CSV text, including a header.
	FieldManualCSV FieldType = "manual_csv"
	// FieldKafkaConnection selects a server profile by name.
	FieldKafkaConnection FieldType = "kafka_connection"
	// FieldTableName names a table this pipeline writes.
	FieldTableName FieldType = "table_name"
	// FieldSQL is SQL as a person wrote it: a whole query or a whole
	// statement, kept as it is.
	FieldSQL FieldType = "sql"
	// FieldExpectations is what goes between the brackets after a table's
	// name: expectations, table rules and column definitions, separated by
	// commas, as written.
	FieldExpectations FieldType = "expectations"
	// FieldTableOptions holds the clauses of a table definition between
	// its comment and AS: CONTRACT, TBLPROPERTIES, PARTITIONED BY and
	// CLUSTER BY, as written.
	FieldTableOptions FieldType = "table_options"
	// FieldReadOptions holds the named arguments of read_files that have
	// no field of their own, such as ingestMode => 'permissive'.
	FieldReadOptions FieldType = "read_options"
)

// Field is one entry of a node's form.
type Field struct {
	kafkaOption string    // SQL name of a named read_kafka argument
	Name        string    `json:"name"`
	Label       string    `json:"label"`
	Type        FieldType `json:"type"`
	Required    bool      `json:"required"`
	Choices     []string  `json:"choices"`
	Default     string    `json:"default,omitempty"`
	Placeholder string    `json:"placeholder,omitempty"`
	Help        string    `json:"help,omitempty"`
}

// Port is one input or output of a node.
type Port struct {
	Name  string `json:"name"`
	Label string `json:"label"`
	// Hint tells a person how to wire the port while nothing is wired to
	// it. A step with one input needs none: there is one place a line
	// can go. A step with two says which port is which.
	Hint string `json:"hint,omitempty"`
}

// Kind is everything the editor knows about one node kind. It is the only
// place a kind is described: the browser's form, the SQL both directions
// of the round trip go through, and the palette all come from here.
type Kind struct {
	Name    string  `json:"name"`
	Label   string  `json:"label"`
	Group   Group   `json:"group"`
	Help    string  `json:"help"`
	Inputs  []Port  `json:"inputs"`
	Outputs []Port  `json:"outputs"`
	Fields  []Field `json:"fields"`
	// Retracts says the rows this step produces can be taken back later,
	// whatever its input does. An aggregate updates its groups; a filter
	// does not.
	Retracts bool `json:"retracts"`
	// Summary is the one line drawn under the node's title on the canvas.
	Summary string `json:"summary"`
	// Build returns the query this step produces, over the queries its
	// inputs produce. A step that can add a clause to its input does, so
	// a chain of steps reads as one query rather than as a pile of
	// brackets.
	Build func(node *Node, inputs []relation) relation `json:"-"`
	// TableKind is the SQL table kind a sink writes ("STREAMING TABLE" or
	// "MATERIALIZED VIEW"); it is empty for a source or a transform.
	TableKind string `json:"table_kind,omitempty"`
	// names is the field that names the column this step writes last,
	// when the step lets a person choose that name.
	names string
}

// Kinds is the registry, by kind name.
var Kinds = map[string]*Kind{}

// PaletteOrder is the order the palette draws the kinds in. It is spelled
// out rather than sorted, because a palette reads best in the order a
// pipeline is built.
var PaletteOrder = []string{"read_files", "read_table", "read_manual", "read_kafka", "read_delta", "filter", "with_column", "rename_column", "drop_columns", "cast_column", "fill_missing", "clean_text", "date_part", "select", "project", "distinct", "aggregate", "join", "streaming_table", "materialized_view", "sql", "sql_statement"}

// Palette returns the kinds in palette order, for the browser.
func Palette() []*Kind {
	out := make([]*Kind, 0, len(Kinds))
	for _, name := range PaletteOrder {
		if kind, known := Kinds[name]; known {
			out = append(out, kind)
		}
	}
	// A kind not in PaletteOrder still reaches the palette, so adding one
	// and forgetting the order line loses nothing.
	rest := make([]string, 0)
	for name := range Kinds {
		if !sortedHas(PaletteOrder, name) {
			rest = append(rest, name)
		}
	}
	sort.Strings(rest)
	for _, name := range rest {
		out = append(out, Kinds[name])
	}

	return out
}

// fillEmpties gives every list a value. A source has no inputs, and a nil
// Go slice is `null` in JSON: a front end would have to guard every list
// it reads. An empty list reads the same in both languages.
func (kind *Kind) fillEmpties() {
	if kind.Inputs == nil {
		kind.Inputs = []Port{}
	}
	if kind.Outputs == nil {
		kind.Outputs = []Port{}
	}
	if kind.Fields == nil {
		kind.Fields = []Field{}
	}
	for index := range kind.Fields {
		if kind.Fields[index].Choices == nil {
			kind.Fields[index].Choices = []string{}
		}
	}
}

func sortedHas(list []string, want string) bool {
	for _, item := range list {
		if item == want {
			return true
		}
	}
	return false
}

var rowsIn = []Port{{Name: "rows", Label: "Rows"}}
var rowsOut = []Port{{Name: "rows", Label: "Rows"}}

func register(kind *Kind) { kind.fillEmpties(); Kinds[kind.Name] = kind }

func init() {
	register(&Kind{
		Name: "read_files", Label: "Read files", Group: GroupSource,
		Help:    "Read a folder of JSON or CSV files. Each run reads only the files that are new.",
		Outputs: rowsOut,
		Fields: []Field{
			{Name: "folder", Label: "Folder", Type: FieldFolder, Required: true,
				Placeholder: "landing/orders", Help: "The folder the files land in."},
			{Name: "format", Label: "Format", Type: FieldChoice, Required: true,
				Choices: []string{"json", "csv"}, Default: "json"},
			{Name: "max_files", Label: "Files per run", Type: FieldNumber,
				Help: "At most this many new files are read in one run. Empty means no limit."},
			{Name: "options", Label: "Other options", Type: FieldReadOptions,
				Placeholder: "ingestMode => 'permissive'",
				Help:        "Other read_files options, separated by commas, such as schemaEvolutionMode => 'addNewColumns'."},
		},
		Summary: "{folder}",
		Build: func(node *Node, _ []relation) relation {
			call := joinText(plain("read_files("), quoted(node, "folder"),
				plain(", format => "), quoted(node, "format"))
			if node.Field("max_files") != "" {
				call = joinText(call, plain(", maxFilesPerEpoch => "), typed(node, "max_files"))
			}
			if node.Field("options") != "" {
				call = joinText(call, plain(", "), inlineExpression(node, "options"))
			}
			return relation{from: joinText(call, plain(")"))}
		},
	})

	register(&Kind{
		Name: "read_table", Label: "Read table", Group: GroupSource,
		Help: "Read an existing Stream table and follow its changes: a table of another pipeline by its name, " +
			"or any table by its location. Write the result to a materialized view.",
		Outputs: rowsOut, Retracts: true,
		Fields: []Field{
			{Name: "location", Label: "Table", Type: FieldCatalogTable, Required: true},
		},
		Summary: "{location}",
		Build: func(node *Node, _ []relation) relation {
			return relation{from: identField(node, "location")}
		},
	})

	register(&Kind{
		Name: "read_manual", Label: "Enter rows", Group: GroupSource,
		Help:    "Type or paste CSV with column names in the first row. These rows are saved in the pipeline SQL.",
		Outputs: rowsOut,
		Fields: []Field{
			{Name: "csv", Label: "CSV rows", Type: FieldManualCSV, Required: true, Placeholder: "country,amount\nNO,900\nSE,100"},
		},
		Summary: "CSV with a header",
		Build: func(node *Node, _ []relation) relation {
			return relation{from: joinText(plain("read_manual("), quoted(node, "csv"), plain(")"))}
		},
	})

	register(&Kind{
		Name: "read_kafka", Label: "Kafka topic", Group: GroupSource,
		Help:    "Choose a server connection and a topic. Each message produces one row.",
		Outputs: rowsOut,
		Fields: []Field{
			{Name: "connection", Label: "Connection", Type: FieldKafkaConnection, Required: true},
			{Name: "topic", Label: "Topic", Type: FieldText, Required: true,
				Help: "Each row includes timestamp, the record time supplied by Kafka."},
			{Name: "max_records", Label: "Records per epoch", Type: FieldNumber, kafkaOption: "maxRecordsPerEpoch",
				Placeholder: strconv.Itoa(kafka.DefaultMaxRecords), Help: "At least 1,024. Leave blank for the default."},
			{Name: "max_bytes", Label: "Bytes per epoch", Type: FieldText, kafkaOption: "maxBytesPerEpoch",
				Placeholder: strconv.Itoa(kafka.DefaultMaxBytes>>20) + " MiB",
				Help:        "Enter bytes or a size such as 8 MiB. An epoch takes at least one record per active partition, even over this limit."},
			{Name: "include_headers", Label: "Include headers", Type: FieldChoice, kafkaOption: "includeHeaders",
				Choices: []string{"false", "true"}, Placeholder: "Default (false)", Help: "Adds a headers column with JSON text."},
		},
		Summary: "{connection} / {topic}",
		Build: func(node *Node, _ []relation) relation {
			call := joinText(plain("read_kafka("), quoted(node, "connection"), plain(", "), quoted(node, "topic"))
			for _, field := range Kinds[node.Kind].Fields {
				if field.kafkaOption == "" || node.Field(field.Name) == "" {
					continue
				}
				value := typed(node, field.Name)
				// Kafka accepts a leading plus, which SQL would parse as
				// an expression instead of a literal.
				if field.Type == FieldText || strings.HasPrefix(node.Field(field.Name), "+") {
					value = quoted(node, field.Name)
				}
				call = joinText(call, plain(", "+field.kafkaOption+" => "), value)
			}
			return relation{from: joinText(call, plain(")"))}
		},
	})
	register(&Kind{
		Name: "read_delta", Label: "Delta Lake", Group: GroupSource,
		Help:    "Read a Delta table from the folder containing _delta_log. Write changes to a materialized view.",
		Outputs: rowsOut, Retracts: true,
		Fields:  []Field{{Name: "location", Label: "Delta folder", Type: FieldText, Required: true}},
		Summary: "{location}",
		Build: func(node *Node, _ []relation) relation {
			return relation{from: joinText(plain("read_delta("), quoted(node, "location"), plain(")"))}
		},
	})

	register(&Kind{
		Name: "filter", Label: "Filter", Group: GroupTransform,
		Help:   "Keep only the rows that satisfy a condition.",
		Inputs: rowsIn, Outputs: rowsOut,
		Fields: []Field{
			{Name: "condition", Label: "Keep rows where", Type: FieldExpression, Required: true,
				Placeholder: "amount > 500"},
		},
		Summary: "{condition}",
		Build: func(node *Node, inputs []relation) relation {
			// A filter adds a WHERE to the step before it when that step
			// has no select list and no grouping of its own.
			out := inputs[0].open(false)
			out.where = typed(node, "condition")
			return out
		},
	})

	register(&Kind{
		Name: "with_column", Label: "Add a column", Group: GroupTransform,
		Help:   "Keep every column and add one more, computed from the others.",
		Inputs: rowsIn, Outputs: rowsOut,
		Fields: []Field{
			{Name: "name", Label: "New column", Type: FieldText, Required: true, Placeholder: "amount_usd"},
			{Name: "expression", Label: "Computed as", Type: FieldExpression, Required: true, Placeholder: "amount * rate",
				Help: "An expression over the columns coming in."},
		},
		Summary: "{name} = {expression}",
		names:   "name",
		Build: func(node *Node, inputs []relation) relation {
			out := inputs[0].open(true)
			out.items = joinText(plain("*, "), inlineExpression(node, "expression"), plain(" AS "),
				identField(node, "name"))
			return out
		},
	})

	register(&Kind{
		Name: "select", Label: "Pick columns", Group: GroupTransform,
		Help:   "Keep only the columns you name, in that order.",
		Inputs: rowsIn, Outputs: rowsOut,
		Fields: []Field{
			{Name: "columns", Label: "Columns", Type: FieldColumns, Required: true,
				Placeholder: "nodeID, country, amount"},
		},
		Summary: "{columns}",
		Build: func(node *Node, inputs []relation) relation {
			out := inputs[0].open(true)
			out.items = typed(node, "columns")
			return out
		},
	})

	register(&Kind{
		Name: "project", Label: "SQL expressions", Group: GroupTransform,
		Help:   "Choose columns and compute new ones with SQL expressions.",
		Inputs: rowsIn, Outputs: rowsOut,
		Fields: []Field{
			{Name: "projections", Label: "Columns and expressions", Type: FieldProjections, Required: true,
				Placeholder: "country, amount * rate AS amount_usd",
				Help:        "Separate items with commas. Use AS to name a result."},
		},
		Summary: "{projections}",
		Build: func(node *Node, inputs []relation) relation {
			out := inputs[0].open(true)
			out.items = typed(node, "projections")
			return out
		},
	})

	register(&Kind{
		Name: "distinct", Label: "Remove duplicates", Group: GroupTransform,
		Help:   "Keep one copy of each row across all columns.",
		Inputs: rowsIn, Outputs: rowsOut,
		Summary: "Unique rows",
		Build: func(_ *Node, inputs []relation) relation {
			out := inputs[0]
			if out.distinct || out.raw != nil {
				out = relation{from: nested(out)}
			}
			out.distinct = true
			return out
		},
	})

	register(&Kind{
		Name: "aggregate", Label: "Group and total", Group: GroupTransform,
		Help:     "One row per group, with totals over the rows in it.",
		Retracts: true,
		Inputs:   rowsIn, Outputs: rowsOut,
		Fields: []Field{
			{Name: "keys", Label: "Group by", Type: FieldColumns, Required: true, Placeholder: "country"},
			{Name: "aggregates", Label: "Totals", Type: FieldAggregates, Required: true,
				Placeholder: "count(*) AS orders, sum(amount) AS total"},
		},
		Summary: "by {keys}",
		Build: func(node *Node, inputs []relation) relation {
			out := inputs[0].open(true)
			out.items = joinText(typed(node, "keys"), plain(", "), typed(node, "aggregates"))
			out.groupBy = typed(node, "keys")
			return out
		},
	})

	register(&Kind{
		Name: "join", Label: "Join", Group: GroupTransform,
		Help:     "Match rows of two inputs on a condition or on columns with the same name.",
		Retracts: true,
		Inputs: []Port{
			{Name: "left", Label: "Left",
				Hint: "Choose the first set of rows. Use the left name in the condition."},
			{Name: "right", Label: "Right",
				Hint: "Choose the rows to match. Use the right name in the condition."},
		},
		Outputs: rowsOut,
		Fields: []Field{
			{Name: "kind", Label: "Join type", Type: FieldChoice, Required: true,
				Choices: joinKindOrder, Default: "inner"},
			{Name: "on", Label: "Matching rows where", Type: FieldExpression,
				Placeholder: "left_rows.id = right_rows.customer_id",
				Help:        "A condition over both inputs. Leave it empty when you give matching columns."},
			{Name: "using", Label: "Matching columns", Type: FieldColumns,
				Placeholder: "customer_id", Help: "Columns with the same name in both inputs, instead of a condition."},
			{Name: "left_alias", Label: "Left name", Type: FieldText, Default: "left_rows",
				Help: "The name of the left rows in the condition. Empty means the table's own name."},
			{Name: "right_alias", Label: "Right name", Type: FieldText, Default: "right_rows",
				Help: "The name of the right rows in the condition. Empty means the table's own name."},
		},
		Summary: "{kind} on {on}",
		Build: func(node *Node, inputs []relation) relation {
			// A join on the left with no name of its own stays one flat
			// chain, a JOIN b ON ... JOIN c ON ..., so that the names in
			// both conditions keep their meaning.
			side := func(rel relation, field string) text {
				named := text(nil)
				switch {
				case node.Field(field) != "":
					named = joinText(plain(" AS "), identField(node, field))
				case node.alias(field) != "":
					named = plain(" AS " + ast.QuoteIdent(node.alias(field)))
				case rel.name != "":
					named = plain(" AS " + ast.QuoteIdent(rel.name))
				}
				if rel.plainSource() && (!rel.join || field == "left_alias" && named == nil) {
					return joinText(rel.from, named)
				}
				return joinText(nested(rel), named)
			}
			kindWord := joinWords[node.Field("kind")]
			if kindWord == "" {
				kindWord = strings.ToUpper(orPlaceholder(node.Field("kind"), "inner")) + " JOIN"
			}
			from := joinText(side(inputs[0], "left_alias"), plain(" ", kindWord, " "), side(inputs[1], "right_alias"))
			switch {
			case node.Field("using") != "":
				from = joinText(from, plain(" USING ("), inlineExpression(node, "using"), plain(")"))
			case node.Field("kind") != "cross":
				from = joinText(from, plain(" ON "), typed(node, "on"))
			}
			return relation{join: true, from: from}
		},
	})

	register(&Kind{
		Name: "sql", Label: "SQL query", Group: GroupSource,
		Help: "A query written in SQL, kept as it is. Name the tables it reads in the query. " +
			"The editor uses this step for a query it cannot draw as steps.",
		Outputs: rowsOut,
		Fields: []Field{
			{Name: "query", Label: "Query", Type: FieldSQL, Required: true,
				Placeholder: "SELECT customer_id, count(*) AS orders FROM orders GROUP BY customer_id HAVING count(*) > 1",
				Help:        "One SELECT, with no semicolon at the end."},
		},
		Summary: "{query}",
		Build: func(node *Node, _ []relation) relation {
			return relation{raw: inlineExpression(node, "query")}
		},
	})

	register(&Kind{
		Name: "sql_statement", Label: "SQL statement", Group: GroupSink,
		Help: "A statement written in SQL, kept as it is, such as CREATE FLOW ... AS AUTO CDC INTO. " +
			"The editor uses this step for a statement it cannot draw as steps.",
		Fields: []Field{
			{Name: "statement", Label: "Statement", Type: FieldSQL, Required: true,
				Placeholder: "CREATE STREAMING TABLE customers",
				Help:        "One statement, with no semicolon at the end."},
		},
		Summary: "{statement}",
		Build:   func(*Node, []relation) relation { return relation{} },
	})

	for _, sink := range []struct {
		name, label, tableKind, help string
	}{
		{"streaming_table", "Streaming table", "STREAMING TABLE",
			"Store the rows as they arrive. Each run appends only what is new."},
		{"materialized_view", "Materialized view", "MATERIALIZED VIEW",
			"Store the answer to the query and keep it up to date as the inputs change."},
	} {
		register(&Kind{
			Name: sink.name, Label: sink.label, Group: GroupSink, Help: sink.help,
			TableKind: sink.tableKind,
			Inputs:    rowsIn, Outputs: rowsOut,
			Fields: []Field{
				{Name: "name", Label: "Table name", Type: FieldTableName, Required: true, Placeholder: "gold_sales"},
				{Name: "comment", Label: "Comment", Type: FieldText, Help: "Shown in the catalog."},
				{Name: "expectations", Label: "Expectations", Type: FieldExpectations,
					Placeholder: "CONSTRAINT positive_amount EXPECT (amount > 0) ON VIOLATION DROP ROW",
					Help: "Rules each row must meet, separated by commas. Without ON VIOLATION a failing row is kept and counted; " +
						"DROP ROW drops it, QUARANTINE keeps it aside and FAIL UPDATE stops the update. " +
						"Table rules (GATE) and column definitions go here too."},
				{Name: "options", Label: "Table options", Type: FieldTableOptions,
					Placeholder: "TBLPROPERTIES ('pipelines.reset.allowed' = 'false')",
					Help:        "CONTRACT, TBLPROPERTIES, PARTITIONED BY and CLUSTER BY, as SQL."},
			},
			Summary: "{name}",
			Build:   func(_ *Node, inputs []relation) relation { return inputs[0] },
		})
	}
}

// joinKindOrder are the join types, as the choice shows them.
var joinKindOrder = []string{"inner", "left", "right", "full", "semi", "anti", "cross"}

// joinWords are the words each join type is written with.
var joinWords = map[string]string{
	"inner": "INNER JOIN", "left": "LEFT JOIN", "right": "RIGHT JOIN", "full": "FULL JOIN",
	"semi": "LEFT SEMI JOIN", "anti": "LEFT ANTI JOIN", "cross": "CROSS JOIN",
}

func orPlaceholder(value, placeholder string) string {
	if value == "" {
		return "(" + placeholder + ")"
	}
	return value
}

// identField is a field written as an identifier: the span still covers
// what the user typed, not the quotes that may be added around it.
func identField(node *Node, name string) text {
	value := node.Field(name)
	quoted := ast.QuoteIdent(value)
	if quoted == value {
		return typed(node, name)
	}
	return text{{text: "`"}, {text: strings.ReplaceAll(value, "`", "``"), node: node.NodeID, field: name}, {text: "`"}}
}
