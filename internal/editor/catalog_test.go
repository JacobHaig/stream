package editor

import (
	"regexp"
	"slices"
	"testing"
)

// Exercise every palette control through compact SQL and back. Rebuild from
// the parsed fields so preserving original SQL cannot hide a broken form.
func TestRegistryRoundTrip(t *testing.T) {
	doc := demo(landing(t))
	doc.Lookup("n_read").Fields["max_files"] = "2"
	doc.Lookup("n_sink").Fields["comment"] = "by region"
	doc.Nodes = append(doc.Nodes,
		&Node{NodeID: "raw", Kind: "streaming_table", Fields: fieldsOf("name", "orders", "comment", "source")},
		&Node{NodeID: "added", Kind: "with_column", Fields: fieldsOf("name", "ref", "expression", "nodeID")},
		&Node{NodeID: "picked", Kind: "select", Fields: fieldsOf("columns", "ref")},
		&Node{NodeID: "matched", Kind: "join", Fields: fieldsOf("kind", "inner", "on", "left_rows.nodeID = right_rows.ref", "left_alias", "left_rows", "right_alias", "right_rows")},
		&Node{NodeID: "joined", Kind: "materialized_view", Fields: fieldsOf("name", "joined", "comment", "matches")})
	doc.Edges[0].FromNode = "raw"
	doc.Edges = append(doc.Edges,
		Edge{"n_read", "rows", "raw", "rows"},
		Edge{"raw", "rows", "added", "rows"},
		Edge{"added", "rows", "picked", "rows"},
		Edge{"raw", "rows", "matched", "left"},
		Edge{"picked", "rows", "matched", "right"},
		Edge{"matched", "rows", "joined", "rows"})
	doc.Nodes = append(doc.Nodes,
		&Node{NodeID: "catalog", Kind: "read_table", Fields: fieldsOf("location", catalogFixture(t))},
		&Node{NodeID: "copy", Kind: "materialized_view", Fields: fieldsOf("name", "copied")},
		&Node{NodeID: "manual", Kind: "read_manual", Fields: fieldsOf("csv", "country,amount\nNO,900\n")},
		&Node{NodeID: "lookup", Kind: "streaming_table", Fields: fieldsOf("name", "rates")})
	doc.Edges = append(doc.Edges, Edge{"catalog", "rows", "copy", "rows"}, Edge{"manual", "rows", "lookup", "rows"})
	doc.Nodes = append(doc.Nodes,
		&Node{NodeID: "projected", Kind: "project", Fields: fieldsOf("projections", "nodeID AS ref")},
		&Node{NodeID: "unique_rows", Kind: "distinct", Fields: fieldsOf()},
		&Node{NodeID: "unique_refs", Kind: "materialized_view", Fields: fieldsOf("name", "unique_refs")})
	doc.Edges = append(doc.Edges, Edge{"raw", "rows", "projected", "rows"}, Edge{"projected", "rows", "unique_rows", "rows"}, Edge{"unique_rows", "rows", "unique_refs", "rows"})
	chain := columnChain()
	chain.Nodes[0].Fields["csv"] = "id,order,amount,rate,placed\n1,Ada,900,0.5,2026-12-01 10:30:00\n"
	chain.Nodes[len(chain.Nodes)-1].Fields["name"] = "cleaned_orders"
	doc.Nodes = append(doc.Nodes, chain.Nodes...)
	doc.Edges = append(doc.Edges, chain.Edges...)
	before, err := CompileDraft(t.Context(), doc, Options{})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := doc.Generate(Compact, nil)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := FromSQL("shop", sql.Text())
	if err != nil {
		t.Fatal(err)
	}
	parsed.original = nil
	after, err := CompileDraft(t.Context(), parsed, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range before.Tables() {
		if got := after.Table(table.Name); got == nil || got.Fingerprint != table.Fingerprint {
			t.Errorf("plan changed for %s", table.Name)
		}
	}
	// Exercise remote sources without needing a broker or storage credentials.
	// The same for the steps of SQL the planner does not take as it is.
	remote, err := FromSQL("remote", `CREATE OR REFRESH STREAMING TABLE messages (CONSTRAINT keyed EXPECT (key IS NOT NULL) ON VIOLATION DROP ROW)
TBLPROPERTIES ('pipelines.reset.allowed' = 'false') AS SELECT * FROM STREAM read_kafka('prod','orders', maxRecordsPerEpoch => 4096, maxBytesPerEpoch => '4MiB', includeHeaders => true);
 CREATE OR REFRESH MATERIALIZED VIEW archive (CONSTRAINT dated EXPECT (day IS NOT NULL)) CLUSTER BY (day) AS SELECT * FROM read_delta('lake/O''Brien');
CREATE MATERIALIZED VIEW paired AS SELECT * FROM messages JOIN archive USING (key);
CREATE MATERIALIZED VIEW counted AS SELECT key, count(*) AS n FROM messages GROUP BY key HAVING count(*) > 1;
CREATE STREAMING TABLE landed AS SELECT * FROM read_files('landing', format => 'json', ingestMode => 'permissive');
CREATE FLOW more AS INSERT INTO landed BY NAME SELECT * FROM read_files('more', format => 'json');`)
	if err != nil {
		t.Fatal(err)
	}
	remote.original = nil
	generated, err := remote.Generate(Compact, nil)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := FromSQL("remote", generated.Text())
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range reopened.Nodes {
		if node.Kind == "read_kafka" && (node.Field("connection") != "prod" || node.Field("topic") != "orders") || node.Kind == "read_delta" && node.Field("location") != "lake/O'Brien" {
			t.Fatalf("changed connector fields: %+v", node)
		}
	}
	parsed.Nodes = append(parsed.Nodes, reopened.Nodes...)
	token := regexp.MustCompile(`\{(\w+)\}`)
	for _, kind := range Palette() {
		// Some step of the kind fills in each field.
		filled := func(field string) bool {
			for _, node := range parsed.Nodes {
				if node.Kind == kind.Name && node.Field(field) != "" {
					return true
				}
			}
			return false
		}
		if !slices.ContainsFunc(parsed.Nodes, func(node *Node) bool { return node.Kind == kind.Name }) || kind.Summary == "" {
			t.Fatalf("missing registry example or summary for %s", kind.Name)
		}
		for _, field := range kind.Fields {
			if field.Label == "" || !filled(field.Name) {
				t.Errorf("missing field %s.%s", kind.Name, field.Name)
			}
			switch field.Type {
			case FieldChoice, FieldNumber, FieldExpression, FieldColumns, FieldAggregates, FieldText, FieldTableName, FieldFolder, FieldCatalogTable, FieldManualCSV, FieldKafkaConnection, FieldProjections, FieldColumn,
				FieldSQL, FieldExpectations, FieldTableOptions, FieldReadOptions:
			default:
				t.Errorf("unhandled control %s", field.Type)
			}
		}
		for _, match := range token.FindAllStringSubmatch(kind.Summary, -1) {
			if !filled(match[1]) {
				t.Errorf("unknown summary field %s.%s", kind.Name, match[1])
			}
		}
	}
}
