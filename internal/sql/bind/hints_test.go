package bind_test

import (
	"testing"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/plan"
)

// hintSources records the schema hints each read_files call gets.
type hintSources struct {
	noTravel
	hints *[]string
}

func (sources hintSources) ReadFiles(name, url string, opts map[string]string) (plan.Source, error) {
	*sources.hints = append(*sources.hints, opts["schemahints"])
	return fakeSource{name, "files(" + url + ")"}, nil
}

func (hintSources) ReadTable(loc string) (plan.Source, error) {
	return fakeSource{loc, "table(" + loc + ")"}, nil
}

// A declared DECIMAL column that the query takes unchanged from read_files
// becomes a schema hint, so the file source reads its digits exactly. A
// column the query computes, renames or groups is not hinted: its input
// may be another type.
func TestDeclaredDecimalsBecomeSchemaHints(t *testing.T) {
	const columns = "CREATE STREAMING TABLE t (id BIGINT, amount DECIMAL(12, 2), `odd name` DECIMAL) AS "
	for query, want := range map[string]string{
		"SELECT * FROM STREAM read_files('in/', format => 'json')":                                               "`amount` DECIMAL(12,2), `odd name` DECIMAL(10,0)",
		"SELECT id, amount, `odd name` FROM read_files('in/', format => 'json') WHERE id > 1":                    "`amount` DECIMAL(12,2), `odd name` DECIMAL(10,0)",
		"SELECT id, x.amount AS amount, 1 AS `odd name` FROM read_files('in/', format => 'json') x":              "`amount` DECIMAL(12,2)",
		"SELECT * EXCEPT (amount), 1 AS amount FROM read_files('in/', format => 'json')":                         "`odd name` DECIMAL(10,0)",
		"SELECT id, amount * 2 AS amount, 0 AS `odd name` FROM read_files('in/', format => 'json')":              "",
		"SELECT id, other AS amount, 0 AS `odd name` FROM read_files('in/', format => 'json')":                   "",
		"SELECT * FROM read_files('in/', format => 'json', schemaHints => 'amount STRING')":                      "amount STRING",
		"SELECT id, sum(amount) AS amount, 0 AS `odd name` FROM read_files('in/', format => 'json') GROUP BY id": "",
		"SELECT * FROM (SELECT * FROM read_files('in/', format => 'json'))":                                      "",
	} {
		var hints []string
		file, err := parser.ParseFile("test.sql", columns+query+";")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bind.Files(&bind.Config{Sources: hintSources{hints: &hints}}, file); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		if len(hints) != 1 || hints[0] != want {
			t.Errorf("%s\ngot  %q\nwant %q", query, hints, want)
		}
	}
}
