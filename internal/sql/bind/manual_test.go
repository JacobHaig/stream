package bind_test

import (
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/internal/sql/token"
	"github.com/uhstray-io/stream/plan"
)

// digest is how a plan shows the rows of a read_manual source.
var digest = regexp.MustCompile(` = read_manual\(sha256 [0-9a-f]{64}\)`)

func TestReadManual(t *testing.T) {
	cases := []struct{ sql, want string }{
		{"SELECT * FROM read_manual('code,name\nUS,x')", lines("scan source q_manual")},
		{"SELECT * FROM STREAM READ_MANUAL('code,name\\nUS,x') AS places", lines("scan source q_manual AS places")},
		{"SELECT one.a FROM read_manual('a\n1') one JOIN read_manual('b\n1') two ON one.a = two.b",
			lines("project one.a", "  join INNER on (one.a = two.b)", "    scan source q_manual AS one", "    scan source q_manual2 AS two")},
		{"SELECT * FROM read_manual('a\n1') UNION ALL SELECT * FROM read_files('x', format => 'csv')",
			lines("union all", "  scan source q_manual", "  scan source q_files = files(x, csv)")},
	}
	for _, test := range cases {
		t.Run(test.sql, func(t *testing.T) {
			got := digest.ReplaceAllString(bindQuery(t, test.sql), "")
			if got != test.want {
				t.Errorf("got\n%swant\n%s", got, test.want)
			}
		})
	}
}

// The quotes and backslashes of SQL are gone before the text is read as
// CSV, and no source factory is needed.
func TestReadManualText(t *testing.T) {
	for _, sql := range []string{
		`SELECT * FROM read_manual('path,owner\nC:\\new,"O''Neil, Ann"')`,
		"SELECT * FROM read_manual(r'path,owner\nC:\\new,\"O''Neil, Ann\"')",
	} {
		node, err := bind.Query(nil, "q", sql)
		if err != nil {
			t.Fatal(err)
		}
		source := node.(plan.Scan).Source
		upto, err := source.Latest(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		batch, err := source.Read(t.Context(), nil, upto)
		if err != nil {
			t.Fatal(err)
		}
		if len(batch.Rows) != 1 || batch.Rows[0].Row.Get(0).Str() != `C:\new` || batch.Rows[0].Row.Get(1).Str() != "O'Neil, Ann" {
			t.Errorf("%s gives %v", sql, batch.Rows)
		}
	}
}

// Each table and flow names its own sources, so an edit of one table does
// not rename the sources of another.
func TestReadManualNames(t *testing.T) {
	got := bindFile(t, `
CREATE STREAMING TABLE zones;
CREATE FLOW north AS INSERT INTO zones BY NAME SELECT * FROM STREAM read_manual('code
N');
CREATE FLOW south AS INSERT INTO zones BY NAME SELECT * FROM STREAM read_manual('code
S');
CREATE MATERIALIZED VIEW other AS SELECT * FROM read_manual('code
S');`)
	for _, name := range []string{"north_manual", "south_manual", "other_manual"} {
		if !strings.Contains(got, "source "+name+" = ") {
			t.Errorf("no source %s in\n%s", name, got)
		}
	}
}

func TestReadManualErrors(t *testing.T) {
	const usage = "read_manual takes one string, the CSV text with its header"
	cases := []struct {
		sql, want string
		col       int
	}{
		{"SELECT * FROM read_manual()", usage, 15},
		{"SELECT * FROM read_manual(a)", usage, 27},
		{"SELECT * FROM read_manual(42)", usage, 27},
		{"SELECT * FROM read_manual(text => 'a')", usage, 27},
		{"SELECT * FROM read_manual('a\n1' || 'b')", usage, 27},
		{"SELECT * FROM read_manual('a\n1', header => true)", usage, 15},
		{"SELECT * FROM read_manual('')", "read_manual: the CSV text is empty", 27},
		{"SELECT * FROM read_manual('a,a')", `read_manual: two columns are named "a"`, 27},
		{"SELECT * FROM read_manual('a,b\n1')", "read_manual: line 2: the row has 1 cells, and the header has 2", 27},
		{"SELECT * FROM read_manuel('a')", "did you mean read_manual?", 15},
	}
	for _, test := range cases {
		t.Run(test.sql, func(t *testing.T) {
			_, err := bind.Query(cfg(), "q.sql", test.sql)
			var placed *token.Error
			if !errors.As(err, &placed) || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error %v, want %q", err, test.want)
			}
			if placed.Pos.Line != 1 || placed.Pos.Col != test.col {
				t.Errorf("the error is at %s, want 1:%d", placed.Pos, test.col)
			}
		})
	}
}

// A mistake in one call is reported with the others of the file.
func TestReadManualErrorsTogether(t *testing.T) {
	file, err := parser.ParseFile("test.sql", "CREATE MATERIALIZED VIEW one AS SELECT * FROM read_manual('a,a');\n"+
		"CREATE MATERIALIZED VIEW two AS SELECT * FROM read_manual('');")
	if err != nil {
		t.Fatal(err)
	}
	_, err = bind.Files(cfg(), file)
	if err == nil || !strings.Contains(err.Error(), "test.sql:1:59") || !strings.Contains(err.Error(), "test.sql:2:59") {
		t.Errorf("error %v, want one at 1:59 and one at 2:59", err)
	}
}
