package bind_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// schemaSource is a source with a fixed schema, so plan.Compile can bind.
type schemaSource struct {
	fakeSource
	schema *row.Schema
}

func (s schemaSource) Schema(context.Context) (*row.Schema, error) { return s.schema, nil }

type schemaSources struct{ noTravel }

func (schemaSources) ReadFiles(name, url string, _ map[string]string) (plan.Source, error) {
	s := row.MustSchema(
		row.Column{ID: 1, Name: "user_id", Kind: row.KindInt, Nullable: true},
		row.Column{ID: 2, Name: "page", Kind: row.KindString, Nullable: true},
	)
	return schemaSource{fakeSource{name: name, desc: url}, s}, nil
}

func (schemaSources) ReadTable(loc string) (plan.Source, error) { return nil, errors.New("no tables") }

// A mistyped column in a SQL file fails plan.Compile with the file, line
// and column of the reference.
func TestCompileErrorPosition(t *testing.T) {
	src := `-- views per page
CREATE OR REFRESH MATERIALIZED VIEW views AS
SELECT page, count(*) AS n
FROM STREAM read_files('mem://x/', format => 'json')
WHERE usr_id > 0
GROUP BY page;
`
	f, err := parser.ParseFile("views.sql", src)
	if err != nil {
		t.Fatal(err)
	}
	tables, err := bind.Files(&bind.Config{Sources: schemaSources{}}, f)
	if err != nil {
		t.Fatal(err)
	}
	_, err = plan.Compile(context.Background(), &plan.Pipeline{Name: "p", Tables: tables})
	var be *plan.BindError
	if !errors.As(err, &be) {
		t.Fatalf("Compile error %v, want a *plan.BindError", err)
	}
	if want := (plan.Pos{File: "views.sql", Line: 5, Column: 7}); be.Pos != want {
		t.Errorf("Pos = %v, want %v", be.Pos, want)
	}
	if !strings.HasPrefix(be.Error(), "views.sql:5:7: plan: table views: column usr_id does not exist; did you mean user_id?") {
		t.Errorf("Error() = %q", be.Error())
	}
}
