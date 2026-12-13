package parser_test

import (
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/parser"
)

// TestParseContract parses every part of the CONTRACT clause and checks
// that printing and re-parsing give the same tree.
func TestParseContract(t *testing.T) {
	cases := []struct {
		name string
		src  string
		want func(*testing.T, *ast.Contract)
	}{
		{
			name: "columns only",
			src:  "CREATE STREAMING TABLE t CONTRACT (id BIGINT NOT NULL, amount DOUBLE) AS SELECT * FROM s;",
			want: func(t *testing.T, c *ast.Contract) {
				if len(c.Columns) != 2 {
					t.Fatalf("got %d columns, want 2", len(c.Columns))
				}
				if !c.Columns[0].NotNull || c.Columns[1].NotNull {
					t.Errorf("NOT NULL went to the wrong column")
				}
				if c.Mode != ast.ContractFail {
					t.Errorf("the default mode is %s, want FAIL", c.Mode)
				}
			},
		},
		{
			name: "every clause",
			src: `CREATE STREAMING TABLE t CONTRACT (
			        id BIGINT NOT NULL,
			        VERSION '2.3',
			        KEYS (id),
			        ON VIOLATION DROP,
			        ALLOW RESCUED DATA,
			        REQUIRES up (a BIGINT NOT NULL, b STRING) KEYS (a)
			      ) AS SELECT * FROM s;`,
			want: func(t *testing.T, c *ast.Contract) {
				if c.Version == nil || c.Version.Value != "2.3" {
					t.Errorf("version = %v, want 2.3", c.Version)
				}
				if len(c.Keys) != 1 || c.Keys[0].Name != "id" {
					t.Errorf("keys = %v, want id", c.Keys)
				}
				if c.Mode != ast.ContractDrop {
					t.Errorf("mode = %s, want DROP", c.Mode)
				}
				if !c.AllowRescued {
					t.Error("ALLOW RESCUED DATA was not parsed")
				}
				if len(c.Requires) != 1 {
					t.Fatalf("got %d requirements, want 1", len(c.Requires))
				}
				req := c.Requires[0]
				if req.Input.Name != "up" || len(req.Columns) != 2 || len(req.Keys) != 1 {
					t.Errorf("requirement = %+v", req)
				}
			},
		},
		{
			name: "quarantine",
			src:  "CREATE STREAMING TABLE t CONTRACT (id BIGINT, ON VIOLATION QUARANTINE) AS SELECT * FROM s;",
			want: func(t *testing.T, c *ast.Contract) {
				if c.Mode != ast.ContractQuarantine {
					t.Errorf("mode = %s, want QUARANTINE", c.Mode)
				}
			},
		},
		{
			// None of the clause words is reserved, so a column may be
			// called keys, version, on, allow or requires.
			name: "a column named after a clause",
			src: "CREATE STREAMING TABLE t CONTRACT (keys BIGINT, version STRING, allow BIGINT, " +
				"requires BIGINT, amount DECIMAL(10, 2)) AS SELECT * FROM s;",
			want: func(t *testing.T, c *ast.Contract) {
				if len(c.Columns) != 5 {
					t.Fatalf("got %d columns, want 5: %+v", len(c.Columns), c.Columns)
				}
				if len(c.Requires) != 0 {
					t.Errorf("a column was taken for a requirement: %+v", c.Requires)
				}
				if c.Version != nil || len(c.Keys) != 0 || c.AllowRescued {
					t.Errorf("a column name was taken for a clause: %+v", c)
				}
			},
		},
		{
			name: "with table column definitions",
			src: "CREATE STREAMING TABLE t (id BIGINT NOT NULL, amount DOUBLE) CONTRACT (KEYS (id)) " +
				"AS SELECT * FROM s;",
			want: func(t *testing.T, c *ast.Contract) {
				if len(c.Columns) != 0 {
					t.Errorf("the clause declared columns of its own: %+v", c.Columns)
				}
				if len(c.Keys) != 1 {
					t.Errorf("keys = %v, want id", c.Keys)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			file := mustParse(t, tc.src)
			create, ok := file.Statements[0].(*ast.CreateTable)
			if !ok {
				t.Fatalf("statement is %T, want *ast.CreateTable", file.Statements[0])
			}
			if create.Contract == nil {
				t.Fatal("the CONTRACT clause was not parsed")
			}
			tc.want(t, create.Contract)
			roundTrip(t, file)
		})
	}
}

func TestParseContractErrors(t *testing.T) {
	cases := []struct {
		src  string
		want string
	}{
		{src: "CREATE STREAMING TABLE t CONTRACT (id BIGINT) CONTRACT (id BIGINT) AS SELECT * FROM s;",
			want: "duplicate CONTRACT"},
		{src: "CREATE STREAMING TABLE t CONTRACT (id BIGINT, ON VIOLATION WARN) AS SELECT * FROM s;",
			want: "FAIL, QUARANTINE or DROP"},
		{src: "CREATE STREAMING TABLE t CONTRACT (id BIGINT, KEYS (a), KEYS (b)) AS SELECT * FROM s;",
			want: "duplicate KEYS in CONTRACT"},
		{src: "CREATE STREAMING TABLE t CONTRACT (id BIGINT AS SELECT * FROM s;",
			want: "expected"},
	}
	for _, tc := range cases {
		_, err := parser.ParseFile("test.sql", tc.src)
		if err == nil {
			t.Errorf("%s: want an error", tc.src)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s:\n got  %v\n want it to contain %q", tc.src, err, tc.want)
		}
	}
}
