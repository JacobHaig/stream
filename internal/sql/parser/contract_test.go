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
			want: func(t *testing.T, contract *ast.Contract) {
				if len(contract.Columns) != 2 {
					t.Fatalf("got %d columns, want 2", len(contract.Columns))
				}
				if !contract.Columns[0].NotNull || contract.Columns[1].NotNull {
					t.Errorf("NOT NULL went to the wrong column")
				}
				if contract.Mode != ast.ContractFail {
					t.Errorf("the default mode is %s, want FAIL", contract.Mode)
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
			want: func(t *testing.T, contract *ast.Contract) {
				if contract.Version == nil || contract.Version.Value != "2.3" {
					t.Errorf("version = %v, want 2.3", contract.Version)
				}
				if len(contract.Keys) != 1 || contract.Keys[0].Name != "id" {
					t.Errorf("keys = %v, want id", contract.Keys)
				}
				if contract.Mode != ast.ContractDrop {
					t.Errorf("mode = %s, want DROP", contract.Mode)
				}
				if !contract.AllowRescued {
					t.Error("ALLOW RESCUED DATA was not parsed")
				}
				if len(contract.Requires) != 1 {
					t.Fatalf("got %d requirements, want 1", len(contract.Requires))
				}
				req := contract.Requires[0]
				if req.Input.Name != "up" || len(req.Columns) != 2 || len(req.Keys) != 1 {
					t.Errorf("requirement = %+v", req)
				}
			},
		},
		{
			name: "quarantine",
			src:  "CREATE STREAMING TABLE t CONTRACT (id BIGINT, ON VIOLATION QUARANTINE) AS SELECT * FROM s;",
			want: func(t *testing.T, contract *ast.Contract) {
				if contract.Mode != ast.ContractQuarantine {
					t.Errorf("mode = %s, want QUARANTINE", contract.Mode)
				}
			},
		},
		{
			// None of the clause words is reserved, so a column may be
			// called keys, version, on, allow or requires.
			name: "a column named after a clause",
			src: "CREATE STREAMING TABLE t CONTRACT (keys BIGINT, version STRING, allow BIGINT, " +
				"requires BIGINT, amount DECIMAL(10, 2)) AS SELECT * FROM s;",
			want: func(t *testing.T, contract *ast.Contract) {
				if len(contract.Columns) != 5 {
					t.Fatalf("got %d columns, want 5: %+v", len(contract.Columns), contract.Columns)
				}
				if len(contract.Requires) != 0 {
					t.Errorf("a column was taken for a requirement: %+v", contract.Requires)
				}
				if contract.Version != nil || len(contract.Keys) != 0 || contract.AllowRescued {
					t.Errorf("a column name was taken for a clause: %+v", contract)
				}
			},
		},
		{
			name: "with table column definitions",
			src: "CREATE STREAMING TABLE t (id BIGINT NOT NULL, amount DOUBLE) CONTRACT (KEYS (id)) " +
				"AS SELECT * FROM s;",
			want: func(t *testing.T, contract *ast.Contract) {
				if len(contract.Columns) != 0 {
					t.Errorf("the clause declared columns of its own: %+v", contract.Columns)
				}
				if len(contract.Keys) != 1 {
					t.Errorf("keys = %v, want id", contract.Keys)
				}
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			file := mustParse(t, testCase.src)
			create, ok := file.Statements[0].(*ast.CreateTable)
			if !ok {
				t.Fatalf("statement is %T, want *ast.CreateTable", file.Statements[0])
			}
			if create.Contract == nil {
				t.Fatal("the CONTRACT clause was not parsed")
			}
			testCase.want(t, create.Contract)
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
	for _, testCase := range cases {
		_, err := parser.ParseFile("test.sql", testCase.src)
		if err == nil {
			t.Errorf("%s: want an error", testCase.src)
			continue
		}
		if !strings.Contains(err.Error(), testCase.want) {
			t.Errorf("%s:\n got  %v\n want it to contain %q", testCase.src, err, testCase.want)
		}
	}
}

// TestContractOnEveryNodeKind is the checklist item "SQL to declare
// output columns, types, nullability and keys on every node type". The
// CONTRACT clause belongs to the CREATE statement, so it parses the same
// on a streaming table and on a materialized view; an AUTO CDC target is
// a streaming table created in its own statement, and carries the
// contract that covers its keys.
func TestContractOnEveryNodeKind(t *testing.T) {
	cases := []struct {
		name string
		src  string
		kind ast.TableKind
	}{
		{
			name: "streaming table",
			src:  "CREATE STREAMING TABLE t CONTRACT (id BIGINT NOT NULL, amount DOUBLE, KEYS (id)) AS SELECT * FROM s;",
			kind: ast.StreamingTable,
		},
		{
			name: "materialized view",
			src: "CREATE MATERIALIZED VIEW v CONTRACT (id BIGINT NOT NULL, total DOUBLE, ON VIOLATION DROP) " +
				"AS SELECT id, sum(amount) AS total FROM t GROUP BY id;",
			kind: ast.MaterializedView,
		},
		{
			name: "auto cdc target",
			src: "CREATE STREAMING TABLE target CONTRACT (id BIGINT NOT NULL, email STRING NOT NULL, KEYS (id), " +
				"REQUIRES changes (id BIGINT NOT NULL, seq BIGINT NOT NULL));",
			kind: ast.StreamingTable,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			file := mustParse(t, testCase.src)
			create, isCreate := file.Statements[0].(*ast.CreateTable)
			if !isCreate {
				t.Fatalf("statement is %T, want *ast.CreateTable", file.Statements[0])
			}
			if create.Kind != testCase.kind {
				t.Errorf("kind is %s, want %s", create.Kind, testCase.kind)
			}
			if create.Contract == nil {
				t.Fatal("the CONTRACT clause was not parsed")
			}
			if len(create.Contract.Columns) == 0 {
				t.Error("the contract declares no columns")
			}
			roundTrip(t, file)
		})
	}
}

// TestFreshnessIsReservedInAContract: the freshness declaration belongs to
// the service-level work (issue #7). The word is reserved inside CONTRACT
// so that it cannot become a column name first, and parsing it keeps the
// position, so the binder can say where to declare freshness today.
func TestFreshnessIsReservedInAContract(t *testing.T) {
	file := mustParse(t, "CREATE STREAMING TABLE t CONTRACT (id BIGINT NOT NULL, "+
		"FRESHNESS (warn_after => '2m', error_after => '5m')) AS SELECT * FROM s;")
	create := file.Statements[0].(*ast.CreateTable)
	if create.Contract.Freshness == "" {
		t.Fatal("the FRESHNESS item was not kept")
	}
	if !strings.Contains(create.Contract.Freshness, "warn_after") {
		t.Errorf("the FRESHNESS text is %q, want the keys it was given", create.Contract.Freshness)
	}
	if len(create.Contract.Columns) != 1 {
		t.Errorf("got %d columns, want only id: FRESHNESS was read as a column", len(create.Contract.Columns))
	}
	roundTrip(t, file)
}

// TestAColumnMayStillBeCalledFreshness checks the reservation did not take
// the word away from a plain column definition.
func TestAColumnMayStillBeCalledFreshness(t *testing.T) {
	file := mustParse(t, "CREATE STREAMING TABLE t CONTRACT (id BIGINT NOT NULL, freshness STRING) AS SELECT * FROM s;")
	create := file.Statements[0].(*ast.CreateTable)
	if len(create.Contract.Columns) != 2 {
		t.Fatalf("got %d columns, want id and freshness", len(create.Contract.Columns))
	}
	if create.Contract.Freshness != "" {
		t.Errorf("a column named freshness was read as the reserved item: %q", create.Contract.Freshness)
	}
}
