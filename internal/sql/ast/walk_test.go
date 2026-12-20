package ast_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/parser"
)

const allConstructs = `
CREATE OR REFRESH STREAMING TABLE t (
  id BIGINT NOT NULL COMMENT 'k', tags ARRAY<STRING>, loc STRUCT<lat: DOUBLE>,
  CONSTRAINT c EXPECT (id > 0) ON VIOLATION DROP ROW
) COMMENT 'x' PARTITIONED BY (id) CLUSTER BY (id) TBLPROPERTIES ('a' = 1)
AS WITH w (x) AS (SELECT 1)
SELECT DISTINCT a AS b, s.*, * EXCEPT (z), -a, CASE a WHEN 1 THEN 2 ELSE 3 END,
  CAST(a AS INT), count(*), f(k => 1), a IS NULL, a IN (1), a BETWEEN 1 AND 2,
  a LIKE 'x' ESCAPE '!', row_number() OVER (PARTITION BY a ORDER BY b DESC) AS rn
FROM STREAM(src) s JOIN read_files('/p') r ON s.k = r.k LEFT JOIN (SELECT 1) q USING (k)
WHERE a > 1 AND a IN (SELECT 1) AND EXISTS (SELECT 1) GROUP BY a HAVING count(*) > 1 QUALIFY rn = 1
UNION ALL SELECT 1 ORDER BY 1 LIMIT 1;
CREATE TEMPORARY VIEW v (x) COMMENT 'v' AS SELECT 1;
CREATE FLOW f COMMENT 'c' AS AUTO CDC INTO t FROM STREAM(s) KEYS (id)
  APPLY AS DELETE WHEN op = 'D' SEQUENCE BY seq COLUMNS * EXCEPT (op)
  ON UPDATE SET a = target.a STORED AS SCD TYPE 2 TRACK HISTORY ON (a);
CREATE FLOW g AS INSERT INTO t BY NAME SELECT 1;
`

func TestInspectVisitsEveryNodeType(t *testing.T) {
	f, err := parser.ParseFile("all.sql", allConstructs)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	ast.Inspect(f, func(n ast.Node) bool {
		if n != nil {
			seen[strings.TrimPrefix(fmt.Sprintf("%T", n), "*ast.")] = true
		}
		return true
	})
	want := []string{
		"File", "CreateTable", "ColumnDef", "Constraint", "Property", "CreateFlow",
		"AutoCDC", "ColumnSelection", "MergeRule", "InsertInto", "Query", "CTE", "OrderBy",
		"OrderItem", "Limit", "Select", "SelectItem", "SetOp", "TableName",
		"TableFunc", "Subquery", "Join", "ColumnRef", "Star", "Literal", "Unary",
		"Binary", "IsNull", "InList", "InSubquery", "Exists", "Window", "CreateView", "Between", "Like", "Case", "When", "Cast",
		"FuncCall", "NamedArg", "DataType", "StructField", "Ident", "ast.ObjectName",
	}
	for _, w := range want {
		if !seen[w] {
			t.Errorf("Inspect did not visit a %s", w)
		}
	}
}

func TestInspectOrderAndPruning(t *testing.T) {
	q, err := parser.ParseQuery("q.sql", "SELECT a + f(b) FROM t WHERE c")
	if err != nil {
		t.Fatal(err)
	}
	// Collect column names in source order.
	var cols []string
	ast.Inspect(q, func(n ast.Node) bool {
		if c, ok := n.(*ast.ColumnRef); ok {
			cols = append(cols, ast.String(c))
		}
		return true
	})
	if want := []string{"a", "b", "c"}; !slices.Equal(cols, want) {
		t.Fatalf("columns %v, want %v", cols, want)
	}
	// Returning false skips the children of a node.
	cols = nil
	ast.Inspect(q, func(n ast.Node) bool {
		if _, ok := n.(*ast.FuncCall); ok {
			return false
		}
		if c, ok := n.(*ast.ColumnRef); ok {
			cols = append(cols, ast.String(c))
		}
		return true
	})
	if want := []string{"a", "c"}; !slices.Equal(cols, want) {
		t.Fatalf("columns %v, want %v", cols, want)
	}
}

// countingVisitor checks that Walk calls Visit(nil) once for each node whose
// children it visited.
type countingVisitor struct{ enter, leave *int }

func (v countingVisitor) Visit(n ast.Node) ast.Visitor {
	if n == nil {
		*v.leave++
		return nil
	}
	*v.enter++
	return v
}

func TestWalkBalanced(t *testing.T) {
	f, err := parser.ParseFile("all.sql", allConstructs)
	if err != nil {
		t.Fatal(err)
	}
	var enter, leave int
	ast.Walk(countingVisitor{&enter, &leave}, f)
	if enter == 0 || enter != leave {
		t.Fatalf("enter %d, leave %d", enter, leave)
	}
}

func TestStringOfParts(t *testing.T) {
	f, err := parser.ParseFile("all.sql", allConstructs)
	if err != nil {
		t.Fatal(err)
	}
	ct := f.Statements[0].(*ast.CreateTable)
	if got := ast.String(ct.Columns[0]); got != "id BIGINT NOT NULL COMMENT 'k'" {
		t.Errorf("column: %s", got)
	}
	if got := ast.String(ct.Constraints[0]); got != "CONSTRAINT c EXPECT (id > 0) ON VIOLATION DROP ROW" {
		t.Errorf("constraint: %s", got)
	}
	if got := ast.String(ct.Name); got != "t" {
		t.Errorf("name: %s", got)
	}
	sel := ct.Query.Body.(*ast.SetOp).Left.(*ast.Select)
	if got := ast.String(sel.From); !strings.HasPrefix(got, "STREAM(src) AS s INNER JOIN read_files('/p') AS r") {
		t.Errorf("from: %s", got)
	}
	if got := ast.String(sel.Items[0]); got != "a AS b" {
		t.Errorf("item: %s", got)
	}
}
