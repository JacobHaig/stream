package bind

import (
	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/parser"
)

func parseQuery(name, src string) (*ast.Query, error) { return parser.ParseQuery(name, src) }

func parseExpr(name, src string) (ast.Expr, error) { return parser.ParseExpr(name, src) }

func parseSelectItem(name, src string) (*ast.SelectItem, error) {
	return parser.ParseSelectItem(name, src)
}
