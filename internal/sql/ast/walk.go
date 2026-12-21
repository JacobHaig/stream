package ast

// Visitor is called by Walk for each node. If Visit returns a non-nil
// Visitor w, Walk visits the children of n with w, then calls w.Visit(nil).
type Visitor interface {
	Visit(n Node) (w Visitor)
}

// Walk visits the tree under n in depth-first, source order, as go/ast.Walk
// does. Children are visited in the order they appear in the source, except
// that column definitions are visited before constraints.
//
// ObjectName and DataType nodes are visited; so are the Idents inside them
// and every other Ident (aliases, column names in lists, named-argument
// names).
func Walk(v Visitor, n Node) {
	if n == nil || isNilNode(n) {
		return
	}
	if v = v.Visit(n); v == nil {
		return
	}
	switch n := n.(type) {
	case *File:
		for _, s := range n.Statements {
			Walk(v, s)
		}
	case *Ident, *Literal:
		// leaves
	case ObjectName:
		walkIdents(v, n)
	case *CreateTable:
		Walk(v, n.Name)
		for _, c := range n.Columns {
			Walk(v, c)
		}
		for _, c := range n.Constraints {
			Walk(v, c)
		}
		for _, gate := range n.Gates {
			Walk(v, gate)
		}
		if n.Watermark != nil {
			Walk(v, n.Watermark)
		}
		walkLit(v, n.Comment)
		walkIdents(v, n.PartitionBy)
		walkIdents(v, n.ClusterBy)
		for _, p := range n.Properties {
			Walk(v, p)
		}
		if n.Contract != nil {
			Walk(v, n.Contract)
		}
		walkQuery(v, n.Query)
	case *Contract:
		for _, column := range n.Columns {
			Walk(v, column)
		}
		walkIdents(v, n.Keys)
		walkLit(v, n.Version)
		for _, requirement := range n.Requires {
			Walk(v, requirement)
		}
	case *ContractRequirement:
		Walk(v, n.Input)
		for _, column := range n.Columns {
			Walk(v, column)
		}
		walkIdents(v, n.Keys)
	case *ColumnDef:
		Walk(v, n.Name)
		walkType(v, n.Type)
		walkLit(v, n.Comment)
	case *Constraint:
		Walk(v, n.Name)
		Walk(v, n.Expect)
	case *Gate:
		Walk(v, n.Name)
		Walk(v, n.Rule)
		for _, level := range n.Levels {
			walkLit(v, level.Threshold)
		}
		walkLit(v, n.Retries)
	case *Watermark:
		Walk(v, n.Column)
		Walk(v, n.Delay)
	case *Property:
		walkLit(v, n.Value)
	case *CreateFlow:
		Walk(v, n.Name)
		walkLit(v, n.Comment)
		Walk(v, n.Body)
	case *CreateView:
		Walk(v, n.Name)
		walkIdents(v, n.Columns)
		walkLit(v, n.Comment)
		walkQuery(v, n.Query)
	case *AutoCDC:
		Walk(v, n.Target)
		Walk(v, n.Source)
		walkIdents(v, n.Keys)
		walkExpr(v, n.DeleteWhen)
		walkExpr(v, n.TruncateWhen)
		walkExpr(v, n.SequenceBy)
		walkSel(v, n.Columns)
		walkSel(v, n.TrackHistory)
		for _, rule := range n.OnUpdate {
			Walk(v, rule)
		}
	case *MergeRule:
		Walk(v, n.Column)
		walkExpr(v, n.Value)
	case *ColumnSelection:
		walkIdents(v, n.Columns)
		walkIdents(v, n.Except)
	case *InsertInto:
		Walk(v, n.Target)
		walkQuery(v, n.Query)
	case *Query:
		for _, c := range n.With {
			Walk(v, c)
		}
		Walk(v, n.Body)
		if n.OrderBy != nil {
			Walk(v, n.OrderBy)
		}
		if n.Limit != nil {
			Walk(v, n.Limit)
		}
	case *CTE:
		Walk(v, n.Name)
		walkIdents(v, n.Columns)
		walkQuery(v, n.Query)
	case *OrderBy:
		for _, it := range n.Items {
			Walk(v, it)
		}
	case *OrderItem:
		Walk(v, n.Expr)
	case *Limit:
		Walk(v, n.Count)
	case *Select:
		for _, it := range n.Items {
			Walk(v, it)
		}
		Walk(v, n.From)
		for _, view := range n.Lateral {
			Walk(v, view.Call)
			walkIdent(v, view.Table)
			walkIdents(v, view.Columns)
		}
		walkExpr(v, n.Where)
		for _, g := range n.GroupBy {
			Walk(v, g)
		}
		walkExpr(v, n.Having)
		walkExpr(v, n.Qualify)
	case *SelectItem:
		Walk(v, n.Expr)
		walkIdent(v, n.Alias)
	case *SetOp:
		Walk(v, n.Left)
		Walk(v, n.Right)
	case *TableName:
		Walk(v, n.Name)
		if n.Travel != nil {
			walkExpr(v, n.Travel.Value)
		}
		walkIdent(v, n.Alias)
	case *TableFunc:
		for _, a := range n.Args {
			Walk(v, a)
		}
		walkIdent(v, n.Alias)
	case *Subquery:
		walkQuery(v, n.Query)
		walkIdent(v, n.Alias)
	case *Join:
		Walk(v, n.Left)
		Walk(v, n.Right)
		walkExpr(v, n.On)
		walkIdents(v, n.Using)
	case *ColumnRef:
		walkIdents(v, n.Parts)
	case *Star:
		walkIdents(v, n.Qualifier)
		for _, c := range n.Except {
			Walk(v, c)
		}
	case *Unary:
		Walk(v, n.X)
	case *Binary:
		Walk(v, n.X)
		Walk(v, n.Y)
	case *IsNull:
		Walk(v, n.X)
	case *InList:
		Walk(v, n.X)
		for _, e := range n.List {
			Walk(v, e)
		}
	case *InSubquery:
		Walk(v, n.Value)
		walkQuery(v, n.Query)
	case *Exists:
		walkQuery(v, n.Query)
	case *Between:
		Walk(v, n.X)
		Walk(v, n.Lo)
		Walk(v, n.Hi)
	case *Like:
		Walk(v, n.X)
		Walk(v, n.Pattern)
		walkLit(v, n.Escape)
	case *Case:
		walkExpr(v, n.Operand)
		for _, w := range n.Whens {
			Walk(v, w)
		}
		walkExpr(v, n.Else)
	case *When:
		Walk(v, n.Cond)
		Walk(v, n.Result)
	case *Cast:
		Walk(v, n.X)
		walkType(v, n.Type)
	case *Subscript:
		Walk(v, n.Collection)
		Walk(v, n.Index)
	case *FieldAccess:
		Walk(v, n.Struct)
		Walk(v, n.Name)
	case *FuncCall:
		for _, a := range n.Args {
			Walk(v, a)
		}
		if n.Over != nil {
			Walk(v, n.Over)
		}
	case *Window:
		for _, partition := range n.PartitionBy {
			Walk(v, partition)
		}
		for _, item := range n.OrderBy {
			Walk(v, item)
		}
	case *NamedArg:
		Walk(v, n.Name)
		Walk(v, n.Value)
	case *DataType:
		for _, e := range n.Elem {
			Walk(v, e)
		}
		for _, f := range n.Fields {
			Walk(v, f)
		}
	case *StructField:
		Walk(v, n.Name)
		walkType(v, n.Type)
	default:
		panic("ast.Walk: unexpected node type " + typeName(n))
	}
	v.Visit(nil)
}

// isNilNode reports whether n is a typed nil pointer or an empty ObjectName,
// so that Walk can be called on optional fields without checks.
func isNilNode(n Node) bool {
	switch n := n.(type) {
	case ObjectName:
		return n == nil
	case *Ident:
		return n == nil
	case *Literal:
		return n == nil
	case *Query:
		return n == nil
	case *DataType:
		return n == nil
	case *ColumnSelection:
		return n == nil
	case *OrderBy:
		return n == nil
	case *Limit:
		return n == nil
	}
	return false
}

func walkIdent(v Visitor, id *Ident) {
	if id != nil {
		Walk(v, id)
	}
}

func walkIdents(v Visitor, ids []*Ident) {
	for _, id := range ids {
		Walk(v, id)
	}
}

func walkLit(v Visitor, l *Literal) {
	if l != nil {
		Walk(v, l)
	}
}

func walkExpr(v Visitor, e Expr) {
	if e != nil {
		Walk(v, e)
	}
}

func walkQuery(v Visitor, q *Query) {
	if q != nil {
		Walk(v, q)
	}
}

func walkType(v Visitor, t *DataType) {
	if t != nil {
		Walk(v, t)
	}
}

func walkSel(v Visitor, s *ColumnSelection) {
	if s != nil {
		Walk(v, s)
	}
}

type inspector func(Node) bool

func (f inspector) Visit(n Node) Visitor {
	if n == nil {
		f(nil)
		return nil
	}
	if f(n) {
		return f
	}
	return nil
}

// Inspect walks the tree under n in source order and calls f for each node.
// If f returns false, Inspect skips the node's children. After the children
// of a node are done, f is called with nil, as in go/ast.Inspect.
func Inspect(n Node, f func(Node) bool) {
	Walk(inspector(f), n)
}
