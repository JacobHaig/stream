package bind

import "github.com/uhstray-io/stream/plan"

// Alias qualifies the columns of n with name (a table, subquery or CTE
// alias), so that name.col refers to them. On a Scan it is the scan's
// alias (dropped when equal to the table name); on anything else it is a
// Project alias.
func Alias(n plan.Node, name string) plan.Node {
	switch s := n.(type) {
	case plan.Scan:
		s.Alias = name
		if name == s.Table {
			s.Alias = ""
		}
		return s
	case plan.Project:
		if s.Alias == "" || s.Alias == name {
			s.Alias = name
			return s
		}
	}
	return plan.Project{Input: n, Items: []plan.Item{{Star: true}}, Alias: name}
}
