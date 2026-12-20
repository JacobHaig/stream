package plan

import (
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// Check is one condition an operator applies to each row that reaches it,
// with the text the user wrote for it. A data preview runs the checks of the
// operator that kept a row out to say which condition rejected it, instead
// of only saying that something did.
//
// A filter has one check per top-level AND of its condition, so that
// "qty > 0 AND price IS NOT NULL" tells the reader which half failed. A
// table has one check per expectation, and one per column of a contract that
// drops or quarantines rows.
type Check struct {
	// Text is the condition as SQL.
	Text string
	// Expectation is the rule's name when the check is an expectation, or
	// "contract.<column>" when it is part of a contract, and empty for a part
	// of a WHERE condition.
	Expectation string
	// Policy is the expectation's policy; it is 0 for a WHERE condition.
	Policy Policy
	holds  func(row.Row) bool
}

// Holds reports whether value passes the check. It follows SQL three-valued
// logic: a condition that is NULL for a row does not hold, which is why the
// row was kept out. A condition whose arithmetic is out of range for the row
// does not hold either.
func (check Check) Holds(value row.Row) (holds bool) {
	defer func() {
		if recovered := recover(); recovered != nil {
			if _, raised := dataflow.Raised(recovered); !raised {
				panic(recovered)
			}
			holds = false
		}
	}()
	return check.holds(value)
}

// Checks returns the conditions this operator applies to the rows that reach
// it, in the order the user wrote them. It is empty for an operator that
// keeps no rows out by a condition.
func (explain *Explain) Checks() []Check { return explain.checks }

// conjunctChecks binds each top-level AND of cond on its own, against the
// same relation the whole condition was bound against. A part that does not
// bind alone is left out rather than failing the compile: the checks only
// explain a drop, and the operator's own predicate is bound elsewhere.
func conjunctChecks(cond Expr, relation rel) []Check {
	parts := conjuncts(cond)
	if len(parts) == 0 {
		return nil
	}
	checks := make([]Check, 0, len(parts))
	for _, part := range parts {
		bound, err := bindExpr(part, relation)
		if err != nil {
			continue
		}
		if bound.kind != row.KindBool && bound.kind != row.KindNull {
			continue
		}
		checks = append(checks, Check{Text: str(part), holds: bound.pred()})
	}
	return checks
}
