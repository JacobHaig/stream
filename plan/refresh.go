package plan

import (
	"fmt"
	"strconv"
	"strings"
)

// RefreshPolicy says what happens to a stored table when its definition
// changes. It is the value of the table property RefreshPolicyProperty,
// and stream.yaml and the Go API name it with the same words.
type RefreshPolicy string

// The refresh policies.
const (
	// RefreshRecompute recomputes the table by difference. It is the
	// default.
	RefreshRecompute RefreshPolicy = "recompute"
	// RefreshNewDataOnly keeps the stored rows and applies the new
	// definition to new data only.
	RefreshNewDataOnly RefreshPolicy = "new_data_only"
)

// RefreshPolicyProperty is the key of the Table property (SQL
// TBLPROPERTIES) that holds a table's RefreshPolicy.
const RefreshPolicyProperty = "refresh_policy"

// Known reports whether the policy is one of the refresh policies.
func (policy RefreshPolicy) Known() bool {
	return policy == RefreshRecompute || policy == RefreshNewDataOnly
}

// ResetAllowedProperty is the table property (SQL TBLPROPERTIES) that
// protects a table from a full refresh, with the name Databricks pipelines
// use. When it is false, a full refresh that would drop the table is
// refused: the table keeps history its inputs may no longer hold, such as
// an AUTO CDC type 2 table over a change feed with short retention. The
// default is true.
const ResetAllowedProperty = "pipelines.reset.allowed"

// ResetAllowed reports whether a full refresh may drop a table with these
// properties. A value other than true or false is an error.
func ResetAllowed(properties map[string]string) (bool, error) {
	text, ok := properties[ResetAllowedProperty]
	if !ok {
		return true, nil
	}
	switch lower(strings.TrimSpace(text)) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	return false, fmt.Errorf("%s = %q: want true or false", ResetAllowedProperty, text)
}

// CheckProperties checks the values of the table properties the engine
// reads: RefreshPolicyProperty, ResetAllowedProperty, ExpectedRowsProperty,
// StateTTLProperty, LateRowsProperty, the retention and maintenance
// properties (Maintenance), and the Delta copy (DeltaCopyOf). Other
// properties are the author's own.
func CheckProperties(table *Table) error {
	if policy := RefreshPolicy(table.Properties[RefreshPolicyProperty]); policy != "" && !policy.Known() {
		return fmt.Errorf("table %s: %s = %q: want %q or %q", table.Name,
			RefreshPolicyProperty, policy, RefreshRecompute, RefreshNewDataOnly)
	}
	if _, err := ResetAllowed(table.Properties); err != nil {
		return fmt.Errorf("table %s: %w", table.Name, err)
	}
	if _, _, err := ExpectedRows(table.Properties); err != nil {
		return fmt.Errorf("table %s: %w", table.Name, err)
	}
	if _, _, err := StateTTL(table.Properties); err != nil {
		return fmt.Errorf("table %s: %w", table.Name, err)
	}
	if _, err := QuarantineLate(table.Properties); err != nil {
		return fmt.Errorf("table %s: %w", table.Name, err)
	}
	if _, err := Maintenance(table.Properties); err != nil {
		return fmt.Errorf("table %s: %w", table.Name, err)
	}
	if _, err := DeltaCopyOf(table.Properties, cmp(table.Location, table.Name)); err != nil {
		return fmt.Errorf("table %s: %w", table.Name, err)
	}
	return nil
}

// ExpectedRowsProperty is the table property (SQL TBLPROPERTIES) in which
// the author says how many rows the state of a table's query is expected
// to hold at most. It accepts the warning that StateOf gives for state
// that grows with every input row: the author knows the inputs are small,
// such as a join with a lookup list of a few thousand rows.
const ExpectedRowsProperty = "state.expected_rows"

// ExpectedRows returns the value of ExpectedRowsProperty, and whether it is
// set. A value that is not a positive whole number is an error.
func ExpectedRows(properties map[string]string) (int64, bool, error) {
	text, ok := properties[ExpectedRowsProperty]
	if !ok {
		return 0, false, nil
	}
	rows, err := strconv.ParseInt(strings.TrimSpace(text), 10, 64)
	if err != nil || rows <= 0 {
		return 0, false, fmt.Errorf("%s = %q: want a positive whole number of rows", ExpectedRowsProperty, text)
	}
	return rows, true, nil
}
