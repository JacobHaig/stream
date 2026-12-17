package plan

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Violation is one way a batch of rows breaks a contract. It names the
// boundary, the column and the expected and actual type, so the failure
// points at the node that caused it.
type Violation struct {
	// Node is the table or source whose contract was broken.
	Node string
	// Boundary is where the check ran: "output" before the commit, or
	// "ingestion" as a source's data is read.
	Boundary string
	// Change is the position in the batch of the row that broke the
	// contract, or -1 when the violation is about the batch's schema
	// rather than one row.
	Change int
	// Column is the column that broke the contract.
	Column string
	// Problem says what is wrong, in plain English.
	Problem string
	// Want and Got are the declared type and the type found. Both are
	// KindNull when the violation is not about a type.
	Want, Got row.Kind
	// Version is the contract version that was not met.
	Version ContractVersion
}

func (violation Violation) Error() string { return violation.String() }

// Is reports that every Violation is an ErrContract.
func (violation Violation) Is(target error) bool { return target == ErrContract }

func (violation Violation) String() string {
	var text strings.Builder
	// The word "contract" is not repeated here. A runtime violation is
	// reported through the pre-commit audit, which already names the
	// auditor that refused the epoch.
	text.WriteString(violation.Node)
	if violation.Boundary != "" {
		text.WriteString(" (" + violation.Boundary + ")")
	}
	if violation.Column != "" {
		text.WriteString(": column " + strconv.Quote(violation.Column))
	}
	text.WriteString(": " + violation.Problem)
	// Every failure names the expected and the actual type, even where
	// the problem is plain enough without them: a reader parsing the
	// message should never have to work out which case omits them.
	if violation.Want != violation.Got && violation.Want != row.KindNull {
		text.WriteString(": want " + violation.Want.String() + ", got " + violation.Got.String())
	}
	if !violation.Version.Zero() {
		text.WriteString(" (contract " + violation.Version.String() + ")")
	}
	return text.String()
}

// Violations is what a check found. It is a slice so that every problem in
// one epoch is reported together rather than one per run.
type Violations []Violation

// Err returns the first violation as an error, with how many more there
// were, or nil when there are none.
func (violations Violations) Err() error { return violations.ErrWith(0) }

// ErrWith is Err for a check that found more violations than it kept.
func (violations Violations) ErrWith(more int) error {
	if len(violations) == 0 {
		return nil
	}
	if more += len(violations) - 1; more > 0 {
		return fmt.Errorf("%s (and %d more contract violations)", violations[0], more)
	}
	return violations[0]
}

// CheckIngest checks a source's schema against the contract as each read
// begins. The ingestion check is closed: besides a missing declared column
// and a type that does not fit, a column the contract does not declare is
// a violation too, because it is data the pipeline was not written for and
// schema evolution would otherwise add it silently.
//
// The contract wins over the schema evolution mode for declared columns:
// evolution may add only what the contract permits, which under a closed
// ingestion contract is nothing.
func (contract *Contract) CheckIngest(node string, schema *row.Schema) Violations {
	if contract == nil {
		return nil
	}
	var violations Violations
	for _, declared := range contract.Columns {
		index, present := schema.Index(declared.Name)
		if !present {
			violations = append(violations, Violation{Node: node, Boundary: "ingestion", Change: -1,
				Column: declared.Name, Problem: "the data does not have this required column",
				Want: declared.Kind, Version: contract.Version})
			continue
		}
		got := schema.Column(index).Kind
		if !row.Fits(declared.Kind, got) {
			violations = append(violations, Violation{Node: node, Boundary: "ingestion", Change: -1,
				Column: declared.Name, Problem: "the data's type does not fit the declared type",
				Want: declared.Kind, Got: got, Version: contract.Version})
		}
	}
	if contract.AllowRescued {
		// ALLOW RESCUED DATA opens the ingestion contract: a column the
		// contract does not declare is exactly the data the table will
		// rescue, so it is not a violation here.
		return violations
	}
	for index := range schema.Len() {
		name := schema.Column(index).Name
		if _, declared := contract.Column(name); declared {
			continue
		}
		problem := "the data has a column the contract does not declare"
		if name == row.RescuedColumn {
			problem = "the data has rescued data and the contract does not allow it"
		}
		violations = append(violations, Violation{Node: node, Boundary: "ingestion", Change: -1,
			Column: name, Problem: problem, Got: schema.Column(index).Kind, Version: contract.Version})
	}
	return violations
}

// CheckRows checks a table's output rows against the contract, before the
// epoch commits. It returns the rows to keep and what it found.
//
// In ContractDrop mode the violating changes are left out of the returned
// batch, as ON VIOLATION DROP ROW does for an expectation. In every other
// mode the batch is returned unchanged and the caller decides: ContractFail
// stops the epoch, and ContractQuarantine hands the violating changes to
// the quarantine table.
//
// The output check is open: a column the node produces and the contract
// does not declare is fine, because the contract is a floor. The one
// exception is _rescued_data, which must be empty unless the contract
// allows it: rescued data is data the contract did not account for.
func (contract *Contract) CheckRows(node string, schema *row.Schema, changes zset.Batch[row.Row]) (zset.Batch[row.Row], Violations) {
	if contract == nil {
		return changes, nil
	}
	positions := make([]int, len(contract.Columns))
	for index, declared := range contract.Columns {
		position, present := schema.Index(declared.Name)
		if !present {
			position = -1
		}
		positions[index] = position
	}
	rescued := -1
	if !contract.AllowRescued {
		if position, present := schema.Index(row.RescuedColumn); present {
			rescued = position
		}
	}

	var violations Violations
	bad := map[int]bool{}
	note := func(changeIndex int, column, problem string, want, got row.Kind) {
		bad[changeIndex] = true
		violations = append(violations, Violation{Node: node, Boundary: "output", Change: changeIndex,
			Column: column, Problem: problem, Want: want, Got: got, Version: contract.Version})
	}
	for changeIndex, change := range changes {
		for index, declared := range contract.Columns {
			if positions[index] < 0 {
				note(changeIndex, declared.Name, "the row does not have this declared column", declared.Kind, row.KindNull)
				continue
			}
			value := change.Row.Get(positions[index])
			if value.IsNull() {
				if !declared.Nullable {
					note(changeIndex, declared.Name, "the value is NULL and the column is declared NOT NULL", declared.Kind, row.KindNull)
				}
				continue
			}
			if !row.Fits(declared.Kind, value.Kind()) {
				note(changeIndex, declared.Name, "the value's type does not fit the declared type", declared.Kind, value.Kind())
			}
		}
		if rescued >= 0 {
			if value := change.Row.Get(rescued); !value.IsNull() && value.Str() != "" && value.Str() != "{}" {
				note(changeIndex, row.RescuedColumn, "the row has rescued data and the contract does not allow it", row.KindNull, row.KindNull)
			}
		}
	}
	if len(bad) == 0 || contract.Mode != ContractDrop {
		return changes, violations
	}
	kept := make(zset.Batch[row.Row], 0, len(changes)-len(bad))
	for changeIndex, change := range changes {
		if !bad[changeIndex] {
			kept = append(kept, change)
		}
	}
	return kept, violations
}

// ---------------------------------------------------------------------------
// Key uniqueness

// KeyGuard holds the live weight of every key of a contracted table, so
// that a duplicate key is caught on the committed state and not only
// within one epoch: a later change can duplicate a key that was unique
// when it was written.
//
// A table whose contract declares no keys gets no guard and pays nothing.
type KeyGuard struct {
	node    string
	columns []string
	version ContractVersion
	counts  map[row.Row]int64
}

// NewKeyGuard returns a guard for the contract's declared keys, or nil
// when it declares none.
func NewKeyGuard(node string, contract *Contract) *KeyGuard {
	if contract == nil || len(contract.Keys) == 0 {
		return nil
	}
	return &KeyGuard{node: node, columns: contract.Keys, version: contract.Version, counts: map[row.Row]int64{}}
}

// positions returns where the key columns sit in schema, or an error
// naming the first one the schema does not have.
func (guard *KeyGuard) positions(schema *row.Schema) ([]int, error) {
	out := make([]int, len(guard.columns))
	for index, name := range guard.columns {
		position, present := schema.Index(name)
		if !present {
			return nil, fmt.Errorf("contract: %s: key column %q is not in the table's schema", guard.node, name)
		}
		out[index] = position
	}
	return out, nil
}

// Seed folds the table's committed rows into the guard. It runs once, when
// the pipeline starts, so that a duplicate created by a later change is
// caught against everything the table already holds.
func (guard *KeyGuard) Seed(schema *row.Schema, changes zset.Batch[row.Row]) error {
	if guard == nil || len(changes) == 0 {
		return nil
	}
	epoch := guard.Epoch()
	if err := epoch.Add(schema, changes); err != nil {
		return err
	}
	epoch.Commit()
	return nil
}

// fold adds the weights of an epoch. The keys of delta share memory with the
// keys of the whole epoch, so the guard keeps copies of them. Assigning to a
// key the map has replaces its key too, so that takes a copy as well; but a
// key that is unique is only ever added and deleted.
func (guard *KeyGuard) fold(delta map[row.Row]int64) {
	for key, weight := range delta {
		if weight == 0 {
			continue
		}
		total := guard.counts[key] + weight
		if total == 0 {
			delete(guard.counts, key)
			continue
		}
		guard.counts[key.Clone()] = total
	}
}

// Epoch starts the check of one epoch's changes, which may come in parts.
// It changes nothing in the guard until its Commit. The epoch of a nil
// guard checks nothing.
func (guard *KeyGuard) Epoch() *KeyEpoch {
	return &KeyEpoch{guard: guard, delta: map[row.Row]int64{}}
}

// KeyEpoch is the weight each key gains in one epoch.
type KeyEpoch struct {
	guard *KeyGuard
	delta map[row.Row]int64
	arena row.Arena // the keys of delta
}

// Add takes in changes the epoch would commit.
func (epoch *KeyEpoch) Add(schema *row.Schema, changes zset.Batch[row.Row]) error {
	if epoch.guard == nil || len(changes) == 0 {
		return nil
	}
	positions, err := epoch.guard.positions(schema)
	if err != nil {
		return err
	}
	for _, change := range changes {
		epoch.delta[epoch.arena.Key(change.Row, positions)] += change.Weight
	}
	return nil
}

// Violations reports the keys to which the epoch adds rows and that hold more
// than one live row once it commits, in the order of their text. A key that
// gains no row is not among them: a row can take the place of another, and
// rows that share a key can leave.
func (epoch *KeyEpoch) Violations() Violations {
	var violations Violations
	for key, weight := range epoch.delta {
		if weight > 0 {
			violations = epoch.check(violations, key)
		}
	}
	return violations.inOrder()
}

// Shared is Violations for every key of the table, also those that held more
// than one row before the epoch.
func (epoch *KeyEpoch) Shared() Violations {
	if epoch.guard == nil {
		return nil
	}
	var violations Violations
	for key := range epoch.delta {
		violations = epoch.check(violations, key)
	}
	for key := range epoch.guard.counts {
		if _, checked := epoch.delta[key]; !checked {
			violations = epoch.check(violations, key)
		}
	}
	return violations.inOrder()
}

// check adds the key to the violations if more than one row has it.
func (epoch *KeyEpoch) check(violations Violations, key row.Row) Violations {
	total := epoch.guard.counts[key] + epoch.delta[key]
	if total <= 1 {
		return violations
	}
	return append(violations, Violation{Node: epoch.guard.node, Boundary: "output", Change: -1,
		Column:  strings.Join(epoch.guard.columns, ", "),
		Problem: fmt.Sprintf("the declared key %s holds %d rows after this epoch, not one", key.String(), total),
		Version: epoch.guard.version})
}

func (violations Violations) inOrder() Violations {
	slices.SortFunc(violations, func(left, right Violation) int { return strings.Compare(left.Problem, right.Problem) })
	return violations
}

// Commit folds the epoch into the guard, once the epoch is allowed to
// proceed.
func (epoch *KeyEpoch) Commit() {
	if epoch.guard != nil {
		epoch.guard.fold(epoch.delta)
	}
}

// Reset empties the guard, for a full refresh.
func (guard *KeyGuard) Reset() {
	if guard == nil {
		return
	}
	clear(guard.counts)
}

// Rules returns, for each change the check found fault with, the names of
// the contract rules it broke, in column order. The name of a rule is
// "contract.<column>", so a row in the quarantine table says which part of
// the promise it broke beside the rule names of any expectation that held
// it.
//
// A violation of the whole batch rather than one change - a schema that
// does not match, a duplicated key - has no change to name, and is left
// out. Such a violation cannot be quarantined or dropped, because no one
// row is at fault.
func (violations Violations) Rules() map[int][]string {
	if len(violations) == 0 {
		return nil
	}
	rules := map[int][]string{}
	for _, violation := range violations {
		if violation.Change < 0 {
			continue
		}
		name := "contract." + violation.Column
		if !slices.Contains(rules[violation.Change], name) {
			rules[violation.Change] = append(rules[violation.Change], name)
		}
	}
	return rules
}

// WholeBatch reports whether any violation is about the batch rather than
// one of its changes. Such a violation always fails the epoch, whatever
// the contract's failure mode: dropping or quarantining "the batch" would
// mean choosing arbitrarily which rows to blame.
func (violations Violations) WholeBatch() bool {
	for _, violation := range violations {
		if violation.Change < 0 {
			return true
		}
	}
	return false
}

// Keep returns the changes no violation named: what the table commits once
// the violating rows are dropped or quarantined. A violation of the whole
// batch names no change, so it keeps everything; such a violation fails
// the epoch instead.
func (violations Violations) Keep(changes zset.Batch[row.Row]) zset.Batch[row.Row] {
	bad := map[int]bool{}
	for _, violation := range violations {
		if violation.Change >= 0 {
			bad[violation.Change] = true
		}
	}
	if len(bad) == 0 {
		return changes
	}
	kept := make(zset.Batch[row.Row], 0, len(changes)-len(bad))
	for changeIndex, change := range changes {
		if !bad[changeIndex] {
			kept = append(kept, change)
		}
	}
	return kept
}
