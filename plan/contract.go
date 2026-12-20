package plan

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/row"
)

// ContractMode is what a node does with data that breaks its contract.
type ContractMode uint8

const (
	// ContractFail stops the run and commits nothing for the epoch. It is
	// the default, because a contract that lets bad data through is not a
	// guarantee.
	ContractFail ContractMode = iota
	// ContractQuarantine moves the violating rows aside and commits the
	// rest. They go to the table's quarantine table, with the part of the
	// contract they broke.
	ContractQuarantine
	// ContractDrop drops the violating rows, as ON VIOLATION DROP ROW does
	// for an expectation.
	ContractDrop
)

var contractModeNames = [...]string{"fail", "quarantine", "drop"}

// String returns the mode name in the form ParseContractMode accepts.
func (mode ContractMode) String() string {
	if int(mode) < len(contractModeNames) {
		return contractModeNames[mode]
	}
	return fmt.Sprintf("ContractMode(%d)", mode)
}

// ParseContractMode parses a mode name, case-insensitively: fail,
// quarantine or drop.
func ParseContractMode(name string) (ContractMode, error) {
	for index, candidate := range contractModeNames {
		if strings.EqualFold(name, candidate) {
			return ContractMode(index), nil
		}
	}
	return 0, fmt.Errorf("plan: unknown contract failure mode %q", name)
}

// MarshalText writes the mode name, so a stored contract reads as
// "fail" rather than as a number.
func (mode ContractMode) MarshalText() ([]byte, error) { return []byte(mode.String()), nil }

// UnmarshalText parses a mode name.
func (mode *ContractMode) UnmarshalText(text []byte) error {
	parsed, err := ParseContractMode(string(text))
	if err != nil {
		return err
	}
	*mode = parsed
	return nil
}

// ContractColumn is one declared column: its name, its type and whether it
// may be NULL. It is the contract's own column type rather than row.Column
// because a contract has no column IDs: it states a promise, it does not
// describe stored data.
type ContractColumn struct {
	Name string   `json:"name"`
	Kind row.Kind `json:"type"`
	// Precision and Scale make a decimal column DECIMAL(Precision, Scale);
	// they are 0 for the other kinds.
	Precision int `json:"precision,omitzero"`
	Scale     int `json:"scale,omitzero"`
	// Nested is the full type of an array, struct or map column, as
	// row.Column.Nested holds it; "" for the other kinds.
	Nested   string `json:"nested,omitzero"`
	Nullable bool   `json:"nullable"`
}

// column returns the contract column as a row column, without an ID.
func (column ContractColumn) column() row.Column {
	return row.Column{Name: column.Name, Kind: column.Kind, Precision: column.Precision, Scale: column.Scale, Nested: column.Nested, Nullable: column.Nullable}
}

// typeFits reports whether a value of the type of got fits a column of the
// type of want: row.Fits for the kinds, and for two decimals the same scale
// and no more digits.
func typeFits(want, got row.Column) bool {
	if !row.Fits(want.Kind, got.Kind) {
		return false
	}
	if want.Kind == row.KindDecimal && got.Kind == row.KindDecimal {
		return got.Scale == want.Scale && got.Precision <= want.Precision
	}
	if want.Kind.Nested() && got.Kind == want.Kind {
		return got.Nested == want.Nested
	}
	return true
}

// typeProblem says that a type does not fit, naming both types when the
// kinds alone do not show the difference.
func typeProblem(problem string, want, got row.Column) string {
	if want.Kind == got.Kind {
		return problem + ": " + got.TypeName() + " in " + want.TypeName()
	}
	return problem
}

// NotNull returns the column with nullability turned off: the contract
// promises it never holds NULL.
func (column ContractColumn) NotNull() ContractColumn {
	column.Nullable = false
	return column
}

// TypeName is the column's type as it is written in SQL, such as "int" or
// "decimal(10,2)".
func (column ContractColumn) TypeName() string {
	return column.column().TypeName()
}

// String formats the column as it is written in SQL, such as "id int NOT NULL".
func (column ContractColumn) String() string {
	text := column.Name + " " + column.TypeName()
	if !column.Nullable {
		text += " NOT NULL"
	}
	return text
}

// Requirement is what a consumer needs from one of its inputs. The engine
// checks it against the producer's promise, so a producer change that
// breaks this consumer fails even when the producer's own contract allows
// it.
type Requirement struct {
	// Input is the table or source the consumer reads, by the name the
	// consumer's query uses.
	Input string `json:"input"`
	// Columns are the columns the consumer needs, with the types and
	// nullability it needs them to have.
	Columns []ContractColumn `json:"columns"`
	// Keys are the key columns the consumer needs the input to declare.
	Keys []string `json:"keys,omitempty"`
}

// Contract is a node's declared schema: the columns it promises on its
// output, the keys those rows are unique by, what it needs from its inputs,
// and what happens when data breaks the promise.
//
// A node without a contract behaves exactly as it did before contracts
// existed: nothing extra is checked and nothing extra is written.
type Contract struct {
	// Columns are the output promise. Every one of them must be in the
	// node's output, with a type that fits. Columns the node also produces
	// but does not promise are allowed: a contract is a floor, not a
	// ceiling. On a source's ingestion check the contract is closed
	// instead, because an undeclared column there is data the pipeline was
	// not written for.
	Columns []ContractColumn `json:"columns"`
	// Keys are the columns the output rows are unique by. An empty list
	// means uniqueness is not promised and not checked.
	Keys []string `json:"keys,omitempty"`
	// Mode is what happens to data that breaks the contract.
	Mode ContractMode `json:"on_violation"`
	// AllowRescued lets _rescued_data hold data. Without it, a non-empty
	// _rescued_data value is a violation, because rescued data is data the
	// contract did not account for.
	AllowRescued bool `json:"allow_rescued,omitempty"`
	// Version is the contract's declared version. A zero version means the
	// engine assigns one: 1.0 for a new contract, and the next version
	// after a change (see Compatibility.Next).
	Version ContractVersion `json:"version"`
	// Requires are the consumer-side input requirements.
	Requires []Requirement `json:"requires,omitempty"`
	// ServiceLevel is what the table promises about its data beyond the
	// shape of its rows. It is deliberately not part of the table's
	// definition: nothing in it can change a row, so editing one costs no
	// recompute. See definitionText.
	ServiceLevel ServiceLevel `json:"service_level,omitempty"`
}

// ServiceLevel is the part of a contract that is about the service a table
// gives rather than the shape of its rows.
//
// Each member is a declaration owned by the track that checks it. A
// contract states them so that a consumer reads one promise in one place,
// and defers to that owner for what each one means.
//
// A breach here is reported, never a failure: a table that is late still
// holds correct rows. The contract's failure modes - ContractFail,
// ContractQuarantine, ContractDrop - are reached only from the structural
// check, and nothing in a service level can reach them.
type ServiceLevel struct {
	// Freshness is how late this table's data may be. The freshness
	// package owns the vocabulary, the checker and the precedence rule:
	// freshness.Resolve combines a contract's bound, a table property and
	// a pipeline's block, most specific first.
	Freshness freshness.Declaration `json:"freshness,omitempty"`
}

// Declared reports whether the service level states anything at all.
func (level ServiceLevel) Declared() bool { return level.Freshness.Declared() }

// ContractVersion is a contract's major and minor version. A compatible
// change bumps the minor version; a breaking change bumps the major
// version and needs a full refresh.
type ContractVersion struct {
	Major int `json:"major"`
	Minor int `json:"minor"`
}

// Zero reports whether the version was never set.
func (version ContractVersion) Zero() bool { return version == ContractVersion{} }

// String formats the version as "major.minor".
func (version ContractVersion) String() string {
	return strconv.Itoa(version.Major) + "." + strconv.Itoa(version.Minor)
}

// ParseContractVersion parses "major.minor", or "major" for a major
// version with minor 0.
func ParseContractVersion(text string) (ContractVersion, error) {
	majorText, minorText, hasMinor := strings.Cut(text, ".")
	major, err := strconv.Atoi(majorText)
	if err != nil || major < 0 {
		return ContractVersion{}, fmt.Errorf("plan: contract version %q: want major.minor", text)
	}
	if !hasMinor {
		return ContractVersion{Major: major}, nil
	}
	minor, err := strconv.Atoi(minorText)
	if err != nil || minor < 0 {
		return ContractVersion{}, fmt.Errorf("plan: contract version %q: want major.minor", text)
	}
	return ContractVersion{Major: major, Minor: minor}, nil
}

// MarshalText writes the version as "major.minor".
func (version ContractVersion) MarshalText() ([]byte, error) { return []byte(version.String()), nil }

// UnmarshalText parses "major.minor".
func (version *ContractVersion) UnmarshalText(text []byte) error {
	parsed, err := ParseContractVersion(string(text))
	if err != nil {
		return err
	}
	*version = parsed
	return nil
}

// Schema returns the declared columns as a row.Schema, so that the
// compatibility checker can compare two contracts with row.Diff, the same
// widening versus breaking rule the engine uses for a schema change. The
// IDs are positional and mean nothing outside this comparison.
func (contract *Contract) Schema() *row.Schema {
	if contract == nil {
		return nil
	}
	cols := make([]row.Column, len(contract.Columns))
	for index, column := range contract.Columns {
		cols[index] = column.column()
		cols[index].ID = index + 1
	}
	schema, err := row.NewSchema(cols...)
	if err != nil {
		return nil // a duplicate or empty name; Validate reports it
	}
	return schema
}

// Column returns the declared column with this name.
func (contract *Contract) Column(name string) (ContractColumn, bool) {
	if contract == nil {
		return ContractColumn{}, false
	}
	for _, column := range contract.Columns {
		if column.Name == name {
			return column, true
		}
	}
	return ContractColumn{}, false
}

// Fingerprint is a hex digest of everything the contract promises: its
// columns, keys, failure mode and rescued-data rule. Two contracts with the
// same fingerprint promise the same thing, whatever version they carry. It
// is not the table's definition fingerprint: the keys and the requirements
// are in this one only.
func (contract *Contract) Fingerprint() string {
	if contract == nil {
		return ""
	}
	var text strings.Builder
	for _, column := range contract.Columns {
		text.WriteString(column.String())
		text.WriteByte('\n')
	}
	text.WriteString("keys ")
	text.WriteString(strings.Join(contract.Keys, ","))
	text.WriteString("\non violation ")
	text.WriteString(contract.Mode.String())
	if contract.AllowRescued {
		text.WriteString("\nallow rescued data")
	}
	for _, requirement := range contract.Requires {
		text.WriteString("\nrequires ")
		text.WriteString(requirement.Input)
		for _, column := range requirement.Columns {
			text.WriteString("\n  ")
			text.WriteString(column.String())
		}
		if len(requirement.Keys) > 0 {
			text.WriteString("\n  keys ")
			text.WriteString(strings.Join(requirement.Keys, ","))
		}
	}
	sum := sha256.Sum256([]byte(text.String()))
	return hex.EncodeToString(sum[:16])
}

// String formats the contract the way stream validate prints it.
func (contract *Contract) String() string {
	if contract == nil {
		return ""
	}
	parts := make([]string, 0, len(contract.Columns))
	for _, column := range contract.Columns {
		parts = append(parts, column.String())
	}
	text := strings.Join(parts, ", ")
	if len(contract.Keys) > 0 {
		text += " KEYS (" + strings.Join(contract.Keys, ", ") + ")"
	}
	text += " ON VIOLATION " + strings.ToUpper(contract.Mode.String())
	if contract.AllowRescued {
		text += " ALLOW RESCUED DATA"
	}
	return text
}

// definitionText is the part of the contract that belongs in the table's
// definition, and so in the fingerprint that decides whether a changed
// table is recomputed.
//
// The rule is what can change the table's contents, and nothing else:
//
//   - the declared columns, their types and their nullability, because a
//     row that does not meet them is dropped or quarantined;
//   - the failure mode, because DROP keeps fewer rows than FAIL;
//   - ALLOW RESCUED DATA, for the same reason.
//
// Left out, because they refuse or report but never change which rows the
// table holds: the version, the declared keys (a duplicate fails the
// epoch, it does not remove a row), and the input requirements, which are
// checked when the pipeline is planned and never at run time. Editing one
// of those is free: no recompute, nothing rewritten.
//
// ON ENTRY says when DROP and QUARANTINE act: as a row enters the table, so
// that what reads the table does not get it either. They once acted only as
// the epoch was stored, and a new contract left the rows the table held.
// The words make the definition another one, so the tables written then, and
// those below them, are recomputed once. FAIL acts as it did, by refusing the
// epoch, and keeps its definition.
func (contract *Contract) definitionText() string {
	if contract == nil {
		return ""
	}
	parts := make([]string, 0, len(contract.Columns))
	for _, column := range contract.Columns {
		parts = append(parts, column.String())
	}
	text := strings.Join(parts, ", ") + " ON VIOLATION " + strings.ToUpper(contract.Mode.String())
	if contract.Mode != ContractFail {
		text += " ON ENTRY"
	}
	if contract.AllowRescued {
		text += " ALLOW RESCUED DATA"
	}
	return text
}

// Validate reports what is wrong with the contract itself, before any data
// is looked at: a column with no name, a duplicate column, a key that is
// not a declared column, or a requirement with no input.
func (contract *Contract) Validate() []error {
	if contract == nil {
		return nil
	}
	var errs []error
	seen := map[string]bool{}
	for _, column := range contract.Columns {
		switch {
		case column.Name == "":
			errs = append(errs, fmt.Errorf("contract: a column has no name"))
		case seen[column.Name]:
			errs = append(errs, fmt.Errorf("contract: duplicate column %q", column.Name))
		case !column.Kind.Valid():
			errs = append(errs, fmt.Errorf("contract: column %q has an invalid type", column.Name))
		case column.Kind == row.KindDecimal && !(decimalType{precision: column.Precision, scale: column.Scale}).valid():
			errs = append(errs, fmt.Errorf("contract: column %q is DECIMAL(%d, %d), which is not a type", column.Name, column.Precision, column.Scale))
		case column.Kind.Nested() || column.Nested != "":
			if _, err := row.NewSchema(column.column()); err != nil {
				errs = append(errs, fmt.Errorf("contract: column %q: %v", column.Name, err))
			}
		}
		seen[column.Name] = true
	}
	if len(contract.Columns) == 0 && len(contract.Requires) == 0 {
		errs = append(errs, fmt.Errorf("contract: it declares no columns and no requirements"))
	}
	for _, key := range contract.Keys {
		if _, declared := contract.Column(key); !declared {
			errs = append(errs, fmt.Errorf("contract: key column %q is not declared", key))
		}
	}
	for _, requirement := range contract.Requires {
		if requirement.Input == "" {
			errs = append(errs, fmt.Errorf("contract: a requirement names no input"))
		}
		if len(requirement.Columns) == 0 && len(requirement.Keys) == 0 {
			errs = append(errs, fmt.Errorf("contract: the requirement on %q asks for nothing", requirement.Input))
		}
		required := map[string]bool{}
		for _, column := range requirement.Columns {
			required[column.Name] = true
		}
		for _, key := range requirement.Keys {
			if !required[key] {
				errs = append(errs, fmt.Errorf("contract: the requirement on %q names key column %q, which it does not require",
					requirement.Input, key))
			}
		}
	}
	return errs
}

// ---------------------------------------------------------------------------
// Compatibility

// NullabilityChange is a column that became required, or stopped being
// required. row.Diff does not report nullability, so the compatibility
// checker adds these on top of the structural changes it classifies.
type NullabilityChange struct {
	Column      string
	WasNullable bool
	NowNullable bool
}

func (change NullabilityChange) String() string {
	if change.NowNullable {
		return fmt.Sprintf("breaking: column %q is no longer required", change.Column)
	}
	return fmt.Sprintf("breaking: column %q is now required", change.Column)
}

// Compatibility is how one contract compares with the one before it.
//
// The structural part is row.Diff, the classification the engine already
// uses when a table's schema or definition changes: adding a column is an
// append, widening is a widen that recomputes by difference, and a drop,
// rename or narrowing is breaking. The contract adds nullability, which
// row.Diff leaves out: making a column required rejects old rows that held
// NULL, and making it optional weakens the promise consumers rely on, so
// both are breaking.
type Compatibility struct {
	// Changes are the structural changes, classified by row.Diff.
	Changes []row.Change
	// Nullability are the changes row.Diff does not report.
	Nullability []NullabilityChange
	// Keys is set when the declared keys changed. Dropping or changing a
	// key is breaking; declaring keys where there were none is compatible.
	KeysChanged bool
	KeysDropped bool
	// Impact is the largest impact among Changes: an append needs nothing,
	// a widen recomputes by difference, and a breaking change needs a full
	// refresh.
	Impact row.Impact
}

// Breaking reports whether the change needs a major version and a full
// refresh of the table and everything downstream.
func (compat Compatibility) Breaking() bool {
	return compat.Impact == row.ImpactBreaking || len(compat.Nullability) > 0 || compat.KeysDropped
}

// Changed reports whether anything changed at all.
func (compat Compatibility) Changed() bool {
	return len(compat.Changes) > 0 || len(compat.Nullability) > 0 || compat.KeysChanged
}

// Reasons returns one line per change, in the order they were found. A
// breaking line names the full refresh the change needs.
func (compat Compatibility) Reasons() []string {
	lines := make([]string, 0, len(compat.Changes)+len(compat.Nullability)+1)
	for _, change := range compat.Changes {
		lines = append(lines, change.String())
	}
	for _, change := range compat.Nullability {
		lines = append(lines, change.String())
	}
	if compat.KeysDropped {
		lines = append(lines, "breaking: a declared key was dropped or changed")
	} else if compat.KeysChanged {
		lines = append(lines, "append: keys are now declared")
	}
	return lines
}

// Summary is one line saying what the change costs, for stream validate.
func (compat Compatibility) Summary() string {
	switch {
	case !compat.Changed():
		return "unchanged"
	case compat.Breaking():
		return "breaking: full refresh needed"
	case compat.Impact == row.ImpactWiden:
		return "compatible: recomputed by difference"
	default:
		return "compatible"
	}
}

// Compare classifies the change from the old contract to the new one. A nil
// old contract means the new one is the first, which is never breaking.
func Compare(old, new *Contract) Compatibility {
	var compat Compatibility
	if new == nil {
		return compat
	}
	if old == nil {
		return compat
	}
	compat.Changes = row.Diff(old.Schema(), new.Schema())
	compat.Impact = row.MaxImpact(compat.Changes)
	for _, oldColumn := range old.Columns {
		newColumn, declared := new.Column(oldColumn.Name)
		if !declared || newColumn.Nullable == oldColumn.Nullable {
			continue
		}
		compat.Nullability = append(compat.Nullability, NullabilityChange{
			Column: oldColumn.Name, WasNullable: oldColumn.Nullable, NowNullable: newColumn.Nullable})
	}
	if !slices.Equal(old.Keys, new.Keys) {
		compat.KeysChanged = true
		compat.KeysDropped = len(old.Keys) > 0
	}
	return compat
}

// Next returns the version the new contract should carry, given the version
// the old one carried. A breaking change bumps the major version and resets
// the minor; any other change bumps the minor version. No change keeps the
// version. A zero previous version starts at 1.0.
func (compat Compatibility) Next(previous ContractVersion) ContractVersion {
	if previous.Zero() {
		return ContractVersion{Major: 1}
	}
	switch {
	case compat.Breaking():
		return ContractVersion{Major: previous.Major + 1}
	case compat.Changed():
		return ContractVersion{Major: previous.Major, Minor: previous.Minor + 1}
	default:
		return previous
	}
}

// ---------------------------------------------------------------------------
// Satisfaction: does a producer's promise meet a consumer's requirement?

// nodePromise is what a producer promises on its output. A producer with a
// contract promises its contract; one without promises the schema it was
// compiled to, with every column nullable, because an inferred column makes
// no promise about NULLs.
type nodePromise struct {
	// Node is the producer's name, for error messages.
	Node string
	// Columns are the promised columns.
	Columns []ContractColumn
	// Keys are the promised key columns.
	Keys []string
	// Declared is true when the promise comes from a contract rather than
	// from an inferred schema.
	Declared bool
	// Version is the promised contract's version, zero when Declared is
	// false.
	Version ContractVersion
}

// outputPromise returns what a node promises. contract may be nil, in which
// case the promise is the inferred schema, with every column nullable.
func outputPromise(node string, contract *Contract, schema *row.Schema) nodePromise {
	if contract != nil {
		return nodePromise{Node: node, Columns: contract.Columns, Keys: contract.Keys,
			Declared: true, Version: contract.Version}
	}
	promise := nodePromise{Node: node}
	for index := range schema.Len() {
		column := schema.Column(index)
		promise.Columns = append(promise.Columns, ContractColumn{Name: column.Name, Kind: column.Kind,
			Precision: column.Precision, Scale: column.Scale, Nested: column.Nested, Nullable: true})
	}
	return promise
}

// Column returns the promised column with this name.
func (promise nodePromise) Column(name string) (ContractColumn, bool) {
	for _, column := range promise.Columns {
		if column.Name == name {
			return column, true
		}
	}
	return ContractColumn{}, false
}

// unmetRequirements reports every way the promise fails to meet the requirement.
// An empty result means the edge is sound. consumer names the node that
// declared the requirement, for the error messages.
//
// A promised type meets a required type when a value of the promised type
// fits a column of the required type (row.Fits): an INT promise meets a
// DOUBLE requirement, because int widens to float, and not the other way
// round.
func unmetRequirements(consumer string, promise nodePromise, requirement Requirement) []error {
	var errs []error
	for _, required := range requirement.Columns {
		promised, promises := promise.Column(required.Name)
		if !promises {
			errs = append(errs, &ContractError{Consumer: consumer, Producer: promise.Node,
				Column: required.Name, Want: required.Kind, Problem: "the producer does not promise it",
				ProducerVersion: promise.Version})
			continue
		}
		if !typeFits(required.column(), promised.column()) {
			errs = append(errs, &ContractError{Consumer: consumer, Producer: promise.Node,
				Column: required.Name, Want: required.Kind, Got: promised.Kind,
				Problem:         typeProblem("the promised type does not fit", required.column(), promised.column()),
				ProducerVersion: promise.Version})
			continue
		}
		if !required.Nullable && promised.Nullable {
			errs = append(errs, &ContractError{Consumer: consumer, Producer: promise.Node,
				Column: required.Name, Want: required.Kind, Got: promised.Kind,
				Problem:         "it is required to be NOT NULL, and the producer promises it nullable",
				ProducerVersion: promise.Version})
		}
	}
	for _, key := range requirement.Keys {
		if !slices.Contains(promise.Keys, key) {
			errs = append(errs, &ContractError{Consumer: consumer, Producer: promise.Node,
				Column: key, Problem: "it is required to be a key, and the producer does not declare it as one",
				ProducerVersion: promise.Version})
		}
	}
	return errs
}

// ErrContract marks every contract failure, so a caller can tell one from
// any other error. A contract failure is deterministic: the same data
// breaks the same promise every time, so the engine never retries it.
var ErrContract = errors.New("data contract")

// ContractError is one unmet contract at one boundary. It names the
// boundary, the column, the expected and actual type, and the contract
// versions on both sides, so the failure points at the node that caused it
// rather than at wrong numbers found later downstream.
type ContractError struct {
	// Consumer is the node that declared the requirement, empty when the
	// failure is a node's own output promise.
	Consumer string
	// Producer is the node whose promise is short.
	Producer string
	Column   string
	Want     row.Kind
	Got      row.Kind
	Problem  string
	// ConsumerVersion and ProducerVersion are the contract versions on
	// each side, zero when that side has no contract.
	ConsumerVersion ContractVersion
	ProducerVersion ContractVersion
}

// Is reports that every ContractError is an ErrContract.
func (err *ContractError) Is(target error) bool { return target == ErrContract }

func (err *ContractError) Error() string {
	var text strings.Builder
	text.WriteString("contract: ")
	switch {
	case err.Consumer != "" && err.Producer != "":
		text.WriteString(err.Producer + " -> " + err.Consumer)
	case err.Producer != "":
		text.WriteString(err.Producer)
	default:
		text.WriteString(err.Consumer)
	}
	text.WriteString(": column " + strconv.Quote(err.Column) + ": " + err.Problem)
	if err.Want.Valid() && err.Got.Valid() && (err.Want != err.Got) {
		text.WriteString(": want " + err.Want.String() + ", got " + err.Got.String())
	} else if err.Want.Valid() && err.Problem != "" && err.Got == row.KindNull && err.Want != row.KindNull {
		text.WriteString(": want " + err.Want.String())
	}
	if !err.ConsumerVersion.Zero() || !err.ProducerVersion.Zero() {
		text.WriteString(" (contract ")
		if !err.ProducerVersion.Zero() {
			text.WriteString(err.Producer + " " + err.ProducerVersion.String())
		}
		if !err.ConsumerVersion.Zero() {
			if !err.ProducerVersion.Zero() {
				text.WriteString(", ")
			}
			text.WriteString(err.Consumer + " " + err.ConsumerVersion.String())
		}
		text.WriteString(")")
	}
	return text.String()
}

// missingColumns reports every declared column the schema does not carry: the
// node's own output promise, checked at plan time against the schema it
// compiled to. A contract is a floor, so a column the schema has and the
// contract does not is not reported here. Nullability is not checked at
// plan time, because an inferred schema never says a column is NOT NULL;
// the runtime output check enforces it on the rows themselves.
func (contract *Contract) missingColumns(node string, schema *row.Schema) []error {
	if contract == nil {
		return nil
	}
	var errs []error
	for _, declared := range contract.Columns {
		index, present := schema.Index(declared.Name)
		if !present {
			errs = append(errs, &ContractError{Producer: node, Column: declared.Name, Want: declared.Kind,
				Problem: "the node's output does not have it", ProducerVersion: contract.Version})
			continue
		}
		got := schema.Column(index)
		if !typeFits(declared.column(), got) {
			errs = append(errs, &ContractError{Producer: node, Column: declared.Name, Want: declared.Kind, Got: got.Kind,
				Problem:         typeProblem("the node's output type does not fit the promise", declared.column(), got),
				ProducerVersion: contract.Version})
		}
	}
	return errs
}
