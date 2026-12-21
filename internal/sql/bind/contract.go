package bind

import (
	"slices"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/plan"
)

// contract binds the CONTRACT clause of a table definition. The clause's
// own column definitions are the output promise; when it declares none the
// table's column definitions are the promise instead, so a table that
// already lists its columns does not list them twice.
func (binder *binder) contract(clause *ast.Contract, tableColumns []*ast.ColumnDef) *plan.Contract {
	if clause == nil {
		return nil
	}
	columns := clause.Columns
	if len(columns) == 0 {
		columns = tableColumns
	}
	contract := &plan.Contract{
		Columns:      binder.contractColumns(columns),
		Mode:         contractMode(clause.Mode),
		AllowRescued: clause.AllowRescued,
	}
	for _, key := range clause.Keys {
		contract.Keys = append(contract.Keys, key.Name)
	}
	if clause.Version != nil {
		version, err := plan.ParseContractVersion(clause.Version.Value)
		if err != nil {
			binder.fail(clause.Version.Pos(), "contract version "+clause.Version.Value+" is not a version", "write it as major.minor, such as '1.0'")
		}
		contract.Version = version
	}
	for _, item := range clause.Requires {
		requirement := plan.Requirement{Input: item.Input.Name, Columns: binder.contractColumns(item.Columns)}
		for _, key := range item.Keys {
			requirement.Keys = append(requirement.Keys, key.Name)
		}
		contract.Requires = append(contract.Requires, requirement)
	}
	if len(clause.Freshness) > 0 {
		contract.ServiceLevel.Freshness = binder.contractFreshness(clause.Freshness)
	}
	if len(contract.Columns) == 0 && len(contract.Requires) == 0 && !contract.ServiceLevel.Declared() {
		binder.fail(clause.Pos(), "this CONTRACT declares no columns, no requirements and no service level",
			"list the columns it promises, or give the table column definitions")
	}
	return contract
}

// contractColumns turns column definitions into contract columns. A column
// is nullable unless it says NOT NULL.
func (binder *binder) contractColumns(defs []*ast.ColumnDef) []plan.ContractColumn {
	var columns []plan.ContractColumn
	for _, def := range defs {
		typ, valid := binder.typeOf(def.Type)
		if !valid {
			continue
		}
		columns = append(columns, plan.ContractColumn{Name: def.Name.Name, Kind: typ.kind,
			Precision: typ.precision, Scale: typ.scale, Nested: typ.nested, Nullable: !def.NotNull})
	}
	return columns
}

func contractMode(mode ast.ContractMode) plan.ContractMode {
	switch mode {
	case ast.ContractQuarantine:
		return plan.ContractQuarantine
	case ast.ContractDrop:
		return plan.ContractDrop
	}
	return plan.ContractFail
}

// contractFreshness binds the FRESHNESS item of a CONTRACT clause.
//
// The clause writes the freshness keys bare - warn_after, not
// freshness.warn_after - because inside a CONTRACT there is nothing else
// they could belong to. The freshness package parses the prefixed form, so
// the keys are prefixed here and handed to it: one parser reads both
// spellings, and the two cannot drift apart.
//
// A key that is not a freshness key is reported in the vocabulary the
// clause was written in, bare, rather than in the prefixed spelling the
// user never typed. The known names come from the freshness package's own
// constants, so this does not hold a second copy of the list.
func (binder *binder) contractFreshness(items []*ast.Property) freshness.Declaration {
	properties := make(map[string]string, len(items))
	for _, item := range items {
		key := strings.ToLower(item.Key)
		if !slices.Contains(freshnessKeys(), key) {
			binder.fail(item.Pos(), "unknown freshness key "+strconv.Quote(item.Key),
				"the freshness keys are "+strings.Join(freshnessKeys(), ", "))
			continue
		}
		if item.Value == nil {
			binder.fail(item.Pos(), "freshness key "+strconv.Quote(item.Key)+" has no value", "")
			continue
		}
		properties[freshness.Prefix+key] = item.Value.Value
	}
	declaration, err := freshness.FromProperties(properties)
	if err != nil {
		binder.fail(items[0].Pos(), bareFreshness(err.Error()), "")
		return freshness.Declaration{}
	}
	if err := declaration.Validate(); err != nil {
		binder.fail(items[0].Pos(), bareFreshness(err.Error()), "")
		return freshness.Declaration{}
	}
	return declaration
}

// freshnessKeys are the keys a FRESHNESS item accepts, bare. They are the
// freshness package's own property names with the prefix taken off, so the
// two lists cannot disagree.
func freshnessKeys() []string {
	prefixed := []string{freshness.PropMeasure, freshness.PropWarnAfter, freshness.PropErrorAfter,
		freshness.PropEventColumn, freshness.PropMode, freshness.PropEvery, freshness.PropUnachievable}
	bare := make([]string, len(prefixed))
	for index, key := range prefixed {
		bare[index] = strings.TrimPrefix(key, freshness.Prefix)
	}
	return bare
}

// bareFreshness rewrites a message from the freshness package into the
// vocabulary of the CONTRACT clause, which writes its keys without the
// prefix.
//
// Only the known key names are rewritten, never the bare prefix wherever
// it appears: a message may quote a value the user wrote, and stripping
// the prefix out of "freshness.foo" as a value would report back
// something they never typed.
func bareFreshness(message string) string {
	for _, key := range freshnessKeys() {
		message = strings.ReplaceAll(message, freshness.Prefix+key, key)
	}
	return message
}
