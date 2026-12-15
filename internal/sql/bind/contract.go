package bind

import (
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
	if clause.Freshness != "" || clause.FreshnessPos != (ast.Pos{}) {
		// Freshness belongs to the service-level work (issue #7), which
		// owns the vocabulary and the checker. A contract holding a second
		// spelling of the same thing is how two of them start to disagree.
		binder.fail(clause.FreshnessPos, "FRESHNESS is not part of a CONTRACT yet",
			"declare it with TBLPROPERTIES ('freshness.warn_after' = '2m', 'freshness.error_after' = '5m')")
	}
	if len(contract.Columns) == 0 && len(contract.Requires) == 0 {
		binder.fail(clause.Pos(), "this CONTRACT declares no columns and no requirements",
			"list the columns it promises, or give the table column definitions")
	}
	return contract
}

// contractColumns turns column definitions into contract columns. A column
// is nullable unless it says NOT NULL.
func (binder *binder) contractColumns(defs []*ast.ColumnDef) []plan.ContractColumn {
	var columns []plan.ContractColumn
	for _, def := range defs {
		kind, valid := binder.kind(def.Type)
		if !valid {
			continue
		}
		columns = append(columns, plan.ContractColumn{Name: def.Name.Name, Kind: kind, Nullable: !def.NotNull})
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
