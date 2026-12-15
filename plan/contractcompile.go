package plan

import (
	"fmt"
	"slices"

	"github.com/uhstray-io/stream/row"
	"strings"
)

// checkContracts runs the plan-time contract checks, once every table has
// compiled. It reports:
//
//   - a contract that is wrong in itself (a key that is not a column, say);
//   - a table whose output does not carry a column its own contract
//     promises;
//   - an edge whose producer's promise does not meet the consumer's
//     declared requirement.
//
// A violation fails Compile, so it fails stream validate and stream run
// before anything is written.
func (compiler *compiler) checkContracts() []error {
	var errs []error
	for _, table := range compiler.p.Tables {
		state := compiler.tables[table.Name]
		if state == nil || state.failed || state.info == nil {
			continue
		}
		contract := table.Contract
		if contract == nil {
			continue
		}
		for _, err := range contract.Validate() {
			errs = append(errs, fmt.Errorf("plan: table %s: %w", table.Name, err))
		}
		if contract.Mode == ContractQuarantine && isCDC(table.Kind) {
			// A quarantine table holds a row as it entered the table. For
			// an AUTO CDC table those are the change events, not the rows
			// the contract checked, so a quarantined row would be stored
			// under a schema it does not have.
			errs = append(errs, fmt.Errorf("plan: table %s: ON VIOLATION QUARANTINE cannot be used on an %s table, "+
				"because its quarantine table holds the change events it reads and not the rows it stores. "+
				"Use FAIL or DROP, or declare the contract on the table that produces the changes",
				table.Name, table.Kind))
		}
		errs = append(errs, contract.Meets(table.Name, state.info.Schema)...)
		errs = append(errs, compiler.checkRequirements(state)...)
		errs = append(errs, compiler.checkEvolution(state)...)
	}
	return errs
}

// checkEvolution rejects a contracted table that reads a source in
// row.NoEvolution mode. That mode drops a field the schema does not have before
// anything downstream sees it, so the contract's ingestion check would
// never be told that the data had a column the contract does not declare.
// A guarantee that silently stops applying is worse than none, so the
// pairing is refused rather than warned about.
func (compiler *compiler) checkEvolution(state *tableState) []error {
	var errs []error
	for _, name := range state.reads {
		info := compiler.sources[name]
		if info == nil {
			continue // a pipeline table, which has no evolution mode
		}
		evolving, saysMode := info.src.(EvolvingSource)
		if !saysMode || evolving.Evolution() != row.NoEvolution {
			continue
		}
		errs = append(errs, fmt.Errorf("plan: table %s: its contract cannot be checked against source %s, "+
			"which reads with schema evolution mode %q: that mode drops a field the schema does not have, "+
			"so the contract would never see it. Use %q, %q or %q",
			state.def.Name, name, row.NoEvolution, row.AddNewColumns, row.Rescue, row.FailOnNewColumns))
	}
	return errs
}

// checkRequirements checks each of the table's declared input
// requirements against what that input promises.
func (compiler *compiler) checkRequirements(state *tableState) []error {
	var errs []error
	for _, requirement := range state.def.Contract.Requires {
		promise, err := compiler.promiseOf(state, requirement.Input)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, unmet := range Satisfies(state.def.Name, promise, requirement) {
			if contractErr, isContractError := unmet.(*ContractError); isContractError {
				contractErr.ConsumerVersion = state.def.Contract.Version
			}
			errs = append(errs, unmet)
		}
	}
	return errs
}

// promiseOf returns what the named input promises: its contract when it is
// a pipeline table that declares one, otherwise the schema it compiled to,
// with every column nullable, because an inferred column promises nothing
// about NULLs.
func (compiler *compiler) promiseOf(state *tableState, input string) (Promise, error) {
	if !slices.Contains(state.reads, input) {
		return Promise{}, fmt.Errorf("plan: table %s: its contract requires %q, which it does not read; it reads %s",
			state.def.Name, input, readList(state.reads))
	}
	if upstream := compiler.tables[input]; upstream != nil {
		if upstream.info == nil {
			return Promise{}, fmt.Errorf("plan: table %s: its input %s did not compile", state.def.Name, input)
		}
		return PromiseOf(input, upstream.def.Contract, upstream.info.Schema), nil
	}
	source := compiler.sources[input]
	if source == nil || source.schema == nil {
		return Promise{}, fmt.Errorf("plan: table %s: the schema of source %s is not known", state.def.Name, input)
	}
	// A source has no contract of its own: a source's promise is declared
	// on the table that ingests it, and checked there.
	return PromiseOf(input, nil, source.schema), nil
}

// isCDC reports whether a table kind applies change events rather than
// storing the rows its query produces.
func isCDC(kind TableKind) bool { return kind == AutoCDC || kind == AutoCDCHistory }

func readList(reads []string) string {
	if len(reads) == 0 {
		return "nothing"
	}
	quoted := make([]string, len(reads))
	for index, name := range reads {
		quoted[index] = quoteIdent(name)
	}
	return strings.Join(quoted, ", ")
}

// Contracts returns the contracted tables of a compiled program, in
// topological order. stream validate prints them.
func (program *Program) Contracts() []*TableInfo {
	var out []*TableInfo
	for _, info := range program.tables {
		if info.Contract != nil {
			out = append(out, info)
		}
	}
	return out
}

// IngestContracts returns, for every contracted table whose query reads
// external sources directly, the sources it reads. The engine checks the
// contract against each of those sources' data as it is read, which is the
// ingestion check: a missing required column, a bad type or an undeclared
// column never silently changes the table.
func (program *Program) IngestContracts() map[string][]string {
	out := map[string][]string{}
	byName := map[string]*TableInfo{}
	for _, info := range program.tables {
		byName[info.Name] = info
	}
	for _, info := range program.tables {
		if info.Contract == nil {
			continue
		}
		for _, input := range info.Inputs {
			if byName[input] == nil { // not a pipeline table, so a source
				out[info.Name] = append(out[info.Name], input)
			}
		}
	}
	return out
}
