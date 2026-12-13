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
func (c *compiler) checkContracts() []error {
	var errs []error
	for _, t := range c.p.Tables {
		ts := c.tables[t.Name]
		if ts == nil || ts.failed || ts.info == nil {
			continue
		}
		contract := t.Contract
		if contract == nil {
			continue
		}
		for _, err := range contract.Validate() {
			errs = append(errs, fmt.Errorf("plan: table %s: %w", t.Name, err))
		}
		if contract.Mode == ContractQuarantine {
			errs = append(errs, fmt.Errorf("plan: table %s: ON VIOLATION QUARANTINE is not available yet; "+
				"it needs the quarantine table of the data-quality gates (issue #5). Use FAIL or DROP", t.Name))
		}
		errs = append(errs, contract.Meets(t.Name, ts.info.Schema)...)
		errs = append(errs, c.checkRequirements(ts)...)
		errs = append(errs, c.checkEvolution(ts)...)
	}
	return errs
}

// checkEvolution rejects a contracted table that reads a source in
// row.None mode. None drops a field the schema does not have before
// anything downstream sees it, so the contract's ingestion check would
// never be told that the data had a column the contract does not declare.
// A guarantee that silently stops applying is worse than none, so the
// pairing is refused rather than warned about.
func (c *compiler) checkEvolution(ts *tableState) []error {
	var errs []error
	for _, name := range ts.reads {
		info := c.sources[name]
		if info == nil {
			continue // a pipeline table, which has no evolution mode
		}
		evolving, ok := info.src.(EvolvingSource)
		if !ok || evolving.Evolution() != row.None {
			continue
		}
		errs = append(errs, fmt.Errorf("plan: table %s: its contract cannot be checked against source %s, "+
			"which reads with schema evolution mode %q: that mode drops a field the schema does not have, "+
			"so the contract would never see it. Use %q, %q or %q",
			ts.def.Name, name, row.None, row.AddNewColumns, row.Rescue, row.FailOnNewColumns))
	}
	return errs
}

// checkRequirements checks each of the table's declared input
// requirements against what that input promises.
func (c *compiler) checkRequirements(ts *tableState) []error {
	var errs []error
	for _, requirement := range ts.def.Contract.Requires {
		promise, err := c.promiseOf(ts, requirement.Input)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, unmet := range Satisfies(ts.def.Name, promise, requirement) {
			if contractErr, ok := unmet.(*ContractError); ok {
				contractErr.ConsumerVersion = ts.def.Contract.Version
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
func (c *compiler) promiseOf(ts *tableState, input string) (Promise, error) {
	if !slices.Contains(ts.reads, input) {
		return Promise{}, fmt.Errorf("plan: table %s: its contract requires %q, which it does not read; it reads %s",
			ts.def.Name, input, readList(ts.reads))
	}
	if upstream := c.tables[input]; upstream != nil {
		if upstream.info == nil {
			return Promise{}, fmt.Errorf("plan: table %s: its input %s did not compile", ts.def.Name, input)
		}
		return PromiseOf(input, upstream.def.Contract, upstream.info.Schema), nil
	}
	source := c.sources[input]
	if source == nil || source.schema == nil {
		return Promise{}, fmt.Errorf("plan: table %s: the schema of source %s is not known", ts.def.Name, input)
	}
	// A source has no contract of its own: a source's promise is declared
	// on the table that ingests it, and checked there.
	return PromiseOf(input, nil, source.schema), nil
}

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
func (p *Program) Contracts() []*TableInfo {
	var out []*TableInfo
	for _, t := range p.tables {
		if t.Contract != nil {
			out = append(out, t)
		}
	}
	return out
}

// IngestContracts returns, for every contracted table whose query reads
// external sources directly, the sources it reads. The engine checks the
// contract against each of those sources' data as it is read, which is the
// ingestion check: a missing required column, a bad type or an undeclared
// column never silently changes the table.
func (p *Program) IngestContracts() map[string][]string {
	out := map[string][]string{}
	byName := map[string]*TableInfo{}
	for _, t := range p.tables {
		byName[t.Name] = t
	}
	for _, t := range p.tables {
		if t.Contract == nil {
			continue
		}
		for _, input := range t.Inputs {
			if byName[input] == nil { // not a pipeline table, so a source
				out[t.Name] = append(out[t.Name], input)
			}
		}
	}
	return out
}
