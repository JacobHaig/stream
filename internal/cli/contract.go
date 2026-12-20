package cli

import (
	"context"
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/internal/contracts"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
)

// The Compatibility values a contractReport carries.
const (
	compatNew       = "new"
	compatUnchanged = "unchanged"
)

// contractOf builds the contract part of a table's report: what the table
// promises, what it needs from its inputs, and how it compares with the
// version the catalog recorded. A table without a contract reports
// nothing.
func contractOf(ctx context.Context, proj *project, pipeline string, info *plan.TableInfo) *contractReport {
	contract := info.Contract
	if contract == nil {
		return nil
	}
	report := &contractReport{
		Version:      contract.Version.String(),
		Columns:      []columnReport{},
		Keys:         contract.Keys,
		OnViolation:  contract.Mode.String(),
		AllowRescued: contract.AllowRescued,
	}
	if contract.Version.Zero() {
		report.Version = ""
	}
	for _, column := range contract.Columns {
		entry := columnReport{Name: column.Name, Type: column.TypeName()}
		if !column.Nullable {
			entry.Type += " NOT NULL"
		}
		report.Columns = append(report.Columns, entry)
	}
	for _, requirement := range contract.Requires {
		parts := make([]string, len(requirement.Columns))
		for index, column := range requirement.Columns {
			parts[index] = column.String()
		}
		text := requirement.Input + " (" + strings.Join(parts, ", ") + ")"
		if len(requirement.Keys) > 0 {
			text += " KEYS (" + strings.Join(requirement.Keys, ", ") + ")"
		}
		report.Requires = append(report.Requires, text)
	}
	if info.Contract.ServiceLevel.Declared() {
		report.Freshness = info.Contract.ServiceLevel.Freshness.String()
	}
	report.Compatibility = compatNew
	recorded, hasRecorded := recordedContract(ctx, proj, pipeline, info.Name)
	if !hasRecorded {
		if report.Version == "" {
			report.Version = "1.0"
		}
		return report
	}
	report.Recorded = recorded.Version.String()
	compat := plan.Compare(recorded.Contract, contract)
	report.Changes = compat.Reasons()
	switch {
	case !compat.Changed():
		report.Compatibility = compatUnchanged
	default:
		report.Compatibility = compat.Summary()
	}
	if report.Version == "" {
		report.Version = compat.Next(recorded.Version).String()
	}
	if diff, hasRecord := readerDiff(ctx, proj, pipeline, info); hasRecord {
		report.Readers = readersVerdict(diff)
		for _, change := range diff.Changes {
			report.ReaderChanges = append(report.ReaderChanges, change.String())
		}
	}
	return report
}

// The Readers values of a contractReport.
const (
	readersUnchanged  = "unchanged"
	readersCompatible = "compatible"
	readersAnnounced  = "breaking, announced by a new major version"
	readersBreaking   = "breaking"
)

func readersVerdict(diff contracts.TableDiff) string {
	switch {
	case len(diff.Changes) == 0:
		return readersUnchanged
	case diff.Failing():
		return readersBreaking
	case diff.Breaking:
		return readersAnnounced
	}
	return readersCompatible
}

// readerDiff compares a table's contract in the code with the newest one
// the catalog recorded, from the side of the table's readers (ADR-0038).
// The second result is false when there is no record to compare with.
func readerDiff(ctx context.Context, proj *project, pipeline string, info *plan.TableInfo) (contracts.TableDiff, bool) {
	if proj == nil || proj.storage == "" {
		return contracts.TableDiff{}, false
	}
	diff, found, err := contracts.AgainstRecord(ctx, catalog.Open(proj.storage), pipeline, info.Name, info.Contract)
	if err != nil {
		return contracts.TableDiff{}, false
	}
	return diff, found
}

// readerBreak is the validate error for a contract change that breaks the
// table's readers and that no new major version announces, or "".
func readerBreak(ctx context.Context, proj *project, pipeline string, info *plan.TableInfo) string {
	diff, _ := readerDiff(ctx, proj, pipeline, info)
	return diff.Refusal()
}

// recordedContract returns the contract version the catalog holds for a
// table. A lake with no catalog, or a table with no recorded contract,
// reports none: validate still says what the contract promises, it just
// has nothing to compare it with.
func recordedContract(ctx context.Context, proj *project, pipeline, table string) (catalog.ContractRecord, bool) {
	if proj == nil || proj.storage == "" {
		return catalog.ContractRecord{}, false
	}
	history, hasHistory, err := catalog.Open(proj.storage).ReadContracts(ctx, lineage.TableRef(pipeline, table))
	if err != nil || !hasHistory {
		return catalog.ContractRecord{}, false
	}
	return history.LastDeclared()
}

// printContract prints a table's contract under its expectations.
func printContract(env *Env, report *contractReport) {
	if report == nil {
		return
	}
	writer := env.Stdout
	fmt.Fprintf(writer, "    contract  version %s", report.Version)
	if report.Recorded != "" && report.Recorded != report.Version {
		fmt.Fprintf(writer, " (the catalog holds %s)", report.Recorded)
	}
	fmt.Fprintf(writer, ", on violation %s", strings.ToUpper(report.OnViolation))
	if report.AllowRescued {
		fmt.Fprint(writer, ", rescued data allowed")
	}
	fmt.Fprintln(writer)
	columns := &grid{}
	for _, column := range report.Columns {
		columns.add(column.Name, column.Type)
	}
	columns.write(writer, env, "      ")
	if len(report.Keys) > 0 {
		fmt.Fprintf(writer, "      keys %s\n", strings.Join(report.Keys, ", "))
	}
	for _, requirement := range report.Requires {
		fmt.Fprintf(writer, "      requires %s\n", requirement)
	}
	style, label := ansiGreen, report.Compatibility
	switch {
	case strings.HasPrefix(report.Compatibility, "breaking"):
		style = ansiRed
	case report.Compatibility == compatNew:
		style, label = ansiDim, "new: nothing recorded to compare with"
	}
	fmt.Fprintf(writer, "      %s\n", env.style(style, label))
	for _, change := range report.Changes {
		fmt.Fprintf(writer, "        %s\n", env.style(ansiDim, change))
	}
	if report.Readers != "" && report.Readers != readersUnchanged {
		style := ansiGreen
		switch report.Readers {
		case readersBreaking:
			style = ansiRed
		case readersAnnounced:
			style = ansiYellow
		}
		fmt.Fprintf(writer, "      %s\n", env.style(style, "for readers: "+report.Readers))
		for _, change := range report.ReaderChanges {
			fmt.Fprintf(writer, "        %s\n", env.style(ansiDim, change))
		}
	}
}
