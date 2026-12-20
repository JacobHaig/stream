package contracts

import (
	"context"
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
)

// AgainstRecord compares a table's contract in the code with the newest
// version the catalog recorded: what the table promises its readers as it
// runs now. The second result is false when there is nothing to compare:
// the catalog holds no version, or neither side has a contract. Only the
// contract is compared, because the catalog does not record expectations
// or gates.
func AgainstRecord(ctx context.Context, store *catalog.Store, pipeline, table string, contract *plan.Contract) (TableDiff, bool, error) {
	history, found, err := store.ReadContracts(ctx, lineage.TableRef(pipeline, table))
	if err != nil || !found {
		return TableDiff{}, false, err
	}
	latest, _ := history.Latest()
	if latest.Contract == nil && contract == nil {
		return TableDiff{}, false, nil
	}
	diff := DiffTable(Promise{Table: table, Contract: latest.Contract}, Promise{Table: table, Contract: contract})
	if diff.OldVersion == "" && latest.Contract != nil {
		diff.OldVersion = latest.Version.String()
	}
	diff.recorded = latest.Contract
	if diff.Breaking && latest.Contract != nil && latest.Contract.Version.Zero() {
		// The engine gave the recorded contract its version; announcing a
		// break means declaring a major version above that one.
		recorded := *latest.Contract
		recorded.Version = latest.Version
		diff.recorded = &recorded
		diff.Announced = Announces(&recorded, contract)
	}
	return diff, true, nil
}

// Refusal says why a table's contract change is refused, and what to do:
// the breaking changes, then the version that announces them. It is ""
// when the table does not fail.
func (diff TableDiff) Refusal() string {
	if !diff.Failing() {
		return ""
	}
	var reasons []string
	for _, change := range diff.Changes {
		if change.Breaking {
			reasons = append(reasons, change.Detail)
		}
	}
	text := fmt.Sprintf("table %s: the contract change breaks its readers: %s", diff.Table, strings.Join(reasons, "; "))
	if diff.NewVersion == "" && slicesHasKind(diff.Changes, ContractRemoved) {
		return text + "; keep the contract, or remove the table's readers first"
	}
	return text + fmt.Sprintf("; declare VERSION '%s' in the contract to announce it, or undo the change", NextMajor(diff.recorded))
}

func slicesHasKind(changes []Change, kind string) bool {
	for _, change := range changes {
		if change.Kind == kind {
			return true
		}
	}
	return false
}
