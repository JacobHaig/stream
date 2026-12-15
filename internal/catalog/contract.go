package catalog

import (
	"context"
	"fmt"
	"time"

	"github.com/uhstray-io/stream/plan"
)

// ContractHistory is <lake>/_catalog/<schema>/<table>.contracts.json: every
// version of a table's data contract, oldest first. It says what the table
// promised at each of its versions, so an audit can read back what was
// guaranteed when a row was written.
//
// The lineage graph (issue #4) will give tables stable identities; until
// then a version is keyed by the table's name and the contract's own
// fingerprint, which is a digest of exactly what the contract promises.
type ContractHistory struct {
	Catalog  string           `json:"catalog"`
	Schema   string           `json:"schema"`
	Name     string           `json:"name"`
	Versions []ContractRecord `json:"versions"`
	Updated  time.Time        `json:"updated,omitzero"`
}

// ContractRecord is one version of a table's contract.
type ContractRecord struct {
	// Version is the contract version, "major.minor".
	Version plan.ContractVersion `json:"version"`
	// Fingerprint is the digest of what this version promises. Two
	// records with the same fingerprint promise the same thing.
	Fingerprint string `json:"fingerprint"`
	// AfterTableVersion is the table version this contract took effect
	// after: every later table version was written under it. It is -1
	// when the table had no version yet.
	AfterTableVersion int64 `json:"after_table_version"`
	// Compatibility is how this version compares with the one before it:
	// "initial", "compatible" or "breaking".
	Compatibility string `json:"compatibility"`
	// Changes are the changes from the version before, one line each.
	Changes []string `json:"changes,omitempty"`
	// Contract is what this version promises, in full.
	Contract *plan.Contract `json:"contract"`
	// Time is when the version was recorded.
	Time time.Time `json:"time,omitzero"`
}

// The Compatibility values of a ContractRecord.
const (
	CompatibilityInitial    = "initial"
	CompatibilityCompatible = "compatible"
	CompatibilityBreaking   = "breaking"
)

// Latest returns the newest recorded version, or false when there is none.
func (history ContractHistory) Latest() (ContractRecord, bool) {
	if len(history.Versions) == 0 {
		return ContractRecord{}, false
	}
	return history.Versions[len(history.Versions)-1], true
}

func contractKey(schema, name string) string {
	return Dir + "/" + schema + "/" + name + ".contracts.json"
}

// ReadContracts returns a table's recorded contract versions. The second
// result is false when the table has none.
func (store *Store) ReadContracts(ctx context.Context, schema, name string) (ContractHistory, bool, error) {
	bucket, err := store.bucket(ctx)
	if err != nil {
		return ContractHistory{}, false, err
	}
	var history ContractHistory
	found, err := readJSON(ctx, bucket, contractKey(schema, name), &history)
	if err != nil {
		return ContractHistory{}, false, fmt.Errorf("catalog: read the contract versions of %s.%s: %w", schema, name, err)
	}
	return history, found, nil
}

// RecordContract appends contract to a table's recorded versions when it
// promises something the last record does not. It returns the record in
// force and whether it wrote a new one.
//
// Recording is idempotent: a contract whose fingerprint matches the last
// record changes nothing, so a pipeline that restarts does not add a
// version every time it starts.
//
// The version is the one the contract declares. A contract that declares
// none gets the next version after the last record: a compatible change
// bumps the minor version, and a breaking change bumps the major version
// and needs a full refresh.
func (store *Store) RecordContract(ctx context.Context, schema, name string,
	contract *plan.Contract, afterTableVersion int64) (ContractRecord, bool, error) {
	if contract == nil {
		return ContractRecord{}, false, nil
	}
	history, _, err := store.ReadContracts(ctx, schema, name)
	if err != nil {
		return ContractRecord{}, false, err
	}
	previous, hadOne := history.Latest()
	if hadOne && previous.Fingerprint == contract.Fingerprint() {
		return previous, false, nil
	}

	record := ContractRecord{Fingerprint: contract.Fingerprint(), AfterTableVersion: afterTableVersion,
		Contract: contract, Time: time.Now().UTC(), Compatibility: CompatibilityInitial}
	if hadOne {
		compat := plan.Compare(previous.Contract, contract)
		record.Changes = compat.Reasons()
		record.Compatibility = CompatibilityCompatible
		if compat.Breaking() {
			record.Compatibility = CompatibilityBreaking
		}
		record.Version = compat.Next(previous.Version)
	} else {
		record.Version = plan.ContractVersion{Major: 1}
	}
	if !contract.Version.Zero() {
		record.Version = contract.Version
	}

	history.Catalog, history.Schema, history.Name = DefaultCatalog, schema, name
	history.Versions = append(history.Versions, record)
	history.Updated = time.Now().UTC()
	bucket, err := store.bucket(ctx)
	if err != nil {
		return record, false, err
	}
	if _, err := writeJSON(ctx, bucket, contractKey(schema, name), history); err != nil {
		return record, false, fmt.Errorf("catalog: record the contract of %s.%s: %w", schema, name, err)
	}
	return record, true, nil
}
