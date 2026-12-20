package catalog

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
)

// ContractHistory is <lake>/_catalog/_contracts/<schema>/<table>.json:
// every version of a table's data contract, oldest first. It says what the
// table promised at each of its versions, so an audit can read back what
// was guaranteed when a row was written.
//
// It is keyed by the table's lineage reference, the same identity the
// lineage graph uses, so a contract and a lineage snapshot of one table
// always name it the same way. The folder starts with an underscore for the
// reason the lineage folder does: the catalog's own reader skips it, so a
// history is never mistaken for a table descriptor.
//
// A table has two fingerprints, and either can change without the other:
// its definition's (lineage.Version.DefinitionFingerprint) and its
// contract's (ContractRecord.ContractFingerprint). A table version is
// therefore joined to its contract by version number and never by
// fingerprint (see InForce).
type ContractHistory struct {
	Table    lineage.Ref      `json:"table"`
	Versions []ContractRecord `json:"versions"`
	Updated  time.Time        `json:"updated,omitzero"`
}

// ContractRecord is one version of a table's contract.
type ContractRecord struct {
	// Version is the contract version, "major.minor". A record that
	// withdraws the contract carries the version it withdrew.
	Version plan.ContractVersion `json:"version"`
	// ContractFingerprint is the digest of what this version promises. Two
	// records with the same fingerprint promise the same thing. It is empty
	// for a withdrawn contract.
	ContractFingerprint string `json:"contract_fingerprint,omitempty"`
	// AfterTableVersion is the table version this contract took effect
	// after: every later table version was written under it, until the next
	// record. It is 0 when the table had no version yet. It is lower than
	// the record before it when a full refresh started the table's versions
	// again from 1.
	AfterTableVersion int64 `json:"after_table_version"`
	// Compatibility is how this version compares with the one before it:
	// one of the Compatibility constants.
	Compatibility string `json:"compatibility"`
	// Changes are the changes from the version before, one line each.
	Changes []string `json:"changes,omitempty"`
	// Contract is what this version promises, in full. It is nil when the
	// table stopped declaring a contract.
	Contract *plan.Contract `json:"contract,omitempty"`
	// Time is when the version was recorded.
	Time time.Time `json:"time,omitzero"`
}

// The Compatibility values of a ContractRecord.
const (
	CompatibilityInitial    = "initial"
	CompatibilityCompatible = "compatible"
	CompatibilityBreaking   = "breaking"
	// CompatibilityUnchanged marks a record that promises what the one
	// before it did: the table's versions started again after a full
	// refresh, or only the declared version number changed.
	CompatibilityUnchanged = "unchanged"
	// CompatibilityWithdrawn marks the point where the table stopped
	// declaring a contract.
	CompatibilityWithdrawn = "withdrawn"
)

// Latest returns the newest record, or false when there is none. The table
// declares no contract now when the record's Contract is nil.
func (history ContractHistory) Latest() (ContractRecord, bool) {
	if len(history.Versions) == 0 {
		return ContractRecord{}, false
	}
	return history.Versions[len(history.Versions)-1], true
}

// LastDeclared returns the newest record that holds a contract, or false
// when there is none. It is what a new contract is compared with, also
// after the table went without one for a while.
func (history ContractHistory) LastDeclared() (ContractRecord, bool) {
	for index := len(history.Versions) - 1; index >= 0; index-- {
		if history.Versions[index].Contract != nil {
			return history.Versions[index], true
		}
	}
	return ContractRecord{}, false
}

// InForce returns the contract a table version was written under, or false
// when the table declared none then.
//
// It is the newest record that took effect before the version. Newest
// wins, not the highest AfterTableVersion: a full refresh starts the
// table's versions again from 1, and the records made after it are the ones
// that describe the versions the table has now.
func (history ContractHistory) InForce(tableVersion int64) (ContractRecord, bool) {
	for index := len(history.Versions) - 1; index >= 0; index-- {
		if record := history.Versions[index]; record.AfterTableVersion < tableVersion {
			return record, record.Contract != nil
		}
	}
	return ContractRecord{}, false
}

// contractKey is where a table's contract history is stored.
func contractKey(table lineage.Ref) (string, error) {
	if table.Kind != lineage.KindTable || !ValidName(table.Schema) || !ValidName(table.Name) {
		return "", fmt.Errorf("catalog: %q cannot name a table with a contract", table)
	}
	return Dir + "/_contracts/" + table.Schema + "/" + table.Name + ".json", nil
}

// ReadContracts returns a table's recorded contract versions. The second
// result is false when the table has none.
func (store *Store) ReadContracts(ctx context.Context, table lineage.Ref) (ContractHistory, bool, error) {
	key, err := contractKey(table)
	if err != nil {
		return ContractHistory{}, false, err
	}
	bucket, err := store.bucket(ctx, storage.OpenReadOnly)
	if err != nil {
		return ContractHistory{}, false, err
	}
	var history ContractHistory
	found, err := readJSON(ctx, bucket, key, &history)
	if err != nil {
		return ContractHistory{}, false, fmt.Errorf("catalog: read the contract versions of %s: %w", table, err)
	}
	return history, found, nil
}

// ContractTables returns the names of the tables of a schema (a pipeline)
// that have a contract history, in name order. A lake that does not exist
// yet has none.
func (store *Store) ContractTables(ctx context.Context, schema string) ([]string, error) {
	if !ValidName(schema) {
		return nil, fmt.Errorf("catalog: %q cannot name a schema", schema)
	}
	bucket, err := store.bucket(ctx, storage.OpenReadOnly)
	if errors.Is(err, storage.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	prefix := Dir + "/_contracts/" + schema + "/"
	var names []string
	for object, err := range bucket.List(ctx, prefix) {
		if errors.Is(err, storage.ErrNotExist) {
			break
		} else if err != nil {
			return nil, fmt.Errorf("catalog: list the contracts of %s: %w", schema, err)
		}
		name, isJSON := strings.CutSuffix(strings.TrimPrefix(object.Key, prefix), ".json")
		if isJSON && ValidName(name) {
			names = append(names, name)
		}
	}
	return names, nil
}

// JoinContracts sets the Contract of each version of a table to the
// contract the version was written under. A version written while the table
// declared none keeps a nil Contract.
func (store *Store) JoinContracts(ctx context.Context, table lineage.Ref, versions []lineage.Version) error {
	history, found, err := store.ReadContracts(ctx, table)
	if err != nil || !found {
		return err
	}
	for index := range versions {
		record, declared := history.InForce(versions[index].Version)
		if !declared {
			continue
		}
		versions[index].Contract = &lineage.ContractInForce{Version: record.Version.String(),
			ContractFingerprint: record.ContractFingerprint, AfterTableVersion: record.AfterTableVersion}
	}
	return nil
}

// RecordContract records what a table promises from now on, when that is
// not what its last record says. contract is nil for a table that declares
// none, which is recorded only when it declared one before. It returns the
// record in force and whether it wrote a new one.
//
// Recording is idempotent: a contract that matches the last record changes
// nothing, so a pipeline that restarts does not add a version every time it
// starts. The one exception is a table whose versions started again after a
// full refresh: its contract is recorded again, because the old records say
// which of the old version numbers they cover.
//
// The version is the one the contract declares. A contract that declares
// none gets the next version after the last one declared: a compatible
// change bumps the minor version, and a breaking change bumps the major
// version and needs a full refresh.
func (store *Store) RecordContract(ctx context.Context, table lineage.Ref,
	contract *plan.Contract, afterTableVersion int64) (ContractRecord, bool, error) {
	key, err := contractKey(table)
	if err != nil {
		return ContractRecord{}, false, err
	}
	history, _, err := store.ReadContracts(ctx, table)
	if err != nil {
		return ContractRecord{}, false, err
	}
	last, hasLast := history.Latest()
	if contract == nil && !hasLast {
		return ContractRecord{}, false, nil
	}
	restarted := hasLast && afterTableVersion < last.AfterTableVersion
	renumbered := contract != nil && !contract.Version.Zero() && contract.Version != last.Version
	if hasLast && last.ContractFingerprint == contract.Fingerprint() && !restarted && !renumbered {
		return last, false, nil
	}

	record := ContractRecord{ContractFingerprint: contract.Fingerprint(), AfterTableVersion: afterTableVersion,
		Contract: contract, Time: time.Now().UTC()}
	declared, hasDeclared := history.LastDeclared()
	switch {
	case contract == nil:
		record.Version, record.Compatibility = last.Version, CompatibilityWithdrawn
	case !hasDeclared:
		record.Version, record.Compatibility = plan.ContractVersion{Major: 1}, CompatibilityInitial
	default:
		compat := plan.Compare(declared.Contract, contract)
		record.Version, record.Changes = compat.Next(declared.Version), compat.Reasons()
		switch {
		case compat.Breaking():
			record.Compatibility = CompatibilityBreaking
		case declared.ContractFingerprint == record.ContractFingerprint:
			record.Compatibility = CompatibilityUnchanged
		default:
			record.Compatibility = CompatibilityCompatible
		}
	}
	if contract != nil && !contract.Version.Zero() {
		record.Version = contract.Version
	}

	history.Table = table
	history.Versions = append(history.Versions, record)
	history.Updated = time.Now().UTC()
	bucket, err := store.bucket(ctx, storage.Open)
	if err != nil {
		return record, false, err
	}
	if _, err := writeJSON(ctx, bucket, key, history); err != nil {
		return record, false, fmt.Errorf("catalog: record the contract of %s: %w", table, err)
	}
	return record, true, nil
}
