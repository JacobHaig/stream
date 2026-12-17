package stream

import (
	"fmt"
	"github.com/uhstray-io/stream/freshness"

	"github.com/uhstray-io/stream/plan"
)

// ContractColumn is one column a contract declares.
type ContractColumn = plan.ContractColumn

// ContractMode is what a table does with data that breaks its contract.
type ContractMode = plan.ContractMode

// The contract failure modes.
const (
	// ContractFail stops the run and commits nothing for the epoch. It is
	// the default.
	ContractFail = plan.ContractFail
	// ContractQuarantine moves the violating rows aside and commits the
	// rest. They go to the table's quarantine table, with the part of the
	// contract they broke.
	ContractQuarantine = plan.ContractQuarantine
	// ContractDrop drops the violating rows and commits the rest.
	ContractDrop = plan.ContractDrop
)

// Column declares a nullable contract column. Call NotNull on it to make
// the column required:
//
//	stream.Column("order_id", stream.Int).NotNull()
func Column(name string, kind Kind) ContractColumn {
	return ContractColumn{Name: name, Kind: kind, Nullable: true}
}

// Contract declares the columns the table promises on its output. Every
// one of them must be in the table's rows, with a type that fits, and a
// column declared NOT NULL must never hold NULL.
//
// A table without a contract is checked no differently than it was before
// contracts existed.
//
//	p.StreamingTable("orders", df,
//	    stream.Contract(
//	        stream.Column("order_id", stream.Int).NotNull(),
//	        stream.Column("amount", stream.Float),
//	    ),
//	    stream.ContractKeys("order_id"),
//	)
func Contract(columns ...ContractColumn) TableOption {
	return func(config *tableConfig) {
		contract := config.ensureContract()
		contract.Columns = append(contract.Columns, columns...)
	}
}

// ContractKeys declares the columns the table's rows are unique by. The
// engine checks uniqueness against the table's committed rows, so a
// duplicate that a later change creates is caught too.
func ContractKeys(cols ...string) TableOption {
	return func(config *tableConfig) {
		contract := config.ensureContract()
		contract.Keys = append(contract.Keys, cols...)
	}
}

// OnViolation sets what happens to data that breaks the contract:
// ContractFail (the default), ContractQuarantine or ContractDrop.
func OnViolation(mode ContractMode) TableOption {
	return func(config *tableConfig) { config.ensureContract().Mode = mode }
}

// AllowRescuedData lets the table's _rescued_data column hold data.
// Without it, a non-empty _rescued_data value breaks the contract,
// because rescued data is data the contract did not account for.
func AllowRescuedData() TableOption {
	return func(config *tableConfig) { config.ensureContract().AllowRescued = true }
}

// ContractVersion sets the contract's version, written "major.minor". A
// compatible change bumps the minor version; a breaking change bumps the
// major version and needs a full refresh.
func ContractVersion(version string) TableOption {
	return func(config *tableConfig) {
		parsed, err := plan.ParseContractVersion(version)
		if err != nil {
			config.errs = append(config.errs, err)
			return
		}
		config.ensureContract().Version = parsed
	}
}

// Requires declares what the table needs from one of its inputs. The
// engine checks it against what that input promises, so a producer change
// that breaks this table fails at stream validate even when the
// producer's own contract allows it.
//
//	stream.Requires("raw_orders", stream.Column("order_id", stream.Int).NotNull())
func Requires(input string, columns ...ContractColumn) TableOption {
	return func(config *tableConfig) {
		contract := config.ensureContract()
		for index := range contract.Requires {
			if contract.Requires[index].Input == input {
				contract.Requires[index].Columns = append(contract.Requires[index].Columns, columns...)
				return
			}
		}
		contract.Requires = append(contract.Requires, plan.Requirement{Input: input, Columns: columns})
	}
}

// RequiresKeys declares that an input must have these key columns. The
// columns must also be required with Requires.
func RequiresKeys(input string, cols ...string) TableOption {
	return func(config *tableConfig) {
		contract := config.ensureContract()
		for index := range contract.Requires {
			if contract.Requires[index].Input == input {
				contract.Requires[index].Keys = append(contract.Requires[index].Keys, cols...)
				return
			}
		}
		contract.Requires = append(contract.Requires, plan.Requirement{Input: input, Keys: cols})
	}
}

// ensureContract returns the table's contract, making it on first use so
// that the contract options can be given in any order.
func (config *tableConfig) ensureContract() *plan.Contract {
	if config.contract == nil {
		config.contract = &plan.Contract{}
	}
	return config.contract
}

// contractText formats the contract for an error message.
func contractText(contract *plan.Contract) string {
	if contract == nil {
		return ""
	}
	return fmt.Sprintf("contract %s", contract)
}

// ContractFreshness declares the freshness bound as part of the table's
// contract, rather than as a table property.
//
// The difference is who the promise is for. stream.Freshness is the
// operator's setting for this deployment; a bound in the contract is what
// the table promises its consumers, so it wins over both a table property
// and the pipeline's own block (see freshness.Resolve).
//
//	stream.Contract(stream.Column("id", stream.Int).NotNull()),
//	stream.ContractFreshness(freshness.Declaration{ErrorAfter: 5 * time.Minute}),
//
// A freshness breach is reported, never a failure: late data is still
// correct data, so OnViolation does not apply to it.
func ContractFreshness(declaration freshness.Declaration) TableOption {
	return func(config *tableConfig) {
		if err := declaration.Validate(); err != nil {
			config.errs = append(config.errs, err)
			return
		}
		config.ensureContract().ServiceLevel.Freshness = declaration
	}
}
