package files

import (
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/row"
)

// How much a source's schema may change.
//
// The evolution mode (Evolve) says what a reader does with a field the
// schema lacks or a value that does not fit a column: append it, rescue it,
// drop it, fail. The policy here is the question above that one: whether
// the schema is allowed to change at all, and when. A pipeline that has
// settled on its columns wants to hear about an input that would add one,
// even where the reader could absorb it.
//
// The check reuses row.Diff, the same classification the engine uses to
// decide whether a schema change is an append, a widening or breaking, so
// one rule covers every place a schema can move. A declared data contract
// overrides the policy for the columns it declares; the contracts track
// plugs in at checkSchemaPolicy.

// SchemaPolicy says how much a source's schema may change.
type SchemaPolicy uint8

const (
	// EvolveSchema lets the schema change on any ingestion, as far as the
	// evolution mode allows. It is the default, and it is what the source
	// did before there was a policy.
	EvolveSchema SchemaPolicy = iota
	// GrowSchemaOnce lets the schema grow while the source has read
	// nothing -- the initial load -- and fixes it after that. It suits a
	// source whose shape is learned from its first files and then settled.
	GrowSchemaOnce
	// LockSchema fixes the schema as soon as it is defined: by WithSchema,
	// or by the sample the source infers its first schema from. Input that
	// does not match it is bad input.
	LockSchema
)

var policyNames = [...]string{"evolve", "grow once", "locked"}

func (policy SchemaPolicy) String() string {
	if int(policy) < len(policyNames) {
		return policyNames[policy]
	}
	return fmt.Sprintf("SchemaPolicy(%d)", uint8(policy))
}

// ParseSchemaPolicy reads a policy name, case-insensitively: evolve,
// growOnce or locked.
func ParseSchemaPolicy(name string) (SchemaPolicy, error) {
	switch {
	case strings.EqualFold(name, "evolve"):
		return EvolveSchema, nil
	case strings.EqualFold(name, "growOnce"), strings.EqualFold(name, "grow once"):
		return GrowSchemaOnce, nil
	case strings.EqualFold(name, "locked"), strings.EqualFold(name, "lock"):
		return LockSchema, nil
	}
	return 0, fmt.Errorf("files: unknown schema policy %q", name)
}

// WithSchemaPolicy sets how much the source's schema may change. The
// default is EvolveSchema. It applies to a Rows source; a typed source
// takes its schema from its Go type, which no input can change.
func WithSchemaPolicy(policy SchemaPolicy) Option {
	return func(cfg *config) { cfg.policy = policy }
}

// checkSchemaPolicy fails when the change an epoch made to the schema is
// one the policy does not allow. initial says the epoch is the source's
// first, the initial load.
//
// A breaking change -- a column renamed, dropped or retyped in a way that
// is not widening -- fails under every policy and in both ingestion modes.
// Nothing valid is committed under a schema that no longer describes what
// was committed before it, so this is not something a permissive ingestion
// may pass over.
func (src *RowsSource) checkSchemaPolicy(initial bool, base, end *row.Schema) error {
	changes := row.Diff(base, end)
	if len(changes) == 0 {
		return nil
	}
	for _, change := range changes {
		if change.Impact == row.ImpactBreaking {
			return src.errorf("%w: %s, which no ingestion mode may skip. Rebuild the pipeline from the start of its sources (engine.FullRefresh) to take the new shape",
				errSchemaBreak, change)
		}
	}
	switch src.cfg.policy {
	case GrowSchemaOnce:
		if initial {
			return nil
		}
		return src.errorf("%w: schema policy %q lets the schema grow only during the initial load, and this epoch %s. Set files.WithSchemaPolicy(files.EvolveSchema) to allow it, or fix the input",
			errSchemaBreak, GrowSchemaOnce, describeChanges(changes))
	case LockSchema:
		return src.errorf("%w: schema policy %q fixes the schema once it is defined, and this epoch %s. Set a different files.WithSchemaPolicy to allow it, or fix the input",
			errSchemaBreak, LockSchema, describeChanges(changes))
	}
	return nil
}

// describeChanges reads the changes an epoch made as a phrase, so that the
// error says what the input did and not only that it did something.
func describeChanges(changes []row.Change) string {
	parts := make([]string, 0, len(changes))
	for _, change := range changes {
		parts = append(parts, change.String())
	}
	return "would " + strings.Join(parts, ", ")
}
