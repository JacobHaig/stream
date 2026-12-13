package editor

import (
	"strings"

	"github.com/uhstray-io/stream/internal/sql/funcs"
)

// Function is one entry of the function list an expression field offers.
// It comes from the binder's own catalog, so the editor can never offer a
// function the planner does not have.
type Function struct {
	Name string `json:"name"`
	// Signature reads as a person would write the call, such as
	// "round(x, digits)".
	Signature string `json:"signature"`
	// Class is "scalar" or "aggregate": an expression field offers the
	// scalar ones, a totals field offers both.
	Class   string `json:"class"`
	Returns string `json:"returns"`
	Doc     string `json:"doc"`
}

// Functions returns the functions an expression field can offer, sorted
// by name.
func Functions() []Function {
	var out []Function
	for _, entry := range funcs.All() {
		if entry.Class == funcs.Table {
			continue
		}
		out = append(out, Function{
			Name:      entry.Name,
			Signature: signatureOf(entry),
			Class:     entry.Class.String(),
			Returns:   returnsOf(entry),
			Doc:       entry.Doc,
		})
	}
	return out
}

func signatureOf(entry *funcs.Func) string {
	if entry.Star && len(entry.Params) == 0 {
		return entry.Name + "(*)"
	}
	names := make([]string, 0, len(entry.Params))
	for index, param := range entry.Params {
		name := param.Name
		if index >= entry.MinArgs {
			name = "[" + name + "]"
		}
		names = append(names, name)
	}
	if entry.Variadic {
		names = append(names, "...")
	}
	return entry.Name + "(" + strings.Join(names, ", ") + ")"
}

// returnsOf says what a call gives back. A function whose result follows
// its arguments says so rather than naming a type it may not return.
func returnsOf(entry *funcs.Func) string {
	switch entry.Rule {
	case funcs.Fixed:
		return strings.ToLower(entry.Returns.String())
	case funcs.SameAsFirst:
		return "the type of its first argument"
	case funcs.CommonOfAll, funcs.CommonOfRest:
		return "the common type of its arguments"
	case funcs.SumRule:
		return "the type of its argument"
	case funcs.AvgRule:
		return "double"
	}
	return ""
}
