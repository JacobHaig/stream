package cli

import (
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/engine"
)

// printPlan prints the plan of validate --explain: for each table the
// action, the category of its change and the reason, in plain words.
func printPlan(env *Env, changes []changeReport) {
	out := env.Stdout
	fmt.Fprintln(out, "  plan since the last commit")
	table := &grid{header: []string{"table", "action", "change", "reason"}, full: true}
	for _, change := range changes {
		action := actionText(change.Action)
		if change.Decision == engine.DecisionBreaking {
			action = env.style(ansiYellow, action+" (needed)")
		}
		table.add(change.Table, action, categoryText(change.Category), humanize(change.Reason))
	}
	table.write(out, env, "    ")
	fmt.Fprintln(out, "    direct: the table's own definition changed; indirect: only a table or source above it did.")
	fmt.Fprintln(out, "    breaking: the rows it holds can change; non-breaking: they stay. An indirect non-breaking table is kept unless its reason says otherwise.")
}

// actionText is an action in plain words.
func actionText(action engine.Action) string {
	return strings.ReplaceAll(string(action), "_", " ")
}

// categoryText is a category in plain words, "-" for none.
func categoryText(category engine.Category) string {
	switch category {
	case engine.CategoryDirectlyBreaking:
		return "direct, breaking"
	case engine.CategoryDirectlyNonBreaking:
		return "direct, non-breaking"
	case engine.CategoryIndirectlyBreaking:
		return "indirect, breaking"
	case engine.CategoryIndirectlyNonBreaking:
		return "indirect, non-breaking"
	}
	return "-"
}
