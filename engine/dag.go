package engine

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/table"
)

// plan checks the whole set of pipelines and returns the upstreams of each
// one: the explicit DependsOn names plus the pipelines whose tables it reads
// through a table source. It reports every problem at once.
func plan(defs []*pipelineDef) (map[string][]string, error) {
	var errs []error
	type tableRef struct{ pipeline, table string }
	owner := map[string]tableRef{} // normalized table location -> its table
	reads := map[string][]string{}
	for _, d := range defs {
		g, err := d.p.Build()
		if err != nil {
			errs = append(errs, fmt.Errorf("engine: %w", err))
			continue
		}
		for _, t := range g.Tables() {
			if t.Location() == "" {
				errs = append(errs, fmt.Errorf("engine: pipeline %s: table %s has no location: use stream.Storage(url) on the pipeline or stream.Location(url) on the table", d.name, t.Name()))
				continue
			}
			loc := table.NormalizeLocation(t.Location())
			if o, ok := owner[loc]; ok {
				errs = append(errs, fmt.Errorf("engine: table %s of pipeline %s and table %s of pipeline %s are both stored at %s",
					o.table, o.pipeline, t.Name(), d.name, t.Location()))
				continue
			}
			owner[loc] = tableRef{d.name, t.Name()}
		}
		for _, s := range g.Sources() {
			if loc, ok := sourceTableLocation(s); ok {
				reads[d.name] = append(reads[d.name], table.NormalizeLocation(loc))
			}
		}
	}

	byName := map[string]*pipelineDef{}
	for _, d := range defs {
		byName[d.name] = d
	}
	ups := map[string][]string{}
	for _, d := range defs {
		var list []string
		for _, n := range d.dependsOn {
			switch {
			case n == d.name:
				errs = append(errs, fmt.Errorf("engine: pipeline %s depends on itself", d.name))
			case byName[n] == nil:
				errs = append(errs, fmt.Errorf("engine: pipeline %s depends on %s, which was not added", d.name, n))
			default:
				list = append(list, n)
			}
		}
		for _, loc := range reads[d.name] {
			if o, ok := owner[loc]; ok && o.pipeline != d.name {
				list = append(list, o.pipeline)
			}
		}
		slices.Sort(list)
		ups[d.name] = slices.Compact(list)
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	if cycle := findCycle(defs, ups); cycle != nil {
		return nil, fmt.Errorf("engine: pipeline dependencies have a cycle: %s", strings.Join(cycle, " -> "))
	}
	return ups, nil
}

// findCycle returns a dependency cycle as a path that starts and ends with
// the same pipeline, or nil.
func findCycle(defs []*pipelineDef, ups map[string][]string) []string {
	const (
		unvisited = iota
		visiting
		done
	)
	state := map[string]int{}
	var path []string
	var visit func(n string) []string
	visit = func(n string) []string {
		switch state[n] {
		case visiting:
			i := slices.Index(path, n)
			return append(slices.Clone(path[i:]), n)
		case done:
			return nil
		}
		state[n] = visiting
		path = append(path, n)
		for _, up := range ups[n] {
			if c := visit(up); c != nil {
				return c
			}
		}
		path = path[:len(path)-1]
		state[n] = done
		return nil
	}
	for _, d := range defs {
		if c := visit(d.name); c != nil {
			// The path follows upstream edges; show it in data-flow order.
			slices.Reverse(c)
			return c
		}
	}
	return nil
}
