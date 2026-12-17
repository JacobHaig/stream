package bench

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/bench/gen"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
)

// Contents is a table's rows as text ("col=value:kind ...", nulls left
// out, so a row before and after a column was appended is the same) with
// their weights.
type Contents map[string]int64

// ReadTable reads the current contents of the table at loc.
func ReadTable(ctx context.Context, loc string) (Contents, *row.Schema, error) {
	snapshot, err := table.Read(ctx, loc)
	if err != nil {
		return nil, nil, fmt.Errorf("snapshot %s: %w", loc, err)
	}
	out := Contents{}
	var sb strings.Builder
	for _, c := range snapshot.Rows {
		sb.Reset()
		for i := range snapshot.Schema.Len() {
			v := c.Row.Get(i)
			if v.IsNull() {
				continue
			}
			if sb.Len() > 0 {
				sb.WriteByte(' ')
			}
			fmt.Fprintf(&sb, "%s=%s:%s", snapshot.Schema.Column(i).Name, v, v.Kind())
		}
		out[sb.String()] += c.Weight
		if out[sb.String()] == 0 {
			delete(out, sb.String())
		}
	}
	return out, snapshot.Schema, nil
}

// Diff describes how two contents differ, or returns "" when they are
// equal. It shows at most a few rows.
func Diff(a, b Contents) string {
	if maps.Equal(a, b) {
		return ""
	}
	var lines []string
	for k, w := range a {
		if b[k] != w {
			lines = append(lines, fmt.Sprintf("  %s: %d vs %d", k, w, b[k]))
		}
	}
	for k, w := range b {
		if _, ok := a[k]; !ok {
			lines = append(lines, fmt.Sprintf("  %s: 0 vs %d", k, w))
		}
	}
	slices.Sort(lines)
	if len(lines) > 5 {
		lines = append(lines[:5], fmt.Sprintf("  ... %d more", len(lines)-5))
	}
	return fmt.Sprintf("%d rows vs %d rows\n%s", len(a), len(b), strings.Join(lines, "\n"))
}

// CompareTargets compares every table of two runs.
func CompareTargets(ctx context.Context, a, b Target, tables []string) error {
	var errs []string
	for _, name := range tables {
		ca, _, err := ReadTable(ctx, a.Location(name))
		if err != nil {
			return err
		}
		cb, _, err := ReadTable(ctx, b.Location(name))
		if err != nil {
			return err
		}
		if d := Diff(ca, cb); d != "" {
			errs = append(errs, name+": "+d)
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("tables differ:\n%s", strings.Join(errs, "\n"))
	}
	return nil
}

type agg struct{ views, total int64 }

// expected computes the gold tables from the generator: what the pipeline
// must produce for the page views written so far.
func (l *Lake) expected(where string) (perPage, perCountry map[string]agg, silver int) {
	users := gen.Final(l.Users)
	perPage, perCountry = map[string]agg{}, map[string]agg{}
	for i := range l.NextRow {
		v := l.ViewGen.At(i)
		if v.UserID == 0 || v.Device == "bot" || (where == EditedWhere && v.LatencyMS >= 400) {
			continue
		}
		silver++
		k := v.Page + "|" + v.Device
		a := perPage[k]
		perPage[k] = agg{a.views + 1, a.total + v.LatencyMS}
		if u, ok := users[v.UserID]; ok {
			k := u.Country + "|" + u.Tier
			a := perCountry[k]
			perCountry[k] = agg{a.views + 1, a.total + v.LatencyMS}
		}
	}
	return perPage, perCountry, silver
}

func readAgg(ctx context.Context, loc string, k1, k2 string) (map[string]agg, error) {
	snapshot, err := table.Read(ctx, loc)
	if err != nil {
		return nil, err
	}
	idx := func(name string) int {
		i, ok := snapshot.Schema.Index(name)
		if !ok {
			return -1
		}
		return i
	}
	i1, i2, iv, it := idx(k1), idx(k2), idx("views"), idx("latency_total")
	if min(i1, i2, iv, it) < 0 {
		return nil, fmt.Errorf("%s: unexpected schema %s", loc, snapshot.Schema)
	}
	out := map[string]agg{}
	for _, c := range snapshot.Rows {
		if c.Weight != 1 {
			return nil, fmt.Errorf("%s: row %s has weight %d", loc, c.Row, c.Weight)
		}
		k := c.Row.Get(i1).Str() + "|" + c.Row.Get(i2).Str()
		if _, dup := out[k]; dup {
			return nil, fmt.Errorf("%s: two rows for group %s", loc, k)
		}
		out[k] = agg{c.Row.Get(iv).Int(), c.Row.Get(it).Int()}
	}
	return out, nil
}

// CheckGold compares the gold tables (and the users table) of a full run
// with values computed from the generator.
func (l *Lake) CheckGold(ctx context.Context, t Target, where string) error {
	wantPage, wantCountry, _ := l.expected(where)
	gotPage, err := readAgg(ctx, t.Location(TPerPage), "page", "device")
	if err != nil {
		return err
	}
	if !maps.Equal(gotPage, wantPage) {
		return fmt.Errorf("%s: %d groups, want %d; first difference %s", TPerPage, len(gotPage), len(wantPage), firstDiff(gotPage, wantPage))
	}
	gotCountry, err := readAgg(ctx, t.Location(TPerCtry), "country", "tier")
	if err != nil {
		return err
	}
	if !maps.Equal(gotCountry, wantCountry) {
		return fmt.Errorf("%s: %d groups, want %d; first difference %s", TPerCtry, len(gotCountry), len(wantCountry), firstDiff(gotCountry, wantCountry))
	}
	return l.CheckUsers(ctx, t.Location(TUsers))
}

// CheckUsers compares a users table with the final state of the events.
func (l *Lake) CheckUsers(ctx context.Context, loc string) error {
	want := gen.Final(l.Users)
	snapshot, err := table.Read(ctx, loc)
	if err != nil {
		return err
	}
	if got := strings.Join(snapshot.Schema.Names(), ","); got != "id,name,country,tier" {
		return fmt.Errorf("users schema %s, want id, name, country, tier", snapshot.Schema)
	}
	n := 0
	for _, c := range snapshot.Rows {
		id := c.Row.Get(0).Int()
		u, ok := want[id]
		got := gen.User{Name: c.Row.Get(1).Str(), Country: c.Row.Get(2).Str(), Tier: c.Row.Get(3).Str()}
		if !ok || got != u || c.Weight != 1 {
			return fmt.Errorf("users: id %d is %+v x%d, want %+v (present %v)", id, got, c.Weight, u, ok)
		}
		n++
	}
	if n != len(want) {
		return fmt.Errorf("users: %d rows, want %d", n, len(want))
	}
	return nil
}

func firstDiff(got, want map[string]agg) string {
	keys := slices.Sorted(maps.Keys(want))
	for _, k := range keys {
		if got[k] != want[k] {
			return fmt.Sprintf("%s: got %+v, want %+v", k, got[k], want[k])
		}
	}
	for k, v := range got {
		if _, ok := want[k]; !ok {
			return fmt.Sprintf("%s: got %+v, want none", k, v)
		}
	}
	return "(none)"
}
