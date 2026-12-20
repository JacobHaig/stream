package replay

import (
	"hash/fnv"
	"math/big"
	"slices"
	"strconv"
)

// The oracle computes what every table must hold, with plain Go maps and
// slices, from the records delivered so far. It shares no code with the
// engine: it knows the meaning of the pipeline, not how the engine runs
// it.
//
// Rows are compared as text: "col=value" pairs in schema order, with
// timestamps as microseconds and nulls as "col=null". A table's checksum
// is the sum of the hashes of its rows, so it does not depend on order.

// Row is the text of one row.
type Row []byte

func (r Row) Int(col string, v int64) Row {
	r = appendSep(r, col)
	return strconv.AppendInt(r, v, 10)
}

func (r Row) Str(col, v string) Row {
	r = appendSep(r, col)
	return strconv.AppendQuote(r, v)
}

func (r Row) Null(col string) Row { return append(appendSep(r, col), "null"...) }

// Text appends a value written as it is, such as the digits of a decimal.
func (line Row) Text(col, text string) Row { return append(appendSep(line, col), text...) }

// Cents appends an amount in cents as a decimal with two places.
func (line Row) Cents(col string, cents int64) Row { return AppendCents(appendSep(line, col), cents) }

func appendSep(r Row, col string) Row {
	if len(r) > 0 {
		r = append(r, ' ')
	}
	r = append(r, col...)
	return append(r, '=')
}

// Hash is the row's hash.
func (r Row) Hash() uint64 {
	h := fnv.New64a()
	h.Write(r)
	x := h.Sum64()
	// splitmix64, so that sums of hashes spread well.
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ x>>31
}

// Sum is the size and checksum of a set of rows.
type Sum struct {
	Rows int64  `json:"rows"`
	Hash uint64 `json:"checksum"`
}

func (s *Sum) add(r Row, w int64) {
	s.Rows += w
	s.Hash += uint64(w) * r.Hash()
}

// Delta counts the rows a table gained and lost in one batch.
type Delta struct{ Added, Removed int64 }

// The table names.
const (
	TRaw     = "events_raw"
	TEvents  = "events"
	TUsers   = "users"
	THistory = "users_history"
	THour    = "views_per_hour"
	TPage    = "views_per_page"
	TCountry = "views_per_country"
	TRevenue = "revenue_per_page" // only in a Money run
)

// Tables lists the tables in pipeline order.
var Tables = []string{TRaw, TEvents, TUsers, THistory, THour, TPage, TCountry}

// GoldTables are the tables compared row by row. A Money run adds
// TRevenue.
var GoldTables = []string{THour, TPage, TCountry}

// Tables lists the tables of the generator's run in pipeline order.
func (gen *Gen) Tables() []string {
	if gen.Size.Money {
		return append(slices.Clone(Tables), TRevenue)
	}
	return Tables
}

// viewRow is the text of a view. A Money run has a price column last.
func viewRow(r Row, v View, money bool) Row {
	r = r.Int("event_id", v.ID).Int("version", int64(v.Version))
	if v.User == 0 {
		r = r.Null("user_id")
	} else {
		r = r.Int("user_id", int64(v.User))
	}
	r = r.Str("page", Pages[v.Page]).Str("device", Devices[v.Device]).
		Int("latency_ms", int64(v.Latency)).Str("ts", TSText(v.TS))
	switch {
	case !money:
		return r
	case v.Price == 0:
		return r.Null("price")
	}
	return r.Cents("price", v.Price)
}

// revenue is what revenue_per_page holds for a page: its rows, those of
// them with a price, and the total of those prices in cents.
type revenue struct{ rows, priced, cents int64 }

// revenueRow is the text of a page's revenue. The mean is a DECIMAL(14, 6),
// the type of AVG over a DECIMAL(10, 2), rounded half away from zero.
func revenueRow(line Row, page uint8, total revenue) Row {
	line = line.Str("page", Pages[page]).Int("priced", total.priced)
	if total.priced == 0 {
		return line.Null("revenue").Null("mean_price")
	}
	// The mean in millionths: cents × 10^4 / priced, rounded.
	mean := new(big.Int).Mul(big.NewInt(total.cents), big.NewInt(2*10_000))
	mean.Add(mean, big.NewInt(total.priced))
	mean.Quo(mean, big.NewInt(2*total.priced))
	digits := mean.String()
	for len(digits) < 7 {
		digits = "0" + digits
	}
	return line.Cents("revenue", total.cents).Text("mean_price", digits[:len(digits)-6]+"."+digits[len(digits)-6:])
}

func userRow(r Row, u UserEvent) Row {
	return r.Int("id", int64(u.ID)).Str("name", u.Name()).Str("country", Countries[u.Country]).Str("tier", Tiers[u.Tier])
}

func historyRow(r Row, u UserEvent, end int32) Row {
	r = userRow(r, u).Int("__START_AT", int64(u.Seq))
	if end == 0 {
		return r.Null("__END_AT")
	}
	return r.Int("__END_AT", int64(end))
}

// HourMicros is the start of hour h after Start, in microseconds since 1970.
func HourMicros(h int32) int64 { return Start.UnixMicro() + int64(h)*3_600_000_000 }

func hourRow(r Row, h int32, a agg) Row {
	return r.Int("hour", HourMicros(h)).Int("views", a.n).Int("latency_total", a.sum)
}

func pageRow(r Row, k uint16, a agg) Row {
	return r.Str("page", Pages[k>>8]).Str("device", Devices[k&0xff]).Int("views", a.n).Int("latency_total", a.sum)
}

func countryRow(r Row, c uint8, n int64) Row {
	return r.Str("country", Countries[c]).Int("views", n)
}

type agg struct{ n, sum int64 }

// keyed is a map that remembers the value each key had before the
// current batch.
type keyed[K comparable, V comparable] struct {
	m      map[K]V
	before map[K]prior[V]
}

type prior[V any] struct {
	v  V
	ok bool
}

func newKeyed[K, V comparable]() keyed[K, V] {
	return keyed[K, V]{m: map[K]V{}, before: map[K]prior[V]{}}
}

func (t *keyed[K, V]) touch(k K) {
	if _, seen := t.before[k]; !seen {
		v, ok := t.m[k]
		t.before[k] = prior[V]{v, ok}
	}
}

// delta returns the rows changed since the batch began, and starts a new
// batch.
func (t *keyed[K, V]) delta() Delta {
	var d Delta
	for k, p := range t.before {
		v, ok := t.m[k]
		if ok == p.ok && v == p.v {
			continue
		}
		if p.ok {
			d.Removed++
		}
		if ok {
			d.Added++
		}
	}
	clear(t.before)
	return d
}

// userState is a user's latest change: the visible row unless Delete.
type userState = UserEvent

// Oracle is the expected state of every table.
type Oracle struct {
	g *Gen

	// raw: every delivered view record.
	raw Sum
	// events: the latest version of each view with a user, by id-1.
	events       []View
	eventsBefore map[int64]View
	eventsSum    Sum
	// users: the latest change of each user, by id (Seq 0: none yet).
	users       []userState
	usersBefore map[int32]userState
	// history: every change of each user, by id, sorted by seq.
	history       [][]UserEvent
	historyBefore map[int32][]UserEvent
	// count of views per user in events, for the join.
	perUser []int64

	hour    keyed[int32, agg]
	page    keyed[uint16, agg]
	country keyed[uint8, int64]
	revenue keyed[uint8, revenue] // only in a Money run

	batch Effect
}

// Effect is what one batch did according to the oracle.
type Effect struct {
	ViewRows, UserRows int64 // records delivered
	Tables             map[string]Delta
	// Fanout counts the joined rows that changed because a user changed:
	// for each changed user, its rows added and removed in users times
	// its number of views.
	Fanout int64
}

// NewOracle returns the oracle of an empty pipeline.
func NewOracle(g *Gen) *Oracle {
	n := g.UsersBy(g.Size.Slots-1) + 1
	return &Oracle{
		g:             g,
		events:        make([]View, g.Size.Slots*g.Size.Events),
		eventsBefore:  map[int64]View{},
		users:         make([]userState, n),
		usersBefore:   map[int32]userState{},
		history:       make([][]UserEvent, n),
		historyBefore: map[int32][]UserEvent{},
		perUser:       make([]int64, n),
		hour:          newKeyed[int32, agg](),
		page:          newKeyed[uint16, agg](),
		country:       newKeyed[uint8, int64](),
		revenue:       newKeyed[uint8, revenue](),
	}
}

// Apply applies the records of one batch and returns its effect.
func (o *Oracle) Apply(b Batch) Effect {
	o.batch = Effect{}
	var r Row
	for _, d := range b {
		o.g.Records(d, func(v View) {
			o.batch.ViewRows++
			o.raw.add(viewRow(r[:0], v, o.g.Size.Money), 1)
			o.view(v)
		}, func(u UserEvent) {
			o.batch.UserRows++
			o.user(u)
		})
	}
	return o.finish()
}

func (o *Oracle) view(v View) {
	if v.User == 0 { // dropped by the has_user expectation
		return
	}
	i := v.ID - 1
	old := o.events[i]
	if v.Version <= old.Version {
		return
	}
	if _, seen := o.eventsBefore[v.ID]; !seen {
		o.eventsBefore[v.ID] = old
	}
	if old.Version > 0 {
		o.addView(old, -1)
		o.eventsSum.add(viewRow(nil, old, o.g.Size.Money), -1)
	}
	o.events[i] = v
	o.addView(v, 1)
	o.eventsSum.add(viewRow(nil, v, o.g.Size.Money), 1)
}

// addView adds view v with weight w to the gold tables.
func (o *Oracle) addView(v View, w int64) {
	h := int32(v.TS / 3_600_000)
	o.hour.touch(h)
	a := o.hour.m[h]
	a = agg{a.n + w, a.sum + w*int64(v.Latency)}
	setAgg(o.hour.m, h, a)

	k := uint16(v.Page)<<8 | uint16(v.Device)
	o.page.touch(k)
	a = o.page.m[k]
	setAgg(o.page.m, k, agg{a.n + w, a.sum + w*int64(v.Latency)})

	o.perUser[v.User] += w
	if u := o.users[v.User]; u.Seq > 0 && !u.Delete {
		o.addCountry(u.Country, w)
	}
	if o.g.Size.Money {
		o.revenue.touch(v.Page)
		total := addRevenue(o.revenue.m[v.Page], v, w)
		if total.rows == 0 {
			delete(o.revenue.m, v.Page)
		} else {
			o.revenue.m[v.Page] = total
		}
	}
}

// addRevenue adds a view, weight times, to a page's revenue.
func addRevenue(total revenue, view View, weight int64) revenue {
	total.rows += weight
	if view.Price != 0 {
		total.priced += weight
		total.cents += weight * view.Price
	}
	return total
}

func setAgg[K comparable](m map[K]agg, k K, a agg) {
	if a.n == 0 {
		delete(m, k)
	} else {
		m[k] = a
	}
}

func (o *Oracle) addCountry(c uint8, w int64) {
	o.country.touch(c)
	if n := o.country.m[c] + w; n == 0 {
		delete(o.country.m, c)
	} else {
		o.country.m[c] = n
	}
}

func (o *Oracle) user(u UserEvent) {
	id := u.ID
	h := o.history[id]
	i, found := slices.BinarySearchFunc(h, u.Seq, func(e UserEvent, s int32) int { return int(e.Seq - s) })
	if found { // the same change again
		return
	}
	if _, seen := o.historyBefore[id]; !seen {
		o.historyBefore[id] = slices.Clone(h)
	}
	o.history[id] = slices.Insert(h, i, u)

	old := o.users[id]
	if u.Seq <= old.Seq {
		return
	}
	if _, seen := o.usersBefore[id]; !seen {
		o.usersBefore[id] = old
	}
	if old.Seq > 0 && !old.Delete {
		o.addCountry(old.Country, -o.perUser[id])
	}
	o.users[id] = u
	if !u.Delete {
		o.addCountry(u.Country, o.perUser[id])
	}
}

// finish computes the deltas of the batch.
func (o *Oracle) finish() Effect {
	e := &o.batch
	e.Tables = map[string]Delta{TRaw: {Added: e.ViewRows}}

	var d Delta
	for id, old := range o.eventsBefore {
		cur := o.events[id-1]
		if cur == old {
			continue
		}
		if old.Version > 0 {
			d.Removed++
		}
		d.Added++
	}
	e.Tables[TEvents] = d
	clear(o.eventsBefore)

	d = Delta{}
	for id, old := range o.usersBefore {
		cur := o.users[id]
		var ud Delta
		if old.Seq > 0 && !old.Delete {
			ud.Removed++
		}
		if !cur.Delete {
			ud.Added++
		}
		d.Added += ud.Added
		d.Removed += ud.Removed
		e.Fanout += (ud.Added + ud.Removed) * o.perUser[id]
	}
	e.Tables[TUsers] = d
	clear(o.usersBefore)

	d = Delta{}
	var r Row
	for id, old := range o.historyBefore {
		before := map[string]bool{}
		for _, row := range versions(old, r) {
			before[string(row)] = true
		}
		for _, row := range versions(o.history[id], r) {
			if before[string(row)] {
				delete(before, string(row))
			} else {
				d.Added++
			}
		}
		d.Removed += int64(len(before))
	}
	e.Tables[THistory] = d
	clear(o.historyBefore)

	e.Tables[THour] = o.hour.delta()
	e.Tables[TPage] = o.page.delta()
	e.Tables[TCountry] = o.country.delta()
	if o.g.Size.Money {
		e.Tables[TRevenue] = o.revenue.delta()
	}
	return *e
}

// versions returns the SCD type 2 rows of one user's changes, sorted by
// seq: one row per upsert, valid until the next change of any kind.
func versions(h []UserEvent, r Row) []Row {
	var out []Row
	for i, u := range h {
		if u.Delete {
			continue
		}
		var end int32
		if i+1 < len(h) {
			end = h[i+1].Seq
		}
		out = append(out, historyRow(r[:0:0], u, end))
	}
	return out
}

// Sums returns the size and checksum of every table.
func (o *Oracle) Sums() map[string]Sum {
	out := map[string]Sum{TRaw: o.raw, TEvents: o.eventsSum}
	var r Row
	var s, hs Sum
	for id, u := range o.users {
		if u.Seq > 0 && !u.Delete {
			r = userRow(r[:0], u)
			s.add(r, 1)
		}
		for _, row := range versions(o.history[id], r) {
			hs.add(row, 1)
		}
	}
	out[TUsers], out[THistory] = s, hs
	for name, rows := range o.Gold() {
		var gs Sum
		for row, w := range rows {
			gs.add(Row(row), w)
		}
		out[name] = gs
	}
	return out
}

// Gold returns the rows of each gold table, as kept up to date batch by
// batch.
func (o *Oracle) Gold() map[string]map[string]int64 {
	out := map[string]map[string]int64{THour: {}, TPage: {}, TCountry: {}}
	for h, a := range o.hour.m {
		out[THour][string(hourRow(nil, h, a))]++
	}
	for k, a := range o.page.m {
		out[TPage][string(pageRow(nil, k, a))]++
	}
	for c, n := range o.country.m {
		out[TCountry][string(countryRow(nil, c, n))]++
	}
	if o.g.Size.Money {
		out[TRevenue] = map[string]int64{}
		for page, total := range o.revenue.m {
			out[TRevenue][string(revenueRow(nil, page, total))]++
		}
	}
	return out
}

// GoldFromScratch computes the gold tables again from the events and
// users alone, as a check on the batch-by-batch upkeep of Gold.
func (o *Oracle) GoldFromScratch() map[string]map[string]int64 {
	hour, page, country, money := map[int32]agg{}, map[uint16]agg{}, map[uint8]int64{}, map[uint8]revenue{}
	for _, v := range o.events {
		if v.Version == 0 {
			continue
		}
		money[v.Page] = addRevenue(money[v.Page], v, 1)
		h := int32(v.TS / 3_600_000)
		hour[h] = agg{hour[h].n + 1, hour[h].sum + int64(v.Latency)}
		k := uint16(v.Page)<<8 | uint16(v.Device)
		page[k] = agg{page[k].n + 1, page[k].sum + int64(v.Latency)}
		if u := o.users[v.User]; u.Seq > 0 && !u.Delete {
			country[u.Country]++
		}
	}
	out := map[string]map[string]int64{THour: {}, TPage: {}, TCountry: {}}
	for h, a := range hour {
		out[THour][string(hourRow(nil, h, a))]++
	}
	for k, a := range page {
		out[TPage][string(pageRow(nil, k, a))]++
	}
	for c, n := range country {
		out[TCountry][string(countryRow(nil, c, n))]++
	}
	if o.g.Size.Money {
		out[TRevenue] = map[string]int64{}
		for page, total := range money {
			out[TRevenue][string(revenueRow(nil, page, total))]++
		}
	}
	return out
}
