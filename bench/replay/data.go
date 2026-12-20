package replay

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// Size is the size of a replay run.
type Size struct {
	Name     string
	Slots    int // 15-minute slots of event time
	Events   int // page views per slot
	Users    int // users created in slot 0
	NewUsers int // users created in each later slot
	Changes  int // user updates and deletes in each later slot
	// RestartEvery closes the engine and opens a new one from the
	// checkpoints every this many batches.
	RestartEvery int
	// CheckEvery compares every table in full every this many batches,
	// and after the last one.
	CheckEvery int
	// KeepCheckpoints is the engine's KeepCheckpoints, or 0 for its
	// default. The 1g size keeps fewer, to fit on a smaller disk.
	KeepCheckpoints int
	// Money gives views an exact price, read as a DECIMAL(10, 2), and adds
	// the gold view revenue_per_page with its count, sum and mean. A run
	// without it writes, reads and checks the same bytes as before prices
	// existed, so its golden file holds.
	Money bool
}

// The sizes. Large delivers about 1 GiB of input.
var (
	Small  = Size{Name: "small", Slots: 24, Events: 2_000, Users: 500, NewUsers: 20, Changes: 60, RestartEvery: 5, CheckEvery: 1}
	Medium = Size{Name: "medium", Slots: 96, Events: 5_000, Users: 5_000, NewUsers: 50, Changes: 300, RestartEvery: 10, CheckEvery: 8}
	Large  = Size{Name: "1g", Slots: 192, Events: 42_000, Users: 50_000, NewUsers: 200, Changes: 1_500, RestartEvery: 20, CheckEvery: 24, KeepCheckpoints: 3}
	// SmallMoney is Small with prices: the decimal measure, checked
	// against a golden file of its own.
	SmallMoney = Size{Name: "small-money", Slots: 24, Events: 2_000, Users: 500, NewUsers: 20, Changes: 60, RestartEvery: 5, CheckEvery: 1, Money: true}
)

// Sizes lists the sizes by name.
var Sizes = map[string]Size{Small.Name: Small, Medium.Name: Medium, Large.Name: Large, SmallMoney.Name: SmallMoney}

// Start is the beginning of slot 0, and SlotMS the length of a slot.
var Start = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

const SlotMS = 15 * 60 * 1000

// The value sets. A row stores the index of its value.
var (
	Pages     = []string{"/", "/home", "/search", "/cart", "/checkout", "/pay", "/account", "/help", "/p/shoes", "/p/shirts", "/p/hats", "/p/bags"}
	Devices   = []string{"mobile", "desktop", "tablet", "tv"}
	Countries = []string{"nl", "de", "be", "fr", "us", "gb", "es", "it", "se", "pl", "jp", "br"}
	Tiers     = []string{"free", "pro", "team"}
)

// A view is one page-view record. User 0 is a null user_id, and Price 0 a
// null price.
type View struct {
	ID      int64
	Price   int64  // in cents; only a Money run has prices
	TS      uint32 // milliseconds since Start
	User    int32
	Latency int32
	Version uint8
	Page    uint8
	Device  uint8
}

// A UserEvent is one user change record.
type UserEvent struct {
	ID      int32
	Seq     int32
	Delete  bool
	Country uint8
	Tier    uint8
}

// Name is the user's name in this event: it differs in every event, so
// every update changes the row.
func (u UserEvent) Name() string {
	return "u" + strconv.Itoa(int(u.ID)) + "_s" + strconv.Itoa(int(u.Seq))
}

// Kind is the kind of a delivered file.
type Kind uint8

// The kinds: original page views (version 1), corrections (version 2 of
// some of a slot's views) and user changes.
const (
	Views Kind = iota
	Fixes
	Users
)

func (k Kind) String() string { return [...]string{"views", "fixes", "users"}[k] }

// A Delivery is one file: the records of kind Kind for slot Slot. Copy 0
// is the first delivery; a copy above 0 is the same records again under a
// new name.
type Delivery struct {
	Kind Kind
	Slot int
	Copy int
}

// Name is the file name. Fixes and views share a folder, and fixes sort
// first, so a fix read in the same epoch as its view is read before it.
func (d Delivery) Name() string {
	ext := ".json"
	if d.Kind == Users {
		ext = ".csv"
	}
	return fmt.Sprintf("%s-s%06d-c%d%s", d.Kind, d.Slot, d.Copy, ext)
}

// Folder is the landing folder of d: "views" for page views and their
// corrections, "users" for user changes.
func (delivery Delivery) Folder() string {
	if delivery.Kind == Users {
		return "users"
	}
	return "views"
}

// Key is the object key of d under the landing bucket.
func (delivery Delivery) Key() string { return delivery.Folder() + "/" + delivery.Name() }

// A Batch is the files that arrive before one update. It may be empty.
type Batch []Delivery

// FixEvery is how often a view has a correction: view ids with
// id % FixEvery == 7, unless the view has no user.
const FixEvery = 40

// NullUserEvery: views with id % NullUserEvery == 0 have a null user_id.
const NullUserEvery = 50

// Gen makes the records and the delivery schedule of a run. Every view is
// a pure function of the seed and its id; the user changes are made once,
// in order, from the seed.
type Gen struct {
	Size  Size
	Seed  uint64
	users [][]UserEvent // by slot
}

// NewGen returns the generator of size with seed.
func NewGen(size Size, seed uint64) *Gen {
	g := &Gen{Size: size, Seed: seed}
	g.users = g.makeUsers()
	return g
}

// FirstID is the id of the first view of slot.
func (g *Gen) FirstID(slot int) int64 { return int64(slot)*int64(g.Size.Events) + 1 }

// UsersBy is the number of users created up to and including slot.
func (g *Gen) UsersBy(slot int) int { return g.Size.Users + slot*g.Size.NewUsers }

// HasFix reports whether view id has a correction.
func HasFix(id int64) bool { return id%FixEvery == 7 && id%NullUserEvery != 0 }

// View returns version (1 or 2) of view id.
func (g *Gen) View(id int64, version uint8) View {
	slot := int((id - 1) / int64(g.Size.Events))
	j := int((id - 1) % int64(g.Size.Events))
	r := rand.New(rand.NewPCG(g.Seed, uint64(id)))
	step := max(SlotMS/g.Size.Events, 1)
	v := View{
		ID:      id,
		Version: 1,
		TS:      uint32(slot*SlotMS + min(j*step+r.IntN(step), SlotMS-1)),
		User:    int32(1 + r.IntN(g.UsersBy(slot))),
		Page:    uint8(r.IntN(len(Pages))),
		Device:  uint8(r.IntN(len(Devices))),
		Latency: int32(r.ExpFloat64()*180) + 5,
	}
	if id%NullUserEvery == 0 {
		v.User = 0
	}
	if version == 2 {
		f := rand.New(rand.NewPCG(g.Seed^0x9e3779b97f4a7c15, uint64(id)))
		v.Version = 2
		v.Page = uint8(f.IntN(len(Pages)))
		v.Device = uint8(f.IntN(len(Devices)))
		v.Latency = int32(f.ExpFloat64()*180) + 5
		if f.IntN(3) == 0 {
			v.User = int32(1 + f.IntN(g.UsersBy(slot)))
		}
	}
	if g.Size.Money {
		v.Price = price(g.Seed, id, v.Version)
	}
	return v
}

// PricelessEvery: in a Money run, views with id % PricelessEvery == 0
// have a null price.
const PricelessEvery = 11

// price draws the price of a view, in cents, up to 99,999,999.99. A
// correction has a price of its own. It comes from a random source of its
// own, so every other field is what it is in a run without prices.
func price(seed uint64, viewID int64, version uint8) int64 {
	if viewID%PricelessEvery == 0 {
		return 0
	}
	source := rand.New(rand.NewPCG(seed^0x5bd1e995c6a4a793+uint64(version), uint64(viewID)))
	return 1 + source.Int64N(9_999_999_999)
}

// AppendCents appends an amount in cents as a decimal with two places,
// such as 1234.05.
func AppendCents(buffer []byte, cents int64) []byte {
	if cents < 0 {
		buffer = append(buffer, '-')
		cents = -cents
	}
	buffer = strconv.AppendInt(buffer, cents/100, 10)
	buffer = append(buffer, '.', byte('0'+cents%100/10), byte('0'+cents%10))
	return buffer
}

// Records calls f with every record of d, in file order: views and fixes
// as View, user changes as UserEvent.
func (g *Gen) Records(d Delivery, view func(View), user func(UserEvent)) {
	switch d.Kind {
	case Views, Fixes:
		first := g.FirstID(d.Slot)
		for id := first; id < first+int64(g.Size.Events); id++ {
			if d.Kind == Views {
				view(g.View(id, 1))
			} else if HasFix(id) {
				view(g.View(id, 2))
			}
		}
	case Users:
		for _, u := range g.users[d.Slot] {
			user(u)
		}
	}
}

// makeUsers makes the user changes of every slot. Slot 0 creates the
// first users; each later slot creates more, updates and deletes some (a
// later update brings a deleted user back), and adds stale changes: an
// update or delete with a sequence below the user's latest, which must
// lose to it.
func (g *Gen) makeUsers() [][]UserEvent {
	r := rand.New(rand.NewPCG(g.Seed, 1<<62))
	last := make([]int32, g.UsersBy(g.Size.Slots-1)+1)
	used := map[[2]int32]bool{}
	ev := func(id int32, seq int32, del bool) UserEvent {
		return UserEvent{ID: id, Seq: seq, Delete: del, Country: uint8(r.IntN(len(Countries))), Tier: uint8(r.IntN(len(Tiers)))}
	}
	out := make([][]UserEvent, g.Size.Slots)
	for slot := range g.Size.Slots {
		var evs []UserEvent
		lo, hi := 1, g.UsersBy(slot)
		if slot > 0 {
			lo = g.UsersBy(slot-1) + 1
		}
		for id := lo; id <= hi; id++ {
			last[id] = 10
			evs = append(evs, ev(int32(id), 10, false))
		}
		if slot > 0 {
			for range g.Size.Changes {
				id := int32(1 + r.IntN(g.UsersBy(slot-1)))
				last[id] += 10
				evs = append(evs, ev(id, last[id], r.IntN(8) == 0))
			}
			for range g.Size.Changes / 5 {
				id := int32(1 + r.IntN(g.UsersBy(slot-1)))
				if last[id] < 20 {
					continue
				}
				seq := last[id] - 10 + int32(1+r.IntN(9))
				if used[[2]int32{id, seq}] {
					continue
				}
				used[[2]int32{id, seq}] = true
				evs = append(evs, ev(id, seq, r.IntN(3) == 0))
			}
		}
		r.Shuffle(len(evs), func(i, j int) { evs[i], evs[j] = evs[j], evs[i] })
		out[slot] = evs
	}
	return out
}

// Schedule returns the batches. Slot k's files arrive in batch k, except
// for a fixed pattern of disorder that repeats every 16 slots, so every
// size has every case, plus a few random delays from the seed:
//
//   - k%16 == 1: the views are held up 2 batches; their fixes, due one
//     batch after the slot, arrive before them.
//   - k%16 == 4: the views of slots k and k+1 arrive swapped.
//   - k%16 == 6: the views are sent again 2 batches later.
//   - k%16 == 9: the user changes are held up 3 batches.
//   - k%16 == 11: the fixes and the user changes are sent twice.
//   - k%16 == 13: the views are held up 1 batch.
//   - an empty batch comes before slot k%16 == 8, and at the end.
//
// The fixes of slot k arrive in batch k+1.
func (g *Gen) Schedule() []Batch {
	r := rand.New(rand.NewPCG(g.Seed, 1<<61))
	ticks := map[int][]Delivery{}
	put := func(t int, d Delivery) { ticks[t] = append(ticks[t], d) }
	n := g.Size.Slots
	for k := range n {
		vb, ub := k, k
		switch k % 16 {
		case 1:
			vb = k + 2
		case 4:
			if k+1 < n {
				vb = k + 1
			}
		case 5:
			vb = k - 1
		case 9:
			ub = k + 3
		case 13:
			vb = k + 1
		default:
			if r.IntN(20) == 0 {
				vb = k + 1 + r.IntN(3)
			}
			if r.IntN(20) == 0 {
				ub = k + 1 + r.IntN(4)
			}
		}
		put(vb, Delivery{Views, k, 0})
		put(k+1, Delivery{Fixes, k, 0})
		put(ub, Delivery{Users, k, 0})
		switch k % 16 {
		case 6:
			put(vb+2, Delivery{Views, k, 1})
		case 11:
			put(k+2, Delivery{Fixes, k, 1})
			put(ub+1, Delivery{Users, k, 1})
		}
	}
	end := 0
	for t := range ticks {
		end = max(end, t+1)
	}
	var out []Batch
	for t := range end {
		if t%16 == 8 {
			out = append(out, nil)
		}
		out = append(out, ticks[t])
	}
	return append(out, nil)
}

// AppendView appends v as one JSON line.
func AppendView(b []byte, v View) []byte {
	b = append(b, `{"event_id":`...)
	b = strconv.AppendInt(b, v.ID, 10)
	b = append(b, `,"version":`...)
	b = strconv.AppendInt(b, int64(v.Version), 10)
	b = append(b, `,"user_id":`...)
	if v.User == 0 {
		b = append(b, "null"...)
	} else {
		b = strconv.AppendInt(b, int64(v.User), 10)
	}
	b = append(b, `,"page":"`...)
	b = append(b, Pages[v.Page]...)
	b = append(b, `","device":"`...)
	b = append(b, Devices[v.Device]...)
	b = append(b, `","latency_ms":`...)
	b = strconv.AppendInt(b, int64(v.Latency), 10)
	b = append(b, `,"ts":"`...)
	b = append(b, TSText(v.TS)...)
	b = append(b, '"')
	if v.Price != 0 {
		b = append(b, `,"price":`...)
		b = AppendCents(b, v.Price)
	}
	return append(b, "}\n"...)
}

// TSText is the text of a timestamp, as written in ts.
func TSText(ms uint32) string {
	return Start.Add(time.Duration(ms) * time.Millisecond).Format("2006-01-02T15:04:05.000Z")
}

// AppendUser appends u as one CSV line.
func AppendUser(b []byte, u UserEvent) []byte {
	b = strconv.AppendInt(b, int64(u.ID), 10)
	b = append(b, ',')
	b = append(b, u.Name()...)
	b = append(b, ',')
	b = append(b, Countries[u.Country]...)
	b = append(b, ',')
	b = append(b, Tiers[u.Tier]...)
	b = append(b, ',')
	if u.Delete {
		b = append(b, "delete"...)
	} else {
		b = append(b, "upsert"...)
	}
	b = append(b, ',')
	b = strconv.AppendInt(b, int64(u.Seq), 10)
	return append(b, '\n')
}

// WriteTo encodes the file of d into buf, which it reuses and grows, and
// writes it to b under d.Key(). It returns the buffer, to pass to the
// next call, and the file's size.
func (gen *Gen) WriteTo(ctx context.Context, bucket storage.Bucket, delivery Delivery, buf []byte) ([]byte, int64, error) {
	buf, _ = gen.Encode(buf, delivery)
	if err := bucket.Put(ctx, delivery.Key(), bytes.NewReader(buf)); err != nil {
		return buf, 0, fmt.Errorf("write %s: %w", delivery.Key(), err)
	}
	return buf, int64(len(buf)), nil
}

// Encode writes the file of d into buf, which it reuses and grows, and
// returns it with the number of records. One buffer serves a whole run:
// the largest file of the 1g size is about 6 MiB, so the generator costs
// the collector one allocation, not one per file.
func (gen *Gen) Encode(buf []byte, delivery Delivery) ([]byte, int) {
	buf, rows := buf[:0], 0
	if delivery.Kind == Users {
		buf = append(buf, "id,name,country,tier,op,seq\n"...)
	}
	gen.Records(delivery,
		func(view View) { buf = AppendView(buf, view); rows++ },
		func(userEvent UserEvent) { buf = AppendUser(buf, userEvent); rows++ })
	return buf, rows
}
