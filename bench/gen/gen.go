// Package gen makes deterministic test data for the end-to-end benchmarks:
// page-view events as JSON Lines and user change events (CDC) as CSV.
//
// Every value comes from a seeded random source, so the same configuration
// always gives the same bytes. Page view i is a pure function of the seed
// and i, so a test can recompute any row without keeping the files.
package gen

import (
	"bufio"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// Pages, Countries, Devices and Tiers are the value sets of the generated
// columns.
var (
	Pages = []string{
		"/", "/home", "/search", "/cart", "/checkout", "/pay", "/account", "/help",
		"/p/shoes", "/p/shirts", "/p/hats", "/p/bags", "/p/socks", "/p/coats",
		"/blog", "/blog/sale", "/blog/new", "/about", "/careers", "/login",
	}
	Countries = []string{"nl", "de", "be", "fr", "us", "gb", "es", "it", "se", "pl", "jp", "br"}
	Devices   = []string{"mobile", "mobile", "mobile", "desktop", "desktop", "tablet", "bot"}
	Tiers     = []string{"free", "free", "free", "pro", "team"}
	referrers = []string{"https://search.example/", "https://social.example/", "https://news.example/a", "https://mail.example/"}
	cities    = []string{"Amsterdam", "Berlin", "Brussels", "Paris", "Austin", "London", "Madrid", "Rome", "Oslo", "Tokyo"}
)

// PageViews configures page-view data.
type PageViews struct {
	Seed  uint64
	Users int // distinct user ids, 1..Users
	// NullUserEvery makes every n-th row have a null user_id (0: never).
	NullUserEvery int
	// Start is the timestamp of row 0; each row is 7 ms later.
	Start time.Time
}

// DefaultPageViews is the configuration the benchmarks use.
func DefaultPageViews(users int) PageViews {
	return PageViews{Seed: 42, Users: users, NullUserEvery: 200, Start: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
}

// PageView is one generated event. UserID 0 means null.
type PageView struct {
	UserID    int64
	Session   string
	Page      string
	Referrer  string // "" means null
	Country   string
	Device    string
	TS        time.Time
	LatencyMS int64
	Lat, Lon  float64
	City      string
	Campaign  string // only written when the file asks for it
}

// Day is the date part of the timestamp, as written in ts.
func (v PageView) Day() string { return v.TS.Format("2006-01-02") }

// At returns page view i.
func (c PageViews) At(i int) PageView {
	r := rand.New(rand.NewPCG(c.Seed, uint64(i)))
	v := PageView{
		UserID:    1 + r.Int64N(int64(max(c.Users, 1))),
		Session:   strconv.FormatUint(r.Uint64()>>20, 36),
		Page:      Pages[r.IntN(len(Pages))],
		Country:   Countries[r.IntN(len(Countries))],
		Device:    Devices[r.IntN(len(Devices))],
		TS:        c.Start.Add(time.Duration(i) * 7 * time.Millisecond),
		LatencyMS: int64(r.ExpFloat64()*180) + 5,
		Lat:       float64(r.IntN(18000000)-9000000) / 100000,
		Lon:       float64(r.IntN(36000000)-18000000) / 100000,
		City:      cities[r.IntN(len(cities))],
		Campaign:  "c" + strconv.Itoa(r.IntN(50)),
	}
	if r.IntN(3) > 0 {
		v.Referrer = referrers[r.IntN(len(referrers))]
	}
	if c.NullUserEvery > 0 && i%c.NullUserEvery == c.NullUserEvery-1 {
		v.UserID = 0
	}
	return v
}

// AppendJSON appends v as one JSON line. With campaign set, the line has
// an extra "campaign" field (a schema change).
func (v PageView) AppendJSON(b []byte, campaign bool) []byte {
	b = append(b, `{"user_id":`...)
	if v.UserID == 0 {
		b = append(b, "null"...)
	} else {
		b = strconv.AppendInt(b, v.UserID, 10)
	}
	b = append(b, `,"session":"`...)
	b = append(b, v.Session...)
	b = append(b, `","page":"`...)
	b = append(b, v.Page...)
	b = append(b, `","referrer":`...)
	if v.Referrer == "" {
		b = append(b, "null"...)
	} else {
		b = strconv.AppendQuote(b, v.Referrer)
	}
	b = append(b, `,"country":"`...)
	b = append(b, v.Country...)
	b = append(b, `","device":"`...)
	b = append(b, v.Device...)
	b = append(b, `","ts":"`...)
	b = v.TS.AppendFormat(b, "2006-01-02T15:04:05.000Z")
	b = append(b, `","latency_ms":`...)
	b = strconv.AppendInt(b, v.LatencyMS, 10)
	b = append(b, `,"geo":{"lat":`...)
	b = strconv.AppendFloat(b, v.Lat, 'f', -1, 64)
	b = append(b, `,"lon":`...)
	b = strconv.AppendFloat(b, v.Lon, 'f', -1, 64)
	b = append(b, `,"city":"`...)
	b = append(b, v.City...)
	b = append(b, `"}`...)
	if campaign {
		b = append(b, `,"campaign":"`...)
		b = append(b, v.Campaign...)
		b = append(b, '"')
	}
	return append(b, "}\n"...)
}

// WriteJSON writes page views [from, to) as JSON Lines.
func (c PageViews) WriteJSON(w io.Writer, from, to int, campaign bool) error {
	bw := bufio.NewWriterSize(w, 256<<10)
	var line []byte
	for i := from; i < to; i++ {
		line = c.At(i).AppendJSON(line[:0], campaign)
		if _, err := bw.Write(line); err != nil {
			return err
		}
	}
	return bw.Flush()
}

// WriteFile writes page views [from, to) to path, atomically (a temporary
// file is renamed into place, so a reader never sees a partial file).
func (c PageViews) WriteFile(path string, from, to int, campaign bool) error {
	return writeAtomic(path, func(w io.Writer) error { return c.WriteJSON(w, from, to, campaign) })
}

// WriteFiles writes rows [from, from+files*perFile) as files files of
// perFile rows each, named views-NNNNNN.json by their first row.
func (c PageViews) WriteFiles(dir string, from, files, perFile int, campaign bool) error {
	for f := range files {
		start := from + f*perFile
		if err := c.WriteFile(filepath.Join(dir, ViewFileName(start)), start, start+perFile, campaign); err != nil {
			return err
		}
	}
	return nil
}

// ViewFileName is the name of the page-view file that starts at row start.
// Names sort in row order.
func ViewFileName(start int) string { return fmt.Sprintf("views-%010d.json", start) }

// Users configures user change events.
type Users struct {
	Seed  uint64
	Users int // ids 1..Users
	// Updates is the number of update events, spread over random users.
	Updates int
	// DeleteEvery deletes every n-th user (0: none).
	DeleteEvery int
	// Files is the number of CSV files the events are spread over.
	Files int
}

// DefaultUsers is the configuration the benchmarks use.
func DefaultUsers(users int) Users {
	return Users{Seed: 7, Users: users, Updates: users / 2, DeleteEvery: 50, Files: max(1, min(10, users/1000))}
}

// UserEvent is one change event.
type UserEvent struct {
	ID      int64
	Name    string
	Country string
	Tier    string
	Op      string // "upsert" or "delete"
	Seq     int64
}

// User is a user's final state.
type User struct {
	Name, Country, Tier string
}

// Events returns the change events, one slice per file. Every user is
// inserted; some are updated and some deleted. Events are shuffled within
// and across files, so a file often holds an event older (by seq) than one
// in an earlier file; the latest seq per user must win regardless.
func (c Users) Events() [][]UserEvent {
	r := rand.New(rand.NewPCG(c.Seed, 1))
	var all []UserEvent
	seq := make([]int64, c.Users+1)
	next := func(id int64) int64 { seq[id] += 1 + r.Int64N(3); return seq[id] }
	ev := func(id int64, op string) UserEvent {
		return UserEvent{ID: id, Name: "user" + strconv.FormatInt(id, 10) + "_" + strconv.Itoa(r.IntN(100)),
			Country: Countries[r.IntN(len(Countries))], Tier: Tiers[r.IntN(len(Tiers))], Op: op, Seq: next(id)}
	}
	for id := int64(1); id <= int64(c.Users); id++ {
		all = append(all, ev(id, "upsert"))
	}
	for range c.Updates {
		all = append(all, ev(1+r.Int64N(int64(c.Users)), "upsert"))
	}
	if c.DeleteEvery > 0 {
		for id := int64(c.DeleteEvery); id <= int64(c.Users); id += int64(c.DeleteEvery) {
			all = append(all, ev(id, "delete"))
		}
	}
	// Mostly time order, with local disorder: swap each event with one up
	// to 5000 positions later.
	for i := range all {
		j := i + r.IntN(min(5000, len(all)-i))
		all[i], all[j] = all[j], all[i]
	}
	files := max(c.Files, 1)
	out := make([][]UserEvent, files)
	per := (len(all) + files - 1) / files
	for f := range files {
		lo, hi := min(f*per, len(all)), min((f+1)*per, len(all))
		out[f] = all[lo:hi]
	}
	return out
}

// Final returns the state the events lead to: for each id, its event with
// the largest seq, unless that event is a delete.
func Final(files [][]UserEvent) map[int64]User {
	last := map[int64]UserEvent{}
	for _, f := range files {
		for _, e := range f {
			if p, ok := last[e.ID]; !ok || e.Seq > p.Seq {
				last[e.ID] = e
			}
		}
	}
	out := make(map[int64]User, len(last))
	for id, e := range last {
		if e.Op != "delete" {
			out[id] = User{Name: e.Name, Country: e.Country, Tier: e.Tier}
		}
	}
	return out
}

// WriteCSV writes events as CSV with a header line.
func WriteCSV(w io.Writer, events []UserEvent) error {
	bw := bufio.NewWriterSize(w, 256<<10)
	bw.WriteString("id,name,country,tier,op,seq\n")
	var b []byte
	for _, e := range events {
		b = strconv.AppendInt(b[:0], e.ID, 10)
		b = append(b, ',')
		b = append(b, e.Name...)
		b = append(b, ',')
		b = append(b, e.Country...)
		b = append(b, ',')
		b = append(b, e.Tier...)
		b = append(b, ',')
		b = append(b, e.Op...)
		b = append(b, ',')
		b = strconv.AppendInt(b, e.Seq, 10)
		b = append(b, '\n')
		if _, err := bw.Write(b); err != nil {
			return err
		}
	}
	return bw.Flush()
}

// WriteFiles writes the event files to dir as users-NNNN.csv and returns
// the events.
func (c Users) WriteFiles(dir string) ([][]UserEvent, error) {
	files := c.Events()
	for i, evs := range files {
		path := filepath.Join(dir, fmt.Sprintf("users-%04d.csv", i))
		if err := writeAtomic(path, func(w io.Writer) error { return WriteCSV(w, evs) }); err != nil {
			return nil, err
		}
	}
	return files, nil
}

func writeAtomic(path string, write func(io.Writer) error) error {
	// Stage next to the folder, not in it, so that a source listing the
	// folder never sees a partial file.
	dir := filepath.Dir(path)
	staging := filepath.Join(filepath.Dir(dir), ".staging-"+filepath.Base(dir))
	for _, d := range []string{dir, staging} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return err
		}
	}
	tmp, err := os.CreateTemp(staging, "tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err := write(tmp); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
