package keylayout

import (
	"bytes"
	"compress/flate"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/row"
)

// keyShape is one kind of key the measurements use.
type keyShape struct {
	name   string
	marker Marker // without a layout
	make   func(number int) row.Value
}

var keyShapes = []keyShape{
	{"int", Marker{Columns: []int{0}, Kinds: []row.Kind{row.KindInt}}, func(number int) row.Value { return row.Int(int64(number)) }},
	{"uuid", Marker{Columns: []int{0}, Kinds: []row.Kind{row.KindString}}, func(number int) row.Value {
		return row.String(fmt.Sprintf("%08x-5c1b-4d2e-9f3a-%012x", number*2654435761%(1<<32), number))
	}},
	{"uuid and int", Marker{Columns: []int{0, 4}, Kinds: []row.Kind{row.KindString, row.KindInt}}, func(number int) row.Value {
		return row.String(fmt.Sprintf("%08x-5c1b-4d2e-9f3a-%012x", number*2654435761%(1<<32), number))
	}},
}

func (shape keyShape) with(layout Layout) Marker {
	marker := shape.marker
	marker.Layout = layout
	return marker
}

func (shape keyShape) layouts() []Layout {
	if len(shape.marker.Columns) == 1 {
		return []Layout{Stored, Payload, Derived}
	}
	return []Layout{Stored, Derived}
}

// entries returns the state of an AUTO CDC table of users.
func (shape keyShape) entries(count int) []Entry {
	entries := make([]Entry, count)
	for number := range entries {
		stored := row.Make(shape.make(number), row.String(fmt.Sprintf("user%d_%d", number, number%100)),
			row.String([]string{"US", "DE", "FR"}[number%3]), row.String([]string{"free", "pro"}[number%2]), row.Int(int64(number%7)))
		entries[number] = Entry{Key: row.Key(stored, shape.marker.Columns), Sequence: int64(number * 3), Row: stored}
	}
	return entries
}

// TestLayoutsRoundTrip: every layout gives back the entries it was given,
// keys too, over random rows with NULL keys and every kind.
func TestLayoutsRoundTrip(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	kinds := []row.Kind{row.KindBool, row.KindInt, row.KindFloat, row.KindString, row.KindBytes, row.KindTimestamp, row.KindDate}
	valueOf := func(kind row.Kind) row.Value {
		number := int64(random.Uint64()) >> random.IntN(64)
		switch {
		case random.IntN(8) == 0:
			return row.Null()
		case kind == row.KindBool:
			return row.Bool(number&1 == 0)
		case kind == row.KindInt:
			return row.Int(number)
		case kind == row.KindFloat:
			return row.Float(float64(number) / 8)
		case kind == row.KindBytes:
			return row.Bytes([]byte(fmt.Sprint(number))[:random.IntN(2)])
		case kind == row.KindTimestamp:
			return row.TimestampMicros(number)
		case kind == row.KindDate:
			return row.Date(number % 40_000)
		}
		return row.String(fmt.Sprint(number)[:random.IntN(2)])
	}
	for range 400 {
		columns := make([]row.Kind, 1+random.IntN(5))
		for index := range columns {
			columns[index] = kinds[random.IntN(len(kinds))]
		}
		marker := Marker{Columns: random.Perm(len(columns))[:1+random.IntN(len(columns))]}
		for _, column := range marker.Columns {
			marker.Kinds = append(marker.Kinds, columns[column])
		}
		entries := make([]Entry, random.IntN(20))
		for place := range entries {
			values := make([]row.Value, len(columns))
			for index, kind := range columns {
				values[index] = valueOf(kind)
			}
			stored := row.Make(values...)
			entries[place] = Entry{Key: row.Key(stored, marker.Columns), Sequence: random.Int64() >> random.IntN(64), Deleted: random.IntN(2) == 0, Row: stored}
		}
		for _, layout := range []Layout{Stored, Payload, Derived} {
			if marker.Layout = layout; layout == Payload && len(marker.Columns) > 1 {
				continue
			}
			state, err := Append(nil, marker, entries)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Read(string(state), marker)
			if err != nil {
				t.Fatalf("%v: %v", layout, err)
			}
			if !slices.Equal(got, entries) {
				t.Fatalf("%v %v: read %v, wrote %v", layout, marker, got, entries)
			}
			for end := range state {
				if _, err := Read(string(state[:end]), marker); err == nil {
					t.Fatalf("%v: a state cut at byte %d of %d reads without an error", layout, end, len(state))
				}
			}
		}
	}
}

// TestMarkerRefusesAnotherKey: a state whose keys mean something else is
// refused. Without the marker the last two would be read without a word:
// the bytes of the number 97 and of the text "a" are the same.
func TestMarkerRefusesAnotherKey(t *testing.T) {
	number, text := row.Make(row.Int('a')), row.Make(row.String("a"))
	one, _ := KeyPayload(number, 0)
	other, _ := KeyPayload(text, 0)
	if number == text || one != other {
		t.Fatalf("payloads %q and %q", one, other)
	}
	marker := keyShapes[0].with(Payload)
	state, err := Append(nil, marker, []Entry{{Key: number, Row: number}})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []Marker{
		keyShapes[0].with(Stored), keyShapes[0].with(Derived), keyShapes[1].with(Payload),
		{Layout: Payload, Columns: []int{1}, Kinds: []row.Kind{row.KindInt}},
	} {
		if _, err := Read(string(state), want); !errors.Is(err, ErrMarker) {
			t.Errorf("read as %+v: %v, want ErrMarker", want, err)
		}
	}
}

func FuzzRead(f *testing.F) {
	for _, shape := range keyShapes {
		for _, layout := range shape.layouts() {
			state, err := Append(nil, shape.with(layout), shape.entries(3))
			if err != nil {
				f.Fatal(err)
			}
			f.Add(string(state))
		}
	}
	f.Fuzz(func(_ *testing.T, state string) {
		for _, shape := range keyShapes {
			for _, layout := range shape.layouts() {
				_, _ = Read(state, shape.with(layout)) // it must not panic
			}
		}
	})
}

// TestLayoutSizes logs what each layout takes on disk, as it is and after
// compress/flate at its fastest level, and what share of it is keys.
func TestLayoutSizes(t *testing.T) {
	const users = 20_000
	for _, shape := range keyShapes {
		entries, stored := shape.entries(users), 0
		for _, layout := range shape.layouts() {
			state, err := Append(nil, shape.with(layout), entries)
			if err != nil {
				t.Fatal(err)
			}
			var packed bytes.Buffer
			writer, err := flate.NewWriter(&packed, flate.BestSpeed)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := writer.Write(state); err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			if layout == Stored {
				stored = len(state)
			}
			t.Logf("%s, %v: %.1f bytes a key, %.0f%% of stored, %.1f after flate", shape.name, layout,
				float64(len(state))/users, 100*float64(len(state))/float64(stored), float64(packed.Len())/users)
			if len(state) > stored {
				t.Errorf("%s: %v takes more than storing the keys", shape.name, layout)
			}
		}
	}
}

// BenchmarkLayouts writes and reads the state of 20,000 users.
func BenchmarkLayouts(b *testing.B) {
	const users = 20_000
	for _, shape := range keyShapes {
		entries := shape.entries(users)
		for _, layout := range shape.layouts() {
			marker := shape.with(layout)
			state, err := Append(nil, marker, entries)
			if err != nil {
				b.Fatal(err)
			}
			b.Run(fmt.Sprintf("%s/%v/write", shape.name, layout), func(b *testing.B) {
				buffer := make([]byte, 0, len(state))
				for b.Loop() {
					if _, err := Append(buffer, marker, entries); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(len(state))/users, "bytes/key")
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*users), "ns/key")
			})
			b.Run(fmt.Sprintf("%s/%v/read", shape.name, layout), func(b *testing.B) {
				b.ReportAllocs()
				text := string(state)
				for b.Loop() {
					if _, err := Read(text, marker); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*users), "ns/key")
			})
		}
	}
}

// TestPayloadKeyHoldsItsFirstRow measures a key that is a part of a row
// against a key of its own, in a table whose rows are replaced once: what
// AUTO CDC does. Set KEYLAYOUT_KEYS to one of the names to measure the
// resident set of a process with only that table in it.
func TestPayloadKeyHoldsItsFirstRow(t *testing.T) {
	const users = 50_000
	versions := func(number, version int) row.Row {
		return row.Make(row.String(fmt.Sprintf("user-%010d", number)), row.String(fmt.Sprintf("name %d of %d", version, number)),
			row.String("a note of some length, as rows have"), row.Int(int64(version)))
	}
	measure := func(keyOf func(row.Row) string) float64 {
		heap := func() uint64 {
			runtime.GC()
			runtime.GC()
			var stats runtime.MemStats
			runtime.ReadMemStats(&stats)
			return stats.HeapAlloc
		}
		before := heap()
		table := make(map[string]*row.Row, users)
		for version := range 2 {
			for number := range users {
				stored := versions(number, version)
				key := keyOf(stored)
				if held := table[key]; held != nil {
					*held = stored
					continue
				}
				table[key] = &stored
			}
		}
		held := float64(heap()-before) / users
		runtime.KeepAlive(table)
		return held
	}
	ways := []struct {
		name  string
		keyOf func(row.Row) string
	}{
		{"own", func(stored row.Row) string { return row.Key(stored, []int{0}).Encoding() }},
		{"part", func(stored row.Row) string { payload, _ := KeyPayload(stored, 0); return payload }},
	}
	held := map[string]float64{}
	for _, way := range ways {
		if only := os.Getenv("KEYLAYOUT_KEYS"); only == "" || only == way.name {
			held[way.name] = measure(way.keyOf)
			t.Logf("%s: %.1f bytes a key", way.name, held[way.name])
		}
	}
	if len(held) == 2 && held["part"] <= held["own"] {
		t.Errorf("a key that is a part of its row holds %.1f bytes, one of its own %.1f: the reason to copy keys is gone", held["part"], held["own"])
	}
}
