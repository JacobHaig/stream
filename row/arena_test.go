package row

import (
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
)

// TestArenaRowsEqualPlainRows builds random keys, projections and copies in
// one arena and checks, after all of them are built, that each is the row
// the plain functions give: a block that is filled further must not change
// the rows already in it.
func TestArenaRowsEqualPlainRows(t *testing.T) {
	random := rand.New(rand.NewPCG(31, 32))
	var arena Arena
	var builder Builder
	var built, want []Row
	for range 20_000 {
		source := Make(randValues(random, 8)...)
		if random.IntN(200) == 0 {
			source = Make(String(strings.Repeat("long ", random.IntN(6_000))), Int(int64(random.IntN(9))))
		}
		positions := make([]int, random.IntN(5))
		for index := range positions {
			positions[index] = random.IntN(10)
		}
		built = append(built, arena.Key(source, positions), arena.Copy(source), source.Clone())
		want = append(want, Key(source, positions), source, source)
		for _, position := range positions {
			builder.Append(source.Get(position))
		}
		built, want = append(built, arena.Build(&builder)), append(want, Key(source, positions))
	}
	seen := map[Row]bool{}
	for index := range built {
		if built[index] != want[index] {
			t.Fatalf("row %d: built %v, want %v", index, built[index], want[index])
		}
		if checked, err := FromEncoding(built[index].Encoding()); err != nil || checked != want[index] {
			t.Fatalf("row %d: the encoding of %v is not canonical: %v", index, want[index], err)
		}
		seen[built[index]] = true
	}
	for index := range want {
		if !seen[want[index]] {
			t.Fatalf("row %d: a map keyed by arena rows does not find %v", index, want[index])
		}
	}
}

// TestArenaKeysDoNotAllocate: a key costs its bytes and no allocation.
func TestArenaKeysDoNotAllocate(t *testing.T) {
	const keys = 10_000
	source := Make(Int(1_000_000), String("a name"), Float(2.5))
	positions := []int{0, 2}
	perKey := testing.AllocsPerRun(3, func() {
		var arena Arena
		for range keys {
			arena.Key(source, positions)
		}
	}) / keys
	perCopiedKey := testing.AllocsPerRun(3, func() {
		var first Arena
		first.Key(source, positions)
		second := first
		for range keys / 2 {
			first.Key(source, positions)
			second.Key(source, positions)
		}
	}) / keys
	t.Logf("%.4f allocations a key, %.4f through two copies", perKey, perCopiedKey)
	if perKey > 0.01 || perCopiedKey > 0.01 {
		t.Errorf("a key costs %.4f allocations, and %.4f through two copies, ceiling 0.01", perKey, perCopiedKey)
	}
}

// arenaRow is a row that says which builder made it and when.
func arenaRow(owner, number int) Row {
	return Make(Int(int64(owner)), Int(int64(number)), String(strings.Repeat("x", number%23)))
}

// TestArenaCopiesKeepRowsImmutable copies an arena by value with room left
// in its block and builds rows through both copies. A row never changes, so
// none of them may land on the bytes of another. The last case puts an old
// copy back where the arena was, which a check of the arena's own address
// would not see.
func TestArenaCopiesKeepRowsImmutable(t *testing.T) {
	for _, built := range []int{0, 1, 9, 500} {
		var made, want []Row
		build := func(arena *Arena, owner, number int) {
			source := arenaRow(owner, number)
			switch number % 3 {
			case 0:
				made = append(made, arena.Copy(source))
			case 1:
				made = append(made, arena.Key(Concat(Make(Bool(true)), 1, source), []int{1, 2, 3}))
			default:
				var builder Builder
				for _, value := range source.All() {
					builder.Append(value)
				}
				made = append(made, arena.Build(&builder))
			}
			want = append(want, source)
		}
		var first Arena
		for number := range built {
			build(&first, 0, number)
		}
		second := first
		for number := range 700 {
			build(&first, 1, number)
			build(&second, 2, number)
		}
		old := first
		for number := range 5 {
			build(&first, 3, number)
		}
		first = old
		for number := range 700 {
			build(&first, 4, number)
		}
		changed := 0
		for index := range want {
			if made[index] != want[index] {
				changed++
			}
		}
		if changed > 0 {
			t.Errorf("copied after %d rows: %d of %d rows changed after they were built", built, changed, len(want))
		}
	}
}

// TestArenaCopiesBuildConcurrently: each copy may be used by a goroutine of
// its own, and rows built before the copy may be read all the while.
func TestArenaCopiesBuildConcurrently(t *testing.T) {
	const copies, rows = 8, 3_000
	var first Arena
	before := first.Copy(arenaRow(99, 7))
	built := make([][]Row, copies)
	var group sync.WaitGroup
	for owner := range copies {
		mine := first
		group.Go(func() {
			for number := range rows {
				built[owner] = append(built[owner], mine.Copy(arenaRow(owner, number)))
				if before != arenaRow(99, 7) {
					t.Error("a row built before the copies changed")
					return
				}
			}
		})
	}
	group.Wait()
	for owner := range built {
		for number, got := range built[owner] {
			if got != arenaRow(owner, number) {
				t.Fatalf("copy %d, row %d: %v, want %v", owner, number, got, arenaRow(owner, number))
			}
		}
	}
}

func BenchmarkArenaKey(b *testing.B) {
	var arena Arena
	source, positions := benchRow(), []int{0, 2}
	b.ReportAllocs()
	for b.Loop() {
		arena.Key(source, positions)
	}
}
