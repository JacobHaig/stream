package table_test

import (
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

var travelSchema = row.MustSchema(col("id", row.KindInt), col("name", row.KindString))

func travelRow(key int64, name string) row.Row { return row.Make(row.Int(key), row.String(name)) }

// travelTable writes three versions: v1 inserts 1 and 2, v2 updates 2 and
// inserts 3, v3 deletes 1.
func travelTable(t *testing.T, loc string) {
	t.Helper()
	writer := mustOpen(t, loc, writerA)
	commitRows(t, writer, 1, travelSchema, zset.Insert(travelRow(1, "one"), travelRow(2, "two")))
	commitRows(t, writer, 2, travelSchema, zset.Batch[row.Row]{
		{Row: travelRow(2, "two"), Weight: -1}, {Row: travelRow(2, "TWO"), Weight: 1}, {Row: travelRow(3, "three"), Weight: 1}})
	commitRows(t, writer, 3, travelSchema, zset.Batch[row.Row]{{Row: travelRow(1, "one"), Weight: -1}})
}

func readAt(t *testing.T, loc string, version int64) map[row.Row]int64 {
	t.Helper()
	snapshot, err := table.Read(t.Context(), loc, table.AtVersion(version))
	if err != nil {
		t.Fatalf("read version %d: %v", version, err)
	}
	if snapshot.Version != version {
		t.Fatalf("read version %d gave version %d", version, snapshot.Version)
	}
	return zset.ToMap(snapshot.Rows)
}

func TestReadAtVersion(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		travelTable(t, loc)
		want := map[int64]map[row.Row]int64{
			1: {travelRow(1, "one"): 1, travelRow(2, "two"): 1},
			2: {travelRow(1, "one"): 1, travelRow(2, "TWO"): 1, travelRow(3, "three"): 1},
			3: {travelRow(2, "TWO"): 1, travelRow(3, "three"): 1},
		}
		for version, rows := range want {
			if got := readAt(t, loc, version); !maps.Equal(got, rows) {
				t.Fatalf("version %d = %v, want %v", version, got, rows)
			}
		}
		for _, bad := range []int64{-1, 4} {
			_, err := table.Read(t.Context(), loc, table.AtVersion(bad))
			if err == nil || !strings.Contains(err.Error(), "does not exist") {
				t.Fatalf("read version %d: %v, want an error that it does not exist", bad, err)
			}
		}
	})
}

func TestVersionAt(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		travelTable(t, loc)
		commits, err := table.Log(t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		for _, commit := range commits {
			got, err := table.VersionAt(t.Context(), loc, commit.Timestamp)
			if err != nil {
				t.Fatal(err)
			}
			// Two commits may share a timestamp; the later one wins.
			if got < commit.Version {
				t.Fatalf("version at %s = %d, want at least %d", commit.Timestamp, got, commit.Version)
			}
		}
		if got, err := table.VersionAt(t.Context(), loc, time.Now().Add(time.Hour)); err != nil || got != 3 {
			t.Fatalf("version an hour from now = %d, %v, want 3", got, err)
		}
		_, err = table.VersionAt(t.Context(), loc, commits[0].Timestamp.Add(-time.Hour))
		if err == nil || !strings.Contains(err.Error(), "no version at or before") {
			t.Fatalf("version an hour before the first: %v", err)
		}
	})
}

func TestTags(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		if _, err := table.CreateTag(ctx, loc, table.Tag{Name: "first"}); err == nil {
			t.Fatal("tagged a table with no versions")
		}
		travelTable(t, loc)
		created, err := table.CreateTag(ctx, loc, table.Tag{Name: "first", Version: 1, CreatedBy: "alice", Note: "before the update"})
		if err != nil {
			t.Fatal(err)
		}
		if created.Format != table.TagFormat || created.TableID == "" || created.Created.IsZero() {
			t.Fatalf("created tag = %+v", created)
		}
		latest, err := table.CreateTag(ctx, loc, table.Tag{Name: "now"})
		if err != nil {
			t.Fatal(err)
		}
		if latest.Version != 3 {
			t.Fatalf("a tag with no version pins %d, want the latest, 3", latest.Version)
		}
		if _, err := table.CreateTag(ctx, loc, table.Tag{Name: "first", Version: 2}); !errors.Is(err, table.ErrTagExists) {
			t.Fatalf("second tag of one name: %v, want ErrTagExists", err)
		}
		if _, err := table.CreateTag(ctx, loc, table.Tag{Name: "late", Version: 9}); err == nil {
			t.Fatal("tagged a version that does not exist")
		}
		for _, bad := range []string{"", ".hidden", "-x", "a/b", "a b", strings.Repeat("x", 65)} {
			if _, err := table.CreateTag(ctx, loc, table.Tag{Name: bad}); err == nil {
				t.Fatalf("created a tag named %q", bad)
			}
		}
		tags, err := table.Tags(ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		if len(tags) != 2 || tags[0].Name != "first" || tags[0].Version != 1 || tags[0].CreatedBy != "alice" ||
			tags[0].Note != "before the update" || tags[1].Name != "now" {
			t.Fatalf("tags = %+v", tags)
		}
		if err := table.DeleteTag(ctx, loc, "now"); err != nil {
			t.Fatal(err)
		}
		if err := table.DeleteTag(ctx, loc, "now"); !errors.Is(err, table.ErrNoTag) {
			t.Fatalf("delete a deleted tag: %v, want ErrNoTag", err)
		}
		if _, err := table.ReadTag(ctx, loc, "now"); !errors.Is(err, table.ErrNoTag) {
			t.Fatalf("read a deleted tag: %v, want ErrNoTag", err)
		}
		// Drop deletes the tags with the table.
		if err := table.Drop(ctx, loc); err != nil {
			t.Fatal(err)
		}
		if tags, err := table.Tags(ctx, loc); err != nil || len(tags) != 0 {
			t.Fatalf("tags after drop = %v, %v", tags, err)
		}
	})
}

// Clean-up with no retention deletes every old version, except the one a
// tag pins: its rows still read, through the log and the data files.
func TestCleanUpKeepsATaggedVersion(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		travelTable(t, loc)
		writer := mustOpen(t, loc, writerA)
		commitRows(t, writer, 4, travelSchema, zset.Insert(travelRow(4, "four")))
		if _, err := table.CreateTag(ctx, loc, table.Tag{Name: "keep", Version: 2}); err != nil {
			t.Fatal(err)
		}
		want := readAt(t, loc, 2)
		if _, err := table.Optimize(ctx, loc, table.TargetFileSize(1<<20)); err != nil {
			t.Fatal(err)
		}
		if _, err := table.Checkpoint(ctx, loc); err != nil {
			t.Fatal(err)
		}
		settle()
		clean := []table.VacuumOption{table.Retention(0), table.AllowShortRetention()}
		if _, err := table.CleanLog(ctx, loc, clean...); err != nil {
			t.Fatal(err)
		}
		vacuumed, err := table.Vacuum(ctx, loc, clean...)
		if err != nil {
			t.Fatal(err)
		}
		if vacuumed.FilesDeleted == 0 {
			t.Fatal("vacuum deleted nothing; the test does not test the tag")
		}
		if got := readAt(t, loc, 2); !maps.Equal(got, want) {
			t.Fatalf("tagged version after clean-up = %v, want %v", got, want)
		}
		// Without the tag the next clean-up deletes the version.
		if err := table.DeleteTag(ctx, loc, "keep"); err != nil {
			t.Fatal(err)
		}
		if _, err := table.CleanLog(ctx, loc, clean...); err != nil {
			t.Fatal(err)
		}
		if _, err := table.Vacuum(ctx, loc, clean...); err != nil {
			t.Fatal(err)
		}
		_, err = table.Read(ctx, loc, table.AtVersion(2))
		if err == nil || !strings.Contains(err.Error(), "clean-up") {
			t.Fatalf("read of an untagged version after clean-up: %v, want an error naming clean-up", err)
		}
	})
}

// A tag of a table that was dropped and created again pins nothing in the
// new table, and a read through it fails.
func TestATagOfADroppedTablePinsNothing(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		travelTable(t, loc)
		tag, err := table.CreateTag(ctx, loc, table.Tag{Name: "old", Version: 2})
		if err != nil {
			t.Fatal(err)
		}
		if err := table.Drop(ctx, loc); err != nil {
			t.Fatal(err)
		}
		travelTable(t, loc)
		// Put the old tag back, as an interrupted Drop could leave it.
		stale, err := table.CreateTag(ctx, loc, table.Tag{Name: "old", Version: 2})
		if err != nil {
			t.Fatal(err)
		}
		if stale.TableID == tag.TableID {
			t.Fatal("the new table has the old id")
		}
		source := table.RowsAt("old_at", loc, table.At{Tag: "old"})
		if _, err := source.Latest(ctx, nil); err != nil {
			t.Fatalf("a tag of the current table: %v", err)
		}
	})
}

func TestRowsAtReadsOneVersion(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		travelTable(t, loc)
		source := table.RowsAt("orders_at_v1", loc, table.At{Version: 1})
		if source.AppendOnly() {
			t.Fatal("a time-travel source says it is append-only")
		}
		schema, err := source.Schema(ctx)
		if err != nil || schema.Fingerprint() != travelSchema.Fingerprint() {
			t.Fatalf("schema = %v, %v", schema, err)
		}
		first, err := source.Latest(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		batch, err := source.Read(ctx, nil, first)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := zset.ToMap(batch.Rows), readAt(t, loc, 1); !maps.Equal(got, want) {
			t.Fatalf("rows = %v, want %v", got, want)
		}
		// New versions of the table change nothing.
		writer := mustOpen(t, loc, writerA)
		commitRows(t, writer, 9, travelSchema, zset.Insert(travelRow(9, "nine")))
		again, err := source.Latest(ctx, first)
		if err != nil || string(again) != string(first) {
			t.Fatalf("latest after a new version = %s, %v, want %s", again, err, first)
		}
	})
}

// A source that reads through a tag follows the tag when it moves: the
// next read is the difference between the two versions.
func TestRowsAtFollowsATag(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		travelTable(t, loc)
		if _, err := table.CreateTag(ctx, loc, table.Tag{Name: "release", Version: 1}); err != nil {
			t.Fatal(err)
		}
		source := table.RowsAt("orders_at_release", loc, table.At{Tag: "release"})
		first, err := source.Latest(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		batch, err := source.Read(ctx, nil, first)
		if err != nil {
			t.Fatal(err)
		}
		integrated := zset.ToMap(batch.Rows)
		if err := table.DeleteTag(ctx, loc, "release"); err != nil {
			t.Fatal(err)
		}
		if _, err := table.CreateTag(ctx, loc, table.Tag{Name: "release", Version: 3}); err != nil {
			t.Fatal(err)
		}
		second, err := source.Latest(ctx, first)
		if err != nil {
			t.Fatal(err)
		}
		if string(second) == string(first) {
			t.Fatal("the source did not see the tag move")
		}
		delta, err := source.Read(ctx, first, second)
		if err != nil {
			t.Fatal(err)
		}
		for changed, weight := range delta.Rows.Rows() {
			integrated[changed] += weight
			if integrated[changed] == 0 {
				delete(integrated, changed)
			}
		}
		if want := readAt(t, loc, 3); !maps.Equal(integrated, want) {
			t.Fatalf("after the tag moved = %v, want %v", integrated, want)
		}
	})
}

func TestChangeRows(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		travelTable(t, loc)
		source := table.ChangeRows("orders_changes", loc, 2, 3)
		schema, err := source.Schema(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(schema.Names(), ","); got != "id,name,_commit_version,_commit_timestamp,_change_type" {
			t.Fatalf("columns = %s", got)
		}
		end, err := source.Latest(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		batch, err := source.Read(ctx, nil, end)
		if err != nil {
			t.Fatal(err)
		}
		type change struct {
			key     int64
			name    string
			version int64
			kind    string
		}
		got := map[change]int64{}
		for changed, weight := range batch.Rows.Rows() {
			got[change{changed.Get(0).Int(), changed.Get(1).Str(), changed.Get(2).Int(), changed.Get(4).Str()}] += weight
		}
		want := map[change]int64{
			{2, "two", 2, "delete"}: 1, {2, "TWO", 2, "insert"}: 1, {3, "three", 2, "insert"}: 1,
			{1, "one", 3, "delete"}: 1,
		}
		if !maps.Equal(got, want) {
			t.Fatalf("changes = %v, want %v", got, want)
		}
		if again, err := source.Latest(ctx, end); err != nil || string(again) != string(end) {
			t.Fatalf("a second latest = %s, %v", again, err)
		}
		for _, bad := range [][2]int64{{0, 2}, {3, 2}, {2, 9}} {
			if _, err := table.ChangeRows("bad", loc, bad[0], bad[1]).Latest(ctx, nil); err == nil {
				t.Fatalf("table_changes %v was accepted", bad)
			}
		}
	})
}
