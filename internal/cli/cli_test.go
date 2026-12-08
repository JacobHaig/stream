package cli

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/plan"
)

func TestParseInterleaved(t *testing.T) {
	for _, tc := range []struct {
		args    []string
		pos     []string
		once    bool
		storage string
	}{
		{[]string{"dir", "--once"}, []string{"dir"}, true, ""},
		{[]string{"--storage", "s3://b/l", "dir"}, []string{"dir"}, false, "s3://b/l"},
		{[]string{"a", "--once", "b", "--storage=x"}, []string{"a", "b"}, true, "x"},
		{[]string{"--", "--once"}, []string{"--once"}, false, ""},
		{[]string{"a", "--", "--once"}, []string{"a", "--once"}, false, ""},
	} {
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		once := fs.Bool("once", false, "")
		storage := fs.String("storage", "", "")
		pos, err := parseInterleaved(fs, tc.args)
		if err != nil || !slices.Equal(pos, tc.pos) || *once != tc.once || *storage != tc.storage {
			t.Errorf("%q: got %q once=%v storage=%q err=%v", tc.args, pos, *once, *storage, err)
		}
	}
}

func TestContinuousFlag(t *testing.T) {
	o := &runOptions{interval: defaultInterval}
	fs := flag.NewFlagSet("t", flag.ContinueOnError)
	fs.Var((*continuousFlag)(o), "continuous", "")
	if err := fs.Parse([]string{"--continuous"}); err != nil || !o.continuousSet || o.interval != defaultInterval {
		t.Fatalf("--continuous: %v %+v", err, o)
	}
	if err := fs.Parse([]string{"--continuous=30s"}); err != nil || o.interval.String() != "30s" {
		t.Fatalf("--continuous=30s: %v %+v", err, o)
	}
	fs.SetOutput(&bytes.Buffer{})
	if err := fs.Parse([]string{"--continuous=-1s"}); err == nil {
		t.Fatal("a negative interval must be an error")
	}
}

func TestHumanize(t *testing.T) {
	for in, want := range map[string]string{
		`append: add column "seq" int at 3`:                                   "column seq added (int)",
		`widen: widen column "n" int -> float`:                                "column n widened from int to float",
		`breaking: rename column "a" to "b" at 0`:                             "column a renamed to b",
		`breaking: drop column "x" at 2`:                                      "column x dropped",
		`append: add column "a" int at 1, append: add column "b" string at 2`: "column a added (int), column b added (string)",
		"definition changed":                                                  "definition changed",
	} {
		if got := humanize(in); got != want {
			t.Errorf("humanize(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestGrid(t *testing.T) {
	var b bytes.Buffer
	g := &grid{header: []string{"name", "n"}, right: []bool{false, true}}
	g.add("a", "1")
	g.add("long name", "100")
	g.add(strings.Repeat("x", 60), "2")
	g.write(&b, &Env{}, "  ")
	pad := func(s string) string { return s + strings.Repeat(" ", 48-len([]rune(s))) }
	want := "  " + pad("name") + "    n\n" +
		"  " + strings.Repeat("-", 48) + "  ---\n" +
		"  " + pad("a") + "    1\n" +
		"  " + pad("long name") + "  100\n" +
		"  " + strings.Repeat("x", 47) + "…    2\n"
	if b.String() != want {
		t.Errorf("got\n%s\nwant\n%s", b.String(), want)
	}
	b.Reset()
	(&grid{header: []string{"h"}}).write(&b, &Env{Color: true}, "")
	if !strings.Contains(b.String(), ansiBold) {
		t.Error("no bold header with color on")
	}
}

func TestMainUsage(t *testing.T) {
	var out, errb bytes.Buffer
	if code := Main(context.Background(), []string{"show"}, &out, &errb); code != 2 {
		t.Errorf("show with no table: exit %d", code)
	}
	if !strings.Contains(errb.String(), "want one table") {
		t.Errorf("stderr: %s", errb.String())
	}
}

// A binding error without a position (from Go code) names where its table
// is defined; one with a position gets a caret instead.
func TestDescribeError(t *testing.T) {
	pr := &project{root: "/p", pipelines: []*sqlPipeline{{
		name: "a", tables: []string{"t"}, at: map[string]string{"t": "a/t.sql:1"},
		files: []string{"/p/a/t.sql"}, src: []string{"CREATE MATERIALIZED VIEW t AS\nSELECT nme FROM s;\n"},
	}}}
	plain, caret := pr.describeError(fmt.Errorf("pipeline a: %w", &plan.BindError{Table: "t", Msg: "column nme does not exist"}))
	if want := "table t: column nme does not exist (table defined at a/t.sql:1)"; plain != want || caret != want {
		t.Errorf("no position: got %q / %q", plain, caret)
	}
	be := &plan.BindError{Table: "t", Msg: "column nme does not exist", Pos: plan.Pos{File: "a/t.sql", Line: 2, Column: 8}}
	plain, caret = pr.describeError(fmt.Errorf("pipeline a: %w", be))
	if want := "a/t.sql:2:8: table t: column nme does not exist"; plain != want {
		t.Errorf("plain = %q", plain)
	}
	if want := plain + "\n 2 | SELECT nme FROM s;\n   |        ^"; caret != want {
		t.Errorf("caret =\n%s\nwant\n%s", caret, want)
	}
}
