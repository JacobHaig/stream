package tables

import (
	"testing"

	"github.com/uhstray-io/stream/row"
)

func TestUnder(t *testing.T) {
	tests := []struct{ parent, name, want string }{
		{"/tmp/demo", "lake", "/tmp/demo/lake"},
		{"/tmp/demo/", "lake", "/tmp/demo/lake"},
		{"s3://b/p?region=eu-west-1", "lake", "s3://b/p/lake?region=eu-west-1"},
	}
	for _, tt := range tests {
		if got := Under(tt.parent, tt.name); got != tt.want {
			t.Errorf("Under(%q, %q) = %q, want %q", tt.parent, tt.name, got, tt.want)
		}
	}
}

func TestChanges(t *testing.T) {
	schema := row.MustSchema(
		row.Column{ID: 1, Name: "id", Kind: row.KindInt},
		row.Column{ID: 2, Name: "seq", Kind: row.KindInt},
	)
	old := row.Make(row.Int(1))
	kept := row.Make(row.Int(2))
	added := row.Make(row.Int(3), row.Int(7))
	before := Snapshot{Schema: schema, Rows: map[row.Row]int64{old: 1, kept: 1}}
	after := Snapshot{Schema: schema, Rows: map[row.Row]int64{kept: 1, added: 1}}

	gotAdded, gotRemoved := Changes(before, after)
	if len(gotAdded) != 1 || gotAdded[0] != "id=3 seq=7" {
		t.Errorf("added = %q", gotAdded)
	}
	// A row written before seq existed reads seq as NULL.
	if len(gotRemoved) != 1 || gotRemoved[0] != "id=1 seq=NULL" {
		t.Errorf("removed = %q", gotRemoved)
	}
}
