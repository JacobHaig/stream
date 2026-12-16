package row

import (
	"encoding/json"
	"errors"
	"testing"
)

func cols(s *Schema) string { return s.String() }

func TestSchemaBasics(t *testing.T) {
	s := MustSchema(Column{Name: "id", Kind: KindInt}, Column{ID: 7, Name: "Name", Kind: KindString, Nullable: true})
	if s.Len() != 2 || s.Column(0).ID != 8 || s.Column(1).ID != 7 || s.NextID() != 9 {
		t.Fatalf("ids: %+v next %d", s.Columns(), s.NextID())
	}
	if i, ok := s.Index("Name"); !ok || i != 1 {
		t.Fatal("Index")
	}
	if _, ok := s.Index("name"); ok {
		t.Fatal("Index is case-sensitive")
	}
	if i, ok := s.IndexFold("NAME"); !ok || i != 1 {
		t.Fatal("IndexFold")
	}
	if got := s.String(); got != "id int NOT NULL, Name string" {
		t.Fatalf("String = %q", got)
	}
	for _, bad := range [][]Column{
		{{Name: ""}},
		{{Name: "a"}, {Name: "a"}},
		{{ID: 1, Name: "a"}, {ID: 1, Name: "b"}},
		{{ID: -1, Name: "a"}},
		{{Name: "a", Kind: 99}},
	} {
		if _, err := NewSchema(bad...); err == nil {
			t.Errorf("NewSchema(%+v) accepted", bad)
		}
	}
	var nilSchema *Schema
	if nilSchema.Len() != 0 || nilSchema.NextID() != 1 || nilSchema.Fingerprint() != MustSchema().Fingerprint() {
		t.Fatal("nil schema")
	}
}

func TestSchemaFingerprintAndJSON(t *testing.T) {
	a := MustSchema(Column{Name: "a", Kind: KindInt, Nullable: true}, Column{Name: "b", Kind: KindString, Nullable: true})
	b := MustSchema(Column{Name: "a", Kind: KindInt, Nullable: true}, Column{Name: "b", Kind: KindString, Nullable: true})
	c := MustSchema(Column{Name: "a", Kind: KindFloat, Nullable: true}, Column{Name: "b", Kind: KindString, Nullable: true})
	if a.Fingerprint() != b.Fingerprint() || a.Fingerprint() == c.Fingerprint() || !a.Equal(b) {
		t.Fatal("fingerprints")
	}
	data, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"columns":[{"id":1,"name":"a","type":"int","nullable":true},{"id":2,"name":"b","type":"string","nullable":true}],"next_id":3}`
	if string(data) != want {
		t.Fatalf("json = %s", data)
	}
	var back Schema
	if err := json.Unmarshal(data, &back); err != nil || !back.Equal(a) || back.NextID() != 3 {
		t.Fatalf("unmarshal: %v %v", err, back.String())
	}
	if i, ok := back.Index("b"); !ok || i != 1 {
		t.Fatal("index after unmarshal")
	}
	// next_id survives a dropped column: IDs are never reused.
	var gap Schema
	if err := json.Unmarshal([]byte(`{"columns":[{"id":1,"name":"a","type":"bigint"}],"next_id":5}`), &gap); err != nil || gap.NextID() != 5 {
		t.Fatalf("next_id: %v %d", err, gap.NextID())
	}
	if err := json.Unmarshal([]byte(`{"columns":[{"id":1,"name":"a","type":"wat"}]}`), &gap); err == nil {
		t.Fatal("bad kind accepted")
	}
}

func obs(kv ...any) *Schema {
	var cs []Column
	for i := 0; i < len(kv); i += 2 {
		cs = append(cs, Column{Name: kv[i].(string), Kind: kv[i+1].(Kind), Nullable: true})
	}
	return MustSchema(cs...)
}

func TestEvolve(t *testing.T) {
	base := obs("id", KindInt, "price", KindInt, "tag", KindNull, "name", KindString)
	type tc struct {
		name     string
		observed *Schema
		mode     Evolution
		want     string // schema after, or "" for unchanged
		impacts  []Impact
		err      error
	}
	cases := []tc{
		{"same kinds", obs("id", KindInt, "name", KindString), AddNewColumns, "", nil, nil},
		{"null value fits", obs("id", KindNull), NoEvolution, "", nil, nil},
		{"int into float fits", obs("id", KindInt), AddNewColumns, "", nil, nil},

		{"add", obs("seq", KindInt, "x", KindNull), AddNewColumns, "id int, price int, tag null, name string, seq int, x null", []Impact{ImpactAppend, ImpactAppend}, nil},
		{"add rescue", obs("seq", KindInt), Rescue, "id int, price int, tag null, name string, _rescued_data string", []Impact{ImpactAppend}, nil},
		{"add fail", obs("seq", KindInt), FailOnNewColumns, "", nil, ErrNewColumn},
		{"add none", obs("seq", KindInt), NoEvolution, "", nil, nil},

		{"null widens", obs("tag", KindBool), AddNewColumns, "id int, price int, tag bool, name string", []Impact{ImpactAppend}, nil},
		{"null widens rescue", obs("tag", KindBool), Rescue, "id int, price int, tag bool, name string", []Impact{ImpactAppend}, nil},
		{"null widens fail-on-new", obs("tag", KindBool), FailOnNewColumns, "id int, price int, tag bool, name string", []Impact{ImpactAppend}, nil},
		{"null widen none", obs("tag", KindBool), NoEvolution, "", nil, ErrTypeConflict},

		{"int to float", obs("price", KindFloat), AddNewColumns, "id int, price float, tag null, name string", []Impact{ImpactWiden}, nil},
		{"int to float rescue", obs("price", KindFloat), Rescue, "id int, price float, tag null, name string", []Impact{ImpactWiden}, nil},
		{"int to float fail-on-new", obs("price", KindFloat), FailOnNewColumns, "id int, price float, tag null, name string", []Impact{ImpactWiden}, nil},
		{"int to float none", obs("price", KindFloat), NoEvolution, "", nil, ErrTypeConflict},

		{"conflict", obs("name", KindInt), AddNewColumns, "", nil, ErrTypeConflict},
		{"conflict rescue", obs("name", KindInt), Rescue, "id int, price int, tag null, name string, _rescued_data string", []Impact{ImpactAppend}, nil},
		{"conflict fail-on-new", obs("id", KindString), FailOnNewColumns, "", nil, ErrTypeConflict},
		{"conflict none", obs("id", KindBool), NoEvolution, "", nil, ErrTypeConflict},
		{"float into int is a widen, string into int a conflict", obs("id", KindString), AddNewColumns, "", nil, ErrTypeConflict},

		{"mixed", obs("price", KindFloat, "new", KindString, "tag", KindInt), AddNewColumns,
			"id int, price float, tag int, name string, new string", []Impact{ImpactWiden, ImpactAppend, ImpactAppend}, nil},
		{"rescue once for many", obs("a", KindInt, "b", KindInt, "name", KindBool), Rescue,
			"id int, price int, tag null, name string, _rescued_data string", []Impact{ImpactAppend}, nil},
		{"new column twice in one observation", obs("n", KindNull), AddNewColumns, "id int, price int, tag null, name string, n null", []Impact{ImpactAppend}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, changes, err := base.Evolve(c.observed, c.mode)
			if c.err != nil {
				if !errors.Is(err, c.err) {
					t.Fatalf("err = %v, want %v", err, c.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.want == "" {
				if got != base || len(changes) != 0 {
					t.Fatalf("changed: %s %v", got, changes)
				}
				return
			}
			// Evolved columns are nullable; compare without NOT NULL.
			if s := got.String(); s != c.want {
				t.Fatalf("schema = %q, want %q", s, c.want)
			}
			if len(changes) != len(c.impacts) {
				t.Fatalf("changes = %v", changes)
			}
			for i, ch := range changes {
				if ch.Impact != c.impacts[i] {
					t.Fatalf("change %d = %v, want impact %v", i, ch, c.impacts[i])
				}
			}
			// Positions and IDs of existing columns never change.
			for i := range base.Len() {
				if got.Column(i).ID != base.Column(i).ID || got.Column(i).Name != base.Column(i).Name {
					t.Fatalf("column %d moved", i)
				}
			}
			if got.Len() > base.Len() && got.Column(base.Len()).ID != base.NextID() {
				t.Fatal("new column did not get NextID")
			}
		})
	}
}

func TestEvolveFromNilAndCase(t *testing.T) {
	var s *Schema
	s, changes, err := s.Evolve(obs("A", KindInt), AddNewColumns)
	if err != nil || s.String() != "A int" || len(changes) != 1 {
		t.Fatalf("%v %v %v", s, changes, err)
	}
	// Case-sensitive: "a" is a new column.
	s2, _, _ := s.Evolve(obs("a", KindFloat), AddNewColumns)
	if s2.String() != "A int, a float" {
		t.Fatalf("case-sensitive: %s", s2)
	}
	// Case-insensitive: "a" widens "A".
	s3, ch, err := s.Evolve(obs("a", KindFloat), AddNewColumns, CaseInsensitive())
	if err != nil || s3.String() != "A float" || ch[0].Impact != ImpactWiden {
		t.Fatalf("case-insensitive: %s %v %v", s3, ch, err)
	}
	// An existing non-string _rescued_data is a conflict in Rescue mode.
	bad := obs(RescuedColumn, KindInt)
	if _, _, err := bad.Evolve(obs("x", KindInt), Rescue); !errors.Is(err, ErrTypeConflict) {
		t.Fatalf("rescued column kind: %v", err)
	}
	if m, err := ParseEvolution("FailOnNewColumns"); err != nil || m != FailOnNewColumns || m.String() != "failOnNewColumns" {
		t.Fatal("ParseEvolution")
	}
}

func TestDiff(t *testing.T) {
	old := obs("a", KindInt, "b", KindNull, "c", KindString, "d", KindInt)
	new := obs("a", KindFloat, "b", KindDate, "x", KindString, "d", KindString, "e", KindInt)
	got := Diff(old, new)
	want := []struct {
		op     ChangeOp
		impact Impact
	}{{WidenColumn, ImpactWiden}, {WidenColumn, ImpactAppend}, {RenameColumn, ImpactBreaking}, {RetypeColumn, ImpactBreaking}, {AddColumn, ImpactAppend}}
	if len(got) != len(want) {
		t.Fatalf("Diff = %v", got)
	}
	for i := range want {
		if got[i].Op != want[i].op || got[i].Impact != want[i].impact {
			t.Errorf("change %d = %v", i, got[i])
		}
	}
	drop := Diff(old, obs("a", KindInt))
	if len(drop) != 3 || drop[0].Op != DropColumn || MaxImpact(drop) != ImpactBreaking {
		t.Fatalf("drop = %v", drop)
	}
	if len(Diff(old, old)) != 0 || MaxImpact(nil) != 0 {
		t.Fatal("no-op diff")
	}
}
