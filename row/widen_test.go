package row

import "testing"

func TestWidenInts(t *testing.T) {
	schema := MustSchema(Column{Name: "id", Kind: KindInt}, Column{Name: "amount", Kind: KindFloat, Nullable: true}, Column{Name: "note", Kind: KindString, Nullable: true})
	floats := schema.FloatColumns()
	if len(floats) != 1 || floats[0] != 1 {
		t.Fatalf("FloatColumns = %v, want [1]", floats)
	}
	var builder Builder
	for _, test := range []struct {
		given, want Row
		changed     bool
	}{
		{Make(Int(1), Int(5), String("x")), Make(Int(1), Float(5), String("x")), true},
		{Make(Int(1), Int(5)), Make(Int(1), Float(5)), true},
		{Make(Int(1), Float(5), String("x")), Make(Int(1), Float(5), String("x")), false},
		{Make(Int(1), Null(), String("x")), Make(Int(1), Null(), String("x")), false},
		{Make(Int(1)), Make(Int(1)), false},
		{Make(), Make(), false},
	} {
		got, changed := WidenInts(&builder, test.given, floats)
		if got != test.want || changed != test.changed {
			t.Errorf("WidenInts(%v) = %v, %v, want %v, %v", test.given, got, changed, test.want, test.changed)
		}
	}
	if got := (*Schema)(nil).FloatColumns(); got != nil {
		t.Errorf("FloatColumns of no schema = %v", got)
	}
}
