package nodemem

import "testing"

func TestWithinTakesTheSmaller(t *testing.T) {
	plain := t.Context()
	shared := WithShare(plain, 100)
	if Shared(plain) || !Shared(shared) {
		t.Errorf("Shared says %v without a share and %v with one", Shared(plain), Shared(shared))
	}
	for _, test := range []struct{ bound, want Bound }{
		{Of(50), Of(50)},
		{Of(100), Of(100)},
		{Of(500), Bound{Bytes: 100, From: OriginShare}},
	} {
		if got := test.bound.Within(shared); got != test.want {
			t.Errorf("%v within a share of 100 is %v, want %v", test.bound, got, test.want)
		}
		if got := test.bound.Within(plain); got != test.bound {
			t.Errorf("%v without a share is %v", test.bound, got)
		}
	}
	if got := Of(500).Within(shared).String(); got != "100 B (from the engine's memory limit)" {
		t.Errorf("the share reads %q", got)
	}
}
