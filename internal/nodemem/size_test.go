package nodemem

import "testing"

func TestParseBound(t *testing.T) {
	for value, want := range map[string]int64{"1": 1, "12k": 12 << 10, "64 MB": 64 << 20, "1GiB": 1 << 30, "2t": 2 << 40} {
		if got, err := ParseBound(value); err != nil || got != want {
			t.Errorf("ParseBound(%q) = %d, %v, want %d", value, got, err, want)
		}
	}
	for _, value := range []string{"", "-1", "0", "0MB", "1.5m", "1ib", "2BB", "9999999999999TiB"} {
		if _, err := ParseBound(value); err == nil {
			t.Errorf("accepted %q", value)
		}
	}
}
