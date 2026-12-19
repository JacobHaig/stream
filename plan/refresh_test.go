package plan

import (
	"strings"
	"testing"
)

func TestTablePropertyValues(t *testing.T) {
	for value, want := range map[string]int64{"1": 1, " 5000 ": 5000} {
		if rows, ok, err := ExpectedRows(map[string]string{ExpectedRowsProperty: value}); err != nil || !ok || rows != want {
			t.Errorf("ExpectedRows(%q) = %d, %t, %v", value, rows, ok, err)
		}
	}
	if _, ok, err := ExpectedRows(nil); ok || err != nil {
		t.Errorf("ExpectedRows(nil) = %t, %v", ok, err)
	}
	for value, want := range map[string]bool{"true": true, "FALSE": false, " false ": false} {
		if allowed, err := ResetAllowed(map[string]string{ResetAllowedProperty: value}); err != nil || allowed != want {
			t.Errorf("ResetAllowed(%q) = %t, %v", value, allowed, err)
		}
	}
	for property, value := range map[string]string{ExpectedRowsProperty: "0", ResetAllowedProperty: "no", RefreshPolicyProperty: "sometimes"} {
		err := CheckProperties(&Table{Name: "t", Properties: map[string]string{property: value}})
		if err == nil || !strings.Contains(err.Error(), "table t: "+property) {
			t.Errorf("CheckProperties with %s = %s: %v", property, value, err)
		}
	}
}
