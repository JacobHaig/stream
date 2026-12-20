package masking

import (
	"strings"
	"testing"
)

type inner struct {
	Text  string
	Bytes []byte
	List  []string
}

type outer struct {
	Name    string
	Inner   *inner
	Items   []inner
	Fixed   [2]string
	ByName  map[string]string
	ByCount map[int]string
	hidden  string
}

// TestStrings checks that every exported string is masked, at any depth,
// that bytes and unexported fields stay, and that the caller's value is
// not changed.
func TestStrings(t *testing.T) {
	mask := func(text string) string { return strings.ReplaceAll(text, "secret", "<masked>") }
	original := outer{Name: "a secret", Inner: &inner{Text: "secret text", Bytes: []byte("secret"), List: []string{"secret"}},
		Items: []inner{{Text: "secret"}}, Fixed: [2]string{"secret", "plain"},
		ByName: map[string]string{"secret key": "secret value"}, ByCount: map[int]string{1: "secret"}, hidden: "secret"}
	masked := Strings(original, mask)
	if masked.Name != "a <masked>" || masked.Inner.Text != "<masked> text" || string(masked.Inner.Bytes) != "secret" ||
		masked.Inner.List[0] != "<masked>" || masked.Items[0].Text != "<masked>" || masked.Fixed[0] != "<masked>" ||
		masked.ByName["<masked> key"] != "<masked> value" || masked.ByCount[1] != "secret" || masked.hidden != "secret" {
		t.Fatalf("masked: %+v %+v", masked, masked.Inner)
	}
	if original.Name != "a secret" || original.Inner.Text != "secret text" || original.Inner.List[0] != "secret" ||
		original.Items[0].Text != "secret" || original.ByName["secret key"] != "secret value" {
		t.Fatalf("the original changed: %+v %+v", original, original.Inner)
	}
	if Strings(original, nil).Name != "a secret" {
		t.Fatal("a nil mask must change nothing")
	}
}
