package storage

import (
	"strings"
	"testing"
)

func TestWindowsNameProblem(t *testing.T) {
	ok := []string{
		"a", "file name.txt", "plus+and=equals&amp#frag", "percent%20literal", "日本語", "😀",
		"tilde~under_score-dash.dot", ".hidden", "semi;comma,", "bang!(paren)", "quote'",
		"CONSOLE", "COM10", "LPTX", "NULL.txt", "aux_file", "com", strings.Repeat("s", 255),
		strings.Repeat("日", 255), // 255 UTF-16 code units, 765 bytes
	}
	for _, seg := range ok {
		if p := windowsNameProblem(seg); p != "" {
			t.Errorf("windowsNameProblem(%q) = %q, want none", seg, p)
		}
	}
	bad := map[string]string{
		"a?q":                    "?",
		`a"b`:                    `"`,
		"a<b":                    "<",
		"a>b":                    ">",
		"a:b":                    ":",
		"a|b":                    "|",
		"a*b":                    "*",
		"tab\there":              "control character",
		"trailing.":              "ends with a dot or a space",
		"...":                    "ends with a dot or a space",
		"space ":                 "ends with a dot or a space",
		"CON":                    "device name",
		"con":                    "device name",
		"nul.txt":                "device name",
		"NUL .txt":               "device name",
		"COM1":                   "device name",
		"lpt9.log":               "device name",
		"COM¹":                   "device name",
		"LPT0":                   "device name",
		"CONIN$":                 "device name",
		strings.Repeat("s", 256): "too long",
		strings.Repeat("😀", 128): "too long", // 256 UTF-16 code units
	}
	for seg, want := range bad {
		if p := windowsNameProblem(seg); !strings.Contains(p, want) {
			t.Errorf("windowsNameProblem(%q) = %q, want it to mention %q", seg, p, want)
		}
	}
}
