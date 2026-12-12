package storage

import "testing"

// A directory may be skipped only when every key it can ever hold sorts at
// or below the boundary. Getting this wrong by one byte loses files, so the
// cases spell out the boundaries around '/' (0x2f), which sorts below every
// letter and digit.
func TestPrunedDir(t *testing.T) {
	cases := []struct {
		dirKey string
		after  string
		want   bool
	}{
		{"a/", "", false},    // no boundary: nothing is skipped
		{"a/", "a", false},   // "a" sorts below "a/", so "a/b" is above it
		{"a/", "a/", false},  // the boundary is the folder's own start
		{"a/", "a/b", false}, // the boundary falls inside: look
		// A boundary inside the folder never covers it, however high:
		// "a/\xff\xff" is a key and sorts above "a/\xff".
		{"a/", "a/\xff", false},
		{"a/", "ab", true}, // 'b' > '/', so "ab" is above all of "a/..."
		{"a/", "b", true},
		{"a/", "a0", true}, // '0' (0x30) > '/' (0x2f): the way to cut "a/" off
		{"b/", "a/z", false},
		{"logs/", "logs", false},
		{"logs/", "logs/2024/x", false},
		{"logs/", "logsX", true},
		{"logs-old/", "logs/2025", true}, // '-' (0x2d) < '/': "logs-old/" is the earlier folder
		{"logs/", "logs-old/9", false},   // and so the other way round
	}
	for _, testCase := range cases {
		if got := prunedDir(testCase.dirKey, testCase.after); got != testCase.want {
			t.Errorf("prunedDir(%q, %q) = %v, want %v", testCase.dirKey, testCase.after, got, testCase.want)
		}
	}
}
