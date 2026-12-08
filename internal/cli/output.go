package cli

import (
	"encoding/json"
	"io"
	"strings"
	"unicode/utf8"
)

// ANSI styles, used only when Env.Color is set.
const (
	ansiBold   = "\x1b[1m"
	ansiDim    = "\x1b[2m"
	ansiRed    = "\x1b[31m"
	ansiGreen  = "\x1b[32m"
	ansiYellow = "\x1b[33m"
	ansiCyan   = "\x1b[36m"
	ansiReset  = "\x1b[0m"
)

// style wraps s in an ANSI style when color is on.
func (e *Env) style(code, s string) string {
	if !e.Color || s == "" {
		return s
	}
	return code + s + ansiReset
}

// grid is a table of text with aligned columns.
type grid struct {
	header []string
	right  []bool // right-align column i (numbers)
	// full prints the last column whole instead of cutting it at maxCell.
	full bool
	rows [][]string
}

func (g *grid) add(cells ...string) { g.rows = append(g.rows, cells) }

// maxCell is the widest a cell is printed; longer text is cut with "…".
const maxCell = 48

// write prints the grid with indent before every line. Columns are
// separated by two spaces; the header is bold (with color) and underlined
// with dashes.
func (g *grid) write(w io.Writer, env *Env, indent string) {
	n := len(g.header)
	for _, r := range g.rows {
		n = max(n, len(r))
	}
	width := make([]int, n)
	cell := func(cells []string, i int) string {
		if i >= len(cells) {
			return ""
		}
		if g.full && i == n-1 {
			return cells[i]
		}
		return clip(cells[i])
	}
	measure := func(cells []string) {
		for i := range cells {
			width[i] = max(width[i], utf8.RuneCountInString(cell(cells, i)))
		}
	}
	measure(g.header)
	for _, r := range g.rows {
		measure(r)
	}
	line := func(cells []string, style string) {
		var b strings.Builder
		b.WriteString(indent)
		for i := range n {
			c := cell(cells, i)
			pad := strings.Repeat(" ", width[i]-utf8.RuneCountInString(c))
			if style != "" {
				c = env.style(style, c)
			}
			right := i < len(g.right) && g.right[i]
			switch {
			case right:
				b.WriteString(pad + c)
			case i < n-1:
				b.WriteString(c + pad)
			default:
				b.WriteString(c)
			}
			if i < n-1 {
				b.WriteString("  ")
			}
		}
		io.WriteString(w, strings.TrimRight(b.String(), " ")+"\n")
	}
	if len(g.header) > 0 {
		line(g.header, ansiBold)
		dashes := make([]string, n)
		for i := range dashes {
			dashes[i] = strings.Repeat("-", width[i])
		}
		line(dashes, ansiDim)
	}
	for _, r := range g.rows {
		line(r, "")
	}
}

// clip shortens a cell to maxCell characters and makes it one line.
func clip(s string) string {
	if strings.ContainsAny(s, "\n\r\t") {
		s = strings.NewReplacer("\n", `\n`, "\r", `\r`, "\t", `\t`).Replace(s)
	}
	if utf8.RuneCountInString(s) <= maxCell {
		return s
	}
	r := []rune(s)
	return string(r[:maxCell-1]) + "…"
}

// writeJSON prints v as indented JSON.
func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

// plural returns "1 row" or "3 rows".
func plural(n int64, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return itoa(n) + " " + many
}
