package plan

import (
	"strings"
	"unicode/utf8"
)

// likeMatcher is a compiled LIKE pattern: % is any run of characters, _ is
// one character, and \ escapes the next character.
type likeMatcher struct {
	parts []likePart
	fold  bool
}

type likePart struct {
	lit     string // literal text
	any     bool   // % before lit
	singles int    // number of _ before lit (after any %)
}

func compileLike(pattern string, fold bool) *likeMatcher {
	if fold {
		pattern = strings.ToLower(pattern)
	}
	m := &likeMatcher{fold: fold}
	var cur likePart
	var lit strings.Builder
	flush := func() {
		cur.lit = lit.String()
		m.parts = append(m.parts, cur)
		cur = likePart{}
		lit.Reset()
	}
	for i := 0; i < len(pattern); {
		r, size := utf8.DecodeRuneInString(pattern[i:])
		switch {
		case r == '\\' && i+size < len(pattern):
			r2, s2 := utf8.DecodeRuneInString(pattern[i+size:])
			lit.WriteRune(r2)
			i += size + s2
			continue
		case r == '%' || r == '_':
			if lit.Len() > 0 {
				flush()
			}
			if r == '%' {
				cur.any = true
			} else {
				cur.singles++
			}
		default:
			lit.WriteRune(r)
		}
		i += size
	}
	flush()
	return m
}

// match reports whether s matches the pattern.
func (m *likeMatcher) match(s string) bool {
	if m.fold {
		s = strings.ToLower(s)
	}
	return matchParts(m.parts, s)
}

func matchParts(parts []likePart, s string) bool {
	if len(parts) == 0 {
		return s == ""
	}
	p := parts[0]
	for range p.singles {
		_, size := utf8.DecodeRuneInString(s)
		if size == 0 {
			return false
		}
		s = s[size:]
	}
	last := len(parts) == 1
	if !p.any {
		if !strings.HasPrefix(s, p.lit) {
			return false
		}
		rest := s[len(p.lit):]
		if last {
			return rest == ""
		}
		return matchParts(parts[1:], rest)
	}
	if last {
		return strings.HasSuffix(s, p.lit)
	}
	for i := 0; i <= len(s); {
		j := strings.Index(s[i:], p.lit)
		if j < 0 {
			return false
		}
		if matchParts(parts[1:], s[i+j+len(p.lit):]) {
			return true
		}
		_, size := utf8.DecodeRuneInString(s[i+j:])
		if size == 0 {
			return false
		}
		i += j + size
	}
	return false
}
