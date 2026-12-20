package format

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/row"
)

// setDecimal stores text, a number written in decimal, at pos as a value of
// the decimal column, rounded half away from zero to the column's scale. It
// reports false when the text is not a number or the number needs more
// digits than the column's precision.
func setDecimal(builder *row.Builder, pos int, column row.Column, text string) bool {
	value, err := row.ParseDecimal(text, column.Precision, column.Scale)
	if err != nil {
		return false
	}
	builder.Set(pos, value)
	return true
}

// ParseHints reads schema hints written as Spark writes them: a list of
// "name TYPE" separated by commas, such as
// "amount DECIMAL(12, 2), id BIGINT". A name with spaces or other
// characters is quoted with backticks. The types are those of SQL:
// BIGINT (and INT, SMALLINT, TINYINT, LONG), DOUBLE, DECIMAL(p, s) (DECIMAL
// alone is DECIMAL(10, 0), as in Spark), STRING, BOOLEAN, BINARY, DATE and
// TIMESTAMP. FLOAT and REAL are refused, as in SQL.
func ParseHints(text string) ([]row.Column, error) {
	var columns []row.Column
	rest := strings.TrimSpace(text)
	for rest != "" {
		var name string
		var err error
		name, rest, err = hintName(rest)
		if err != nil {
			return nil, err
		}
		// The type runs to the next comma outside parentheses.
		depth, end := 0, len(rest)
		for index := range len(rest) {
			if rest[index] == '(' {
				depth++
			} else if rest[index] == ')' {
				depth--
			} else if rest[index] == ',' && depth == 0 {
				end = index
				break
			}
		}
		column, err := hintColumn(name, strings.TrimSpace(rest[:end]))
		if err != nil {
			return nil, err
		}
		columns = append(columns, column)
		rest = strings.TrimSpace(strings.TrimPrefix(rest[end:], ","))
	}
	if _, err := row.NewSchema(columns...); err != nil {
		return nil, fmt.Errorf("schema hints: %w", err)
	}
	return columns, nil
}

// hintName reads the name at the start of a hint, plain or in backticks,
// and returns the text after it.
func hintName(text string) (name, rest string, err error) {
	if quoted, isQuoted := strings.CutPrefix(text, "`"); isQuoted {
		var builder strings.Builder
		for index := 0; index < len(quoted); index++ {
			if quoted[index] != '`' {
				builder.WriteByte(quoted[index])
				continue
			}
			if index+1 < len(quoted) && quoted[index+1] == '`' {
				builder.WriteByte('`') // a doubled backtick is one
				index++
				continue
			}
			return builder.String(), strings.TrimSpace(quoted[index+1:]), nil
		}
		return "", "", fmt.Errorf("schema hints: the name in %q has no closing backtick", text)
	}
	name, rest, _ = strings.Cut(text, " ")
	if name == "" || strings.ContainsAny(name, ",()") {
		return "", "", fmt.Errorf("schema hints: %q is not a column name and a type", text)
	}
	return name, strings.TrimSpace(rest), nil
}

// hintColumn returns the column of a name and a SQL type.
func hintColumn(name, typeName string) (row.Column, error) {
	column := row.Column{Name: name, Nullable: true}
	upper := strings.ToUpper(typeName)
	base, arguments, hasArguments := strings.Cut(upper, "(")
	base = strings.TrimSpace(base)
	switch base {
	case "DECIMAL", "NUMERIC", "DEC":
		column.Kind, column.Precision, column.Scale = row.KindDecimal, 10, 0
		if hasArguments {
			inner, closed := strings.CutSuffix(strings.TrimSpace(arguments), ")")
			precisionText, scaleText, hasScale := strings.Cut(inner, ",")
			precision, precisionErr := strconv.Atoi(strings.TrimSpace(precisionText))
			scale := 0
			var scaleErr error
			if hasScale {
				scale, scaleErr = strconv.Atoi(strings.TrimSpace(scaleText))
			}
			if !closed || precisionErr != nil || scaleErr != nil {
				return row.Column{}, fmt.Errorf("schema hints: column %q: %q is not DECIMAL(p, s)", name, typeName)
			}
			column.Precision, column.Scale = precision, scale
		}
		return column, nil
	case "FLOAT", "REAL":
		return row.Column{}, fmt.Errorf("schema hints: column %q: type %s is not supported; write DOUBLE for an 8-byte float, or DECIMAL(p, s) for exact numbers", name, typeName)
	}
	kind, err := row.ParseKind(typeName)
	if err != nil || hasArguments || kind == row.KindNull {
		return row.Column{}, fmt.Errorf("schema hints: column %q: type %q is not supported; use BIGINT, DOUBLE, DECIMAL(p, s), STRING, BOOLEAN, BINARY, DATE or TIMESTAMP", name, typeName)
	}
	column.Kind = kind
	return column, nil
}
