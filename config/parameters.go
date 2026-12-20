package config

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/token"
	"github.com/uhstray-io/stream/row"
)

// ParameterType is the type of a parameter. A value is checked against
// its type, and goes into the SQL as one literal of that type, so a value
// can never change the shape of a query (ADR-0027).
type ParameterType string

// The parameter types.
const (
	// TypeString is a string literal: O'Brien becomes 'O''Brien'. A
	// parameter that declares no type is a string.
	TypeString ParameterType = "string"
	// TypeInt is a whole number that fits in 64 bits.
	TypeInt ParameterType = "int"
	// TypeDecimal is an exact number, such as 10.50: DECIMAL with the
	// precision and scale of the value as written.
	TypeDecimal ParameterType = "decimal"
	// TypeDouble is a floating-point number, such as 0.25 or 1e-3.
	TypeDouble ParameterType = "double"
	// TypeDate is a date written as 2026-12-31.
	TypeDate ParameterType = "date"
	// TypeTimestamp is a timestamp in RFC 3339 form, with a space or a T
	// between the date and the time, and with or without a zone (no zone
	// means UTC).
	TypeTimestamp ParameterType = "timestamp"
	// TypeBool is true or false.
	TypeBool ParameterType = "bool"
	// TypeIdentifier is the name of a table or a column, such as orders or
	// sales.orders. It is the one type that goes into the SQL as text,
	// and only after it passes the identifier grammar.
	TypeIdentifier ParameterType = "identifier"
)

// ParameterTypes lists every parameter type, as stream.yaml spells them.
var ParameterTypes = []string{string(TypeString), string(TypeInt), string(TypeDecimal), string(TypeDouble),
	string(TypeDate), string(TypeTimestamp), string(TypeBool), string(TypeIdentifier)}

// ParseParameterType returns the type that text names.
func ParseParameterType(text string) (ParameterType, error) {
	kind := ParameterType(strings.ToLower(strings.TrimSpace(text)))
	if !slices.Contains(ParameterTypes, string(kind)) {
		return "", fmt.Errorf("unknown parameter type %q (types: %s)", text, strings.Join(ParameterTypes, ", "))
	}
	return kind, nil
}

// maxDecimalDigits is the most digits a decimal parameter may have, as
// DECIMAL holds.
const maxDecimalDigits = row.MaxDecimalPrecision

// Check checks that value is a value of the type, and returns it in its
// canonical form: a decimal without a leading +, a bool in lower case. A
// string value may be a secret reference ({{secret:name}}); no other type
// may be one.
func (kind ParameterType) Check(value string) (string, error) {
	if err := CheckParameterValue(value); err != nil {
		return "", err
	}
	if _, isSecret := SecretReference(value); isSecret {
		if kind != TypeString && kind != "" {
			return "", fmt.Errorf("a secret reference can only be the value of a string parameter, not of a %s", kind)
		}
		return value, nil
	}
	text := strings.TrimSpace(value)
	switch kind {
	case TypeString, "":
		return value, nil
	case TypeInt:
		number, err := strconv.ParseInt(strings.TrimPrefix(text, "+"), 10, 64)
		if err != nil {
			return "", fmt.Errorf("%q is not an int: want a whole number such as 42 or -7 that fits in 64 bits", value)
		}
		return strconv.FormatInt(number, 10), nil
	case TypeDecimal:
		return checkDecimal(value, text)
	case TypeDouble:
		number, err := strconv.ParseFloat(strings.TrimPrefix(text, "+"), 64)
		if err != nil || math.IsInf(number, 0) || math.IsNaN(number) || !numeric(text) {
			return "", fmt.Errorf("%q is not a double: want a finite number such as 0.25 or 1e-3", value)
		}
		return strconv.FormatFloat(number, 'g', -1, 64), nil
	case TypeDate:
		if _, err := row.ParseDate(text); err != nil {
			return "", fmt.Errorf("%q is not a date: want YYYY-MM-DD, such as 2026-12-31", value)
		}
		return text, nil
	case TypeTimestamp:
		if _, err := row.ParseTimestamp(text); err != nil {
			return "", fmt.Errorf("%q is not a timestamp: want RFC 3339, such as 2026-12-31T23:59:00Z or 2026-12-31 23:59:00", value)
		}
		return text, nil
	case TypeBool:
		switch strings.ToLower(text) {
		case "true":
			return "true", nil
		case "false":
			return "false", nil
		}
		return "", fmt.Errorf("%q is not a bool: want true or false", value)
	case TypeIdentifier:
		if err := checkIdentifier(text); err != nil {
			return "", err
		}
		return text, nil
	}
	return "", fmt.Errorf("unknown parameter type %q (types: %s)", kind, strings.Join(ParameterTypes, ", "))
}

// numeric reports whether text holds only the characters of a number
// written in decimal: strconv also reads hex, underscores, Inf and NaN.
func numeric(text string) bool {
	for _, char := range text {
		if !strings.ContainsRune("0123456789+-.eE", char) {
			return false
		}
	}
	return text != ""
}

// checkDecimal checks an exact number: digits with at most one point, and
// at most maxDecimalDigits digits in all.
func checkDecimal(value, text string) (string, error) {
	invalid := fmt.Errorf("%q is not a decimal: want a number such as 10.50 or -3, with no exponent", value)
	sign := ""
	switch {
	case strings.HasPrefix(text, "-"):
		sign, text = "-", text[1:]
	case strings.HasPrefix(text, "+"):
		text = text[1:]
	}
	whole, fraction, _ := strings.Cut(text, ".")
	if whole == "" && fraction == "" {
		return "", invalid
	}
	for _, char := range whole + fraction {
		if char < '0' || char > '9' {
			return "", invalid
		}
	}
	whole = strings.TrimLeft(whole, "0")
	if len(whole)+len(fraction) > maxDecimalDigits {
		return "", fmt.Errorf("%q is not a decimal: it has more than %d digits", value, maxDecimalDigits)
	}
	if whole == "" {
		whole = "0"
	}
	out := sign + whole
	if fraction != "" {
		out += "." + fraction
	}
	return out, nil
}

// checkIdentifier checks a table or column name: one or more names joined
// with dots, each a letter or _ followed by letters, digits and _, and none
// a reserved word of the SQL.
func checkIdentifier(text string) error {
	if text == "" {
		return errors.New("an identifier parameter cannot be empty")
	}
	for part := range strings.SplitSeq(text, ".") {
		if part == "" {
			return fmt.Errorf("%q is not an identifier: a dot must sit between two names", text)
		}
		for index, char := range part {
			letter := char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char == '_'
			if !letter && (index == 0 || char < '0' || char > '9') {
				return fmt.Errorf("%q is not an identifier: each name starts with a letter or _ and holds only letters, digits and _", text)
			}
		}
		if token.IsReserved(part) {
			return fmt.Errorf("%q is not an identifier: %s is a reserved word of the SQL", text, strings.ToUpper(part))
		}
	}
	return nil
}

// secretPrefix starts a secret reference inside {{ }}.
const secretPrefix = "secret:"

// SecretReference reports whether text is a whole secret reference,
// {{secret:name}} (spaces inside the braces allowed), and returns the
// secret's name.
func SecretReference(text string) (name string, ok bool) {
	inner, found := strings.CutPrefix(strings.TrimSpace(text), "{{")
	if !found {
		return "", false
	}
	inner, found = strings.CutSuffix(inner, "}}")
	if !found {
		return "", false
	}
	return SecretName(strings.TrimSpace(inner))
}

// SecretName reports whether the text inside {{ }} names a secret
// (secret:name), and returns the name.
func SecretName(inner string) (name string, ok bool) {
	name, found := strings.CutPrefix(inner, secretPrefix)
	if !found {
		return "", false
	}
	return strings.TrimSpace(name), true
}

// CheckSecretName checks the name of a secret: a letter or _ followed by
// letters, digits and _, so that it maps to an environment variable.
func CheckSecretName(name string) error {
	if name == "" {
		return errors.New("a secret reference needs a name: {{secret:name}}")
	}
	for index, char := range name {
		letter := char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char == '_'
		if !letter && (index == 0 || char < '0' || char > '9') {
			return fmt.Errorf("secret name %q must start with a letter or _ and hold only letters, digits and _", name)
		}
	}
	return nil
}

// CheckParameterValues checks each value against its declared type (a
// value with no declared type is a string). It names the parameter that
// fails.
func CheckParameterValues(values map[string]string, types map[string]ParameterType) error {
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(values)) {
		if _, err := types[name].Check(values[name]); err != nil {
			errs = append(errs, fmt.Errorf("parameters.%s: %w", name, err))
		}
	}
	return errors.Join(errs...)
}
