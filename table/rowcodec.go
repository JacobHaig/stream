package table

import (
	"encoding/base64"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"math"
	"strconv"
	"unicode/utf8"

	"github.com/uhstray-io/stream/row"
)

// Dynamic tables store each change as one line {"w":<weight>,"r":[...]}:
// the row's values by position, up to its last non-NULL value (row.Row.Len),
// so a row written under an older schema reads back as the same row under a
// newer one. Each value is encoded so that its Kind survives the round trip:
//
//	Null        null
//	Bool        true / false
//	Int         a JSON integer: 42
//	Float       a JSON number that always has a '.' or an exponent: 42.0, 1e+21;
//	            NaN and the infinities as {"f":"NaN"}, {"f":"Infinity"}, {"f":"-Infinity"}
//	String      a JSON string; a string that is not valid UTF-8 as {"s":"<base64>"}
//	Bytes       {"b":"<base64>"}
//	Timestamp   {"t":<microseconds since the Unix epoch>}
//	Date        {"d":<days since the Unix epoch>}
//
// Decoding returns exactly the row that was encoded (== holds).

// appendRowLine appends one change line, with its newline.
func appendRowLine(dst []byte, weight int64, r row.Row) []byte {
	dst = append(dst, `{"w":`...)
	dst = strconv.AppendInt(dst, weight, 10)
	dst = append(dst, `,"r":[`...)
	for i := range r.Len() {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendValue(dst, r.Get(i))
	}
	return append(dst, "]}\n"...)
}

// appendValue appends the kind-preserving JSON form of v.
func appendValue(dst []byte, v row.Value) []byte {
	switch v.Kind() {
	case row.KindNull:
		return append(dst, "null"...)
	case row.KindBool:
		return strconv.AppendBool(dst, v.Bool())
	case row.KindInt:
		return strconv.AppendInt(dst, v.Int(), 10)
	case row.KindFloat:
		f := v.Float()
		switch {
		case math.IsNaN(f):
			return append(dst, `{"f":"NaN"}`...)
		case math.IsInf(f, 1):
			return append(dst, `{"f":"Infinity"}`...)
		case math.IsInf(f, -1):
			return append(dst, `{"f":"-Infinity"}`...)
		}
		start := len(dst)
		dst = strconv.AppendFloat(dst, f, 'g', -1, 64)
		for _, c := range dst[start:] {
			if c == '.' || c == 'e' {
				return dst
			}
		}
		return append(dst, ".0"...)
	case row.KindString:
		s := v.Str()
		if !utf8.ValidString(s) {
			return appendTagged(dst, "s", base64.StdEncoding.EncodeToString([]byte(s)))
		}
		out, _ := jsontext.AppendQuote(dst, s)
		return out
	case row.KindBytes:
		return appendTagged(dst, "b", base64.StdEncoding.EncodeToString(v.Bytes()))
	case row.KindTimestamp:
		dst = append(dst, `{"t":`...)
		return append(strconv.AppendInt(dst, v.Micros(), 10), '}')
	case row.KindDate:
		dst = append(dst, `{"d":`...)
		return append(strconv.AppendInt(dst, v.Days(), 10), '}')
	}
	panic(fmt.Sprintf("table: cannot encode value of kind %v", v.Kind()))
}

func appendTagged(dst []byte, tag, text string) []byte {
	dst = append(dst, `{"`...)
	dst = append(dst, tag...)
	dst = append(dst, `":"`...)
	dst = append(dst, text...) // base64: no characters to escape
	return append(dst, `"}`...)
}

// rowLine is one decoded change line of a dynamic table.
type rowLine struct {
	W int64             `json:"w"`
	R []json.RawMessage `json:"r"`
}

// decodeRow builds the row of a change line.
func decodeRow(vals []json.RawMessage, b *row.Builder) (row.Row, error) {
	for i, raw := range vals {
		v, err := decodeValue(raw)
		if err != nil {
			return row.Row{}, fmt.Errorf("value %d: %w", i, err)
		}
		b.Set(i, v)
	}
	return b.Row(), nil
}

// taggedValue is the object form of a value.
type taggedValue struct {
	F *string `json:"f"`
	S *string `json:"s"`
	B *string `json:"b"`
	T *int64  `json:"t"`
	D *int64  `json:"d"`
}

// decodeValue decodes one value written by appendValue.
func decodeValue(raw []byte) (row.Value, error) {
	if len(raw) == 0 {
		return row.Value{}, fmt.Errorf("empty value")
	}
	switch raw[0] {
	case 'n':
		return row.Null(), nil
	case 't':
		return row.Bool(true), nil
	case 'f':
		return row.Bool(false), nil
	case '"':
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return row.Value{}, err
		}
		return row.String(s), nil
	case '{':
		var t taggedValue
		if err := json.Unmarshal(raw, &t); err != nil {
			return row.Value{}, err
		}
		switch {
		case t.F != nil:
			switch *t.F {
			case "NaN":
				return row.Float(math.NaN()), nil
			case "Infinity":
				return row.Float(math.Inf(1)), nil
			case "-Infinity":
				return row.Float(math.Inf(-1)), nil
			}
			return row.Value{}, fmt.Errorf("bad float %q", *t.F)
		case t.S != nil:
			b, err := base64.StdEncoding.DecodeString(*t.S)
			if err != nil {
				return row.Value{}, err
			}
			return row.String(string(b)), nil
		case t.B != nil:
			b, err := base64.StdEncoding.DecodeString(*t.B)
			if err != nil {
				return row.Value{}, err
			}
			return row.Bytes(b), nil
		case t.T != nil:
			return row.TimestampMicros(*t.T), nil
		case t.D != nil:
			return row.Date(*t.D), nil
		}
		return row.Value{}, fmt.Errorf("unknown tagged value %s", raw)
	}
	s := string(raw)
	for _, c := range raw {
		if c == '.' || c == 'e' || c == 'E' {
			f, err := strconv.ParseFloat(s, 64)
			if err != nil {
				return row.Value{}, err
			}
			return row.Float(f), nil
		}
	}
	i, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return row.Value{}, err
	}
	return row.Int(i), nil
}
