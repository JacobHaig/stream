package plan

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/uhstray-io/stream/row"
)

// The built-in scalar functions. Names and aliases follow the catalog in
// sql/funcs; this file owns their evaluation.

type builtin struct {
	min, max int // argument count; max -1 means variadic
	bind     func(e Call, args []bexpr) (bexpr, error)
	volatile bool
}

var builtins map[string]builtin

func init() {
	builtins = map[string]builtin{
		"abs":               {1, 1, bindAbs, false},
		"coalesce":          {1, -1, bindCoalesce, false},
		"concat":            {1, -1, bindConcat, false},
		"concat_ws":         {1, -1, bindConcatWS, false},
		"current_date":      {0, 0, bindCurrentDate, true},
		"current_timestamp": {0, 0, bindCurrentTimestamp, true},
		"date_add":          {2, 2, bindDateAdd(1), false},
		"date_sub":          {2, 2, bindDateAdd(-1), false},
		"date_part":         {2, 2, bindDatePart, false},
		"date_trunc":        {2, 2, bindDateTrunc, false},
		"datediff":          {2, 2, bindDateDiff, false},
		"day":               {1, 1, bindPart("DAY"), false},
		"hour":              {1, 1, bindPart("HOUR"), false},
		"minute":            {1, 1, bindPart("MINUTE"), false},
		"month":             {1, 1, bindPart("MONTH"), false},
		"second":            {1, 1, bindPart("SECOND"), false},
		"year":              {1, 1, bindPart("YEAR"), false},
		"get_json_object":   {2, 2, bindJSONObject, false},
		"element_at":        {2, 2, bindElementAt, false},
		"size":              {1, 1, bindSize, false},
		"array":             {0, -1, bindArray, false},
		"map":               {0, -1, bindMap, false},
		"named_struct":      {0, -1, bindNamedStruct, false},
		"from_json":         {2, 2, bindFromJSON, false},
		"to_json":           {1, 1, bindToJSON, false},
		"greatest":          {2, -1, bindExtreme(1), false},
		"least":             {2, -1, bindExtreme(-1), false},
		"if":                {3, 3, bindIf, false},
		"ifnull":            {2, 2, bindCoalesce, false},
		"length":            {1, 1, bindLength, false},
		"lower":             {1, 1, bindStr1(strings.ToLower), false},
		"upper":             {1, 1, bindStr1(strings.ToUpper), false},
		"ltrim":             {1, 2, bindTrim(strings.TrimLeft, strings.TrimLeftFunc), false},
		"rtrim":             {1, 2, bindTrim(strings.TrimRight, strings.TrimRightFunc), false},
		"trim":              {1, 2, bindTrim(strings.Trim, strings.TrimFunc), false},
		"nullif":            {2, 2, bindNullIf, false},
		"replace":           {2, 3, bindReplace, false},
		"round":             {1, 2, bindRound, false},
		"substring":         {2, 3, bindSubstring, false},
		"to_date":           {1, 2, bindToTemporal(row.KindDate), false},
		"to_timestamp":      {1, 2, bindToTemporal(row.KindTimestamp), false},
		"window_start":      {2, 3, bindWindowBound(false), false},
		"window_end":        {2, 3, bindWindowBound(true), false},
	}
}

// functionNames returns the names of the built-in scalar functions.
func functionNames() []string {
	names := make([]string, 0, len(builtins))
	for n := range builtins {
		names = append(names, n)
	}
	return names
}

func (b exprBinder) call(e Call) (bexpr, error) {
	name := canonicalFunc(e.Name)
	if _, ok := ParseAggFunc(name); ok {
		return bexpr{}, bindErr("%s: the aggregate %s is not allowed here; aggregates go in an Aggregate (GROUP BY)", e, name)
	}
	if _, ok := generators[name]; ok {
		return bexpr{}, bindErr("%s: %s is a generator: it makes rows, so it can only be a whole item of a select list, such as SELECT id, %s(xs) AS x FROM t", e, name, name)
	}
	fn, ok := builtins[name]
	if !ok {
		msg := "unknown function " + name
		if s := closest(name, functionNames()); s != "" {
			msg += "; did you mean " + s + "?"
		}
		return bexpr{}, bindErr("%s: %s", e, msg)
	}
	n := len(e.Args)
	if n < fn.min || (fn.max >= 0 && n > fn.max) {
		want := strconv.Itoa(fn.min)
		switch {
		case fn.max < 0:
			want = "at least " + want
		case fn.max != fn.min:
			want += " to " + strconv.Itoa(fn.max)
		}
		return bexpr{}, bindErr("%s: %s takes %s argument(s), got %d", e, name, want, n)
	}
	args, err := b.bindAll(e.Args)
	if err != nil {
		return bexpr{}, err
	}
	out, err := fn.bind(Call{Name: name, Args: e.Args}, args)
	if err != nil {
		return bexpr{}, err
	}
	out.col = -1
	out.text = e.String()
	out.volatile = out.volatile || fn.volatile
	for _, a := range args {
		out.volatile = out.volatile || a.volatile
	}
	return folded(out, args...), nil
}

// need checks that argument i has one of the given kinds (NULL always fits).
func need(e Call, args []bexpr, i int, what string, ok func(row.Kind) bool) error {
	if k := args[i].kind; k != row.KindNull && !ok(k) {
		return bindErr("%s: argument %d (%s) must be %s, but it is %s", e, i+1, e.Args[i], what, k)
	}
	return nil
}

func needConst(e Call, args []bexpr, i int) (row.Value, error) {
	if !args[i].konst {
		return row.Value{}, bindErr("%s: argument %d (%s) must be a constant", e, i+1, e.Args[i])
	}
	return args[i].val, nil
}

func anyKind(row.Kind) bool       { return true }
func textKind(k row.Kind) bool    { return k == row.KindString || k == row.KindBytes }
func intKind(k row.Kind) bool     { return k == row.KindInt }
func boolKind(k row.Kind) bool    { return k == row.KindBool }
func dateLike(k row.Kind) bool    { return isTemporal(k) || k == row.KindString }
func numericKind(k row.Kind) bool { return isNumeric(k) }
func evals(args []bexpr) []func(row.Row) row.Value {
	fs := make([]func(row.Row) row.Value, len(args))
	for i, a := range args {
		fs[i] = a.eval
	}
	return fs
}

func bindAbs(e Call, args []bexpr) (bexpr, error) {
	if err := need(e, args, 0, "a number", numericKind); err != nil {
		return bexpr{}, err
	}
	f, text := args[0].eval, str(e)
	return bexpr{kind: args[0].kind, decimal: args[0].decimal, eval: func(r row.Row) row.Value {
		v := f(r)
		switch v.Kind() {
		case row.KindDecimal:
			if number, _, _ := unscaledOf(v); number.Sign() < 0 {
				return negated(v)
			}
		case row.KindInt:
			if x := v.Int(); x < 0 {
				if x == math.MinInt64 {
					outOfRange(text, fmt.Sprintf("BIGINT cannot hold abs(%s)", v))
				}
				return row.Int(-x)
			}
		case row.KindFloat:
			return row.Float(math.Abs(v.Float()))
		}
		return v
	}}, nil
}

func commonOf(e Call, args []bexpr) (exprType, error) {
	common := exprType{kind: row.KindNull}
	for i, a := range args {
		var ok bool
		if common, ok = commonType(common, a.typ()); !ok {
			return exprType{}, bindErr("%s: argument %d (%s) is %s, which does not fit %s", e, i+1, e.Args[i], a.typ(), common)
		}
	}
	return common, nil
}

func bindCoalesce(e Call, args []bexpr) (bexpr, error) {
	common, err := commonOf(e, args)
	if err != nil {
		return bexpr{}, err
	}
	fs := make([]func(row.Row) row.Value, len(args))
	for i, a := range args {
		fs[i] = widenTo(a, common)
	}
	return bexpr{kind: common.kind, decimal: common.decimal, nested: common.nested, eval: func(r row.Row) row.Value {
		for _, f := range fs {
			if v := f(r); !v.IsNull() {
				return v
			}
		}
		return vNull
	}}, nil
}

func bindConcat(_ Call, args []bexpr) (bexpr, error) {
	fs := evals(args)
	return bexpr{kind: row.KindString, eval: func(r row.Row) row.Value {
		var sb strings.Builder
		for _, f := range fs {
			s, ok := toText(f(r))
			if !ok {
				return vNull
			}
			sb.WriteString(s)
		}
		return row.String(sb.String())
	}}, nil
}

func bindConcatWS(e Call, args []bexpr) (bexpr, error) {
	if err := need(e, args, 0, "a string", textKind); err != nil {
		return bexpr{}, err
	}
	sep, fs := args[0].eval, evals(args[1:])
	return bexpr{kind: row.KindString, eval: func(r row.Row) row.Value {
		s, ok := toText(sep(r))
		if !ok {
			return vNull
		}
		var parts []string
		for _, f := range fs {
			if t, ok := toText(f(r)); ok {
				parts = append(parts, t)
			}
		}
		return row.String(strings.Join(parts, s))
	}}, nil
}

func bindCurrentDate(Call, []bexpr) (bexpr, error) {
	return bexpr{kind: row.KindDate, volatile: true, eval: func(row.Row) row.Value {
		return castValue(row.Timestamp(time.Now()), row.KindDate)
	}}, nil
}

func bindCurrentTimestamp(Call, []bexpr) (bexpr, error) {
	return bexpr{kind: row.KindTimestamp, volatile: true, eval: func(row.Row) row.Value {
		return row.Timestamp(time.Now())
	}}, nil
}

// asDate converts a date, timestamp or date string to a Date value.
func asDate(v row.Value) row.Value {
	if v.Kind() == row.KindDate || v.IsNull() {
		return v
	}
	return castValue(v, row.KindDate)
}

// asTimestamp converts a date, timestamp or timestamp string to a Timestamp.
func asTimestamp(v row.Value) row.Value {
	if v.Kind() == row.KindTimestamp || v.IsNull() {
		return v
	}
	return castValue(v, row.KindTimestamp)
}

func bindDateAdd(sign int64) func(Call, []bexpr) (bexpr, error) {
	return func(e Call, args []bexpr) (bexpr, error) {
		if err := need(e, args, 0, "a date", dateLike); err != nil {
			return bexpr{}, err
		}
		if err := need(e, args, 1, "an integer", intKind); err != nil {
			return bexpr{}, err
		}
		s, n := args[0].eval, args[1].eval
		return bexpr{kind: row.KindDate, eval: func(r row.Row) row.Value {
			d, k := asDate(s(r)), n(r)
			if d.IsNull() || k.Kind() != row.KindInt {
				return vNull
			}
			return row.Date(d.Days() + sign*k.Int())
		}}, nil
	}
}

func bindDateDiff(e Call, args []bexpr) (bexpr, error) {
	for i := range 2 {
		if err := need(e, args, i, "a date", dateLike); err != nil {
			return bexpr{}, err
		}
	}
	a, b := args[0].eval, args[1].eval
	return bexpr{kind: row.KindInt, eval: func(r row.Row) row.Value {
		x, y := asDate(a(r)), asDate(b(r))
		if x.IsNull() || y.IsNull() {
			return vNull
		}
		return row.Int(x.Days() - y.Days())
	}}, nil
}

// datePart extracts a field from a timestamp or date value.
func datePart(field string, v row.Value) row.Value {
	ts := asTimestamp(v)
	if ts.IsNull() {
		return vNull
	}
	t := ts.Time()
	switch field {
	case "YEAR", "Y", "YEARS", "YR", "YRS":
		return row.Int(int64(t.Year()))
	case "QUARTER", "QTR":
		return row.Int(int64((int(t.Month())-1)/3 + 1))
	case "MONTH", "MON", "MONS", "MONTHS":
		return row.Int(int64(t.Month()))
	case "WEEK", "W", "WEEKS":
		_, w := t.ISOWeek()
		return row.Int(int64(w))
	case "DAY", "D", "DAYS", "DAYOFMONTH":
		return row.Int(int64(t.Day()))
	case "DAYOFWEEK", "DOW":
		return row.Int(int64(t.Weekday()) + 1) // Sunday is 1
	case "DAYOFYEAR", "DOY":
		return row.Int(int64(t.YearDay()))
	case "HOUR", "H", "HOURS", "HR", "HRS":
		return row.Int(int64(t.Hour()))
	case "MINUTE", "M", "MIN", "MINS", "MINUTES":
		return row.Int(int64(t.Minute()))
	case "SECOND", "S", "SEC", "SECONDS", "SECS":
		return row.Int(int64(t.Second()))
	}
	return vNull
}

var dateFields = map[string]bool{
	"YEAR": true, "QUARTER": true, "MONTH": true, "WEEK": true, "DAY": true, "DAYOFWEEK": true,
	"DAYOFYEAR": true, "HOUR": true, "MINUTE": true, "SECOND": true, "Y": true, "YEARS": true, "YR": true,
	"YRS": true, "QTR": true, "MON": true, "MONS": true, "MONTHS": true, "W": true, "WEEKS": true,
	"D": true, "DAYS": true, "DAYOFMONTH": true, "DOW": true, "DOY": true, "H": true, "HOURS": true,
	"HR": true, "HRS": true, "M": true, "MIN": true, "MINS": true, "MINUTES": true, "S": true,
	"SEC": true, "SECONDS": true, "SECS": true,
}

func bindPart(field string) func(Call, []bexpr) (bexpr, error) {
	return func(e Call, args []bexpr) (bexpr, error) {
		if err := need(e, args, 0, "a date or timestamp", dateLike); err != nil {
			return bexpr{}, err
		}
		f := args[0].eval
		return bexpr{kind: row.KindInt, eval: func(r row.Row) row.Value { return datePart(field, f(r)) }}, nil
	}
}

func bindDatePart(e Call, args []bexpr) (bexpr, error) {
	fv, err := needConst(e, args, 0)
	if err != nil {
		return bexpr{}, err
	}
	field, ok := toText(fv)
	field = strings.ToUpper(strings.TrimSpace(field))
	if !ok || !dateFields[field] {
		return bexpr{}, bindErr("%s: unknown field %s", e, e.Args[0])
	}
	return bindPart(field)(Call{Name: e.Name, Args: e.Args[1:]}, args[1:])
}

func bindDateTrunc(e Call, args []bexpr) (bexpr, error) {
	uv, err := needConst(e, args, 0)
	if err != nil {
		return bexpr{}, err
	}
	unit, _ := toText(uv)
	unit = strings.ToUpper(strings.TrimSpace(unit))
	var trunc func(t time.Time) time.Time
	switch unit {
	case "YEAR", "YYYY", "YY":
		trunc = func(t time.Time) time.Time { return time.Date(t.Year(), 1, 1, 0, 0, 0, 0, time.UTC) }
	case "QUARTER":
		trunc = func(t time.Time) time.Time {
			return time.Date(t.Year(), time.Month((int(t.Month())-1)/3*3+1), 1, 0, 0, 0, 0, time.UTC)
		}
	case "MONTH", "MM", "MON":
		trunc = func(t time.Time) time.Time { return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC) }
	case "WEEK":
		trunc = func(t time.Time) time.Time {
			d := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
			return d.AddDate(0, 0, -((int(d.Weekday()) + 6) % 7)) // Monday
		}
	case "DAY", "DD":
		trunc = func(t time.Time) time.Time { return t.Truncate(24 * time.Hour) }
	case "HOUR":
		trunc = func(t time.Time) time.Time { return t.Truncate(time.Hour) }
	case "MINUTE":
		trunc = func(t time.Time) time.Time { return t.Truncate(time.Minute) }
	case "SECOND":
		trunc = func(t time.Time) time.Time { return t.Truncate(time.Second) }
	case "MILLISECOND":
		trunc = func(t time.Time) time.Time { return t.Truncate(time.Millisecond) }
	case "MICROSECOND":
		trunc = func(t time.Time) time.Time { return t }
	default:
		return bexpr{}, bindErr("%s: unknown unit %s", e, e.Args[0])
	}
	if err := need(e, args, 1, "a date or timestamp", dateLike); err != nil {
		return bexpr{}, err
	}
	f := args[1].eval
	return bexpr{kind: row.KindTimestamp, eval: func(r row.Row) row.Value {
		ts := asTimestamp(f(r))
		if ts.IsNull() {
			return vNull
		}
		return row.Timestamp(trunc(ts.Time()))
	}}, nil
}

func bindJSONObject(e Call, args []bexpr) (bexpr, error) {
	if err := need(e, args, 0, "a string", textKind); err != nil {
		return bexpr{}, err
	}
	pv, err := needConst(e, args, 1)
	if err != nil {
		return bexpr{}, err
	}
	pathText, _ := toText(pv)
	path, ok := parseJSONPath(pathText)
	if !ok {
		return bexpr{}, bindErr("%s: invalid JSON path %s", e, e.Args[1])
	}
	f := args[0].eval
	return bexpr{kind: row.KindString, eval: func(r row.Row) row.Value {
		s, ok := toText(f(r))
		if !ok {
			return vNull
		}
		var doc any
		if json.Unmarshal([]byte(s), &doc) != nil {
			return vNull
		}
		for _, step := range path {
			switch x := doc.(type) {
			case map[string]any:
				if step.index >= 0 {
					return vNull
				}
				var ok bool
				if doc, ok = x[step.key]; !ok {
					return vNull
				}
			case []any:
				if step.index < 0 || step.index >= len(x) {
					return vNull
				}
				doc = x[step.index]
			default:
				return vNull
			}
		}
		switch x := doc.(type) {
		case nil:
			return vNull
		case string:
			return row.String(x)
		}
		b, err := json.Marshal(doc)
		if err != nil {
			return vNull
		}
		return row.String(string(b))
	}}, nil
}

type jsonStep struct {
	key   string
	index int // -1 for a key step
}

// parseJSONPath parses $.a.b[0]['c'].
func parseJSONPath(p string) ([]jsonStep, bool) {
	if !strings.HasPrefix(p, "$") {
		return nil, false
	}
	p = p[1:]
	var out []jsonStep
	for p != "" {
		switch p[0] {
		case '.':
			p = p[1:]
			end := strings.IndexAny(p, ".[")
			if end < 0 {
				end = len(p)
			}
			if end == 0 {
				return nil, false
			}
			out = append(out, jsonStep{key: p[:end], index: -1})
			p = p[end:]
		case '[':
			end := strings.IndexByte(p, ']')
			if end < 0 {
				return nil, false
			}
			in := strings.TrimSpace(p[1:end])
			p = p[end+1:]
			if len(in) >= 2 && (in[0] == '\'' || in[0] == '"') && in[len(in)-1] == in[0] {
				out = append(out, jsonStep{key: in[1 : len(in)-1], index: -1})
				continue
			}
			i, err := strconv.Atoi(in)
			if err != nil || i < 0 {
				return nil, false
			}
			out = append(out, jsonStep{index: i})
		default:
			return nil, false
		}
	}
	return out, true
}

func bindExtreme(sign int) func(Call, []bexpr) (bexpr, error) {
	return func(e Call, args []bexpr) (bexpr, error) {
		common, err := commonOf(e, args)
		if err != nil {
			return bexpr{}, err
		}
		fs := make([]func(row.Row) row.Value, len(args))
		for i, a := range args {
			fs[i] = widenTo(a, common)
		}
		return bexpr{kind: common.kind, decimal: common.decimal, nested: common.nested, eval: func(r row.Row) row.Value {
			best := vNull
			for _, f := range fs {
				v := f(r)
				if v.IsNull() {
					continue
				}
				if best.IsNull() || row.Compare(v, best)*sign > 0 {
					best = v
				}
			}
			return best
		}}, nil
	}
}

func bindIf(e Call, args []bexpr) (bexpr, error) {
	if err := need(e, args, 0, "a boolean", boolKind); err != nil {
		return bexpr{}, err
	}
	common, err := commonOf(Call{Name: e.Name, Args: e.Args[1:]}, args[1:])
	if err != nil {
		return bexpr{}, err
	}
	c := args[0].pred()
	a, b := widenTo(args[1], common), widenTo(args[2], common)
	return bexpr{kind: common.kind, decimal: common.decimal, nested: common.nested, eval: func(r row.Row) row.Value {
		if c(r) {
			return a(r)
		}
		return b(r)
	}}, nil
}

func bindLength(e Call, args []bexpr) (bexpr, error) {
	f := args[0].eval
	return bexpr{kind: row.KindInt, eval: func(r row.Row) row.Value {
		v := f(r)
		switch v.Kind() {
		case row.KindNull:
			return vNull
		case row.KindBytes:
			return row.Int(int64(len(v.Str())))
		}
		s, _ := toText(v)
		return row.Int(int64(utf8.RuneCountInString(s)))
	}}, nil
}

func bindStr1(fn func(string) string) func(Call, []bexpr) (bexpr, error) {
	return func(e Call, args []bexpr) (bexpr, error) {
		f := args[0].eval
		return bexpr{kind: row.KindString, eval: func(r row.Row) row.Value {
			s, ok := toText(f(r))
			if !ok {
				return vNull
			}
			return row.String(fn(s))
		}}, nil
	}
}

func bindTrim(cut func(string, string) string, cutSpace func(string, func(rune) bool) string) func(Call, []bexpr) (bexpr, error) {
	return func(e Call, args []bexpr) (bexpr, error) {
		f := args[0].eval
		if len(args) == 1 {
			return bexpr{kind: row.KindString, eval: func(r row.Row) row.Value {
				s, ok := toText(f(r))
				if !ok {
					return vNull
				}
				return row.String(cutSpace(s, unicode.IsSpace))
			}}, nil
		}
		chars := args[1].eval
		return bexpr{kind: row.KindString, eval: func(r row.Row) row.Value {
			s, ok1 := toText(f(r))
			c, ok2 := toText(chars(r))
			if !ok1 || !ok2 {
				return vNull
			}
			return row.String(cut(s, c))
		}}, nil
	}
}

func bindNullIf(e Call, args []bexpr) (bexpr, error) {
	if !comparableKinds(args[0].kind, args[1].kind) {
		return bexpr{}, bindErr("%s: cannot compare %s with %s", e, args[0].kind, args[1].kind)
	}
	a, b := args[0].eval, args[1].eval
	return bexpr{kind: args[0].kind, decimal: args[0].decimal, nested: args[0].nested, eval: func(r row.Row) row.Value {
		x, y := a(r), b(r)
		if !x.IsNull() && !y.IsNull() && row.Compare(x, y) == 0 {
			return vNull
		}
		return x
	}}, nil
}

func bindReplace(e Call, args []bexpr) (bexpr, error) {
	fs := evals(args)
	return bexpr{kind: row.KindString, eval: func(r row.Row) row.Value {
		s, ok1 := toText(fs[0](r))
		old, ok2 := toText(fs[1](r))
		if !ok1 || !ok2 {
			return vNull
		}
		rep := ""
		if len(fs) == 3 {
			var ok bool
			if rep, ok = toText(fs[2](r)); !ok {
				return vNull
			}
		}
		return row.String(strings.ReplaceAll(s, old, rep))
	}}, nil
}

func bindRound(e Call, args []bexpr) (bexpr, error) {
	if err := need(e, args, 0, "a number", numericKind); err != nil {
		return bexpr{}, err
	}
	digits := int64(0)
	if len(args) == 2 {
		dv, err := needConst(e, args, 1)
		if err != nil {
			return bexpr{}, err
		}
		if dv.Kind() != row.KindInt {
			return bexpr{}, bindErr("%s: digits must be an integer", e)
		}
		digits = dv.Int()
	}
	f, text := args[0].eval, str(e)
	if args[0].kind == row.KindDecimal {
		return roundDecimal(f, args[0].decimal, digits, text), nil
	}
	scale := math.Pow(10, float64(digits))
	return bexpr{kind: args[0].kind, eval: func(r row.Row) row.Value {
		v := f(r)
		switch v.Kind() {
		case row.KindInt:
			if digits >= 0 {
				return v
			}
			rounded, fits := roundInteger(v.Int(), -digits)
			if !fits {
				outOfRange(text, fmt.Sprintf("BIGINT cannot hold %s rounded to %d digits", v, digits))
			}
			return row.Int(rounded)
		case row.KindFloat:
			return row.Float(math.Round(v.Float()*scale) / scale)
		}
		return vNull
	}}, nil
}

// roundInteger rounds value half away from zero to a multiple of 10^places,
// and reports false when BIGINT cannot hold the result.
func roundInteger(value, places int64) (int64, bool) {
	if places > 18 {
		// 10^19 is beyond BIGINT: only a value of at least half of it does
		// not round to zero, and the result of that does not fit.
		limit := uint64(5_000_000_000_000_000_000)
		if places > 19 || absolute(value) < limit {
			return 0, true
		}
		return 0, false
	}
	unit := int64(1)
	for range places {
		unit *= 10
	}
	quotient := value / unit
	if rest := value % unit; rest*2 >= unit {
		quotient++
	} else if rest*2 <= -unit {
		quotient--
	}
	return multiply(quotient, unit)
}

// absolute returns the absolute value, which fits a uint64 for every int64.
func absolute(value int64) uint64 {
	if value < 0 {
		return uint64(-value) // -MinInt64 wraps to itself, which is right as a uint64
	}
	return uint64(value)
}

func bindSubstring(e Call, args []bexpr) (bexpr, error) {
	for i := 1; i < len(args); i++ {
		if err := need(e, args, i, "an integer", intKind); err != nil {
			return bexpr{}, err
		}
	}
	fs := evals(args)
	return bexpr{kind: row.KindString, eval: func(r row.Row) row.Value {
		s, ok := toText(fs[0](r))
		pv := fs[1](r)
		if !ok || pv.IsNull() {
			return vNull
		}
		runes := []rune(s)
		n := int64(len(runes))
		pos := pv.Int()
		start := pos - 1
		switch {
		case pos < 0:
			start = n + pos
		case pos == 0:
			start = 0
		}
		end := n
		if len(fs) == 3 {
			lv := fs[2](r)
			if lv.IsNull() {
				return vNull
			}
			if lv.Int() < 0 {
				return row.String("")
			}
			end = start + lv.Int()
		}
		start, end = max(start, 0), min(end, n)
		if start >= end {
			return row.String("")
		}
		return row.String(string(runes[start:end]))
	}}, nil
}

func bindToTemporal(k row.Kind) func(Call, []bexpr) (bexpr, error) {
	return func(e Call, args []bexpr) (bexpr, error) {
		if err := need(e, args, 0, "a string, date or timestamp", dateLike); err != nil {
			return bexpr{}, err
		}
		f := args[0].eval
		if len(args) == 1 {
			return bexpr{kind: k, eval: func(r row.Row) row.Value { return castValue(f(r), k) }}, nil
		}
		fv, err := needConst(e, args, 1)
		if err != nil {
			return bexpr{}, err
		}
		pattern, _ := toText(fv)
		layout, err := goLayout(pattern)
		if err != nil {
			return bexpr{}, bindErr("%s: %v", e, err)
		}
		return bexpr{kind: k, eval: func(r row.Row) row.Value {
			v := f(r)
			if v.Kind() != row.KindString {
				return castValue(v, k)
			}
			t, err := time.Parse(layout, strings.TrimSpace(v.Str()))
			if err != nil {
				return vNull
			}
			if k == row.KindDate {
				return row.DateOf(t)
			}
			return row.Timestamp(t)
		}}, nil
	}
}

// goLayout translates a Databricks datetime pattern (yyyy-MM-dd HH:mm:ss)
// to a Go time layout.
func goLayout(p string) (string, error) {
	tokens := []struct{ from, to string }{
		{"yyyy", "2006"}, {"yy", "06"}, {"MMMM", "January"}, {"MMM", "Jan"}, {"MM", "01"}, {"M", "1"},
		{"dd", "02"}, {"d", "2"}, {"HH", "15"}, {"hh", "03"}, {"h", "3"}, {"mm", "04"}, {"m", "4"},
		{"ss", "05"}, {"s", "5"}, {"SSSSSS", "000000"}, {"SSS", "000"}, {"a", "PM"},
		{"XXX", "Z07:00"}, {"XX", "Z0700"}, {"Z", "-0700"}, {"EEEE", "Monday"}, {"EEE", "Mon"},
	}
	var b strings.Builder
	for len(p) > 0 {
		if p[0] == '\'' {
			end := strings.IndexByte(p[1:], '\'')
			if end < 0 {
				return "", strconv.ErrSyntax
			}
			b.WriteString(p[1 : end+1])
			p = p[end+2:]
			continue
		}
		matched := false
		for _, t := range tokens {
			if strings.HasPrefix(p, t.from) {
				b.WriteString(t.to)
				p = p[len(t.from):]
				matched = true
				break
			}
		}
		if !matched {
			if unicode.IsLetter(rune(p[0])) {
				return "", &BindError{Msg: "unsupported pattern letter " + strconv.Quote(p[:1])}
			}
			b.WriteByte(p[0])
			p = p[1:]
		}
	}
	return b.String(), nil
}
