package plan

// canonicalFunc returns the canonical (lower-case, alias-resolved) name of a
// built-in function, or the lower-cased name when it is unknown.
func canonicalFunc(name string) string {
	n := lower(name)
	if c, ok := funcAliases[n]; ok {
		return c
	}
	return n
}

// funcAliases maps alternative names to canonical ones, as in sql/funcs.
var funcAliases = map[string]string{
	"mean": "avg", "now": "current_timestamp", "dayofmonth": "day", "iff": "if", "nvl": "ifnull",
	"char_length": "length", "character_length": "length", "len": "length", "lcase": "lower",
	"ucase": "upper", "substr": "substring", "btrim": "trim",
}
