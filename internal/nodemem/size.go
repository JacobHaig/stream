package nodemem

import (
	"fmt"
	"strconv"
	"strings"
)

// ParseBytes reads a whole number of bytes, optionally with a binary unit
// such as k, MB or GiB. A zero size is valid for an unlimited epoch.
func ParseBytes(value string) (int64, error) {
	text := strings.ToLower(strings.TrimSpace(value))
	text = strings.TrimSuffix(text, "b")
	multiplier := int64(1)
	if unit := strings.TrimSuffix(text, "i"); len(unit) > 0 {
		if index := strings.IndexByte("kmgt", unit[len(unit)-1]); index >= 0 {
			multiplier <<= 10 * (index + 1)
			text = strings.TrimSpace(unit[:len(unit)-1])
		}
	}
	count, err := strconv.ParseInt(text, 10, 64)
	if err != nil || count < 0 || count > (1<<62)/multiplier {
		return 0, fmt.Errorf("%q is not a size: use bytes, or a number with k, m, g or t (such as 128m)", value)
	}
	return count * multiplier, nil
}

// ParseBound reads a manual source memory bound. Leave it unset for Detect.
func ParseBound(value string) (int64, error) {
	size, err := ParseBytes(value)
	if err != nil {
		return 0, err
	}
	if size == 0 {
		return 0, fmt.Errorf("a memory bound must be at least one byte")
	}
	return size, nil
}
