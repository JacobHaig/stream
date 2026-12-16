package stream

import (
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
)

// fileOptions converts read_files options to file source options. It is
// called when the pipeline is built, so a bad option is a build error.
func fileOptions(opts map[string]string) (files.Format, []files.Option, error) {
	var f files.Format
	switch opts["format"] {
	case "json":
		f = files.JSON
	case "csv":
		f = files.CSV
	default:
		return f, nil, fmt.Errorf("unsupported format %q: use json or csv", opts["format"])
	}
	var out []files.Option
	var reader []format.RowsOption
	for k, v := range opts {
		switch k {
		case "format":
		case "schemaevolutionmode":
			m, err := row.ParseEvolution(v)
			if err != nil {
				return f, nil, fmt.Errorf("schemaEvolutionMode: %w", err)
			}
			out = append(out, files.Evolve(m))
		case "pathglobfilter":
			out = append(out, files.Glob(v))
		case "maxfilesperepoch":
			n, err := strconv.Atoi(v)
			if err != nil || n < 0 {
				return f, nil, fmt.Errorf("maxFilesPerEpoch must be a whole number of files (0 for no limit), not %q", v)
			}
			out = append(out, files.MaxFilesPerEpoch(n))
		case "maxbytesperepoch":
			n, err := parseBytes(v)
			if err != nil {
				return f, nil, fmt.Errorf("maxBytesPerEpoch: %w", err)
			}
			out = append(out, files.MaxBytesPerEpoch(n))
		case "settlefor":
			duration, err := time.ParseDuration(v)
			if err != nil || duration < 0 {
				return f, nil, fmt.Errorf("settleFor must be a duration such as '5s', not %q", v)
			}
			out = append(out, files.SettleFor(duration))
		case "header":
			if !strings.EqualFold(v, "true") {
				return f, nil, fmt.Errorf("header => %s is not supported: CSV files need a header line", v)
			}
		case "inferschema":
			if strings.EqualFold(v, "false") {
				reader = append(reader, format.CSVAllStrings())
			}
		case "delimiter", "sep":
			r, n := utf8.DecodeRuneInString(v)
			if n == 0 || n != len(v) {
				return f, nil, fmt.Errorf("%s must be one character, not %q", k, v)
			}
			reader = append(reader, format.CSVDelimiter(r))
		}
	}
	if len(reader) > 0 {
		out = append(out, files.ReaderOptions(reader...))
	}
	return f, out, nil
}

// parseBytes reads a size: a whole number of bytes, optionally with a unit
// k, m, g or t (powers of 1024, case-insensitive, an optional trailing "b"
// or "ib"), such as 134217728, "128m", "128MB" or "1GiB". 0 means no limit.
func parseBytes(s string) (int64, error) {
	t := strings.ToLower(strings.TrimSpace(s))
	t = strings.TrimSuffix(t, "ib")
	t = strings.TrimSuffix(t, "b")
	mult := int64(1)
	if n := len(t); n > 0 {
		switch t[n-1] {
		case 'k':
			mult = 1 << 10
		case 'm':
			mult = 1 << 20
		case 'g':
			mult = 1 << 30
		case 't':
			mult = 1 << 40
		}
		if mult > 1 {
			t = strings.TrimSpace(t[:n-1])
		}
	}
	n, err := strconv.ParseInt(t, 10, 64)
	if err != nil || n < 0 || n > (1<<62)/mult {
		return 0, fmt.Errorf("%q is not a size: use bytes, or a number with k, m, g or t (such as 128m); 0 for no limit", s)
	}
	return n * mult, nil
}

// openFiles opens the dynamic file source of read_files.
func openFiles(name, url string, opts map[string]string, open storage.Opener) (plan.Source, error) {
	f, fo, err := fileOptions(opts)
	if err != nil {
		return nil, err
	}
	if open != nil {
		fo = append(fo, files.Opener(open))
	}
	return files.Rows(name, url, f, fo...), nil
}
