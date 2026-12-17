// Package manual is the source of rows written in the pipeline itself: the
// read_manual table function of SQL. It is for small lookup tables, such as
// country names or price bands, that are easier to keep beside the query
// than in a file.
//
//	SELECT orders.id, countries.name
//	FROM orders JOIN read_manual('code,name
//	US,United States
//	FR,France') AS countries ON orders.country = countries.code
//
// # The text
//
// The text is CSV (RFC 4180) of at most MaxBytes. The first record is the
// header and names the columns, and every other record is a row of the same
// width. Blank lines are skipped. An empty cell is NULL. New refuses a name
// that is empty, used twice or has spaces around it, and a row that is the
// same as an earlier one: in a lookup table that is a paste done twice, and
// a join would count every match twice without a word.
//
// # Types
//
// A column is BIGINT, DOUBLE, BOOLEAN or STRING, inferred from all its cells
// as CSV files are (see format.CSVRows). One rule is added: a column that
// would lose digits as a number stays text. A postal code of 02134, a phone
// number of +15551234 and a whole number of twenty digits are read as they
// are written. A date is text; cast it in the query.
//
// # Edits
//
// The rows do not change while a pipeline runs. A digest of them is both
// the source's offset and part of the definition of every table that reads
// it. So a restart with the same rows reads nothing again, and an edit makes
// the engine recompute those tables and commit the difference. Rewriting
// the text without changing a row, such as adding quotes, changes nothing.
package manual

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// MaxBytes is the longest text New takes: 64 KiB. Keep more rows than that
// in a file, and read it with read_files.
const MaxBytes = 64 << 10

// ErrRowsChanged is the error of a read that starts or ends at rows the
// source no longer has.
var ErrRowsChanged = errors.New("the rows of read_manual were edited")

// Source is the rows of one read_manual call. It is immutable, so it is
// safe for concurrent use. It implements plan.Source and plan.SampleSource.
type Source struct {
	name   string
	schema *row.Schema
	rows   zset.Batch[row.Row]
	digest string
}

var (
	_ plan.Source           = (*Source)(nil)
	_ plan.AppendOnlySource = (*Source)(nil)
	_ plan.SampleSource     = (*Source)(nil)
)

// New returns a source with the rows of text, which is CSV with a header.
// name is the source's name; it keys the source's offset, so it must stay
// the same when the text is edited.
func New(name, text string) (*Source, error) {
	if len(text) > MaxBytes {
		return nil, fmt.Errorf("the CSV text is %d bytes, more than the %d bytes it may have; put the rows in a file and use read_files", len(text), MaxBytes)
	}
	records, err := parse(text)
	if err != nil {
		return nil, err
	}
	schema, rows, err := readRows(text, records)
	if err != nil {
		return nil, err
	}
	source := &Source{name: name, schema: schema, rows: make(zset.Batch[row.Row], len(rows))}
	firstLine := make(map[row.Row]int, len(rows))
	for index, one := range rows {
		line := records[index].line
		if earlier, repeated := firstLine[one]; repeated {
			return nil, fmt.Errorf("line %d: this row is the same as the one on line %d", line, earlier)
		}
		firstLine[one] = line
		source.rows[index] = zset.Change[row.Row]{Row: one, Weight: 1}
	}
	source.digest = digestOf(schema, rows)
	return source, nil
}

// record is one row of the text, before its cells have types.
type record struct {
	line  int
	cells []string
}

// parse splits the text into its header and its rows, and checks both.
func parse(text string) ([]record, error) {
	reader := csv.NewReader(strings.NewReader(strings.TrimPrefix(text, "\uFEFF")))
	reader.FieldsPerRecord = -1 // checked below, for a message with both widths
	header, err := reader.Read()
	if errors.Is(err, io.EOF) {
		return nil, errors.New("the CSV text is empty; its first line must name the columns")
	}
	if err != nil {
		return nil, atLine(err)
	}
	if err := checkNames(header); err != nil {
		return nil, err
	}
	var records []record
	for {
		cells, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return records, nil
		}
		if err != nil {
			return nil, atLine(err)
		}
		line, _ := reader.FieldPos(0)
		if len(cells) != len(header) {
			return nil, fmt.Errorf("line %d: the row has %d cells, and the header has %d", line, len(cells), len(header))
		}
		records = append(records, record{line: line, cells: cells})
	}
}

func checkNames(header []string) error {
	seen := make(map[string]bool, len(header))
	for index, name := range header {
		trimmed := strings.TrimSpace(name)
		switch {
		case trimmed == "":
			return fmt.Errorf("column %d of the header has no name", index+1)
		case trimmed != name:
			return fmt.Errorf("the column name %q has spaces around it; remove them", name)
		case seen[name]:
			return fmt.Errorf("two columns are named %q", name)
		}
		seen[name] = true
	}
	return nil
}

// atLine puts the line first in an error of the CSV reader.
func atLine(err error) error {
	var broken *csv.ParseError
	if errors.As(err, &broken) {
		return fmt.Errorf("line %d: %w", broken.Line, broken.Err)
	}
	return err
}

// readRows gives the cells their types.
func readRows(text string, records []record) (*row.Schema, []row.Row, error) {
	// The whole text is the sample, so no later cell can change a type.
	whole := format.CSVSampleRows(len(records))
	schema, rows, err := readAll(text, whole)
	if err != nil {
		return nil, nil, err
	}
	columns := schema.Columns()
	asText := false
	for index := range columns {
		number := columns[index].Kind == row.KindInt || columns[index].Kind == row.KindFloat
		if number && slices.ContainsFunc(records, func(one record) bool { return losesDigits(one.cells[index]) }) {
			columns[index].Kind, asText = row.KindString, true
		}
	}
	if !asText {
		return schema, rows, nil
	}
	if schema, err = row.NewSchema(columns...); err != nil {
		return nil, nil, err
	}
	return readAll(text, whole, format.WithSchema(schema))
}

func readAll(text string, options ...format.RowsOption) (*row.Schema, []row.Row, error) {
	reader := format.CSVRows(strings.NewReader(text), options...)
	var rows []row.Row
	for one, err := range reader.All() {
		if err != nil {
			return nil, nil, err
		}
		rows = append(rows, one)
	}
	return reader.Schema(), rows, nil
}

// losesDigits reports whether a cell that reads as a number would not be
// written the same way again: it has a plus sign or a leading zero, or it is
// a whole number that no BIGINT holds.
func losesDigits(cell string) bool {
	if strings.HasPrefix(cell, "+") {
		return true
	}
	digits := strings.TrimPrefix(cell, "-")
	if len(digits) > 1 && digits[0] == '0' && isDigit(rune(digits[1])) {
		return true
	}
	if digits == "" || strings.ContainsFunc(digits, func(char rune) bool { return !isDigit(char) }) {
		return false
	}
	_, err := strconv.ParseInt(cell, 10, 64)
	return err != nil
}

func isDigit(char rune) bool { return '0' <= char && char <= '9' }

// digestOf identifies the rows: their column names, types and values, in
// order.
func digestOf(schema *row.Schema, rows []row.Row) string {
	hash := sha256.New()
	write := func(text string) {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(text)))
		hash.Write(size[:])
		hash.Write([]byte(text))
	}
	write(schema.Fingerprint())
	for _, one := range rows {
		write(one.Encoding())
	}
	return hex.EncodeToString(hash.Sum(nil))
}

// Name implements plan.Source.
func (source *Source) Name() string { return source.name }

// Kind returns "manual", the kind of this source for dashboards.
func (source *Source) Kind() string { return "manual" }

// String identifies the rows by their digest. It is part of the definition
// of every table that reads the source, so an edit recomputes those tables.
// It leaves the rows out, because definitions go into checkpoints and logs.
func (source *Source) String() string { return "read_manual(sha256 " + source.digest + ")" }

// AppendOnly implements plan.AppendOnlySource. The source never gives a
// row with a negative weight: an edit is a new definition, not a change.
func (source *Source) AppendOnly() bool { return true }

// Schema implements plan.Source.
func (source *Source) Schema(context.Context) (*row.Schema, error) { return source.schema, nil }

// SchemaAt returns the schema at any offset, which is the one the source
// has. Having it keeps the engine from reading the rows to find the schema.
func (source *Source) SchemaAt(context.Context, []byte) (*row.Schema, error) {
	return source.schema, nil
}

// SchemaChanges returns nothing. The schema changes only with the
// definition, which the engine compares on its own.
func (source *Source) SchemaChanges(context.Context, []byte, []byte) ([]row.Change, error) {
	return nil, nil
}

// offset is the source's only offset besides the beginning.
func (source *Source) offset() string { return "read_manual/1 " + source.digest }

// Latest implements plan.Source. It returns the same offset every time, so
// once the rows are committed there is nothing new to read.
func (source *Source) Latest(context.Context, []byte) ([]byte, error) {
	return []byte(source.offset()), nil
}

// Read implements plan.Source. From the beginning it gives every row, and
// from the source's own offset none.
//
// Rows from before an edit are gone, so a range that starts or ends at them
// is an error. A recompute reads from the beginning and never asks for one.
// The engine does ask when a table with refresh_policy = new_data_only has a
// new definition in the same update. If that table reads this source, what
// it asks for would put the edited rows beside the old ones.
func (source *Source) Read(_ context.Context, from, upto []byte) (plan.Batch, error) {
	batch := plan.Batch{Schema: source.schema}
	if string(upto) != source.offset() || len(from) > 0 && string(from) != source.offset() {
		return batch, fmt.Errorf("source %s: %w, and a table with refresh_policy = %s changed in the same update. "+
			"If that table reads these rows, remove the policy or undo the edit; if it does not, make the two changes one at a time. A full refresh also works",
			source.name, ErrRowsChanged, plan.RefreshNewDataOnly)
	}
	if len(from) == 0 {
		// The graph may change a batch in place.
		batch.Rows = slices.Clone(source.rows)
	}
	return batch, nil
}

// SampleRead implements plan.SampleSource: the first rows, at most maxRows
// of them and about maxBytes, but at least one.
func (source *Source) SampleRead(_ context.Context, maxRows int, maxBytes int64) (plan.SampleResult, error) {
	result := plan.SampleResult{Batch: plan.Batch{Schema: source.schema}}
	for index, change := range source.rows {
		size := int64(len(change.Row.Encoding()))
		if index >= maxRows || index > 0 && result.Bytes+size > maxBytes {
			result.Truncated = true
			break
		}
		result.Batch.Rows = append(result.Batch.Rows, change)
		result.Bytes += size
	}
	return result, nil
}
