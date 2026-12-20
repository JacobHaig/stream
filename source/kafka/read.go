package kafka

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// entry is one record as a row, with the payload bytes it counts for.
type entry struct {
	value row.Row
	size  int64
}

func (item entry) change() zset.Change[row.Row] {
	return zset.Change[row.Row]{Row: item.value, Weight: 1}
}

// readAhead holds the records Latest read to measure an epoch, so the Read
// of that epoch does not fetch them again. Each partition has one run of
// records from a first offset on, with no gap. The records belong to the
// topic with the identity they were read under.
type readAhead struct {
	identity string
	runs     map[int32]readRun
}

type readRun struct {
	first   int64
	entries []entry
}

// keep stores the run of a partition, in place of the one before.
func (src *source) keep(identity string, partition int32, first int64, entries []entry) {
	src.lock.Lock()
	defer src.lock.Unlock()
	if src.ahead.identity != identity {
		src.ahead = readAhead{identity: identity}
	}
	if src.ahead.runs == nil {
		src.ahead.runs = map[int32]readRun{}
	}
	if len(entries) == 0 {
		delete(src.ahead.runs, partition)
		return
	}
	src.ahead.runs[partition] = readRun{first, entries}
}

// held returns the records read ahead for a partition from next on, below
// until. The slice is never changed after keep, so it is safe to use
// without the lock.
func (src *source) held(identity string, partition int32, next, until int64) []entry {
	src.lock.Lock()
	defer src.lock.Unlock()
	run, found := src.ahead.runs[partition]
	if src.ahead.identity != identity || !found || next < run.first || next >= run.first+int64(len(run.entries)) {
		return nil
	}
	return run.entries[next-run.first : min(until, run.first+int64(len(run.entries)))-run.first]
}

// shares splits limit records between the partitions with records
// available: the partition with the fewest takes all it has or an equal
// share of what is left, then the next, so nothing is left over that
// another partition could use. With limit at least the partition count,
// each partition with records gets one or more.
func shares(available []int64, limit int64) []int64 {
	var order []int
	for index, count := range available {
		if count > 0 {
			order = append(order, index)
		}
	}
	slices.SortStableFunc(order, func(one, two int) int { return cmp.Compare(available[one], available[two]) })
	given := make([]int64, len(available))
	for rank, index := range order {
		given[index] = min(available[index], limit/int64(len(order)-rank))
		limit -= given[index]
	}
	return given
}

// startOf returns where a partition's next epoch starts.
func startOf(start checkpoint, index int, part position) int64 {
	if index < len(start.Partitions) {
		return start.Partitions[index].Next
	}
	return part.First
}

// measure cuts each partition's planned records where their bytes reach
// its share of MaxBytes, and keeps the records it read for Read. A
// partition takes an equal share of the bytes the partitions before it
// left, and always at least one record, so every epoch moves on.
func (src *source) measure(ctx context.Context, client *kgo.Client, info metadata, start checkpoint, end *checkpoint) error {
	busy := 0
	for index, part := range end.Partitions {
		if part.Next > startOf(start, index, part) {
			busy++
		}
	}
	left := src.settings.MaxBytes
	for index := range end.Partitions {
		part := &end.Partitions[index]
		first := startOf(start, index, *part)
		if part.Next == first {
			src.keep(info.identity(), int32(index), first, nil)
			continue
		}
		share := left / int64(busy)
		busy--
		var used int64
		var kept []entry
		err := src.partition(ctx, client, info, int32(index), first, part.Next, -1, func(item entry) bool {
			if len(kept) > 0 && used+item.size > share {
				return false
			}
			used += item.size
			kept = append(kept, item)
			return true
		})
		if err != nil {
			return err
		}
		part.Next = first + int64(len(kept))
		left -= used
		src.keep(info.identity(), int32(index), first, kept)
	}
	return nil
}

// scan reads every record of the span, partition by partition, in offset
// order, and gives each to visit.
func (src *source) scan(ctx context.Context, span checkpoint, visit func(entry) error) error {
	client, done, err := src.connect(ctx)
	if err != nil {
		return err
	}
	defer done()
	info, err := src.metadata(ctx, client)
	if err != nil {
		return err
	}
	if info.identity() != span.Identity || len(info.leaders) < len(span.Partitions) {
		return lostRange
	}
	for index, part := range span.Partitions {
		var visitErr error
		err := src.partition(ctx, client, info, int32(index), part.First, part.Next, -1, func(item entry) bool {
			visitErr = visit(item)
			return visitErr == nil
		})
		if err != nil {
			return err
		}
		if visitErr != nil {
			return visitErr
		}
	}
	return nil
}

// partition reads the records of one partition in [next, until) in order
// and gives each to visit, which returns false to stop. Records Latest
// read ahead come from memory. budget, when not negative, bounds the bytes
// of one fetch.
func (src *source) partition(ctx context.Context, client *kgo.Client, info metadata, index int32, next, until, budget int64, visit func(entry) bool) error {
	identity := info.identity()
	for next < until {
		if err := ctx.Err(); err != nil {
			return err
		}
		if held := src.held(identity, index, next, until); len(held) > 0 {
			for _, item := range held {
				if !visit(item) {
					return nil
				}
			}
			next += int64(len(held))
			continue
		}
		records, err := info.fetch(ctx, client, index, next, until, budget)
		if err != nil {
			return err
		}
		for record, decodeErr := range records {
			if err := ctx.Err(); err != nil {
				return err
			}
			if decodeErr != nil {
				return decodeErr
			}
			item, err := src.entry(index, next, record)
			if err != nil {
				return err
			}
			if !visit(item) {
				return nil
			}
			next++
			if next == until {
				break
			}
		}
	}
	return nil
}

// entry checks one record and makes its row.
func (src *source) entry(index int32, next int64, record *kgo.Record) (entry, error) {
	if record.Offset != next || record.Attrs.IsTransactional() || record.Attrs.IsControl() {
		return entry{}, fmt.Errorf("kafka: expected contiguous non-transactional data at partition %d offset %d", index, next)
	}
	size := int64(len(record.Key) + len(record.Value))
	valid := utf8.Valid(record.Key) && utf8.Valid(record.Value)
	if src.settings.Headers {
		for _, header := range record.Headers {
			size += int64(len(header.Key) + len(header.Value))
			valid = valid && utf8.ValidString(header.Key) && utf8.Valid(header.Value)
		}
	}
	if size > recordBytes || !valid {
		return entry{}, fmt.Errorf("kafka: partition %d offset %d requires UTF-8 keys, values and headers totaling at most %d bytes", index, next, recordBytes)
	}
	values := []row.Value{row.String(src.topic), row.Int(int64(index)), row.Int(next), textValue(record.Key), textValue(record.Value), row.Timestamp(record.Timestamp)}
	if src.settings.Headers {
		values = append(values, row.String(headersText(record.Headers)))
	}
	return entry{row.Make(values...), size}, nil
}

func textValue(value []byte) row.Value {
	if value == nil {
		return row.Null()
	}
	return row.String(string(value))
}

// headersText writes the headers as a JSON array of key and value objects,
// in the record's order. A header without a value has a null value.
func headersText(headers []kgo.RecordHeader) string {
	var text bytes.Buffer
	encoder := json.NewEncoder(&text)
	encoder.SetEscapeHTML(false)
	text.WriteByte('[')
	for index, header := range headers {
		if index > 0 {
			text.WriteByte(',')
		}
		text.WriteString(`{"key":`)
		encoder.Encode(header.Key)
		text.Truncate(text.Len() - 1) // Encode ends with a new line
		text.WriteString(`,"value":`)
		if header.Value == nil {
			text.WriteString("null")
		} else {
			encoder.Encode(string(header.Value))
			text.Truncate(text.Len() - 1)
		}
		text.WriteByte('}')
	}
	text.WriteByte(']')
	return text.String()
}
