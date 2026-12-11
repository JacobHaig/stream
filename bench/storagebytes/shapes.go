// Package storagebytes measures what a pipeline run stores: the bytes of
// the table data files, of the table commit log, of the checkpoint
// records and of the operator state snapshots, each divided by the rows
// that went in.
//
// Nothing touches the file system. The input rows come from the
// deterministic generator of bench/gen and are put in an in-memory
// bucket; the tables and the checkpoints go in another one. So the
// numbers are exact, they do not depend on the machine, and they do not
// need the benchmark lock.
package storagebytes

import (
	"bufio"
	"fmt"
	"io"
	"slices"
	"strconv"
	"time"

	"github.com/uhstray-io/stream/bench/gen"
)

// The shapes. Each names a row shape and the pipeline built over it.
const (
	// Narrow is four integer columns: two ids, a latency and a
	// timestamp in milliseconds. It is the cheapest row the format can
	// be asked to store, so it shows the per-row overhead on its own.
	Narrow = "narrow"
	// Wide is eleven columns of a page-view event, mostly short strings
	// drawn from small value sets, with two floats and a timestamp.
	Wide = "wide"
	// CDC is user change events (id, name, country, tier, op, seq) run
	// through AUTO CDC, so the run also builds the state of a keyed
	// operator over every user.
	CDC = "cdc"
)

// All lists the shapes in report order.
var All = []string{Narrow, Wide, CDC}

// Pick resolves the -shape flag: a shape name, or "all".
func Pick(name string) ([]string, error) {
	if name == "all" {
		return All, nil
	}
	if slices.Contains(All, name) {
		return []string{name}, nil
	}
	return nil, fmt.Errorf("unknown shape %q: one of all, %s", name, joinNames(All))
}

func joinNames(names []string) string {
	out := ""
	for index, name := range names {
		if index > 0 {
			out += ", "
		}
		out += name
	}
	return out
}

// writeShape writes rows [firstRow, pastRow) of a shape as one JSON
// Lines file. The rows are a pure function of the row index, so the
// same range always gives the same bytes.
func writeShape(dst io.Writer, shape string, firstRow, pastRow int, users int) error {
	out := bufio.NewWriterSize(dst, 256<<10)
	views := gen.DefaultPageViews(users)
	var line []byte
	for index := firstRow; index < pastRow; index++ {
		switch shape {
		case Narrow:
			line = appendNarrow(line[:0], views.At(index), index)
		case Wide:
			line = views.At(index).AppendJSON(line[:0], true)
		case CDC:
			line = appendChange(line[:0], views.At(index), index, users)
		default:
			return fmt.Errorf("unknown shape %q", shape)
		}
		if _, err := out.Write(line); err != nil {
			return err
		}
	}
	return out.Flush()
}

// appendNarrow writes one narrow row: four integers, no strings.
func appendNarrow(dst []byte, view gen.PageView, index int) []byte {
	dst = append(dst, `{"event_id":`...)
	dst = strconv.AppendInt(dst, int64(index), 10)
	dst = append(dst, `,"user_id":`...)
	dst = strconv.AppendInt(dst, view.UserID, 10)
	dst = append(dst, `,"latency_ms":`...)
	dst = strconv.AppendInt(dst, view.LatencyMS, 10)
	dst = append(dst, `,"ts_ms":`...)
	dst = strconv.AppendInt(dst, view.TS.UnixMilli(), 10)
	return append(dst, "}\n"...)
}

// appendChange writes one user change event: the shape AUTO CDC reads.
// Every fiftieth change is a delete, so the state keeps shrinking and
// growing instead of only growing.
func appendChange(dst []byte, view gen.PageView, index, users int) []byte {
	operation := "upsert"
	if index%50 == 49 {
		operation = "delete"
	}
	userID := 1 + int64(index%max(users, 1))
	dst = append(dst, `{"id":`...)
	dst = strconv.AppendInt(dst, userID, 10)
	dst = append(dst, `,"name":"user-`...)
	dst = strconv.AppendInt(dst, userID, 10)
	dst = append(dst, `","country":"`...)
	dst = append(dst, view.Country...)
	dst = append(dst, `","tier":"`...)
	dst = append(dst, gen.Tiers[int(userID)%len(gen.Tiers)]...)
	dst = append(dst, `","updated_at":"`...)
	dst = view.TS.AppendFormat(dst, time.RFC3339)
	dst = append(dst, `","op":"`...)
	dst = append(dst, operation...)
	dst = append(dst, `","seq":`...)
	dst = strconv.AppendInt(dst, int64(index), 10)
	return append(dst, "}\n"...)
}
