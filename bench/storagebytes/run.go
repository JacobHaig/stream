package storagebytes

import (
	"bytes"
	"compress/flate"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"strings"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// The URL schemes of a run. They reach this run's buckets only, through
// engine.WithOpener, so nothing is registered process-wide.
const (
	landingScheme = "sbland"
	lakeScheme    = "sblake"
	pipelineName  = "storagebytes"
)

var quiet = slog.New(slog.DiscardHandler)

// Options configures one run.
type Options struct {
	Shape string
	Rows  int // input rows, spread over Epochs files
	// Epochs is how many epochs the rows arrive in. One file arrives per
	// epoch, so a run also shows what each commit costs beside the rows.
	Epochs int
	// Users is the number of distinct keys in the data. Zero takes a
	// twentieth of Rows, which keeps the keyed state a sensible size.
	Users int
}

// Part is what one kind of stored object costs.
type Part struct {
	Name    string  `json:"name"`
	Objects int     `json:"objects"`
	Bytes   int64   `json:"bytes"`
	PerRow  float64 `json:"bytes_per_row"`
	// Packed is what the same objects take through compress/flate at
	// level 6, each on its own. It is not what is stored; it is the
	// headroom a general-purpose compressor would still find, which
	// says whether a part is worth encoding better.
	Packed       int64   `json:"packed_bytes"`
	PackedPerRow float64 `json:"packed_bytes_per_row"`
}

// TableBytes is what one table's own files cost. Changes is the number
// of changes its data files hold, which is more than its live rows when
// an incremental view retracts and replaces rows.
type TableBytes struct {
	Name           string  `json:"name"`
	LiveRows       int64   `json:"live_rows"`
	Changes        int64   `json:"changes"`
	DataBytes      int64   `json:"data_bytes"`
	BytesPerChange float64 `json:"bytes_per_change"`
}

// Result is what one run stored.
type Result struct {
	Shape  string `json:"shape"`
	Rows   int64  `json:"rows_in"`
	Epochs int    `json:"epochs"`
	// InputBytes is the size of the JSON Lines the run read, for scale.
	InputBytes int64  `json:"input_bytes"`
	Parts      []Part `json:"parts"`
	Total      Part   `json:"total"`
	// Tables is what each table the run built cost on its own.
	Tables []TableBytes `json:"tables"`
}

// The part names, in report order.
const (
	PartData      = "table data files"
	PartLog       = "table commit log"
	PartEpoch     = "checkpoint epoch records"
	PartManifest  = "  of which inline state"
	PartState     = "state snapshot files"
	PartEventLog  = "engine event log"
	PartOtherKeys = "other checkpoint keys"
)

// Run builds the shape's pipeline over generated input, runs it epoch by
// epoch, and reports what the lake holds at the end.
func Run(ctx context.Context, opts Options) (Result, error) {
	if opts.Rows < 1 || opts.Epochs < 1 {
		return Result{}, fmt.Errorf("storagebytes: %d rows in %d epochs: both must be above zero", opts.Rows, opts.Epochs)
	}
	users := opts.Users
	if users == 0 {
		users = max(opts.Rows/20, 1)
	}
	run := &lakeRun{opts: opts, landing: storage.NewMem(), lake: storage.NewMem()}
	result := Result{Shape: opts.Shape, Epochs: opts.Epochs}

	pipeline, err := run.pipeline()
	if err != nil {
		return Result{}, err
	}
	engineUnderTest := engine.New(
		engine.Checkpoints(lakeScheme+"://checkpoints"),
		engine.Logger(quiet),
		engine.Retries(0),
		engine.WithOpener(run.opener()),
	)
	defer engineUnderTest.Stop(context.WithoutCancel(ctx))
	if err := engineUnderTest.Add(pipeline, engine.Triggered()); err != nil {
		return Result{}, err
	}
	for epoch := range opts.Epochs {
		firstRow := epoch * opts.Rows / opts.Epochs
		pastRow := (epoch + 1) * opts.Rows / opts.Epochs
		if pastRow <= firstRow {
			continue
		}
		var file bytes.Buffer
		if err := writeShape(&file, opts.Shape, firstRow, pastRow, users); err != nil {
			return Result{}, err
		}
		result.InputBytes += int64(file.Len())
		result.Rows += int64(pastRow - firstRow)
		key := fmt.Sprintf("part-%06d.jsonl", epoch)
		if err := run.landing.Put(ctx, key, bytes.NewReader(file.Bytes())); err != nil {
			return Result{}, err
		}
		if _, err := engineUnderTest.RunPipeline(ctx, pipelineName, engine.RunOptions{Cause: "storagebytes"}); err != nil {
			return Result{}, fmt.Errorf("epoch %d of %d: %w", epoch+1, opts.Epochs, err)
		}
	}
	if err := run.tally(ctx, &result); err != nil {
		return Result{}, err
	}
	for _, name := range run.tables() {
		each, err := tableBytes(ctx, run.opener(), name, pipeline.TableLocation(name))
		if err != nil {
			return Result{}, err
		}
		result.Tables = append(result.Tables, each)
	}
	return result, nil
}

// lakeRun holds the buckets of one run.
type lakeRun struct {
	opts    Options
	landing *storage.Mem
	lake    *storage.Mem
}

// opener maps this run's two schemes to its buckets and leaves every
// other URL alone.
func (run *lakeRun) opener() storage.Opener {
	return func(ctx context.Context, raw string) (storage.Bucket, error) {
		parsed, err := url.Parse(raw)
		if err == nil {
			switch parsed.Scheme {
			case landingScheme:
				return run.landing, nil
			case lakeScheme:
				return storage.Sub(run.lake, strings.Trim(parsed.Host+parsed.Path, "/"))
			}
		}
		return storage.Open(ctx, raw)
	}
}

// tables names the tables the shape's pipeline builds.
func (run *lakeRun) tables() []string {
	switch run.opts.Shape {
	case Narrow:
		return []string{"events", "per_user"}
	case Wide:
		return []string{"page_views", "per_page"}
	default:
		return []string{"user_changes", "users"}
	}
}

// pipeline builds the shape's pipeline: a streaming table over the
// generated files, and one stateful table over it, so the run stores
// operator state as well as rows.
func (run *lakeRun) pipeline() (*stream.Pipeline, error) {
	pipeline := stream.NewPipeline(pipelineName, stream.Storage(lakeScheme+"://tables"))
	source := pipeline.ReadFiles("landing", landingScheme+"://landing", stream.JSON,
		stream.MaxFilesPerEpoch(0), stream.MaxBytesPerEpoch(0))
	switch run.opts.Shape {
	case Narrow:
		events := pipeline.StreamingTable("events", source)
		pipeline.MaterializedView("per_user", events.GroupBy("user_id").Agg(
			stream.Count().As("events"), stream.Sum("latency_ms").As("latency")))
	case Wide:
		views := pipeline.StreamingTable("page_views", source)
		pipeline.MaterializedView("per_page", views.GroupBy("page", "device").Agg(
			stream.Count().As("views"), stream.Sum("latency_ms").As("latency")))
	case CDC:
		changes := pipeline.StreamingTable("user_changes", source)
		pipeline.AutoCDC("users", changes,
			stream.Keys("id"), stream.SequenceBy("seq"),
			stream.DeleteWhen("op = 'delete'"), stream.Except("op", "seq"))
	default:
		return nil, fmt.Errorf("unknown shape %q", run.opts.Shape)
	}
	return pipeline, nil
}

// tally fills in the parts from what the lake holds.
func (run *lakeRun) tally(ctx context.Context, result *Result) error {
	parts := map[string]*Part{}
	add := func(name string, size, packed int64) {
		part := parts[name]
		if part == nil {
			part = &Part{Name: name}
			parts[name] = part
		}
		part.Objects++
		part.Bytes += size
		part.Packed += packed
	}
	var manifestBytes int64
	for info, err := range run.lake.List(ctx, "") {
		if err != nil {
			return err
		}
		key := info.Key
		packed, err := packedSize(ctx, run.lake, key)
		if err != nil {
			return err
		}
		switch {
		case strings.HasPrefix(key, "tables/") && strings.Contains(key, "/data/"):
			add(PartData, info.Size, packed)
		case strings.HasPrefix(key, "tables/") && strings.Contains(key, "/_log/"):
			add(PartLog, info.Size, packed)
		case strings.Contains(key, "/state/nodes/"):
			add(PartState, info.Size, packed)
		case strings.Contains(key, "/commits/"), strings.Contains(key, "/offsets/"):
			add(PartEpoch, info.Size, packed)
			if strings.Contains(key, "/commits/") {
				inline, err := manifestSize(ctx, run.lake, key)
				if err != nil {
					return err
				}
				manifestBytes += inline
			}
		case strings.Contains(key, "/events/"):
			add(PartEventLog, info.Size, packed)
		default:
			add(PartOtherKeys, info.Size, packed)
		}
	}
	if parts[PartEpoch] != nil {
		parts[PartManifest] = &Part{Name: PartManifest, Objects: parts[PartEpoch].Objects, Bytes: manifestBytes}
	}
	order := []string{PartData, PartLog, PartEpoch, PartManifest, PartState, PartEventLog, PartOtherKeys}
	rows := float64(max(result.Rows, 1))
	for _, name := range order {
		part := parts[name]
		if part == nil {
			continue
		}
		part.PerRow = float64(part.Bytes) / rows
		part.PackedPerRow = float64(part.Packed) / rows
		result.Parts = append(result.Parts, *part)
		// The inline state is counted inside the epoch records, so it
		// does not go into the total a second time.
		if name != PartManifest {
			result.Total.Objects += part.Objects
			result.Total.Bytes += part.Bytes
			result.Total.Packed += part.Packed
		}
	}
	result.Total.Name = "total"
	result.Total.PerRow = float64(result.Total.Bytes) / rows
	result.Total.PackedPerRow = float64(result.Total.Packed) / rows
	return nil
}

// packedSize is what one stored object takes through compress/flate at
// level 6. Nothing stores it; it only says how much repetition the
// object still holds.
func packedSize(ctx context.Context, bucket storage.Bucket, key string) (int64, error) {
	reader, err := bucket.Open(ctx, key)
	if err != nil {
		return 0, err
	}
	defer reader.Close()
	var counted countingWriter
	packer, err := flate.NewWriter(&counted, 6)
	if err != nil {
		return 0, err
	}
	if _, err := io.Copy(packer, reader); err != nil {
		return 0, err
	}
	if err := packer.Close(); err != nil {
		return 0, err
	}
	return counted.total, nil
}

// countingWriter counts what is written to it and keeps nothing.
type countingWriter struct{ total int64 }

func (counted *countingWriter) Write(data []byte) (int, error) {
	counted.total += int64(len(data))
	return len(data), nil
}

// manifestSize is how many bytes of a commit record are the state
// manifest that rides in it (0 when it carries none).
func manifestSize(ctx context.Context, bucket storage.Bucket, key string) (int64, error) {
	reader, err := bucket.Open(ctx, key)
	if err != nil {
		return 0, err
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		return 0, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return 0, fmt.Errorf("commit record %s: %w", key, err)
	}
	return int64(len(fields["state"])), nil
}

// tableBytes is what one table's data files hold and cost. The changes
// and the bytes come from the commit log, which records both exactly,
// so a data file is never read twice to weigh it.
func tableBytes(ctx context.Context, opener storage.Opener, name, location string) (TableBytes, error) {
	ctx = storage.WithOpener(ctx, opener)
	snapshot, err := stream.ReadSnapshot(ctx, location)
	if err != nil {
		return TableBytes{}, err
	}
	commits, err := table.Log(ctx, location)
	if err != nil {
		return TableBytes{}, err
	}
	out := TableBytes{Name: name, LiveRows: int64(len(snapshot.Rows))}
	for _, commit := range commits {
		for _, added := range commit.Adds {
			out.Changes += added.Rows
			out.DataBytes += added.Bytes
		}
	}
	out.BytesPerChange = float64(out.DataBytes) / float64(max(out.Changes, 1))
	return out, nil
}
