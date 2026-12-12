package storagebytes

import (
	"bytes"
	"context"
	"fmt"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// Sample is the rows a shape stores, one batch per commit, as the real
// pipeline wrote them: the batch of a commit is what that commit's data
// file holds. It is the input a codec benchmark should measure, because
// it carries the real kinds, the real value sets and, for the CDC shape,
// the real mix of insertions and retractions.
type Sample struct {
	Shape   string
	Table   string
	Schema  *row.Schema
	Batches []zset.Batch[row.Row]
}

// Changes is the number of changes in every batch.
func (sample Sample) Changes() int {
	total := 0
	for _, batch := range sample.Batches {
		total += len(batch)
	}
	return total
}

// SampleTable names the table each shape is sampled from: the one whose
// rows the shape is about.
func SampleTable(shape string) (string, error) {
	switch shape {
	case Narrow:
		return "events", nil
	case Wide:
		return "page_views", nil
	case CDC:
		return "users", nil
	}
	return "", fmt.Errorf("unknown shape %q", shape)
}

// Take runs a shape's pipeline and reads one of its tables back, commit
// by commit. The run stores nothing outside this process.
func Take(ctx context.Context, opts Options) (Sample, error) {
	name, err := SampleTable(opts.Shape)
	if err != nil {
		return Sample{}, err
	}
	run := &lakeRun{opts: opts, landing: storage.NewMem(), lake: storage.NewMem()}
	users := opts.Users
	if users == 0 {
		users = max(opts.Rows/20, 1)
	}
	pipeline, err := run.pipeline()
	if err != nil {
		return Sample{}, err
	}
	engineUnderTest := engine.New(
		engine.Checkpoints(lakeScheme+"://checkpoints"),
		engine.Logger(quiet),
		engine.Retries(0),
		engine.WithOpener(run.opener()),
	)
	defer engineUnderTest.Stop(context.WithoutCancel(ctx))
	if err := engineUnderTest.Add(pipeline, engine.Triggered()); err != nil {
		return Sample{}, err
	}
	for epoch := range opts.Epochs {
		firstRow := epoch * opts.Rows / opts.Epochs
		pastRow := (epoch + 1) * opts.Rows / opts.Epochs
		if pastRow <= firstRow {
			continue
		}
		var file bytes.Buffer
		if err := writeShape(&file, opts.Shape, firstRow, pastRow, users); err != nil {
			return Sample{}, err
		}
		key := fmt.Sprintf("part-%06d.jsonl", epoch)
		if err := run.landing.Put(ctx, key, bytes.NewReader(file.Bytes())); err != nil {
			return Sample{}, err
		}
		if _, err := engineUnderTest.RunPipeline(ctx, pipelineName, engine.RunOptions{Cause: "storagebytes"}); err != nil {
			return Sample{}, fmt.Errorf("epoch %d of %d: %w", epoch+1, opts.Epochs, err)
		}
	}

	ctx = storage.WithOpener(ctx, run.opener())
	source := table.Rows(name, pipeline.TableLocation(name), table.MaxCommitsPerEpoch(1))
	out := Sample{Shape: opts.Shape, Table: name}
	var offset []byte
	for {
		next, err := source.Latest(ctx, offset)
		if err != nil {
			return Sample{}, err
		}
		if bytes.Equal(next, offset) {
			break
		}
		batch, err := source.Read(ctx, offset, next)
		if err != nil {
			return Sample{}, err
		}
		if len(batch.Rows) > 0 {
			out.Batches = append(out.Batches, batch.Rows)
			out.Schema = batch.Schema
		}
		offset = next
	}
	if out.Schema == nil {
		out.Schema, _ = schemaOf(ctx, pipeline, name)
	}
	return out, nil
}

func schemaOf(ctx context.Context, pipeline *stream.Pipeline, name string) (*row.Schema, error) {
	schema, _, err := table.RowSnapshot(ctx, pipeline.TableLocation(name))
	return schema, err
}
