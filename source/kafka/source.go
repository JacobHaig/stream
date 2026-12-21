package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// recordBytes bounds the key, value and header bytes of one record.
const recordBytes = 128 << 10

// idleClose is how long the source keeps its client after the last use.
// A source has no Close, so this is what frees the client of a source the
// engine no longer uses.
const idleClose = time.Minute

// The columns every record has, in order. includeHeaders adds headers.
var columns = []row.Column{
	{Name: "topic", Kind: row.KindString},
	{Name: "partition", Kind: row.KindInt},
	{Name: "offset", Kind: row.KindInt},
	{Name: "key", Kind: row.KindString, Nullable: true},
	{Name: "value", Kind: row.KindString, Nullable: true},
	{Name: "timestamp", Kind: row.KindTimestamp},
}

var (
	schema            = row.MustSchema(columns...)
	schemaWithHeaders = row.MustSchema(append(columns[:len(columns):len(columns)], row.Column{Name: "headers", Kind: row.KindString})...)
)

var topicName = regexp.MustCompile("^[a-zA-Z0-9._-]{1,249}$")

type source struct {
	name, profile, topic string
	settings             Settings
	opts                 []kgo.Opt

	lock sync.Mutex // guards the fields below
	// client is shared by every check and read, made on first use and
	// closed after idleClose without one.
	client *kgo.Client
	users  int
	idle   *time.Timer
	// ahead holds what Latest read to measure an epoch, for Read.
	ahead readAhead
}

// New binds a single topic to a server profile. Schema discovery is offline.
// A zero Settings takes the defaults.
func New(name, connection, topic string, settings Settings) (plan.Source, error) {
	if strings.TrimSpace(name) == "" {
		return nil, errors.New("kafka: missing source name")
	}
	if !topicName.MatchString(topic) || topic == "." || topic == ".." || strings.HasPrefix(topic, "__") {
		return nil, errors.New("kafka: invalid or internal topic")
	}
	settings, err := settings.withDefaults()
	if err != nil {
		return nil, err
	}
	opts, err := options(connection)
	if err != nil {
		return nil, err
	}
	return &source{name: name, profile: strings.ToLower(connection), topic: topic, settings: settings, opts: opts}, nil
}

var (
	_ plan.Source        = (*source)(nil)
	_ plan.ChunkedSource = (*source)(nil)
)

func (src *source) Name() string { return src.name }
func (src *source) Kind() string { return "kafka" }
func (src *source) Path() string { return src.profile + "/" + src.topic }

// String is part of the plan fingerprint. The epoch bounds change how
// the records are cut into epochs, not which rows a table holds, so they
// are not in it. The headers column is.
func (src *source) String() string {
	if src.settings.Headers {
		return src.offsetsOf() + "?headers"
	}
	return src.offsetsOf()
}

// offsetsOf names the source in its offsets. It leaves out every option, so
// a change to one keeps the offsets.
func (src *source) offsetsOf() string { return "kafka/v2/" + src.Path() }

func (src *source) Schema(ctx context.Context) (*row.Schema, error) {
	return src.rowSchema(), ctx.Err()
}

func (src *source) rowSchema() *row.Schema {
	if src.settings.Headers {
		return schemaWithHeaders
	}
	return schema
}

// Partitions are indexed by their Kafka partition number. Preserve the
// original low watermark for Read(nil, to), including for new partitions.
type position struct{ First, Next int64 }
type checkpoint struct {
	Version    int
	Source     string
	Identity   string
	Partitions []position
	// Cumulative visible rows. A replay must detect compaction after planning.
	Rows int64
}

var invalidOffset = errors.New("kafka: invalid or incompatible offsets, run a full refresh")
var lostRange = errors.New("kafka: topic replaced or offsets no longer available, check retention and compaction, then run a full refresh")

func (src *source) decode(data []byte) (checkpoint, error) {
	var saved checkpoint
	if len(data) == 0 {
		return saved, nil
	}
	if json.Unmarshal(data, &saved) != nil || saved.Version != 2 || saved.Rows < 0 || saved.Source != src.offsetsOf() || saved.Identity == "" {
		return checkpoint{}, invalidOffset
	}
	// Missing fields must never silently turn into offset zero. Engine
	// checkpoints store the exact bytes returned by Latest.
	encoded, err := json.Marshal(saved)
	if err != nil || !bytes.Equal(data, encoded) || len(saved.Partitions) == 0 || len(saved.Partitions) > maxPartitions {
		return checkpoint{}, invalidOffset
	}
	for _, part := range saved.Partitions {
		if part.First < 0 || part.Next < part.First {
			return checkpoint{}, invalidOffset
		}
	}
	return saved, nil
}

// span returns the records in (from, until]: each partition from the end of
// from to the end of until.
func (src *source) span(from, until []byte) (checkpoint, error) {
	start, err := src.decode(from)
	if err != nil {
		return checkpoint{}, err
	}
	end, err := src.decode(until)
	if err != nil {
		return checkpoint{}, err
	}
	if len(start.Partitions) > len(end.Partitions) || len(from) > 0 && start.Identity != end.Identity {
		return checkpoint{}, invalidOffset
	}
	if end.Rows < start.Rows {
		return checkpoint{}, invalidOffset
	}
	end.Rows -= start.Rows
	for index, prev := range start.Partitions {
		part := &end.Partitions[index]
		if prev.First != part.First || prev.Next > part.Next {
			return checkpoint{}, invalidOffset
		}
		part.First = prev.Next
	}
	return end, nil
}

// connect returns the shared client and a function to call when done.
func (src *source) connect(ctx context.Context) (*kgo.Client, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	src.lock.Lock()
	defer src.lock.Unlock()
	if src.client == nil {
		client, err := kgo.NewClient(src.opts...)
		if err != nil {
			return nil, nil, errors.New("kafka: invalid client configuration")
		}
		src.client = client
	}
	if src.idle != nil {
		src.idle.Stop()
	}
	src.users++
	return src.client, src.release, nil
}

func (src *source) release() {
	src.lock.Lock()
	defer src.lock.Unlock()
	src.users--
	if src.users > 0 {
		return
	}
	if src.idle == nil {
		src.idle = time.AfterFunc(idleClose, src.closeIdle)
		return
	}
	src.idle.Reset(idleClose)
}

// closeIdle closes the client, and forgets what Latest read ahead, once
// nothing has used them for idleClose.
func (src *source) closeIdle() {
	src.lock.Lock()
	defer src.lock.Unlock()
	if src.users > 0 || src.client == nil {
		return
	}
	src.client.Close()
	src.client = nil
	src.ahead = readAhead{}
}

// Latest plans the next epoch: up to MaxRecords records, shared between
// the partitions with new records, then cut where the records' bytes
// reach MaxBytes. To know the bytes it reads the records, and keeps them
// for the Read of the same range.
func (src *source) Latest(ctx context.Context, from []byte) ([]byte, error) {
	start, err := src.decode(from)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	client, done, err := src.connect(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	end, info, changed, _, err := src.planRange(ctx, client, start, src.settings.MaxRecords)
	if err != nil {
		return nil, err
	}
	if !changed {
		return from, nil
	}
	if err := src.measure(ctx, client, info, start, &end); err != nil {
		return nil, err
	}
	return json.Marshal(end)
}

// Read returns the records in (from, until] in one batch.
func (src *source) Read(ctx context.Context, from, until []byte) (plan.Batch, error) {
	span, err := src.span(from, until)
	if err != nil {
		return plan.Batch{}, err
	}
	batch := plan.Batch{Schema: src.rowSchema()}
	if len(until) == 0 {
		return batch, ctx.Err()
	}
	err = src.scan(ctx, span, func(item entry) error {
		batch.Rows = append(batch.Rows, item.change())
		return nil
	})
	if err != nil {
		return plan.Batch{}, err
	}
	return batch, nil
}

// ReadsInPieces implements plan.ChunkedSource: a range of more records than
// one epoch may hold, such as the whole topic for a recompute, is read in
// pieces.
func (src *source) ReadsInPieces(_ context.Context, from, upto []byte) (bool, error) {
	span, err := src.span(from, upto)
	if err != nil {
		return false, err
	}
	var records int64
	for _, part := range span.Partitions {
		records += part.Next - part.First
	}
	return records > src.settings.MaxRecords, nil
}

// ReadChunked implements plan.ChunkedSource. Each piece ends at MaxRecords
// records or once it holds MaxBytes, so the same range with the same
// settings is cut in the same places.
func (src *source) ReadChunked(ctx context.Context, from, upto []byte, each func(plan.Batch) error) error {
	span, err := src.span(from, upto)
	if err != nil {
		return err
	}
	piece := plan.Batch{Schema: src.rowSchema()}
	var held int64
	given := false
	if len(upto) > 0 {
		err = src.scan(ctx, span, func(item entry) error {
			piece.Rows = append(piece.Rows, item.change())
			held += item.size
			if int64(len(piece.Rows)) < src.settings.MaxRecords && held < src.settings.MaxBytes {
				return nil
			}
			full := piece
			piece, held, given = plan.Batch{Schema: src.rowSchema()}, 0, true
			return each(full)
		})
		if err != nil {
			return err
		}
	}
	if given && len(piece.Rows) == 0 {
		return nil
	}
	return each(piece)
}

// SampleRead reads a prefix of the first epoch within the caller's limits.
func (src *source) SampleRead(ctx context.Context, maxRows int, maxBytes int64) (plan.SampleResult, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	client, done, err := src.connect(ctx)
	if err != nil {
		return plan.SampleResult{}, err
	}
	defer done()
	end, info, _, more, err := src.planRange(ctx, client, checkpoint{}, src.settings.MaxRecords)
	if err != nil {
		return plan.SampleResult{}, err
	}
	maxRows, maxBytes = max(0, maxRows), max(0, maxBytes)
	result := plan.SampleResult{Batch: plan.Batch{Schema: src.rowSchema()}, Truncated: more}
	for index, part := range end.Partitions {
		if part.First == part.Next {
			continue
		}
		if len(result.Batch.Rows) == maxRows || result.Bytes == maxBytes {
			result.Truncated = true
			break
		}

		full := false
		err := src.partition(ctx, client, info, int32(index), part.First, part.Next, maxBytes-result.Bytes, func(item entry) bool {
			if item.size > maxBytes-result.Bytes {
				full = true
				return false
			}
			result.Batch.Rows = append(result.Batch.Rows, item.change())
			result.Bytes += item.size
			// Stop at the limit without decoding the record after it.
			if len(result.Batch.Rows) == maxRows || result.Bytes == maxBytes {
				full = item.offset+1 < part.Next
				return false
			}
			return true
		})
		if err != nil {
			return plan.SampleResult{}, err
		}
		if full {
			result.Truncated = true
			break
		}
	}
	return result, nil
}
