package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

const (
	epochRows   = 1024
	recordBytes = 128 << 10
)

var schema = row.MustSchema(
	row.Column{Name: "topic", Kind: row.KindString},
	row.Column{Name: "partition", Kind: row.KindInt},
	row.Column{Name: "offset", Kind: row.KindInt},
	row.Column{Name: "key", Kind: row.KindString, Nullable: true},
	row.Column{Name: "value", Kind: row.KindString, Nullable: true},
)

var topicName = regexp.MustCompile("^[a-zA-Z0-9._-]{1,249}$")

type source struct {
	name, profile, topic string
	opts                 []kgo.Opt
}

// New binds a single topic to a server profile. Schema discovery is offline.
func New(name, connection, topic string) (plan.Source, error) {
	if strings.TrimSpace(name) == "" {
		return nil, errors.New("kafka: missing source name")
	}
	if !topicName.MatchString(topic) || topic == "." || topic == ".." || strings.HasPrefix(topic, "__") {
		return nil, errors.New("kafka: invalid or internal topic")
	}
	opts, err := options(connection)
	if err != nil {
		return nil, err
	}
	return &source{name, strings.ToLower(connection), topic, opts}, nil
}

func (src *source) Name() string                                    { return src.name }
func (src *source) Kind() string                                    { return "kafka" }
func (src *source) Path() string                                    { return src.profile + "/" + src.topic }
func (src *source) String() string                                  { return "kafka/v1/" + src.Path() }
func (src *source) Schema(ctx context.Context) (*row.Schema, error) { return schema, ctx.Err() }

// Partitions are indexed by their Kafka partition number. Preserve the
// original low watermark for Read(nil, to), including for new partitions.
type position struct{ First, Next int64 }
type checkpoint struct {
	Version    int
	Source     string
	Identity   string
	Partitions []position
}

var invalidOffset = errors.New("kafka: invalid or incompatible offsets, run a full refresh")
var lostRange = errors.New("kafka: topic replaced or offsets no longer available, check retention and run a full refresh")

func (src *source) decode(data []byte) (checkpoint, error) {
	var saved checkpoint
	if len(data) == 0 {
		return saved, nil
	}
	if json.Unmarshal(data, &saved) != nil || saved.Version != 1 || saved.Source != src.String() || saved.Identity == "" {
		return checkpoint{}, invalidOffset
	}
	// Missing fields must never silently turn into offset zero. Engine
	// checkpoints store the exact bytes returned by Latest.
	encoded, err := json.Marshal(saved)
	if err != nil || !bytes.Equal(data, encoded) || len(saved.Partitions) == 0 || len(saved.Partitions) > epochRows {
		return checkpoint{}, invalidOffset
	}
	for _, part := range saved.Partitions {
		if part.First < 0 || part.Next < part.First {
			return checkpoint{}, invalidOffset
		}
	}
	return saved, nil
}

func (src *source) connect(ctx context.Context) (*kgo.Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(src.opts...)
	if err != nil {
		return nil, errors.New("kafka: invalid client configuration")
	}
	return client, nil
}

func (src *source) Latest(ctx context.Context, from []byte) ([]byte, error) {
	start, err := src.decode(from)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	client, err := src.connect(ctx)
	if err != nil {
		return nil, err
	}
	defer client.Close()
	end, changed, _, err := src.planRange(ctx, client, start)
	if err != nil {
		return nil, err
	}
	if !changed {
		return from, nil
	}
	return json.Marshal(end)
}

func (src *source) Read(ctx context.Context, from, until []byte) (plan.Batch, error) {
	start, err := src.decode(from)
	if err != nil {
		return plan.Batch{}, err
	}
	end, err := src.decode(until)
	if err != nil {
		return plan.Batch{}, err
	}
	if len(start.Partitions) > len(end.Partitions) || len(from) > 0 && start.Identity != end.Identity {
		return plan.Batch{}, invalidOffset
	}
	if len(until) == 0 {
		return plan.Batch{Schema: schema}, ctx.Err()
	}
	for index, prev := range start.Partitions {
		part := &end.Partitions[index]
		if prev.First != part.First || prev.Next > part.Next {
			return plan.Batch{}, invalidOffset
		}
		part.First = prev.Next
	}
	client, err := src.connect(ctx)
	if err != nil {
		return plan.Batch{}, err
	}
	defer client.Close()
	result, err := src.read(ctx, client, end, -1, -1)
	return result.Batch, err
}

func (src *source) SampleRead(ctx context.Context, maxRows int, maxBytes int64) (plan.SampleResult, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	client, err := src.connect(ctx)
	if err != nil {
		return plan.SampleResult{}, err
	}
	defer client.Close()
	end, _, more, err := src.planRange(ctx, client, checkpoint{})
	if err != nil {
		return plan.SampleResult{}, err
	}
	result, err := src.read(ctx, client, end, max(0, maxRows), max(0, maxBytes))
	result.Truncated = result.Truncated || more
	return result, err
}

func textValue(value []byte) row.Value {
	if value == nil {
		return row.Null()
	}
	return row.String(string(value))
}

func (src *source) read(ctx context.Context, client *kgo.Client, end checkpoint, maxRows int, maxBytes int64) (plan.SampleResult, error) {
	info, err := src.metadata(ctx, client)
	if err != nil {
		return plan.SampleResult{}, err
	}
	if info.identity() != end.Identity || len(info.leaders) < len(end.Partitions) {
		return plan.SampleResult{}, lostRange
	}
	result := plan.SampleResult{Batch: plan.Batch{Schema: schema}}
	for index, part := range end.Partitions {
		for next := part.First; next < part.Next; {
			if maxRows == len(result.Batch.Rows) || maxBytes == result.Bytes {
				result.Truncated = true
				return result, nil
			}
			records, err := info.fetch(ctx, client, int32(index), next, part.Next, maxBytes-result.Bytes)
			if err != nil {
				return plan.SampleResult{}, err
			}
			for record, decodeErr := range records {
				if err := ctx.Err(); err != nil {
					return plan.SampleResult{}, err
				}
				if decodeErr != nil {
					return plan.SampleResult{}, decodeErr
				}
				size := int64(len(record.Key) + len(record.Value))
				if maxBytes >= 0 && size > maxBytes-result.Bytes {
					result.Truncated = true
					return result, nil
				}
				if record.Offset != next || record.Attrs.IsTransactional() || record.Attrs.IsControl() {
					return plan.SampleResult{}, fmt.Errorf("kafka: expected contiguous non-transactional data at partition %d offset %d", index, next)
				}
				if size > recordBytes || !utf8.Valid(record.Key) || !utf8.Valid(record.Value) {
					return plan.SampleResult{}, fmt.Errorf("kafka: partition %d offset %d requires UTF-8 key and value totaling at most %d bytes", index, next, recordBytes)
				}
				value := row.Make(row.String(src.topic), row.Int(int64(index)), row.Int(next), textValue(record.Key), textValue(record.Value))
				result.Batch.Rows = append(result.Batch.Rows, zset.Change[row.Row]{Row: value, Weight: 1})
				result.Bytes += size
				next++
				if next == part.Next || maxRows == len(result.Batch.Rows) || maxBytes == result.Bytes {
					break
				}
			}
		}
	}
	return result, nil
}
