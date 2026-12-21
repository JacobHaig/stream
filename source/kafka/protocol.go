package kafka

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type metadata struct {
	cluster string
	topicID [16]byte
	leaders []int32
}

func (info metadata) identity() string {
	return fmt.Sprintf("%x", sha256.Sum256(append(info.topicID[:], info.cluster...)))
}

func requestError(ctx context.Context, operation string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return fmt.Errorf("kafka: %s failed, check broker connectivity, TLS, credentials and topic permissions", operation)
}

func (src *source) metadata(ctx context.Context, client *kgo.Client) (metadata, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req := kmsg.NewPtrMetadataRequest()
	req.Topics = []kmsg.MetadataRequestTopic{{Topic: &src.topic}}
	resp, err := req.RequestWith(ctx, client)
	if err != nil || len(resp.Topics) != 1 {
		return metadata{}, requestError(ctx, "metadata")
	}
	topic := resp.Topics[0]
	if topic.ErrorCode != 0 || topic.Topic == nil || *topic.Topic != src.topic || topic.IsInternal {
		return metadata{}, requestError(ctx, "topic lookup")
	}
	if resp.ClusterID == nil || *resp.ClusterID == "" || topic.TopicID == [16]byte{} {
		return metadata{}, errors.New("kafka: broker must provide cluster and topic IDs")
	}
	if len(topic.Partitions) == 0 || len(topic.Partitions) > maxPartitions {
		return metadata{}, fmt.Errorf("kafka: expected 1 to %d partitions", maxPartitions)
	}
	info := metadata{*resp.ClusterID, topic.TopicID, make([]int32, len(topic.Partitions))}
	seen := make([]bool, len(info.leaders))
	for _, part := range topic.Partitions {
		index := part.Partition
		if part.ErrorCode != 0 || index < 0 || int(index) >= len(seen) || seen[index] || part.Leader < 0 {
			return metadata{}, requestError(ctx, "partition lookup")
		}
		info.leaders[index] = part.Leader
		seen[index] = true
	}
	return info, nil
}

func (src *source) offsets(ctx context.Context, client *kgo.Client, count int, timestamp int64) ([]int64, error) {
	req := kmsg.NewPtrListOffsetsRequest()
	req.IsolationLevel = 1
	topic := kmsg.NewListOffsetsRequestTopic()
	topic.Topic = src.topic
	for index := range count {
		part := kmsg.NewListOffsetsRequestTopicPartition()
		part.Partition = int32(index)
		part.Timestamp = timestamp
		topic.Partitions = append(topic.Partitions, part)
	}
	req.Topics = []kmsg.ListOffsetsRequestTopic{topic}
	resp, err := req.RequestWith(ctx, client)
	if err != nil || len(resp.Topics) != 1 || resp.Topics[0].Topic != src.topic || len(resp.Topics[0].Partitions) != count {
		return nil, requestError(ctx, "offset lookup")
	}
	result := make([]int64, count)
	seen := make([]bool, count)
	for _, part := range resp.Topics[0].Partitions {
		index := part.Partition
		if part.ErrorCode != 0 || index < 0 || int(index) >= count || seen[index] || part.Offset < 0 {
			return nil, requestError(ctx, "partition offset lookup")
		}
		result[index] = part.Offset
		seen[index] = true
	}
	return result, nil
}

// planRange plans up to limit offsets after start. In read_committed mode,
// the latest offset is the exclusive stable end. ListOffsets addresses
// topics by name. Check the ID on both sides so deletion and recreation
// during planning cannot splice two logs together.
func (src *source) planRange(ctx context.Context, client *kgo.Client, start checkpoint, limit int64) (end checkpoint, info metadata, changed, more bool, err error) {
	info, err = src.metadata(ctx, client)
	if err != nil {
		return checkpoint{}, metadata{}, false, false, err
	}
	count := len(info.leaders)
	if len(start.Partitions) > count || start.Identity != "" && start.Identity != info.identity() {
		return checkpoint{}, metadata{}, false, false, lostRange
	}
	first, err := src.offsets(ctx, client, count, -2)
	if err != nil {
		return checkpoint{}, metadata{}, false, false, err
	}
	limits, err := src.offsets(ctx, client, count, -1)
	if err != nil {
		return checkpoint{}, metadata{}, false, false, err
	}
	after, err := src.metadata(ctx, client)
	if err != nil {
		return checkpoint{}, metadata{}, false, false, err
	}
	if after.identity() != info.identity() || len(after.leaders) < count {
		return checkpoint{}, metadata{}, false, false, lostRange
	}
	end = checkpoint{Version: 2, Source: src.offsetsOf(), Identity: info.identity(), Partitions: make([]position, count), Rows: start.Rows}
	available := make([]int64, count)
	for index, low := range first {
		part := position{low, low}
		if index < len(start.Partitions) {
			part = start.Partitions[index]
		}
		if part.Next < low || part.Next > limits[index] {
			return checkpoint{}, metadata{}, false, false, lostRange
		}
		available[index] = limits[index] - part.Next
		end.Partitions[index] = part
	}
	// Every partition gets a share even when an earlier partition stays hot.
	given := shares(available, limit)
	for index := range end.Partitions {
		changed = changed || given[index] > 0
		more = more || given[index] < available[index]
		end.Partitions[index].Next += given[index]
	}
	return end, info, changed, more, nil
}

// Address the leader by topic ID and fetch at an explicit offset. There is
// no consumer group, auto commit, background prefetch or offset reset.
func (info metadata) fetch(ctx context.Context, client *kgo.Client, partition int32, next, until, budget int64) (iter.Seq2[decodedBatch, error], error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req := kmsg.NewPtrFetchRequest()
	req.ClusterID = &info.cluster
	req.IsolationLevel = 1
	req.MaxBytes = fetchBytes
	if budget >= 0 {
		req.MaxBytes = int32(min(budget, fetchBytes))
	}
	part := kmsg.NewFetchRequestTopicPartition()
	part.Partition = partition
	part.FetchOffset = next
	part.PartitionMaxBytes = req.MaxBytes
	req.Topics = []kmsg.FetchRequestTopic{{TopicID: info.topicID, Partitions: []kmsg.FetchRequestTopicPartition{part}}}
	resp, err := req.RequestWith(ctx, client.Broker(int(info.leaders[partition])))
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || resp.ErrorCode != 0 || len(resp.Topics) != 1 {
		return nil, requestError(ctx, "fetch")
	}
	topic := resp.Topics[0]
	if resp.Version < 13 || topic.TopicID != info.topicID || len(topic.Partitions) != 1 {
		return nil, errors.New("kafka: expected Fetch v13 or newer with matching topic ID")
	}
	data := &topic.Partitions[0]
	if data.Partition != partition || data.ErrorCode != 0 {
		return nil, requestError(ctx, "partition fetch")
	}
	if data.LogStartOffset < 0 || data.LogStartOffset > next || data.LastStableOffset < until {
		return nil, lostRange
	}
	return decodeBatches(*data, next, client.OptValue(kgo.WithDecompressor).(kgo.Decompressor)), nil
}

// next includes the offsets of filtered records and compacted batch tails.
type decodedBatch struct {
	records []*kgo.Record
	next    int64
}

// Bound decompression to one batch at a time. A fetch can contain many
// compressed batches and can end with part of the next one. Re-fetch a
// partial tail at the next expected offset, failing if we made no progress.
func decodeBatches(data kmsg.FetchResponseTopicPartition, next int64, decompressor kgo.Decompressor) iter.Seq2[decodedBatch, error] {
	return func(yield func(decodedBatch, error) bool) {
		opts := kgo.ProcessFetchPartitionOpts{Offset: next, Partition: data.Partition, IsolationLevel: kgo.ReadCommitted(), KeepControlRecords: true}
		remaining := data.RecordBatches
		progress := false
		for len(remaining) >= 12 {
			// The Kafka envelope starts with an int64 offset and int32 length.
			length := 12 + int64(binary.BigEndian.Uint32(remaining[8:]))
			if length > int64(len(remaining)) {
				break
			}
			data.RecordBatches, remaining = remaining[:length], remaining[length:]
			decoded, after := kgo.ProcessFetchPartition(opts, &data, decompressor, nil)
			if decoded.Err != nil || after <= opts.Offset {
				yield(decodedBatch{}, fmt.Errorf("kafka: invalid batch in partition %d", data.Partition))
				return
			}
			// ProcessFetchPartition builds its abort list anew on every call.
			// Retire completed aborts before decoding the next batch, or a
			// later commit by the same producer would be hidden too.
			visible := decoded.Records[:0]
			for _, record := range decoded.Records {
				if !record.Attrs.IsControl() {
					visible = append(visible, record)
					continue
				}
				// A control key starts with int16 version and int16 type (0 = abort).
				if len(record.Key) >= 4 && binary.BigEndian.Uint16(record.Key[2:]) == 0 {
					data.AbortedTransactions = slices.DeleteFunc(data.AbortedTransactions, func(abort kmsg.FetchResponseTopicPartitionAbortedTransaction) bool {
						return abort.ProducerID == record.ProducerID && abort.FirstOffset <= record.Offset
					})
				}
			}
			progress = true
			opts.Offset = after
			if !yield(decodedBatch{visible, after}, nil) {
				return
			}
		}
		if !progress {
			yield(decodedBatch{}, fmt.Errorf("kafka: missing records at partition %d offset %d", data.Partition, next))
		}
	}
}
