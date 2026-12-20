package kafka

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"
	"net"
	"sync/atomic"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Exercise the real client, including version negotiation, leader routing,
// checksums and null decoding, without listening on a port.
type broker struct {
	cluster string
	topicID [16]byte
	parts   []position
	fetch   func(partition int32, offset int64) []byte
	// dials and fetches, when set, count the connections and fetches.
	dials, fetches *atomic.Int64
}

func (fake broker) source(t *testing.T) *source {
	t.Helper()
	return fake.sourceWith(t, Settings{})
}

func (fake broker) sourceWith(t *testing.T, settings Settings) *source {
	t.Helper()
	t.Setenv(prefix+"UNIT_BROKERS", "private.invalid:9092")
	t.Setenv(prefix+"UNIT_TLS", "false")
	t.Setenv(prefix+"UNIT_USERNAME", "")
	t.Setenv(prefix+"UNIT_PASSWORD", "")
	input, err := New("input", "Unit", "events", settings)
	if err != nil {
		t.Fatal(err)
	}
	src := input.(*source)
	src.opts = append(src.opts, kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
		if fake.dials != nil {
			fake.dials.Add(1)
		}
		local, remote := net.Pipe()
		go fake.serve(t, remote)
		return local, nil
	}))
	return src
}

func (fake broker) serve(t *testing.T, conn net.Conn) {
	defer conn.Close()
	for {
		var size uint32
		if binary.Read(conn, binary.BigEndian, &size) != nil {
			return
		}
		frame := make([]byte, size)
		if _, err := io.ReadFull(conn, frame); err != nil {
			return
		}
		req := kmsg.RequestForKey(int16(binary.BigEndian.Uint16(frame)))
		req.SetVersion(int16(binary.BigEndian.Uint16(frame[2:])))
		body := frame[10+int(binary.BigEndian.Uint16(frame[8:])):]
		if req.IsFlexible() {
			body = body[1:]
		}
		if err := req.ReadFrom(body); err != nil {
			t.Error(err)
			return
		}
		resp := fake.respond(t, req)
		if resp == nil {
			return
		}
		reply := append([]byte{0, 0, 0, 0}, frame[4:8]...)
		if req.IsFlexible() && req.Key() != 18 {
			reply = append(reply, 0)
		}
		reply = resp.AppendTo(reply)
		binary.BigEndian.PutUint32(reply, uint32(len(reply)-4))
		if _, err := conn.Write(reply); err != nil {
			return
		}
	}
}

func (fake broker) respond(t *testing.T, req kmsg.Request) kmsg.Response {
	resp := req.ResponseKind()
	switch request := req.(type) {
	case *kmsg.ApiVersionsRequest:
		versions := resp.(*kmsg.ApiVersionsResponse)
		versions.ApiKeys = []kmsg.ApiVersionsResponseApiKey{{ApiKey: 18, MaxVersion: 3}, {ApiKey: 3, MaxVersion: 12}, {ApiKey: 2, MaxVersion: 7}, {ApiKey: 1, MaxVersion: 13}}
	case *kmsg.MetadataRequest:
		if request.AllowAutoTopicCreation {
			t.Error("enabled topic creation")
		}
		result := resp.(*kmsg.MetadataResponse)
		result.ClusterID = &fake.cluster
		result.Brokers = []kmsg.MetadataResponseBroker{{NodeID: 7, Host: "leader.invalid", Port: 9092}}
		name := "events"
		topic := kmsg.MetadataResponseTopic{Topic: &name, TopicID: fake.topicID}
		for index := len(fake.parts) - 1; index >= 0; index-- {
			topic.Partitions = append(topic.Partitions, kmsg.MetadataResponseTopicPartition{Partition: int32(index), Leader: 7})
		}
		result.Topics = []kmsg.MetadataResponseTopic{topic}
	case *kmsg.ListOffsetsRequest:
		if request.IsolationLevel != 1 || request.Topics[0].Topic != "events" {
			t.Error("wrong offset request")
		}
		topic := kmsg.ListOffsetsResponseTopic{Topic: "events"}
		for _, part := range request.Topics[0].Partitions {
			bounds := fake.parts[part.Partition]
			offset := bounds.Next
			if part.Timestamp == -2 {
				offset = bounds.First
			}
			topic.Partitions = append(topic.Partitions, kmsg.ListOffsetsResponseTopicPartition{Partition: part.Partition, Offset: offset})
		}
		resp.(*kmsg.ListOffsetsResponse).Topics = []kmsg.ListOffsetsResponseTopic{topic}
	case *kmsg.FetchRequest:
		if request.IsolationLevel != 1 || request.Topics[0].TopicID != fake.topicID || request.ClusterID == nil || *request.ClusterID != fake.cluster {
			t.Error("wrong fetch identity or isolation")
		}
		if fake.fetches != nil {
			fake.fetches.Add(1)
		}
		part := request.Topics[0].Partitions[0]
		bounds := fake.parts[part.Partition]
		data := kmsg.FetchResponseTopicPartition{Partition: part.Partition, HighWatermark: bounds.Next, LastStableOffset: bounds.Next, LogStartOffset: bounds.First, RecordBatches: fake.fetch(part.Partition, part.FetchOffset)}
		resp.(*kmsg.FetchResponse).Topics = []kmsg.FetchResponseTopic{{TopicID: fake.topicID, Partitions: []kmsg.FetchResponseTopicPartition{data}}}
	default:
		t.Errorf("unexpected Kafka request %T", req)
		return nil
	}
	return resp
}

func records(offset int64, entries ...kmsg.Record) []byte {
	return encodeBatch(makeBatch(offset, entries...))
}

func makeBatch(offset int64, entries ...kmsg.Record) kmsg.RecordBatch {
	batch := kmsg.RecordBatch{FirstOffset: offset, Magic: 2, NumRecords: int32(len(entries)), LastOffsetDelta: int32(len(entries) - 1)}
	for index, entry := range entries {
		entry.OffsetDelta = int32(index)
		entry.Length = int32(len(entry.AppendTo(nil)) - 1)
		batch.Records = entry.AppendTo(batch.Records)
	}
	return batch
}

func compressedRecord(offset int64) []byte {
	var body bytes.Buffer
	writer := gzip.NewWriter(&body)
	batch := makeBatch(offset, kmsg.Record{Value: []byte("zipped")})
	writer.Write(batch.Records)
	writer.Close()
	batch.Attributes = 1
	batch.Records = body.Bytes()
	return encodeBatch(batch)
}

func encodeBatch(batch kmsg.RecordBatch) []byte {
	encoded := batch.AppendTo(nil)
	binary.BigEndian.PutUint32(encoded[8:], uint32(len(encoded)-12))
	binary.BigEndian.PutUint32(encoded[17:], crc32.Checksum(encoded[21:], crc32.MakeTable(crc32.Castagnoli)))
	return encoded
}
