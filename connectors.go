package stream

import (
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/source/delta"
	"github.com/uhstray-io/stream/source/kafka"
)

func (sources pipelineSources) ReadKafka(name, connection, topic string) (plan.Source, error) {
	return kafka.New(name, connection, topic)
}

func (sources pipelineSources) ReadDelta(name, location string) (plan.Source, error) {
	return delta.New(name, location, sources.open)
}
