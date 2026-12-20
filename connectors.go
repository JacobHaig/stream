package stream

import (
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/source/delta"
	"github.com/uhstray-io/stream/source/kafka"
)

func (sources pipelineSources) ReadKafka(name, connection, topic string, options map[string]string) (plan.Source, error) {
	settings, err := kafka.ParseOptions(options)
	if err != nil {
		return nil, err
	}
	return kafka.New(name, connection, topic, settings)
}

func (sources pipelineSources) ReadDelta(name, location string) (plan.Source, error) {
	return delta.New(name, location, sources.open)
}
