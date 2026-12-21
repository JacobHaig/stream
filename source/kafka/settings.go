package kafka

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/internal/nodemem"
)

// The bounds of one epoch when the source options do not set them.
const (
	DefaultMaxRecords = 100_000
	DefaultMaxBytes   = 32 << 20
)

// maxPartitions is the most partitions a topic may have. An epoch's record
// bound may not be smaller, so every partition with new records gets at
// least one of them in each epoch.
const maxPartitions = 1024

// Settings are the options of one Kafka source. The zero value takes the
// defaults.
type Settings struct {
	// MaxRecords bounds offsets per epoch, including gaps, at least 1,024.
	MaxRecords int64
	// MaxBytes bounds the key, value and header bytes of one epoch. An
	// epoch takes at least one record from each partition with new
	// records, so it can pass the bound by up to one record a partition.
	MaxBytes int64
	// Headers adds the headers column.
	Headers bool
}

// The read_kafka option names, in lower case.
const (
	optionRecords = "maxrecordsperepoch"
	optionBytes   = "maxbytesperepoch"
	optionHeaders = "includeheaders"
)

// ParseOptions reads the options of read_kafka. The keys are the option
// names in lower case: maxRecordsPerEpoch, maxBytesPerEpoch (a size such as
// '16MiB') and includeHeaders (true or false).
func ParseOptions(options map[string]string) (Settings, error) {
	var settings Settings
	var unknown []string
	for key, value := range options {
		switch key {
		case optionRecords:
			count, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
			if err != nil {
				return Settings{}, fmt.Errorf("kafka: maxRecordsPerEpoch must be a whole number, got %q", value)
			}
			settings.MaxRecords = count
		case optionBytes:
			size, err := nodemem.ParseBytes(value)
			if err != nil {
				return Settings{}, fmt.Errorf("kafka: maxBytesPerEpoch: %w", err)
			}
			settings.MaxBytes = size
		case optionHeaders:
			switch strings.ToLower(strings.TrimSpace(value)) {
			case "true":
				settings.Headers = true
			case "false":
			default:
				return Settings{}, fmt.Errorf("kafka: includeHeaders must be true or false, got %q", value)
			}
		default:
			unknown = append(unknown, key)
		}
	}
	if len(unknown) > 0 {
		slices.Sort(unknown)
		return Settings{}, fmt.Errorf("kafka: unknown read_kafka option %s; the options are maxRecordsPerEpoch, maxBytesPerEpoch and includeHeaders", strings.Join(unknown, ", "))
	}
	if settings.MaxRecords == 0 && options[optionRecords] != "" {
		return Settings{}, fmt.Errorf("kafka: maxRecordsPerEpoch must be at least %d", maxPartitions)
	}
	if settings.MaxBytes == 0 && options[optionBytes] != "" {
		return Settings{}, fmt.Errorf("kafka: maxBytesPerEpoch must be at least one byte")
	}
	return settings.withDefaults()
}

// withDefaults fills in the defaults and checks the bounds.
func (settings Settings) withDefaults() (Settings, error) {
	if settings.MaxRecords == 0 {
		settings.MaxRecords = DefaultMaxRecords
	}
	if settings.MaxBytes == 0 {
		settings.MaxBytes = DefaultMaxBytes
	}
	if settings.MaxRecords < maxPartitions {
		return Settings{}, fmt.Errorf("kafka: maxRecordsPerEpoch must be at least %d, got %d", maxPartitions, settings.MaxRecords)
	}
	if settings.MaxBytes < 0 {
		return Settings{}, fmt.Errorf("kafka: maxBytesPerEpoch must be at least one byte, got %d", settings.MaxBytes)
	}
	return settings, nil
}
