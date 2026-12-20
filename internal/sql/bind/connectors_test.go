package bind_test

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/plan"
)

func (fakeSources) ReadDelta(name, location string) (plan.Source, error) {
	return fakeSource{name, location}, nil
}

func (fakeSources) ReadKafka(name, connection, topic string, options map[string]string) (plan.Source, error) {
	path := connection + "/" + topic
	for _, key := range slices.Sorted(maps.Keys(options)) {
		path += " " + key + "=" + options[key]
	}
	return fakeSource{name, path}, nil
}

func TestConnectorCalls(t *testing.T) {
	sql := "SELECT * FROM read_kafka('east', 'orders') AS orders JOIN read_delta('data/owner''s lake') AS accounts ON orders.key = accounts.id"
	result := bindQuery(t, sql)
	for _, want := range []string{"east/orders", "data/owner's lake", "AS orders", "AS accounts"} {
		if !strings.Contains(result, want) {
			t.Errorf("missing %q in %s", want, result)
		}
	}
	result = bindQuery(t, "SELECT * FROM read_kafka('east', 'orders', maxRecordsPerEpoch => 5000, maxBytesPerEpoch => '8MiB', includeHeaders => true)")
	if !strings.Contains(result, "east/orders includeheaders=TRUE maxbytesperepoch=8MiB maxrecordsperepoch=5000") {
		t.Errorf("the options did not reach the source: %s", result)
	}
	for _, malformed := range []string{"read_kafka('host')", "read_kafka('profile', 'topic', maxRecordsPerEpoch => 1 + 1)",
		"read_kafka('profile', maxRecordsPerEpoch => 5000, 'topic')", "read_delta('path', maxRecordsPerEpoch => 5000)", "read_kafka(1,'topic')", "read_kafka('profile', '')", "read_delta(path)", "read_delta('')", "read_delta('a','b')"} {
		if _, err := bind.Query(cfg(), "q", "SELECT * FROM "+malformed); err == nil {
			t.Errorf("accepted %s", malformed)
		}
	}
}
