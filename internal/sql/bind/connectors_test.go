package bind_test

import (
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/plan"
)

func (fakeSources) ReadDelta(name, location string) (plan.Source, error) {
	return fakeSource{name, location}, nil
}

func (fakeSources) ReadKafka(name, connection, topic string) (plan.Source, error) {
	return fakeSource{name, connection + "/" + topic}, nil
}

func TestConnectorCalls(t *testing.T) {
	sql := "SELECT * FROM read_kafka('east', 'orders') AS orders JOIN read_delta('data/owner''s lake') AS accounts ON orders.key = accounts.id"
	result := bindQuery(t, sql)
	for _, want := range []string{"east/orders", "data/owner's lake", "AS orders", "AS accounts"} {
		if !strings.Contains(result, want) {
			t.Errorf("missing %q in %s", want, result)
		}
	}
	for _, malformed := range []string{"read_kafka('host')", "read_kafka(1,'topic')", "read_kafka('profile', '')", "read_delta(path)", "read_delta('')", "read_delta('a','b')"} {
		if _, err := bind.Query(cfg(), "q", "SELECT * FROM "+malformed); err == nil {
			t.Errorf("accepted %s", malformed)
		}
	}
}
