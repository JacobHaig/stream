package kafka

import (
	"github.com/twmb/franz-go/pkg/kgo"
	"slices"
	"strings"
	"testing"
)

func TestProfiles(t *testing.T) {
	const base = prefix + "TEST_FEED_"
	t.Setenv(base+"BROKERS", "private.example:9092, [::1]:9093")
	t.Setenv(base+"TLS", "")
	t.Setenv(base+"USERNAME", "")
	t.Setenv(base+"PASSWORD", "")
	opts, err := options("test_feed")
	if err != nil {
		t.Fatal(err)
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if client.OptValue(kgo.DialTLSConfig) == nil {
		t.Fatal("TLS disabled by default")
	}
	names := Connections()
	if !slices.IsSorted(names) || !slices.Contains(names, "test_feed") {
		t.Fatal("missing profile")
	}
	t.Setenv(base+"PASSWORD", "private-password")
	for _, name := range []string{"test_feed", "private.example:9092", "", "teſt_feed"} {
		if _, err := options(name); err == nil || strings.Contains(err.Error(), "private") {
			t.Fatal("invalid profile or partial credentials accepted or disclosed")
		}
	}
	t.Setenv(base+"USERNAME", "private-user")
	if _, err := options("TEST_FEED"); err != nil {
		t.Fatal(err)
	}
	t.Setenv(base+"TLS", "false")
	if slices.Contains(Connections(), "test_feed") {
		t.Fatal("plaintext credentials accepted")
	}
	t.Setenv(base+"USERNAME", "")
	t.Setenv(base+"PASSWORD", "")
	if _, err := options("TEST_FEED"); err != nil {
		t.Fatal(err)
	}
	t.Setenv(base+"BROKERS", "private-user:private-password@private.example:9092")
	if _, err := options("test_feed"); err == nil || strings.Contains(err.Error(), "private") {
		t.Fatal("malformed address accepted or disclosed")
	}
}
