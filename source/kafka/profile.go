// Package kafka reads one Kafka topic using engine-owned offsets.
package kafka

import (
	"crypto/tls"
	"errors"
	"net"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

const prefix = "STREAM_KAFKA_"
const fetchBytes = 1 << 20

var profileName = regexp.MustCompile("^[a-zA-Z][a-zA-Z0-9_]*$")

// Connections lists usable profile names without dialing brokers or exposing settings.
func Connections() []string {
	names := []string{}
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		rest, found := strings.CutPrefix(key, prefix)
		if !found {
			continue
		}
		name, found := strings.CutSuffix(rest, "_BROKERS")
		if !found || name != strings.ToUpper(name) {
			continue
		}
		if _, err := options(name); err == nil {
			names = append(names, strings.ToLower(name))
		}
	}
	slices.Sort(names)
	return names
}

// Only trusted process settings can supply addresses or credentials. Never
// wrap a client error here or in the request path. It may include either.
func options(profile string) ([]kgo.Opt, error) {
	if !profileName.MatchString(profile) {
		return nil, errors.New("kafka: invalid connection name")
	}
	base := prefix + strings.ToUpper(profile) + "_"
	brokers := strings.Split(os.Getenv(base+"BROKERS"), ",")
	for index, addr := range brokers {
		addr = strings.TrimSpace(addr)
		host, port, err := net.SplitHostPort(addr)
		number, parseErr := strconv.ParseUint(port, 10, 16)
		if err != nil || parseErr != nil || number == 0 || host == "" || strings.ContainsAny(host, "/@ \t\n") {
			return nil, errors.New("kafka: configure the connection with comma-separated host:port brokers")
		}
		brokers[index] = addr
	}
	opts := []kgo.Opt{kgo.SeedBrokers(brokers...), kgo.DialTimeout(5 * time.Second), kgo.RequestRetries(2),
		kgo.FetchMaxBytes(fetchBytes), kgo.BrokerMaxReadBytes(4 << 20), kgo.MaxDecompressBatchBytes(4 << 20)}
	user, password := os.Getenv(base+"USERNAME"), os.Getenv(base+"PASSWORD")
	switch os.Getenv(base + "TLS") {
	case "", "true":
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	case "false":
		if user != "" || password != "" {
			return nil, errors.New("kafka: authentication requires TLS")
		}
	default:
		return nil, errors.New("kafka: TLS must be true or false")
	}
	if user != "" || password != "" {
		if user == "" || password == "" {
			return nil, errors.New("kafka: provide both username and password")
		}
		opts = append(opts, kgo.SASL(plain.Auth{User: user, Pass: password}.AsMechanism()))
	}
	return opts, nil
}
