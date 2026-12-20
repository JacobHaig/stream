// Command kafka-raw-first reads a Kafka topic the safe way: a raw table
// first, then a parsed table and an aggregate that read the raw table. It
// needs a Kafka API with an HTTP proxy, such as Redpanda (see README.md).
//
//	go run ./examples/kafka-raw-first                     # Redpanda on 127.0.0.1:19092, its proxy on 18082
//	go run ./examples/kafka-raw-first -topic orders2      # another topic (it must exist)
//	go run ./examples/kafka-raw-first -keep               # keep the data folder and say where it is
package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
)

// pipelineSQL is the pipeline: orders_raw, orders and revenue.
//
//go:embed orders.sql
var pipelineSQL string

// config is what the flags set.
type config struct {
	brokers string // the Kafka API, host:port
	proxy   string // the HTTP proxy of the same cluster
	topic   string // an existing topic
}

func main() {
	var cfg config
	flag.StringVar(&cfg.brokers, "brokers", "127.0.0.1:19092", "Kafka brokers, host:port (plain text)")
	flag.StringVar(&cfg.proxy, "proxy", "http://127.0.0.1:18082", "the HTTP proxy that writes the example's records")
	flag.StringVar(&cfg.topic, "topic", "orders", "the topic, which must exist")
	dir := flag.String("dir", "", "data folder (default: a new temporary folder, removed at the end)")
	keep := flag.Bool("keep", false, "keep the temporary folder instead of removing it")
	flag.Parse()
	slog.SetLogLoggerLevel(slog.LevelWarn) // show only the engine's warnings and errors
	os.Exit(start(os.Stdout, cfg, *dir, *keep))
}

// start runs the example in dir, or in a new temporary folder that it
// removes at the end, unless keep is given. It returns the exit code
// instead of exiting, so that the removal also runs after an error.
func start(out io.Writer, cfg config, dir string, keep bool) int {
	if dir == "" {
		tmp, err := os.MkdirTemp("", "stream-example-")
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			return 1
		}
		dir = tmp
		if keep {
			defer fmt.Fprintln(out, "kept:", tmp)
		} else {
			defer os.RemoveAll(tmp)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, out, cfg, dir); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	return 0
}

// The orders the example writes to the topic, as JSON values keyed by
// customer. The second batch arrives after the first run.
var (
	firstBatch = []order{
		{1, "alice", "120.00", "web"}, {2, "bob", "35.50", "shop"}, {3, "alice", "60.25", "web"},
		{4, "carol", "210.00", "web"}, {5, "bob", "14.75", "web"}, {6, "carol", "99.99", "shop"},
	}
	secondBatch = []order{{7, "alice", "80.00", "shop"}, {8, "dave", "45.00", "web"}, {9, "bob", "150.00", "web"}}
)

type order struct {
	OrderID  int    `json:"order_id"`
	Customer string `json:"customer"`
	Amount   string `json:"amount"`
	Channel  string `json:"channel"`
}

// tables are the tables of the pipeline, in the order the example prints
// them.
var tables = []string{"orders_raw", "orders", "revenue"}

// run is the whole example. The test calls it.
func run(ctx context.Context, out io.Writer, cfg config, dir string) error {
	// 1. The "demo" connection profile names the brokers. SQL names only
	//    the profile, never an address or a credential. Redpanda in a
	//    container has no TLS, so turn it off for this profile.
	os.Setenv("STREAM_KAFKA_DEMO_BROKERS", cfg.brokers)
	os.Setenv("STREAM_KAFKA_DEMO_TLS", "false")
	dir, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)
	lake := filepath.Join(dir, "lake")
	if err := topicExists(ctx, cfg); err != nil {
		return err
	}

	// 2. Run 1: write six orders to the topic, then run the pipeline once.
	if err := produce(ctx, cfg, firstBatch); err != nil {
		return err
	}
	fmt.Fprintln(out, "\n== Run 1: six orders on the topic ==")
	if err := runOnce(ctx, out, lake, cfg.topic, pipelineSQL); err != nil {
		return err
	}

	// 3. Run 2: three more orders arrive. Each table reads only what is
	//    new: the raw table the three records, the others its new rows.
	if err := produce(ctx, cfg, secondBatch); err != nil {
		return err
	}
	fmt.Fprintln(out, "\n== Run 2: three more orders ==")
	if err := runOnce(ctx, out, lake, cfg.topic, pipelineSQL); err != nil {
		return err
	}

	// 4. Run 3: the orders table now parses the channel too, a field it
	//    left in the JSON before. The engine computes orders again, from
	//    orders_raw. Kafka is not read again: no record has to still be
	//    on the topic, whatever its retention.
	fmt.Fprintln(out, "\n== Run 3: orders also parses the channel ==")
	return runOnce(ctx, out, lake, cfg.topic, withChannel(pipelineSQL))
}

// withChannel edits the orders table to parse the channel too. The new
// column goes last, so the change only adds a column.
func withChannel(sql string) string {
	return strings.Replace(sql, "       timestamp AS ordered_at",
		"       timestamp AS ordered_at,\n       get_json_object(value, '$.channel') AS channel", 1)
}

// newPipeline builds the pipeline from its SQL, reading the given topic.
func newPipeline(lake, topic, sql string) *stream.Pipeline {
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	pipeline.SQLFile("orders.sql", strings.Replace(sql, "read_kafka('demo', 'orders'", "read_kafka('demo', '"+topic+"'", 1))
	return pipeline
}

// runOnce runs the pipeline with a new engine until it has read what is
// on the topic. It prints the decision for each table, the records read
// from Kafka, and the tables.
func runOnce(ctx context.Context, out io.Writer, lake, topic, sql string) error {
	// 1. The pipeline is the SQL, with the topic of the -topic flag.
	pipeline := newPipeline(lake, topic, sql)

	// 2. Run it. OnEvent counts the records each epoch read from Kafka.
	var fromKafka int64
	epochs := 0
	pipelineEngine := engine.New(
		engine.Checkpoints(filepath.Join(lake, "_checkpoints")),
		engine.OnEvent(func(event engine.Event) {
			if event.Type != engine.EventEpochCommitted {
				return
			}
			epochs++
			for _, source := range event.Sources {
				fromKafka += source.Rows
			}
		}),
	)
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}

	// 3. What the engine decided for each table, and why.
	fmt.Fprintln(out, "\nDecisions:")
	writer := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	for _, table := range pipelineEngine.Status()[0].Tables {
		fmt.Fprintf(writer, "  %s\t%s\t%s\n", table.Name, table.Decision, table.Reason)
	}
	writer.Flush()
	fmt.Fprintf(out, "\nRecords read from Kafka: %d\n", fromKafka)

	// 4. The tables. The raw table and orders have a timestamp that differs
	//    from run to run, so print the stable columns only.
	columns := map[string][]string{
		"orders_raw": {"key", "value"},
		"orders":     {"order_id", "customer", "amount", "channel"},
		"revenue":    {"customer", "orders", "revenue"},
	}
	for _, name := range tables {
		snapshot, err := stream.ReadSnapshot(ctx, pipeline.TableLocation(name))
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "\n%s:\n", name)
		for _, line := range linesOf(snapshot, columns[name]) {
			fmt.Fprintf(out, "  %s\n", line)
		}
	}
	return nil
}

// linesOf returns the rows of a table as "name=value" lines of the given
// columns, sorted. A column the table does not have is left out.
func linesOf(snapshot stream.Snapshot, columns []string) []string {
	var lines []string
	for value, copies := range snapshot.Rows {
		var fields []string
		for _, column := range columns {
			if index, found := snapshot.Schema.Index(column); found {
				fields = append(fields, column+"="+value.Get(index).String())
			}
		}
		for range copies {
			lines = append(lines, strings.Join(fields, " "))
		}
	}
	slices.Sort(lines)
	return lines
}

// topicExists asks the proxy for the topics, and says how to make the
// topic when it is not there. The proxy does not make topics.
func topicExists(ctx context.Context, cfg config) error {
	var names []string
	if err := call(ctx, http.MethodGet, cfg.proxy+"/topics", nil, &names); err != nil {
		return fmt.Errorf("list the topics through %s: %w (is Redpanda running? see README.md)", cfg.proxy, err)
	}
	if !slices.Contains(names, cfg.topic) {
		return fmt.Errorf("topic %s does not exist: make it with `rpk topic create %s --partitions 3` (see README.md)", cfg.topic, cfg.topic)
	}
	return nil
}

// produce writes the orders to the topic through the proxy's REST API
// (Redpanda's HTTP Proxy, or a Confluent REST Proxy), each keyed by its
// customer. The binary format sends the exact bytes, base64 encoded.
func produce(ctx context.Context, cfg config, orders []order) error {
	type record struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	var batch struct {
		Records []record `json:"records"`
	}
	for _, item := range orders {
		value, err := json.Marshal(item)
		if err != nil {
			return err
		}
		batch.Records = append(batch.Records, record{
			Key:   base64.StdEncoding.EncodeToString([]byte(item.Customer)),
			Value: base64.StdEncoding.EncodeToString(value),
		})
	}
	body, err := json.Marshal(batch)
	if err != nil {
		return err
	}
	var answer struct {
		Offsets []struct {
			Partition int    `json:"partition"`
			Offset    int64  `json:"offset"`
			ErrorCode int    `json:"error_code"`
			Error     string `json:"error"`
		} `json:"offsets"`
	}
	if err := call(ctx, http.MethodPost, cfg.proxy+"/topics/"+cfg.topic, body, &answer); err != nil {
		return fmt.Errorf("write to topic %s: %w", cfg.topic, err)
	}
	for _, offset := range answer.Offsets {
		if offset.ErrorCode != 0 || offset.Offset < 0 {
			return fmt.Errorf("write to topic %s: error %d %s", cfg.topic, offset.ErrorCode, offset.Error)
		}
	}
	return nil
}

// call sends one request to the proxy and decodes its JSON answer.
func call(ctx context.Context, method, url string, body []byte, answer any) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Accept", "application/vnd.kafka.v2+json")
	if body != nil {
		request.Header.Set("Content-Type", "application/vnd.kafka.binary.v2+json")
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	text, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return err
	}
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", response.Status, strings.TrimSpace(string(text)))
	}
	return json.Unmarshal(text, answer)
}
