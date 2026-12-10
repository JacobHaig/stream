// Command storage-s3 runs a pipeline whose input files, tables and
// checkpoints are all on S3, or an S3-compatible store (MinIO,
// LocalStack, ...). It runs twice: the second run reads only the new file.
//
// Credentials come from the environment: AWS_ACCESS_KEY_ID,
// AWS_SECRET_ACCESS_KEY and, for temporary credentials, AWS_SESSION_TOKEN.
// The bucket must exist already.
//
// With MinIO on localhost (see README.md):
//
//	go run ./examples/storage-s3 -bucket demo -endpoint http://localhost:9000 -path-style
//
// With Amazon S3:
//
//	go run ./examples/storage-s3 -bucket my-bucket -region eu-west-1
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/storage"
	_ "github.com/uhstray-io/stream/storage/s3" // lets stream and storage open s3:// URLs
)

// The input: two files of orders. The second arrives after the first run.
const (
	firstOrders = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
{"order_id":103,"customer_id":1,"amount":30}
`
	secondOrders = `{"order_id":104,"customer_id":3,"amount":150}
{"order_id":105,"customer_id":2,"amount":20}
`
)

// config is what the command-line flags set.
type config struct {
	// bucket is the S3 bucket. It must exist.
	bucket string
	// prefix is the folder inside the bucket for the input files, the
	// tables and the checkpoints. Each run should use a new prefix.
	prefix string
	// endpoint is the URL of the S3 service, for example
	// http://localhost:9000 for MinIO. Empty means Amazon S3 (or the
	// AWS_ENDPOINT_URL_S3 / AWS_ENDPOINT_URL environment variable).
	endpoint string
	// region is the S3 region. Empty means AWS_REGION, or us-east-1.
	region string
	// pathStyle puts the bucket in the URL path (http://host/bucket/key)
	// instead of the host name. MinIO and LocalStack usually need it.
	pathStyle bool
	// verbose prints the engine's event log to stderr.
	verbose bool
}

func main() {
	var cfg config
	defaultPrefix := fmt.Sprintf("stream-example/run-%d", time.Now().Unix())
	flag.StringVar(&cfg.bucket, "bucket", os.Getenv("STREAM_S3_BUCKET"), "S3 bucket (it must exist; default $STREAM_S3_BUCKET)")
	flag.StringVar(&cfg.prefix, "prefix", defaultPrefix, "folder inside the bucket; use a new one for each run")
	flag.StringVar(&cfg.endpoint, "endpoint", "", "S3 endpoint URL, e.g. http://localhost:9000 (default: Amazon S3 or $AWS_ENDPOINT_URL_S3)")
	flag.StringVar(&cfg.region, "region", "", "S3 region (default $AWS_REGION, or us-east-1)")
	flag.BoolVar(&cfg.pathStyle, "path-style", false, "use path-style addressing (needed by MinIO and LocalStack)")
	flag.BoolVar(&cfg.verbose, "v", false, "print the engine's event log to stderr")
	flag.Parse()
	if !cfg.verbose {
		slog.SetLogLoggerLevel(slog.LevelWarn) // show only the engine's warnings and errors
	}
	if err := run(context.Background(), os.Stdout, cfg); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// run is the whole example. The test calls it with a fake S3 server.
func run(ctx context.Context, out io.Writer, cfg config) error {
	// 1. Build the s3:// URL of the folder that holds everything, and the
	//    URLs of the folders inside it. stream.TableLocation joins a name
	//    to a URL and keeps the settings (?endpoint=...) at the end.
	root, err := rootURL(cfg)
	if err != nil {
		return err
	}
	landing := stream.TableLocation(root, "landing")
	lake := stream.TableLocation(root, "lake")
	checkpoints := stream.TableLocation(lake, "_checkpoints")
	fmt.Fprintf(out, "Data folder: %s\n", root)

	// 2. Write the first orders file into the bucket.
	if err := put(ctx, landing, "orders/1.jsonl", firstOrders); err != nil {
		return err
	}
	fmt.Fprintln(out, "\nWrote landing/orders/1.jsonl")

	// 3. Run the pipeline once, then print the spend of each customer.
	pipeline := newPipeline(landing, lake)
	if err := runOnce(ctx, pipeline, checkpoints); err != nil {
		return err
	}
	location := pipeline.TableLocation("spend_per_customer")
	before, err := stream.ReadSnapshot(ctx, location)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "\nspend_per_customer after the first run:")
	for _, line := range before.Lines() {
		fmt.Fprintf(out, "  %s\n", line)
	}

	// 4. Write the second file, and run again with a new engine, as if the
	//    program had restarted. The checkpoints in the bucket say that
	//    1.jsonl was read, so only 2.jsonl is read.
	if err := put(ctx, landing, "orders/2.jsonl", secondOrders); err != nil {
		return err
	}
	fmt.Fprintln(out, "\nWrote landing/orders/2.jsonl")
	if err := runOnce(ctx, newPipeline(landing, lake), checkpoints); err != nil {
		return err
	}

	// 5. Print what the second run changed (+ added, - removed).
	after, err := stream.ReadSnapshot(ctx, location)
	if err != nil {
		return err
	}
	added, removed := after.Changes(before)
	fmt.Fprintln(out, "\nWhat the second run changed in spend_per_customer:")
	for _, line := range removed {
		fmt.Fprintf(out, "  - %s\n", line)
	}
	for _, line := range added {
		fmt.Fprintf(out, "  + %s\n", line)
	}
	return nil
}

// newPipeline defines the pipeline: every order, and the spend of each
// customer. The URLs are s3:// URLs, but the pipeline is the same as on a
// local disk.
func newPipeline(landing, lake string) *stream.Pipeline {
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	orderFiles := pipeline.ReadFiles("order_files", stream.TableLocation(landing, "orders"), stream.JSON)
	orders := pipeline.StreamingTable("orders", orderFiles)
	spend := orders.GroupBy("customer_id").Agg(stream.Sum("amount").As("spent"))
	pipeline.MaterializedView("spend_per_customer", spend)
	return pipeline
}

// runOnce runs the pipeline with a new engine until it has read the files
// that are there.
func runOnce(ctx context.Context, pipeline *stream.Pipeline, checkpoints string) error {
	pipelineEngine := engine.New(engine.Checkpoints(checkpoints))
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	return pipelineEngine.Run(ctx)
}

// put writes one file into the folder (or URL) dir, in one step.
func put(ctx context.Context, dir, name, content string) error {
	bucket, err := storage.Open(ctx, dir)
	if err != nil {
		return err
	}
	return bucket.Put(ctx, name, strings.NewReader(content))
}

// rootURL builds a URL such as
//
//	s3://demo/stream-example/run-1?endpoint=http%3A%2F%2Flocalhost%3A9000&path_style=true
//
// Only the settings that were given go into the URL; the others come from
// the environment.
func rootURL(cfg config) (string, error) {
	if cfg.bucket == "" {
		return "", errors.New("no bucket: use -bucket or set STREAM_S3_BUCKET")
	}
	settings := url.Values{}
	if cfg.endpoint != "" {
		settings.Set("endpoint", cfg.endpoint)
	}
	if cfg.region != "" {
		settings.Set("region", cfg.region)
	}
	if cfg.pathStyle {
		settings.Set("path_style", "true")
	}
	root := "s3://" + cfg.bucket + "/" + cfg.prefix
	if len(settings) > 0 {
		root += "?" + settings.Encode()
	}
	return root, nil
}
