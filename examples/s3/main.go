// Command s3 runs the example pipelines against Amazon S3 or an
// S3-compatible store (MinIO, LocalStack, ...).
//
// Credentials come from the environment: AWS_ACCESS_KEY_ID,
// AWS_SECRET_ACCESS_KEY and, for temporary credentials, AWS_SESSION_TOKEN.
// The bucket must exist already.
//
// With MinIO on localhost (see examples/README.md):
//
//	go run ./examples/s3 -bucket demo -endpoint http://localhost:9000 -path-style
//
// With Amazon S3:
//
//	go run ./examples/s3 -bucket my-bucket -region eu-west-1
//
// The pipelines are in examples/sales/pipelines.go, and the steps this program
// takes are in examples/sales/walkthrough.go.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"time"

	"github.com/uhstray-io/stream/examples/internal/cli"
	"github.com/uhstray-io/stream/examples/sales"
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
	cfg := parseFlags()
	if err := run(context.Background(), cfg, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// parseFlags reads the command-line flags. Some have defaults from the
// environment.
func parseFlags() config {
	var cfg config
	defaultPrefix := fmt.Sprintf("stream-example/run-%d", time.Now().Unix())
	flag.StringVar(&cfg.bucket, "bucket", os.Getenv("STREAM_S3_BUCKET"), "S3 bucket (it must exist; default $STREAM_S3_BUCKET)")
	flag.StringVar(&cfg.prefix, "prefix", defaultPrefix, "folder inside the bucket; use a new one for each run")
	flag.StringVar(&cfg.endpoint, "endpoint", "", "S3 endpoint URL, e.g. http://localhost:9000 (default: Amazon S3 or $AWS_ENDPOINT_URL_S3)")
	flag.StringVar(&cfg.region, "region", "", "S3 region (default $AWS_REGION, or us-east-1)")
	flag.BoolVar(&cfg.pathStyle, "path-style", false, "use path-style addressing (needed by MinIO and LocalStack)")
	flag.BoolVar(&cfg.verbose, "v", false, "print the engine's event log to stderr")
	flag.Parse()
	return cfg
}

// run is the whole program. Tests call it directly.
func run(ctx context.Context, cfg config, out io.Writer) error {
	// 1. Build the s3:// URL of the folder that holds everything.
	root, err := rootURL(cfg)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", root)

	// 2. Decide where the input files, the tables and the checkpoints go.
	//    All three are folders under the root URL.
	loc := sales.LocationsUnder(root)

	// 3. Run the walkthrough. It is the same as in the local example.
	return sales.Walkthrough(ctx, out, loc, cli.Logger(cfg.verbose))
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
