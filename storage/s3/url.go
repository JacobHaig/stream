package s3

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/storage"
)

func init() {
	storage.Register("s3", OpenURL)
}

// OpenURL opens an s3://bucket/prefix URL. It is registered with
// storage.Open for the "s3" scheme. Query parameters: region, endpoint and
// path_style (a boolean); unknown parameters are an error. Credentials come
// from the environment.
func OpenURL(ctx context.Context, u *url.URL) (storage.Bucket, error) {
	return openURL(u, Config{})
}

// Opener returns a storage.Opener that opens s3:// URLs with cfg (its
// credentials, endpoint, region, path style, HTTP client and retry
// settings), and every other URL with storage.OpenDefault. A URL's region,
// endpoint and path_style parameters override cfg. Empty fields of cfg fall
// back as described on Config; in particular, empty Credentials mean the
// AWS_* environment variables.
//
// Each Opener carries its own settings, so pipelines in one process can use
// different S3 endpoints and credentials:
//
//	open := s3.Opener(s3.Config{Endpoint: "http://minio:9000", PathStyle: true, Credentials: creds})
//	ctx = storage.WithOpener(ctx, open)
func Opener(cfg Config) storage.Opener {
	return func(ctx context.Context, rawURL string) (storage.Bucket, error) {
		if scheme, _, ok := strings.Cut(rawURL, "://"); ok && strings.EqualFold(scheme, "s3") {
			u, err := url.Parse(rawURL)
			if err != nil {
				return nil, fmt.Errorf("s3: parse URL: %w", err)
			}
			return openURL(u, cfg)
		}
		return storage.OpenDefault(ctx, rawURL)
	}
}

func openURL(u *url.URL, cfg Config) (storage.Bucket, error) {
	if u.Host == "" {
		return nil, fmt.Errorf("s3: URL %q has no bucket: use s3://bucket/prefix", u.Redacted())
	}
	if u.User != nil {
		return nil, fmt.Errorf("s3: URL %q: credentials in URLs are not supported; use AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY", u.Redacted())
	}
	for name, vs := range u.Query() {
		v := vs[len(vs)-1]
		switch name {
		case "region":
			cfg.Region = v
		case "endpoint":
			cfg.Endpoint = v
		case "path_style":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return nil, fmt.Errorf("s3: URL parameter path_style=%q: %w", v, err)
			}
			cfg.PathStyle = b
		default:
			return nil, fmt.Errorf("s3: unknown URL parameter %q (known: region, endpoint, path_style)", name)
		}
	}
	c, err := New(cfg)
	if err != nil {
		return nil, err
	}
	return storage.Sub(c.Bucket(u.Host), strings.Trim(u.Path, "/"))
}
