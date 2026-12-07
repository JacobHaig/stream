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
	if u.Host == "" {
		return nil, fmt.Errorf("s3: URL %q has no bucket: use s3://bucket/prefix", u.Redacted())
	}
	if u.User != nil {
		return nil, fmt.Errorf("s3: URL %q: credentials in URLs are not supported; use AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY", u.Redacted())
	}
	var cfg Config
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
