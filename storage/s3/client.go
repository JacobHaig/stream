// Package s3 is a storage.Bucket backend for Amazon S3 and S3-compatible
// stores (MinIO, LocalStack, and others), written on net/http with no
// third-party dependencies.
//
// It implements the operations the Bucket contract needs: ListObjectsV2,
// GetObject (whole, or one byte range with a Range header), HeadObject,
// PutObject (with If-None-Match: * for PutIfAbsent) and DeleteObject,
// signed with AWS Signature Version 4. It supports
// virtual-hosted and path-style addressing, custom endpoints, session
// tokens, and retries with exponential backoff and jitter.
//
// Importing the package registers the "s3" URL scheme with storage.Open:
//
//	import _ "github.com/uhstray-io/stream/storage/s3"
//
//	b, err := storage.Open(ctx, "s3://my-bucket/some/prefix?region=eu-west-1")
//
// URL query parameters: region, endpoint (for example
// http://localhost:9000), and path_style (true or false). Credentials always
// come from the environment (see CredentialsFromEnv); they are never read
// from URLs.
//
// Limits of this version: PutObject is a single request with the body
// buffered in memory, so objects are limited by RAM and by the S3 single-PUT
// limit of 5 GiB (no multipart upload); a GetObject body that fails mid-way
// is not resumed; credentials come only from explicit configuration or the
// environment (no shared config files, instance metadata or SSO).
package s3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// Credentials are an AWS access key pair, plus a session token for temporary
// credentials.
type Credentials struct {
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
}

// CredentialsFromEnv reads AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and
// AWS_SESSION_TOKEN. It reports false if the key ID or the secret is unset.
func CredentialsFromEnv() (Credentials, bool) {
	c := Credentials{
		AccessKeyID:     os.Getenv("AWS_ACCESS_KEY_ID"),
		SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
		SessionToken:    os.Getenv("AWS_SESSION_TOKEN"),
	}
	return c, c.AccessKeyID != "" && c.SecretAccessKey != ""
}

// Config configures a Client. The zero value is valid: it uses the
// environment for the region and credentials, and the AWS endpoint.
type Config struct {
	// Region is the signing region. If empty, AWS_REGION, then
	// AWS_DEFAULT_REGION, then "us-east-1" is used.
	Region string

	// Endpoint is the service URL, such as "http://localhost:9000". A value
	// without a scheme gets "https://". If empty, AWS_ENDPOINT_URL_S3, then
	// AWS_ENDPOINT_URL, then "https://s3.<region>.amazonaws.com" is used.
	Endpoint string

	// PathStyle addresses buckets as <endpoint>/<bucket>/<key> rather than
	// <bucket>.<endpoint host>/<key>. Most self-hosted stores need it.
	// Buckets whose names are not valid DNS labels (for example names with
	// dots, which break TLS wildcard certificates) always use path style.
	PathStyle bool

	// Credentials sign requests. If AccessKeyID is empty, CredentialsFromEnv
	// is used, and New fails if that finds nothing, unless Anonymous is set.
	Credentials Credentials

	// Anonymous sends unsigned requests, for public buckets.
	Anonymous bool

	// HTTPClient sends requests. If nil, http.DefaultClient is used. The
	// client is copied and its redirect following is disabled: a redirect
	// from S3 means a wrong region or endpoint, and following it would
	// break the signature.
	HTTPClient *http.Client

	// MaxRetries is how many times a request is retried after a network
	// error, a 5xx response or throttling. Zero means 4; a negative value
	// disables retries.
	MaxRetries int

	// RetryBaseDelay and RetryMaxDelay bound the exponential backoff with
	// full jitter between attempts. They default to 100ms and 5s.
	RetryBaseDelay time.Duration
	RetryMaxDelay  time.Duration
}

// Client sends signed requests to one S3 endpoint. It is safe for
// concurrent use.
type Client struct {
	endpoint   *url.URL
	pathStyle  bool
	anonymous  bool
	signer     signer
	http       *http.Client
	maxRetries int
	baseDelay  time.Duration
	maxDelay   time.Duration
	now        func() time.Time
}

// New returns a Client for cfg.
func New(cfg Config) (*Client, error) {
	region := firstNonEmpty(cfg.Region, os.Getenv("AWS_REGION"), os.Getenv("AWS_DEFAULT_REGION"), "us-east-1")
	endpoint := firstNonEmpty(cfg.Endpoint, os.Getenv("AWS_ENDPOINT_URL_S3"), os.Getenv("AWS_ENDPOINT_URL"),
		"https://s3."+region+".amazonaws.com")
	if !strings.Contains(endpoint, "://") {
		endpoint = "https://" + endpoint
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("s3: endpoint: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("s3: endpoint %q: scheme must be http or https", endpoint)
	}
	if u.Host == "" || (u.Path != "" && u.Path != "/") || u.RawQuery != "" {
		return nil, fmt.Errorf("s3: endpoint %q must be scheme://host[:port] with no path or query", endpoint)
	}

	creds := cfg.Credentials
	if !cfg.Anonymous {
		if creds.AccessKeyID == "" {
			var ok bool
			if creds, ok = CredentialsFromEnv(); !ok {
				return nil, errors.New("s3: no credentials: set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, " +
					"or Config.Credentials, or Config.Anonymous for public buckets")
			}
		}
		if creds.SecretAccessKey == "" {
			return nil, errors.New("s3: credentials have an access key ID but no secret access key")
		}
	}

	hc := http.DefaultClient
	if cfg.HTTPClient != nil {
		hc = cfg.HTTPClient
	}
	hcCopy := *hc
	hcCopy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	c := &Client{
		endpoint:   &url.URL{Scheme: u.Scheme, Host: u.Host},
		pathStyle:  cfg.PathStyle,
		anonymous:  cfg.Anonymous,
		signer:     signer{creds: creds, region: region},
		http:       &hcCopy,
		maxRetries: cfg.MaxRetries,
		baseDelay:  cfg.RetryBaseDelay,
		maxDelay:   cfg.RetryMaxDelay,
		now:        time.Now,
	}
	switch {
	case c.maxRetries == 0:
		c.maxRetries = 4
	case c.maxRetries < 0:
		c.maxRetries = 0
	}
	if c.baseDelay <= 0 {
		c.baseDelay = 100 * time.Millisecond
	}
	if c.maxDelay <= 0 {
		c.maxDelay = 5 * time.Second
	}
	return c, nil
}

func firstNonEmpty(vs ...string) string {
	for _, v := range vs {
		if v != "" {
			return v
		}
	}
	return ""
}

// Region returns the signing region.
func (c *Client) Region() string { return c.signer.region }

// Endpoint returns the endpoint URL, such as "https://s3.us-east-1.amazonaws.com".
func (c *Client) Endpoint() string { return c.endpoint.String() }

// request is one logical S3 call; do turns it into one or more HTTP attempts.
type request struct {
	op     string // for errors, e.g. "GetObject"
	method string
	bucket string
	key    string // empty for bucket-level calls
	query  url.Values
	header http.Header
	body   []byte

	// ambiguous is set by do when an attempt may have been applied by the
	// server although the client saw a failure (network error or 5xx).
	ambiguous bool
}

// dnsCompatible reports whether a bucket name can be used as a host label
// for virtual-hosted addressing.
func dnsCompatible(bucket string) bool {
	if len(bucket) < 3 || len(bucket) > 63 {
		return false
	}
	for i := 0; i < len(bucket); i++ {
		c := bucket[i]
		if !('a' <= c && c <= 'z' || '0' <= c && c <= '9' || c == '-') {
			return false
		}
	}
	return bucket[0] != '-' && bucket[len(bucket)-1] != '-'
}

func (c *Client) target(bucket, key string) (host, path string) {
	if c.pathStyle || !dnsCompatible(bucket) {
		path = "/" + bucket
		if key != "" {
			path += "/" + key
		}
		return c.endpoint.Host, path
	}
	return bucket + "." + c.endpoint.Host, "/" + key
}

func (c *Client) newHTTPRequest(ctx context.Context, r *request) (*http.Request, error) {
	host, path := c.target(r.bucket, r.key)
	u := &url.URL{Scheme: c.endpoint.Scheme, Host: host, Path: path}
	if len(r.query) > 0 {
		u.RawQuery = canonicalQuery(r.query)
	}
	var body io.Reader
	if r.body != nil {
		body = bytes.NewReader(r.body)
	}
	req, err := http.NewRequestWithContext(ctx, r.method, u.String(), body)
	if err != nil {
		return nil, err
	}
	// NewRequest re-parses the URL; restore the exact path we sign.
	req.URL.Path = path
	for k, vs := range r.header {
		req.Header[k] = vs
	}
	// Stop the transport from asking for and silently decompressing gzip,
	// which would change stored bytes with a Content-Encoding.
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("User-Agent", "stream-s3/1")
	if c.anonymous {
		req.URL.RawPath = canonicalURI(req.URL.Path)
		return req, nil
	}
	payloadHash := emptyPayloadHash
	if len(r.body) > 0 {
		sum := sha256.Sum256(r.body)
		payloadHash = hex.EncodeToString(sum[:])
	}
	c.signer.sign(req, payloadHash, c.now())
	return req, nil
}

// do sends r, retrying transient failures, and returns a response with a
// 2xx status. Other statuses are returned as *Error.
func (c *Client) do(ctx context.Context, r *request) (*http.Response, error) {
	var lastErr error
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if err := c.backoff(ctx, attempt); err != nil {
				return nil, fmt.Errorf("s3: %s %s: %w (last error: %v)", r.op, c.resource(r), err, lastErr)
			}
		}
		req, err := c.newHTTPRequest(ctx, r)
		if err != nil {
			return nil, fmt.Errorf("s3: %s %s: %w", r.op, c.resource(r), err)
		}
		resp, err := c.http.Do(req)
		// Every attempt is charged, failures and retries included: the
		// store bills for requests it served, not for calls that succeeded.
		count(ctx, int64(len(r.body)), responseBytes(resp))
		if err != nil {
			if ctx.Err() != nil {
				return nil, fmt.Errorf("s3: %s %s: %w", r.op, c.resource(r), ctx.Err())
			}
			lastErr = fmt.Errorf("s3: %s %s: %w", r.op, c.resource(r), err)
			r.ambiguous = true
			if attempt < c.maxRetries {
				continue
			}
			return nil, lastErr
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return resp, nil
		}
		apiErr := c.readError(r, resp)
		if apiErr.StatusCode >= 500 {
			r.ambiguous = true
		}
		if apiErr.retryable() && attempt < c.maxRetries {
			lastErr = apiErr
			continue
		}
		return nil, apiErr
	}
}

// responseBytes is how many bytes the store will send back for a
// response, from its Content-Length. A response whose length the server
// did not declare counts as nothing: a guess would be charged to a
// pipeline's egress budget, and a budget acts on what it measured.
func responseBytes(resp *http.Response) int64 {
	if resp == nil || resp.ContentLength < 0 {
		return 0
	}
	return resp.ContentLength
}

// backoff sleeps before retry number attempt (1-based), using exponential
// backoff with full jitter.
func (c *Client) backoff(ctx context.Context, attempt int) error {
	ceiling := c.baseDelay << min(attempt-1, 30)
	if ceiling <= 0 || ceiling > c.maxDelay {
		ceiling = c.maxDelay
	}
	d := rand.N(ceiling) + 1
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) resource(r *request) string {
	if r.key == "" {
		return r.bucket
	}
	return r.bucket + "/" + r.key
}

// drain discards a little of a response body so the connection can be
// reused, then closes it.
func drain(body io.ReadCloser) {
	io.Copy(io.Discard, io.LimitReader(body, 64<<10))
	body.Close()
}
