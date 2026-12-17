// Package s3test provides an in-memory fake S3 server for tests.
//
// The server implements the subset of the S3 REST API that package
// storage/s3 uses (ListObjectsV2, GetObject, HeadObject, PutObject with
// If-None-Match: *, DeleteObject, plus CreateBucket and HeadBucket), in both
// path-style and virtual-hosted addressing. Every request must carry a valid
// AWS Signature Version 4 header signature for the server's credentials, and
// the server checks the signed payload hash against the body. The signature
// check is written independently of the client's signer, so the two check
// each other.
//
// PutObject stores x-amz-meta-* headers and GetObject and HeadObject return
// them, as S3 does. GetObject honours a "bytes=first-last" Range header: it
// answers 206 with the bytes asked for, clamped to the object, and 416 when
// the range starts at or past the end of the object. WithoutRanges turns
// that off, to test a store that ignores the header.
//
// Typical use with a client:
//
//	srv := s3test.NewServer(t)
//	b := srv.Bucket(t, "lake") // a storage.Bucket backed by bucket "lake"
//
// Typical use with code that takes URLs, with the server's settings carried
// by an explicit opener (parallel-safe; several servers can coexist):
//
//	srv := s3test.NewServer(t)
//	srv.CreateBucket("lake")
//	ctx := storage.WithOpener(t.Context(), srv.Opener())
//	b, err := storage.Open(ctx, "s3://lake/tables/orders")
//
// Or with credentials in the environment (such a test cannot call
// t.Parallel):
//
//	srv := s3test.NewServer(t)
//	srv.SetEnv(t)
//	u := srv.URL("lake", "tables/orders") // s3://lake/tables/orders?endpoint=...&region=...&path_style=true
//	b, err := storage.Open(ctx, u)
package s3test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3"
)

// virtualHostDomain is the endpoint host used by VirtualHostConfig. Clients
// from that config dial the server whatever host name they ask for.
const virtualHostDomain = "s3.test"

// Server is a fake S3 endpoint. It is safe for concurrent use.
type Server struct {
	// Endpoint is the server's base URL, such as "http://127.0.0.1:54321".
	Endpoint string
	// Region is the region requests must be signed for.
	Region string
	// Credentials are the only credentials the server accepts.
	Credentials s3.Credentials

	srv              *httptest.Server
	pageSize         int
	ignoreRanges     bool
	ignoreStartAfter bool

	mu       sync.Mutex
	buckets  map[string]map[string]*object
	faults   []*Fault
	requests int
	nextID   int
}

type object struct {
	data    []byte
	modTime time.Time
	etag    string
	meta    http.Header // x-amz-meta-* headers, returned by GET and HEAD
}

// Option configures a Server.
type Option func(*Server)

// WithRegion sets the region requests must be signed for (default
// "us-east-1").
func WithRegion(region string) Option { return func(s *Server) { s.Region = region } }

// WithCredentials sets the credentials the server accepts. A non-empty
// SessionToken must then be sent and signed with every request.
func WithCredentials(c s3.Credentials) Option { return func(s *Server) { s.Credentials = c } }

// WithPageSize sets the most keys a ListObjectsV2 page returns (default
// 1000), to exercise client pagination.
func WithPageSize(n int) Option { return func(s *Server) { s.pageSize = n } }

// WithoutRanges makes GetObject ignore a Range header and answer 200 with
// the whole object, as a store or a proxy that does not support ranges
// does. Without it the server honours ranges, as S3 does.
func WithoutRanges() Option { return func(srv *Server) { srv.ignoreRanges = true } }

// WithoutStartAfter makes ListObjectsV2 ignore the start-after parameter and
// list from the start, as some stores that speak the S3 protocol do.
func WithoutStartAfter() Option { return func(srv *Server) { srv.ignoreStartAfter = true } }

// NewServer starts a server and registers its shutdown with t.Cleanup.
func NewServer(t testing.TB, opts ...Option) *Server {
	t.Helper()
	server := Start(opts...)
	t.Cleanup(server.Close)
	return server
}

// Start starts a server that the caller stops with Close. It is NewServer
// for code that has no testing.TB, such as a benchmark harness under
// bench/; a test uses NewServer.
func Start(opts ...Option) *Server {
	server := &Server{
		Region: "us-east-1",
		Credentials: s3.Credentials{
			AccessKeyID:     "AKIDS3TEST",
			SecretAccessKey: "s3test-secret-key",
		},
		pageSize: 1000,
		buckets:  make(map[string]map[string]*object),
	}
	for _, opt := range opts {
		opt(server)
	}
	server.srv = httptest.NewServer(server)
	server.Endpoint = server.srv.URL
	return server
}

// Close stops a server started by Start. NewServer closes its own.
func (server *Server) Close() { server.srv.Close() }

// CreateBucket creates an empty bucket if it does not exist.
func (s *Server) CreateBucket(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[name] == nil {
		s.buckets[name] = make(map[string]*object)
	}
}

// Config returns a path-style client configuration for the server, with
// short retry delays.
func (s *Server) Config() s3.Config {
	return s3.Config{
		Region:         s.Region,
		Endpoint:       s.Endpoint,
		PathStyle:      true,
		Credentials:    s.Credentials,
		RetryBaseDelay: time.Millisecond,
		RetryMaxDelay:  10 * time.Millisecond,
	}
}

// VirtualHostConfig returns a virtual-hosted client configuration: requests
// go to <bucket>.s3.test:<port>, and the configured HTTP client dials the
// server for every host name.
func (s *Server) VirtualHostConfig() s3.Config {
	cfg := s.Config()
	_, port, _ := net.SplitHostPort(s.srv.Listener.Addr().String())
	cfg.Endpoint = "http://" + virtualHostDomain + ":" + port
	cfg.PathStyle = false
	addr := s.srv.Listener.Addr().String()
	var d net.Dialer
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return d.DialContext(ctx, network, addr)
	}
	cfg.HTTPClient = &http.Client{Transport: tr}
	return cfg
}

// Client returns a path-style client for the server.
func (s *Server) Client(t testing.TB) *s3.Client {
	t.Helper()
	c, err := s3.New(s.Config())
	if err != nil {
		t.Fatalf("s3test: %v", err)
	}
	return c
}

// Bucket creates the named bucket if needed and returns a storage.Bucket
// for it, using a path-style client.
func (s *Server) Bucket(t testing.TB, name string) storage.Bucket {
	t.Helper()
	s.CreateBucket(name)
	return s.Client(t).Bucket(name)
}

// URL creates the named bucket if needed and returns an s3:// URL for
// storage.Open that addresses bucket/prefix on this server. The credentials
// are not in the URL: call SetEnv, or set them in the environment yourself.
func (s *Server) URL(bucket, prefix string) string {
	s.CreateBucket(bucket)
	q := url.Values{"endpoint": {s.Endpoint}, "region": {s.Region}, "path_style": {"true"}}
	u := url.URL{Scheme: "s3", Host: bucket, Path: "/" + strings.Trim(prefix, "/"), RawQuery: q.Encode()}
	return u.String()
}

// Opener returns a storage.Opener that opens s3:// URLs on this server with
// its credentials, region and endpoint (path style), and other URLs with
// storage.OpenDefault. Unlike SetEnv it touches no process-wide state, so
// tests that use it can run in parallel and can use several servers at once:
// pass it to an option such as files.Opener, or carry it on the context
// with storage.WithOpener, and use plain s3://bucket/prefix URLs. Buckets are
// not created; call CreateBucket.
func (s *Server) Opener() storage.Opener { return s3.Opener(s.Config()) }

// SetEnv sets AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN and
// AWS_REGION to the server's values for the duration of the test, with
// t.Setenv (so the test cannot be parallel).
func (s *Server) SetEnv(t testing.TB) {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", s.Credentials.AccessKeyID)
	t.Setenv("AWS_SECRET_ACCESS_KEY", s.Credentials.SecretAccessKey)
	t.Setenv("AWS_SESSION_TOKEN", s.Credentials.SessionToken)
	t.Setenv("AWS_REGION", s.Region)
}

// Object returns a stored object's content, for assertions.
func (s *Server) Object(bucket, key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.buckets[bucket][key]
	if !ok {
		return nil, false
	}
	return slices.Clone(o.data), true
}

// Keys returns the sorted keys in a bucket, for assertions.
func (s *Server) Keys(bucket string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Sorted(maps.Keys(s.buckets[bucket]))
}

// Requests returns how many requests the server has received, including
// rejected ones.
func (s *Server) Requests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests
}

// Fault makes matching requests fail with an error response.
type Fault struct {
	// Method restricts the fault to one HTTP method; empty matches all.
	Method string
	// Key restricts the fault to one object key; empty matches all.
	Key string
	// Status is the response status, such as 500 or 503.
	Status int
	// Code is the S3 error code; it defaults to "InternalError" for 5xx and
	// "SlowDown" for 503.
	Code string
	// AfterApply applies the request before failing it, to simulate a
	// response lost after the server committed the change.
	AfterApply bool
	// Times is how many matching requests fail; zero means once.
	Times int
}

// InjectFault queues a fault. Faults are matched in the order they were
// injected, after signature verification.
func (s *Server) InjectFault(f Fault) {
	if f.Times <= 0 {
		f.Times = 1
	}
	if f.Code == "" {
		f.Code = "InternalError"
		if f.Status == http.StatusServiceUnavailable {
			f.Code = "SlowDown"
		}
	}
	s.mu.Lock()
	s.faults = append(s.faults, &f)
	s.mu.Unlock()
}

func (s *Server) takeFault(method, key string) *Fault {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, f := range s.faults {
		if (f.Method == "" || f.Method == method) && (f.Key == "" || f.Key == key) {
			f.Times--
			if f.Times == 0 {
				s.faults = slices.Delete(s.faults, i, i+1)
			}
			return f
		}
	}
	return nil
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests++
	s.nextID++
	reqID := fmt.Sprintf("S3TEST%08d", s.nextID)
	s.mu.Unlock()
	w.Header().Set("X-Amz-Request-Id", reqID)

	bucket, key, ok := s.route(r)
	if !ok {
		s.fail(w, r, http.StatusBadRequest, "InvalidURI", "cannot route request", reqID)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		s.fail(w, r, http.StatusBadRequest, "IncompleteBody", err.Error(), reqID)
		return
	}
	if status, code, msg := s.verify(r, body); status != 0 {
		s.fail(w, r, status, code, msg, reqID)
		return
	}
	if f := s.takeFault(r.Method, key); f != nil {
		if f.AfterApply {
			s.apply(httptest.NewRecorder(), r, bucket, key, body, reqID)
		}
		s.fail(w, r, f.Status, f.Code, "injected fault", reqID)
		return
	}
	s.apply(w, r, bucket, key, body, reqID)
}

// route extracts the bucket and key from the request's host and path.
func (s *Server) route(r *http.Request) (bucket, key string, ok bool) {
	rawPath, _, _ := strings.Cut(r.RequestURI, "?")
	path, err := url.PathUnescape(rawPath)
	if err != nil || !strings.HasPrefix(path, "/") {
		return "", "", false
	}
	host := r.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	for _, base := range []string{virtualHostDomain, "127.0.0.1", "localhost", "[::1]", "::1"} {
		if b, found := strings.CutSuffix(host, "."+base); found && b != "" {
			return b, strings.TrimPrefix(path, "/"), true
		}
	}
	bucket, key, _ = strings.Cut(strings.TrimPrefix(path, "/"), "/")
	return bucket, key, bucket != ""
}

func (s *Server) apply(w http.ResponseWriter, r *http.Request, bucket, key string, body []byte, reqID string) {
	if key == "" {
		s.bucketOp(w, r, bucket, reqID)
		return
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		s.getObject(w, r, bucket, key, reqID)
	case http.MethodPut:
		s.putObject(w, r, bucket, key, body, reqID)
	case http.MethodDelete:
		s.mu.Lock()
		objs := s.buckets[bucket]
		delete(objs, key)
		s.mu.Unlock()
		if objs == nil {
			s.fail(w, r, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", reqID)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		s.fail(w, r, http.StatusMethodNotAllowed, "MethodNotAllowed", "method not allowed on an object", reqID)
	}
}

// getObject serves GET and HEAD. Stored objects are immutable, so the body
// is written without holding the lock: a client that reads slowly must not
// block other requests.
func (s *Server) getObject(w http.ResponseWriter, r *http.Request, bucket, key, reqID string) {
	s.mu.Lock()
	objs := s.buckets[bucket]
	o := objs[key]
	s.mu.Unlock()
	if objs == nil {
		s.fail(w, r, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", reqID)
		return
	}
	if o == nil {
		s.fail(w, r, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.", reqID)
		return
	}
	data := o.data
	status := http.StatusOK
	contentRange := ""
	if spec := r.Header.Get("Range"); spec != "" && !s.ignoreRanges {
		first, last, satisfiable := byteRange(spec, int64(len(o.data)))
		if !satisfiable {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(o.data)))
			s.fail(w, r, http.StatusRequestedRangeNotSatisfiable, "InvalidRange",
				"The requested range is not satisfiable", reqID)
			return
		}
		data = o.data[first : last+1]
		status = http.StatusPartialContent
		contentRange = fmt.Sprintf("bytes %d-%d/%d", first, last, len(o.data))
	}
	h := w.Header()
	h.Set("Content-Length", strconv.Itoa(len(data)))
	h.Set("Content-Type", "application/octet-stream")
	h.Set("ETag", `"`+o.etag+`"`)
	h.Set("Last-Modified", o.modTime.UTC().Format(http.TimeFormat))
	if contentRange != "" {
		h.Set("Content-Range", contentRange)
	}
	for k, vs := range o.meta {
		h[k] = vs
	}
	w.WriteHeader(status)
	if r.Method == http.MethodGet {
		w.Write(data)
	}
}

// byteRange parses a "bytes=first-last" header, the only form package s3
// sends, against an object of size bytes. It returns the first and last
// byte to send, clamped to the object, and reports false when the range
// starts at or past the end of the object or cannot be parsed, which S3
// answers with 416.
func byteRange(spec string, size int64) (first, last int64, satisfiable bool) {
	rest, found := strings.CutPrefix(spec, "bytes=")
	if !found {
		return 0, 0, false
	}
	firstText, lastText, found := strings.Cut(rest, "-")
	if !found {
		return 0, 0, false
	}
	first, err := strconv.ParseInt(firstText, 10, 64)
	if err != nil || first < 0 || first >= size {
		return 0, 0, false
	}
	last = size - 1
	if lastText != "" {
		if last, err = strconv.ParseInt(lastText, 10, 64); err != nil || last < first {
			return 0, 0, false
		}
	}
	return first, min(last, size-1), true
}

func (s *Server) putObject(w http.ResponseWriter, r *http.Request, bucket, key string, body []byte, reqID string) {
	inm := r.Header.Get("If-None-Match")
	if inm != "" && inm != "*" {
		s.fail(w, r, http.StatusNotImplemented, "NotImplemented", "only If-None-Match: * is supported", reqID)
		return
	}
	sum := md5.Sum(body)
	o := &object{data: body, modTime: time.Now().Truncate(time.Second), etag: hex.EncodeToString(sum[:]), meta: http.Header{}}
	for k, vs := range r.Header {
		if strings.HasPrefix(strings.ToLower(k), "x-amz-meta-") {
			o.meta[k] = slices.Clone(vs)
		}
	}
	s.mu.Lock()
	objs := s.buckets[bucket]
	_, exists := objs[key]
	if objs != nil && !(inm == "*" && exists) {
		objs[key] = o
	}
	s.mu.Unlock()
	switch {
	case objs == nil:
		s.fail(w, r, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", reqID)
	case inm == "*" && exists:
		s.fail(w, r, http.StatusPreconditionFailed, "PreconditionFailed",
			"At least one of the pre-conditions you specified did not hold", reqID)
	default:
		w.Header().Set("ETag", `"`+o.etag+`"`)
		w.WriteHeader(http.StatusOK)
	}
}

func (s *Server) bucketOp(w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	switch r.Method {
	case http.MethodPut:
		s.CreateBucket(bucket)
		w.WriteHeader(http.StatusOK)
		return
	case http.MethodHead, http.MethodGet:
	default:
		s.fail(w, r, http.StatusMethodNotAllowed, "MethodNotAllowed", "method not allowed on a bucket", reqID)
		return
	}
	s.mu.Lock()
	objs := s.buckets[bucket]
	s.mu.Unlock()
	if objs == nil {
		s.fail(w, r, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", reqID)
		return
	}
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	s.list(w, r, bucket, reqID)
}

type listBucketResult struct {
	XMLName               xml.Name    `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListBucketResult"`
	Name                  string      `xml:"Name"`
	Prefix                string      `xml:"Prefix"`
	KeyCount              int         `xml:"KeyCount"`
	MaxKeys               int         `xml:"MaxKeys"`
	EncodingType          string      `xml:"EncodingType,omitempty"`
	IsTruncated           bool        `xml:"IsTruncated"`
	ContinuationToken     string      `xml:"ContinuationToken,omitempty"`
	NextContinuationToken string      `xml:"NextContinuationToken,omitempty"`
	StartAfter            string      `xml:"StartAfter,omitempty"`
	Contents              []listEntry `xml:"Contents"`
}

type listEntry struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int    `xml:"Size"`
	StorageClass string `xml:"StorageClass"`
}

func (s *Server) list(w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	q := r.URL.Query()
	if q.Get("list-type") != "2" {
		s.fail(w, r, http.StatusNotImplemented, "NotImplemented", "only ListObjectsV2 (list-type=2) is supported", reqID)
		return
	}
	if q.Get("delimiter") != "" {
		s.fail(w, r, http.StatusNotImplemented, "NotImplemented", "delimiter is not supported", reqID)
		return
	}
	enc := q.Get("encoding-type")
	if enc != "" && enc != "url" {
		s.fail(w, r, http.StatusBadRequest, "InvalidArgument", "Invalid Encoding Method specified in Request", reqID)
		return
	}
	maxKeys := s.pageSize
	if v := q.Get("max-keys"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			s.fail(w, r, http.StatusBadRequest, "InvalidArgument", "invalid max-keys", reqID)
			return
		}
		maxKeys = min(n, s.pageSize)
	}
	prefix := q.Get("prefix")
	after := q.Get("start-after")
	if s.ignoreStartAfter {
		after = ""
	}
	token := q.Get("continuation-token")
	if token != "" {
		k, err := base64.RawURLEncoding.DecodeString(token)
		if err != nil {
			s.fail(w, r, http.StatusBadRequest, "InvalidArgument", "The continuation token provided is incorrect", reqID)
			return
		}
		after = string(k)
	}

	s.mu.Lock()
	var keys []string
	for k := range s.buckets[bucket] {
		if strings.HasPrefix(k, prefix) && k > after {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	res := listBucketResult{Name: bucket, Prefix: prefix, MaxKeys: maxKeys, ContinuationToken: token,
		StartAfter: q.Get("start-after"), EncodingType: enc}
	if len(keys) > maxKeys {
		keys = keys[:maxKeys]
		res.IsTruncated = true
		res.NextContinuationToken = base64.RawURLEncoding.EncodeToString([]byte(keys[len(keys)-1]))
	}
	for _, k := range keys {
		o := s.buckets[bucket][k]
		name := k
		if enc == "url" {
			name = url.QueryEscape(k)
		}
		res.Contents = append(res.Contents, listEntry{
			Key:          name,
			LastModified: o.modTime.UTC().Format("2006-01-02T15:04:05.000Z"),
			ETag:         `"` + o.etag + `"`,
			Size:         len(o.data),
			StorageClass: "STANDARD",
		})
	}
	s.mu.Unlock()
	res.KeyCount = len(res.Contents)
	if enc == "url" {
		res.Prefix = url.QueryEscape(prefix)
	}

	var buf bytes.Buffer
	buf.WriteString(xml.Header)
	if err := xml.NewEncoder(&buf).Encode(res); err != nil {
		s.fail(w, r, http.StatusInternalServerError, "InternalError", err.Error(), reqID)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Write(buf.Bytes())
}

type errorResponse struct {
	XMLName   xml.Name `xml:"Error"`
	Code      string   `xml:"Code"`
	Message   string   `xml:"Message"`
	Resource  string   `xml:"Resource"`
	RequestID string   `xml:"RequestId"`
}

func (s *Server) fail(w http.ResponseWriter, r *http.Request, status int, code, msg, reqID string) {
	if r.Method == http.MethodHead {
		w.WriteHeader(status)
		return
	}
	var buf bytes.Buffer
	buf.WriteString(xml.Header)
	xml.NewEncoder(&buf).Encode(errorResponse{Code: code, Message: msg, Resource: r.URL.Path, RequestID: reqID})
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	w.Write(buf.Bytes())
}

// verify checks the request's SigV4 signature and payload hash. It returns
// a zero status if the request is authentic.
func (s *Server) verify(r *http.Request, body []byte) (status int, code, msg string) {
	const algo = "AWS4-HMAC-SHA256"
	forbidden := func(code, format string, args ...any) (int, string, string) {
		return http.StatusForbidden, code, fmt.Sprintf(format, args...)
	}
	auth := r.Header.Get("Authorization")
	rest, ok := strings.CutPrefix(auth, algo+" ")
	if !ok {
		return forbidden("AccessDenied", "missing or non-SigV4 Authorization header")
	}
	fields := map[string]string{}
	for part := range strings.SplitSeq(rest, ",") {
		k, v, _ := strings.Cut(strings.TrimSpace(part), "=")
		fields[k] = v
	}
	cred := strings.Split(fields["Credential"], "/")
	if len(cred) != 5 || cred[4] != "aws4_request" || cred[3] != "s3" {
		return forbidden("AuthorizationHeaderMalformed", "malformed credential %q", fields["Credential"])
	}
	if cred[0] != s.Credentials.AccessKeyID {
		return forbidden("InvalidAccessKeyId", "unknown access key %q", cred[0])
	}
	if cred[2] != s.Region {
		return http.StatusBadRequest, "AuthorizationHeaderMalformed",
			fmt.Sprintf("the region %q is wrong; expecting %q", cred[2], s.Region)
	}
	amzDate := r.Header.Get("X-Amz-Date")
	if len(amzDate) != len("20060102T150405Z") || amzDate[:8] != cred[1] {
		return forbidden("AccessDenied", "X-Amz-Date %q does not match credential date %q", amzDate, cred[1])
	}
	signed := strings.Split(fields["SignedHeaders"], ";")
	for _, required := range []string{"host", "x-amz-date", "x-amz-content-sha256"} {
		if !slices.Contains(signed, required) {
			return forbidden("AccessDenied", "header %q must be signed", required)
		}
	}
	if tok := s.Credentials.SessionToken; tok != "" {
		if r.Header.Get("X-Amz-Security-Token") != tok || !slices.Contains(signed, "x-amz-security-token") {
			return forbidden("InvalidToken", "missing, wrong or unsigned session token")
		}
	}
	payloadHash := r.Header.Get("X-Amz-Content-Sha256")
	if payloadHash != "UNSIGNED-PAYLOAD" {
		sum := sha256.Sum256(body)
		if payloadHash != hex.EncodeToString(sum[:]) {
			return http.StatusBadRequest, "XAmzContentSHA256Mismatch",
				"The provided 'x-amz-content-sha256' header does not match what was computed."
		}
	}

	creq := serverCanonicalRequest(r, signed, payloadHash)
	h := sha256.Sum256([]byte(creq))
	scope := strings.Join(cred[1:], "/")
	sts := algo + "\n" + amzDate + "\n" + scope + "\n" + hex.EncodeToString(h[:])
	key := []byte("AWS4" + s.Credentials.SecretAccessKey)
	for _, part := range cred[1:] {
		key = hmacSum(key, part)
	}
	want := hex.EncodeToString(hmacSum(key, sts))
	if !hmac.Equal([]byte(want), []byte(fields["Signature"])) {
		return forbidden("SignatureDoesNotMatch",
			"The request signature we calculated does not match the signature you provided. Canonical request:\n%s", creq)
	}
	return 0, "", ""
}

// serverCanonicalRequest rebuilds the canonical request from what arrived on
// the wire: the raw request URI and the received headers.
func serverCanonicalRequest(r *http.Request, signed []string, payloadHash string) string {
	rawPath, rawQuery, _ := strings.Cut(r.RequestURI, "?")
	path, _ := url.PathUnescape(rawPath)

	var b strings.Builder
	b.WriteString(r.Method + "\n")
	b.WriteString(awsEncode(path, false) + "\n")

	params, _ := url.ParseQuery(rawQuery)
	var pairs [][2]string
	for k, vs := range params {
		for _, v := range vs {
			pairs = append(pairs, [2]string{awsEncode(k, true), awsEncode(v, true)})
		}
	}
	slices.SortFunc(pairs, func(x, y [2]string) int {
		if c := strings.Compare(x[0], y[0]); c != 0 {
			return c
		}
		return strings.Compare(x[1], y[1])
	})
	for i, p := range pairs {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(p[0] + "=" + p[1])
	}
	b.WriteByte('\n')

	for _, name := range signed {
		var v string
		switch name {
		case "host":
			v = r.Host
		case "content-length":
			v = strconv.FormatInt(r.ContentLength, 10)
		default:
			vals := r.Header.Values(name)
			for i := range vals {
				vals[i] = strings.Join(strings.Fields(vals[i]), " ")
			}
			v = strings.Join(vals, ",")
		}
		b.WriteString(name + ":" + v + "\n")
	}
	b.WriteString("\n" + strings.Join(signed, ";") + "\n" + payloadHash)
	return b.String()
}

func awsEncode(s string, encodeSlash bool) string {
	var b strings.Builder
	for _, c := range []byte(s) {
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' ||
			strings.IndexByte("-._~", c) >= 0 || (c == '/' && !encodeSlash) {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func hmacSum(key []byte, data string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(data))
	return m.Sum(nil)
}
