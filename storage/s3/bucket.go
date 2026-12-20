package s3

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/uhstray-io/stream/storage"
)

// Bucket is a storage.Bucket for one S3 bucket. Create it with
// Client.Bucket. To scope it to a key prefix, wrap it with storage.Sub.
type Bucket struct {
	c    *Client
	name string
}

var (
	_ storage.Bucket      = (*Bucket)(nil)
	_ storage.RangeOpener = (*Bucket)(nil)
)

// Bucket returns a handle for the named bucket. It does not contact S3.
func (c *Client) Bucket(name string) *Bucket {
	return &Bucket{c: c, name: name}
}

// Name returns the bucket name.
func (b *Bucket) Name() string { return b.name }

func etag(h string) string { return strings.Trim(h, `"`) }

// Stat implements storage.Bucket with HeadObject. A HEAD response has no
// body, so S3 cannot say whether the key or the whole bucket is missing: Stat
// in a bucket that does not exist also returns an error matching
// storage.ErrNotExist (Open and List report NoSuchBucket).
func (b *Bucket) Stat(ctx context.Context, key string) (storage.ObjectInfo, error) {
	if err := storage.ValidateKey(key); err != nil {
		return storage.ObjectInfo{}, err
	}
	h, err := b.head(ctx, key)
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	size, _ := strconv.ParseInt(h.Get("Content-Length"), 10, 64)
	info := storage.ObjectInfo{Key: key, Size: size, ETag: etag(h.Get("ETag"))}
	if t, err := http.ParseTime(h.Get("Last-Modified")); err == nil {
		info.ModTime = t
	}
	return info, nil
}

// head sends HeadObject and returns the response headers.
func (b *Bucket) head(ctx context.Context, key string) (http.Header, error) {
	resp, err := b.c.do(ctx, &request{op: "HeadObject", method: http.MethodHead, bucket: b.name, key: key})
	if err != nil {
		return nil, err
	}
	drain(resp.Body)
	if resp.Header.Get("Content-Length") == "" {
		resp.Header.Set("Content-Length", strconv.FormatInt(resp.ContentLength, 10))
	}
	return resp.Header, nil
}

// Open implements storage.Bucket with GetObject. The returned reader streams
// the body; it must be closed.
func (b *Bucket) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := storage.ValidateKey(key); err != nil {
		return nil, err
	}
	resp, err := b.c.do(ctx, &request{op: "GetObject", method: http.MethodGet, bucket: b.name, key: key})
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

// OpenRange implements storage.RangeOpener with a Range header on
// GetObject, so only the bytes of the range cross the network. The returned
// reader streams the body; it must be closed.
//
// S3 answers a range request with 206 and the bytes asked for, clamped to
// the end of the object. An offset at or past the end gets 416, which is
// reported as a reader with no bytes rather than as an error, because the
// object's length is the caller's business. A store or a proxy that ignores
// the Range header answers 200 with the whole object; the range is then cut
// out of that stream, so the caller still gets the bytes it asked for.
func (bucket *Bucket) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if err := storage.ValidateRange(offset, length); err != nil {
		return nil, err
	}
	if err := storage.ValidateKey(key); err != nil {
		return nil, err
	}
	last := offset + length - 1
	if last < offset {
		last = math.MaxInt64 // the length runs past what an int64 holds
	}
	resp, err := bucket.c.do(ctx, &request{
		op: "GetObject", method: http.MethodGet, bucket: bucket.name, key: key,
		header: http.Header{"Range": {fmt.Sprintf("bytes=%d-%d", offset, last)}},
	})
	if err != nil {
		var apiErr *Error
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusRequestedRangeNotSatisfiable {
			return emptyBody(), nil // the object ends at or before offset
		}
		return nil, err
	}
	if resp.StatusCode != http.StatusPartialContent && offset > 0 {
		// The store sent the whole object; skip to the range.
		if _, err := io.CopyN(io.Discard, resp.Body, offset); err != nil {
			resp.Body.Close()
			if errors.Is(err, io.EOF) {
				return emptyBody(), nil
			}
			return nil, fmt.Errorf("s3: GetObject %s/%s: skip %d bytes: %w", bucket.name, key, offset, err)
		}
	}
	return &rangeBody{limited: io.LimitReader(resp.Body, length), body: resp.Body}, nil
}

// rangeBody reads at most a range's length from a response body and closes
// that body.
type rangeBody struct {
	limited io.Reader
	body    io.ReadCloser
}

func (ranged *rangeBody) Read(buf []byte) (int, error) { return ranged.limited.Read(buf) }

func (ranged *rangeBody) Close() error { return ranged.body.Close() }

// emptyBody is the reader of a range that begins at or past the end of an
// object: it reports io.EOF at once.
func emptyBody() io.ReadCloser { return io.NopCloser(bytes.NewReader(nil)) }

// Put implements storage.Bucket with PutObject. S3 replaces objects
// atomically. The body is read fully into memory first.
func (b *Bucket) Put(ctx context.Context, key string, r io.Reader) error {
	_, err := b.put(ctx, "PutObject", key, r, nil)
	return err
}

// putIDHeader carries a random per-call token stored with each
// PutIfAbsent object as user metadata, so that a writer can recognise its
// own object after an ambiguous retry.
const putIDHeader = "X-Amz-Meta-Stream-Put-Id"

// PutIfAbsent implements storage.Bucket with a conditional PutObject
// (If-None-Match: *). A 412 response is reported as storage.ErrExists.
//
// Each call stores a random token as user metadata (x-amz-meta-stream-put-id).
// If an earlier attempt failed ambiguously (a network error or a 5xx that
// the server may have applied) and a retry then gets 412, PutIfAbsent reads
// the stored object's token with HeadObject and reports success only if it
// is this call's token. A different writer that stored identical bytes in
// between still loses, so exactly one caller wins whatever the content. If
// the store does not return user metadata, the ambiguous case is reported as
// ErrExists (a false loss, never a false win).
func (b *Bucket) PutIfAbsent(ctx context.Context, key string, r io.Reader) error {
	var id [16]byte
	rand.Read(id[:])
	token := hex.EncodeToString(id[:])
	req, err := b.put(ctx, "PutObject", key, r, http.Header{"If-None-Match": {"*"}, putIDHeader: {token}})
	if err == nil || !errors.Is(err, storage.ErrExists) || !req.ambiguous {
		return err
	}
	if h, herr := b.head(ctx, key); herr == nil && h.Get(putIDHeader) == token {
		return nil
	}
	return err
}

func (b *Bucket) put(ctx context.Context, op, key string, r io.Reader, header http.Header) (*request, error) {
	if err := storage.ValidateKey(key); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(ctxReader{ctx, r})
	if err != nil {
		return nil, fmt.Errorf("s3: %s %s/%s: read body: %w", op, b.name, key, err)
	}
	if data == nil {
		data = []byte{} // send Content-Length: 0
	}
	if header == nil {
		header = http.Header{}
	}
	header.Set("Content-Type", "application/octet-stream")
	req := &request{op: op, method: http.MethodPut, bucket: b.name, key: key, header: header, body: data}
	resp, err := b.c.do(ctx, req)
	if err != nil {
		return req, err
	}
	drain(resp.Body)
	return req, nil
}

// Delete implements storage.Bucket with DeleteObject.
func (b *Bucket) Delete(ctx context.Context, key string) error {
	if err := storage.ValidateKey(key); err != nil {
		return err
	}
	resp, err := b.c.do(ctx, &request{op: "DeleteObject", method: http.MethodDelete, bucket: b.name, key: key})
	if err != nil {
		if errors.Is(err, storage.ErrNotExist) {
			return nil
		}
		return err
	}
	drain(resp.Body)
	return nil
}

type listResult struct {
	// XMLName makes the decoder reject a reply that is not a listing. A
	// proxy, a wrong endpoint or a store that is not S3 can answer 200
	// with some other XML, and without this that decoded into an empty
	// listing: the folder looked empty, and a caller that acts on empty
	// acts on a lie.
	XMLName               xml.Name    `xml:"ListBucketResult"`
	IsTruncated           bool        `xml:"IsTruncated"`
	NextContinuationToken string      `xml:"NextContinuationToken"`
	EncodingType          string      `xml:"EncodingType"`
	Contents              []listEntry `xml:"Contents"`
}

type listEntry struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
}

// List implements storage.Bucket with ListObjectsV2, fetching pages lazily
// as the caller iterates. Keys are requested URL-encoded so that keys with
// characters XML 1.0 cannot carry survive the round trip.
func (b *Bucket) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	return b.ListFrom(ctx, prefix, "")
}

// ListFrom implements storage.RangeLister with the ListObjectsV2 start-after
// parameter, so S3 never sends the skipped keys. The parameter goes on the
// first request only: after that the continuation token says where the page
// begins. A store that speaks the protocol but ignores the parameter sends
// the skipped keys too, and they are dropped here.
func (bucket *Bucket) ListFrom(ctx context.Context, prefix, after string) iter.Seq2[storage.ObjectInfo, error] {
	return func(yield func(storage.ObjectInfo, error) bool) {
		if !keysCanStartWith(prefix) {
			// No valid key starts with it, so nothing is listed. MinIO
			// refuses such a prefix (a ".." segment) with 400, which
			// would make an empty answer an error.
			return
		}
		token := ""
		for {
			q := url.Values{"list-type": {"2"}, "encoding-type": {"url"}}
			if prefix != "" {
				q.Set("prefix", prefix)
			}
			switch {
			case token != "":
				q.Set("continuation-token", token)
			case after != "":
				q.Set("start-after", after)
			}
			page, err := bucket.listPage(ctx, q)
			if err != nil {
				yield(storage.ObjectInfo{}, err)
				return
			}
			for _, e := range page.Contents {
				info, err := e.info(page.EncodingType)
				if err != nil {
					yield(storage.ObjectInfo{}, fmt.Errorf("s3: ListObjectsV2 %s: %w", bucket.name, err))
					return
				}
				if after != "" && info.Key <= after {
					continue
				}
				if !yield(info, nil) {
					return
				}
			}
			if !page.IsTruncated {
				return
			}
			if page.NextContinuationToken == "" {
				yield(storage.ObjectInfo{}, fmt.Errorf("s3: ListObjectsV2 %s: truncated page without a continuation token", bucket.name))
				return
			}
			token = page.NextContinuationToken
		}
	}
}

// keysCanStartWith reports whether a key that storage.ValidateKey accepts
// can start with prefix: every segment that a '/' ends in prefix must be
// one that a valid key can have.
func keysCanStartWith(prefix string) bool {
	if strings.ContainsAny(prefix, "\\\x00") || !utf8.ValidString(prefix) {
		return false
	}
	end := strings.LastIndexByte(prefix, '/')
	if end < 0 {
		return true
	}
	for segment := range strings.SplitSeq(prefix[:end], "/") {
		if segment == "" || segment == "." || segment == ".." {
			return false
		}
	}
	return true
}

func (b *Bucket) listPage(ctx context.Context, q url.Values) (*listResult, error) {
	resp, err := b.c.do(ctx, &request{op: "ListObjectsV2", method: http.MethodGet, bucket: b.name, query: q})
	if err != nil {
		return nil, err
	}
	defer drain(resp.Body)
	var page listResult
	if err := xml.NewDecoder(resp.Body).Decode(&page); err != nil {
		return nil, fmt.Errorf("s3: ListObjectsV2 %s: decode response: %w", b.name, err)
	}
	return &page, nil
}

func (e listEntry) info(encoding string) (storage.ObjectInfo, error) {
	key := e.Key
	if encoding == "url" {
		var err error
		if key, err = url.QueryUnescape(key); err != nil {
			return storage.ObjectInfo{}, fmt.Errorf("decode key %q: %w", e.Key, err)
		}
	}
	info := storage.ObjectInfo{Key: key, Size: e.Size, ETag: etag(e.ETag)}
	if t, err := time.Parse(time.RFC3339Nano, e.LastModified); err == nil {
		info.ModTime = t
	}
	return info, nil
}

// ctxReader fails reads once its context is done.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}
