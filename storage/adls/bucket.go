package adls

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// Bucket reads one container. storage.Open returns it, behind storage.Sub
// when the URL has a path.
type Bucket struct {
	client    *client
	container string
}

var (
	_ storage.Bucket      = (*Bucket)(nil)
	_ storage.RangeOpener = (*Bucket)(nil)
)

// Stat implements storage.Bucket. A directory is not an object.
func (bucket *Bucket) Stat(ctx context.Context, key string) (storage.ObjectInfo, error) {
	if err := storage.ValidateKey(key); err != nil {
		return storage.ObjectInfo{}, err
	}
	call := &request{operation: "GetProperties", method: http.MethodHead, container: bucket.container, key: key}
	resp, err := bucket.client.send(ctx, call)
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	resp.Body.Close()
	info, err := objectInfo(key, strconv.FormatInt(resp.ContentLength, 10), resp.Header.Get("ETag"), resp.Header.Get("Last-Modified"))
	if err != nil {
		return storage.ObjectInfo{}, fmt.Errorf("adls: GetProperties %s: %w", call.resource(), err)
	}
	return info, nil
}

// objectInfo checks and converts what the service says about a file. A file
// source decides from these values which files are new and whether one has
// changed, so a value that is missing is an error.
func objectInfo(key, size, etag, modified string) (storage.ObjectInfo, error) {
	length, err := strconv.ParseInt(size, 10, 64)
	if err != nil || length < 0 {
		return storage.ObjectInfo{}, fmt.Errorf("malformed response: %q has length %q", key, size)
	}
	// A header quotes the ETag and a listing does not.
	etag = strings.Trim(etag, `"`)
	if etag == "" {
		return storage.ObjectInfo{}, fmt.Errorf("malformed response: %q has no ETag", key)
	}
	modTime, err := http.ParseTime(modified)
	if err != nil {
		return storage.ObjectInfo{}, fmt.Errorf("malformed response: %q has modification time %q", key, modified)
	}
	return storage.ObjectInfo{Key: key, Size: length, ETag: etag, ModTime: modTime.In(time.UTC)}, nil
}

// Open implements storage.Bucket. The reader streams the file.
func (bucket *Bucket) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := storage.ValidateKey(key); err != nil {
		return nil, err
	}
	resp, err := bucket.client.send(ctx, &request{operation: "Read", method: http.MethodGet, container: bucket.container, key: key})
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

// OpenRange implements storage.RangeOpener with a Range header, so only the
// bytes of the range cross the network.
func (bucket *Bucket) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if err := storage.ValidateRange(offset, length); err != nil {
		return nil, err
	}
	if err := storage.ValidateKey(key); err != nil {
		return nil, err
	}
	byteRange := fmt.Sprintf("bytes=%d-", offset)
	if length <= math.MaxInt64-offset {
		byteRange += strconv.FormatInt(offset+length-1, 10)
	}
	call := &request{operation: "Read", method: http.MethodGet, container: bucket.container, key: key, byteRange: byteRange}
	resp, err := bucket.client.send(ctx, call)
	var failure *Error
	if errors.As(err, &failure) && failure.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		return io.NopCloser(bytes.NewReader(nil)), nil // the file ends at or before offset
	}
	if err != nil {
		return nil, err
	}
	got := resp.Header.Get("Content-Range")
	if resp.StatusCode != http.StatusPartialContent || !strings.HasPrefix(got, fmt.Sprintf("bytes %d-", offset)) {
		resp.Body.Close()
		return nil, fmt.Errorf("adls: Read %s: malformed response: asked for %s, got status %d with Content-Range %q",
			call.resource(), byteRange, resp.StatusCode, got)
	}
	return &rangeBody{Reader: io.LimitReader(resp.Body, length), Closer: resp.Body}, nil
}

// rangeBody reads at most the length of a range and closes the response.
type rangeBody struct {
	io.Reader
	io.Closer
}

// List implements storage.Bucket. It fetches every page and sorts the result
// before it yields the first object; the package documentation says why.
func (bucket *Bucket) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	return func(yield func(storage.ObjectInfo, error) bool) {
		infos, err := bucket.list(ctx, prefix)
		if err != nil {
			yield(storage.ObjectInfo{}, err)
			return
		}
		for _, info := range infos {
			if !yield(info, nil) {
				return
			}
		}
	}
}

func (bucket *Bucket) list(ctx context.Context, prefix string) ([]storage.ObjectInfo, error) {
	query := url.Values{"resource": {"filesystem"}, "recursive": {"true"}}
	// The service filters by directory and not by prefix, so ask for the
	// innermost directory that covers the prefix.
	if end := strings.LastIndexByte(prefix, '/'); end > 0 {
		query.Set("directory", prefix[:end])
	}
	var infos []storage.ObjectInfo
	for {
		page, next, err := bucket.listPage(ctx, query)
		if errors.Is(err, storage.ErrNotExist) && !query.Has("continuation") {
			return nil, nil // the directory does not exist, so nothing is in it
		}
		if err != nil {
			return nil, err
		}
		for _, info := range page {
			if strings.HasPrefix(info.Key, prefix) {
				infos = append(infos, info)
			}
		}
		if next == "" {
			break
		}
		if next == query.Get("continuation") {
			return nil, fmt.Errorf("adls: List %s: malformed response: the same continuation token came back", bucket.container)
		}
		query.Set("continuation", next)
	}
	slices.SortFunc(infos, func(left, right storage.ObjectInfo) int { return strings.Compare(left.Key, right.Key) })
	// A file that moves while the pages are read can be on two of them.
	return slices.CompactFunc(infos, func(left, right storage.ObjectInfo) bool { return left.Key == right.Key }), nil
}

// listPage returns the files on one page and the token of the next page, ""
// after the last.
func (bucket *Bucket) listPage(ctx context.Context, query url.Values) ([]storage.ObjectInfo, string, error) {
	resp, err := bucket.client.send(ctx, &request{operation: "List", method: http.MethodGet, container: bucket.container, query: query})
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	var body struct {
		Paths *[]listedPath `json:"paths"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, "", fmt.Errorf("adls: List %s: malformed response: %w", bucket.container, err)
	}
	if body.Paths == nil {
		// A proxy can answer 200 with some other JSON. Reading that as an
		// empty folder would hide every file in it.
		return nil, "", fmt.Errorf("adls: List %s: malformed response: no list of paths", bucket.container)
	}
	infos := make([]storage.ObjectInfo, 0, len(*body.Paths))
	for _, listed := range *body.Paths {
		if listed.IsDirectory == "true" {
			continue
		}
		if listed.Name == "" {
			return nil, "", fmt.Errorf("adls: List %s: malformed response: a path with no name", bucket.container)
		}
		info, err := objectInfo(listed.Name, string(listed.ContentLength), listed.ETag, listed.LastModified)
		if err != nil {
			return nil, "", fmt.Errorf("adls: List %s: %w", bucket.container, err)
		}
		infos = append(infos, info)
	}
	return infos, resp.Header.Get("x-ms-continuation"), nil
}

type listedPath struct {
	Name          string `json:"name"`
	ContentLength scalar `json:"contentLength"`
	IsDirectory   scalar `json:"isDirectory"`
	LastModified  string `json:"lastModified"`
	ETag          string `json:"etag"`
}

// scalar is a JSON number or boolean that may come as a string. The reference
// documents the plain forms, and the service sends strings.
type scalar string

func (value *scalar) UnmarshalJSON(data []byte) error {
	*value = scalar(strings.Trim(string(data), `"`))
	return nil
}

// Put implements storage.Bucket by refusing.
func (bucket *Bucket) Put(context.Context, string, io.Reader) error { return refuseWrite() }

// PutIfAbsent implements storage.Bucket by refusing.
func (bucket *Bucket) PutIfAbsent(context.Context, string, io.Reader) error { return refuseWrite() }

// Delete implements storage.Bucket by refusing.
func (bucket *Bucket) Delete(context.Context, string) error { return refuseWrite() }

func refuseWrite() error { return fmt.Errorf("adls: the store is read-only: %w", fs.ErrPermission) }
