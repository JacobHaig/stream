package adls_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/adls"
	"github.com/uhstray-io/stream/storage/adls/adlstest"
	"github.com/uhstray-io/stream/storage/storagetest"
)

const container = "landing"

// start returns a server, a context whose opener reaches it, and the bucket
// of one of its containers.
func start(t *testing.T) (*adlstest.Server, context.Context, storage.Bucket) {
	t.Helper()
	server := adlstest.NewServer(t)
	server.SetEnv(t)
	server.Files(container)
	ctx := storage.WithOpener(t.Context(), server.Opener())
	bucket, err := storage.Open(ctx, server.URL(container, ""))
	if err != nil {
		t.Fatal(err)
	}
	return server, ctx, bucket
}

func write(t *testing.T, server *adlstest.Server, key, body string) {
	t.Helper()
	if err := server.Files(container).Put(t.Context(), key, strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
}

func keysOf(bucket storage.Bucket, ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	for info, err := range bucket.List(ctx, prefix) {
		if err != nil {
			return keys, err
		}
		keys = append(keys, info.Key)
	}
	return keys, nil
}

func readAll(bucket storage.Bucket, ctx context.Context, key string) (string, error) {
	body, err := bucket.Open(ctx, key)
	if err != nil {
		return "", err
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	return string(data), err
}

// writable reads through the adapter and writes into the simulated account
// directly, so that the contract tests, which write, can check every read.
type writable struct {
	storage.Bucket
	storage.RangeOpener
	account *storage.Mem
}

func (pair writable) Put(ctx context.Context, key string, body io.Reader) error {
	return pair.account.Put(ctx, key, body)
}

func (pair writable) PutIfAbsent(ctx context.Context, key string, body io.Reader) error {
	return pair.account.PutIfAbsent(ctx, key, body)
}

func (pair writable) Delete(ctx context.Context, key string) error {
	return pair.account.Delete(ctx, key)
}

func TestContract(t *testing.T) {
	for _, pageSize := range []int{1, 5000} {
		t.Run(fmt.Sprintf("page size %d", pageSize), func(t *testing.T) {
			storagetest.Run(t, func(t *testing.T) storage.Bucket {
				server, _, bucket := start(t)
				server.PageSize = pageSize
				return writable{bucket, bucket.(storage.RangeOpener), server.Files(container)}
			})
		})
	}
}

// The service lists '/' first. The bucket must list in byte order, where a
// space, '-' and '.' come before it, across page boundaries too.
func TestListIsInByteOrderAcrossPages(t *testing.T) {
	server, ctx, bucket := start(t)
	server.PageSize = 2
	want := []string{"day-1/a.csv", "day.csv", "day/a.csv", "day/b-2.csv", "day/b/c.csv", "day/b0.csv", "day0/a.csv"}
	for _, key := range want {
		write(t, server, key, "x")
	}
	got, err := keysOf(bucket, ctx, "")
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("List = %q, %v\nwant %q", got, err, want)
	}
	var served []string
	for _, req := range server.Requests() {
		served = append(served, req.Query.Get("continuation"))
	}
	if len(served) < 4 || served[0] != "" || slices.Contains(served[1:], "") {
		t.Errorf("continuation tokens sent = %q, want a first request without one and the rest with one", served)
	}
	got, err = keysOf(bucket, ctx, "day/b")
	if err != nil || !slices.Equal(got, want[3:6]) {
		t.Errorf("List(day/b) = %q, %v, want %q", got, err, want[3:6])
	}
	requests := server.Requests()
	if directory := requests[len(requests)-1].Query.Get("directory"); directory != "day" {
		t.Errorf("List(day/b) asked for directory %q, want day", directory)
	}
}

func TestStatMatchesListing(t *testing.T) {
	server, ctx, bucket := start(t)
	write(t, server, "a.csv", "id\n1\n")
	stat, err := bucket.Stat(ctx, "a.csv")
	if err != nil {
		t.Fatal(err)
	}
	for listed, err := range bucket.List(ctx, "") {
		if err != nil || listed != stat {
			t.Errorf("listed %+v, %v\n  stat %+v", listed, err, stat)
		}
	}
	if stat.Size != 5 || strings.ContainsAny(stat.ETag, `"`) || stat.ETag == "" || time.Since(stat.ModTime).Abs() > time.Minute {
		t.Errorf("Stat = %+v", stat)
	}
	write(t, server, "a.csv", "id\n2\n")
	if changed, err := bucket.Stat(ctx, "a.csv"); err != nil || changed.ETag == stat.ETag {
		t.Errorf("after a change of content Stat = %+v, %v, want a new ETag", changed, err)
	}
}

func TestRangeSendsOnlyTheRange(t *testing.T) {
	server, ctx, bucket := start(t)
	write(t, server, "a.csv", "0123456789")
	for _, test := range []struct {
		offset, length int64
		header, want   string
	}{
		{2, 3, "bytes=2-4", "234"},
		{8, 100, "bytes=8-107", "89"},
		{4, math.MaxInt64, "bytes=4-", "456789"},
		{10, 1, "bytes=10-10", ""},
	} {
		body, err := storage.OpenRange(ctx, bucket, "a.csv", test.offset, test.length)
		if err != nil {
			t.Fatalf("OpenRange(%d, %d): %v", test.offset, test.length, err)
		}
		got, err := io.ReadAll(body)
		body.Close()
		requests := server.Requests()
		if header := requests[len(requests)-1].Header.Get("Range"); string(got) != test.want || err != nil || header != test.header {
			t.Errorf("OpenRange(%d, %d) = %q, %v with Range %q, want %q with %q", test.offset, test.length, got, err, header, test.want, test.header)
		}
	}
	if _, err := storage.OpenRange(ctx, bucket, "none.csv", 0, 1); !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("OpenRange of a missing file: %v, want ErrNotExist", err)
	}
}

func TestMissingIsNotConfusedWithMisconfigured(t *testing.T) {
	server, ctx, bucket := start(t)
	if keys, err := keysOf(bucket, ctx, "no/such/folder/"); len(keys) != 0 || err != nil {
		t.Errorf("List of a missing folder = %q, %v, want nothing", keys, err)
	}
	other, err := storage.Open(ctx, server.URL("no-such-container", "orders"))
	if err != nil {
		t.Fatal(err)
	}
	var failure *adls.Error
	if _, err := keysOf(other, ctx, ""); !errors.As(err, &failure) || failure.Code != "FilesystemNotFound" || errors.Is(err, storage.ErrNotExist) {
		t.Errorf("List in a missing container: %v, want FilesystemNotFound and not ErrNotExist", err)
	}
	if _, err := other.Stat(ctx, "a.csv"); err == nil || errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Stat in a missing container: %v, want an error that is not ErrNotExist", err)
	}
	server.Intercept = func(writer http.ResponseWriter, _ *http.Request) bool {
		http.NotFound(writer, nil)
		return true
	}
	if _, err := readAll(bucket, ctx, "a.csv"); err == nil || errors.Is(err, storage.ErrNotExist) {
		t.Errorf("a 404 with no code: %v, want an error that is not ErrNotExist", err)
	}
}

// A directory deleted between two pages leaves half a listing, which must
// not pass for a whole one or for an empty one.
func TestDirectoryGoneBetweenPages(t *testing.T) {
	server, ctx, bucket := start(t)
	server.PageSize = 1
	write(t, server, "day/a.csv", "x")
	write(t, server, "day/b.csv", "x")
	server.Intercept = func(writer http.ResponseWriter, req *http.Request) bool {
		if !req.URL.Query().Has("continuation") {
			return false
		}
		adlstest.Fail(writer, http.StatusNotFound, "PathNotFound")
		return true
	}
	if keys, err := keysOf(bucket, ctx, "day/"); err == nil {
		t.Errorf("List = %q with no error, want an error", keys)
	}
}

func TestMalformedResponses(t *testing.T) {
	const file = `{"name":"a.csv","contentLength":"1","etag":"0x1","lastModified":"Thu, 17 Dec 2026 10:00:00 GMT"}`
	for name, body := range map[string]string{
		"not JSON":         `<html>sign in</html>`,
		"cut short":        `{"paths":[` + file,
		"other JSON":       `{"status":"ok"}`,
		"null paths":       `{"paths":null}`,
		"no name":          `{"paths":[` + strings.Replace(file, "a.csv", "", 1) + `]}`,
		"negative length":  `{"paths":[` + strings.Replace(file, `"1"`, `"-1"`, 1) + `]}`,
		"length is text":   `{"paths":[` + strings.Replace(file, `"1"`, `"one"`, 1) + `]}`,
		"no ETag":          `{"paths":[` + strings.Replace(file, "0x1", "", 1) + `]}`,
		"bad modification": `{"paths":[` + strings.Replace(file, "17 Dec", "soon", 1) + `]}`,
	} {
		t.Run(name, func(t *testing.T) {
			server, ctx, bucket := start(t)
			server.Intercept = func(writer http.ResponseWriter, _ *http.Request) bool {
				io.WriteString(writer, body)
				return true
			}
			if keys, err := keysOf(bucket, ctx, ""); err == nil {
				t.Errorf("List = %q with no error", keys)
			}
		})
	}
	t.Run("plain number and boolean", func(t *testing.T) {
		server, ctx, bucket := start(t)
		server.Intercept = func(writer http.ResponseWriter, _ *http.Request) bool {
			io.WriteString(writer, `{"paths":[{"name":"day","isDirectory":true},`+strings.Replace(file, `"1"`, `1`, 1)+`]}`)
			return true
		}
		if keys, err := keysOf(bucket, ctx, ""); err != nil || !slices.Equal(keys, []string{"a.csv"}) {
			t.Errorf("List = %q, %v, want a.csv", keys, err)
		}
	})
	t.Run("continuation token repeats", func(t *testing.T) {
		server, ctx, bucket := start(t)
		server.Intercept = func(writer http.ResponseWriter, _ *http.Request) bool {
			writer.Header().Set("x-ms-continuation", "again")
			io.WriteString(writer, `{"paths":[]}`)
			return true
		}
		if _, err := keysOf(bucket, ctx, ""); err == nil {
			t.Error("List ended with no error")
		}
	})
	t.Run("range ignored", func(t *testing.T) {
		server, ctx, bucket := start(t)
		server.Intercept = func(writer http.ResponseWriter, _ *http.Request) bool {
			io.WriteString(writer, "0123456789")
			return true
		}
		if body, err := storage.OpenRange(ctx, bucket, "a.csv", 5, 2); err == nil {
			body.Close()
			t.Error("OpenRange took a whole file for a range")
		}
	})
	t.Run("stat without ETag", func(t *testing.T) {
		server, ctx, bucket := start(t)
		server.Intercept = func(writer http.ResponseWriter, _ *http.Request) bool {
			writer.Header().Set("Content-Length", "1")
			writer.Header().Set("Last-Modified", "Thu, 17 Dec 2026 10:00:00 GMT")
			return true
		}
		if info, err := bucket.Stat(ctx, "a.csv"); err == nil {
			t.Errorf("Stat = %+v with no error", info)
		}
	})
	t.Run("body cut short", func(t *testing.T) {
		server, ctx, bucket := start(t)
		server.Intercept = func(writer http.ResponseWriter, _ *http.Request) bool {
			writer.Header().Set("Content-Length", "100")
			io.WriteString(writer, "id\n1\n")
			return true
		}
		if got, err := readAll(bucket, ctx, "a.csv"); err == nil {
			t.Errorf("read %q with no error", got)
		}
	})
}

func TestRetries(t *testing.T) {
	for _, test := range []struct {
		status, requests int
		fails            bool
	}{
		{http.StatusServiceUnavailable, 3, false},
		{http.StatusTooManyRequests, 3, false},
		{http.StatusForbidden, 1, true},
		{http.StatusConflict, 1, true},
	} {
		server, ctx, bucket := start(t)
		write(t, server, "a.csv", "x")
		var seen atomic.Int32
		server.Intercept = func(writer http.ResponseWriter, _ *http.Request) bool {
			if seen.Add(1) > 2 {
				return false
			}
			adlstest.Fail(writer, test.status, "Simulated")
			return true
		}
		_, err := readAll(bucket, ctx, "a.csv")
		if (err != nil) != test.fails || len(server.Requests()) != test.requests {
			t.Errorf("status %d: %v after %d requests, want %d", test.status, err, len(server.Requests()), test.requests)
		}
	}
	server, ctx, bucket := start(t)
	server.Intercept = func(writer http.ResponseWriter, _ *http.Request) bool {
		adlstest.Fail(writer, http.StatusServiceUnavailable, "ServerBusy")
		return true
	}
	var failure *adls.Error
	if _, err := bucket.Stat(ctx, "a.csv"); !errors.As(err, &failure) || failure.Code != "ServerBusy" || len(server.Requests()) != 5 {
		t.Errorf("Stat while the service stays busy: %v after %d requests, want ServerBusy after 5", err, len(server.Requests()))
	}
}

func TestCancellation(t *testing.T) {
	server, ctx, bucket := start(t)
	arrived := make(chan struct{})
	server.Intercept = func(writer http.ResponseWriter, req *http.Request) bool {
		if req.URL.Query().Has("resource") {
			io.WriteString(writer, `{"paths":[`)
		} else {
			writer.Header().Set("Content-Length", "100")
			io.WriteString(writer, "id\n")
		}
		writer.(http.Flusher).Flush()
		arrived <- struct{}{}
		<-req.Context().Done() // hang until the client gives up
		return true
	}
	for name, call := range map[string]func(context.Context) error{
		"list page": func(ctx context.Context) error { _, err := keysOf(bucket, ctx, ""); return err },
		"file body": func(ctx context.Context) error { _, err := readAll(bucket, ctx, "a.csv"); return err },
	} {
		before := len(server.Requests())
		stoppable, stop := context.WithCancel(ctx)
		go func() { <-arrived; stop() }()
		if err := call(stoppable); !errors.Is(err, context.Canceled) {
			t.Errorf("%s: %v, want context.Canceled", name, err)
		}
		if sent := len(server.Requests()) - before; sent != 1 {
			t.Errorf("%s: %d requests, want 1 and no retry", name, sent)
		}
	}
}

func TestCancellationStopsRetries(t *testing.T) {
	server := adlstest.NewServer(t)
	server.SetEnv(t)
	stoppable, stop := context.WithCancel(storage.WithOpener(t.Context(), server.Opener()))
	bucket, err := storage.Open(stoppable, server.URL(container, ""))
	if err != nil {
		t.Fatal(err)
	}
	server.Intercept = func(writer http.ResponseWriter, _ *http.Request) bool {
		stop()
		adlstest.Fail(writer, http.StatusServiceUnavailable, "ServerBusy")
		return true
	}
	if _, err := bucket.Stat(stoppable, "a.csv"); !errors.Is(err, context.Canceled) || len(server.Requests()) != 1 {
		t.Errorf("Stat = %v after %d requests, want context.Canceled after 1", err, len(server.Requests()))
	}
}

func TestWritesAreRefused(t *testing.T) {
	server, _, bucket := start(t)
	inside, err := storage.Sub(bucket, "orders")
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []storage.Bucket{bucket, inside} {
		for name, err := range map[string]error{
			"Put":         target.Put(t.Context(), "a.csv", strings.NewReader("x")),
			"PutIfAbsent": target.PutIfAbsent(t.Context(), "a.csv", strings.NewReader("x")),
			"Delete":      target.Delete(t.Context(), "a.csv"),
		} {
			if !errors.Is(err, fs.ErrPermission) {
				t.Errorf("%s: %v, want fs.ErrPermission", name, err)
			}
		}
	}
	if sent := server.Requests(); len(sent) != 0 {
		t.Errorf("refused writes sent %d requests", len(sent))
	}
}

func TestOpenReadOnly(t *testing.T) {
	server, ctx, _ := start(t)
	write(t, server, "orders/a b.csv", "id\n1\n")
	bucket, err := storage.OpenReadOnly(ctx, server.URL(container, "orders/"))
	if err != nil {
		t.Fatal(err)
	}
	if keys, err := keysOf(bucket, ctx, ""); err != nil || !slices.Equal(keys, []string{"a b.csv"}) {
		t.Errorf("List = %q, %v", keys, err)
	}
	if got, err := readAll(bucket, ctx, "a b.csv"); got != "id\n1\n" || err != nil {
		t.Errorf("Open = %q, %v", got, err)
	}
	body, err := storage.OpenRange(ctx, bucket, "a b.csv", 3, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	if got, err := io.ReadAll(body); string(got) != "1" || err != nil {
		t.Errorf("OpenRange = %q, %v", got, err)
	}
	if err := bucket.Put(ctx, "new", bytes.NewReader(nil)); !errors.Is(err, fs.ErrPermission) {
		t.Errorf("Put: %v", err)
	}
}

type order struct {
	Number int `json:"id" csv:"id"`
}

// readOrders reads what is new since from and returns the order numbers.
func readOrders(t *testing.T, ctx context.Context, location string, codec format.Codec[order], from []byte) ([]int, []byte) {
	t.Helper()
	source := files.Source("orders", location, codec)
	upto, err := source.Latest(ctx, from)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := source.Read(ctx, from, upto)
	if err != nil {
		t.Fatal(err)
	}
	var numbers []int
	for _, entry := range batch {
		numbers = append(numbers, entry.Row.Number)
	}
	slices.Sort(numbers)
	return numbers, upto
}

func TestFileSourceReadsCSVAndJSON(t *testing.T) {
	for _, test := range []struct {
		extension string
		codec     format.Codec[order]
		body      func(number int) string
	}{
		{"csv", format.CSV[order](), func(number int) string { return fmt.Sprintf("id\n%d\n", number) }},
		{"json", format.JSONLines[order](), func(number int) string { return fmt.Sprintf("{\"id\":%d}\n", number) }},
	} {
		t.Run(test.extension, func(t *testing.T) {
			server, ctx, _ := start(t)
			server.PageSize = 1
			location := server.URL(container, "orders")
			write(t, server, "orders/day/1."+test.extension, test.body(1))
			write(t, server, "orders/day-2/2."+test.extension, test.body(2))
			write(t, server, "other/9."+test.extension, test.body(9))
			numbers, upto := readOrders(t, ctx, location, test.codec, nil)
			if !slices.Equal(numbers, []int{1, 2}) {
				t.Errorf("first epoch read %v, want 1 and 2", numbers)
			}
			write(t, server, "orders/day/3."+test.extension, test.body(3))
			if numbers, _ = readOrders(t, ctx, location, test.codec, upto); !slices.Equal(numbers, []int{3}) {
				t.Errorf("second epoch read %v, want only the new file", numbers)
			}
		})
	}
}

func TestFileSourceRefusesAChangedFile(t *testing.T) {
	server, ctx, _ := start(t)
	write(t, server, "a.csv", "id\n1\n")
	source := files.Source("orders", server.URL(container, ""), format.CSV[order]())
	upto, err := source.Latest(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	write(t, server, "a.csv", "id\n2\n") // the same size
	if _, err := source.Read(ctx, nil, upto); err == nil || !strings.Contains(err.Error(), "changed after it was planned") {
		t.Errorf("Read of a changed file: %v", err)
	}
}
