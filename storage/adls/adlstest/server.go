// Package adlstest is a local simulated Azure Data Lake Storage Gen2 account
// for tests.
//
// It serves the three Path operations package storage/adls uses (List, Read
// and Get Properties) over TLS on the loopback address, for one account. It
// behaves like an account with a hierarchical namespace where that matters to
// a client: a recursive listing puts '/' before every other character, lists
// directories too, sends numbers and booleans as strings, and comes in pages.
// Every request must carry a valid Shared Key signature or the account's SAS.
// The signature check is written apart from the client's signer, so the two
// check each other.
//
//	server := adlstest.NewServer(t)
//	server.SetEnv(t) // the credential, so the test cannot call t.Parallel
//	server.Files("landing").Put(ctx, "orders/1.csv", body)
//	ctx = storage.WithOpener(ctx, server.Opener())
//	bucket, err := storage.Open(ctx, server.URL("landing", "orders"))
//
// What it does was taken from Microsoft's reference and compared with anonymous
// reads of a public dataset. Its credential checks follow the reference alone.
package adlstest

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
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
	"github.com/uhstray-io/stream/storage/adls"
)

// Credentials of the simulated account. They open nothing else.
const (
	Account = "simulated"
	Key     = "c2ltdWxhdGVkIGtleSwgb3BlbnMgbm90aGluZw=="
	// SAS has a signature with characters that a query has to escape.
	SAS = "sv=2023-08-03&sr=c&sp=rl&se=2099-01-01T00%3A00%3A00Z&sig=c2ltdWxhdGVk%2Bsignature%2F0%3D"
)

// Request is what the server keeps of a request.
type Request struct {
	Method string
	Host   string
	Path   string // decoded, with a leading slash
	Query  url.Values
	Header http.Header
}

// Server is the simulated account. It is safe for concurrent use.
type Server struct {
	// PageSize is how many paths a page of a listing holds. Set it before
	// the first request. The default is 5000, as in Azure.
	PageSize int

	// Intercept, if set, sees every request that is authorized. It returns
	// true when it has answered the request itself. Set it before the first
	// request it should see.
	Intercept func(writer http.ResponseWriter, req *http.Request) bool

	server     *httptest.Server
	lock       sync.Mutex
	containers map[string]*storage.Mem
	requests   []Request
}

// NewServer starts a server that stops when the test ends.
func NewServer(tester testing.TB) *Server {
	tester.Helper()
	account := &Server{PageSize: 5000, containers: map[string]*storage.Mem{}}
	account.server = httptest.NewTLSServer(http.HandlerFunc(account.serve))
	tester.Cleanup(account.server.Close)
	return account
}

// Files returns the container called name, creating it if it is new. A test
// adds, changes and removes files through it.
func (account *Server) Files(name string) *storage.Mem {
	account.lock.Lock()
	defer account.lock.Unlock()
	if account.containers[name] == nil {
		account.containers[name] = storage.NewMem()
	}
	return account.containers[name]
}

// SetEnv puts the account key in the environment for the length of the test.
func (account *Server) SetEnv(tester testing.TB) {
	tester.Helper()
	tester.Setenv("STREAM_ADLS_KEY_"+strings.ToUpper(Account), Key)
}

// URL returns the abfss:// URL of path in a container.
func (account *Server) URL(container, path string) string {
	location := url.URL{Scheme: "abfss", User: url.User(container), Host: Account + ".dfs.core.windows.net", Path: "/" + path}
	return location.String()
}

// Opener returns a storage.Opener whose abfss:// requests all reach this
// server, whatever host they name.
func (account *Server) Opener() storage.Opener {
	transport := account.server.Client().Transport.(*http.Transport).Clone()
	transport.TLSClientConfig.ServerName = "example.com" // a name in httptest's certificate
	transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		var dialer net.Dialer
		return dialer.DialContext(ctx, network, account.server.Listener.Addr().String())
	}
	return adls.Opener(adls.Config{HTTPClient: &http.Client{Transport: transport}, RetryBaseDelay: time.Millisecond})
}

// Requests returns every request so far, refused ones included.
func (account *Server) Requests() []Request {
	account.lock.Lock()
	defer account.lock.Unlock()
	return slices.Clone(account.requests)
}

func (account *Server) serve(writer http.ResponseWriter, req *http.Request) {
	account.lock.Lock()
	account.requests = append(account.requests, Request{
		Method: req.Method, Host: req.Host, Path: req.URL.Path, Query: req.URL.Query(), Header: req.Header.Clone(),
	})
	container, key, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/"), "/")
	files := account.containers[container]
	account.lock.Unlock()

	switch {
	case !authorized(req):
		Fail(writer, http.StatusForbidden, "AuthenticationFailed")
	case account.Intercept != nil && account.Intercept(writer, req):
	case req.Method != http.MethodGet && req.Method != http.MethodHead:
		Fail(writer, http.StatusMethodNotAllowed, "UnsupportedHttpVerb")
	case files == nil:
		Fail(writer, http.StatusNotFound, "FilesystemNotFound")
	case key == "":
		account.list(writer, req, files)
	default:
		serveFile(writer, req, files, key)
	}
}

// Fail answers with an error in the service's form.
func Fail(writer http.ResponseWriter, status int, code string) {
	writer.Header().Set("x-ms-error-code", code)
	writer.Header().Set("x-ms-request-id", "00000000-0000-0000-0000-000000000000")
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	json.NewEncoder(writer).Encode(map[string]any{"error": map[string]string{"code": code, "message": "simulated"}})
}

// authorized checks a request the way the service does.
func authorized(req *http.Request) bool {
	query := req.URL.Query()
	if want, _ := url.ParseQuery(SAS); query.Get("sig") != "" {
		for name := range want {
			if query.Get(name) != want.Get(name) {
				return false
			}
		}
		return req.Header.Get("Authorization") == ""
	}
	sent, err := http.ParseTime(req.Header.Get("x-ms-date"))
	if err != nil || time.Since(sent).Abs() > 15*time.Minute || req.Header.Get("x-ms-version") == "" {
		return false
	}
	// Twelve lines, all empty for these reads but the verb and the range.
	text := req.Method + strings.Repeat("\n", 11) + req.Header.Get("Range") + "\n" +
		"x-ms-date:" + req.Header.Get("x-ms-date") + "\n" +
		"x-ms-version:" + req.Header.Get("x-ms-version") + "\n"
	path, _, _ := strings.Cut(req.RequestURI, "?")
	text += "/" + Account + path
	var lines []string
	for name, values := range query {
		lines = append(lines, "\n"+name+":"+strings.Join(values, ","))
	}
	slices.Sort(lines)
	text += strings.Join(lines, "")
	secret, _ := base64.StdEncoding.DecodeString(Key)
	mac := hmac.New(sha256.New, secret)
	io.WriteString(mac, text)
	want := "SharedKey " + Account + ":" + base64.StdEncoding.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(want), []byte(req.Header.Get("Authorization")))
}

// segmentOrder sorts as the service does, with '/' below everything else.
func segmentOrder(path string) string { return strings.ReplaceAll(path, "/", "\x00") }

func (account *Server) list(writer http.ResponseWriter, req *http.Request, files *storage.Mem) {
	query := req.URL.Query()
	if query.Get("resource") != "filesystem" || query.Get("recursive") != "true" {
		Fail(writer, http.StatusBadRequest, "InvalidQueryParameterValue")
		return
	}
	within := ""
	if directory := query.Get("directory"); directory != "" {
		within = directory + "/"
	}
	paths := map[string]map[string]string{}
	for info, err := range files.List(req.Context(), within) {
		if err != nil {
			Fail(writer, http.StatusInternalServerError, "InternalError")
			return
		}
		modified := info.ModTime.UTC().Format(http.TimeFormat)
		paths[info.Key] = map[string]string{
			"name": info.Key, "contentLength": strconv.FormatInt(info.Size, 10), "etag": etag(info), "lastModified": modified,
		}
		for end, char := range info.Key {
			if directory := info.Key[:end]; char == '/' && end > len(within) && paths[directory] == nil {
				paths[directory] = map[string]string{
					"name": directory, "isDirectory": "true", "contentLength": "0", "etag": "0x0", "lastModified": modified,
				}
			}
		}
	}
	if len(paths) == 0 && within != "" {
		Fail(writer, http.StatusNotFound, "PathNotFound")
		return
	}
	page := make([]map[string]string, 0, len(paths))
	after, _ := base64.StdEncoding.DecodeString(query.Get("continuation"))
	for name, path := range paths {
		if len(after) == 0 || segmentOrder(name) > segmentOrder(string(after)) {
			page = append(page, path)
		}
	}
	slices.SortFunc(page, func(left, right map[string]string) int {
		return cmp.Compare(segmentOrder(left["name"]), segmentOrder(right["name"]))
	})
	if len(page) > account.PageSize {
		page = page[:account.PageSize]
		last := page[len(page)-1]["name"]
		writer.Header().Set("x-ms-continuation", base64.StdEncoding.EncodeToString([]byte(last)))
	}
	writer.Header().Set("Content-Type", "application/json;charset=utf-8")
	json.NewEncoder(writer).Encode(map[string]any{"paths": page})
}

func etag(info storage.ObjectInfo) string { return "0x" + strings.ToUpper(info.ETag) }

func serveFile(writer http.ResponseWriter, req *http.Request, files *storage.Mem, key string) {
	header := writer.Header()
	info, err := files.Stat(req.Context(), key)
	if err != nil {
		for range files.List(req.Context(), key+"/") {
			header.Set("x-ms-resource-type", "directory")
			header.Set("Content-Length", "0")
			return
		}
		Fail(writer, http.StatusNotFound, "PathNotFound")
		return
	}
	first, size, status := int64(0), info.Size, http.StatusOK
	if spec := req.Header.Get("Range"); spec != "" {
		from, upto, _ := strings.Cut(strings.TrimPrefix(spec, "bytes="), "-")
		first, _ = strconv.ParseInt(from, 10, 64)
		if first >= info.Size {
			Fail(writer, http.StatusRequestedRangeNotSatisfiable, "InvalidRange")
			return
		}
		last := info.Size - 1
		if asked, err := strconv.ParseInt(upto, 10, 64); err == nil {
			last = min(last, asked)
		}
		size, status = last-first+1, http.StatusPartialContent
		header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, info.Size))
	}
	header.Set("x-ms-resource-type", "file")
	header.Set("ETag", `"`+etag(info)+`"`)
	header.Set("Last-Modified", info.ModTime.UTC().Format(http.TimeFormat))
	header.Set("Content-Type", "application/octet-stream")
	header.Set("Content-Length", strconv.FormatInt(size, 10))
	writer.WriteHeader(status)
	if req.Method == http.MethodHead || size == 0 {
		return
	}
	body, err := files.OpenRange(req.Context(), key, first, size)
	if err != nil {
		return // the client sees a short body
	}
	defer body.Close()
	io.Copy(writer, body)
}
