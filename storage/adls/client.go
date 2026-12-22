package adls

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/storage"
)

const (
	// apiVersion is the service version the Path operations are documented
	// for. Azure keeps serving it after newer ones come out.
	apiVersion = "2023-08-03"
	maxRetries = 4
	maxDelay   = 5 * time.Second
)

// sharedTransport keeps connections across buckets. The header timeout stops
// a silent server from holding a pipeline for ever; it does not limit how
// long a body may take.
var sharedTransport = func() *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ResponseHeaderTimeout = time.Minute
	return transport
}()

// client sends requests to one storage account.
type client struct {
	host      string
	blob      bool
	creds     *credential
	http      http.Client
	baseDelay time.Duration
}

func newClient(account string, creds *credential, cfg Config) *client {
	result := &client{
		host:      account + endpointSuffix,
		creds:     creds,
		http:      http.Client{Transport: sharedTransport},
		baseDelay: cmp.Or(max(cfg.RetryBaseDelay, 0), 100*time.Millisecond),
	}
	if os.Getenv("STREAM_ADLS_BLOB_WRITES_"+strings.ToUpper(account)) == "1" {
		result.blob = true
		result.host = account + ".blob.core.windows.net"
	}
	if cfg.HTTPClient != nil {
		result.http = *cfg.HTTPClient
	}
	// A redirect would carry a SAS to wherever it points.
	result.http.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return result
}

// request is one call to the service. A retry sends the same bytes and conditions.
type request struct {
	operation string // for errors, such as "Read"
	method    string
	container string
	key       string // empty for a call about the container
	query     url.Values
	byteRange string
	body      []byte
	header    http.Header
}

func (call *request) resource() string {
	if call.key == "" {
		return call.container
	}
	return call.container + "/" + call.key
}

// Error is a response from the service that is not a success.
//
// errors.Is(err, storage.ErrNotExist) holds for a missing file and for a key
// that names a directory. It does not hold for a missing container, nor for a
// 404 that does not say what is missing, so that a wrong setting is never
// taken for an empty folder.
//
// The service's own message is left out because it can repeat parts of the
// request, such as the signature.
type Error struct {
	Operation  string // such as "Read"
	Resource   string // the container, or container/key
	StatusCode int
	Code       string // the service's error code, such as "PathNotFound"
	RequestID  string // what Azure support asks for
}

func (failure *Error) Error() string {
	text := fmt.Sprintf("adls: %s %s: %d %s", failure.Operation, failure.Resource, failure.StatusCode, failure.Code)
	if failure.RequestID != "" {
		text += " (request id " + failure.RequestID + ")"
	}
	return text
}

const codeDirectory = "PathIsDirectory" // ours: the service answers 200 for a directory

// Is maps the service's codes onto storage.ErrNotExist.
func (failure *Error) Is(target error) bool {
	return target == storage.ErrNotExist &&
		(failure.Code == "PathNotFound" || failure.Code == "BlobNotFound" || failure.Code == codeDirectory)
}

func (failure *Error) retryable() bool {
	switch failure.StatusCode {
	case http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError,
		http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// send sends call, retrying what can pass, and returns a response with a 2xx
// status. The caller closes its body.
func (cli *client) send(ctx context.Context, call *request) (*http.Response, error) {
	for attempt := 0; ; attempt++ {
		resp, err := cli.attempt(ctx, call)
		if err == nil {
			return resp, nil
		}
		var failure *Error
		if attempt == maxRetries || errors.As(err, &failure) && !failure.retryable() {
			return nil, err
		}
		select {
		case <-time.After(rand.N(min(cli.baseDelay<<attempt, maxDelay))):
		case <-ctx.Done():
			return nil, fmt.Errorf("adls: %s %s: %w (last error: %v)", call.operation, call.resource(), ctx.Err(), err)
		}
	}
}

func (cli *client) attempt(ctx context.Context, call *request) (*http.Response, error) {
	target := "https://" + cli.host + "/" + escapePath(call.resource())
	if call.query != nil {
		target += "?" + encodeQuery(call.query)
	}
	req, err := http.NewRequestWithContext(ctx, call.method, target, bytes.NewReader(call.body))
	if err != nil {
		return nil, fmt.Errorf("adls: %s %s: %w", call.operation, call.resource(), err)
	}
	for name, values := range call.header {
		req.Header[name] = values
	}
	// Shared Key signs a positive length, and an empty string for zero.
	if len(call.body) > 0 {
		req.Header.Set("Content-Length", strconv.Itoa(len(call.body)))
	}
	req.Header.Set("x-ms-version", apiVersion)
	req.Header.Set("User-Agent", "stream-adls/1")
	// Without this the transport asks for gzip and unpacks it unseen, which
	// changes the bytes of a file stored with a Content-Encoding.
	req.Header.Set("Accept-Encoding", "identity")
	if call.byteRange != "" {
		req.Header.Set("Range", call.byteRange)
	}
	cli.creds.authorize(req, time.Now())

	resp, err := cli.http.Do(req)
	if err != nil {
		// A *url.Error prints the whole URL, and that can hold a SAS.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return nil, fmt.Errorf("adls: %s %s: %w", call.operation, call.resource(), err)
	}
	isDirectory := call.key != "" && resp.Header.Get("x-ms-resource-type") == "directory"
	if resp.StatusCode/100 == 2 && !isDirectory {
		return resp, nil
	}
	defer resp.Body.Close()
	failure := &Error{
		Operation: call.operation, Resource: call.resource(), StatusCode: resp.StatusCode,
		Code: errorCode(resp), RequestID: plainWord(resp.Header.Get("x-ms-request-id")),
	}
	if isDirectory {
		failure.Code = codeDirectory
	}
	return nil, failure
}

// errorCode returns the service's error code, from the header or else from
// the body, or a word of ours when there is none.
func errorCode(resp *http.Response) string {
	if code := plainWord(resp.Header.Get("x-ms-error-code")); code != "" {
		return code
	}
	var body struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&body) == nil {
		if code := plainWord(body.Error.Code); code != "" {
			return code
		}
	}
	if resp.StatusCode/100 == 3 {
		return "RedirectRefused"
	}
	return "NoErrorCode"
}

// plainWord returns value if it is a short word of letters, digits and
// dashes, and "" if it is not. It keeps anything else a server sends out of
// error messages.
func plainWord(value string) string {
	for _, char := range value {
		if !('a' <= char && char <= 'z' || 'A' <= char && char <= 'Z' || '0' <= char && char <= '9' || char == '-') {
			return ""
		}
	}
	if len(value) > 64 {
		return ""
	}
	return value
}

// escapePath percent-encodes every byte but letters, digits and "-_.~/", so
// that the path that is signed is the path that is sent.
func escapePath(path string) string {
	escaped := strings.ReplaceAll(url.QueryEscape(path), "+", "%20")
	return strings.ReplaceAll(escaped, "%2F", "/")
}
