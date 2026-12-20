package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/uhstray-io/stream/config"
)

// The commands that talk to a running `stream serve` (settings,
// support-bundle, mcp) share this client of its HTTP API (server/API.md).

// ServerEnv is the environment variable that holds the address of a
// running `stream serve`, for the commands that talk to one.
const ServerEnv = "STREAM_SERVER"

// defaultServer is the address `stream serve` listens on by default.
const defaultServer = "http://127.0.0.1:8081"

// maxResponse is the largest API response the client reads.
const maxResponse = 64 << 20

// serverOptions are the flags that find a running server.
type serverOptions struct {
	address string
	token   string
}

// register declares --server and --token. Their defaults come from
// STREAM_SERVER and STREAM_TOKEN, so a token need not be on the command
// line, where other users of the machine can see it.
func (options *serverOptions) register(flags *flag.FlagSet, usage string) {
	flags.StringVar(&options.address, "server", os.Getenv(ServerEnv), usage)
	flags.StringVar(&options.token, "token", os.Getenv(config.AuthTokenEnv),
		"bearer `token` of the server (default $"+config.AuthTokenEnv+"; prefer the variable: a flag shows in the process list)")
}

// client returns a client of the server, or of fallback when --server and
// STREAM_SERVER are both empty.
func (options serverOptions) client(fallback string) (*apiClient, error) {
	address := strings.TrimSpace(options.address)
	if address == "" {
		address = fallback
	}
	return newAPIClient(address, options.token)
}

// apiClient calls the HTTP API of a running `stream serve`.
type apiClient struct {
	base      *url.URL
	token     string
	transport *http.Client
}

// newAPIClient checks the address: a URL such as http://127.0.0.1:8081,
// or host:port, which means http.
func newAPIClient(address, token string) (*apiClient, error) {
	if !strings.Contains(address, "://") {
		address = "http://" + address
	}
	base, err := url.Parse(strings.TrimRight(address, "/"))
	if err != nil {
		return nil, fmt.Errorf("server address %q: %w", address, err)
	}
	if base.Scheme != "http" && base.Scheme != "https" || base.Host == "" {
		return nil, fmt.Errorf("server address %q: want http://host:port or https://host:port", address)
	}
	return &apiClient{base: base, token: strings.TrimSpace(token), transport: &http.Client{Timeout: 2 * time.Minute}}, nil
}

// String is the server's address.
func (client *apiClient) String() string { return client.base.String() }

// apiError is an answer of the server with a status other than 2xx.
type apiError struct {
	Status  int
	Message string
	// Body is the whole answer, for the errors that carry a result (a
	// settings change refused with 409 says what it would change).
	Body []byte
	// NeedsRole is the role a 403 says the request needs; empty when the
	// refusal is not about the token's role.
	NeedsRole string
}

func (failure *apiError) Error() string {
	text := http.StatusText(failure.Status)
	if failure.Message != "" {
		text = failure.Message
	}
	switch failure.Status {
	case http.StatusUnauthorized:
		text += " (set " + config.AuthTokenEnv + " or --token)"
	case http.StatusForbidden:
		if failure.NeedsRole != "" {
			text += " (ask an admin of the server for a token with the " + failure.NeedsRole + " role, and set it in " + config.AuthTokenEnv + " or --token)"
		} else {
			text += " (the server refuses control actions: it needs a token)"
		}
	case http.StatusPreconditionFailed:
		text += " (someone else changed them while this command ran: run it again)"
	}
	return fmt.Sprintf("server answered %d: %s", failure.Status, text)
}

// request sends one request and returns the body of a 2xx answer. path is
// the API path, such as "/api/pipelines"; query may be nil; body, when
// not nil, is sent as JSON. Any other status is an *apiError.
func (client *apiClient) request(ctx context.Context, method, path string, query url.Values, body []byte) ([]byte, error) {
	return client.requestWith(ctx, method, path, query, body, nil)
}

// requestWith is request with more request headers, such as If-Match.
func (client *apiClient) requestWith(ctx context.Context, method, path string, query url.Values, body []byte, header map[string]string) ([]byte, error) {
	// path is already escaped (see pipelinePath), so it is joined as text.
	target := client.base.String() + path
	if encoded := query.Encode(); encoded != "" {
		target += "?" + encoded
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	httpRequest, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		httpRequest.Header.Set("Content-Type", "application/json")
	}
	httpRequest.Header.Set("Accept", "application/json")
	for key, value := range header {
		httpRequest.Header.Set(key, value)
	}
	if client.token != "" {
		httpRequest.Header.Set("Authorization", "Bearer "+client.token)
	}
	response, err := client.transport.Do(httpRequest)
	if err != nil {
		return nil, fmt.Errorf("reach the server at %s: %w", client.base, err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, maxResponse))
	if err != nil {
		return nil, fmt.Errorf("read the answer of %s %s: %w", method, path, err)
	}
	if response.StatusCode/100 != 2 {
		failure := &apiError{Status: response.StatusCode, Body: data}
		var message struct {
			Error     string `json:"error"`
			Message   string `json:"message"`
			NeedsRole string `json:"needs_role"`
		}
		if json.Unmarshal(data, &message) == nil {
			failure.Message, failure.NeedsRole = message.Error, message.NeedsRole
			if failure.Message == "" {
				failure.Message = message.Message
			}
		}
		if failure.Message == "" {
			failure.Message = strings.TrimSpace(string(data))
		}
		return nil, failure
	}
	return data, nil
}

// getJSON reads a GET answer into out.
func (client *apiClient) getJSON(ctx context.Context, path string, query url.Values, out any) error {
	data, err := client.request(ctx, http.MethodGet, path, query, nil)
	if err != nil {
		return err
	}
	return decodeAnswer(path, data, out)
}

func decodeAnswer(path string, data []byte, out any) error {
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("the answer of %s is not what this command reads: %w", path, err)
	}
	return nil
}

// statusOf returns the status of an *apiError, or 0.
func statusOf(err error) int {
	var failure *apiError
	if errors.As(err, &failure) {
		return failure.Status
	}
	return 0
}

// pipelinePath is /api/pipelines/<name> with the name escaped, then the
// rest.
func pipelinePath(name string, rest ...string) string {
	path := "/api/pipelines/" + url.PathEscape(name)
	for _, part := range rest {
		path += "/" + part
	}
	return path
}
