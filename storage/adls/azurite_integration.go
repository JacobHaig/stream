//go:build integration

// These tests run the package against Azurite, Microsoft's storage
// emulator. They need the integration build tag and STREAM_AZURITE_ENDPOINT,
// such as http://127.0.0.1:19010, which scripts/test-services.sh sets.
// Without it they are skipped.
package adls

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// The account and key that every Azurite has. They are public.
const (
	azuriteAccount = "devstoreaccount1"
	azuriteKey     = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)

// toAzurite sends a request meant for the account's DFS or Blob endpoint to
// Azurite, over plain HTTP. The request keeps its host, so Azurite reads
// the account from it (a "production-style" URL) and checks the signature
// against the path that was signed.
func toAzurite(address string) http.RoundTripper {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		var dialer net.Dialer
		return dialer.DialContext(ctx, network, address)
	}
	return plainHTTP{transport}
}

// plainHTTP sends an https request as http.
type plainHTTP struct{ next http.RoundTripper }

func (route plainHTTP) RoundTrip(req *http.Request) (*http.Response, error) {
	moved := req.Clone(req.Context())
	moved.URL.Scheme = "http"
	return route.next.RoundTrip(moved)
}

// azurite returns a context whose opener reaches Azurite, and the client of
// the account, or skips.
func azurite(test *testing.T) (context.Context, *client) {
	test.Helper()
	endpoint := os.Getenv("STREAM_AZURITE_ENDPOINT")
	if endpoint == "" {
		test.Skip("STREAM_AZURITE_ENDPOINT is not set; scripts/test-services.sh sets it")
	}
	test.Setenv("STREAM_ADLS_KEY_"+strings.ToUpper(azuriteAccount), azuriteKey)
	test.Setenv("STREAM_ADLS_SAS_"+strings.ToUpper(azuriteAccount), "")
	address, err := url.Parse(endpoint)
	if err != nil {
		test.Fatal(err)
	}
	cfg := Config{HTTPClient: &http.Client{Transport: toAzurite(address.Host)}, RetryBaseDelay: time.Millisecond}
	creds, err := credentialFor(azuriteAccount)
	if err != nil {
		test.Fatal(err)
	}
	return storage.WithOpener(test.Context(), Opener(cfg)), newClient(azuriteAccount, creds, cfg)
}

// container makes an isolated container for each test.
func container(test *testing.T, cli *client, files map[string]string) string {
	test.Helper()
	name := fmt.Sprintf("it%d", time.Now().UnixNano())
	resp, err := cli.send(test.Context(), &request{method: http.MethodPut, operation: "CreateContainer", container: name, query: url.Values{"restype": {"container"}}})
	if err != nil {
		test.Fatal(err)
	}
	resp.Body.Close()
	for key, content := range files {
		resp, err := cli.send(test.Context(), &request{method: http.MethodPut, operation: "SeedBlob", container: name, key: key, header: http.Header{"X-Ms-Blob-Type": {"BlockBlob"}}, body: []byte(content)})
		if err != nil {
			test.Fatal(err)
		}
		resp.Body.Close()
	}
	return name
}

func location(name, path string) string {
	return "abfss://" + name + "@" + azuriteAccount + endpointSuffix + "/" + path
}

// AzuriteContainer opens a fresh container for integration tests of writers.
// Only this test transport routes the account to a local HTTP endpoint.
func AzuriteContainer(test *testing.T) (context.Context, string) {
	test.Helper()
	test.Setenv("STREAM_ADLS_BLOB_WRITES_"+strings.ToUpper(azuriteAccount), "1")
	ctx, cli := azurite(test)
	return ctx, location(container(test, cli, nil), "")
}
