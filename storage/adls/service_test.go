//go:build integration

// These tests run the package against Azurite, Microsoft's storage
// emulator. They need the integration build tag and STREAM_AZURITE_ENDPOINT,
// such as http://127.0.0.1:19010, which scripts/test-services.sh sets.
// Without it they are skipped.
//
// Azurite serves the Blob API only. It has no hierarchical namespace and no
// DFS endpoint, so the List Paths call that List sends cannot be tested on
// it; TestServiceListNeedsADataLake records what it answers. Read and Get
// Properties have the same form on the Blob and the DFS endpoint, so Stat,
// Open and OpenRange are tested here, signed with an account key.

package adls

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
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

// toAzurite sends a request meant for ACCOUNT.dfs.core.windows.net to
// Azurite, over plain HTTP. The request keeps its host, so Azurite reads
// the account from it (a "production-style" URL) and checks the signature
// against the path that was signed.
func toAzurite(address string) http.RoundTripper {
	transport := http.DefaultTransport.(*http.Transport).Clone()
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
func azurite(t *testing.T) (context.Context, *client) {
	t.Helper()
	endpoint := os.Getenv("STREAM_AZURITE_ENDPOINT")
	if endpoint == "" {
		t.Skip("STREAM_AZURITE_ENDPOINT is not set; scripts/test-services.sh sets it")
	}
	t.Setenv("STREAM_ADLS_KEY_"+strings.ToUpper(azuriteAccount), azuriteKey)
	t.Setenv("STREAM_ADLS_SAS_"+strings.ToUpper(azuriteAccount), "")
	address, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{HTTPClient: &http.Client{Transport: toAzurite(address.Host)}, RetryBaseDelay: time.Millisecond}
	creds, err := credentialFor(azuriteAccount)
	if err != nil {
		t.Fatal(err)
	}
	return storage.WithOpener(t.Context(), Opener(cfg)), newClient(azuriteAccount, creds, cfg)
}

// write sends a signed Blob API request with a body: it makes a container
// or puts a blob. The package itself never writes.
func write(t *testing.T, cli *client, path string, query string, header http.Header, body []byte) {
	t.Helper()
	target := "https://" + cli.host + "/" + escapePath(path)
	if query != "" {
		target += "?" + query
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, target, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for name, values := range header {
		req.Header[name] = values
	}
	req.Header.Set("x-ms-version", apiVersion)
	if len(body) > 0 {
		req.Header.Set("Content-Length", strconv.Itoa(len(body))) // signed, so it must be a header
	}
	cli.creds.authorize(req, time.Now())
	resp, err := cli.http.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		answer, _ := io.ReadAll(resp.Body)
		t.Fatalf("PUT %s: %d %s", path, resp.StatusCode, answer)
	}
}

// container makes a container with a name no other run uses, puts files
// into it and returns the container's name.
func container(t *testing.T, cli *client, files map[string]string) string {
	t.Helper()
	name := fmt.Sprintf("it%d", time.Now().UnixNano())
	write(t, cli, name, "restype=container", nil, nil)
	for key, body := range files {
		write(t, cli, name+"/"+key, "", http.Header{"X-Ms-Blob-Type": {"BlockBlob"}}, []byte(body))
	}
	return name
}

func location(name, path string) string {
	return "abfss://" + name + "@" + azuriteAccount + endpointSuffix + "/" + path
}

func TestServiceReads(t *testing.T) {
	ctx, cli := azurite(t)
	content := strings.Repeat("0123456789", 1000)
	name := container(t, cli, map[string]string{
		"orders/day 1/a.csv": "id\n1\n",
		"orders/big.bin":     content,
		"orders/empty":       "",
	})
	bucket, err := storage.Open(ctx, location(name, "orders"))
	if err != nil {
		t.Fatal(err)
	}

	info, err := bucket.Stat(ctx, "day 1/a.csv")
	if err != nil || info.Size != 5 || info.ETag == "" || info.ModTime.IsZero() {
		t.Fatalf("Stat = %+v, %v", info, err)
	}
	body, err := bucket.Open(ctx, "day 1/a.csv")
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(body)
	body.Close()
	if err != nil || string(data) != "id\n1\n" {
		t.Fatalf("Open = %q, %v", data, err)
	}
	if info, err := bucket.Stat(ctx, "empty"); err != nil || info.Size != 0 {
		t.Errorf("Stat of an empty file = %+v, %v", info, err)
	}

	for _, test := range []struct {
		offset, length int64
		want           string
	}{
		{0, 10, content[:10]},
		{9_995, 100, content[9_995:]},
		{int64(len(content)), 10, ""}, // at the end: no bytes, no error
		{50_000, 10, ""},              // past the end
	} {
		reader, err := storage.OpenRange(ctx, bucket, "big.bin", test.offset, test.length)
		if err != nil {
			t.Errorf("OpenRange(%d, %d): %v", test.offset, test.length, err)
			continue
		}
		got, err := io.ReadAll(reader)
		reader.Close()
		if err != nil || string(got) != test.want {
			t.Errorf("OpenRange(%d, %d) = %q, %v; want %q", test.offset, test.length, got, err, test.want)
		}
	}
}

// TestServiceMissing: a missing file is storage.ErrNotExist, and a missing
// container is an error that is not, so a wrong setting is never taken for
// an empty folder.
func TestServiceMissing(t *testing.T) {
	ctx, cli := azurite(t)
	name := container(t, cli, map[string]string{"a.csv": "id\n1\n"})
	bucket, err := storage.Open(ctx, location(name, ""))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bucket.Stat(ctx, "nothing.csv"); !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Stat of a missing file: %v, want ErrNotExist", err)
	}
	if _, err := bucket.Open(ctx, "nothing.csv"); !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Open of a missing file: %v, want ErrNotExist", err)
	}
	gone, err := storage.Open(ctx, location("nosuchcontainer", ""))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gone.Open(ctx, "a.csv"); err == nil || errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Open in a missing container: %v, want an error that is not ErrNotExist", err)
	}
}

// TestServiceWrongKey: a request signed with another key is refused with
// Azure's code, and the key is not in the error.
func TestServiceWrongKey(t *testing.T) {
	ctx, cli := azurite(t)
	name := container(t, cli, map[string]string{"a.csv": "id\n1\n"})
	wrong := "d3Jvbmcga2V5IHdyb25nIGtleSB3cm9uZyBrZXkgd3Jvbmcga2V5IHdyb25nIGtleQ=="
	t.Setenv("STREAM_ADLS_KEY_"+strings.ToUpper(azuriteAccount), wrong)
	bucket, err := storage.Open(ctx, location(name, ""))
	if err != nil {
		t.Fatal(err)
	}
	_, err = bucket.Stat(ctx, "a.csv")
	var failure *Error
	if !errors.As(err, &failure) || failure.StatusCode != http.StatusForbidden {
		t.Fatalf("Stat with a wrong key: %v, want 403", err)
	}
	if strings.Contains(err.Error(), wrong) {
		t.Error("the error repeats the key")
	}
}

// TestServiceListNeedsADataLake records what Azurite answers to List Paths.
// Azurite has no DFS endpoint, so a real account (or another emulator) is
// needed to test List; this test says so instead of passing quietly.
func TestServiceListNeedsADataLake(t *testing.T) {
	ctx, cli := azurite(t)
	name := container(t, cli, map[string]string{"a.csv": "id\n1\n"})
	bucket, err := storage.Open(ctx, location(name, ""))
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for info, err := range bucket.List(ctx, "") {
		if err != nil {
			t.Skipf("Azurite cannot serve List Paths (a DFS operation): %v", err)
		}
		keys = append(keys, info.Key)
	}
	if len(keys) != 1 || keys[0] != "a.csv" {
		t.Errorf("List = %q, want [a.csv]", keys)
	}
}
