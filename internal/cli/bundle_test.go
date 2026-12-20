package cli

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
)

func TestRedactText(t *testing.T) {
	redact := &redactor{}
	redact.addLiteral("literal-secret-1234")
	for _, testCase := range []struct{ input, want string }{
		{"s3://AKIAEXAMPLE:wJalrXUtnFEMI@bucket/lake", "s3://<redacted>@bucket/lake"},
		{"https://user:pa55word@host:5432/db", "https://<redacted>@host:5432/db"},
		{"https://acct.blob.core.windows.net/c?sv=2022&sig=abc%2Bdef&se=2027", "https://acct.blob.core.windows.net/c?sv=2022&sig=<redacted>&se=2027"},
		{"https://bucket/obj?X-Amz-Credential=AKIA/x&X-Amz-Signature=deadbeef", "https://bucket/obj?X-Amz-Credential=<redacted>&X-Amz-Signature=<redacted>"},
		{"DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=bm90LWEta2V5;EndpointSuffix=core", "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=<redacted>;EndpointSuffix=core"},
		{"host=db user=app password=hunter22 sslmode=require", "host=db user=app password=<redacted> sslmode=require"},
		{"Authorization: Bearer abcdefghijklmnop", "Authorization: Bearer <redacted>"},
		{"key id AKIAABCDEFGHIJKLMNOP in use", "key id <redacted> in use"},
		{"the token is literal-secret-1234.", "the token is <redacted>."},
		{"read_files('s3://b/', format => 'json', 'sas_token' => 'sv=1&sig=2')", "read_files('s3://b/', format => 'json', 'sas_token' => '<redacted>')"},
		{"rows=12 pipeline=shop update=4", "rows=12 pipeline=shop update=4"},
	} {
		if got := redact.text(testCase.input); got != testCase.want {
			t.Errorf("text(%q)\n got %q\nwant %q", testCase.input, got, testCase.want)
		}
	}
}

func TestRedactJSONAndLines(t *testing.T) {
	redact := &redactor{}
	input := `{"auth": true, "auth_token": "tok-123456", "token_count": 3, "s3": {"secret_access_key": "x1y2z3w4", "region": "eu"},
		"AccountKey": "a1b2c3d4", "X-Api-Key": "k1k2k3k4", "keys": ["id"], "password": "",
		"parameters": {"api_key": "p1p2p3p4", "region": "us"},
		"list": [{"name": "api_key", "value": "v1v2v3v4", "file": "f1f2f3f4", "source": "saved"}, {"name": "region", "value": "us"}],
		"sql": "SELECT 1", "storage": "s3://id:pw@bucket/lake"}`
	out := string(redact.json([]byte(input), func(key string, _ any) bool { return key == "sql" }))
	for _, secret := range []string{"tok-123456", "x1y2z3w4", "a1b2c3d4", "k1k2k3k4", "p1p2p3p4", "v1v2v3v4", "f1f2f3f4", "id:pw", "SELECT 1"} {
		if strings.Contains(out, secret) {
			t.Errorf("the JSON still has %q:\n%s", secret, out)
		}
	}
	for _, kept := range []string{`"auth": true`, `"token_count": 3`, `"region": "eu"`, `"keys": [`, `"password": ""`, `"region": "us"`, `"source": "saved"`} {
		if !strings.Contains(out, kept) {
			t.Errorf("the JSON lost %s:\n%s", kept, out)
		}
	}

	lines := string(redact.lines([]byte("server:\n  auth_token: \"tok-abcdef\"\n  address: \"127.0.0.1:8081\"\n" +
		"s3:\n  secret_access_key: plainvalue\n  session_token: \"\"\n" +
		`{"level":"info","msg":"saved","token":"json-line-token"}` + "\nlast line without a break")))
	for _, secret := range []string{"tok-abcdef", "plainvalue", "json-line-token"} {
		if strings.Contains(lines, secret) {
			t.Errorf("the lines still have %q:\n%s", secret, lines)
		}
	}
	for _, kept := range []string{`address: "127.0.0.1:8081"`, `session_token: ""`, "last line without a break"} {
		if !strings.Contains(lines, kept) {
			t.Errorf("the lines lost %s:\n%s", kept, lines)
		}
	}
}

// bundleServe runs `stream serve` on a free port of 127.0.0.1 until the
// test ends, and returns its URL once the pipeline has completed an
// update.
func bundleServe(t *testing.T, dir, pipeline, token string) string {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stdout, stderr := &syncBuffer{}, &syncBuffer{}
	code := make(chan int, 1)
	exited := false
	go func() { code <- Main(ctx, []string{"serve", dir, "--addr", "127.0.0.1:0"}, stdout, stderr) }()
	t.Cleanup(func() {
		cancel()
		if exited {
			return
		}
		select {
		case <-code:
		case <-time.After(30 * time.Second):
			t.Errorf("serve did not stop\n%s", stderr)
		}
	})
	address := regexp.MustCompile(`dashboard\s+(http://127\.0\.0\.1:\d+)/`)
	var base string
	waitUntil(t, pipeline+" completes an update", 20*time.Second, func() bool {
		select {
		case exit := <-code:
			exited = true
			t.Fatalf("serve exited with %d\n%s\n%s", exit, stdout, stderr)
		default:
		}
		found := address.FindStringSubmatch(stdout.String())
		if found == nil {
			return false
		}
		base = found[1]
		request, _ := http.NewRequest(http.MethodGet, base+"/api/pipelines/"+pipeline, nil)
		request.Header.Set("Authorization", "Bearer "+token)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return false
		}
		defer response.Body.Close()
		var detail observe.PipelineDetail
		return response.StatusCode == http.StatusOK && json.NewDecoder(response.Body).Decode(&detail) == nil &&
			detail.LastUpdate != nil && detail.LastUpdate.State == "completed"
	})
	return base
}

// readBundle returns the files of a bundle by their path under its top
// folder.
func readBundle(t *testing.T, name string) map[string]string {
	t.Helper()
	data, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	keep := func(full string, content []byte) {
		_, inner, found := strings.Cut(full, "/")
		if !found || !strings.HasPrefix(full, "stream-support-") {
			t.Errorf("archive entry %s is not under the bundle's folder", full)
		}
		files[inner] = string(content)
	}
	if strings.HasSuffix(name, ".zip") {
		archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range archive.File {
			reader, err := entry.Open()
			if err != nil {
				t.Fatal(err)
			}
			content, err := io.ReadAll(reader)
			reader.Close()
			if err != nil {
				t.Fatal(err)
			}
			keep(entry.Name, content)
		}
		return files
	}
	compressed, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	archive := tar.NewReader(compressed)
	for {
		header, err := archive.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		content, err := io.ReadAll(archive)
		if err != nil {
			t.Fatal(err)
		}
		keep(header.Name, content)
	}
	return files
}

// The bundle of a running server holds its state, the config and the
// SQL, lists every file in its manifest, and holds no secret: not the
// server's token, the S3 keys, a parameter named as a secret, nor
// credentials in the SQL or a log.
func TestSupportBundle(t *testing.T) {
	t.Setenv(ServerEnv, "")
	t.Setenv(config.AuthTokenEnv, "")
	const token = "bundle-test-token-1234"
	t.Setenv("BUNDLE_TEST_S3_SECRET", "s3-secret-value-5678")
	secrets := []string{token, "AKIAABCDEFGHIJKLMNOP", "s3-secret-value-5678", "param-secret-9999", "sql-secret-4242", "log-secret-7777",
		"bundle-secret-3141"}
	t.Setenv("STREAM_SECRET_BUNDLE_KEY", "bundle-secret-3141")
	dir := settingsProject(t, `server: { auth_token: `+token+` }
s3: { region: eu-west-1, access_key_id: AKIAABCDEFGHIJKLMNOP, secret_access_key: ${BUNDLE_TEST_S3_SECRET} }
pipelines:
  - name: shop
    sql: shop
    trigger: { every: 50ms }
    parameters: { api_key: "param-secret-9999", min_amount: { type: int, default: 10 } }
`, map[string]string{"shop": "-- loaded with Password=sql-secret-4242;\n" +
		"CREATE STREAMING TABLE orders AS SELECT *, {{secret:bundle_key}} AS key FROM STREAM read_files('landing/', format => 'json') WHERE amount > {{min_amount}};\n"})
	land(t, dir, "1.json", `{"id":1,"amount":5}`, `{"id":2,"amount":50}`)
	base := bundleServe(t, dir, "shop", token)
	logFile := filepath.Join(t.TempDir(), "serve.log")
	write(t, logFile, "GET /api/info Authorization: Bearer "+token+"\nconnect s3://AKIAABCDEFGHIJKLMNOP:s3-secret-value-5678@lake/x token=log-secret-7777\n"+
		"read with bundle-secret-3141\n")

	output := filepath.Join(t.TempDir(), "bundle.zip")
	var stdout, stderr bytes.Buffer
	if code := Main(t.Context(), []string{"support-bundle", dir, "--server", base, "--token", token, "--output", output, "--log", logFile},
		&stdout, &stderr); code != 0 {
		t.Fatalf("support-bundle: exit %d\n%s%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "wrote "+output) {
		t.Errorf("the command does not say where the bundle is:\n%s", stdout.String())
	}
	info, err := os.Stat(output)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("the bundle has mode %v, want 0600", info.Mode().Perm())
	}
	files := readBundle(t, output)
	for _, want := range []string{"manifest.json", "server/info.json", "server/compute.json", "server/pipelines.json", "server/workloads.json",
		"logs/events.json", "logs/serve.log", "metrics/prometheus.txt", "metrics/series.json", "lineage.json", "config/stream.yaml",
		"sql/shop/shop/shop.sql", "pipelines/shop/pipeline.json", "pipelines/shop/updates.json", "pipelines/shop/settings.json",
		"pipelines/shop/tables/orders.json"} {
		if _, found := files[want]; !found {
			t.Errorf("the bundle has no %s", want)
		}
	}
	for name, content := range files {
		for _, secret := range secrets {
			if strings.Contains(content, secret) {
				t.Errorf("%s holds the secret %q", name, secret)
			}
		}
	}
	if !strings.Contains(files["config/stream.yaml"], "min_amount") || !strings.Contains(files["pipelines/shop/tables/orders.json"], `"sql"`) ||
		!strings.Contains(files["pipelines/shop/pipeline.json"], `"graph"`) || !strings.Contains(files["metrics/prometheus.txt"], "stream_updates_total") {
		t.Errorf("the bundle lost what it should keep:\nstream.yaml:\n%s\norders.json:\n%s", files["config/stream.yaml"], files["pipelines/shop/tables/orders.json"])
	}
	var manifest bundleManifest
	if err := json.Unmarshal([]byte(files["manifest.json"]), &manifest); err != nil {
		t.Fatal(err)
	}
	if len(manifest.Files) != len(files)-1 || manifest.ServerVersion == "" || manifest.Server != base || !manifest.SQL || !manifest.Graph {
		t.Errorf("the manifest lists %d files for %d, server %q version %q", len(manifest.Files), len(files)-1, manifest.Server, manifest.ServerVersion)
	}
	for _, entry := range manifest.Files {
		if content, found := files[entry.Path]; !found || len(content) != entry.Bytes || entry.About == "" {
			t.Errorf("manifest entry %+v does not match the archive", entry)
		}
	}

	// Without SQL and the graph, as a tar.gz.
	output = filepath.Join(t.TempDir(), "bundle.tar.gz")
	stdout.Reset()
	if code := Main(t.Context(), []string{"support-bundle", dir, "--server", base, "--token", token, "--output", output, "--no-sql", "--no-graph"},
		&stdout, &stderr); code != 0 {
		t.Fatalf("support-bundle --no-sql --no-graph: exit %d\n%s%s", code, stdout.String(), stderr.String())
	}
	files = readBundle(t, output)
	for name, content := range files {
		if strings.HasPrefix(name, "sql/") || name == "lineage.json" {
			t.Errorf("--no-sql --no-graph kept %s", name)
		}
		if strings.HasSuffix(name, ".json") && name != "manifest.json" && (strings.Contains(content, `"sql":`) || strings.Contains(content, `"graph":`)) {
			t.Errorf("%s still holds SQL or the graph", name)
		}
		for _, secret := range secrets {
			if strings.Contains(content, secret) {
				t.Errorf("%s holds the secret %q", name, secret)
			}
		}
	}
	if _, found := files["pipelines/shop/tables/orders.json"]; !found {
		t.Error("--no-graph lost the tables")
	}
	if !strings.Contains(files["manifest.json"], "--no-sql") || !strings.Contains(files["manifest.json"], "--no-graph") {
		t.Errorf("the manifest does not say what was left out:\n%s", files["manifest.json"])
	}
}

// With the server down, the bundle holds what the files give; without a
// project either, the command fails.
func TestSupportBundleWithoutServer(t *testing.T) {
	t.Setenv(ServerEnv, "")
	t.Setenv(config.AuthTokenEnv, "")
	dir := settingsProject(t, "pipelines: [{ name: shop, sql: shop }]\n", map[string]string{"shop": copyOf("orders")})
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	down := "http://" + listener.Addr().String()
	listener.Close()

	output := filepath.Join(t.TempDir(), "bundle.zip")
	var stdout, stderr bytes.Buffer
	if code := Main(t.Context(), []string{"support-bundle", dir, "--server", down, "--output", output}, &stdout, &stderr); code != 0 {
		t.Fatalf("support-bundle with the server down: exit %d\n%s%s", code, stdout.String(), stderr.String())
	}
	files := readBundle(t, output)
	if _, found := files["config/stream.yaml"]; !found || !strings.Contains(files["manifest.json"], "everything from the server") {
		t.Errorf("the bundle without a server:\n%s", files["manifest.json"])
	}
	if code := Main(t.Context(), []string{"support-bundle", "--server", down, "--output", output + "2"}, &stdout, &stderr); code != 1 {
		t.Errorf("support-bundle with nothing to collect: exit %d, want 1", code)
	}
}
