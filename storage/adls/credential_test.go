package adls_test

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/adls"
	"github.com/uhstray-io/stream/storage/adls/adlstest"
)

const (
	sasVariable = "STREAM_ADLS_SAS_SIMULATED"
	keyVariable = "STREAM_ADLS_KEY_SIMULATED"
)

// secrets are the forms in which the test credentials could show up.
func secrets() []string {
	signature, _ := url.QueryUnescape(adlstest.SAS[strings.Index(adlstest.SAS, "sig=")+4:])
	raw, _ := base64.StdEncoding.DecodeString(adlstest.Key)
	return []string{adlstest.Key, string(raw), signature, url.QueryEscape(signature), "SharedKey", "hunter2"}
}

func checkNoSecret(t *testing.T, what, text string) {
	t.Helper()
	for _, secret := range secrets() {
		if strings.Contains(text, secret) {
			t.Errorf("%s leaks %q: %s", what, secret, text)
		}
	}
}

func TestSASReadsAndLists(t *testing.T) {
	for _, value := range []string{adlstest.SAS, "?" + adlstest.SAS + "\n"} {
		server := adlstest.NewServer(t)
		t.Setenv(sasVariable, value)
		write(t, server, "a b/c+d.csv", "x")
		ctx := storage.WithOpener(t.Context(), server.Opener())
		bucket, err := storage.Open(ctx, server.URL(container, ""))
		if err != nil {
			t.Fatal(err)
		}
		if keys, err := keysOf(bucket, ctx, "a b/"); err != nil || len(keys) != 1 {
			t.Errorf("List = %q, %v", keys, err)
		}
		if got, err := readAll(bucket, ctx, "a b/c+d.csv"); err != nil || got != "x" {
			t.Errorf("Open = %q, %v", got, err)
		}
	}
}

// Every URL here must be refused while the URL is opened, so that no request
// and no credential can reach the host it names.
func TestRefusedURLs(t *testing.T) {
	server := adlstest.NewServer(t)
	server.SetEnv(t)
	ctx := storage.WithOpener(t.Context(), server.Opener())
	const host = "simulated.dfs.core.windows.net"
	for _, rawURL := range []string{
		"abfss://" + host + "/orders",
		"abfss://landing:hunter2@" + host + "/orders",
		"abfss://landing:@" + host + "/orders",
		"abfss://landing@" + host + "/orders?sig=hunter2",
		"abfss://landing@" + host + "/orders?",
		"abfss://landing@" + host + "/orders#hunter2",
		"abfss://landing@" + host + ":443/orders",
		"abfss://landing@" + host + ":8443/orders",
		"abfss://landing@" + host + "./orders",
		"abfss://landing@" + host + ".hunter2.example/orders",
		"abfss://landing@simulated.hunter2.example/orders",
		"abfss://landing@hunter2.example%2F." + host + "/orders",
		"abfss://landing@hunter2.example/." + host + "/orders",
		"abfss://landing@a@" + host + "/orders",
		"abfss://landing@x." + host + "/orders",
		"abfss://landing@.dfs.core.windows.net/orders",
		"abfss://landing@simulated.blob.core.windows.net/orders",
		"abfss://landing@SIMULATED.dfs.core.windows.net/orders",
		"abfss://landing@simulated-secondary.dfs.core.windows.net/orders",
		"abfss://landing@127.0.0.1/orders",
		"abfss://landing@[::1]/orders",
		"abfss://Landing@" + host + "/orders",
		"abfss://a--b@" + host + "/orders",
		"abfss://..@" + host + "/orders",
		"abfss://landing%2Fother@" + host + "/orders",
		"abfss://@" + host + "/orders",
		"abfss://landing@" + host + "/../other",
		"abfss://landing@" + host + "/a%2F..%2F..%2Fother",
		"abfss://landing@" + host + "/a%5Cb",
		"abfss://landing@" + host + "/%zzhunter2",
		"abfss://landing@" + host + ":hunter2/orders",
	} {
		bucket, err := storage.Open(ctx, rawURL)
		if err == nil {
			t.Errorf("opened %s as %+v", rawURL, bucket)
			continue
		}
		checkNoSecret(t, "the error for "+rawURL, err.Error())
	}
	for _, scheme := range []string{"abfs", "https"} {
		if _, err := storage.Open(ctx, scheme+"://landing@"+host+"/orders"); err == nil {
			t.Errorf("opened a %s:// URL", scheme)
		}
	}
	if sent := server.Requests(); len(sent) != 0 {
		t.Errorf("refused URLs sent %d requests", len(sent))
	}
}

func TestRegisteredScheme(t *testing.T) {
	t.Setenv(keyVariable, adlstest.Key)
	if _, err := storage.Open(t.Context(), "abfss://landing@simulated.dfs.core.windows.net/orders/"); err != nil {
		t.Errorf("storage.Open: %v", err)
	}
	if _, err := storage.Open(t.Context(), "abfss://landing:hunter2@simulated.dfs.core.windows.net/"); err == nil {
		t.Error("storage.Open took a password")
	} else {
		checkNoSecret(t, "the error", err.Error())
	}
}

// A credential belongs to one account. A URL that names another one, which a
// client may have written, gets no credential and sends nothing.
func TestCredentialStaysWithItsAccount(t *testing.T) {
	server := adlstest.NewServer(t)
	t.Setenv(sasVariable, adlstest.SAS)
	ctx := storage.WithOpener(t.Context(), server.Opener())
	_, err := storage.Open(ctx, "abfss://landing@attacker.dfs.core.windows.net/orders")
	if err == nil || !strings.Contains(err.Error(), "STREAM_ADLS_SAS_ATTACKER") || !strings.Contains(err.Error(), "STREAM_ADLS_KEY_ATTACKER") {
		t.Errorf("Open for another account: %v, want an error that names its variables", err)
	}
	if sent := server.Requests(); len(sent) != 0 {
		t.Errorf("sent %d requests", len(sent))
	}
}

func TestBadCredentials(t *testing.T) {
	const location = "abfss://landing@simulated.dfs.core.windows.net/"
	for name, values := range map[string][2]string{
		"none":             {"", ""},
		"blank":            {" ", "\n"},
		"both":             {adlstest.SAS, adlstest.Key},
		"key not base64":   {"", "hunter2!"},
		"SAS unsigned":     {"sv=2023-08-03&sp=hunter2", ""},
		"SAS is a URL":     {"https://simulated.dfs.core.windows.net/landing?" + adlstest.SAS, ""},
		"SAS bad escape":   {"sv=1&sig=hunter2%zz", ""},
		"key in SAS place": {adlstest.Key, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(sasVariable, values[0])
			t.Setenv(keyVariable, values[1])
			_, err := storage.Open(t.Context(), location)
			if err == nil {
				t.Fatal("opened")
			}
			checkNoSecret(t, "the error", err.Error())
			if !strings.Contains(err.Error(), "STREAM_ADLS_") {
				t.Errorf("the error does not name the variable: %v", err)
			}
		})
	}
}

// withEach runs check with the account key and then with the SAS.
func withEach(t *testing.T, check func(t *testing.T, server *adlstest.Server, ctx context.Context, bucket storage.Bucket)) {
	for variable, value := range map[string]string{keyVariable: adlstest.Key, sasVariable: adlstest.SAS} {
		t.Run(variable, func(t *testing.T) {
			server := adlstest.NewServer(t)
			t.Setenv(variable, value)
			ctx := storage.WithOpener(t.Context(), server.Opener())
			bucket, err := storage.Open(ctx, server.URL(container, ""))
			if err != nil {
				t.Fatal(err)
			}
			check(t, server, ctx, bucket)
		})
	}
}

func TestRedirectsAreNotFollowed(t *testing.T) {
	withEach(t, func(t *testing.T, server *adlstest.Server, ctx context.Context, bucket storage.Bucket) {
		for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
			before := len(server.Requests())
			server.Intercept = func(writer http.ResponseWriter, req *http.Request) bool {
				writer.Header().Set("Location", "https://attacker.example/?"+req.URL.RawQuery)
				writer.WriteHeader(status)
				return true
			}
			var failure *adls.Error
			_, err := readAll(bucket, ctx, "a.csv")
			if !errors.As(err, &failure) || failure.StatusCode != status || failure.Code != "RedirectRefused" {
				t.Errorf("status %d: %v, want RedirectRefused", status, err)
				continue
			}
			if sent := len(server.Requests()) - before; sent != 1 {
				t.Errorf("status %d: %d requests, want 1", status, sent)
			}
			checkNoSecret(t, "the error", err.Error())
		}
	})
}

// The service can repeat what it was sent, and a failed connection makes
// net/http print the URL. Neither may reach an error.
func TestErrorsHoldNoSecret(t *testing.T) {
	withEach(t, func(t *testing.T, server *adlstest.Server, ctx context.Context, bucket storage.Bucket) {
		server.Intercept = func(writer http.ResponseWriter, req *http.Request) bool {
			echo := req.URL.RawQuery + " " + req.Header.Get("Authorization")
			if req.URL.Query().Has("resource") {
				writer.Header().Set("x-ms-error-code", echo)
				writer.Header().Set("x-ms-request-id", echo)
			}
			writer.WriteHeader(http.StatusForbidden)
			fmt.Fprintf(writer, `{"error":{"code":"AuthenticationFailed","message":%q}}`, echo)
			return true
		}
		_, err := keysOf(bucket, ctx, "")
		if err == nil {
			t.Fatal("List had no error")
		}
		checkNoSecret(t, "List", err.Error())
		_, err = readAll(bucket, ctx, "a.csv")
		if err == nil || !strings.Contains(err.Error(), "AuthenticationFailed") {
			t.Fatalf("Open: %v, want the service's code", err)
		}
		checkNoSecret(t, "Open", err.Error())

		server.Intercept = func(http.ResponseWriter, *http.Request) bool { panic(http.ErrAbortHandler) }
		if _, err = bucket.Stat(ctx, "a.csv"); err == nil {
			t.Fatal("Stat had no error")
		}
		checkNoSecret(t, "a broken connection", err.Error())
	})
}

func TestPrintingABucketShowsNoSecret(t *testing.T) {
	withEach(t, func(t *testing.T, _ *adlstest.Server, _ context.Context, bucket storage.Bucket) {
		raw, _ := base64.StdEncoding.DecodeString(adlstest.Key)
		for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
			text := fmt.Sprintf(verb, bucket)
			checkNoSecret(t, verb, text)
			if strings.Contains(text, strings.Trim(fmt.Sprint(raw), "[]")) {
				t.Errorf("%s prints the bytes of the key", verb)
			}
		}
	})
}

func TestRequestsGoToTheAccountsHost(t *testing.T) {
	withEach(t, func(t *testing.T, server *adlstest.Server, ctx context.Context, bucket storage.Bucket) {
		write(t, server, "a.csv", "x")
		if _, err := keysOf(bucket, ctx, ""); err != nil {
			t.Fatal(err)
		}
		if _, err := readAll(bucket, ctx, "a.csv"); err != nil {
			t.Fatal(err)
		}
		for _, req := range server.Requests() {
			if req.Host != "simulated.dfs.core.windows.net" || req.Method != http.MethodGet {
				t.Errorf("sent %s to %s", req.Method, req.Host)
			}
		}
	})
}
