// Package adls implements storage.Bucket for Azure Data Lake Storage
// Gen2, written on net/http with no third-party dependencies. By default it
// reads source files through DFS and refuses writes with fs.ErrPermission.
// STREAM_ADLS_BLOB_WRITES_MYLAKE=1 enables writes for account mylake and
// uses its Blob endpoint for all operations.
//
// Importing the package registers the "abfss" URL scheme with storage.Open:
//
//	import _ "github.com/uhstray-io/stream/storage/adls"
//
//	bucket, err := storage.Open(ctx, "abfss://landing@mylake.dfs.core.windows.net/orders/")
//
// Opening checks the URL and the credential and sends no request.
//
// # URLs
//
// The only accepted form is
//
//	abfss://CONTAINER@ACCOUNT.dfs.core.windows.net/PATH
//
// where PATH is optional. Requests use HTTPS on that host or, with writes
// enabled, ACCOUNT.blob.core.windows.net. The URL parser refuses
// other hosts, ports, queries and fragments. A redirect is an error.
//
// # Credentials
//
// Credentials come from the server's environment, one variable per storage
// account, named after the account in upper case. For the account "mylake":
//
//	STREAM_ADLS_SAS_MYLAKE   a shared access signature (SAS) token
//	STREAM_ADLS_KEY_MYLAKE   the account key
//
// Set exactly one of them. A URL cannot carry a credential, and a URL that
// names an account with no variable is refused, so one account's credential
// is never used for another. README.md in this directory has the setup steps.
//
// # Listing
//
// List holds the whole listing in memory before it yields the first object,
// about 35 MiB for every 100,000 files.
// An account with a hierarchical namespace lists '/' before every other
// character, which is not the byte order that storage.Bucket promises, so the
// listing has to be sorted here. ListFrom is not implemented for the same
// reason: the service would start at a different place.
package adls

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/uhstray-io/stream/storage"
)

func init() {
	storage.Register("abfss", OpenURL)
}

// endpointSuffix follows the account name in every host this package talks to.
const endpointSuffix = ".dfs.core.windows.net"

var (
	accountName   = regexp.MustCompile(`^[a-z0-9]{3,24}$`)
	containerName = regexp.MustCompile(`^[$a-z0-9][-a-z0-9]{1,61}[a-z0-9]$`)
)

// Config holds the settings of an Opener. It has no credentials on purpose:
// they come only from the environment.
type Config struct {
	// HTTPClient sends the requests. If nil, a client shared by the process
	// is used. It is copied, and the copy follows no redirects.
	HTTPClient *http.Client

	// RetryBaseDelay is the longest wait before the first retry. It doubles
	// with every retry. Zero means 100ms.
	RetryBaseDelay time.Duration
}

// OpenURL opens an abfss:// URL. It is registered with storage.Open.
func OpenURL(_ context.Context, location *url.URL) (storage.Bucket, error) {
	return open(location, Config{})
}

// Opener returns a storage.Opener that opens abfss:// URLs with cfg and every
// other URL with storage.OpenDefault.
func Opener(cfg Config) storage.Opener {
	return func(ctx context.Context, rawURL string) (storage.Bucket, error) {
		scheme, _, found := strings.Cut(rawURL, "://")
		if !found || !strings.EqualFold(scheme, "abfss") {
			return storage.OpenDefault(ctx, rawURL)
		}
		location, err := url.Parse(rawURL)
		if err != nil {
			return nil, badURL("it does not parse") // err would repeat the URL
		}
		return open(location, cfg)
	}
}

func open(location *url.URL, cfg Config) (storage.Bucket, error) {
	account, container, err := parse(location)
	if err != nil {
		return nil, err
	}
	creds, err := credentialFor(account)
	if err != nil {
		return nil, err
	}
	bucket := &Bucket{client: newClient(account, creds, cfg), container: container}
	return storage.Sub(bucket, strings.Trim(location.Path, "/"))
}

// parse returns the account and the container that location names. Its errors
// never repeat the URL, because a refused URL may hold a secret that someone
// put in it by mistake.
func parse(location *url.URL) (account, container string, err error) {
	if location.User == nil {
		return "", "", badURL("it names no container")
	}
	if _, set := location.User.Password(); set {
		return "", "", badURL("it holds a password; credentials come from the server's environment")
	}
	if location.RawQuery != "" || location.ForceQuery {
		return "", "", badURL("it has a query; credentials come from the server's environment")
	}
	if location.Fragment != "" {
		return "", "", badURL("it has a fragment")
	}
	account, found := strings.CutSuffix(location.Host, endpointSuffix)
	if !found || !accountName.MatchString(account) {
		return "", "", badURL("its host is not ACCOUNT" + endpointSuffix)
	}
	container = location.User.Username()
	if !containerName.MatchString(container) || strings.Contains(container, "--") {
		return "", "", badURL("its container name is not valid")
	}
	return account, container, nil
}

func badURL(problem string) error {
	return fmt.Errorf("adls: refused the URL: %s (want abfss://CONTAINER@ACCOUNT%s/PATH)", problem, endpointSuffix)
}
