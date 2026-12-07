package storage

import (
	"context"
	"fmt"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
)

// An Opener creates a Bucket from a parsed URL. Backends that live in other
// packages register one with Register.
type Opener func(ctx context.Context, u *url.URL) (Bucket, error)

var openers struct {
	sync.RWMutex
	m map[string]Opener
}

// Register makes a backend available to Open under a URL scheme. It is meant
// to be called from the backend package's init function. Register panics if
// open is nil, if the scheme is "file" or "mem" (built in), or if the scheme
// is already registered.
func Register(scheme string, open Opener) {
	scheme = strings.ToLower(scheme)
	if open == nil {
		panic("storage: Register opener is nil")
	}
	if scheme == "file" || scheme == "mem" {
		panic("storage: Register of built-in scheme " + scheme)
	}
	openers.Lock()
	defer openers.Unlock()
	if openers.m == nil {
		openers.m = make(map[string]Opener)
	}
	if _, dup := openers.m[scheme]; dup {
		panic("storage: Register called twice for scheme " + scheme)
	}
	openers.m[scheme] = open
}

func lookupOpener(scheme string) (Opener, []string) {
	openers.RLock()
	defer openers.RUnlock()
	if o, ok := openers.m[scheme]; ok {
		return o, nil
	}
	schemes := []string{"file", "mem"}
	for s := range openers.m {
		schemes = append(schemes, s)
	}
	slices.Sort(schemes)
	return nil, schemes
}

// Open returns the Bucket that rawURL names. The accepted forms are listed in
// the package documentation. A string without "://" is a local path.
//
// The s3 scheme needs package storage/s3 to be imported (it registers itself);
// if it is not, Open says so in its error.
func Open(ctx context.Context, rawURL string) (Bucket, error) {
	if rawURL == "" {
		return nil, fmt.Errorf("storage: empty URL")
	}
	if !strings.Contains(rawURL, "://") {
		return NewLocal(rawURL)
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("storage: parse URL: %w", err)
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "file":
		return openFile(u)
	case "mem":
		return openMem(u)
	}
	open, known := lookupOpener(scheme)
	if open == nil {
		if scheme == "s3" {
			return nil, fmt.Errorf("storage: no backend registered for scheme %q: "+
				"add import _ \"github.com/uhstray-io/stream/storage/s3\" to your program", scheme)
		}
		return nil, fmt.Errorf("storage: unsupported URL scheme %q (registered: %s)",
			scheme, strings.Join(known, ", "))
	}
	return open(ctx, u)
}

func openFile(u *url.URL) (Bucket, error) {
	if u.Host != "" && u.Host != "localhost" {
		return nil, fmt.Errorf("storage: file URL %q has host %q: use file:///absolute/path or a bare path", u.String(), u.Host)
	}
	if u.RawQuery != "" {
		return nil, fmt.Errorf("storage: file URL %q: query parameters are not supported", u.String())
	}
	p := u.Path
	if p == "" {
		return nil, fmt.Errorf("storage: file URL %q has no path", u.String())
	}
	// file:///C:/data on Windows parses to the path "/C:/data".
	if runtime.GOOS == "windows" && len(p) >= 3 && p[0] == '/' && p[2] == ':' {
		p = p[1:]
	}
	return NewLocal(p)
}

func openMem(u *url.URL) (Bucket, error) {
	if u.Host == "" {
		return nil, fmt.Errorf("storage: mem URL %q needs a name: mem://name[/prefix]", u.String())
	}
	if u.RawQuery != "" {
		return nil, fmt.Errorf("storage: mem URL %q: query parameters are not supported", u.String())
	}
	return Sub(memNamed(u.Host), strings.Trim(u.Path, "/"))
}
