package storage

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
)

// An Opener opens the Bucket that a URL names. Open is the default Opener.
// Code that opens buckets by URL takes an Opener (as an option, or through
// the context, see WithOpener) so that one process can run with several
// storage configurations, such as two S3 endpoints with different
// credentials. Package storage/s3 builds one from explicit settings with
// s3.Opener.
type Opener func(ctx context.Context, url string) (Bucket, error)

var _ Opener = Open

// A SchemeOpener creates a Bucket from a parsed URL of one scheme. Backends
// that live in other packages register one with Register.
type SchemeOpener func(ctx context.Context, u *url.URL) (Bucket, error)

var openers struct {
	sync.RWMutex
	m map[string]SchemeOpener
}

type openerKey struct{}

// WithOpener returns a context that carries open. Open, and so every
// package that opens buckets with storage.Open (tables, file sources, the
// engine's checkpoints), then opens URLs with open instead of the default.
// The carried opener is scoped to the context, not the process, so two
// pipelines can use two configurations at once. A nil open removes a
// carried opener.
func WithOpener(ctx context.Context, open Opener) context.Context {
	return context.WithValue(ctx, openerKey{}, open)
}

// OpenerFrom returns the opener carried by ctx, or nil.
func OpenerFrom(ctx context.Context) Opener {
	o, _ := ctx.Value(openerKey{}).(Opener)
	return o
}

// Register makes a backend available to Open under a URL scheme. It is meant
// to be called from the backend package's init function. Register panics if
// open is nil, if the scheme is "file" or "mem" (built in), or if the scheme
// is already registered.
func Register(scheme string, open SchemeOpener) {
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
		openers.m = make(map[string]SchemeOpener)
	}
	if _, dup := openers.m[scheme]; dup {
		panic("storage: Register called twice for scheme " + scheme)
	}
	openers.m[scheme] = open
}

func lookupOpener(scheme string) (SchemeOpener, []string) {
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

// Open returns the Bucket that rawURL names. If ctx carries an opener (see
// WithOpener), Open delegates to it, passing a context without the opener so
// that an opener which falls back to Open cannot recurse; otherwise it
// behaves like OpenDefault.
func Open(ctx context.Context, rawURL string) (Bucket, error) {
	if o := OpenerFrom(ctx); o != nil {
		return o(WithOpener(ctx, nil), rawURL)
	}
	return OpenDefault(ctx, rawURL)
}

type readOnlyKey struct{}

// OpenReadOnly opens a bucket for inspection. The local backend skips directory
// creation and name-folding probes. A missing local directory gives an empty
// view. Custom openers can delegate to Open or OpenDefault with the supplied
// context to keep this behavior.
func OpenReadOnly(ctx context.Context, rawURL string) (Bucket, error) {
	bucket, err := Open(context.WithValue(ctx, readOnlyKey{}, true), rawURL)
	if err != nil {
		return nil, err
	}
	return readOnlyBucket{bucket}, nil
}

type readOnlyBucket struct{ Bucket }

func (bucket readOnlyBucket) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	return OpenRange(ctx, bucket.Bucket, key, offset, length)
}

func (readOnlyBucket) Put(context.Context, string, io.Reader) error         { return fs.ErrPermission }
func (readOnlyBucket) PutIfAbsent(context.Context, string, io.Reader) error { return fs.ErrPermission }
func (readOnlyBucket) Delete(context.Context, string) error                 { return fs.ErrPermission }

// OpenDefault opens rawURL with the built-in backends and the registered
// schemes, ignoring any opener carried by ctx. The accepted forms are listed
// in the package documentation. A string without "://" is a local path.
// Openers use it as their fallback for schemes they do not handle.
//
// The s3 scheme needs package storage/s3 to be imported (it registers itself);
// if it is not, OpenDefault says so in its error.
func OpenDefault(ctx context.Context, rawURL string) (Bucket, error) {
	if rawURL == "" {
		return nil, fmt.Errorf("storage: empty URL")
	}
	if !strings.Contains(rawURL, "://") {
		return openLocal(ctx, rawURL)
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("storage: cannot parse URL")
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "file":
		return openFile(ctx, u)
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

func openFile(ctx context.Context, u *url.URL) (Bucket, error) {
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
	return openLocal(ctx, p)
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
