// Package secrets resolves the {{secret:name}} references of a SQL
// project and masks their values wherever stream shows text: API
// responses, log lines, events, `stream render` and the support bundle.
//
// A secret's value comes from the environment variable
// STREAM_SECRET_<NAME> (the name in upper case), or else from the secrets
// file that stream.yaml names (secrets: {file: ...}): one name=value line
// per secret, with # comments and blank lines; spaces around the name
// and the value are dropped. Names are matched without
// regard to case.
//
// Masking works on text: every known value is replaced with
// <secret:name>. So a value must be long enough that it cannot appear by
// chance; a secret shorter than MinLength is refused.
package secrets

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// EnvPrefix starts the environment variables that hold secrets:
// STREAM_SECRET_API_KEY holds {{secret:api_key}}.
const EnvPrefix = "STREAM_SECRET_"

// MinLength is the shortest secret value stream accepts. A shorter value
// could appear in other text by chance, and masking it would garble that
// text, or fail to hide the value.
const MinLength = 8

// Store holds the secrets of one process. The zero Store has no secrets;
// use New. A Store is safe for concurrent use.
type Store struct {
	lock sync.RWMutex
	// values maps a name in upper case to its value and its name as the
	// environment or the file writes it.
	values map[string]entry
	// replacer masks every value; nil when there are none.
	replacer *strings.Replacer
	// placeholders makes Value give a placeholder for a secret that is
	// not set, instead of an error.
	placeholders bool
	// scope, when set, is the identity whose secrets Value gives: a
	// secret outside it is an error, set or not.
	scope *Scope
}

// Scope is what one identity may read (ADR-0039).
type Scope struct {
	// Pipeline and Identity name who reads: the pipeline, and the
	// identity it runs as. They are only for the error.
	Pipeline, Identity string
	// Allows reports whether the identity may read the secret name.
	Allows func(name string) bool
}

// ErrOutOfScope is returned (wrapped) for a secret that the identity a
// pipeline runs as may not read.
var ErrOutOfScope = errors.New("the identity may not read this secret")

// Scoped returns a store with the same secrets whose Value refuses every
// secret that scope does not allow. Masking is the same: a scoped store
// still masks every secret value it knows.
func (store *Store) Scoped(scope Scope) *Store {
	out := &Store{values: map[string]entry{}, scope: &scope}
	if store != nil {
		store.lock.RLock()
		maps.Copy(out.values, store.values)
		out.replacer = store.replacer
		out.placeholders = store.placeholders
		store.lock.RUnlock()
	}
	return out
}

type entry struct {
	name  string
	value string
}

// New reads the secrets of the environment (STREAM_SECRET_*) and of the
// secrets file at path, when path is not empty. environ is the
// environment, as os.Environ returns it.
func New(path string, environ []string) (*Store, error) {
	store := &Store{values: map[string]entry{}}
	if path != "" {
		if err := store.readFile(path); err != nil {
			return nil, err
		}
	}
	for _, pair := range environ {
		key, value, found := strings.Cut(pair, "=")
		name, isSecret := strings.CutPrefix(key, EnvPrefix)
		if !found || !isSecret || name == "" {
			continue
		}
		store.values[strings.ToUpper(name)] = entry{name: strings.ToLower(name), value: value}
	}
	store.build()
	return store, nil
}

// FromEnvironment returns the secrets of the process's environment and of
// the secrets file at path, when path is not empty.
func FromEnvironment(path string) (*Store, error) { return New(path, os.Environ()) }

// readFile reads name=value lines.
func (store *Store) readFile(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("secrets file: %w", err)
	}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	line := 0
	for scanner.Scan() {
		line++
		text := strings.TrimRight(scanner.Text(), "\r")
		trimmed := strings.TrimSpace(text)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		name, value, found := strings.Cut(text, "=")
		name = strings.TrimSpace(name)
		if !found || name == "" {
			// The line is not shown: it may hold a value.
			return fmt.Errorf("%s:%d: want name=value", path, line)
		}
		store.values[strings.ToUpper(name)] = entry{name: name, value: strings.TrimSpace(value)}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("secrets file %s: %w", path, err)
	}
	return nil
}

// build makes the replacer that masks every value long enough to mask.
// It masks the value as written and as JSON, SQL (with and without
// escaped backslashes) and Go quoting write it,
// longest first, so that no form leaves a piece of the value behind.
func (store *Store) build() {
	type pair struct{ form, mask string }
	var pairs []pair
	for _, item := range store.values {
		if len(item.value) < MinLength {
			continue
		}
		mask := "<secret:" + item.name + ">"
		forms := []string{item.value}
		if encoded, err := json.Marshal(item.value); err == nil {
			forms = append(forms, string(encoded[1:len(encoded)-1]))
		}
		quoted := strconv.Quote(item.value)
		forms = append(forms, quoted[1:len(quoted)-1],
			strings.ReplaceAll(strings.ReplaceAll(item.value, `\`, `\\`), "'", "''"),
			strings.ReplaceAll(item.value, "'", "''"))
		for _, form := range forms {
			if !slices.ContainsFunc(pairs, func(known pair) bool { return known.form == form }) {
				pairs = append(pairs, pair{form, mask})
			}
		}
	}
	if len(pairs) == 0 {
		store.replacer = nil
		return
	}
	slices.SortFunc(pairs, func(left, right pair) int { return len(right.form) - len(left.form) })
	args := make([]string, 0, 2*len(pairs))
	for _, item := range pairs {
		args = append(args, item.form, item.mask)
	}
	store.replacer = strings.NewReplacer(args...)
}

// ErrNotSet is returned (wrapped) for a secret that no source sets.
var ErrNotSet = errors.New("secret is not set")

// Value returns the value of the secret name. The error never holds a
// value.
func (store *Store) Value(name string) (string, error) {
	if store == nil {
		return "", fmt.Errorf("{{secret:%s}}: secrets are not available here", name)
	}
	if scope := store.scope; scope != nil && scope.Allows != nil && !scope.Allows(name) {
		return "", fmt.Errorf("{{secret:%s}}: pipeline %s runs as identity %s: %w; add the secret to identities.%s.secrets in stream.yaml, or run the pipeline as another identity",
			name, scope.Pipeline, scope.Identity, ErrOutOfScope, scope.Identity)
	}
	store.lock.RLock()
	item, found := store.values[strings.ToUpper(name)]
	store.lock.RUnlock()
	if !found && store.placeholders {
		return Placeholder(name), nil
	}
	if !found {
		return "", fmt.Errorf("{{secret:%s}}: %w: set the environment variable %s%s or add it to the secrets file named in stream.yaml (secrets: {file: ...})",
			name, ErrNotSet, EnvPrefix, strings.ToUpper(name))
	}
	if len(item.value) < MinLength {
		return "", fmt.Errorf("{{secret:%s}}: the value is shorter than %d characters; stream masks secrets by their text and cannot mask one this short", name, MinLength)
	}
	return item.value, nil
}

// Placeholder is the text a secret that is not set stands for in a store
// made with WithPlaceholders.
func Placeholder(name string) string { return "<secret:" + name + ">" }

// WithPlaceholders returns a store with the same secrets that gives
// Placeholder(name) for a secret that is not set, instead of an error.
// `stream validate` and `stream render` use it, so that they work where
// the secrets are not set, such as a build machine.
func (store *Store) WithPlaceholders() *Store {
	out := &Store{values: map[string]entry{}, placeholders: true}
	if store != nil {
		store.lock.RLock()
		maps.Copy(out.values, store.values)
		out.replacer = store.replacer
		out.scope = store.scope
		store.lock.RUnlock()
	}
	return out
}

// Has reports whether the secret name is set.
func (store *Store) Has(name string) bool {
	if store == nil {
		return false
	}
	store.lock.RLock()
	defer store.lock.RUnlock()
	_, found := store.values[strings.ToUpper(name)]
	return found
}

// Writer returns a writer that masks every secret value in what goes
// through it, one write at a time: the CLI writes each line in one write.
func (store *Store) Writer(out io.Writer) io.Writer {
	if store.Empty() {
		return out
	}
	return &maskingWriter{out: out, store: store}
}

type maskingWriter struct {
	out   io.Writer
	store *Store
}

func (masking *maskingWriter) Write(data []byte) (int, error) {
	if _, err := masking.out.Write(masking.store.RedactBytes(data)); err != nil {
		return 0, err
	}
	return len(data), nil
}

// Match returns the name of the secret whose value is value, if there is
// one. The saved settings use it to refuse a secret written as plain text.
func (store *Store) Match(value string) (name string, found bool) {
	if store == nil || value == "" {
		return "", false
	}
	store.lock.RLock()
	defer store.lock.RUnlock()
	for _, key := range slices.Sorted(maps.Keys(store.values)) {
		if item := store.values[key]; item.value == value {
			return item.name, true
		}
	}
	return "", false
}

// Empty reports whether the store has no value to mask.
func (store *Store) Empty() bool {
	if store == nil {
		return true
	}
	store.lock.RLock()
	defer store.lock.RUnlock()
	return store.replacer == nil
}

// Redact returns text with every secret value replaced by <secret:name>.
func (store *Store) Redact(text string) string {
	if store == nil {
		return text
	}
	store.lock.RLock()
	replacer := store.replacer
	store.lock.RUnlock()
	if replacer == nil {
		return text
	}
	return replacer.Replace(text)
}

// RedactBytes is Redact for bytes. It returns data itself when there is
// nothing to mask.
func (store *Store) RedactBytes(data []byte) []byte {
	if store.Empty() {
		return data
	}
	return []byte(store.Redact(string(data)))
}

// Handler returns a log handler that masks every secret value in the
// message and the attributes of each record before next sees it.
func (store *Store) Handler(next slog.Handler) slog.Handler {
	return &handler{next: next, store: store}
}

type handler struct {
	next  slog.Handler
	store *Store
}

func (logger *handler) Enabled(ctx context.Context, level slog.Level) bool {
	return logger.next.Enabled(ctx, level)
}

func (logger *handler) Handle(ctx context.Context, record slog.Record) error {
	if logger.store.Empty() {
		return logger.next.Handle(ctx, record)
	}
	out := slog.NewRecord(record.Time, record.Level, logger.store.Redact(record.Message), record.PC)
	record.Attrs(func(attr slog.Attr) bool {
		out.AddAttrs(logger.attr(attr))
		return true
	})
	return logger.next.Handle(ctx, out)
}

func (logger *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	masked := make([]slog.Attr, len(attrs))
	for index, attr := range attrs {
		masked[index] = logger.attr(attr)
	}
	return &handler{next: logger.next.WithAttrs(masked), store: logger.store}
}

func (logger *handler) WithGroup(name string) slog.Handler {
	return &handler{next: logger.next.WithGroup(name), store: logger.store}
}

// attr masks the text of one attribute, and of the attributes of a group.
func (logger *handler) attr(attr slog.Attr) slog.Attr {
	value := attr.Value.Resolve()
	switch value.Kind() {
	case slog.KindString:
		return slog.String(attr.Key, logger.store.Redact(value.String()))
	case slog.KindGroup:
		group := value.Group()
		masked := make([]any, len(group))
		for index, member := range group {
			masked[index] = logger.attr(member)
		}
		return slog.Group(attr.Key, masked...)
	case slog.KindAny:
		if failure, isError := value.Any().(error); isError {
			return slog.String(attr.Key, logger.store.Redact(failure.Error()))
		}
		return slog.String(attr.Key, logger.store.Redact(value.String()))
	}
	return attr
}
