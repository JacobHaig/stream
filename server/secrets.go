package server

import (
	"net/http"

	"github.com/uhstray-io/stream/internal/secrets"
)

// maskOf is the function that masks every secret value of store, or nil
// when it has none: the files the engine, the update history and the
// lineage snapshots write go through it (ADR-0039).
func maskOf(store *secrets.Store) func(string) string {
	if store.Empty() {
		return nil
	}
	return store.Redact
}

// maskSecrets masks every secret value in the answers of next, as
// <secret:name>. A secret reaches an answer only by accident (an error
// message that quotes a value, a plan that shows a literal), so this is
// the last line, after the loader has kept the values out of the text it
// shows. Each write is masked on its own: the API writes a JSON answer,
// and each server-sent event, in one write.
func maskSecrets(next http.Handler, store *secrets.Store) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		next.ServeHTTP(&maskingWriter{ResponseWriter: writer, store: store}, request)
	})
}

// maskingWriter masks secrets in what goes through it.
type maskingWriter struct {
	http.ResponseWriter
	store *secrets.Store
}

// WriteHeader drops a Content-Length: masking changes the length.
func (masking *maskingWriter) WriteHeader(status int) {
	masking.Header().Del("Content-Length")
	masking.ResponseWriter.WriteHeader(status)
}

func (masking *maskingWriter) Write(data []byte) (int, error) {
	masking.Header().Del("Content-Length")
	if _, err := masking.ResponseWriter.Write(masking.store.RedactBytes(data)); err != nil {
		return 0, err
	}
	return len(data), nil
}

// Flush keeps server-sent events flowing.
func (masking *maskingWriter) Flush() {
	if flusher, ok := masking.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

// Unwrap lets http.ResponseController reach the writer below.
func (masking *maskingWriter) Unwrap() http.ResponseWriter { return masking.ResponseWriter }
