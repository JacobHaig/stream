package server

import (
	"context"
	"crypto/subtle"
	"net/http"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/config"
)

// Who did what: every request that passes the token check carries the
// name of its token, the actor. Control actions, settings changes and
// deploys record it in their events, in the update they queue, and in the
// settings history.

// anonymousActor is the actor of a request to a server without tokens.
const anonymousActor = "anonymous"

// NamedToken adds a bearer token with a name (config's server.tokens). The
// name is the actor that the events, the updates and the settings history
// record for what is done with the token. The token of Token (and of
// STREAM_TOKEN) is named "default".
func NamedToken(name, token string) Option {
	return func(cfg *serverConfig) {
		cfg.tokens = append(cfg.tokens, config.NamedToken{Name: name, Token: config.Secret(token)})
	}
}

// setDefaultToken makes token the one named "default", or removes that one
// when token is empty.
func (cfg *serverConfig) setDefaultToken(token string) {
	cfg.tokens = slices.DeleteFunc(cfg.tokens, func(named config.NamedToken) bool { return named.Name == config.DefaultTokenName })
	if token != "" {
		cfg.tokens = append([]config.NamedToken{{Name: config.DefaultTokenName, Token: config.Secret(token)}}, cfg.tokens...)
	}
}

// authEnabled reports whether the server requires a token.
func (srv *Server) authEnabled() bool { return len(srv.cfg.tokens) > 0 }

// authenticate returns the name of the token the request carries, and
// whether it carries one of the server's tokens. Every token is compared,
// in constant time, so the time taken does not say which one matched.
func (srv *Server) authenticate(request *http.Request) (string, bool) {
	given, bearer := strings.CutPrefix(request.Header.Get("Authorization"), "Bearer ")
	if !bearer && eventStream(request.URL.Path) {
		given, bearer = request.URL.Query().Get("token"), true
	}
	if !bearer {
		return "", false
	}
	given = strings.TrimSpace(given)
	name := ""
	for _, named := range srv.cfg.tokens {
		if subtle.ConstantTimeCompare([]byte(given), []byte(named.Token)) == 1 && name == "" {
			name = named.Name
		}
	}
	return name, name != ""
}

type actorKey struct{}

// withActor returns the request with its actor in the context.
func withActor(request *http.Request, actor string) *http.Request {
	return request.WithContext(context.WithValue(request.Context(), actorKey{}, actor))
}

// actorOf returns who sent the request: the name of its token, or
// "anonymous" on a server without tokens.
func actorOf(request *http.Request) string {
	if actor, ok := request.Context().Value(actorKey{}).(string); ok && actor != "" {
		return actor
	}
	return anonymousActor
}
