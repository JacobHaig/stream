package server

import (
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

// NamedToken adds a bearer token with a name and the role admin on every
// pipeline (config's short form of server.tokens, alice: ${ALICE_TOKEN}).
// The name is the actor that the events, the updates and the settings
// history record for what is done with the token. The token of Token (and
// of STREAM_TOKEN) is named "default". RoleToken gives another role.
func NamedToken(name, token string) Option {
	return RoleToken(name, token, config.DefaultRole)
}

// RoleToken adds a bearer token with a name and a role (config's long form
// of server.tokens). With pipelines, the role applies to those pipelines
// only, and the token is a viewer on the others.
func RoleToken(name, token string, role config.Role, pipelines ...string) Option {
	return func(cfg *serverConfig) {
		cfg.tokens = append(cfg.tokens, config.NamedToken{Name: name, Token: config.Secret(token), Role: role, Pipelines: pipelines})
	}
}

// setDefaultToken makes token the one named "default", or removes that one
// when token is empty.
func (cfg *serverConfig) setDefaultToken(token string) {
	cfg.tokens = slices.DeleteFunc(cfg.tokens, func(named config.NamedToken) bool { return named.Name == config.DefaultTokenName })
	if token != "" {
		cfg.tokens = append([]config.NamedToken{{Name: config.DefaultTokenName, Token: config.Secret(token), Role: config.DefaultRole}}, cfg.tokens...)
	}
}

// authEnabled reports whether the server requires a token.
func (srv *Server) authEnabled() bool { return len(srv.cfg.tokens) > 0 }

// authenticate returns the token the request carries, and whether it is
// one of the server's tokens. Every token is compared, in constant time,
// so the time taken does not say which one matched.
func (srv *Server) authenticate(request *http.Request) (config.NamedToken, bool) {
	given, bearer := strings.CutPrefix(request.Header.Get("Authorization"), "Bearer ")
	if !bearer && eventStream(request.URL.Path) {
		given, bearer = request.URL.Query().Get("token"), true
	}
	if !bearer {
		return config.NamedToken{}, false
	}
	given = strings.TrimSpace(given)
	var matched config.NamedToken
	for _, named := range srv.cfg.tokens {
		if subtle.ConstantTimeCompare([]byte(given), []byte(named.Token)) == 1 && matched.Name == "" {
			matched = named
		}
	}
	return matched, matched.Name != ""
}

// actorOf returns who sent the request: the name of its token, or
// "anonymous" on a server without tokens.
func actorOf(request *http.Request) string { return callerOf(request).Name }
