package server

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/config"
)

// Roles and permissions (ADR-0030). Every route the server registers is
// in routeAccess, with the role it needs. route refuses to register a
// pattern that is not in the table, and TestRouteAccessTable checks that
// the table holds every registered route and nothing else, so a new route
// cannot be forgotten.
//
// A route with {p} in its pattern checks the role on that pipeline, so a
// token whose role applies to some pipelines only (config's
// server.tokens.<name>.pipelines) is a viewer on the others. A route
// whose pipeline is in the request body (bodyScope) checks the role on
// any pipeline first, and its handler checks the pipeline with permit.
// A few requests need more than their route: a run with full_refresh=true
// and a one-off run that changes the definition need the editor role,
// and a settings change that changes the identity a pipeline runs as
// (run_as) needs the admin role. Their handlers check that with permit
// too.

// routeRule is what a route needs.
type routeRule struct {
	// role is the role the route needs; "" for a public route, which
	// needs no token at all (health checks, the dashboard's files).
	role config.Role
	// bodyScope marks a route that is not under /api/pipelines/{p} but
	// acts on one pipeline, named in the body: its handler calls permit.
	bodyScope bool
}

var (
	readRoute    = routeRule{role: config.RoleViewer}
	operateRoute = routeRule{role: config.RoleOperator}
	editRoute    = routeRule{role: config.RoleEditor}
	adminRoute   = routeRule{role: config.RoleAdmin}
	publicRoute  = routeRule{}
)

// routeAccess is the role each route needs, by its ServeMux pattern.
// server/API.md has the same table; TestAPIDocumentsRoles keeps them
// equal.
var routeAccess = map[string]routeRule{
	// The server, the pipelines and their history.
	"GET /api/info":                                     readRoute,
	"GET /api/compute":                                  readRoute,
	"GET /api/pipelines":                                readRoute,
	"GET /api/pipelines/{p}":                            readRoute,
	"GET /api/pipelines/{p}/updates":                    readRoute,
	"GET /api/pipelines/{p}/quality":                    readRoute,
	"GET /api/pipelines/{p}/updates/{id}":               readRoute,
	"GET /api/pipelines/{p}/checks":                     readRoute,
	"GET /api/workloads":                                readRoute,
	"GET /api/metrics":                                  readRoute,
	"GET /api/log":                                      readRoute,
	"GET /api/events":                                   readRoute,
	"GET /api/schema/stream.yaml":                       readRoute,
	"GET /api/schema/settings":                          readRoute,
	"GET /metrics":                                      readRoute,
	"/api/":                                             readRoute,
	"GET /api/pipelines/{p}/settings":                   readRoute,
	"GET /api/pipelines/{p}/settings/records/{hash}":    readRoute,
	"GET /api/pipelines/{p}/settings/history":           readRoute,
	"GET /api/pipelines/{p}/settings/history/{version}": readRoute,
	"GET /api/pipelines/{p}/settings/diff":              readRoute,
	"GET /api/pipelines/{p}/settings/patch":             readRoute,
	"GET /api/settings/drift":                           readRoute,
	"GET /api/identities":                               readRoute,
	"GET /api/tables/{p}/{t}":                           readRoute,
	"GET /api/tables/{p}/{t}/preview":                   readRoute,
	"GET /api/tables/{p}/{t}/tags":                      readRoute,
	"GET /api/tables/{p}/{t}/diff":                      readRoute,
	"GET /api/catalog":                                  readRoute,
	"GET /api/catalog/{cat}":                            readRoute,
	"GET /api/catalog/{cat}/{sch}":                      readRoute,
	"GET /api/catalog/{cat}/{sch}/{tbl}":                readRoute,
	"GET /api/catalog/{cat}/{sch}/{tbl}/preview":        readRoute,
	"GET /api/lineage":                                  readRoute,
	"GET /api/lineage/{p}/{t}":                          readRoute,
	"GET /api/lineage/{p}/{t}/trace":                    readRoute,
	"GET /api/lineage/{p}/{t}/impact":                   readRoute,
	"GET /api/lineage/{p}/{t}/versions/{version}":       readRoute,
	"GET /api/inspect/{p}/nodes":                        readRoute,
	"GET /api/inspect/{p}/nodes/{node}/rows":            readRoute,
	"GET /api/inspect/{p}/nodes/{node}/compare":         readRoute,
	"GET /api/inspect/{p}/nodes/{node}/profile":         readRoute,
	"GET /api/inspect/{p}/tap":                          readRoute,
	"POST /api/inspect/{p}/preview":                     readRoute,
	"GET /api/editor/catalog":                           readRoute,
	"GET /api/editor/sources":                           readRoute,
	"GET /api/editor/pipelines":                         readRoute,
	"GET /api/editor/document/{pipeline}":               readRoute,
	"GET /api/editor/folders":                           readRoute,
	"GET /api/editor/events":                            readRoute,
	"POST /api/editor/changes":                          readRoute,
	"POST /api/editor/validate":                         readRoute,
	"POST /api/editor/preview":                          readRoute,
	"POST /api/pipelines/{p}/{action}":                  readRoute, // an unknown action: 404
	"POST /api/pipelines/{p}/run":                       operateRoute,
	"POST /api/pipelines/{p}/pause":                     operateRoute,
	"POST /api/pipelines/{p}/resume":                    operateRoute,
	"POST /api/pipelines/{p}/cancel":                    operateRoute,
	"POST /api/pipelines/{p}/checks/run":                operateRoute,
	"POST /api/pipelines/{p}/full-refresh":              editRoute,
	"PUT /api/pipelines/{p}/settings":                   editRoute,
	"DELETE /api/pipelines/{p}/settings":                editRoute,
	"POST /api/pipelines/{p}/settings/rollback":         editRoute,
	"GET /api/pipelines/{p}/backfills":                  readRoute,
	"GET /api/pipelines/{p}/backfills/{id}":             readRoute,
	"POST /api/pipelines/{p}/backfills":                 editRoute,
	"POST /api/pipelines/{p}/backfills/{id}/cancel":     editRoute,
	"POST /api/pipelines/{p}/backfills/{id}/resume":     editRoute,
	"POST /api/tables/{p}/{t}/tags":                     editRoute,
	"PUT /api/pipelines/{p}/run-as":                     adminRoute,
	"DELETE /api/tables/{p}/{t}/tags/{name}":            editRoute,
	"POST /api/editor/save":                             {role: config.RoleEditor, bodyScope: true},
	"POST /api/editor/deploy":                           {role: config.RoleEditor, bodyScope: true},
	"GET /healthz":                                      publicRoute,
	"GET /readyz":                                       publicRoute,
	"/":                                                 publicRoute,
}

// route registers a handler for pattern with the access its rule in
// routeAccess gives: a public route as it is, any other behind guard. A
// pattern that is not in the table is a bug, found by any test that
// builds a server.
func (srv *Server) route(mux *http.ServeMux, pattern string, handler http.Handler) {
	rule, found := routeAccess[pattern]
	if !found {
		panic("server: the route " + pattern + " is not in routeAccess (server/access.go): give it the role it needs")
	}
	srv.registered = append(srv.registered, pattern)
	if rule.role != "" {
		handler = srv.guard(handler, rule.role, strings.Contains(pattern, "{p}"))
	}
	mux.Handle(pattern, handler)
}

type callerKey struct{}

// caller is who sent a request, as a token without its value: the name,
// the role and the pipelines the role applies to.
type caller = config.NamedToken

// withCaller returns the request with its caller in the context.
func withCaller(request *http.Request, who caller) *http.Request {
	who.Token = ""
	return request.WithContext(context.WithValue(request.Context(), callerKey{}, who))
}

// callerOf returns who sent the request. A request that did not pass the
// guard is an anonymous viewer.
func callerOf(request *http.Request) caller {
	if who, ok := request.Context().Value(callerKey{}).(caller); ok {
		return who
	}
	return caller{Name: anonymousActor, Role: config.RoleViewer}
}

// anonymous is the caller on a server without tokens: an admin, or a
// viewer on a read-only server.
func (srv *Server) anonymous(request *http.Request) caller {
	if srv.readOnly(request) {
		return caller{Name: anonymousActor, Role: config.RoleViewer}
	}
	return caller{Name: anonymousActor, Role: config.RoleAdmin}
}

// refusal is the answer of a request whose role is too low.
type refusal struct {
	Error string `json:"error"`
	// Role is the caller's role where it asked; NeedsRole the role the
	// request needs.
	Role      config.Role `json:"role"`
	NeedsRole config.Role `json:"needs_role"`
}

// permit reports whether the request's caller has the role needed on
// pipeline ("" for what is not tied to one pipeline), and writes 403
// naming the role needed when not. what says what was asked, such as
// "a full refresh".
func (srv *Server) permit(writer http.ResponseWriter, request *http.Request, needed config.Role, pipeline, what string) bool {
	who := callerOf(request)
	have := who.Role
	if pipeline != "" {
		have = who.RoleOn(pipeline)
	}
	if have.Allows(needed) {
		return true
	}
	message := fmt.Sprintf("%s needs the %s role", what, needed)
	if pipeline != "" {
		message += " on pipeline " + pipeline
	}
	message += fmt.Sprintf("; the token %q has the %s role", who.Name, have)
	if pipeline != "" && have != who.Role {
		message += fmt.Sprintf(" there (its %s role applies only to %s)", who.Role, strings.Join(who.Pipelines, ", "))
	}
	writeJSON(writer, http.StatusForbidden, refusal{Error: message, Role: have, NeedsRole: needed})
	return false
}

// registeredRoutes returns the patterns the server registered, sorted.
func (srv *Server) registeredRoutes() []string { return slices.Sorted(slices.Values(srv.registered)) }
