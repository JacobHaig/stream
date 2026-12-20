package server_test

import (
	"maps"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/internal/editor"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/server"
)

// Every route the server registers is in the access table, and the table
// names no route the server does not have: a new route cannot be added
// without saying which role it needs.
func TestRouteAccessTable(t *testing.T) {
	srv := server.New(server.Checkpoints(t.TempDir()), server.Dashboard(), server.Metrics(), server.Project(t.TempDir()),
		server.NoSignals(), server.Logger(quiet()), server.Token(""))
	registered := server.RegisteredRoutes(srv)
	table := slices.Sorted(maps.Keys(server.RouteRoles()))
	if !slices.Equal(registered, table) {
		for _, pattern := range registered {
			if !slices.Contains(table, pattern) {
				t.Errorf("the route %s is not in the access table", pattern)
			}
		}
		for _, pattern := range table {
			if !slices.Contains(registered, pattern) {
				t.Errorf("the access table names %s, which the server does not register", pattern)
			}
		}
	}
	// The POSTs that only compute an answer (a preview, a validation).
	reads := []string{"POST /api/inspect/{p}/preview", "POST /api/editor/changes", "POST /api/editor/validate",
		"POST /api/editor/preview", "POST /api/pipelines/{p}/{action}"}
	for pattern, role := range server.RouteRoles() {
		method, _, withMethod := strings.Cut(pattern, " ")
		switch {
		case role == "" && strings.Contains(pattern, "/api/"):
			t.Errorf("%s is public: an API route needs a role", pattern)
		case withMethod && method != http.MethodGet && role == string(config.RoleViewer) && !slices.Contains(reads, pattern):
			t.Errorf("%s changes something but needs only the viewer role", pattern)
		case role != "" && role != string(config.RoleViewer) && !strings.Contains(pattern, "{p}") && !server.BodyScoped(pattern):
			// Without {p} or a pipeline in the body, a pipeline scope
			// could not be checked.
			t.Errorf("%s needs the %s role but checks no pipeline", pattern, role)
		}
	}
}

// server/API.md lists every route with its role, as the table has it.
func TestAPIDocumentsRoles(t *testing.T) {
	data, err := os.ReadFile("API.md")
	if err != nil {
		t.Fatal(err)
	}
	row := regexp.MustCompile("(?m)^\\| `([^`]+)` \\| (viewer|operator|editor|admin|none)\\b")
	documented := map[string]string{}
	for _, match := range row.FindAllStringSubmatch(string(data), -1) {
		role := match[2]
		if role == "none" {
			role = ""
		}
		documented[match[1]] = role
	}
	if want := server.RouteRoles(); !maps.Equal(documented, want) {
		for pattern, role := range want {
			if got, found := documented[pattern]; !found || got != role {
				t.Errorf("API.md's roles table: %s is %q, want %q", pattern, got, role)
			}
		}
		for pattern := range documented {
			if _, found := want[pattern]; !found {
				t.Errorf("API.md's roles table names %s, which the server does not have", pattern)
			}
		}
	}
}

// refusalReply is a 403 for a role too low.
type refusalReply struct {
	Error     string
	Role      string
	NeedsRole string `json:"needs_role"`
}

// Each role can do what the table says and no more; a refusal names the
// role needed; a token whose role applies to other pipelines is a viewer
// on this one.
func TestRoles(t *testing.T) {
	dir := shopProject(t)
	_, base, _ := serveProject(t, dir,
		server.RoleToken("vera", "viewer-token", config.RoleViewer),
		server.RoleToken("otto", "operator-token", config.RoleOperator),
		server.RoleToken("eddie", "editor-token", config.RoleEditor),
		server.NamedToken("ada", "admin-token"),
		server.RoleToken("scoped", "scoped-token", config.RoleEditor, "reports"))
	shop := base + "/api/pipelines/shop"

	whoIs := func(token string) observe.Caller {
		var info observe.ServerInfo
		if status, _ := sendWith(t, http.MethodGet, base+"/api/info", bearer(token), nil, &info); status != http.StatusOK {
			t.Fatalf("GET /api/info with %s: %d", token, status)
		}
		return info.Caller
	}
	if who := whoIs("viewer-token"); who.Name != "vera" || who.Role != "viewer" || len(who.Pipelines) != 0 {
		t.Errorf("the viewer is %+v", who)
	}
	if who := whoIs("admin-token"); who.Name != "ada" || who.Role != "admin" {
		t.Errorf("a token in the short form is %+v, want an admin", who)
	}
	if who := whoIs("scoped-token"); who.Role != "editor" || !slices.Equal(who.Pipelines, []string{"reports"}) {
		t.Errorf("the scoped editor is %+v", who)
	}

	refused := func(method, url, token string, body any, needs string, says ...string) {
		t.Helper()
		var reply refusalReply
		status, _ := sendWith(t, method, url, bearer(token), body, &reply)
		if status != http.StatusForbidden || reply.NeedsRole != needs {
			t.Fatalf("%s %s with %s: %d %+v, want 403 naming the %s role", method, url, token, status, reply, needs)
		}
		for _, text := range append(says, "needs the "+needs+" role") {
			if !strings.Contains(reply.Error, text) {
				t.Errorf("%s %s with %s: %q does not say %q", method, url, token, reply.Error, text)
			}
		}
	}
	allowed := func(method, url, token string, body any, want int) {
		t.Helper()
		var reply refusalReply
		if status, _ := sendWith(t, method, url, bearer(token), body, &reply); status != want {
			t.Fatalf("%s %s with %s: %d %+v, want %d", method, url, token, status, reply, want)
		}
	}

	// A viewer reads everything, and changes nothing.
	for _, path := range []string{"", "/settings", "/settings/history", "/updates"} {
		allowed(http.MethodGet, shop+path, "viewer-token", nil, http.StatusOK)
	}
	refused(http.MethodPost, shop+"/pause", "viewer-token", nil, "operator", `the token "vera" has the viewer role`)
	refused(http.MethodPut, shop+"/settings?dry_run=true", "viewer-token", map[string]any{}, "editor")

	// An operator runs, pauses, resumes and cancels, and runs once on
	// another compute pool; settings, a full refresh and a run with other
	// parameters need an editor.
	allowed(http.MethodPost, shop+"/pause", "operator-token", nil, http.StatusAccepted)
	allowed(http.MethodPost, shop+"/resume", "operator-token", nil, http.StatusAccepted)
	refused(http.MethodPost, shop+"/full-refresh", "operator-token", nil, "editor")
	refused(http.MethodPost, shop+"/run?full_refresh=true", "operator-token", nil, "editor", "a run with full_refresh=true")
	refused(http.MethodPost, shop+"/run", "operator-token", map[string]any{"parameters": map[string]string{"smallest": "100"}},
		"editor", "a run that changes the pipeline's definition")
	allowed(http.MethodPost, shop+"/run?dry_run=true", "operator-token", map[string]any{"parameters": map[string]string{"smallest": "100"}}, http.StatusOK)
	allowed(http.MethodPost, shop+"/run", "operator-token", map[string]any{"compute": "small"}, http.StatusAccepted)
	refused(http.MethodPut, shop+"/settings?dry_run=true", "operator-token", map[string]any{}, "editor")
	refused(http.MethodDelete, shop+"/settings", "operator-token", nil, "editor")
	refused(http.MethodPost, shop+"/settings/rollback?dry_run=true", "operator-token", map[string]any{"version": 1}, "editor")
	document := map[string]any{"document": map[string]any{"schema_version": editor.DocumentVersion, "pipeline": "shop"}}
	refused(http.MethodPost, base+"/api/editor/save", "operator-token", document, "editor", "POST /api/editor/save")
	refused(http.MethodPost, base+"/api/editor/deploy", "operator-token", document, "editor", "POST /api/editor/deploy")

	// An editor changes settings.
	allowed(http.MethodPut, shop+"/settings?dry_run=true", "editor-token", map[string]any{"parallelism": 2}, http.StatusOK)

	// A viewer reads a table's tags; creating and deleting one needs an
	// editor.
	tags := base + "/api/tables/shop/picked/tags"
	allowed(http.MethodGet, tags, "viewer-token", nil, http.StatusOK)
	refused(http.MethodPost, tags, "operator-token", map[string]any{"name": "kept"}, "editor")
	refused(http.MethodDelete, tags+"/kept", "operator-token", nil, "editor")

	// A viewer lists the identities; only an admin changes the one a
	// pipeline runs as, also on a dry run.
	allowed(http.MethodGet, base+"/api/identities", "viewer-token", nil, http.StatusOK)
	for _, token := range []string{"viewer-token", "operator-token", "editor-token"} {
		refused(http.MethodPut, shop+"/run-as?dry_run=true", token, map[string]any{"run_as": "default"}, "admin",
			"PUT /api/pipelines/shop/run-as needs the admin role on pipeline shop")
	}
	allowed(http.MethodPut, shop+"/run-as?dry_run=true", "admin-token", map[string]any{"run_as": "default"}, http.StatusOK)
	refused(http.MethodPut, shop+"/run-as?dry_run=true", "scoped-token", map[string]any{"run_as": "default"}, "admin")

	// A role on other pipelines is a viewer here.
	allowed(http.MethodGet, shop+"/settings", "scoped-token", nil, http.StatusOK)
	refused(http.MethodPost, shop+"/pause", "scoped-token", nil, "operator", "on pipeline shop", "applies only to reports")
	refused(http.MethodPost, base+"/api/editor/save", "scoped-token", document, "editor", "saving a pipeline needs the editor role on pipeline shop")
	refused(http.MethodPost, base+"/api/editor/deploy", "scoped-token", document, "editor", "deploying a pipeline needs the editor role on pipeline shop")

	// No token is still 401, and an unknown action still 404.
	allowed(http.MethodPost, shop+"/pause", "", nil, http.StatusUnauthorized)
	allowed(http.MethodPost, shop+"/explode", "viewer-token", nil, http.StatusNotFound)
}

// A server without tokens gives the anonymous caller every role on
// loopback, as before roles.
func TestAnonymousCaller(t *testing.T) {
	_, base, _ := serveProject(t, shopProject(t))
	var info observe.ServerInfo
	sendWith(t, http.MethodGet, base+"/api/info", nil, nil, &info)
	if info.Caller.Name != "anonymous" || info.Caller.Role != "admin" {
		t.Fatalf("caller = %+v", info.Caller)
	}
}

// stream.yaml's long form of a token reaches the server with its role and
// its pipelines.
func TestRolesFromConfig(t *testing.T) {
	dir := settingsProject(t, map[string]string{
		"stream.yaml":    settingsYAML + "server:\n  tokens:\n    otto: {token: operator-token, role: operator, pipelines: [shop]}\n    ada: admin-token\n",
		"shop/shop.sql":  settingsSQL,
		"landing/1.json": "{\"id\":1}\n"})
	_, base, _ := serveProject(t, dir)
	var info observe.ServerInfo
	sendWith(t, http.MethodGet, base+"/api/info", bearer("operator-token"), nil, &info)
	if info.Caller.Name != "otto" || info.Caller.Role != "operator" || !slices.Equal(info.Caller.Pipelines, []string{"shop"}) {
		t.Fatalf("caller = %+v", info.Caller)
	}
	sendWith(t, http.MethodGet, base+"/api/info", bearer("admin-token"), nil, &info)
	if info.Caller.Role != "admin" {
		t.Fatalf("a token in the short form: %+v", info.Caller)
	}
	if status, _ := sendWith(t, http.MethodPost, base+"/api/pipelines/shop/full-refresh", bearer("operator-token"), nil, nil); status != http.StatusForbidden {
		t.Fatalf("a full refresh by an operator: %d", status)
	}
}
