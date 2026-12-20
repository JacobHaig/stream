package server

import (
	"net/http"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/config"
)

// The identities API (ADR-0039): GET /api/identities lists the service
// identities that pipelines run as, and PUT /api/pipelines/{p}/run-as,
// which needs the admin role, changes the one a pipeline runs as.

// identityView is one identity as the API shows it. It names secrets,
// never their values.
type identityView struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	// Open is set on the built-in default identity of a config that does
	// not declare one: it may read every secret and every location.
	Open bool `json:"open"`
	// Secrets and Storage are what the identity allows, as stream.yaml
	// writes them.
	Secrets []string `json:"secrets"`
	Storage []string `json:"storage"`
	// Pipelines are the pipelines that run as the identity now.
	Pipelines []string `json:"pipelines"`
}

func (srv *Server) handleIdentities(writer http.ResponseWriter, request *http.Request) {
	runAs := map[string][]string{}
	for _, name := range srv.svc.Names() {
		identity := config.DefaultIdentity
		if snapshot, found := srv.svc.Snapshot(name); found && snapshot.RunAs != "" {
			identity = snapshot.RunAs
		}
		runAs[identity] = append(runAs[identity], name)
	}
	views := []identityView{}
	for _, identity := range srv.pools().AllIdentities() {
		pipelines := runAs[identity.Name]
		slices.Sort(pipelines)
		views = append(views, identityView{Name: identity.Name, Description: identity.Description, Open: identity.Open,
			Secrets: nonNilStrings(identity.Secrets), Storage: nonNilStrings(identity.Storage), Pipelines: nonNilStrings(pipelines)})
	}
	writeJSON(writer, http.StatusOK, map[string]any{"identities": views})
}

// handleRunAsPut sets the identity a pipeline runs as in its saved
// settings, and keeps its other saved settings. A null or empty run_as
// takes the saved one away, so stream.yaml's applies again.
func (srv *Server) handleRunAsPut(writer http.ResponseWriter, request *http.Request) {
	var body struct {
		RunAs *string `json:"run_as"`
	}
	if !readBody(writer, request, &body) {
		return
	}
	reason, valid := srv.reasonOf(writer, request.URL.Query().Get("reason"))
	if !valid {
		return
	}
	var runAs *string
	if body.RunAs != nil && strings.TrimSpace(*body.RunAs) != "" {
		runAs = new(strings.TrimSpace(*body.RunAs))
	}
	srv.changeSettings(writer, request, config.Overrides{}, changeMeta{action: actionSet, reason: reason,
		merge: func(current config.Overrides) config.Overrides {
			current.RunAs = runAs
			return current
		}})
}

// nonNilStrings is list, or an empty list for nil, so JSON shows [].
func nonNilStrings(list []string) []string {
	if list == nil {
		return []string{}
	}
	return list
}
