package server

import (
	"fmt"
	"net/http"

	"github.com/uhstray-io/stream/config"
)

// Drift and promotion (roadmap rule 4): stream.yaml stays the source of
// truth, so the API says where a pipeline's saved settings differ from the
// file for the server's target, and gives the stream.yaml keys that
// promote them: GET /api/settings/drift and GET
// /api/pipelines/{p}/settings/patch. A target with saved_settings: refuse
// takes no saved settings at all. See API.md.

// driftReport is the drift of every pipeline, as GET /api/settings/drift
// returns it.
type driftReport struct {
	Target        string `json:"target,omitempty"`
	SavedSettings string `json:"saved_settings"`
	// Pipelines are the pipelines with a saved layer, in name order.
	Pipelines []pipelineDrift `json:"pipelines"`
	// Drifted counts the pipelines whose saved layer changes a setting
	// of the file, or cannot apply.
	Drifted int `json:"drifted"`
}

// pipelineDrift is one pipeline's saved layer against stream.yaml.
type pipelineDrift struct {
	Pipeline string `json:"pipeline"`
	// Drift says that the saved layer changes a setting of the file.
	Drift bool `json:"drift"`
	// Applied is false for a layer the target refuses: it is saved
	// under the checkpoints, but the pipeline runs with the file.
	Applied bool                `json:"applied"`
	Changed []config.Difference `json:"changed"`
	// Same are the saved settings that hold the file's value.
	Same []string `json:"same"`
	// Error says why the layer cannot apply to the file as it is now.
	Error string `json:"error,omitempty"`
}

// patchView is a pipeline's promotion patch, as GET
// /api/pipelines/{p}/settings/patch returns it.
type patchView struct {
	*config.Patch
	Applied bool `json:"applied"`
}

// refusesSaved reports whether the target refuses saved settings.
func (srv *Server) refusesSaved() bool {
	return srv.cfg.savedSettings == config.SavedSettingsRefuse
}

// savedPolicy is the target's saved_settings, "allow" by default.
func (srv *Server) savedPolicy() string {
	if srv.refusesSaved() {
		return config.SavedSettingsRefuse
	}
	return config.SavedSettingsAllow
}

// refusedMessage says why a save is refused, and what to do instead.
func (srv *Server) refusedMessage() string {
	what := "this project refuses saved settings"
	if srv.cfg.target != "" {
		what = "target " + srv.cfg.target + " refuses saved settings"
	}
	return what + " (saved_settings: refuse): only stream.yaml counts. Change stream.yaml and restart the server; " +
		"to try values once, run the pipeline with its own settings"
}

// layerLocked returns the saved layer of a pipeline and whether it
// applies (with settingsMu held): a layer the target refuses does not.
func (srv *Server) layerLocked(name string) (config.Overrides, bool) {
	if ignored, found := srv.ignored[name]; found {
		return ignored, false
	}
	return srv.settings.get(name), true
}

// driftLocked compares a SQL pipeline's saved layer with stream.yaml
// (with settingsMu held). A pipeline built in Go, or one with no saved
// layer, has none.
func (srv *Server) driftLocked(name string) pipelineDrift {
	layer, applied := srv.layerLocked(name)
	out := pipelineDrift{Pipeline: name, Applied: applied, Changed: []config.Difference{}, Same: []string{}}
	source, declared := srv.declared(name)
	if declared == nil || layer.IsZero() {
		return out
	}
	changed, same, err := source.Drift(declared, layer)
	if err != nil {
		out.Error, out.Drift = err.Error(), true
		return out
	}
	if changed != nil {
		out.Changed = changed
	}
	if same != nil {
		out.Same = same
	}
	out.Drift = len(changed) > 0
	return out
}

func (srv *Server) handleDrift(writer http.ResponseWriter, _ *http.Request) {
	srv.settingsMu.Lock()
	report := driftReport{Target: srv.cfg.target, SavedSettings: srv.savedPolicy(), Pipelines: []pipelineDrift{}}
	for _, name := range srv.svc.Names() {
		drift := srv.driftLocked(name)
		if len(drift.Changed)+len(drift.Same) == 0 && drift.Error == "" {
			continue
		}
		report.Pipelines = append(report.Pipelines, drift)
		if drift.Drift {
			report.Drifted++
		}
	}
	srv.settingsMu.Unlock()
	writeJSON(writer, http.StatusOK, report)
}

func (srv *Server) handleSettingsPatch(writer http.ResponseWriter, request *http.Request) {
	name := request.PathValue("p")
	if _, found := srv.pipelineOr404(writer, name); !found {
		return
	}
	source, declared := srv.declared(name)
	if declared == nil {
		writeError(writer, http.StatusConflict, "pipeline "+name+" is built in Go, so it has no entry in stream.yaml to promote its settings to; set them in its code")
		return
	}
	srv.settingsMu.Lock()
	layer, applied := srv.layerLocked(name)
	srv.settingsMu.Unlock()
	patch, err := source.Patch(declared, layer)
	if err != nil {
		writeError(writer, http.StatusConflict, fmt.Sprintf("the saved settings of %s cannot apply to stream.yaml as it is now: %v", name, err))
		return
	}
	writeJSON(writer, http.StatusOK, patchView{Patch: patch, Applied: applied})
}

// resetIgnored deletes a saved layer that the target refuses, so that
// nothing is left to promote or to apply after saved_settings changes
// back to allow. The pipeline already runs with stream.yaml.
func (srv *Server) resetIgnored(writer http.ResponseWriter, request *http.Request, name string, meta changeMeta) {
	srv.settingsMu.Lock()
	defer srv.settingsMu.Unlock()
	if _, found := srv.ignored[name]; !found {
		writeJSON(writer, http.StatusOK, changeResult{Pipeline: name, Changes: []tableChangeView{},
			Message: "pipeline " + name + " has no saved settings: stream.yaml applies"})
		return
	}
	if queryFlag(request, "dry_run") {
		writeJSON(writer, http.StatusOK, changeResult{Pipeline: name, DryRun: true, Changes: []tableChangeView{},
			Message: "the saved settings file would be deleted; the pipeline already runs with stream.yaml"})
		return
	}
	record, err := srv.recordOf(name)
	if err == nil {
		err = srv.removeSkipped(request.Context(), name, record, meta)
	}
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	delete(srv.ignored, name)
	writeJSON(writer, http.StatusOK, changeResult{Pipeline: name, Changes: []tableChangeView{},
		Message: "the saved settings file is deleted; the pipeline already runs with stream.yaml"})
}
