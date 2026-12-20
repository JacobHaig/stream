package server

import (
	"fmt"
	"net/http"
	"slices"
	"strconv"

	"github.com/uhstray-io/stream/config"
)

// The settings history API: GET .../settings/history,
// GET .../settings/history/{version}, GET .../settings/diff and
// POST .../settings/rollback. See API.md.

// historyList is GET .../settings/history.
type historyList struct {
	Pipeline string `json:"pipeline"`
	// Current is the version in effect, 0 when the history has none.
	// Keep is how many versions the history keeps.
	Current  int64           `json:"current"`
	Keep     int             `json:"keep"`
	Versions []settingsEntry `json:"versions"`
}

// settingsDiff is GET .../settings/diff: what changed from one version to
// another, field by field, in the saved layer and in the settings in
// effect.
type settingsDiff struct {
	Pipeline    string        `json:"pipeline"`
	FromVersion int64         `json:"from"`
	ToVersion   int64         `json:"to"`
	Saved       []fieldChange `json:"saved"`
	Effective   []fieldChange `json:"effective"`
}

// rollbackBody is the body of POST .../settings/rollback.
type rollbackBody struct {
	Version *int64 `json:"version"`
	Reason  string `json:"reason,omitempty"`
}

// historyOf checks the pipeline and returns its history, newest first; it
// writes the error and returns false when it cannot.
func (srv *Server) historyOf(writer http.ResponseWriter, request *http.Request) (*settingsHistory, bool) {
	name := request.PathValue("p")
	if _, found := srv.pipelineOr404(writer, name); !found {
		return nil, false
	}
	history, err := srv.settings.loadHistory(request.Context(), name)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return nil, false
	}
	return history, true
}

func (srv *Server) handleSettingsHistory(writer http.ResponseWriter, request *http.Request) {
	history, found := srv.historyOf(writer, request)
	if !found {
		return
	}
	out := historyList{Pipeline: history.Pipeline, Keep: srv.settings.keep, Versions: slices.Clone(history.Entries)}
	if out.Versions == nil {
		out.Versions = []settingsEntry{}
	}
	slices.Reverse(out.Versions)
	head, _ := history.head()
	out.Current = head.Version
	writeJSON(writer, http.StatusOK, out)
}

func (srv *Server) handleSettingsVersion(writer http.ResponseWriter, request *http.Request) {
	history, found := srv.historyOf(writer, request)
	if !found {
		return
	}
	version, err := strconv.ParseInt(request.PathValue("version"), 10, 64)
	if err != nil || version < 1 {
		writeError(writer, http.StatusBadRequest, "a settings version is a number from 1")
		return
	}
	entry, found := findEntry(history, version)
	if !found {
		writeError(writer, http.StatusNotFound, srv.missingVersion(history, version))
		return
	}
	writeJSON(writer, http.StatusOK, entry)
}

// findEntry returns one version of a history.
func findEntry(history *settingsHistory, version int64) (settingsEntry, bool) {
	for _, entry := range history.Entries {
		if entry.Version == version {
			return entry, true
		}
	}
	return settingsEntry{}, false
}

// missingVersion says why a version is not in the history.
func (srv *Server) missingVersion(history *settingsHistory, version int64) string {
	head, found := history.head()
	switch {
	case !found:
		return fmt.Sprintf("pipeline %s has no settings history yet", history.Pipeline)
	case version > head.Version:
		return fmt.Sprintf("pipeline %s has no settings version %d: the newest is %d", history.Pipeline, version, head.Version)
	}
	return fmt.Sprintf("pipeline %s has no settings version %d any more: the history keeps the last %d versions, from version %d",
		history.Pipeline, version, srv.settings.keep, history.Entries[0].Version)
}

// handleSettingsDiff compares two versions: from (default: the version
// before to) and to (default: the current one). Version 0 is no saved
// settings: stream.yaml alone, as it is now.
func (srv *Server) handleSettingsDiff(writer http.ResponseWriter, request *http.Request) {
	history, found := srv.historyOf(writer, request)
	if !found {
		return
	}
	query := request.URL.Query()
	head, _ := history.head()
	newer, err := versionParam(query.Get("to"), head.Version)
	if err != nil {
		writeError(writer, http.StatusBadRequest, "to: "+err.Error())
		return
	}
	toSaved, toEffective, found := srv.versionSettings(writer, history, newer)
	if !found {
		return
	}
	previous := int64(0)
	if entry, known := findEntry(history, newer); known {
		previous = entry.Previous
	}
	older, err := versionParam(query.Get("from"), previous)
	if err != nil {
		writeError(writer, http.StatusBadRequest, "from: "+err.Error())
		return
	}
	fromSaved, fromEffective, found := srv.versionSettings(writer, history, older)
	if !found {
		return
	}
	out := settingsDiff{Pipeline: history.Pipeline, FromVersion: older, ToVersion: newer}
	if out.Saved, err = diffFields(fromSaved, toSaved); err == nil {
		out.Effective, err = diffFields(fromEffective, toEffective)
	}
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, out)
}

// versionParam reads a version number from a query value, with a default
// when it is empty.
func versionParam(text string, otherwise int64) (int64, error) {
	if text == "" {
		return otherwise, nil
	}
	version, err := strconv.ParseInt(text, 10, 64)
	if err != nil || version < 0 {
		return 0, fmt.Errorf("a settings version is a number from 0 (0: no saved settings), not %q", text)
	}
	return version, nil
}

// versionSettings returns the saved layer and the effective settings of a
// version; version 0 is the empty layer over stream.yaml as it is now. It
// writes the error and returns false when the version is not there.
func (srv *Server) versionSettings(writer http.ResponseWriter, history *settingsHistory, version int64) (config.Overrides, settingsView, bool) {
	if version == 0 {
		record, err := srv.recordOf(history.Pipeline)
		if err != nil {
			writeError(writer, http.StatusInternalServerError, err.Error())
			return config.Overrides{}, settingsView{}, false
		}
		return config.Overrides{}, record.Settings, true
	}
	entry, found := findEntry(history, version)
	if !found {
		writeError(writer, http.StatusNotFound, srv.missingVersion(history, version))
		return config.Overrides{}, settingsView{}, false
	}
	return entry.Saved, entry.Effective, true
}

// handleSettingsRollback saves the settings of an earlier version again,
// through the same path as PUT: the same checks, the dry run, the
// decisions per table, full_refresh and If-Match. The change is a new
// version, which says which one it restores. Version 0 is the same as a
// reset.
func (srv *Server) handleSettingsRollback(writer http.ResponseWriter, request *http.Request) {
	var body rollbackBody
	if !readBody(writer, request, &body) {
		return
	}
	if body.Version == nil || *body.Version < 0 {
		writeError(writer, http.StatusBadRequest, `the body needs the version to roll back to, such as {"version": 3}`)
		return
	}
	reason, valid := srv.reasonOf(writer, body.Reason)
	if !valid {
		return
	}
	version := *body.Version
	if reason == "" {
		reason = fmt.Sprintf("roll back to version %d", version)
	}
	if srv.refuseSkipped(writer, request.PathValue("p")) {
		return
	}
	history, found := srv.historyOf(writer, request)
	if !found {
		return
	}
	overrides, _, found := srv.versionSettings(writer, history, version)
	if !found {
		return
	}
	srv.changeSettings(writer, request, overrides, changeMeta{action: actionRollback, reason: reason, restores: version})
}
