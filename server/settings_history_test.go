package server_test

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/server"
)

type historyEntryReply struct {
	Version      int64
	Previous     int64
	Actor        string
	Action       string
	Reason       string
	Restores     int64
	ETag         string `json:"etag"`
	SettingsHash string `json:"settings_hash"`
	Saved        config.Overrides
	Effective    struct{ Parameters map[string]string }
	Error        string
}

type historyReply struct {
	Current  int64
	Keep     int
	Versions []historyEntryReply
	Error    string
}

type diffReply struct {
	FromVersion      int64 `json:"from"`
	ToVersion        int64 `json:"to"`
	Saved, Effective []struct {
		Field  string
		Before any `json:"from"`
		After  any `json:"to"`
	}
	Error string
}

// bearer is the header of a request made with a token.
func bearer(token string) map[string]string {
	if token == "" {
		return nil
	}
	return map[string]string{"Authorization": "Bearer " + token}
}

func readHistory(t *testing.T, base string, header map[string]string) historyReply {
	t.Helper()
	var reply historyReply
	if status, _ := sendWith(t, http.MethodGet, base+"/api/pipelines/shop/settings/history", header, nil, &reply); status != http.StatusOK {
		t.Fatalf("get the history: %d %+v", status, reply)
	}
	return reply
}

// saveAs saves settings with a token and a reason, again while the
// pipeline is busy, and returns the answer.
func saveAs(t *testing.T, base, token, reason string, body any) changeReply {
	t.Helper()
	var reply changeReply
	url := base + "/api/pipelines/shop/settings"
	if reason != "" {
		url += "?reason=" + strings.ReplaceAll(reason, " ", "+")
	}
	waitFor(t, "the settings to be saved", func() bool {
		reply = changeReply{}
		status, _ := sendWith(t, http.MethodPut, url, bearer(token), body, &reply)
		if status == http.StatusConflict && strings.Contains(reply.Error, "busy") {
			return false
		}
		if status != http.StatusOK {
			t.Fatalf("save %v: %d %+v", body, status, reply)
		}
		return true
	})
	return reply
}

type historyChangeReply struct {
	changeReply
	HistoryVersion int64 `json:"history_version"`
	Restores       int64
	DryRun         bool `json:"dry_run"`
}

// Each saved version is kept, with who saved it, when and why; two
// versions can be compared field by field, and an old one rolled back to
// through the same checks as a PUT.
func TestSettingsHistory(t *testing.T) {
	dir := shopProject(t)
	tokens := []server.Option{server.Token("default-token"), server.NamedToken("alice", "alice-token"), server.NamedToken("bob", "bob-token")}
	srv, base, stop := serveProject(t, dir, tokens...)
	settingsURL := base + "/api/pipelines/shop/settings"

	if status, _ := sendWith(t, http.MethodGet, settingsURL+"/history", nil, nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("the history without a token: %d", status)
	}
	if empty := readHistory(t, base, bearer("alice-token")); empty.Current != 0 || len(empty.Versions) != 0 || empty.Keep != config.DefaultSettingsVersions {
		t.Fatalf("an empty history: %+v", empty)
	}

	first := saveAs(t, base, "alice-token", "nightly batch", map[string]any{"trigger": map[string]string{"kind": "every", "every": "1h"}})
	second := saveAs(t, base, "bob-token", "", map[string]any{"trigger": map[string]string{"kind": "every", "every": "1h"},
		"parameters": map[string]string{"smallest": "100"}})
	waitDone(t, srv, "shop", second.UpdateID)
	if update, _ := srv.Recorder().Update("shop", mustInt(t, second.UpdateID)); update.Actor != "bob" {
		t.Fatalf("the update of bob's change records %q", update.Actor)
	}

	history := readHistory(t, base, bearer("alice-token"))
	if history.Current != 2 || len(history.Versions) != 2 {
		t.Fatalf("history: %+v", history)
	}
	newest, oldest := history.Versions[0], history.Versions[1]
	if newest.Version != 2 || newest.Previous != 1 || newest.Actor != "bob" || newest.Action != "set" || newest.ETag != second.Version ||
		newest.SettingsHash != second.SettingsHash || newest.Saved.Parameters["smallest"] != "100" || newest.Effective.Parameters["smallest"] != "100" {
		t.Fatalf("version 2: %+v", newest)
	}
	if oldest.Version != 1 || oldest.Previous != 0 || oldest.Actor != "alice" || oldest.Reason != "nightly batch" || oldest.ETag != first.Version {
		t.Fatalf("version 1: %+v", oldest)
	}
	var settings struct {
		HistoryVersion int64 `json:"history_version"`
		Version        string
	}
	sendWith(t, http.MethodGet, settingsURL, bearer("bob-token"), nil, &settings)
	if settings.HistoryVersion != 2 || settings.Version != second.Version {
		t.Fatalf("settings: %+v", settings)
	}

	var one historyEntryReply
	if status, _ := sendWith(t, http.MethodGet, settingsURL+"/history/1", bearer("bob-token"), nil, &one); status != http.StatusOK || one.Actor != "alice" {
		t.Fatalf("version 1: %d %+v", status, one)
	}
	if status, _ := sendWith(t, http.MethodGet, settingsURL+"/history/9", bearer("bob-token"), nil, &one); status != http.StatusNotFound ||
		!strings.Contains(one.Error, "the newest is 2") {
		t.Fatalf("version 9: %d %+v", status, one)
	}
	if status, _ := sendWith(t, http.MethodGet, settingsURL+"/history/first", bearer("bob-token"), nil, nil); status != http.StatusBadRequest {
		t.Fatalf("version first: %d", status)
	}

	// The diff of the newest version is with the one before it.
	var diff diffReply
	if status, _ := sendWith(t, http.MethodGet, settingsURL+"/diff", bearer("bob-token"), nil, &diff); status != http.StatusOK || diff.FromVersion != 1 || diff.ToVersion != 2 ||
		len(diff.Saved) != 1 || diff.Saved[0].Field != "parameters.smallest" || diff.Saved[0].Before != nil || diff.Saved[0].After != "100" ||
		len(diff.Effective) != 1 || diff.Effective[0].Field != "parameters.smallest" || diff.Effective[0].Before != "0" {
		t.Fatalf("diff: %d %+v", status, diff)
	}
	diff = diffReply{}
	if status, _ := sendWith(t, http.MethodGet, settingsURL+"/diff?from=0&to=1", bearer("bob-token"), nil, &diff); status != http.StatusOK ||
		len(diff.Saved) != 2 || diff.Saved[0].Field != "trigger.every" || diff.Saved[1].Field != "trigger.kind" ||
		len(diff.Effective) != 2 || diff.Effective[0].Field != "trigger.every" || diff.Effective[1].Before != "manual" {
		t.Fatalf("diff from stream.yaml: %d %+v", status, diff)
	}
	if status, _ := sendWith(t, http.MethodGet, settingsURL+"/diff?from=7", bearer("bob-token"), nil, nil); status != http.StatusNotFound {
		t.Fatalf("diff from a missing version: %d", status)
	}
	if status, _ := sendWith(t, http.MethodGet, settingsURL+"/diff?to=-1", bearer("bob-token"), nil, nil); status != http.StatusBadRequest {
		t.Fatalf("diff to -1: %d", status)
	}

	// A rollback has a dry run, checks If-Match, and is a new version.
	rollbackURL := settingsURL + "/rollback"
	var dry historyChangeReply
	if status, _ := sendWith(t, http.MethodPost, rollbackURL+"?dry_run=true", bearer("alice-token"), map[string]any{"version": 1}, &dry); status != http.StatusOK ||
		!dry.DryRun || !dry.DefinitionChanged || len(dry.Changes) != 1 || dry.Changes[0].Decision != "recompute" || dry.Restores != 1 {
		t.Fatalf("a dry run of a rollback: %d %+v", status, dry)
	}
	if after := readHistory(t, base, bearer("alice-token")); after.Current != 2 {
		t.Fatalf("a dry run changed the history: %+v", after)
	}
	if status, _ := sendWith(t, http.MethodPost, rollbackURL, bearer("alice-token"), map[string]any{}, nil); status != http.StatusBadRequest {
		t.Fatalf("a rollback with no version: %d", status)
	}
	if status, _ := sendWith(t, http.MethodPost, rollbackURL, map[string]string{"Authorization": "Bearer alice-token", "If-Match": strconv.Quote(first.Version)},
		map[string]any{"version": 1}, nil); status != http.StatusPreconditionFailed {
		t.Fatalf("a stale rollback: %d", status)
	}
	var rolled historyChangeReply
	waitFor(t, "the rollback", func() bool {
		rolled = historyChangeReply{}
		status, _ := sendWith(t, http.MethodPost, rollbackURL, map[string]string{"Authorization": "Bearer alice-token", "If-Match": strconv.Quote(second.Version)},
			map[string]any{"version": 1}, &rolled)
		if status == http.StatusConflict && strings.Contains(rolled.Error, "busy") {
			return false
		}
		if status != http.StatusOK {
			t.Fatalf("rollback: %d %+v", status, rolled)
		}
		return true
	})
	if rolled.HistoryVersion != 3 || rolled.Restores != 1 || rolled.Version != first.Version {
		t.Fatalf("rollback: %+v", rolled)
	}
	waitDone(t, srv, "shop", rolled.UpdateID)
	history = readHistory(t, base, bearer("alice-token"))
	if rollback := history.Versions[0]; rollback.Version != 3 || rollback.Previous != 2 || rollback.Action != "rollback" || rollback.Restores != 1 ||
		rollback.Actor != "alice" || rollback.Reason != "roll back to version 1" || rollback.ETag != first.Version {
		t.Fatalf("the rollback in the history: %+v", rollback)
	}

	// A reset is a version too, and every change is an event with its actor.
	var reset historyChangeReply
	if status, _ := sendWith(t, http.MethodDelete, settingsURL+"?reason=back+to+the+file", bearer("default-token"), nil, &reset); status != http.StatusOK || reset.HistoryVersion != 4 {
		t.Fatalf("reset: %d %+v", status, reset)
	}
	var log observe.Log
	sendWith(t, http.MethodGet, base+"/api/log?pipeline=shop&type=settings_saved", bearer("bob-token"), nil, &log)
	var actors []string
	for _, event := range log.Events {
		actors = append(actors, event.Actor)
	}
	if !slices.Equal(actors, []string{"alice", "bob", "alice", "default"}) || !strings.Contains(log.Events[3].Message, "back to the file") ||
		!strings.Contains(log.Events[2].Message, "rolled back to version 1 as version 3") {
		t.Fatalf("settings_saved events: %+v", log.Events)
	}
	if status, _ := sendWith(t, http.MethodPut, settingsURL+"?reason="+strings.Repeat("x", 501), bearer("bob-token"), map[string]any{}, nil); status != http.StatusBadRequest {
		t.Fatalf("a reason that is too long: %d", status)
	}
	stop()

	// The history survives a restart.
	_, base, _ = serveProject(t, dir, tokens...)
	if history := readHistory(t, base, bearer("bob-token")); history.Current != 4 || len(history.Versions) != 4 || history.Versions[0].Action != "reset" {
		t.Fatalf("history after a restart: %+v", history)
	}
}

// The history keeps the last versions only.
func TestSettingsHistoryRetention(t *testing.T) {
	dir := shopProject(t)
	_, base, _ := serveProject(t, dir, server.SettingsHistory(2))
	for _, every := range []string{"1h", "2h", "3h"} {
		saveAs(t, base, "", "", map[string]any{"trigger": map[string]string{"kind": "every", "every": every}})
	}
	history := readHistory(t, base, nil)
	if history.Current != 3 || history.Keep != 2 || len(history.Versions) != 2 || history.Versions[1].Version != 2 || history.Versions[0].Actor != "anonymous" {
		t.Fatalf("history: %+v", history)
	}
	var gone historyEntryReply
	if status, _ := sendWith(t, http.MethodGet, base+"/api/pipelines/shop/settings/history/1", nil, nil, &gone); status != http.StatusNotFound ||
		!strings.Contains(gone.Error, "keeps the last 2 versions") {
		t.Fatalf("a version past the history: %d %+v", status, gone)
	}
}

// A history entry whose change never reached the saved file (the server
// stopped between the two writes) is taken out when the server starts;
// saved settings with no history get an entry that records them.
func TestSettingsHistoryReconcile(t *testing.T) {
	dir := shopProject(t)
	srv, base, stop := serveProject(t, dir)
	writes := 0
	server.SettingsFault(srv, func(step string) error {
		switch step {
		case "file":
			return errors.New("injected at file")
		case "history":
			// The entry is written, and taking it out again fails.
			if writes++; writes > 1 {
				return errors.New("injected at history")
			}
		}
		return nil
	})
	var failed changeReply
	if status, _ := sendWith(t, http.MethodPut, base+"/api/pipelines/shop/settings", nil, map[string]any{"trigger": map[string]string{"kind": "every", "every": "1h"}}, &failed); status != http.StatusInternalServerError ||
		!strings.Contains(failed.Error, "taken out") {
		t.Fatalf("a change whose file and undo fail: %d %+v", status, failed)
	}
	stop()
	historyFile := filepath.Join(dir, "_lake", "_checkpoints", config.SettingsDir, "history", "shop.json")
	if data, err := os.ReadFile(historyFile); err != nil || !strings.Contains(string(data), `"version":1`) {
		t.Fatalf("the history file should hold the change that never applied: %v %s", err, data)
	}
	_, base, stop = serveProject(t, dir)
	if history := readHistory(t, base, nil); len(history.Versions) != 0 {
		t.Fatalf("history after a restart: %+v", history)
	}
	stop()

	// Saved settings from before the history.
	if err := os.WriteFile(savedFile(dir), []byte(`{"version":1,"pipeline":"shop","updated_at":"2026-12-01T00:00:00Z","overrides":{"trigger":{"kind":"every","every":"5m"}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	_, base, _ = serveProject(t, dir)
	history := readHistory(t, base, nil)
	if len(history.Versions) != 1 || history.Versions[0].Action != "imported" || history.Versions[0].Version != 2 ||
		history.Versions[0].Saved.Trigger == nil || history.Versions[0].Saved.Trigger.Every != "5m" {
		t.Fatalf("history of settings saved before it: %+v", history)
	}
}

// Control actions record who asked for them.
func TestControlRecordsTheActor(t *testing.T) {
	dir := shopProject(t)
	_, base, _ := serveProject(t, dir, server.NamedToken("alice", "alice-token"))
	for _, action := range []string{"pause", "resume"} {
		if status, _ := sendWith(t, http.MethodPost, base+"/api/pipelines/shop/"+action, bearer("alice-token"), nil, nil); status != http.StatusAccepted {
			t.Fatalf("%s: %d", action, status)
		}
	}
	var log observe.Log
	sendWith(t, http.MethodGet, base+"/api/log?pipeline=shop", bearer("alice-token"), nil, &log)
	found := map[string]string{}
	for _, event := range log.Events {
		found[event.Type] = event.Actor
	}
	if found["paused"] != "alice" || found["resumed"] != "alice" {
		t.Fatalf("events: %+v", log.Events)
	}
	if status, _ := sendWith(t, http.MethodPost, base+"/api/pipelines/shop/pause", bearer("wrong"), nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("a wrong token: %d", status)
	}
}

// Two tokens with one value, or a name given twice, are refused.
func TestNamedTokensRefused(t *testing.T) {
	srv := server.New(server.Token("same"), server.NamedToken("alice", "same"), server.Checkpoints(t.TempDir()), server.NoSignals())
	if err := srv.RunService(t.Context()); err == nil || !strings.Contains(err.Error(), "same token") {
		t.Fatalf("RunService = %v", err)
	}
}
