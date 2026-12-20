package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"time"
)

// `stream settings history` and `stream settings diff --from --to`: the
// settings history of a running server (GET .../settings/history and
// .../settings/diff in server/API.md).

// historyVersion is one saved version, as the history lists it.
type historyVersion struct {
	Version      int64     `json:"version"`
	Previous     int64     `json:"previous"`
	Time         time.Time `json:"time"`
	Actor        string    `json:"actor"`
	Action       string    `json:"action"`
	Reason       string    `json:"reason"`
	Restores     int64     `json:"restores"`
	FullRefresh  bool      `json:"full_refresh"`
	SettingsHash string    `json:"settings_hash"`
}

type historyAnswer struct {
	Pipeline string           `json:"pipeline"`
	Current  int64            `json:"current"`
	Keep     int              `json:"keep"`
	Versions []historyVersion `json:"versions"`
}

// versionChange is one setting that differs between two versions.
type versionChange struct {
	Field  string `json:"field"`
	Before any    `json:"from"`
	After  any    `json:"to"`
}

type diffAnswer struct {
	Pipeline    string          `json:"pipeline"`
	FromVersion int64           `json:"from"`
	ToVersion   int64           `json:"to"`
	Saved       []versionChange `json:"saved"`
	Effective   []versionChange `json:"effective"`
}

// settingsHistory prints every saved version of a pipeline's settings.
func settingsHistory(ctx context.Context, env *Env, client *apiClient, pipeline string, options *settingsOptions) error {
	path := pipelinePath(pipeline, "settings", "history")
	raw, err := client.request(ctx, "GET", path, nil, nil)
	if err != nil {
		return err
	}
	if options.asJSON {
		return writeIndented(env, raw)
	}
	var history historyAnswer
	if err := decodeAnswer(path, raw, &history); err != nil {
		return err
	}
	out := env.Stdout
	if len(history.Versions) == 0 {
		fmt.Fprintf(out, "pipeline %s has no saved versions: nothing was saved since the server kept a history\n", history.Pipeline)
		return nil
	}
	fmt.Fprintf(out, "pipeline %s: %s, version %d in effect (the history keeps the last %d)\n\n", history.Pipeline,
		plural(int64(len(history.Versions)), "saved version", "saved versions"), history.Current, history.Keep)
	table := &grid{header: []string{"VERSION", "SAVED", "BY", "ACTION", "SETTINGS", "REASON"}, full: true}
	for _, version := range history.Versions {
		number := strconv.FormatInt(version.Version, 10)
		if version.Version == history.Current {
			number += " *"
		}
		action := version.Action
		if version.Restores > 0 || action == "rollback" {
			action += " to " + strconv.FormatInt(version.Restores, 10)
		}
		if version.FullRefresh {
			action += ", full refresh"
		}
		table.add(number, version.Time.Local().Format("2006-01-02 15:04:05"), orDash(version.Actor), action,
			orDash(shortSettingsHash(version.SettingsHash)), orDash(version.Reason))
	}
	table.write(out, env, "")
	fmt.Fprintln(out, "\n* in effect. Compare two with: stream settings diff "+pipeline+" --from N --to M")
	return nil
}

// diffVersions prints what changed between two versions of the history.
func diffVersions(ctx context.Context, env *Env, client *apiClient, pipeline string, options *settingsOptions) error {
	query := url.Values{}
	for name, value := range map[string]string{"from": options.fromVersion, "to": options.toVersion} {
		if value == "" {
			continue
		}
		if number, err := strconv.ParseInt(value, 10, 64); err != nil || number < 0 {
			return usageError("--%s %q: want a version number of the history, such as 3 (0: no saved settings)", name, value)
		}
		query.Set(name, value)
	}
	path := pipelinePath(pipeline, "settings", "diff")
	raw, err := client.request(ctx, "GET", path, query, nil)
	if err != nil {
		return err
	}
	var diff diffAnswer
	if err := decodeAnswer(path, raw, &diff); err != nil {
		return err
	}
	changed := len(diff.Effective) > 0 || len(diff.Saved) > 0
	if options.asJSON {
		if err := writeIndented(env, raw); err != nil {
			return err
		}
	} else {
		out := env.Stdout
		name := func(version int64) string {
			if version == 0 {
				return "stream.yaml"
			}
			return "version " + strconv.FormatInt(version, 10)
		}
		fmt.Fprintf(out, "pipeline %s: %s to %s\n", diff.Pipeline, name(diff.FromVersion), name(diff.ToVersion))
		if !changed {
			fmt.Fprintln(out, "\nno setting changes")
		}
		for _, part := range []struct {
			title   string
			changes []versionChange
		}{{"In effect", diff.Effective}, {"Saved", diff.Saved}} {
			if len(part.changes) == 0 {
				continue
			}
			fmt.Fprintf(out, "\n%s\n", part.title)
			table := &grid{header: []string{"SETTING", "FROM", "TO"}}
			for _, change := range part.changes {
				table.add(change.Field, valueText(change.Before), valueText(change.After))
			}
			table.write(out, env, "  ")
		}
	}
	if options.exitCode && changed {
		return failed
	}
	return nil
}

// valueText writes a value of a diff; "-" when it is not set.
func valueText(value any) string {
	switch typed := value.(type) {
	case nil:
		return "-"
	case string:
		return typed
	}
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprint(value)
	}
	return string(data)
}

// shortSettingsHash is the start of a settings hash, as people read it.
func shortSettingsHash(hash string) string {
	if len(hash) > 12 {
		return hash[:12]
	}
	return hash
}

// writeIndented prints an API answer as indented JSON.
func writeIndented(env *Env, raw []byte) error {
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return err
	}
	return writeJSON(env.Stdout, value)
}
