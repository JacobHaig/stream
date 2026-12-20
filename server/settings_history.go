package server

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/storage"
)

// The settings history: every saved version of a pipeline's settings, with
// who saved it, when, why, the version it replaced and the content hash of
// the settings it put in effect. It is one file per pipeline,
// <checkpoints>/_settings/history/<pipeline>.json, which the server
// rewrites on each change and trims to the last versions it keeps.
//
// A change writes its history entry before the saved settings file, so
// that a change in effect is always in the history. If the file cannot be
// written, the entry is taken out again. If the server stops between the
// two writes, the newest entry describes a change that never applied: the
// server takes it out when it starts (reconcile).

// historyFormat is the version of the history file's format.
const historyFormat = 1

// The actions a history entry records.
const (
	actionSet      = "set"      // PUT .../settings
	actionReset    = "reset"    // DELETE .../settings
	actionRollback = "rollback" // POST .../settings/rollback
	// actionImported is the first entry of a pipeline whose settings
	// were saved before the history was kept, or changed outside the
	// server: it records what the saved file holds.
	actionImported = "imported"
)

// maxReason is the longest reason a change may give, in bytes.
const maxReason = 500

// settingsEntry is one saved version of a pipeline's settings.
type settingsEntry struct {
	// Version counts up from 1 for each pipeline. Previous is the version
	// that was in effect before; 0 means none (stream.yaml alone).
	Version  int64     `json:"version"`
	Previous int64     `json:"previous"`
	Time     time.Time `json:"time"`
	// Actor is who saved it: the name of the API token, or "anonymous"
	// on a server without tokens. Empty for an imported entry.
	Actor  string `json:"actor,omitempty"`
	Action string `json:"action"`
	Reason string `json:"reason,omitempty"`
	// Restores is, for a rollback, the version whose settings it brought
	// back.
	Restores    int64 `json:"restores,omitzero"`
	FullRefresh bool  `json:"full_refresh,omitzero"`
	// ETag is the version of the saved layer, as GET .../settings gives
	// it (version, and the ETag header), and SettingsHash the content
	// hash of the effective settings the change put in effect (see the
	// settings records).
	ETag         string `json:"etag"`
	SettingsHash string `json:"settings_hash"`
	// Saved is the saved layer, and Effective the settings in effect, as
	// they were when the version was saved.
	Saved     config.Overrides `json:"saved"`
	Effective settingsView     `json:"effective"`
}

// settingsHistory is the history file of one pipeline.
type settingsHistory struct {
	Format   int    `json:"format"`
	Pipeline string `json:"pipeline"`
	// Last is the highest version number given so far, so that a number
	// is never given twice, even one taken out again.
	Last    int64           `json:"last"`
	Entries []settingsEntry `json:"entries"`
}

// next is the number of the next version.
func (history *settingsHistory) next() int64 {
	head, _ := history.head()
	return max(head.Version, history.Last) + 1
}

// head returns the newest entry, if there is one.
func (history *settingsHistory) head() (settingsEntry, bool) {
	if history == nil || len(history.Entries) == 0 {
		return settingsEntry{}, false
	}
	return history.Entries[len(history.Entries)-1], true
}

func historyKey(pipeline string) string {
	return config.SettingsDir + "/history/" + pipeline + ".json"
}

// loadHistory returns the history of a pipeline: from memory once read,
// else from the checkpoints (empty when there is none yet).
func (store *settingsStore) loadHistory(ctx context.Context, pipeline string) (*settingsHistory, error) {
	store.lock.Lock()
	cached, ok := store.histories[pipeline]
	store.lock.Unlock()
	if ok {
		return cached, nil
	}
	history := &settingsHistory{Format: historyFormat, Pipeline: pipeline}
	if store.checkpoints != "" {
		bucket, err := storage.OpenReadOnly(ctx, store.checkpoints)
		if err != nil {
			return nil, fmt.Errorf("settings history of pipeline %s: %w", pipeline, err)
		}
		reader, err := bucket.Open(ctx, historyKey(pipeline))
		switch {
		case errors.Is(err, storage.ErrNotExist):
		case err != nil:
			return nil, fmt.Errorf("settings history of pipeline %s: %w", pipeline, err)
		default:
			data, err := io.ReadAll(io.LimitReader(reader, 64<<20))
			reader.Close()
			if err != nil {
				return nil, fmt.Errorf("settings history of pipeline %s: %w", pipeline, err)
			}
			if err := jsonv2.Unmarshal(data, history); err != nil {
				return nil, fmt.Errorf("settings history of pipeline %s (%s): %w; delete the file to start a new history", pipeline, historyKey(pipeline), err)
			}
			if history.Format != historyFormat {
				return nil, fmt.Errorf("settings history of pipeline %s (%s) has format %d, and this binary reads format %d; delete the file to start a new history",
					pipeline, historyKey(pipeline), history.Format, historyFormat)
			}
		}
	}
	store.lock.Lock()
	defer store.lock.Unlock()
	// A change written while this read ran has the newer history.
	if newer, ok := store.histories[pipeline]; ok {
		return newer, nil
	}
	store.histories[pipeline] = history
	return history, nil
}

// cachedHead returns the newest version of a pipeline's history, if it was
// read already; it does no I/O.
func (store *settingsStore) cachedHead(pipeline string) int64 {
	if store == nil {
		return 0
	}
	store.lock.Lock()
	defer store.lock.Unlock()
	head, _ := store.histories[pipeline].head()
	return head.Version
}

// writeHistory replaces a pipeline's history file with entries, the newest
// last, trimmed to the versions the store keeps.
func (store *settingsStore) writeHistory(ctx context.Context, pipeline string, last int64, entries []settingsEntry) error {
	if keep := store.keep; keep > 0 && len(entries) > keep {
		entries = entries[len(entries)-keep:]
	}
	history := &settingsHistory{Format: historyFormat, Pipeline: pipeline, Last: last, Entries: entries}
	if store.checkpoints != "" {
		if err := store.check("history"); err != nil {
			return fmt.Errorf("record the settings history of pipeline %s: %w", pipeline, err)
		}
		data, err := jsonv2.Marshal(history, jsonv2.Deterministic(true))
		if err != nil {
			return err
		}
		bucket, err := storage.Open(ctx, store.checkpoints)
		if err != nil {
			return fmt.Errorf("record the settings history of pipeline %s: %w", pipeline, err)
		}
		if err := bucket.Put(ctx, historyKey(pipeline), bytes.NewReader(data)); err != nil {
			return fmt.Errorf("record the settings history of pipeline %s: %w", pipeline, err)
		}
	}
	store.lock.Lock()
	store.histories[pipeline] = history
	store.lock.Unlock()
	return nil
}

// appendEntry adds a version to a pipeline's history and returns it with
// its number, the version before it and the time set.
func (store *settingsStore) appendEntry(ctx context.Context, pipeline string, entry settingsEntry) (settingsEntry, error) {
	history, err := store.loadHistory(ctx, pipeline)
	if err != nil {
		return entry, err
	}
	head, _ := history.head()
	entry.Version, entry.Previous = history.next(), head.Version
	if entry.Time.IsZero() {
		entry.Time = time.Now().UTC()
	}
	entries := append(slices.Clone(history.Entries), entry)
	return entry, store.writeHistory(ctx, pipeline, entry.Version, entries)
}

// dropEntry takes a version out of a pipeline's history: the newest one,
// for a change that did not apply.
func (store *settingsStore) dropEntry(ctx context.Context, pipeline string, version int64) error {
	history, err := store.loadHistory(ctx, pipeline)
	if err != nil {
		return err
	}
	entries := slices.DeleteFunc(slices.Clone(history.Entries), func(entry settingsEntry) bool { return entry.Version == version })
	if len(entries) == len(history.Entries) {
		return nil
	}
	return store.writeHistory(ctx, pipeline, history.Last, entries)
}

// entry returns one version of a pipeline's history.
func (store *settingsStore) entry(ctx context.Context, pipeline string, version int64) (settingsEntry, bool, error) {
	history, err := store.loadHistory(ctx, pipeline)
	if err != nil {
		return settingsEntry{}, false, err
	}
	for _, entry := range history.Entries {
		if entry.Version == version {
			return entry, true, nil
		}
	}
	return settingsEntry{}, false, nil
}

// reconcile makes the newest entry of a pipeline's history describe the
// saved layer in effect, as the server starts. An entry newer than the
// saved file is a change that never applied (the server stopped between
// the two writes): it is taken out. Saved settings with no entry (saved
// before the history was kept) get an imported one. It returns what it
// did, for the log, or "".
func (store *settingsStore) reconcile(ctx context.Context, pipeline string, saved config.Overrides, record settingsRecord) (string, error) {
	history, err := store.loadHistory(ctx, pipeline)
	if err != nil {
		return "", err
	}
	etag := overridesVersion(saved)
	entries := slices.Clone(history.Entries)
	var done []string
	if head, found := history.head(); found && head.ETag != etag {
		entries = entries[:len(entries)-1]
		done = append(done, fmt.Sprintf("version %d was recorded but never saved (the server stopped in between); it is taken out", head.Version))
	}
	previous := int64(0)
	if len(entries) > 0 {
		previous = entries[len(entries)-1].Version
	}
	matched := len(entries) > 0 && entries[len(entries)-1].ETag == etag
	if !matched && (!saved.IsZero() || len(entries) > 0) {
		hash, _, err := record.hash()
		if err != nil {
			return "", err
		}
		savedAt, _ := store.updatedAt(pipeline)
		if savedAt.IsZero() {
			savedAt = time.Now().UTC()
		}
		number := history.next()
		entries = append(entries, settingsEntry{Version: number, Previous: previous, Time: savedAt, Action: actionImported,
			Reason: "the saved settings as the server found them", ETag: etag, SettingsHash: hash, Saved: saved, Effective: record.Settings})
		done = append(done, fmt.Sprintf("version %d records the saved settings as the server found them", number))
	}
	if len(done) == 0 {
		return "", nil
	}
	last := history.Last
	if len(entries) > 0 {
		last = max(last, entries[len(entries)-1].Version)
	}
	if err := store.writeHistory(ctx, pipeline, last, entries); err != nil {
		return "", err
	}
	return fmt.Sprint(done), nil
}

// ---- diff ----

// fieldChange is one setting that differs between two versions. Before
// and After are the values as the API writes them; absent when not set.
type fieldChange struct {
	Field  string `json:"field"`
	Before any    `json:"from,omitempty"`
	After  any    `json:"to,omitempty"`
}

// diffFields compares two values field by field, as their JSON has them:
// "trigger.every", "parameters.region", "ingestion.mode". A null value is
// not set.
func diffFields(older, newer any) ([]fieldChange, error) {
	before, err := flatJSON(older)
	if err != nil {
		return nil, err
	}
	after, err := flatJSON(newer)
	if err != nil {
		return nil, err
	}
	fields := slices.Collect(maps.Keys(before))
	for field := range after {
		if _, ok := before[field]; !ok {
			fields = append(fields, field)
		}
	}
	slices.Sort(fields)
	changes := []fieldChange{}
	for _, field := range fields {
		left, right := before[field], after[field]
		if left.text == right.text {
			continue
		}
		changes = append(changes, fieldChange{Field: field, Before: left.value, After: right.value})
	}
	return changes, nil
}

// flatValue is one leaf of a JSON document, with its JSON text to compare.
type flatValue struct {
	value any
	text  string
}

// flatJSON maps each leaf of a value's JSON to its dotted path.
func flatJSON(value any) (map[string]flatValue, error) {
	data, err := jsonv2.Marshal(value, jsonv2.Deterministic(true))
	if err != nil {
		return nil, err
	}
	var tree any
	if err := jsonv2.Unmarshal(data, &tree); err != nil {
		return nil, err
	}
	out := map[string]flatValue{}
	var walk func(prefix string, node any) error
	walk = func(prefix string, node any) error {
		switch typed := node.(type) {
		case nil:
			return nil
		case map[string]any:
			for key, child := range typed {
				path := key
				if prefix != "" {
					path = prefix + "." + key
				}
				if err := walk(path, child); err != nil {
					return err
				}
			}
			return nil
		}
		text, err := jsonv2.Marshal(node, jsonv2.Deterministic(true))
		if err != nil {
			return err
		}
		out[prefix] = flatValue{value: node, text: string(text)}
		return nil
	}
	return out, walk("", tree)
}
