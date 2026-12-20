package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/storage"
)

// settingsVersion is the version of a saved settings file. A file of
// another version is refused with an error that says how to go on.
const settingsVersion = 1

// recordVersion is the version of an effective settings record.
const recordVersion = 1

// savedSettings is the file <checkpoints>/_settings/<pipeline>.json: the
// settings of one pipeline changed while the service ran, on top of
// stream.yaml.
type savedSettings struct {
	Version   int              `json:"version"`
	Pipeline  string           `json:"pipeline"`
	UpdatedAt time.Time        `json:"updated_at"`
	Overrides config.Overrides `json:"overrides"`
	// RefreshPending is set when a saved change needs a full refresh that
	// has not completed yet. The server runs one when it starts, and
	// clears the flag when a full refresh of the pipeline completes.
	RefreshPending bool `json:"refresh_pending,omitzero"`
}

// settingsRecord is the effective settings of one pipeline: the layers
// resolved into one document. Its content hash names it, and every update
// records the hash of the settings it ran with, so "update 41 ran with
// settings a3f9…" can be looked up. Records live under
// <checkpoints>/_settings/records/<pipeline>/<hash>.json and are never
// changed: a record with the same hash has the same content.
type settingsRecord struct {
	Version  int          `json:"version"`
	Pipeline string       `json:"pipeline"`
	Settings settingsView `json:"settings"`
}

// hash returns the record's content hash, in hex.
func (record settingsRecord) hash() (string, []byte, error) {
	data, err := jsonv2.Marshal(record, jsonv2.Deterministic(true))
	if err != nil {
		return "", nil, err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), data, nil
}

// overridesVersion is the version of a saved layer as the API shows it
// (the ETag): a hash of its content.
func overridesVersion(overrides config.Overrides) string {
	data, err := jsonv2.Marshal(overrides, jsonv2.Deterministic(true))
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:8])
}

// settingsStore keeps the saved settings of every pipeline, read once at
// start and written through on each change. It lives in the checkpoint
// location, so it follows the pipelines there (local or object storage)
// and a full refresh, which rebuilds tables, leaves it alone.
type settingsStore struct {
	checkpoints string

	lock  sync.Mutex
	saved map[string]savedSettings
	// histories are the settings histories read so far, by pipeline
	// (settings_history.go); keep is how many versions each keeps.
	histories map[string]*settingsHistory
	keep      int

	// fail, when set, is asked before each step of a change ("commit",
	// "record", "history", "file"): a test injects a failure or a wait
	// there. It is guarded by lock.
	fail func(step string) error
}

// check asks the test hook about a step; nil without one.
func (store *settingsStore) check(step string) error {
	store.lock.Lock()
	fail := store.fail
	store.lock.Unlock()
	if fail == nil {
		return nil
	}
	return fail(step)
}

func newSettingsStore(checkpoints string) *settingsStore {
	return &settingsStore{checkpoints: checkpoints, saved: map[string]savedSettings{}, histories: map[string]*settingsHistory{},
		keep: config.DefaultSettingsVersions}
}

func settingsKey(pipeline string) string { return config.SettingsDir + "/" + pipeline + ".json" }

func recordKey(pipeline, hash string) string {
	return config.SettingsDir + "/records/" + pipeline + "/" + hash + ".json"
}

// load reads the saved settings of the named pipelines that have any. It
// returns the error of each pipeline whose file cannot be read: running
// with settings other than the ones saved would be a quiet surprise, so
// the caller does not run that pipeline. An error that stops every
// pipeline (the checkpoint location cannot be opened) is under "".
func (store *settingsStore) load(ctx context.Context, names []string) map[string]error {
	failed := map[string]error{}
	if store.checkpoints == "" {
		return failed
	}
	// Reading must not create the checkpoint folder: a config that is
	// refused at start leaves nothing behind.
	bucket, err := storage.OpenReadOnly(ctx, store.checkpoints)
	if err != nil {
		failed[""] = fmt.Errorf("saved settings: %w", err)
		return failed
	}
	for _, name := range names {
		saved, found, err := readSettings(ctx, bucket, name)
		if err != nil {
			failed[name] = err
			continue
		}
		if found {
			store.lock.Lock()
			store.saved[name] = saved
			store.lock.Unlock()
		}
	}
	return failed
}

func readSettings(ctx context.Context, bucket storage.Bucket, name string) (savedSettings, bool, error) {
	key := settingsKey(name)
	reader, err := bucket.Open(ctx, key)
	if errors.Is(err, storage.ErrNotExist) {
		return savedSettings{}, false, nil
	}
	if err != nil {
		return savedSettings{}, false, fmt.Errorf("saved settings of pipeline %s (%s): %w", name, key, err)
	}
	defer reader.Close()
	data, err := io.ReadAll(io.LimitReader(reader, 1<<20))
	if err != nil {
		return savedSettings{}, false, fmt.Errorf("saved settings of pipeline %s (%s): %w", name, key, err)
	}
	var saved savedSettings
	if err := jsonv2.Unmarshal(data, &saved, jsonv2.RejectUnknownMembers(true)); err != nil {
		return savedSettings{}, false, fmt.Errorf("saved settings of pipeline %s (%s): %w; fix the file or delete it to go back to stream.yaml", name, key, err)
	}
	if saved.Version != settingsVersion {
		return savedSettings{}, false, fmt.Errorf("saved settings of pipeline %s (%s) have version %d, and this binary reads version %d; delete the file to go back to stream.yaml",
			name, key, saved.Version, settingsVersion)
	}
	return saved, true, nil
}

// get returns the saved overrides of a pipeline; the zero Overrides when it
// has none.
func (store *settingsStore) get(name string) config.Overrides {
	if store == nil {
		return config.Overrides{}
	}
	store.lock.Lock()
	defer store.lock.Unlock()
	return store.saved[name].Overrides
}

// forget drops what was read for a pipeline, whose saved settings are not
// in effect.
func (store *settingsStore) forget(name string) {
	store.lock.Lock()
	defer store.lock.Unlock()
	delete(store.saved, name)
}

// setAside drops the saved layers of the pipelines, which do not apply
// because the target refuses saved settings, and returns the ones that
// change something.
func (store *settingsStore) setAside(names []string) map[string]config.Overrides {
	out := map[string]config.Overrides{}
	store.lock.Lock()
	defer store.lock.Unlock()
	for _, name := range names {
		if saved, found := store.saved[name]; found {
			if !saved.Overrides.IsZero() {
				out[name] = saved.Overrides
			}
			delete(store.saved, name)
		}
	}
	return out
}

// all returns the saved overrides of every pipeline that has any.
func (store *settingsStore) all() map[string]config.Overrides {
	out := map[string]config.Overrides{}
	if store == nil {
		return out
	}
	store.lock.Lock()
	defer store.lock.Unlock()
	for name, saved := range store.saved {
		out[name] = saved.Overrides
	}
	return out
}

// updatedAt returns when the pipeline's settings were last saved.
func (store *settingsStore) updatedAt(name string) (time.Time, bool) {
	if store == nil {
		return time.Time{}, false
	}
	store.lock.Lock()
	defer store.lock.Unlock()
	saved, ok := store.saved[name]
	return saved.UpdatedAt, ok
}

// refreshPending reports whether a saved change of the pipeline waits for
// a full refresh to complete.
func (store *settingsStore) refreshPending(name string) bool {
	if store == nil {
		return false
	}
	store.lock.Lock()
	defer store.lock.Unlock()
	return store.saved[name].RefreshPending
}

// put saves the overrides of a pipeline, or deletes its file when they
// change nothing. refresh marks a full refresh as pending; a pending one
// stays pending until clearRefresh, whatever the next change is, because
// the tables still need it.
func (store *settingsStore) put(ctx context.Context, name string, overrides config.Overrides, refresh bool) error {
	store.lock.Lock()
	refresh = refresh || store.saved[name].RefreshPending
	store.lock.Unlock()
	return store.write(ctx, name, overrides, refresh)
}

// clearRefresh records that the pipeline's pending full refresh completed.
func (store *settingsStore) clearRefresh(ctx context.Context, name string) error {
	store.lock.Lock()
	saved, ok := store.saved[name]
	store.lock.Unlock()
	if !ok || !saved.RefreshPending {
		return nil
	}
	return store.write(ctx, name, saved.Overrides, false)
}

func (store *settingsStore) write(ctx context.Context, name string, overrides config.Overrides, refresh bool) error {
	if store.checkpoints == "" {
		return errors.New("saved settings need a checkpoint location")
	}
	if err := store.check("file"); err != nil {
		return fmt.Errorf("save settings of pipeline %s: %w", name, err)
	}
	bucket, err := storage.Open(ctx, store.checkpoints)
	if err != nil {
		return fmt.Errorf("save settings: %w", err)
	}
	key := settingsKey(name)
	if overrides.IsZero() && !refresh {
		if err := bucket.Delete(ctx, key); err != nil && !errors.Is(err, storage.ErrNotExist) {
			return fmt.Errorf("reset settings of pipeline %s: %w", name, err)
		}
		store.lock.Lock()
		delete(store.saved, name)
		store.lock.Unlock()
		return nil
	}
	saved := savedSettings{Version: settingsVersion, Pipeline: name, UpdatedAt: time.Now().UTC(), Overrides: overrides,
		RefreshPending: refresh}
	data, err := jsonv2.Marshal(saved, jsonv2.Deterministic(true))
	if err != nil {
		return err
	}
	if err := bucket.Put(ctx, key, bytes.NewReader(data)); err != nil {
		return fmt.Errorf("save settings of pipeline %s: %w", name, err)
	}
	store.lock.Lock()
	store.saved[name] = saved
	store.lock.Unlock()
	return nil
}

// remove deletes the saved file of a pipeline that does not run because
// the file could not be used.
func (store *settingsStore) remove(ctx context.Context, name string) error {
	bucket, err := storage.Open(ctx, store.checkpoints)
	if err != nil {
		return fmt.Errorf("reset settings: %w", err)
	}
	if err := bucket.Delete(ctx, settingsKey(name)); err != nil && !errors.Is(err, storage.ErrNotExist) {
		return fmt.Errorf("reset settings of pipeline %s: %w", name, err)
	}
	store.forget(name)
	return nil
}

// putRecord keeps an effective settings record under its hash and returns
// the hash. Writing a record that exists writes the same bytes again.
func (store *settingsStore) putRecord(ctx context.Context, record settingsRecord) (string, error) {
	hash, data, err := record.hash()
	if err != nil {
		return "", err
	}
	if store.checkpoints == "" {
		return hash, nil
	}
	if err := store.check("record"); err != nil {
		return "", fmt.Errorf("record the settings of pipeline %s: %w", record.Pipeline, err)
	}
	bucket, err := storage.Open(ctx, store.checkpoints)
	if err != nil {
		return "", fmt.Errorf("record the settings of pipeline %s: %w", record.Pipeline, err)
	}
	if err := bucket.Put(ctx, recordKey(record.Pipeline, hash), bytes.NewReader(data)); err != nil {
		return "", fmt.Errorf("record the settings of pipeline %s: %w", record.Pipeline, err)
	}
	return hash, nil
}

// record reads the effective settings record of a pipeline by its hash.
func (store *settingsStore) record(ctx context.Context, pipeline, hash string) (settingsRecord, error) {
	var record settingsRecord
	if store.checkpoints == "" {
		return record, storage.ErrNotExist
	}
	bucket, err := storage.OpenReadOnly(ctx, store.checkpoints)
	if err != nil {
		return record, err
	}
	reader, err := bucket.Open(ctx, recordKey(pipeline, hash))
	if err != nil {
		return record, err
	}
	defer reader.Close()
	data, err := io.ReadAll(io.LimitReader(reader, 1<<20))
	if err != nil {
		return record, err
	}
	err = jsonv2.Unmarshal(data, &record)
	return record, err
}

// SavedSettings reads the settings that `stream serve` saved for the named
// pipelines under the checkpoint location, for the commands that run the
// same pipelines without it (`stream run`). Pipelines with none are not in
// the map. A file that cannot be used is an error. Put the storage opener
// in ctx (storage.WithOpener) for object storage.
func SavedSettings(ctx context.Context, checkpoints string, names []string) (map[string]config.Overrides, error) {
	store := newSettingsStore(checkpoints)
	failed := store.load(ctx, names)
	var errs []error
	for _, name := range append([]string{""}, names...) {
		if err, ok := failed[name]; ok {
			errs = append(errs, err)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return store.all(), nil
}
