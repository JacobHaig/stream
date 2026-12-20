package server

import (
	"bytes"
	"context"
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

// savedSettings is the file <checkpoints>/_settings/<pipeline>.json: the
// settings of one pipeline changed while the service ran, on top of
// stream.yaml.
type savedSettings struct {
	Version   int              `json:"version"`
	Pipeline  string           `json:"pipeline"`
	UpdatedAt time.Time        `json:"updated_at"`
	Overrides config.Overrides `json:"overrides"`
}

// settingsStore keeps the saved settings of every pipeline, read once at
// start and written through on each change. It lives in the checkpoint
// location, so it follows the pipelines there (local or object storage)
// and a full refresh, which rebuilds tables, leaves it alone.
type settingsStore struct {
	checkpoints string

	lock  sync.Mutex
	saved map[string]savedSettings
}

func newSettingsStore(checkpoints string) *settingsStore {
	return &settingsStore{checkpoints: checkpoints, saved: map[string]savedSettings{}}
}

func settingsKey(pipeline string) string { return config.SettingsDir + "/" + pipeline + ".json" }

// load reads the saved settings of the named pipelines that have any. A
// file that cannot be read is an error: running with settings other than
// the ones saved would be a quiet surprise.
func (store *settingsStore) load(ctx context.Context, names []string) error {
	if store.checkpoints == "" {
		return nil
	}
	// Reading must not create the checkpoint folder: a config that is
	// refused at start leaves nothing behind.
	bucket, err := storage.OpenReadOnly(ctx, store.checkpoints)
	if err != nil {
		return fmt.Errorf("saved settings: %w", err)
	}
	var errs []error
	for _, name := range names {
		saved, found, err := readSettings(ctx, bucket, name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if found {
			store.lock.Lock()
			store.saved[name] = saved
			store.lock.Unlock()
		}
	}
	return errors.Join(errs...)
}

func readSettings(ctx context.Context, bucket storage.Bucket, name string) (savedSettings, bool, error) {
	key := settingsKey(name)
	reader, err := bucket.Open(ctx, key)
	if errors.Is(err, storage.ErrNotExist) {
		return savedSettings{}, false, nil
	}
	if err != nil {
		return savedSettings{}, false, fmt.Errorf("saved settings of pipeline %s: %w", name, err)
	}
	defer reader.Close()
	data, err := io.ReadAll(io.LimitReader(reader, 1<<20))
	if err != nil {
		return savedSettings{}, false, fmt.Errorf("saved settings of pipeline %s: %w", name, err)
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

// put saves the overrides of a pipeline, or deletes its file when they
// change nothing.
func (store *settingsStore) put(ctx context.Context, name string, overrides config.Overrides) error {
	if store.checkpoints == "" {
		return errors.New("saved settings need a checkpoint location")
	}
	bucket, err := storage.Open(ctx, store.checkpoints)
	if err != nil {
		return fmt.Errorf("save settings: %w", err)
	}
	key := settingsKey(name)
	if overrides.IsZero() {
		if err := bucket.Delete(ctx, key); err != nil && !errors.Is(err, storage.ErrNotExist) {
			return fmt.Errorf("reset settings of pipeline %s: %w", name, err)
		}
		store.lock.Lock()
		delete(store.saved, name)
		store.lock.Unlock()
		return nil
	}
	saved := savedSettings{Version: settingsVersion, Pipeline: name, UpdatedAt: time.Now().UTC(), Overrides: overrides}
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

// SavedSettings reads the settings that `stream serve` saved for the named
// pipelines under the checkpoint location, for the commands that run the
// same pipelines without it (`stream run`). Pipelines with none are not in
// the map. Put the storage opener in ctx (storage.WithOpener) for object
// storage.
func SavedSettings(ctx context.Context, checkpoints string, names []string) (map[string]config.Overrides, error) {
	store := newSettingsStore(checkpoints)
	if err := store.load(ctx, names); err != nil {
		return nil, err
	}
	return store.all(), nil
}
