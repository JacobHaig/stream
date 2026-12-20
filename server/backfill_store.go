package server

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/storage"
)

// backfillsVersion is the version of a backfills file.
const backfillsVersion = 1

// keepBackfills is how many backfills of a pipeline the file keeps.
const keepBackfills = 50

// backfillsFile is <checkpoints>/_settings/backfills/<pipeline>.json: the
// backfills of one pipeline, newest first.
type backfillsFile struct {
	Version   int                `json:"version"`
	Pipeline  string             `json:"pipeline"`
	LastID    int64              `json:"last_id"`
	Backfills []observe.Backfill `json:"backfills"`
}

func backfillsKey(pipeline string) string {
	return config.SettingsDir + "/backfills/" + pipeline + ".json"
}

// backfillStore keeps the backfills of every pipeline, read from the
// checkpoint location the first time a pipeline's are asked for and
// written through on every change. A file read for the first time may
// hold a backfill that was running when the server stopped: it is marked
// interrupted then, before anything can see it.
type backfillStore struct {
	checkpoints string

	lock  sync.Mutex
	files map[string]*backfillsFile
}

func newBackfillStore(checkpoints string) *backfillStore {
	return &backfillStore{checkpoints: checkpoints, files: map[string]*backfillsFile{}}
}

// file returns the pipeline's backfills (with lock held), reading them
// the first time.
func (store *backfillStore) file(ctx context.Context, pipeline string) (*backfillsFile, error) {
	if file := store.files[pipeline]; file != nil {
		return file, nil
	}
	file := &backfillsFile{Version: backfillsVersion, Pipeline: pipeline, Backfills: []observe.Backfill{}}
	bucket, err := storage.OpenReadOnly(ctx, store.checkpoints)
	if err != nil {
		return nil, err
	}
	reader, err := bucket.Open(ctx, backfillsKey(pipeline))
	switch {
	case errors.Is(err, storage.ErrNotExist):
		store.files[pipeline] = file
		return file, nil
	case err != nil:
		return nil, err
	}
	data, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil {
		return nil, err
	}
	if err := jsonv2.Unmarshal(data, file); err != nil {
		return nil, fmt.Errorf("%s: %w", backfillsKey(pipeline), err)
	}
	if file.Version != backfillsVersion {
		return nil, fmt.Errorf("%s: version %d, this build reads version %d; delete the file to start the list again", backfillsKey(pipeline), file.Version, backfillsVersion)
	}
	interrupted := false
	for index := range file.Backfills {
		backfill := &file.Backfills[index]
		if backfill.State != observe.BackfillRunning {
			continue
		}
		// A backfill left running was cut by a stop of the server.
		interrupted = true
		backfill.State = observe.BackfillInterrupted
		ended := time.Now().UTC()
		backfill.Ended = &ended
		backfill.Error = "the server stopped while the backfill ran; resume it to run the values that did not complete"
		for value := range backfill.Values {
			if backfill.Values[value].State == observe.ValueRunning {
				backfill.Values[value].State = observe.ValueInterrupted
			}
		}
	}
	store.files[pipeline] = file
	if interrupted {
		if err := store.write(ctx, file); err != nil {
			return nil, err
		}
	}
	return file, nil
}

// list returns the pipeline's backfills, newest first.
func (store *backfillStore) list(ctx context.Context, pipeline string) ([]observe.Backfill, error) {
	store.lock.Lock()
	defer store.lock.Unlock()
	file, err := store.file(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	out := make([]observe.Backfill, len(file.Backfills))
	for index, backfill := range file.Backfills {
		out[index] = backfill.Clone()
	}
	return out, nil
}

// get returns one backfill.
func (store *backfillStore) get(ctx context.Context, pipeline string, backfillID int64) (observe.Backfill, bool, error) {
	store.lock.Lock()
	defer store.lock.Unlock()
	file, err := store.file(ctx, pipeline)
	if err != nil {
		return observe.Backfill{}, false, err
	}
	for _, backfill := range file.Backfills {
		if backfill.Number == backfillID {
			return backfill.Clone(), true, nil
		}
	}
	return observe.Backfill{}, false, nil
}

// nextID returns the id the pipeline's next backfill gets, and counts it.
func (store *backfillStore) nextID(ctx context.Context, pipeline string) (int64, error) {
	store.lock.Lock()
	defer store.lock.Unlock()
	file, err := store.file(ctx, pipeline)
	if err != nil {
		return 0, err
	}
	file.LastID++
	return file.LastID, nil
}

// put saves a backfill, new or changed.
func (store *backfillStore) put(ctx context.Context, backfill observe.Backfill) error {
	store.lock.Lock()
	defer store.lock.Unlock()
	file, err := store.file(ctx, backfill.Pipeline)
	if err != nil {
		return err
	}
	index := slices.IndexFunc(file.Backfills, func(one observe.Backfill) bool { return one.Number == backfill.Number })
	if index >= 0 {
		file.Backfills[index] = backfill.Clone()
	} else {
		file.Backfills = slices.Insert(file.Backfills, 0, backfill.Clone())
		if len(file.Backfills) > keepBackfills {
			file.Backfills = file.Backfills[:keepBackfills]
		}
	}
	return store.write(ctx, file)
}

// write writes a pipeline's file (with lock held).
func (store *backfillStore) write(ctx context.Context, file *backfillsFile) error {
	data, err := jsonv2.Marshal(file, jsonv2.Deterministic(true))
	if err != nil {
		return err
	}
	bucket, err := storage.Open(ctx, store.checkpoints)
	if err != nil {
		return err
	}
	return bucket.Put(ctx, backfillsKey(file.Pipeline), bytes.NewReader(data))
}
