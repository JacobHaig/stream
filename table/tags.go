package table

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// Tags. A tag is a name for one version of a table. Clean-up (Vacuum and
// CleanLog) never deletes what a tagged version needs to be read, however
// old it is, so a tag keeps a version readable until the tag is deleted.
// Time travel reads a tagged version by its name (AT (TAG => 'name')).
//
// Each tag is one small JSON object under the table location:
//
//	_tags/<name>.json   {"format":1,"name":...,"version":...,"tableId":...,"created":...}
//
// A tag is created with PutIfAbsent, so two tags of one name cannot both
// be created, and it is never changed: to move a tag, delete it and
// create it again. Drop deletes a table's tags with the table, because the
// versions they name are gone; protect a table from a full refresh with
// pipelines.reset.allowed = false.
//
// A tag keeps a version's snapshot, not its change feed: reading the
// changes from a tagged version to a later one still needs every version
// in between, which only the retention period keeps.

// tagPrefix is where a table keeps its tags.
const tagPrefix = "_tags/"

// TagFormat is the version of the tag object's format that this build
// writes and reads. A tag of a newer format is refused, never misread.
const TagFormat = 1

// maxTagName is the longest tag name.
const maxTagName = 64

// ErrTagExists is the error (wrapped) of CreateTag when the name is taken.
var ErrTagExists = errors.New("table: a tag of that name exists")

// ErrNoTag is the error (wrapped) of a tag that does not exist.
var ErrNoTag = errors.New("table: no tag of that name")

// Tag is a name for one version of a table.
type Tag struct {
	// Format is TagFormat for a tag this build wrote.
	Format int `json:"format"`
	// Name is the tag's name: letters, digits, '_', '-' and '.', at most
	// 64 characters, not starting with '.' or '-'.
	Name string `json:"name"`
	// Version is the version the tag pins.
	Version int64 `json:"version"`
	// TableID is the id of the table the version belongs to (see
	// Commit.TableID). A tag whose id is not the table's any more
	// describes a table that was dropped, and pins nothing.
	TableID string `json:"tableId"`
	// Created is when the tag was created; CreatedBy who created it, as
	// the caller said (a token name, a user), empty when nobody said.
	Created   time.Time `json:"created"`
	CreatedBy string    `json:"createdBy,omitempty"`
	// Note says why the tag is there, as the caller wrote it.
	Note string `json:"note,omitempty"`
}

// CheckTagName reports a name that a tag may not have.
func CheckTagName(name string) error {
	if name == "" {
		return errors.New("a tag needs a name")
	}
	if len(name) > maxTagName {
		return fmt.Errorf("tag name %q is longer than %d characters", name, maxTagName)
	}
	if name[0] == '.' || name[0] == '-' {
		return fmt.Errorf("tag name %q must not start with %q", name, name[0])
	}
	for _, char := range name {
		if !(char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '_' || char == '-' || char == '.') {
			return fmt.Errorf("tag name %q has the character %q: use letters, digits, '_', '-' and '.'", name, char)
		}
	}
	return nil
}

func tagKey(name string) string { return tagPrefix + name + ".json" }

// CreateTag creates a tag of the table at location. tag.Name names it,
// tag.Version is the version it pins (0: the latest version), and
// CreatedBy and Note are kept as given; CreateTag sets the rest. It
// returns the tag as stored.
//
// The version must still be readable: its log entry and every data file
// it reads must exist. A clean-up that runs at the same time and may
// delete the version's data makes CreateTag fail with ErrCleanUpRunning
// and leave no tag; try again when it ends. A tag that CreateTag returns
// is never one that a running clean-up missed (see cleanup.go).
func CreateTag(ctx context.Context, location string, tag Tag) (Tag, error) {
	if err := CheckTagName(tag.Name); err != nil {
		return Tag{}, err
	}
	store, err := openStore(ctx, location)
	if err != nil {
		return Tag{}, err
	}
	if tag.Version == 0 {
		latest, err := store.latest(ctx)
		if err != nil {
			return Tag{}, err
		}
		if latest == 0 {
			return Tag{}, store.errorf("cannot tag the table: it has no versions yet")
		}
		tag.Version = latest
	}
	current, err := store.stateAtVersion(ctx, tag.Version)
	if err != nil {
		return Tag{}, err
	}
	if err := store.checkFiles(ctx, current); err != nil {
		return Tag{}, err
	}
	tag.Format, tag.TableID, tag.Created = TagFormat, current.tableID, time.Now().UTC()
	data, err := json.Marshal(tag)
	if err != nil {
		return Tag{}, store.errorf("encode tag: %w", err)
	}
	if err := store.b.PutIfAbsent(ctx, tagKey(tag.Name), bytes.NewReader(data)); errors.Is(err, storage.ErrExists) {
		return Tag{}, store.errorf("tag %s: %w; delete it first to move it", tag.Name, ErrTagExists)
	} else if err != nil {
		return Tag{}, store.errorf("write tag %s: %w", tag.Name, err)
	}
	// The tag is written: from here on every clean-up that starts reads
	// it. One that started before may not have, so look for its claim,
	// and then check the version again (see cleanup.go).
	if err := store.checkNoCleanUp(ctx, tag.Version); err != nil {
		store.dropOwnTag(ctx, tag.Name, data)
		return Tag{}, err
	}
	again, err := store.stateAtVersion(ctx, tag.Version)
	if err == nil {
		err = store.checkFiles(ctx, again)
	}
	if err != nil {
		store.dropOwnTag(ctx, tag.Name, data)
		return Tag{}, err
	}
	return tag, nil
}

// checkFiles reports a data file of a version that is gone.
func (store *store) checkFiles(ctx context.Context, current state) error {
	for _, file := range current.live {
		found, err := store.exists(ctx, file.Path)
		if err != nil {
			return err
		}
		if !found {
			return store.errorf("version %d has missing data: clean-up deleted its file %s", current.version, file.Path)
		}
	}
	return nil
}

// Tags returns the tags of the table at location, by version and then by
// name. A table with no tags has none; that is not an error.
func Tags(ctx context.Context, location string) ([]Tag, error) {
	reader, err := openReader(ctx, location)
	if err != nil {
		return nil, err
	}
	return reader.tags(ctx)
}

func (store *store) tags(ctx context.Context) ([]Tag, error) {
	var out []Tag
	for info, err := range store.b.List(ctx, tagPrefix) {
		if err != nil {
			return nil, store.errorf("list tags: %w", err)
		}
		name, isTag := strings.CutSuffix(strings.TrimPrefix(info.Key, tagPrefix), ".json")
		if !isTag || CheckTagName(name) != nil {
			continue
		}
		tag, err := store.readTag(ctx, name)
		if errors.Is(err, ErrNoTag) {
			continue // deleted since the listing
		}
		if err != nil {
			return nil, err
		}
		out = append(out, tag)
	}
	slices.SortFunc(out, func(left, right Tag) int {
		return cmp.Or(cmp.Compare(left.Version, right.Version), cmp.Compare(left.Name, right.Name))
	})
	return out, nil
}

// ReadTag returns one tag of the table at location. The error wraps
// ErrNoTag when there is none of that name.
func ReadTag(ctx context.Context, location, name string) (Tag, error) {
	reader, err := openReader(ctx, location)
	if err != nil {
		return Tag{}, err
	}
	return reader.readTag(ctx, name)
}

func (store *store) readTag(ctx context.Context, name string) (Tag, error) {
	if err := CheckTagName(name); err != nil {
		return Tag{}, store.errorf("%w", err)
	}
	data, err := store.get(ctx, tagKey(name))
	if errors.Is(err, storage.ErrNotExist) {
		return Tag{}, store.errorf("tag %s: %w", name, ErrNoTag)
	}
	if err != nil {
		return Tag{}, err
	}
	var tag Tag
	if err := json.Unmarshal(data, &tag); err != nil {
		return Tag{}, store.errorf("tag %s: decode: %w", name, err)
	}
	if tag.Format != TagFormat {
		return Tag{}, store.errorf("tag %s has format %d, and this build reads format %d: use a build that reads it, or delete the tag and create it again", name, tag.Format, TagFormat)
	}
	if tag.Name != name || tag.Version < 1 {
		return Tag{}, store.errorf("tag %s is corrupt: it names %q at version %d", name, tag.Name, tag.Version)
	}
	return tag, nil
}

// tag returns the tag named name, checked against the table: a tag from
// a table that was dropped since is an error.
func (store *store) tag(ctx context.Context, name string) (Tag, error) {
	tag, err := store.readTag(ctx, name)
	if err != nil {
		return Tag{}, err
	}
	latest, err := store.latest(ctx)
	if err != nil {
		return Tag{}, err
	}
	if latest < tag.Version {
		return Tag{}, store.errorf("tag %s names version %d of a table that was dropped since", name, tag.Version)
	}
	commit, err := store.readCommit(ctx, tag.Version)
	if err != nil && !errors.Is(err, storage.ErrNotExist) {
		return Tag{}, err
	}
	if err == nil && commit.TableID != tag.TableID {
		return Tag{}, store.errorf("tag %s names version %d of a table that was dropped since", name, tag.Version)
	}
	return tag, nil
}

// DeleteTag deletes a tag of the table at location. Clean-up may then
// delete what the version needed. The error wraps ErrNoTag when there is
// none of that name.
func DeleteTag(ctx context.Context, location, name string) error {
	store, err := openStore(ctx, location)
	if err != nil {
		return err
	}
	if _, err := store.readTag(ctx, name); err != nil {
		return err
	}
	if err := store.b.Delete(ctx, tagKey(name)); err != nil {
		return store.errorf("delete tag %s: %w", name, err)
	}
	return nil
}

// pinned returns the versions the table's tags keep, oldest first, for
// clean-up. A tag of a dropped table (another table id) pins nothing.
func (store *store) pinned(ctx context.Context, tableID string, latest int64) ([]int64, error) {
	tags, err := store.tags(ctx)
	if err != nil {
		return nil, err
	}
	var out []int64
	for _, tag := range tags {
		if tag.TableID != tableID || tag.Version > latest {
			continue
		}
		if !slices.Contains(out, tag.Version) {
			out = append(out, tag.Version)
		}
	}
	return out, nil
}

// ErrCleanUpRunning is the error (wrapped) of CreateTag when a clean-up
// that may delete the version's data is running.
var ErrCleanUpRunning = errors.New("table: a clean-up that may delete that version is running")
