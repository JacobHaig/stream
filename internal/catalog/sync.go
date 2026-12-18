package catalog

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"time"
)

// Snapshot is what a running service knows about its tables: the facts a
// table's own log cannot hold.
type Snapshot struct {
	// Catalog is the catalog's name; empty means DefaultCatalog.
	Catalog string
	Comment string
	Schemas []SchemaInfo
	Tables  []Entry
}

// Sync writes a snapshot into the lake's catalog folder.
//
// It is idempotent: a file whose content is already right is not written,
// so running it on every description of the pipelines costs one read per
// table. It never deletes a descriptor, because a descriptor may hold a
// comment somebody wrote, and a table that is missing today may be a
// pipeline that is not loaded today.
//
// The user owns one field: a comment already in the file is kept.
func Sync(ctx context.Context, store *Store, snap Snapshot) (written int, err error) {
	if store.Lake() == "" {
		return 0, errors.New("catalog: no lake to write to")
	}
	now := time.Now().UTC()
	name := snap.Catalog
	if name == "" {
		name = DefaultCatalog
	}
	oldSchemas, oldTables, readErr := store.Read(ctx)
	info, found, err := store.Info(ctx)
	if err != nil {
		return 0, errors.Join(readErr, err)
	}
	var errs []error
	next := Info{Name: name, Comment: firstOf(info.Comment, snap.Comment), Updated: info.Updated}
	if !found || next != info {
		next.Updated = now
		if wrote, err := store.WriteInfo(ctx, next); err != nil {
			errs = append(errs, err)
		} else if wrote {
			written++
		}
	}
	byName := map[string]SchemaInfo{}
	for _, schemaInfo := range oldSchemas {
		byName[schemaInfo.Name] = schemaInfo
	}
	for _, schemaInfo := range snap.Schemas {
		schemaInfo.Catalog = name
		old := byName[schemaInfo.Name]
		schemaInfo.Comment = firstOf(old.Comment, schemaInfo.Comment)
		schemaInfo.Updated = old.Updated
		if !sameSchema(old, schemaInfo) {
			schemaInfo.Updated = now
			if wrote, err := store.WriteSchema(ctx, schemaInfo); err != nil {
				errs = append(errs, err)
			} else if wrote {
				written++
			}
		}
	}
	byRef := map[Ref]Entry{}
	for _, entry := range oldTables {
		byRef[entry.Ref()] = normalize(entry)
	}
	for _, entry := range snap.Tables {
		entry.Catalog = name
		entry = normalize(entry)
		old := byRef[entry.Ref()]
		entry.Comment = firstOf(old.Comment, entry.Comment)
		entry.Updated = old.Updated
		if sameEntry(old, entry) {
			continue
		}
		entry.Updated = now
		if wrote, err := store.WriteEntry(ctx, entry); err != nil {
			errs = append(errs, err)
		} else if wrote {
			written++
		}
	}
	return written, errors.Join(append(errs, readErr)...)
}

// normalize makes an entry comparable with one read back from its file:
// an empty list and a missing list are the same thing.
func normalize(entry Entry) Entry {
	if len(entry.Columns) == 0 {
		entry.Columns = nil
	}
	if len(entry.Upstream) == 0 {
		entry.Upstream = nil
	}
	if len(entry.Downstream) == 0 {
		entry.Downstream = nil
	} else if !slices.IsSorted(entry.Downstream) {
		// Consumers come from a map. Their traversal order is not a lineage change.
		entry.Downstream = slices.Clone(entry.Downstream)
		slices.Sort(entry.Downstream)
	}
	if len(entry.Properties) == 0 {
		entry.Properties = nil
	}
	return entry
}

// sameEntry reports whether two descriptions of a table say the same
// thing. The time they were written is not part of the comparison, so a
// file is rewritten only when a fact changed.
func sameEntry(old, cur Entry) bool {
	old.Updated, cur.Updated = time.Time{}, time.Time{}
	return reflect.DeepEqual(old, cur)
}

func sameSchema(old, cur SchemaInfo) bool {
	old.Updated, cur.Updated = time.Time{}, time.Time{}
	return old == cur
}

// firstOf returns the comment that is kept: the user's, when there is one.
func firstOf(user, machine string) string {
	if user != "" {
		return user
	}
	return machine
}
