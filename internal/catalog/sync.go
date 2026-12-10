package catalog

import (
	"context"
	"errors"
	"reflect"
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
func Sync(ctx context.Context, s *Store, snap Snapshot) (written int, err error) {
	if s.Lake() == "" {
		return 0, errors.New("catalog: no lake to write to")
	}
	now := time.Now().UTC()
	name := snap.Catalog
	if name == "" {
		name = DefaultCatalog
	}
	oldSchemas, oldTables, readErr := s.Read(ctx)
	info, found, err := s.Info(ctx)
	if err != nil {
		return 0, errors.Join(readErr, err)
	}
	var errs []error
	next := Info{Name: name, Comment: firstOf(info.Comment, snap.Comment), Updated: info.Updated}
	if !found || next != info {
		next.Updated = now
		if ok, err := s.WriteInfo(ctx, next); err != nil {
			errs = append(errs, err)
		} else if ok {
			written++
		}
	}
	byName := map[string]SchemaInfo{}
	for _, si := range oldSchemas {
		byName[si.Name] = si
	}
	for _, si := range snap.Schemas {
		si.Catalog = name
		old := byName[si.Name]
		si.Comment = firstOf(old.Comment, si.Comment)
		si.Updated = old.Updated
		if !sameSchema(old, si) {
			si.Updated = now
			if ok, err := s.WriteSchema(ctx, si); err != nil {
				errs = append(errs, err)
			} else if ok {
				written++
			}
		}
	}
	byRef := map[Ref]Entry{}
	for _, e := range oldTables {
		byRef[e.Ref()] = normalize(e)
	}
	for _, e := range snap.Tables {
		e.Catalog = name
		e = normalize(e)
		old := byRef[e.Ref()]
		e.Comment = firstOf(old.Comment, e.Comment)
		e.Updated = old.Updated
		if sameEntry(old, e) {
			continue
		}
		e.Updated = now
		if ok, err := s.WriteEntry(ctx, e); err != nil {
			errs = append(errs, err)
		} else if ok {
			written++
		}
	}
	return written, errors.Join(append(errs, readErr)...)
}

// normalize makes an entry comparable with one read back from its file:
// an empty list and a missing list are the same thing.
func normalize(e Entry) Entry {
	if len(e.Columns) == 0 {
		e.Columns = nil
	}
	if len(e.Upstream) == 0 {
		e.Upstream = nil
	}
	if len(e.Downstream) == 0 {
		e.Downstream = nil
	}
	if len(e.Properties) == 0 {
		e.Properties = nil
	}
	return e
}

// sameEntry reports whether two descriptions of a table say the same
// thing. The time they were written is not part of the comparison, so a
// file is rewritten only when a fact changed.
func sameEntry(a, b Entry) bool {
	a.Updated, b.Updated = time.Time{}, time.Time{}
	return reflect.DeepEqual(a, b)
}

func sameSchema(a, b SchemaInfo) bool {
	a.Updated, b.Updated = time.Time{}, time.Time{}
	return a == b
}

// firstOf returns the comment that is kept: the user's, when there is one.
func firstOf(user, machine string) string {
	if user != "" {
		return user
	}
	return machine
}
