package delta

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
)

// logPrefix is the folder of the transaction log, under the table's root.
const logPrefix = "_delta_log/"

// keptSnapshots is how many snapshots a source remembers: the two ends of
// the range being read, and the newest version when it is past both.
const keptSnapshots = 3

// snapshot is the table at one version. It is not changed once it is
// shared, so a reader can hold one while another moves on.
type snapshot struct {
	version int64
	// changed is the last version, up to this one, that changed the rows.
	// A commit that only rewrites files, such as OPTIMIZE, does not.
	changed int64
	// floor is the version of the checkpoint the snapshot was built from,
	// -1 when it was replayed from version 0. A checkpoint does not say
	// which versions before it changed the rows, so changed is exact only
	// above floor; at floor it means "at floor or before".
	floor   int64
	tableID string
	schema  *row.Schema
	fields  map[string]deltaField
	// partitions are the columns whose values are in the log and not in the
	// data files.
	partitions []string
	protocol   bool                // the log has said which protocol it follows
	files      map[string]dataFile // the live files, by path
	// stamp is the log entry of this version as storage reports it, to
	// notice a table that was deleted and created again.
	stamp storage.ObjectInfo
}

// dataFile is a Parquet file the log names.
type dataFile struct {
	path       string // the key under the table's root
	size       int64
	partitions map[string]*string
}

// fileChange is a file whose rows a range adds (weight 1) or takes back
// (weight -1).
type fileChange struct {
	dataFile
	weight int64
}

// tableLog replays the transaction log of one table.
type tableLog struct {
	location string
	opener   storage.Opener

	mutex  sync.Mutex
	bucket storage.Bucket
	recent []*snapshot // the last ones used, the latest use at the end
}

// open returns the table's bucket. It never creates the folder, because a
// wrong location must not leave an empty one behind.
func (log *tableLog) open(ctx context.Context) (storage.Bucket, error) {
	log.mutex.Lock()
	defer log.mutex.Unlock()
	if log.bucket != nil {
		return log.bucket, nil
	}
	opener := log.opener
	if opener == nil {
		opener = storage.OpenerFrom(ctx)
	}
	if opener == nil {
		opener = storage.OpenDefault
	}
	// storage.OpenReadOnly returns a wrapper without ListFrom, through which
	// every look for new commits would list the whole log. Keep the bucket
	// it wraps. This package only calls methods that read.
	var inner storage.Bucket
	keep := func(ctx context.Context, location string) (bucket storage.Bucket, err error) {
		inner, err = opener(ctx, location)
		return inner, err
	}
	if _, err := storage.OpenReadOnly(storage.WithOpener(ctx, keep), log.location); err != nil {
		return nil, err
	}
	log.bucket = inner
	return inner, nil
}

// forget drops what is remembered about the table.
func (log *tableLog) forget() {
	log.mutex.Lock()
	defer log.mutex.Unlock()
	log.bucket, log.recent = nil, nil
}

// base returns the newest remembered snapshot at or before version, nil if
// there is none.
func (log *tableLog) base(version int64) *snapshot {
	log.mutex.Lock()
	defer log.mutex.Unlock()
	best := -1
	for index, held := range log.recent {
		if held.version <= version && (best < 0 || held.version > log.recent[best].version) {
			best = index
		}
	}
	if best < 0 {
		return nil
	}
	found := log.recent[best]
	log.recent = append(slices.Delete(log.recent, best, best+1), found)
	return found
}

func (log *tableLog) remember(snap *snapshot) {
	log.mutex.Lock()
	defer log.mutex.Unlock()
	log.recent = slices.DeleteFunc(log.recent, func(held *snapshot) bool { return held.version == snap.version })
	log.recent = append(log.recent, snap)
	if len(log.recent) > keptSnapshots {
		log.recent = slices.Delete(log.recent, 0, 1)
	}
}

// newest returns the latest version in the log.
func (log *tableLog) newest(ctx context.Context) (int64, error) {
	bucket, err := log.open(ctx)
	if err != nil {
		return 0, err
	}
	newest, after := int64(-1), ""
	if known := log.base(maxVersion); known != nil {
		info, err := bucket.Stat(ctx, commitKey(known.version))
		switch {
		case err == nil && sameObject(info, known.stamp):
			newest, after = known.version, commitKey(known.version)
		case err == nil || errors.Is(err, storage.ErrNotExist):
			log.forget() // another table is there now
		default:
			return 0, err
		}
	}
	hinted := false
	if after == "" {
		// The log before the newest checkpoint is not needed to find the
		// newest commit, and a table that is never cleaned up has a long one.
		hint, found, err := readHint(ctx, bucket)
		if err != nil {
			return 0, err
		}
		if found {
			after, hinted = hintKey(hint), true
		}
	}
	for {
		for info, err := range storage.ListFrom(ctx, bucket, logPrefix, after) {
			if err != nil {
				return 0, err
			}
			version, isCommit, err := parseCommitKey(info.Key)
			if err != nil {
				return 0, err
			}
			if isCommit {
				newest = max(newest, version)
			}
		}
		if newest >= 0 || !hinted {
			break
		}
		after, hinted = "", false // a stale hint: it names a version past every commit
	}
	if newest < 0 {
		log.forget() // the folder may appear later
		return 0, fmt.Errorf("there is no Delta table here: %s holds no commits", logPrefix)
	}
	return newest, nil
}

// at returns the table at version. It starts from the newest snapshot it
// remembers at or before version, else from the newest checkpoint at or
// before it, else from version 0.
func (log *tableLog) at(ctx context.Context, version int64) (*snapshot, error) {
	base := log.base(version)
	if base != nil && base.version == version {
		return base, nil
	}
	if base != nil {
		snap, err := log.advance(ctx, base, version, nil)
		if !errors.Is(err, errExpired) {
			return snap, err
		}
		// The log entries after the remembered snapshot have expired since.
	}
	return log.fromCheckpoint(ctx, version)
}

// fromCheckpoint builds the table at version from the newest checkpoint at
// or before it, and the log entries after the checkpoint.
func (log *tableLog) fromCheckpoint(ctx context.Context, version int64) (*snapshot, error) {
	bucket, err := log.open(ctx)
	if err != nil {
		return nil, err
	}
	// A clean-up may delete the checkpoint between the listing and the
	// read, once a newer one covers it; then the listing is done again.
	for attempt := 0; ; attempt++ {
		search, err := latestCheckpoint(ctx, bucket, version)
		if err != nil {
			return nil, err
		}
		var base *snapshot
		if search.found {
			base, err = loadCheckpoint(ctx, bucket, search.best)
			if errors.Is(err, storage.ErrNotExist) && attempt == 0 {
				continue
			}
			if err != nil {
				return nil, err
			}
		}
		snap, err := log.advance(ctx, base, version, nil)
		if errors.Is(err, errExpired) && attempt == 0 {
			continue
		}
		covered := int64(-1)
		if search.found {
			covered = search.best.version
		}
		if errors.Is(err, errExpired) && search.newestV2 > covered {
			return nil, fmt.Errorf("%w; the log has a V2 checkpoint of version %d, and V2 checkpoints are not supported",
				err, search.newestV2)
		}
		return snap, err
	}
}

// advance replays the log from base (nil = before version 0) to version,
// and tells each, if it is set, about every file whose rows the table gains
// or loses on the way.
func (log *tableLog) advance(ctx context.Context, base *snapshot, version int64, each func(file dataFile, weight int64)) (*snapshot, error) {
	bucket, err := log.open(ctx)
	if err != nil {
		return nil, err
	}
	next := &snapshot{version: -1, changed: -1, floor: -1, files: map[string]dataFile{}}
	if base != nil {
		*next = *base
		next.files = maps.Clone(base.files)
	}
	for next.version < version {
		if err := next.apply(ctx, bucket, each); err != nil {
			return nil, err
		}
	}
	if next.stamp, err = bucket.Stat(ctx, commitKey(version)); err != nil {
		return nil, err
	}
	log.remember(next)
	return next, nil
}

// commit is the part of a log entry that decides what the table holds.
// Other actions, such as commitInfo, txn and domainMetadata, do not.
type commit struct {
	protocol *protocolAction
	metadata *metadataAction
	adds     []fileAction
	removes  []fileAction
}

type protocolAction struct {
	MinReaderVersion int       `json:"minReaderVersion"`
	ReaderFeatures   *[]string `json:"readerFeatures"`
}

type metadataAction struct {
	TableID string `json:"id"`
	Format  struct {
		Provider string `json:"provider"`
	} `json:"format"`
	SchemaString     string            `json:"schemaString"`
	PartitionColumns []string          `json:"partitionColumns"`
	Configuration    map[string]string `json:"configuration"`
}

type fileAction struct {
	Path            string             `json:"path"`
	Size            int64              `json:"size"`
	PartitionValues map[string]*string `json:"partitionValues"`
	DataChange      *bool              `json:"dataChange"`
	DeletionVector  *struct{}          `json:"deletionVector"`
}

// readCommit reads the log entry of one version.
func readCommit(ctx context.Context, bucket storage.Bucket, version int64) (commit, error) {
	var out commit
	key := commitKey(version)
	object, err := bucket.Open(ctx, key)
	if errors.Is(err, storage.ErrNotExist) {
		return out, fmt.Errorf("%w: version %d is missing from the log", errExpired, version)
	}
	if err != nil {
		return out, err
	}
	defer object.Close()
	decoder := json.NewDecoder(bufio.NewReader(object))
	actions := 0
	for {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		var action struct {
			Protocol *protocolAction `json:"protocol"`
			Metadata *metadataAction `json:"metaData"`
			Add      *fileAction     `json:"add"`
			Remove   *fileAction     `json:"remove"`
		}
		err := decoder.Decode(&action)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return out, fmt.Errorf("%s: action %d: %w", key, actions+1, err)
		}
		actions++
		switch {
		case action.Protocol != nil:
			out.protocol = action.Protocol
		case action.Metadata != nil:
			out.metadata = action.Metadata
		case action.Add != nil:
			out.adds = append(out.adds, *action.Add)
		case action.Remove != nil:
			out.removes = append(out.removes, *action.Remove)
		}
	}
	if actions == 0 {
		return out, fmt.Errorf("%s: the log entry is empty", key)
	}
	return out, nil
}

// apply moves the snapshot one version on.
func (snap *snapshot) apply(ctx context.Context, bucket storage.Bucket, each func(file dataFile, weight int64)) error {
	version := snap.version + 1
	entry, err := readCommit(ctx, bucket, version)
	if err != nil {
		return err
	}
	fail := func(err error) error { return fmt.Errorf("version %d: %w", version, err) }
	if entry.protocol != nil {
		if err := entry.protocol.check(); err != nil {
			return fail(err)
		}
		snap.protocol = true
	}
	if entry.metadata != nil {
		if err := snap.describe(entry.metadata); err != nil {
			return fail(err)
		}
	}
	if !snap.protocol || snap.tableID == "" {
		return fail(errors.New("the log has no protocol or no metaData action yet"))
	}
	// A commit may name a file once: the order of its actions means nothing.
	named := make(map[string]bool, len(entry.adds)+len(entry.removes))
	wasEmpty := len(snap.files) == 0
	take := func(action fileAction, kind string) (file dataFile, changes bool, err error) {
		file = dataFile{size: action.Size, partitions: action.PartitionValues}
		if file.path, err = dataKey(action.Path); err != nil {
			return file, false, fmt.Errorf("%s: %w", kind, err)
		}
		switch {
		case action.DeletionVector != nil:
			return file, false, fmt.Errorf("%s %q: deletion vectors are not supported", kind, action.Path)
		case action.DataChange == nil:
			return file, false, fmt.Errorf("%s %q: dataChange is missing", kind, action.Path)
		case named[file.path]:
			return file, false, fmt.Errorf("%s %q: the commit names this file twice", kind, action.Path)
		}
		named[file.path] = true
		// Files that replace others without changing the rows need others.
		return file, *action.DataChange || wasEmpty, nil
	}
	note := func(file dataFile, changes bool, weight int64) {
		if !changes {
			return
		}
		snap.changed = version
		if each != nil {
			each(file, weight)
		}
	}
	for _, action := range entry.removes {
		removed, changes, err := take(action, "remove")
		if err != nil {
			return fail(err)
		}
		if live, isLive := snap.files[removed.path]; isLive {
			delete(snap.files, removed.path)
			note(live, changes, -1)
		}
	}
	for _, action := range entry.adds {
		added, changes, err := take(action, "add")
		if err != nil {
			return fail(err)
		}
		if added.size <= 0 {
			return fail(fmt.Errorf("add %q: size is %d", action.Path, added.size))
		}
		_, isLive := snap.files[added.path]
		snap.files[added.path] = added
		note(added, changes && !isLive, 1)
	}
	snap.version = version
	return nil
}

// harmlessFeatures are the reader features that change nothing about how
// this package reads a table. Column mapping does when it is switched on,
// which the table's configuration says (see describe).
var harmlessFeatures = []string{"columnMapping", "v2Checkpoint", "vacuumProtocolCheck"}

// check refuses a protocol that asks for more than this reader can do.
func (protocol *protocolAction) check() error {
	switch protocol.MinReaderVersion {
	case 1, 2:
		return nil
	case 3:
		if protocol.ReaderFeatures == nil {
			return errors.New("protocol: reader version 3 without readerFeatures")
		}
		for _, feature := range *protocol.ReaderFeatures {
			if !slices.Contains(harmlessFeatures, feature) {
				return fmt.Errorf("protocol: the table needs the reader feature %q, which is not supported", feature)
			}
		}
		return nil
	}
	return fmt.Errorf("protocol: the table needs reader version %d; versions 1 to 3 are supported", protocol.MinReaderVersion)
}

const maxVersion = int64(^uint64(0) >> 1)

// errExpired is a log entry that is needed and gone. Delta deletes entries
// older than the log retention once a checkpoint covers them, so a source
// whose offset is older than that cannot go on.
var errExpired = errors.New("the history of the table has expired or its log is damaged; " +
	"a full refresh of the pipeline reads the table anew")

func commitKey(version int64) string { return fmt.Sprintf("%s%020d.json", logPrefix, version) }

// parseCommitKey returns the version of a log entry. Other files of the
// folder, such as checkpoints and checksums, are not commits.
func parseCommitKey(key string) (version int64, isCommit bool, err error) {
	digits, isJSON := strings.CutSuffix(strings.TrimPrefix(key, logPrefix), ".json")
	if !isJSON || len(digits) != 20 || strings.Trim(digits, "0123456789") != "" {
		return 0, false, nil
	}
	version, err = strconv.ParseInt(digits, 10, 64)
	if err != nil {
		return 0, false, fmt.Errorf("%s: the version is too large", key)
	}
	return version, true, nil
}

func sameObject(left, right storage.ObjectInfo) bool {
	return left.Size == right.Size && left.ETag == right.ETag && left.ModTime.Equal(right.ModTime)
}

var uriScheme = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.-]*:`)

// dataKey turns the path of a file action, a URI relative to the table's
// root, into a storage key. It refuses a path that leads out of the table
// or into its log: the log is input, and may not name any file it likes.
func dataKey(path string) (string, error) {
	if uriScheme.MatchString(path) || strings.HasPrefix(path, "/") {
		return "", fmt.Errorf("path %q is absolute: only files under the table's own folder are read", path)
	}
	key, err := url.PathUnescape(path)
	if err != nil {
		return "", fmt.Errorf("path %q: %w", path, err)
	}
	if err := storage.ValidateKey(key); err != nil {
		return "", fmt.Errorf("path %q: %w", path, err)
	}
	if strings.HasPrefix(strings.ToLower(key), logPrefix) {
		return "", fmt.Errorf("path %q is inside the transaction log", path)
	}
	return key, nil
}
